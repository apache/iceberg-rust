// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, Int64Array, RecordBatch, RecordBatchOptions, StringArray, StructArray,
};
use arrow_schema::{FieldRef, Fields, Schema as ArrowSchema, SchemaRef as ArrowSchemaRef};
use futures::{StreamExt, TryStreamExt};
use parquet::arrow::arrow_reader::ArrowReaderMetadata;
use parquet::arrow::{PARQUET_FIELD_ID_META_KEY, ParquetRecordBatchStreamBuilder, ProjectionMask};

use crate::arrow::ArrowReader;
use crate::arrow::reader::{ArrowFileReader, ParquetReadOptions};
use crate::arrow::record_batch_transformer::RecordBatchTransformerBuilder;
use crate::arrow::scan_metrics::ScanMetrics;
use crate::arrow::schema::try_get_field_id_from_metadata;
use crate::delete_vector::DeleteVector;
use crate::error::invalid_data;
use crate::io::FileIO;
use crate::metadata_columns::{delete_file_path_field, delete_file_pos_field};
use crate::scan::{ArrowRecordBatchStream, FileScanTaskDeleteFile};
use crate::spec::{
    DataContentType, DataFileFormat, NestedFieldRef, Schema, SchemaRef, prune_columns,
};
use crate::{Error, ErrorKind, Result};

/// Delete File Loader
#[allow(unused)]
#[async_trait::async_trait]
pub trait DeleteFileLoader {
    /// Read the delete file referred to in the task
    ///
    /// Returns the contents of the delete file as a RecordBatch stream. Applies schema evolution.
    async fn read_delete_file(
        &self,
        task: &FileScanTaskDeleteFile,
        schema: SchemaRef,
    ) -> Result<ArrowRecordBatchStream>;
}

#[derive(Clone, Debug)]
pub(crate) struct BasicDeleteFileLoader {
    file_io: FileIO,
    scan_metrics: ScanMetrics,
}

#[allow(unused_variables)]
impl BasicDeleteFileLoader {
    pub fn new(file_io: FileIO, scan_metrics: ScanMetrics) -> Self {
        BasicDeleteFileLoader {
            file_io,
            scan_metrics,
        }
    }

    pub(crate) fn file_io(&self) -> &FileIO {
        &self.file_io
    }

    /// Loads a RecordBatchStream for a given datafile.
    pub(crate) async fn parquet_to_batch_stream(
        &self,
        data_file_path: &str,
        file_size_in_bytes: Option<u64>,
        key_metadata: Option<&[u8]>,
    ) -> Result<ArrowRecordBatchStream> {
        let (parquet_file_reader, arrow_metadata) = self
            .open_parquet(data_file_path, file_size_in_bytes, key_metadata, false)
            .await?;
        let record_batch_stream =
            ParquetRecordBatchStreamBuilder::new_with_metadata(parquet_file_reader, arrow_metadata)
                .build()?
                .map_err(|e| Error::new(ErrorKind::Unexpected, format!("{e}")));

        Ok(Box::pin(record_batch_stream) as ArrowRecordBatchStream)
    }

    async fn open_parquet(
        &self,
        data_file_path: &str,
        file_size_in_bytes: Option<u64>,
        key_metadata: Option<&[u8]>,
        skip_arrow_metadata: bool,
    ) -> Result<(ArrowFileReader, ArrowReaderMetadata)> {
        /*
           Essentially a super-cut-down ArrowReader. We can't use ArrowReader directly
           as that introduces a circular dependency.
        */
        // `None` means the task did not carry a size (see `FileScanTaskDeleteFile`).
        // Resolve it when the file is first loaded.
        let file_size_in_bytes = match file_size_in_bytes {
            Some(file_size_in_bytes) => file_size_in_bytes,
            None => {
                self.file_io
                    .new_input(data_file_path)?
                    .metadata()
                    .await
                    .map_err(|error| {
                        // Keep the storage error's kind and retryability.
                        Error::new(
                            error.kind(),
                            format!("Failed to stat delete file '{data_file_path}'"),
                        )
                        .with_retryable(error.retryable())
                        .with_source(error)
                    })?
                    .size
            }
        };
        let parquet_read_options = ParquetReadOptions::builder().build();

        ArrowReader::open_parquet_file(
            data_file_path,
            &self.file_io,
            file_size_in_bytes,
            parquet_read_options,
            self.scan_metrics.bytes_read_counter(),
            key_metadata,
            skip_arrow_metadata,
        )
        .await
    }

    /// Evolves the schema of the RecordBatches from an equality delete file.
    ///
    /// Per the [Iceberg spec](https://iceberg.apache.org/spec/#equality-delete-files),
    /// only evolves the specified `equality_ids` columns, not all table columns.
    pub(crate) async fn evolve_schema(
        record_batch_stream: ArrowRecordBatchStream,
        target_schema: Arc<Schema>,
        equality_ids: &[i32],
    ) -> Result<ArrowRecordBatchStream> {
        let mut record_batch_transformer =
            RecordBatchTransformerBuilder::new(target_schema.clone(), equality_ids).build();

        let record_batch_stream = record_batch_stream.map(move |record_batch| {
            record_batch.and_then(|record_batch| {
                record_batch_transformer.process_record_batch(record_batch)
            })
        });

        Ok(Box::pin(record_batch_stream) as ArrowRecordBatchStream)
    }
}

/// Loads the positions that `delete_file`, a Parquet position delete file scoped to one data file,
/// deletes from `data_file_path`.
///
/// This is for a writer that replaces the delete file with a new one. Whether the delete file
/// applies to the data file is for the caller to decide.
///
/// # Errors
///
/// Returns [`ErrorKind::FeatureUnsupported`] if `delete_file` is not a Parquet position delete
/// file, for example a deletion vector. Returns [`ErrorKind::DataInvalid`] if its columns or values
/// are not those of a position delete file, or if it deletes rows of any other data file, because
/// replacing it would lose them.
pub async fn load_file_scoped_position_deletes(
    file_io: &FileIO,
    delete_file: &FileScanTaskDeleteFile,
    data_file_path: &str,
) -> Result<DeleteVector> {
    let path = delete_file.file_path();
    if delete_file.file_type() != DataContentType::PositionDeletes
        || delete_file.file_format() != DataFileFormat::Parquet
    {
        return Err(Error::new(
            ErrorKind::FeatureUnsupported,
            format!(
                "Expected a Parquet position delete file, got {:?} in {} at {path}",
                delete_file.file_type(),
                delete_file.file_format(),
            ),
        ));
    }
    let other_data_file = |other: &str| {
        invalid_data!(
            "Position delete file {path} deletes rows of {other}, expected only {data_file_path}"
        )
    };
    if let Some(referenced) = delete_file.referenced_data_file()
        && referenced != data_file_path
    {
        return Err(other_data_file(referenced));
    }

    // Skips the Arrow schema a writer may have stored. Strings then always decode as `Utf8`, and a
    // stored schema that is malformed or does not match the columns cannot fail the load.
    let (reader, metadata) = BasicDeleteFileLoader::new(file_io.clone(), ScanMetrics::new())
        .open_parquet(
            path,
            delete_file.file_size_in_bytes(),
            delete_file.key_metadata(),
            true,
        )
        .await?;
    let builder = ParquetRecordBatchStreamBuilder::new_with_metadata(reader, metadata);
    // Leaves out the optional `row` column, which holds whole deleted rows.
    let columns = position_delete_columns(builder.schema(), path)?;
    let projection = ProjectionMask::roots(builder.parquet_schema(), columns);
    let mut stream = builder.with_projection(projection).build()?;
    let [path_column, pos_column] = position_delete_columns(stream.schema(), path)?;

    let mut deletes = DeleteVector::default();
    while let Some(batch) = stream.try_next().await? {
        for row in iter_position_deletes(&batch, path_column, pos_column)? {
            let (file_path, pos) = row.map_err(|e| e.with_context("delete_file", path))?;
            if file_path != data_file_path {
                return Err(other_data_file(file_path));
            }
            deletes.insert(pos);
        }
    }
    Ok(deletes)
}

/// Iterates over the `(file_path, pos)` rows of a position delete file's `batch`.
///
/// Fails with [`ErrorKind::DataInvalid`] if the columns are not `Utf8` and `Int64`, and yields that
/// error for a row with a null value or a negative position.
pub(crate) fn iter_position_deletes<'a>(
    batch: &'a RecordBatch,
    path_column: usize,
    pos_column: usize,
) -> Result<impl Iterator<Item = Result<(&'a str, u64)>> + 'a> {
    let columns = batch.columns();
    let Some(file_paths) = columns
        .get(path_column)
        .and_then(|col| col.as_any().downcast_ref::<StringArray>())
    else {
        return Err(invalid_data!(
            "Could not downcast file paths array to StringArray"
        ));
    };
    let Some(positions) = columns
        .get(pos_column)
        .and_then(|col| col.as_any().downcast_ref::<Int64Array>())
    else {
        return Err(invalid_data!(
            "Could not downcast positions array to Int64Array"
        ));
    };

    let rows = file_paths.iter().zip(positions.iter());
    Ok(rows.map(|(file_path, pos)| {
        let (Some(file_path), Some(pos)) = (file_path, pos) else {
            return Err(invalid_data!("null values in position delete file"));
        };
        let pos = u64::try_from(pos)
            .map_err(|_| invalid_data!("negative position for data file {file_path}: {pos}"))?;
        Ok((file_path, pos))
    }))
}

/// Finds the `file_path` and `pos` columns of the position delete file at `path` by field id.
fn position_delete_columns(schema: &ArrowSchema, path: &str) -> Result<[usize; 2]> {
    let find = |field: &NestedFieldRef, data_type: arrow_schema::DataType| {
        let mut matches = Vec::new();
        for (index, column) in schema.fields().iter().enumerate() {
            if try_get_field_id_from_metadata(column)? == Some(field.id) {
                matches.push(index);
            }
        }
        match matches[..] {
            [index] if schema.field(index).data_type() == &data_type => Ok(index),
            _ => Err(invalid_data!(
                "Position delete file {path} must have one `{}` column with field id {} and type {data_type}",
                field.name,
                field.id
            )),
        }
    };
    Ok([
        find(delete_file_path_field(), arrow_schema::DataType::Utf8)?,
        find(delete_file_pos_field(), arrow_schema::DataType::Int64)?,
    ])
}

/// Checks that every equality id is a field of the scan schema. Java's `DeleteFilter` fails the
/// same way rather than matching rows on fewer columns.
pub(crate) fn validate_equality_ids(schema: &Schema, equality_ids: &[i32]) -> Result<()> {
    match equality_ids
        .iter()
        .find(|&&id| schema.field_by_id(id).is_none())
    {
        Some(id) => Err(Error::new(
            ErrorKind::DataInvalid,
            format!("Equality delete field id {id} is not in the scan schema"),
        )),
        None => Ok(()),
    }
}

/// Returns `schema` pruned to the equality fields, keeping the parent structs of nested fields
/// (Java's `TypeUtil.selectInIdOrder` in `DeleteFilter`). This is the schema an equality delete
/// file is read as, and the source of the Iceberg types of its equality columns.
pub(crate) fn equality_delete_schema(schema: &Schema, equality_ids: &[i32]) -> Result<Arc<Schema>> {
    validate_equality_ids(schema, equality_ids)?;
    let crate::spec::Type::Struct(pruned) =
        prune_columns(schema, equality_ids.iter().copied(), false)?
    else {
        return Err(Error::new(
            ErrorKind::Unexpected,
            "pruning a schema did not return a struct",
        ));
    };
    Ok(Arc::new(
        Schema::builder()
            .with_schema_id(schema.schema_id())
            .with_fields(pruned.fields().to_vec())
            .build()?,
    ))
}

/// Reads an equality delete file as `delete_schema`, the table schema pruned to its equality
/// fields by [`equality_delete_schema`].
///
/// Java writes a nested equality field under its parent structs, while earlier versions of
/// `EqualityDeleteWriter` wrote it as a top-level column. Such a column is put back under its
/// parents before schema evolution, so both layouts read the same way.
pub(crate) fn evolve_equality_delete_stream(
    record_batch_stream: ArrowRecordBatchStream,
    delete_schema: Arc<Schema>,
) -> Result<ArrowRecordBatchStream> {
    let projection: Vec<i32> = delete_schema
        .as_struct()
        .fields()
        .iter()
        .map(|field| field.id)
        .collect();
    let mut transformer =
        RecordBatchTransformerBuilder::new(delete_schema.clone(), &projection).build();
    // The batches of a file share its schema, so the nesting is worked out once and only
    // rebuilt if a batch comes with a different schema.
    let mut nesting: Option<EqualityColumnNesting> = None;
    Ok(Box::pin(record_batch_stream.map(move |batch| {
        let batch = batch?;
        let nesting = match &mut nesting {
            Some(nesting) if nesting.input_schema == batch.schema() => nesting,
            slot => slot.insert(EqualityColumnNesting::try_new(
                batch.schema(),
                &delete_schema,
            )?),
        };
        transformer.process_record_batch(nesting.apply(batch)?)
    })) as ArrowRecordBatchStream)
}

/// How to build the columns of an equality delete batch once the top-level columns of fields
/// nested in the pruned schema are moved back under their parent structs.
struct EqualityColumnNesting {
    input_schema: ArrowSchemaRef,
    /// The output schema and columns, or `None` when no column has to move.
    output: Option<(ArrowSchemaRef, Vec<NestedColumn>)>,
}

/// An output column: a column of the input batch, or a struct built from such columns.
enum NestedColumn {
    Input(usize),
    Struct(Fields, Vec<NestedColumn>),
}

impl NestedColumn {
    fn build(&self, batch: &RecordBatch) -> ArrayRef {
        match self {
            NestedColumn::Input(index) => batch.column(*index).clone(),
            NestedColumn::Struct(fields, children) => Arc::new(StructArray::new(
                fields.clone(),
                children.iter().map(|child| child.build(batch)).collect(),
                None,
            )),
        }
    }
}

impl EqualityColumnNesting {
    fn try_new(input_schema: ArrowSchemaRef, schema: &Schema) -> Result<Self> {
        let top_level_ids: HashSet<i32> = schema
            .as_struct()
            .fields()
            .iter()
            .map(|field| field.id)
            .collect();
        let mut flat = HashMap::new();
        for (index, field) in input_schema.fields().iter().enumerate() {
            if let Some(id) = try_get_field_id_from_metadata(field)?
                && !top_level_ids.contains(&id)
                && schema.field_by_id(id).is_some()
            {
                flat.insert(id, index);
            }
        }
        if flat.is_empty() {
            return Ok(Self {
                input_schema,
                output: None,
            });
        }

        fn nest(
            field: &crate::spec::NestedField,
            input_schema: &ArrowSchema,
            flat: &HashMap<i32, usize>,
        ) -> Option<(FieldRef, NestedColumn)> {
            if let Some(&index) = flat.get(&field.id) {
                return Some((
                    input_schema.fields()[index].clone(),
                    NestedColumn::Input(index),
                ));
            }
            let crate::spec::Type::Struct(struct_type) = field.field_type.as_ref() else {
                return None;
            };
            let (fields, children): (Vec<FieldRef>, Vec<NestedColumn>) = struct_type
                .fields()
                .iter()
                .filter_map(|child| nest(child, input_schema, flat))
                .unzip();
            if fields.is_empty() {
                return None;
            }
            let fields = Fields::from(fields);
            let arrow_field = arrow_schema::Field::new(
                &field.name,
                arrow_schema::DataType::Struct(fields.clone()),
                !field.required,
            )
            .with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                field.id.to_string(),
            )]));
            Some((
                Arc::new(arrow_field),
                NestedColumn::Struct(fields, children),
            ))
        }

        let moved: HashSet<usize> = flat.values().copied().collect();
        let mut fields: Vec<FieldRef> = Vec::new();
        let mut columns: Vec<NestedColumn> = Vec::new();
        for (index, field) in input_schema.fields().iter().enumerate() {
            if !moved.contains(&index) {
                fields.push(field.clone());
                columns.push(NestedColumn::Input(index));
            }
        }
        let present: HashSet<i32> = fields
            .iter()
            .map(|field| try_get_field_id_from_metadata(field))
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .flatten()
            .collect();
        for field in schema.as_struct().fields() {
            if present.contains(&field.id) {
                continue;
            }
            if let Some((arrow_field, column)) = nest(field, &input_schema, &flat) {
                fields.push(arrow_field);
                columns.push(column);
            }
        }
        Ok(Self {
            input_schema,
            output: Some((Arc::new(ArrowSchema::new(fields)), columns)),
        })
    }

    fn apply(&self, batch: RecordBatch) -> Result<RecordBatch> {
        let Some((schema, columns)) = &self.output else {
            return Ok(batch);
        };
        let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        Ok(RecordBatch::try_new_with_options(
            schema.clone(),
            columns.iter().map(|column| column.build(&batch)).collect(),
            &options,
        )?)
    }
}

#[async_trait::async_trait]
impl DeleteFileLoader for BasicDeleteFileLoader {
    async fn read_delete_file(
        &self,
        task: &FileScanTaskDeleteFile,
        schema: SchemaRef,
    ) -> Result<ArrowRecordBatchStream> {
        let raw_batch_stream = self
            .parquet_to_batch_stream(
                task.file_path(),
                task.file_size_in_bytes(),
                task.key_metadata(),
            )
            .await?;

        // For equality deletes, only evolve the columns holding the equality_ids.
        // For positional deletes (equality_ids is None), use all field IDs.
        match task.equality_ids() {
            Some(ids) => evolve_equality_delete_stream(
                raw_batch_stream,
                equality_delete_schema(&schema, ids)?,
            ),
            None => {
                let field_ids: Vec<i32> = schema.field_id_to_name_map().keys().cloned().collect();
                Self::evolve_schema(raw_batch_stream, schema, &field_ids).await
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use parquet::arrow::arrow_writer::ArrowWriterOptions;
    use parquet::arrow::{ARROW_SCHEMA_META_KEY, ArrowWriter, encode_arrow_schema};
    use parquet::file::metadata::KeyValue;
    use parquet::file::properties::WriterProperties;
    use tempfile::TempDir;

    use super::*;
    use crate::arrow::delete_filter::tests::setup;
    use crate::arrow::test_utils::write_encrypted_parquet;
    use crate::metadata_columns::{
        RESERVED_FIELD_ID_DELETE_FILE_PATH, RESERVED_FIELD_ID_DELETE_FILE_POS,
    };

    #[tokio::test]
    async fn test_basic_delete_file_loader_read_delete_file() {
        let tmp_dir = TempDir::new().unwrap();
        let table_location = tmp_dir.path();
        let file_io = FileIO::new_with_fs();

        let scan_metrics = ScanMetrics::new();
        let delete_file_loader = BasicDeleteFileLoader::new(file_io.clone(), scan_metrics);

        let file_scan_tasks = setup(table_location);

        let result = delete_file_loader
            .read_delete_file(
                &file_scan_tasks[0].deletes()[0],
                file_scan_tasks[0].schema_ref(),
            )
            .await
            .unwrap();

        let result = result.try_collect::<Vec<_>>().await.unwrap();

        assert_eq!(result.len(), 1);
    }

    #[tokio::test]
    async fn test_read_encrypted_positional_delete_file() {
        use std::sync::Arc;

        use arrow_array::{Int64Array, RecordBatch, StringArray};

        use crate::arrow::delete_filter::tests::create_pos_del_schema;
        use crate::encryption::StandardKeyMetadata;
        use crate::scan::FileScanTaskDeleteFile;
        use crate::spec::{DataContentType, DataFileFormat};

        let encryption_key = b"0123456789abcdef";
        let aad_prefix = b"aad_prefix";

        let tmp_dir = TempDir::new().unwrap();
        let table_location = tmp_dir.path().to_str().unwrap();
        let file_io = FileIO::new_with_fs();

        let positional_delete_schema = create_pos_del_schema();
        let file_path_col = Arc::new(StringArray::from_iter_values(vec!["data.parquet"; 4]));
        let pos_col = Arc::new(Int64Array::from(vec![0i64, 1, 5, 10]));
        let batch = RecordBatch::try_new(positional_delete_schema.clone(), vec![
            file_path_col,
            pos_col,
        ])
        .unwrap();

        let del_path = format!("{table_location}/encrypted-pos-del.parquet");
        write_encrypted_parquet(&del_path, &batch, encryption_key, Some(aad_prefix));

        let key_metadata = StandardKeyMetadata::try_new(encryption_key)
            .unwrap()
            .with_aad_prefix(aad_prefix)
            .encode()
            .unwrap();

        let schema = Arc::new(
            Schema::builder()
                .with_schema_id(1)
                .with_fields(vec![
                    crate::spec::NestedField::required(
                        2147483546,
                        "file_path",
                        crate::spec::Type::Primitive(crate::spec::PrimitiveType::String),
                    )
                    .into(),
                    crate::spec::NestedField::required(
                        2147483545,
                        "pos",
                        crate::spec::Type::Primitive(crate::spec::PrimitiveType::Long),
                    )
                    .into(),
                ])
                .build()
                .unwrap(),
        );

        let scan_metrics = ScanMetrics::new();
        let delete_file_loader = BasicDeleteFileLoader::new(file_io, scan_metrics);

        // A known size, and an unknown size resolved before decryption.
        for file_size_in_bytes in [Some(std::fs::metadata(&del_path).unwrap().len()), None] {
            let task = FileScanTaskDeleteFile::builder()
                .with_file_path(del_path.clone())
                .with_file_size_in_bytes_opt(file_size_in_bytes)
                .with_file_type(DataContentType::PositionDeletes)
                .with_file_format(DataFileFormat::Parquet)
                .with_partition_spec_id(0)
                .with_key_metadata(Some(Box::from(key_metadata.as_ref())))
                .build()
                .unwrap();

            let result = delete_file_loader
                .read_delete_file(&task, Arc::clone(&schema))
                .await
                .unwrap();

            let batches: Vec<_> = result.try_collect().await.unwrap();
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].num_rows(), 4);
        }
    }

    #[tokio::test]
    async fn test_read_encrypted_equality_delete_file() {
        use std::collections::HashMap;
        use std::sync::Arc;

        use arrow_array::{Int64Array, RecordBatch};
        use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

        use crate::encryption::StandardKeyMetadata;
        use crate::scan::FileScanTaskDeleteFile;
        use crate::spec::{DataContentType, DataFileFormat};

        let encryption_key = b"0123456789abcdef";
        let aad_prefix = b"my-table-uuid!!";

        let tmp_dir = TempDir::new().unwrap();
        let table_location = tmp_dir.path().to_str().unwrap();
        let file_io = FileIO::new_with_fs();

        let arrow_schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false).with_metadata(
                HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), "1".to_string())]),
            ),
        ]));

        let id_col = Arc::new(Int64Array::from(vec![100i64, 200, 300]));
        let batch = RecordBatch::try_new(arrow_schema.clone(), vec![id_col]).unwrap();

        let del_path = format!("{table_location}/encrypted-eq-del.parquet");
        write_encrypted_parquet(&del_path, &batch, encryption_key, Some(aad_prefix));

        let key_metadata = StandardKeyMetadata::try_new(encryption_key)
            .unwrap()
            .with_aad_prefix(aad_prefix)
            .encode()
            .unwrap();

        let schema = Arc::new(
            Schema::builder()
                .with_schema_id(1)
                .with_fields(vec![
                    crate::spec::NestedField::required(
                        1,
                        "id",
                        crate::spec::Type::Primitive(crate::spec::PrimitiveType::Long),
                    )
                    .into(),
                ])
                .build()
                .unwrap(),
        );

        let task = FileScanTaskDeleteFile::builder()
            .with_file_path(del_path.clone())
            .with_file_size_in_bytes(std::fs::metadata(&del_path).unwrap().len())
            .with_file_type(DataContentType::EqualityDeletes)
            .with_file_format(DataFileFormat::Parquet)
            .with_partition_spec_id(0)
            .with_equality_ids(Some(vec![1]))
            .with_key_metadata(Some(Box::from(key_metadata.as_ref())))
            .build()
            .unwrap();

        let scan_metrics = ScanMetrics::new();
        let delete_file_loader = BasicDeleteFileLoader::new(file_io, scan_metrics);

        let result = delete_file_loader
            .read_delete_file(&task, schema)
            .await
            .unwrap();

        let batches: Vec<_> = result.try_collect().await.unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 3);
    }

    #[tokio::test]
    async fn test_delete_file_too_small_for_footer_fails() {
        let temp = TempDir::new().unwrap();
        let loader = BasicDeleteFileLoader::new(FileIO::new_with_fs(), ScanMetrics::new());

        // A size too small for a Parquet footer fails the read, whether it was
        // resolved from storage or supplied by the task.
        let empty = temp.path().join("empty.parquet");
        std::fs::write(&empty, []).unwrap();
        for size in [None, Some(0), Some(4)] {
            let error = loader
                .parquet_to_batch_stream(empty.to_str().unwrap(), size, None)
                .await
                .err()
                .unwrap();
            assert!(error.to_string().contains("is less than footer"), "{error}");
        }
    }

    const DATA_FILE: &str = "data.parquet";

    fn column(name: &str, field_id: i32, values: ArrayRef) -> (FieldRef, ArrayRef) {
        let field = arrow_schema::Field::new(name, values.data_type().clone(), true).with_metadata(
            HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), field_id.to_string())]),
        );
        (Arc::new(field), values)
    }

    fn paths(values: &[Option<&str>]) -> (FieldRef, ArrayRef) {
        let values = Arc::new(StringArray::from(values.to_vec()));
        column("file_path", RESERVED_FIELD_ID_DELETE_FILE_PATH, values)
    }

    fn positions(values: &[Option<i64>]) -> (FieldRef, ArrayRef) {
        let values = Arc::new(Int64Array::from(values.to_vec()));
        column("pos", RESERVED_FIELD_ID_DELETE_FILE_POS, values)
    }

    /// Writes `columns` as a Parquet file with two rows per row group, and loads its deletes of
    /// [`DATA_FILE`].
    async fn write_and_load(columns: Vec<(FieldRef, ArrayRef)>) -> Result<Vec<u64>> {
        write_and_load_with_arrow_schema(columns, None).await
    }

    /// Like [`write_and_load`], but stores `arrow_schema`, if any, in place of the encoded Arrow
    /// schema of `columns`.
    async fn write_and_load_with_arrow_schema(
        columns: Vec<(FieldRef, ArrayRef)>,
        arrow_schema: Option<String>,
    ) -> Result<Vec<u64>> {
        let (fields, arrays): (Vec<FieldRef>, Vec<_>) = columns.into_iter().unzip();
        let batch =
            RecordBatch::try_new(Arc::new(ArrowSchema::new(Fields::from(fields))), arrays).unwrap();
        let tmp_dir = TempDir::new().unwrap();
        let path = tmp_dir.path().join("deletes.parquet");
        let skip_arrow_metadata = arrow_schema.is_some();
        let key_values =
            arrow_schema.map(|s| vec![KeyValue::new(ARROW_SCHEMA_META_KEY.to_string(), s)]);
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(2))
            .set_key_value_metadata(key_values)
            .build();
        let options = ArrowWriterOptions::new()
            .with_properties(properties)
            .with_skip_arrow_metadata(skip_arrow_metadata);
        let file = std::fs::File::create(&path).unwrap();
        let mut writer = ArrowWriter::try_new_with_options(file, batch.schema(), options).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let size = std::fs::metadata(&path).unwrap().len();
        let task = FileScanTaskDeleteFile::builder()
            .with_file_path(path.to_str().unwrap().to_string())
            .with_file_size_in_bytes(size)
            .with_file_type(DataContentType::PositionDeletes)
            .with_file_format(DataFileFormat::Parquet)
            .with_partition_spec_id(0)
            .build()
            .unwrap();
        let positions =
            load_file_scoped_position_deletes(&FileIO::new_with_fs(), &task, DATA_FILE).await?;
        Ok(positions.iter().collect())
    }

    #[tokio::test]
    async fn test_load_file_scoped_position_deletes_across_row_groups() {
        let deletes = [Some(7), Some(2), Some(9), Some(7), Some(0)];
        let loaded = write_and_load(vec![paths(&[Some(DATA_FILE); 5]), positions(&deletes)]).await;
        assert_eq!(loaded.unwrap(), vec![0, 2, 7, 9]);
        let loaded = write_and_load(vec![paths(&[]), positions(&[])]).await;
        assert_eq!(loaded.unwrap(), Vec::<u64>::new());
    }

    #[tokio::test]
    async fn test_load_file_scoped_position_deletes_resolves_columns_by_field_id() {
        let row = column(
            "row",
            RESERVED_FIELD_ID_DELETE_FILE_PATH - 2,
            Arc::new(StructArray::from(vec![
                (
                    Arc::new(arrow_schema::Field::new(
                        "a",
                        arrow_schema::DataType::Int64,
                        true,
                    )),
                    Arc::new(Int64Array::from(vec![1])) as ArrayRef,
                ),
                (
                    Arc::new(arrow_schema::Field::new(
                        "b",
                        arrow_schema::DataType::Utf8,
                        true,
                    )),
                    Arc::new(StringArray::from(vec!["b"])) as ArrayRef,
                ),
            ])),
        );
        let loaded =
            write_and_load(vec![row, positions(&[Some(4)]), paths(&[Some(DATA_FILE)])]).await;
        assert_eq!(loaded.unwrap(), vec![4]);
    }

    /// Writers such as PyArrow store the Arrow type of `file_path` in the Parquet footer.
    #[tokio::test]
    async fn test_load_file_scoped_position_deletes_ignores_stored_arrow_types() {
        for data_type in [
            arrow_schema::DataType::LargeUtf8,
            arrow_schema::DataType::Utf8View,
            arrow_schema::DataType::Dictionary(
                Box::new(arrow_schema::DataType::Int32),
                Box::new(arrow_schema::DataType::Utf8),
            ),
        ] {
            let values = arrow_cast::cast(&paths(&[Some(DATA_FILE)]).1, &data_type).unwrap();
            let path = column("file_path", RESERVED_FIELD_ID_DELETE_FILE_PATH, values);
            let loaded = write_and_load(vec![path, positions(&[Some(4)])]).await;
            assert_eq!(loaded.unwrap(), vec![4], "{data_type}");
        }
    }

    /// A rewrite that keeps the footer entries can leave a stored Arrow schema that no longer fits.
    #[tokio::test]
    async fn test_load_file_scoped_position_deletes_ignores_invalid_stored_arrow_schema() {
        let other = arrow_schema::Field::new("other", arrow_schema::DataType::Int64, true);
        let other_columns = encode_arrow_schema(&ArrowSchema::new(vec![other]));
        for (case, arrow_schema) in [
            ("malformed", "not base64".to_string()),
            ("other columns", other_columns),
        ] {
            let columns = vec![paths(&[Some(DATA_FILE)]), positions(&[Some(4)])];
            let loaded = write_and_load_with_arrow_schema(columns, Some(arrow_schema)).await;
            assert_eq!(loaded.unwrap(), vec![4], "{case}");
        }
    }

    #[tokio::test]
    async fn test_load_file_scoped_position_deletes_from_encrypted_file() {
        let encryption_key = b"0123456789abcdef";
        let (fields, arrays): (Vec<FieldRef>, Vec<_>) =
            [paths(&[Some(DATA_FILE)]), positions(&[Some(4)])]
                .into_iter()
                .unzip();
        let schema = Arc::new(ArrowSchema::new(Fields::from(fields)));
        let batch = RecordBatch::try_new(schema, arrays).unwrap();
        let tmp_dir = TempDir::new().unwrap();
        let path = tmp_dir.path().join("deletes.parquet");
        let path = path.to_str().unwrap();
        write_encrypted_parquet(path, &batch, encryption_key, None);
        let key_metadata = crate::encryption::StandardKeyMetadata::try_new(encryption_key)
            .unwrap()
            .encode()
            .unwrap();

        // A missing size is looked up, and a matching `referenced_data_file` does not replace the
        // check of each row.
        let task = |referenced: &str| {
            FileScanTaskDeleteFile::builder()
                .with_file_path(path.to_string())
                .with_file_size_in_bytes_opt(None)
                .with_file_type(DataContentType::PositionDeletes)
                .with_file_format(DataFileFormat::Parquet)
                .with_partition_spec_id(0)
                .with_referenced_data_file(Some(referenced.to_string()))
                .with_key_metadata(Some(key_metadata.clone()))
                .build()
                .unwrap()
        };
        let file_io = FileIO::new_with_fs();
        let loaded = load_file_scoped_position_deletes(&file_io, &task(DATA_FILE), DATA_FILE)
            .await
            .unwrap();
        assert_eq!(loaded.iter().collect::<Vec<_>>(), vec![4]);
        let error = load_file_scoped_position_deletes(&file_io, &task("other"), "other")
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::DataInvalid);
    }

    #[tokio::test]
    async fn test_load_file_scoped_position_deletes_rejects_invalid_files() {
        let path = || paths(&[Some(DATA_FILE)]);
        let pos = || positions(&[Some(1)]);
        let unrelated = |values: ArrayRef| column("other", 1, values);
        for (case, columns) in [
            ("no path column", vec![pos()]),
            ("no position column", vec![path()]),
            ("other field ids", vec![
                unrelated(path().1),
                unrelated(pos().1),
            ]),
            ("wrong type", vec![
                path(),
                column(
                    "pos",
                    RESERVED_FIELD_ID_DELETE_FILE_POS,
                    Arc::new(StringArray::from(vec!["1"])),
                ),
            ]),
            ("wrong type without rows", vec![
                paths(&[]),
                column(
                    "pos",
                    RESERVED_FIELD_ID_DELETE_FILE_POS,
                    Arc::new(StringArray::new_null(0)),
                ),
            ]),
            ("repeated field id", vec![path(), pos(), pos()]),
            ("null path", vec![paths(&[None]), pos()]),
            ("null position", vec![path(), positions(&[None])]),
            ("negative position", vec![path(), positions(&[Some(-1)])]),
            ("other data file", vec![paths(&[Some("other")]), pos()]),
            ("two data files", vec![
                paths(&[Some(DATA_FILE), Some(DATA_FILE), Some("other")]),
                positions(&[Some(1), Some(2), Some(1)]),
            ]),
        ] {
            let error = write_and_load(columns).await.expect_err(case);
            assert_eq!(error.kind(), ErrorKind::DataInvalid, "{case}: {error}");
            assert!(
                error.to_string().contains("deletes.parquet"),
                "{case}: {error}"
            );
        }
    }

    /// The file does not exist, so these fail with another error if anything is read.
    #[tokio::test]
    async fn test_load_file_scoped_position_deletes_checks_metadata_before_reading() {
        let task = |file_type, format, referenced: Option<&str>| {
            let equality_ids = (file_type == DataContentType::EqualityDeletes).then(|| vec![1]);
            FileScanTaskDeleteFile::builder()
                .with_file_path("/missing.parquet".to_string())
                .with_file_size_in_bytes_opt(None)
                .with_file_type(file_type)
                .with_file_format(format)
                .with_partition_spec_id(0)
                .with_equality_ids(equality_ids)
                .with_referenced_data_file(referenced.map(str::to_string))
                .build()
                .unwrap()
        };
        let position = DataContentType::PositionDeletes;
        let equality = DataContentType::EqualityDeletes;
        for (task, kind, message) in [
            (
                task(equality, DataFileFormat::Parquet, None),
                ErrorKind::FeatureUnsupported,
                "Expected a Parquet position delete file",
            ),
            (
                task(position, DataFileFormat::Avro, None),
                ErrorKind::FeatureUnsupported,
                "Expected a Parquet position delete file",
            ),
            (
                task(position, DataFileFormat::Parquet, Some("other")),
                ErrorKind::DataInvalid,
                "deletes rows of other",
            ),
        ] {
            let error = load_file_scoped_position_deletes(&FileIO::new_with_fs(), &task, DATA_FILE)
                .await
                .unwrap_err();
            assert_eq!(error.kind(), kind, "{error}");
            assert!(error.message().contains(message), "{error}");
        }
    }
}
