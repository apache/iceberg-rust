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

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions, StructArray};
use arrow_schema::{FieldRef, Fields, Schema as ArrowSchema, SchemaRef as ArrowSchemaRef};
use futures::{StreamExt, TryStreamExt};
use parquet::arrow::{PARQUET_FIELD_ID_META_KEY, ParquetRecordBatchStreamBuilder};

use crate::arrow::ArrowReader;
use crate::arrow::reader::ParquetReadOptions;
use crate::arrow::record_batch_transformer::RecordBatchTransformerBuilder;
use crate::arrow::scan_metrics::ScanMetrics;
use crate::arrow::schema::try_get_field_id_from_metadata;
use crate::io::FileIO;
use crate::scan::{ArrowRecordBatchStream, FileScanTaskDeleteFile};
use crate::spec::{Schema, SchemaRef, prune_columns};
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

        let (parquet_file_reader, arrow_metadata) = ArrowReader::open_parquet_file(
            data_file_path,
            &self.file_io,
            file_size_in_bytes,
            parquet_read_options,
            self.scan_metrics.bytes_read_counter(),
            key_metadata,
        )
        .await?;

        let record_batch_stream =
            ParquetRecordBatchStreamBuilder::new_with_metadata(parquet_file_reader, arrow_metadata)
                .build()?
                .map_err(|e| Error::new(ErrorKind::Unexpected, format!("{e}")));

        Ok(Box::pin(record_batch_stream) as ArrowRecordBatchStream)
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
            slot => {
                let nesting = EqualityColumnNesting::try_new(batch.schema(), &delete_schema)?;
                validate_equality_delete_field_ids(nesting.output_schema(), &delete_schema)?;
                slot.insert(nesting)
            }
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

    fn output_schema(&self) -> &ArrowSchema {
        self.output
            .as_ref()
            .map_or(self.input_schema.as_ref(), |(schema, _)| schema.as_ref())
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

fn validate_equality_delete_field_ids(
    batch_schema: &ArrowSchema,
    delete_schema: &Schema,
) -> Result<()> {
    fn collect_field_ids(fields: &Fields, ids: &mut HashSet<i32>) -> Result<()> {
        for field in fields {
            let Some(id) = try_get_field_id_from_metadata(field)? else {
                continue;
            };
            ids.insert(id);
            if let arrow_schema::DataType::Struct(children) = field.data_type() {
                collect_field_ids(children, ids)?;
            }
        }
        Ok(())
    }

    fn check_required_field_ids(
        fields: &[crate::spec::NestedFieldRef],
        present_ids: &HashSet<i32>,
    ) -> Result<()> {
        for field in fields {
            if !present_ids.contains(&field.id) {
                return Err(Error::new(
                    ErrorKind::DataInvalid,
                    format!(
                        "Equality delete file is missing field id {} for field '{}'",
                        field.id, field.name
                    ),
                ));
            }
            if let crate::spec::Type::Struct(struct_type) = field.field_type.as_ref() {
                check_required_field_ids(struct_type.fields(), present_ids)?;
            }
        }
        Ok(())
    }

    let mut present_ids = HashSet::new();
    collect_field_ids(batch_schema.fields(), &mut present_ids)?;
    check_required_field_ids(delete_schema.as_struct().fields(), &present_ids)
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
    use tempfile::TempDir;

    use super::*;
    use crate::arrow::delete_filter::tests::setup;
    use crate::arrow::test_utils::write_encrypted_parquet;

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

    #[tokio::test]
    async fn test_equality_delete_missing_field_ids_fails() {
        use std::collections::HashMap;
        use std::sync::Arc;

        use arrow_array::{Int32Array, RecordBatch, StructArray};
        use arrow_schema::{DataType, Field, Fields, Schema as ArrowSchema};
        use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

        use crate::spec::{NestedField, PrimitiveType, Schema, StructType, Type};

        let run_stream = |batch: RecordBatch, delete_schema: Arc<Schema>| async move {
            let input = Box::pin(futures::stream::iter(vec![Ok(batch)])) as ArrowRecordBatchStream;
            let stream = evolve_equality_delete_stream(input, delete_schema)?;
            stream.try_collect::<Vec<_>>().await
        };

        let optional_schema = Arc::new(
            Schema::builder()
                .with_schema_id(1)
                .with_fields(vec![
                    NestedField::optional(1, "x", Type::Primitive(PrimitiveType::Int)).into(),
                ])
                .build()
                .unwrap(),
        );
        let optional_batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![Field::new(
                "x",
                DataType::Int32,
                true,
            )])),
            vec![Arc::new(Int32Array::from(vec![Some(1)]))],
        )
        .unwrap();
        let err = run_stream(optional_batch, optional_schema.clone())
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::DataInvalid);

        let required_schema = Arc::new(
            Schema::builder()
                .with_schema_id(1)
                .with_fields(vec![
                    NestedField::required(1, "x", Type::Primitive(PrimitiveType::Int)).into(),
                ])
                .build()
                .unwrap(),
        );
        let required_batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![Field::new(
                "x",
                DataType::Int32,
                false,
            )])),
            vec![Arc::new(Int32Array::from(vec![1]))],
        )
        .unwrap();
        let err = run_stream(required_batch, required_schema)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::DataInvalid);

        let nested_schema = Arc::new(
            Schema::builder()
                .with_schema_id(1)
                .with_fields(vec![
                    NestedField::optional(
                        2,
                        "s",
                        Type::Struct(StructType::new(vec![
                            NestedField::optional(3, "f", Type::Primitive(PrimitiveType::Int))
                                .into(),
                        ])),
                    )
                    .into(),
                ])
                .build()
                .unwrap(),
        );
        let f_with_id = Arc::new(Field::new("f", DataType::Int32, true).with_metadata(
            HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), "3".to_string())]),
        ));
        let struct_children = Fields::from(vec![f_with_id]);
        let struct_array = StructArray::new(
            struct_children.clone(),
            vec![Arc::new(Int32Array::from(vec![Some(7)]))],
            None,
        );
        let nested_batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![Field::new(
                "s",
                DataType::Struct(struct_children),
                true,
            )])),
            vec![Arc::new(struct_array)],
        )
        .unwrap();
        let err = run_stream(nested_batch, nested_schema).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::DataInvalid);

        let with_extra_batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                Field::new("x", DataType::Int32, true).with_metadata(HashMap::from([(
                    PARQUET_FIELD_ID_META_KEY.to_string(),
                    "1".to_string(),
                )])),
                Field::new("extra", DataType::Int32, true),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![Some(1)])),
                Arc::new(Int32Array::from(vec![Some(99)])),
            ],
        )
        .unwrap();
        let batches = run_stream(with_extra_batch, optional_schema).await.unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_columns(), 1);
    }
}
