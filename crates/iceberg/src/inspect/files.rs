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

use std::collections::HashMap;
use std::ops::Deref;
use std::sync::Arc;

use arrow_array::builder::{Int32Builder, Int64Builder, ListBuilder};
use arrow_array::{
    ArrayRef, BinaryArray, Int32Array, Int64Array, MapArray, RecordBatch, StringArray, StructArray,
};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{DataType, FieldRef, Schema as ArrowSchema};
use futures::{StreamExt, stream};

use super::readable_metrics::{readable_metrics_array, readable_metrics_schema};
use crate::arrow::{datum_array, schema_to_arrow_schema};
use crate::partitioning::compute_unified_partition_type;
use crate::scan::ArrowRecordBatchStream;
use crate::spec::{
    DataFile, Datum, ListType, Literal, MapType, NestedField, NestedFieldRef, PrimitiveType,
    Schema, StructType, Type,
};
use crate::table::Table;
use crate::{Error, ErrorKind, Result};

/// Files table.
pub struct FilesTable<'a> {
    table: &'a Table,
}

impl<'a> FilesTable<'a> {
    /// Create a new Files table instance.
    pub fn new(table: &'a Table) -> Self {
        Self { table }
    }

    /// Returns the Iceberg schema for the files table.
    pub fn schema(&self) -> Result<Schema> {
        let mut fields = vec![
            NestedField::new(134, "content", Type::Primitive(PrimitiveType::Int), false).with_doc("Contents of the file: 0=data, 1=position deletes, 2=equality deletes"),
            NestedField::new(100, "file_path", Type::Primitive(PrimitiveType::String), true).with_doc("Location URI with FS scheme"),
            NestedField::new(101, "file_format", Type::Primitive(PrimitiveType::String), true).with_doc("File format name: avro, orc, or parquet"),
            NestedField::new(
                103,
                "record_count",
                Type::Primitive(PrimitiveType::Long),
                true,
            ).with_doc("Number of records in the file"),
            NestedField::new(
                104,
                "file_size_in_bytes",
                Type::Primitive(PrimitiveType::Long),
                true,
            ).with_doc("Total file size in bytes"),
            NestedField::new(
                108,
                "column_sizes",
                Type::Map(MapType::new(
                    NestedField::required(117, "key", Type::Primitive(PrimitiveType::Int))
                        .into(),
                    NestedField::required(118, "value", Type::Primitive(PrimitiveType::Long))
                        .into(),
                )),
                false,
            ).with_doc("Map of column id to total size on disk"),
            NestedField::new(
                109,
                "value_counts",
                Type::Map(MapType::new(
                    NestedField::required(119, "key", Type::Primitive(PrimitiveType::Int))
                        .into(),
                    NestedField::required(120, "value", Type::Primitive(PrimitiveType::Long))
                        .into(),
                )),
                false,
            ).with_doc("Map of column id to total count, including null and NaN"),
            NestedField::new(
                110,
                "null_value_counts",
                Type::Map(MapType::new(
                    NestedField::required(121, "key", Type::Primitive(PrimitiveType::Int))
                        .into(),
                    NestedField::required(122, "value", Type::Primitive(PrimitiveType::Long))
                        .into(),
                )),
                false,
            ).with_doc("Map of column id to null value count"),
            NestedField::new(
                137,
                "nan_value_counts",
                Type::Map(MapType::new(
                    NestedField::required(138, "key", Type::Primitive(PrimitiveType::Int))
                        .into(),
                    NestedField::required(139, "value", Type::Primitive(PrimitiveType::Long))
                        .into(),
                )),
                false,
            ).with_doc("Map of column id to number of NaN values in the column"),
            NestedField::new(
                125,
                "lower_bounds",
                Type::Map(MapType::new(
                    NestedField::required(126, "key", Type::Primitive(PrimitiveType::Int))
                        .into(),
                    NestedField::required(127, "value", Type::Primitive(PrimitiveType::Binary))
                        .into(),
                )),
                false,
            ).with_doc("Map of column id to lower bound"),
            NestedField::new(
                128,
                "upper_bounds",
                Type::Map(MapType::new(
                    NestedField::required(129, "key", Type::Primitive(PrimitiveType::Int))
                        .into(),
                    NestedField::required(130, "value", Type::Primitive(PrimitiveType::Binary))
                        .into(),
                )),
                false,
            ).with_doc("Map of column id to upper bound"),
            NestedField::new(
                131,
                "key_metadata",
                Type::Primitive(PrimitiveType::Binary),
                false
            ).with_doc("Encryption key metadata blob"),
            NestedField::new(
                132,
                "split_offsets",
                Type::List(ListType::new(
                    Arc::new(NestedField::new(133, "element", Type::Primitive(PrimitiveType::Long), true))
                )),
                false
            ).with_doc("Splittable offsets"),
            NestedField::new(
                135,
                "equality_ids",
                Type::List(ListType::new(
                    Arc::new(NestedField::new(136, "element", Type::Primitive(PrimitiveType::Int), true))
                )),
                false
            ).with_doc("Equality comparison field IDs"),
            NestedField::new(
                140,
                "sort_order_id",
                Type::Primitive(PrimitiveType::Int),
                false
            ).with_doc("Sort order ID"),
            NestedField::new(
                141,
                "spec_id",
                Type::Primitive(PrimitiveType::Int),
                false
            ).with_doc("Partition spec ID"),
            NestedField::new(
                142,
                "first_row_id",
                Type::Primitive(PrimitiveType::Long),
                false
            ).with_doc("The first row ID assigned to the first row in the data file"),
            NestedField::new(
                143,
                "referenced_data_file",
                Type::Primitive(PrimitiveType::String),
                false
            ).with_doc("Fully qualified location (URI with FS scheme) of a data file that all deletes reference"),
            NestedField::new(
                144,
                "content_offset",
                Type::Primitive(PrimitiveType::Long),
                false
            ).with_doc("The offset in the file where the content starts"),
            NestedField::new(
                145,
                "content_size_in_bytes",
                Type::Primitive(PrimitiveType::Long),
                false
            ).with_doc("The length of referenced content stored in the file"),
        ];

        let partition_type = compute_unified_partition_type(
            self.table
                .metadata()
                .partition_specs
                .values()
                .map(|spec| spec.deref()),
            self.table.metadata().current_schema(),
        )?;

        if !partition_type.fields().is_empty() {
            fields.push(
                NestedField::new(102, "partition", Type::Struct(partition_type), true)
                    .with_doc("Partition data tuple, schema based on the partition spec"),
            );
        }

        let base_schema = Schema::builder()
            .with_fields(fields.into_iter().map(NestedFieldRef::from))
            .build()?;

        // Built from the complete base schema so that the ids it allocates, which start
        // above the base schema's highest field id, cannot collide with a base field id.
        let readable_metrics =
            readable_metrics_schema(self.table.metadata().current_schema(), &base_schema)?;

        base_schema
            .into_builder()
            .with_fields([readable_metrics])
            .build()
    }

    /// Scans the files table.
    ///
    /// Reports every live file — data and delete alike — of the current snapshot, one row
    /// each, in manifest order. Emits one record batch per manifest, as Java's
    /// `BaseFilesTable` plans one task per manifest.
    pub async fn scan(&self) -> Result<ArrowRecordBatchStream> {
        let schema = self.schema()?;
        let arrow_schema = Arc::new(schema_to_arrow_schema(&schema)?);

        let Some(snapshot) = self.table.metadata().current_snapshot() else {
            // Nothing has been written yet, so there are no files to describe.
            return Ok(stream::empty().boxed());
        };

        let manifest_list = self
            .table
            .object_cache()
            .get_manifest_list(snapshot, &self.table.metadata_ref())
            .await?;

        let partition_positions = self.partition_field_positions();
        let mut batches = Vec::with_capacity(manifest_list.entries().len());

        for manifest_file in manifest_list.entries() {
            let manifest = self
                .table
                .object_cache()
                .get_manifest(manifest_file)
                .await?;

            // A deleted entry describes a file the current snapshot no longer contains, so
            // only live entries are rows of this table. Matches `BaseFilesTable`, which
            // reads its manifests with `liveEntries`.
            let files: Vec<DataFile> = manifest
                .entries()
                .iter()
                .filter(|entry| entry.is_alive())
                .map(|entry| entry.data_file().clone())
                .collect();

            if files.is_empty() {
                continue;
            }
            batches.push(self.batch(&schema, &arrow_schema, &partition_positions, &files)?);
        }

        Ok(stream::iter(batches.into_iter().map(Ok)).boxed())
    }

    /// Builds the rows for one manifest's files.
    fn batch(
        &self,
        schema: &Schema,
        arrow_schema: &Arc<ArrowSchema>,
        partition_positions: &HashMap<i32, HashMap<i32, usize>>,
        files: &[DataFile],
    ) -> Result<RecordBatch> {
        // Driving the columns off the Arrow schema keeps their order and their types in step
        // with `schema()` by construction.
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(arrow_schema.fields().len());
        for field in arrow_schema.fields() {
            columns.push(self.column(schema, field, partition_positions, files)?);
        }

        Ok(RecordBatch::try_new(arrow_schema.clone(), columns)?)
    }

    fn column(
        &self,
        schema: &Schema,
        field: &FieldRef,
        partition_positions: &HashMap<i32, HashMap<i32, usize>>,
        files: &[DataFile],
    ) -> Result<ArrayRef> {
        Ok(match field.name().as_str() {
            "content" => Arc::new(Int32Array::from_iter_values(
                files.iter().map(|file| file.content_type() as i32),
            )),
            "file_path" => Arc::new(StringArray::from_iter_values(
                files.iter().map(DataFile::file_path),
            )),
            // Lowercase, as this crate spells the format everywhere else. Java's files table
            // reports the uppercase enum name instead.
            "file_format" => Arc::new(StringArray::from_iter_values(
                files.iter().map(|file| file.file_format().to_string()),
            )),
            "record_count" => counts_column(files, field.name(), DataFile::record_count)?,
            "file_size_in_bytes" => {
                counts_column(files, field.name(), DataFile::file_size_in_bytes)?
            }
            "column_sizes" => counts_map(field, files, DataFile::column_sizes)?,
            "value_counts" => counts_map(field, files, DataFile::value_counts)?,
            "null_value_counts" => counts_map(field, files, DataFile::null_value_counts)?,
            "nan_value_counts" => counts_map(field, files, DataFile::nan_value_counts)?,
            "lower_bounds" => bounds_map(field, files, DataFile::lower_bounds)?,
            "upper_bounds" => bounds_map(field, files, DataFile::upper_bounds)?,
            "key_metadata" => Arc::new(BinaryArray::from_iter(
                files.iter().map(DataFile::key_metadata),
            )),
            "split_offsets" => {
                let mut offsets = ListBuilder::new(Int64Builder::new())
                    .with_field(element_field(field, "split_offsets")?);
                for file in files {
                    match file.split_offsets() {
                        Some(values) => {
                            offsets.values().append_slice(values);
                            offsets.append(true);
                        }
                        None => offsets.append_null(),
                    }
                }
                Arc::new(offsets.finish())
            }
            "equality_ids" => {
                let mut ids = ListBuilder::new(Int32Builder::new())
                    .with_field(element_field(field, "equality_ids")?);
                for file in files {
                    match file.equality_ids() {
                        Some(values) => {
                            ids.values().append_slice(&values);
                            ids.append(true);
                        }
                        None => ids.append_null(),
                    }
                }
                Arc::new(ids.finish())
            }
            "sort_order_id" => Arc::new(Int32Array::from_iter(
                files.iter().map(DataFile::sort_order_id),
            )),
            "spec_id" => Arc::new(Int32Array::from_iter_values(
                files.iter().map(|file| file.partition_spec_id),
            )),
            "first_row_id" => Arc::new(Int64Array::from_iter(
                files.iter().map(DataFile::first_row_id),
            )),
            "referenced_data_file" => Arc::new(StringArray::from_iter(
                files.iter().map(DataFile::referenced_data_file),
            )),
            "content_offset" => Arc::new(Int64Array::from_iter(
                files.iter().map(DataFile::content_offset),
            )),
            "content_size_in_bytes" => Arc::new(Int64Array::from_iter(
                files.iter().map(DataFile::content_size_in_bytes),
            )),
            "partition" => {
                let partition_type = schema
                    .field_by_name("partition")
                    .and_then(|partition| match &*partition.field_type {
                        Type::Struct(struct_type) => Some(struct_type),
                        _ => None,
                    })
                    .ok_or_else(|| {
                        Error::new(
                            ErrorKind::Unexpected,
                            "The files table schema has no partition struct",
                        )
                    })?;
                partition_column(field, partition_type, partition_positions, files)?
            }
            "readable_metrics" => {
                let readable_metrics =
                    schema.field_by_name("readable_metrics").ok_or_else(|| {
                        Error::new(
                            ErrorKind::Unexpected,
                            "The files table schema has no readable_metrics field",
                        )
                    })?;
                readable_metrics_array(
                    self.table.metadata().current_schema(),
                    readable_metrics,
                    files,
                )?
            }
            other => {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    format!("The files table has no column {other} to scan"),
                ));
            }
        })
    }

    /// For every partition spec, where each of its partition fields sits in the partition
    /// tuple of a file written under it, keyed by partition field id.
    ///
    /// A file's partition tuple follows its own spec, while the `partition` column follows
    /// the type unified across every spec, so the two are lined up by field id.
    fn partition_field_positions(&self) -> HashMap<i32, HashMap<i32, usize>> {
        self.table
            .metadata()
            .partition_specs
            .iter()
            .map(|(spec_id, spec)| {
                let positions = spec
                    .fields()
                    .iter()
                    .enumerate()
                    .map(|(position, field)| (field.field_id, position))
                    .collect();
                (*spec_id, positions)
            })
            .collect()
    }
}

/// Builds the unified `partition` struct column.
///
/// A field a file's own spec does not have — because the spec predates it, or postdates its
/// removal — is null for that file.
fn partition_column(
    field: &FieldRef,
    partition_type: &StructType,
    partition_positions: &HashMap<i32, HashMap<i32, usize>>,
    files: &[DataFile],
) -> Result<ArrayRef> {
    let arrow_fields = match field.data_type() {
        DataType::Struct(fields) => fields.clone(),
        other => {
            return Err(Error::new(
                ErrorKind::Unexpected,
                format!("The partition column is not a struct: {other}"),
            ));
        }
    };

    let mut columns = Vec::with_capacity(arrow_fields.len());
    for (partition_field, arrow_field) in partition_type.fields().iter().zip(arrow_fields.iter()) {
        let field_type = partition_field
            .field_type
            .as_primitive_type()
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::DataInvalid,
                    format!(
                        "Partition field {} is not of a primitive type",
                        partition_field.name
                    ),
                )
            })?;

        columns.push(datum_array(
            arrow_field.data_type(),
            files.iter().map(|file| {
                partition_value(file, partition_field.id, partition_positions)
                    .map(|literal| Datum::new(field_type.clone(), literal.clone()))
            }),
        )?);
    }

    Ok(Arc::new(
        StructArray::try_new_with_length(arrow_fields, columns, None, files.len()).map_err(
            |e| {
                Error::new(
                    ErrorKind::Unexpected,
                    "Failed to build the partition column",
                )
                .with_source(e)
            },
        )?,
    ))
}

/// The value a file carries for the partition field `field_id`, if its spec has that field
/// and the value is a primitive.
fn partition_value<'a>(
    file: &'a DataFile,
    field_id: i32,
    partition_positions: &HashMap<i32, HashMap<i32, usize>>,
) -> Option<&'a crate::spec::PrimitiveLiteral> {
    let position = *partition_positions
        .get(&file.partition_spec_id)?
        .get(&field_id)?;

    match file.partition().fields().get(position)?.as_ref()? {
        Literal::Primitive(literal) => Some(literal),
        // Partition values are always primitives; anything else is not a partition value.
        _ => None,
    }
}

/// Builds a column from a per-file count, e.g. `record_count`.
fn counts_column(files: &[DataFile], name: &str, count: fn(&DataFile) -> u64) -> Result<ArrayRef> {
    let mut counts = Vec::with_capacity(files.len());
    for file in files {
        counts.push(to_i64(count(file), name)?);
    }
    Ok(Arc::new(Int64Array::from(counts)))
}

/// Builds a `map<int, long>` column from a per-file metric map, e.g. `column_sizes`.
///
/// A file that tracks no metric for a column simply has no entry for it; a file that tracks
/// none at all gets an empty map rather than a null, because a [`DataFile`] does not
/// distinguish an absent metric map from an empty one.
fn counts_map(
    field: &FieldRef,
    files: &[DataFile],
    metric: fn(&DataFile) -> &HashMap<i32, u64>,
) -> Result<ArrayRef> {
    let mut offsets = Vec::with_capacity(files.len() + 1);
    offsets.push(0);
    let mut keys = Vec::new();
    let mut values = Vec::new();

    for file in files {
        for (field_id, count) in in_key_order(metric(file)) {
            keys.push(field_id);
            values.push(to_i64(*count, field.name())?);
        }
        offsets.push(i32::try_from(keys.len()).map_err(|_| {
            Error::new(
                ErrorKind::DataInvalid,
                format!(
                    "Column {} has more entries than an i32 can offset",
                    field.name()
                ),
            )
        })?);
    }

    map_array(field, offsets, vec![
        Arc::new(Int32Array::from(keys)),
        Arc::new(Int64Array::from(values)),
    ])
}

/// Builds a `map<int, binary>` column of bounds, e.g. `lower_bounds`.
///
/// The bounds are re-encoded to the single-value serialization they were read from, since
/// this column reports them raw; `readable_metrics` is where they are reported decoded.
fn bounds_map(
    field: &FieldRef,
    files: &[DataFile],
    bounds: fn(&DataFile) -> &HashMap<i32, Datum>,
) -> Result<ArrayRef> {
    let mut offsets = Vec::with_capacity(files.len() + 1);
    offsets.push(0);
    let mut keys = Vec::new();
    let mut values: Vec<Vec<u8>> = Vec::new();

    for file in files {
        for (field_id, bound) in in_key_order(bounds(file)) {
            keys.push(field_id);
            values.push(bound.to_bytes()?.to_vec());
        }
        offsets.push(i32::try_from(keys.len()).map_err(|_| {
            Error::new(
                ErrorKind::DataInvalid,
                format!(
                    "Column {} has more entries than an i32 can offset",
                    field.name()
                ),
            )
        })?);
    }

    map_array(field, offsets, vec![
        Arc::new(Int32Array::from(keys)),
        Arc::new(BinaryArray::from_iter_values(values)),
    ])
}

/// Assembles a map column from its entries, typed by the target `field` so that the result
/// matches the files table schema exactly.
fn map_array(field: &FieldRef, offsets: Vec<i32>, entries: Vec<ArrayRef>) -> Result<ArrayRef> {
    let (entry_field, ordered) = match field.data_type() {
        DataType::Map(entry_field, ordered) => (entry_field, *ordered),
        other => {
            return Err(Error::new(
                ErrorKind::Unexpected,
                format!("Column {} is not a map: {other}", field.name()),
            ));
        }
    };
    let entry_fields = match entry_field.data_type() {
        DataType::Struct(fields) => fields.clone(),
        other => {
            return Err(Error::new(
                ErrorKind::Unexpected,
                format!(
                    "The entries of column {} are not structs: {other}",
                    field.name()
                ),
            ));
        }
    };

    let entries = StructArray::try_new(entry_fields, entries, None).map_err(|e| {
        Error::new(
            ErrorKind::Unexpected,
            format!("Failed to build the entries of column {}", field.name()),
        )
        .with_source(e)
    })?;

    let map = MapArray::try_new(
        entry_field.clone(),
        OffsetBuffer::new(offsets.into()),
        entries,
        None,
        ordered,
    )
    .map_err(|e| {
        Error::new(
            ErrorKind::Unexpected,
            format!("Failed to build column {}", field.name()),
        )
        .with_source(e)
    })?;

    Ok(Arc::new(map))
}

/// The element field of a list column, to type a [`ListBuilder`]'s output as the files table
/// schema expects.
fn element_field(field: &FieldRef, name: &str) -> Result<FieldRef> {
    match field.data_type() {
        DataType::List(element) => Ok(element.clone()),
        other => Err(Error::new(
            ErrorKind::Unexpected,
            format!("Column {name} is not a list: {other}"),
        )),
    }
}

/// The entries of a metric map in field id order.
///
/// The maps are `HashMap`s, so leaving them in iteration order would make the column's
/// contents differ from scan to scan.
fn in_key_order<V>(map: &HashMap<i32, V>) -> Vec<(i32, &V)> {
    let mut entries: Vec<(i32, &V)> = map.iter().map(|(id, value)| (*id, value)).collect();
    entries.sort_unstable_by_key(|(id, _)| *id);
    entries
}

/// Iceberg counts and sizes are unsigned where Arrow's are signed. One that does not fit is
/// corrupt metadata rather than something to report as null.
fn to_i64(value: u64, name: &str) -> Result<i64> {
    i64::try_from(value).map_err(|_| {
        Error::new(
            ErrorKind::DataInvalid,
            format!("Value {value} of column {name} does not fit in an i64"),
        )
    })
}

#[cfg(test)]
mod tests {
    use arrow_array::{Array, ListArray};
    use futures::TryStreamExt;

    use super::*;
    use crate::arrow::schema_to_arrow_schema;
    use crate::spec::{DataContentType, DataFileBuilder, DataFileFormat, Struct};
    use crate::test_utils::scan::TableTestFixture;

    /// The fixture's current schema is `x, y, z, i64: long`, `a: string`, `dbl: double`,
    /// `i32: int`, `bool: boolean`, and it is partitioned by `x` (partition field id 1000).
    fn files_table_schema() -> Schema {
        FilesTable::new(&TableTestFixture::new().table)
            .schema()
            .unwrap()
    }

    fn as_struct(field: &NestedFieldRef) -> &StructType {
        match &*field.field_type {
            Type::Struct(struct_type) => struct_type,
            other => panic!("expected a struct, got {other}"),
        }
    }

    #[test]
    fn test_readable_metrics_is_the_last_field() {
        let schema = files_table_schema();
        let fields = schema.as_struct().fields();

        let readable_metrics = fields.last().unwrap();
        assert_eq!(readable_metrics.name, "readable_metrics");

        let columns: Vec<&str> = as_struct(readable_metrics)
            .fields()
            .iter()
            .map(|field| field.name.as_str())
            .collect();
        assert_eq!(columns, vec![
            "a", "bool", "dbl", "i32", "i64", "x", "y", "z"
        ]);
    }

    #[test]
    fn test_readable_metrics_column_subfields() {
        let schema = files_table_schema();
        let readable_metrics = schema.field_by_name("readable_metrics").unwrap();
        let column = as_struct(readable_metrics).field_by_name("a").unwrap();
        let metrics = as_struct(column);

        let subfields: Vec<(&str, &Type)> = metrics
            .fields()
            .iter()
            .map(|field| (field.name.as_str(), &*field.field_type))
            .collect();
        assert_eq!(subfields, vec![
            ("column_size", &Type::Primitive(PrimitiveType::Long)),
            ("value_count", &Type::Primitive(PrimitiveType::Long)),
            ("null_value_count", &Type::Primitive(PrimitiveType::Long)),
            ("nan_value_count", &Type::Primitive(PrimitiveType::Long)),
            // Bounds take the data column's own type.
            ("lower_bound", &Type::Primitive(PrimitiveType::String)),
            ("upper_bound", &Type::Primitive(PrimitiveType::String)),
        ]);
    }

    /// The fixture is partitioned, so the base schema's highest field id comes from the
    /// partition struct (1000), not from the fixed base fields (145).
    #[test]
    fn test_readable_metrics_ids_clear_the_partition_field_ids() {
        let schema = files_table_schema();

        // `Schema::build` rejects duplicate field ids, so reaching here already proves the
        // allocated ids are unique within the whole files table schema.
        assert!(schema.field_by_name("partition").is_some());

        let readable_metrics = schema.field_by_name("readable_metrics").unwrap();
        for column in as_struct(readable_metrics).fields() {
            assert!(column.id > 1000, "{} has id {}", column.name, column.id);
            for metric in as_struct(column).fields() {
                assert!(
                    metric.id > 1000,
                    "{}.{} has id {}",
                    column.name,
                    metric.name,
                    metric.id
                );
            }
        }
    }

    #[test]
    fn test_schema_converts_to_arrow() {
        let schema = files_table_schema();
        let arrow_schema = schema_to_arrow_schema(&schema).unwrap();

        assert_eq!(
            arrow_schema.fields().len(),
            schema.as_struct().fields().len()
        );
        assert!(arrow_schema.field_with_name("readable_metrics").is_ok());
    }

    fn column_of<'a>(batch: &'a RecordBatch, name: &str) -> &'a ArrayRef {
        batch
            .column_by_name(name)
            .unwrap_or_else(|| panic!("no column {name}"))
    }

    fn struct_column(batch: &RecordBatch, name: &str) -> StructArray {
        column_of(batch, name)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap()
            .clone()
    }

    fn field_of(array: &StructArray, name: &str) -> ArrayRef {
        array
            .column_by_name(name)
            .unwrap_or_else(|| panic!("no field {name}"))
            .clone()
    }

    fn strings_of(batch: &RecordBatch, name: &str) -> Vec<Option<String>> {
        let array = column_of(batch, name)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .clone();
        (0..array.len())
            .map(|row| (!array.is_null(row)).then(|| array.value(row).to_string()))
            .collect()
    }

    fn i64s_of(array: &ArrayRef) -> Vec<Option<i64>> {
        let array = array.as_any().downcast_ref::<Int64Array>().unwrap();
        (0..array.len())
            .map(|row| (!array.is_null(row)).then(|| array.value(row)))
            .collect()
    }

    /// The `field_id -> value` entries of one row of a `map<int, long>` column.
    fn count_entries(batch: &RecordBatch, name: &str, row: usize) -> Vec<(i32, i64)> {
        let map = column_of(batch, name)
            .as_any()
            .downcast_ref::<MapArray>()
            .unwrap()
            .clone();
        let entries = map.value(row);
        let keys = entries
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .clone();
        let values = entries
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .clone();
        (0..keys.len())
            .map(|entry| (keys.value(entry), values.value(entry)))
            .collect()
    }

    /// The `field_id -> bytes` entries of one row of a `map<int, binary>` column.
    fn bound_entries(batch: &RecordBatch, name: &str, row: usize) -> Vec<(i32, Vec<u8>)> {
        let map = column_of(batch, name)
            .as_any()
            .downcast_ref::<MapArray>()
            .unwrap()
            .clone();
        let entries = map.value(row);
        let keys = entries
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .clone();
        let values = entries
            .column(1)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap()
            .clone();
        (0..keys.len())
            .map(|entry| (keys.value(entry), values.value(entry).to_vec()))
            .collect()
    }

    #[tokio::test]
    async fn test_scan_reports_only_live_files() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;

        let batches: Vec<RecordBatch> = fixture
            .table
            .inspect()
            .files()
            .scan()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        // One manifest, so one batch. Of its three entries the deleted one — 2.parquet — is
        // not a file of the current snapshot.
        assert_eq!(batches.len(), 1);
        let batch = &batches[0];
        assert_eq!(batch.num_rows(), 2);

        let paths = strings_of(batch, "file_path");
        assert!(
            paths[0].as_ref().unwrap().ends_with("/1.parquet"),
            "unexpected path {:?}",
            paths[0]
        );
        assert!(
            paths[1].as_ref().unwrap().ends_with("/3.parquet"),
            "unexpected path {:?}",
            paths[1]
        );

        assert_eq!(strings_of(batch, "file_format"), vec![
            Some("parquet".to_string()),
            Some("parquet".to_string()),
        ]);
        assert_eq!(i64s_of(column_of(batch, "record_count")), vec![
            Some(1),
            Some(1)
        ]);

        // The fixture partitions by `x`: 1.parquet holds 100, 3.parquet holds 300.
        let partition = struct_column(batch, "partition");
        assert_eq!(i64s_of(&field_of(&partition, "x")), vec![
            Some(100),
            Some(300)
        ]);

        // The fixture's files carry no metrics, so the maps are empty and every readable
        // metric is null.
        assert!(count_entries(batch, "column_sizes", 0).is_empty());
        let readable_metrics = struct_column(batch, "readable_metrics");
        let x_metrics = field_of(&readable_metrics, "x");
        let x_metrics = x_metrics.as_any().downcast_ref::<StructArray>().unwrap();
        for metric in x_metrics.columns() {
            assert!(metric.is_null(0) && metric.is_null(1));
        }
    }

    #[tokio::test]
    async fn test_scan_without_a_snapshot_is_empty() {
        let table = TableTestFixture::new_empty().table;

        let batches: Vec<RecordBatch> = table
            .inspect()
            .files()
            .scan()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        assert!(batches.is_empty());
    }

    /// The metrics, list and partition columns, exercised through the batch builder so that
    /// the files can carry values a fixture manifest does not.
    #[tokio::test]
    async fn test_batch_columns() {
        // Specs 0 (`x`), 1 (`x`, `a_trunc_3`) and 2 (`x`, `a_trunc_3`, `z_bucket_32`), so the
        // unified partition type has all three fields.
        let table = TableTestFixture::new_with_partition_evolution().table;
        let files_table = FilesTable::new(&table);
        let schema = files_table.schema().unwrap();
        let arrow_schema = Arc::new(schema_to_arrow_schema(&schema).unwrap());

        let files = vec![
            DataFileBuilder::default()
                .content(DataContentType::Data)
                .file_format(DataFileFormat::Parquet)
                .file_path("s3://bucket/1.parquet".to_string())
                .file_size_in_bytes(1024)
                .record_count(10)
                .partition_spec_id(2)
                .partition(Struct::from_iter([
                    Some(Literal::long(100)),
                    Some(Literal::string("apa")),
                    Some(Literal::int(27)),
                ]))
                // Deliberately not in field id order, to show the column is sorted.
                .column_sizes(HashMap::from([(4, 256), (1, 512)]))
                .value_counts(HashMap::from([(1, 10)]))
                .lower_bounds(HashMap::from([(1, Datum::long(1))]))
                .upper_bounds(HashMap::from([(1, Datum::long(99))]))
                .split_offsets(Some(vec![0, 512]))
                .sort_order_id(3)
                .build()
                .unwrap(),
            // Written under spec 0, which has only `x`.
            DataFileBuilder::default()
                .content(DataContentType::PositionDeletes)
                .file_format(DataFileFormat::Parquet)
                .file_path("s3://bucket/2.parquet".to_string())
                .file_size_in_bytes(64)
                .record_count(1)
                .partition_spec_id(0)
                .partition(Struct::from_iter([Some(Literal::long(500))]))
                .referenced_data_file(Some("s3://bucket/1.parquet".to_string()))
                .content_offset(Some(4))
                .content_size_in_bytes(Some(60))
                .build()
                .unwrap(),
        ];

        let batch = files_table
            .batch(
                &schema,
                &arrow_schema,
                &files_table.partition_field_positions(),
                &files,
            )
            .unwrap();

        assert_eq!(batch.num_rows(), 2);
        assert_eq!(batch.schema(), arrow_schema);

        // Metric maps are ordered by field id, whatever order the `HashMap` yields.
        assert_eq!(count_entries(&batch, "column_sizes", 0), vec![
            (1, 512),
            (4, 256)
        ]);
        assert_eq!(count_entries(&batch, "value_counts", 0), vec![(1, 10)]);
        assert!(count_entries(&batch, "column_sizes", 1).is_empty());

        // The raw bounds columns report the bounds re-encoded, not decoded.
        assert_eq!(bound_entries(&batch, "lower_bounds", 0), vec![(
            1,
            Datum::long(1).to_bytes().unwrap().to_vec()
        )]);
        assert_eq!(bound_entries(&batch, "upper_bounds", 0), vec![(
            1,
            Datum::long(99).to_bytes().unwrap().to_vec()
        )]);

        // Only the first file has split offsets, and neither has equality ids.
        let split_offsets = column_of(&batch, "split_offsets")
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap()
            .clone();
        assert_eq!(i64s_of(&split_offsets.value(0)), vec![Some(0), Some(512)]);
        assert!(split_offsets.is_null(1));
        assert!(column_of(&batch, "equality_ids").is_null(0));

        // Delete-file columns are null for the data file and set for the delete file.
        assert_eq!(strings_of(&batch, "referenced_data_file"), vec![
            None,
            Some("s3://bucket/1.parquet".to_string()),
        ]);
        assert_eq!(i64s_of(column_of(&batch, "content_offset")), vec![
            None,
            Some(4)
        ]);

        // The second file's spec has no `a_trunc_3` or `z_bucket_32`, so those are null for
        // it while `x` is reported for both.
        let partition = struct_column(&batch, "partition");
        assert_eq!(i64s_of(&field_of(&partition, "x")), vec![
            Some(100),
            Some(500)
        ]);
        let a_trunc = field_of(&partition, "a_trunc_3");
        let a_trunc = a_trunc.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(a_trunc.value(0), "apa");
        assert!(a_trunc.is_null(1));
        let z_bucket = field_of(&partition, "z_bucket_32");
        let z_bucket = z_bucket.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(z_bucket.value(0), 27);
        assert!(z_bucket.is_null(1));

        // `readable_metrics` reports the same numbers as the raw maps, by column name.
        let readable_metrics = struct_column(&batch, "readable_metrics");
        let x_metrics = field_of(&readable_metrics, "x");
        let x_metrics = x_metrics.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(i64s_of(&field_of(x_metrics, "column_size")), vec![
            Some(512),
            None
        ]);
        assert_eq!(i64s_of(&field_of(x_metrics, "lower_bound")), vec![
            Some(1),
            None
        ]);
        // `a` is field id 4, whose only metric here is its size.
        let a_metrics = field_of(&readable_metrics, "a");
        let a_metrics = a_metrics.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(i64s_of(&field_of(a_metrics, "column_size")), vec![
            Some(256),
            None
        ]);
    }
}
