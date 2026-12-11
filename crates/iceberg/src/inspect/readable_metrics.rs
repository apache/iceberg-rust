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

//! The `readable_metrics` column appended to file metadata tables.
//!
//! Port of the `readable_metrics` half of Java's `MetricsUtil`.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, StructArray};
use arrow_schema::{DataType, Fields};

use crate::arrow::{datum_array, type_to_arrow_type};
use crate::spec::{
    DataFile, Datum, NestedField, NestedFieldRef, PrimitiveType, Schema, StructType, Type,
};
use crate::{Error, ErrorKind, Result};

/// How a readable metric column's type is derived from the data table column it describes.
enum MetricColType {
    /// Always `long`, whatever the source column's type is.
    Long,
    /// The source column's own primitive type.
    SourceType,
}

/// Fixed definition of a readable metric column, i.e. a mapping of a raw metric to a
/// readable metric.
struct ReadableMetricCol {
    name: &'static str,
    doc: &'static str,
    col_type: MetricColType,
}

/// The metric columns contributed for every primitive data table column, in physical
/// field order.
///
/// Port of Java's `MetricsUtil.READABLE_METRIC_COLS`.
const READABLE_METRIC_COLS: [ReadableMetricCol; 6] = [
    ReadableMetricCol {
        name: "column_size",
        doc: "Total size on disk",
        col_type: MetricColType::Long,
    },
    ReadableMetricCol {
        name: "value_count",
        doc: "Total count, including null and NaN",
        col_type: MetricColType::Long,
    },
    ReadableMetricCol {
        name: "null_value_count",
        doc: "Null value count",
        col_type: MetricColType::Long,
    },
    ReadableMetricCol {
        name: "nan_value_count",
        doc: "NaN value count",
        col_type: MetricColType::Long,
    },
    ReadableMetricCol {
        name: "lower_bound",
        doc: "Lower bound",
        col_type: MetricColType::SourceType,
    },
    ReadableMetricCol {
        name: "upper_bound",
        doc: "Upper bound",
        col_type: MetricColType::SourceType,
    },
];

/// Calculates the dynamic `readable_metrics` field to add to a file metadata table.
///
/// The field is a struct with one sub-struct per **primitive** column of the data table,
/// named with the column's qualified (dotted) name and holding the six
/// [`READABLE_METRIC_COLS`] metrics. Iceberg only stores metrics for primitive columns,
/// so nested columns contribute only their primitive leaves — a `list<long>` column `l`
/// contributes `l.element`, and a `map<string, long>` column `m` contributes `m.key` and
/// `m.value`, matching Java.
///
/// Equivalent to Java's `MetricsUtil.readableMetricsSchema`, except that it returns the
/// single field rather than a one-field schema: Rust has no `TypeUtil.join`, so the caller
/// appends the field to its own field list.
///
/// # Arguments
/// * `data_table_schema` - schema of the data table
/// * `metadata_table_schema` - schema of the metadata table so far, to keep field ids unique
pub(crate) fn readable_metrics_schema(
    data_table_schema: &Schema,
    metadata_table_schema: &Schema,
) -> Result<NestedFieldRef> {
    let mut next_id = metadata_table_schema.highest_field_id();

    // `field_id_to_name_map` is a `HashMap`, so walk it in a fixed order to keep the ids
    // assigned below deterministic. Java iterates its `idToName` in schema traversal
    // order, which for a schema built field by field is this same id-ascending order; for
    // other schemas the ids may differ from Java's, which is harmless because metadata
    // table field ids only drive projection and are never persisted.
    let mut id_to_name: Vec<(i32, &String)> = data_table_schema
        .field_id_to_name_map()
        .iter()
        .map(|(id, name)| (*id, name))
        .collect();
    id_to_name.sort_unstable_by_key(|(id, _)| *id);

    let mut column_fields = Vec::new();

    for (id, col_name) in id_to_name {
        let Some(field) = data_table_schema.field_by_id(id) else {
            continue;
        };
        let Some(source_type) = field.field_type.as_primitive_type() else {
            continue;
        };

        next_id += 1;
        let col_struct_id = next_id;

        let metric_fields = READABLE_METRIC_COLS
            .iter()
            .map(|metric_col| {
                next_id += 1;
                let col_type = match metric_col.col_type {
                    MetricColType::Long => PrimitiveType::Long,
                    MetricColType::SourceType => source_type.clone(),
                };
                NestedField::optional(next_id, metric_col.name, Type::Primitive(col_type))
                    .with_doc(metric_col.doc)
                    .into()
            })
            .collect();

        column_fields.push(
            NestedField::optional(
                col_struct_id,
                col_name,
                Type::Struct(StructType::new(metric_fields)),
            )
            .with_doc(format!("Metrics for column {col_name}"))
            .into(),
        );
    }

    column_fields.sort_by(|a: &NestedFieldRef, b: &NestedFieldRef| a.name.cmp(&b.name));

    next_id += 1;
    Ok(NestedField::optional(
        next_id,
        "readable_metrics",
        Type::Struct(StructType::new(column_fields)),
    )
    .with_doc("Column metrics in readable form")
    .into())
}

/// Builds the `readable_metrics` column for one batch of files.
///
/// Equivalent to Java's `MetricsUtil.readableMetricsStruct`, batched over files rather than
/// producing one struct at a time.
///
/// The column layout is taken from `readable_metrics_field`, which may be a projection of
/// the field returned by [`readable_metrics_schema`] — both the set of data columns and the
/// set of metrics within a column may be pruned. This replaces Java's
/// `ReadableColMetricsStruct` projection-position bookkeeping.
///
/// # Arguments
/// * `data_table_schema` - schema of the data table, to resolve a column name to its field id
/// * `readable_metrics_field` - the `readable_metrics` field, possibly projected
/// * `files` - the files to report metrics for, one row each
pub(crate) fn readable_metrics_array(
    data_table_schema: &Schema,
    readable_metrics_field: &NestedFieldRef,
    files: &[DataFile],
) -> Result<ArrayRef> {
    let columns = struct_fields(readable_metrics_field)?;
    let arrow_columns = arrow_struct_fields(readable_metrics_field)?;

    let mut column_arrays = Vec::with_capacity(columns.fields().len());
    for (column, arrow_column) in columns.fields().iter().zip(arrow_columns.iter()) {
        column_arrays.push(column_metrics_array(
            data_table_schema,
            column,
            arrow_struct_fields(column)?,
            files,
        )?);
        debug_assert_eq!(arrow_column.name(), &column.name);
    }

    Ok(Arc::new(
        StructArray::try_new_with_length(arrow_columns, column_arrays, None, files.len()).map_err(
            |e| {
                Error::new(ErrorKind::Unexpected, "Failed to build readable_metrics").with_source(e)
            },
        )?,
    ))
}

/// Builds the per-data-column struct of metrics, e.g. `readable_metrics.my_column`.
fn column_metrics_array(
    data_table_schema: &Schema,
    column: &NestedFieldRef,
    arrow_metrics: Fields,
    files: &[DataFile],
) -> Result<ArrayRef> {
    // `column.name` is the data column's qualified name, as assigned by
    // `readable_metrics_schema` from the data table schema's own id→name map.
    let field_id = data_table_schema
        .field_id_by_name(&column.name)
        .ok_or_else(|| {
            Error::new(
                ErrorKind::DataInvalid,
                format!(
                    "Column {} of readable_metrics is not a column of the data table schema",
                    column.name
                ),
            )
        })?;

    let metrics = struct_fields(column)?;
    let mut metric_arrays = Vec::with_capacity(metrics.fields().len());

    for (metric, arrow_metric) in metrics.fields().iter().zip(arrow_metrics.iter()) {
        let array = match metric.name.as_str() {
            "column_size" => counts_array(files, field_id, DataFile::column_sizes)?,
            "value_count" => counts_array(files, field_id, DataFile::value_counts)?,
            "null_value_count" => counts_array(files, field_id, DataFile::null_value_counts)?,
            "nan_value_count" => counts_array(files, field_id, DataFile::nan_value_counts)?,
            "lower_bound" => bounds_array(
                files,
                field_id,
                arrow_metric.data_type(),
                DataFile::lower_bounds,
            )?,
            "upper_bound" => bounds_array(
                files,
                field_id,
                arrow_metric.data_type(),
                DataFile::upper_bounds,
            )?,
            other => {
                return Err(Error::new(
                    ErrorKind::DataInvalid,
                    format!("Unknown readable metric {}.{other}", column.name),
                ));
            }
        };
        metric_arrays.push(array);
    }

    Ok(Arc::new(
        StructArray::try_new_with_length(arrow_metrics, metric_arrays, None, files.len()).map_err(
            |e| {
                Error::new(
                    ErrorKind::Unexpected,
                    format!(
                        "Failed to build readable metrics for column {}",
                        column.name
                    ),
                )
                .with_source(e)
            },
        )?,
    ))
}

/// Builds one of the four count metrics: the value of `metric` for `field_id` in each file,
/// null where the file does not track it.
fn counts_array(
    files: &[DataFile],
    field_id: i32,
    metric: fn(&DataFile) -> &HashMap<i32, u64>,
) -> Result<ArrayRef> {
    let mut counts: Vec<Option<i64>> = Vec::with_capacity(files.len());

    for file in files {
        counts.push(match metric(file).get(&field_id) {
            Some(count) => Some(i64::try_from(*count).map_err(|_| {
                Error::new(
                    ErrorKind::DataInvalid,
                    format!("Metric {count} of field {field_id} does not fit in an i64"),
                )
            })?),
            None => None,
        });
    }

    Ok(Arc::new(Int64Array::from(counts)))
}

/// Builds a bound metric, typed as the data column it describes.
///
/// Bounds are stored per file as already-decoded [`Datum`]s, so unlike Java there is no
/// `Conversions.fromByteBuffer` step. A bound is rendered as null when the file has none, or
/// when its type no longer matches the column's — schema evolution can leave stale bounds
/// behind, and dropping one is better than failing the whole scan.
fn bounds_array(
    files: &[DataFile],
    field_id: i32,
    arrow_type: &DataType,
    bounds: fn(&DataFile) -> &HashMap<i32, Datum>,
) -> Result<ArrayRef> {
    datum_array(
        arrow_type,
        files
            .iter()
            .map(|file| bounds(file).get(&field_id).cloned()),
    )
}

/// The fields of `field`, which must be a struct.
fn struct_fields(field: &NestedFieldRef) -> Result<&StructType> {
    match &*field.field_type {
        Type::Struct(struct_type) => Ok(struct_type),
        other => Err(Error::new(
            ErrorKind::DataInvalid,
            format!(
                "Field {} of readable_metrics is not a struct: {other}",
                field.name
            ),
        )),
    }
}

/// The Arrow counterparts of [`struct_fields`], carrying the field ids and nullability that
/// [`type_to_arrow_type`] derives.
fn arrow_struct_fields(field: &NestedFieldRef) -> Result<Fields> {
    match type_to_arrow_type(&field.field_type)? {
        DataType::Struct(fields) => Ok(fields),
        other => Err(Error::new(
            ErrorKind::DataInvalid,
            format!(
                "Field {} of readable_metrics is not a struct: {other}",
                field.name
            ),
        )),
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{Array, StringArray};

    use super::*;
    use crate::spec::{
        DataContentType, DataFileBuilder, DataFileFormat, ListType, MapType, PrimitiveType, Struct,
        Type,
    };

    /// Builds a schema from `(id, name, type)` triples.
    fn schema(fields: Vec<(i32, &str, Type)>) -> Schema {
        Schema::builder()
            .with_fields(
                fields
                    .into_iter()
                    .map(|(id, name, ty)| NestedField::optional(id, name, ty).into()),
            )
            .build()
            .unwrap()
    }

    fn primitive(ty: PrimitiveType) -> Type {
        Type::Primitive(ty)
    }

    /// A stand-in metadata table schema whose `highest_field_id` is `highest`.
    fn metadata_schema(highest: i32) -> Schema {
        schema(vec![(
            highest,
            "some_column",
            primitive(PrimitiveType::Int),
        )])
    }

    fn as_struct(field: &NestedFieldRef) -> &StructType {
        match &*field.field_type {
            Type::Struct(struct_type) => struct_type,
            other => panic!("expected a struct, got {other}"),
        }
    }

    fn column_names(readable_metrics: &NestedFieldRef) -> Vec<String> {
        as_struct(readable_metrics)
            .fields()
            .iter()
            .map(|field| field.name.clone())
            .collect()
    }

    fn column(readable_metrics: &NestedFieldRef, name: &str) -> NestedFieldRef {
        as_struct(readable_metrics)
            .field_by_name(name)
            .unwrap_or_else(|| panic!("no metrics for column {name}"))
            .clone()
    }

    /// Collects every field id in `field`, including nested ones.
    fn all_ids(field: &NestedFieldRef) -> Vec<i32> {
        let mut ids = vec![field.id];
        if let Type::Struct(struct_type) = &*field.field_type {
            for nested in struct_type.fields() {
                ids.extend(all_ids(nested));
            }
        }
        ids
    }

    #[test]
    fn test_flat_schema_all_primitives() {
        let data_schema = schema(vec![
            (1, "id", primitive(PrimitiveType::Long)),
            (2, "name", primitive(PrimitiveType::String)),
            (3, "created_at", primitive(PrimitiveType::Timestamp)),
        ]);

        let readable_metrics =
            readable_metrics_schema(&data_schema, &metadata_schema(145)).unwrap();

        assert_eq!(readable_metrics.name, "readable_metrics");
        // Sorted by column name, not by field id.
        assert_eq!(column_names(&readable_metrics), vec![
            "created_at",
            "id",
            "name"
        ]);

        for name in ["created_at", "id", "name"] {
            let metrics = column(&readable_metrics, name);
            let subfields: Vec<&str> = as_struct(&metrics)
                .fields()
                .iter()
                .map(|field| field.name.as_str())
                .collect();
            assert_eq!(subfields, vec![
                "column_size",
                "value_count",
                "null_value_count",
                "nan_value_count",
                "lower_bound",
                "upper_bound",
            ]);
        }
    }

    #[test]
    fn test_counts_are_always_long() {
        let data_schema = schema(vec![(1, "name", primitive(PrimitiveType::String))]);

        let readable_metrics =
            readable_metrics_schema(&data_schema, &metadata_schema(145)).unwrap();
        let metrics = column(&readable_metrics, "name");
        let metrics = as_struct(&metrics);

        for name in [
            "column_size",
            "value_count",
            "null_value_count",
            "nan_value_count",
        ] {
            assert_eq!(
                *metrics.field_by_name(name).unwrap().field_type,
                primitive(PrimitiveType::Long),
                "{name} should be long"
            );
        }
    }

    #[test]
    fn test_lower_upper_bound_types_follow_source() {
        let data_schema = schema(vec![
            (1, "s", primitive(PrimitiveType::String)),
            (2, "i", primitive(PrimitiveType::Int)),
        ]);

        let readable_metrics =
            readable_metrics_schema(&data_schema, &metadata_schema(145)).unwrap();

        for (col_name, expected) in [("s", PrimitiveType::String), ("i", PrimitiveType::Int)] {
            let metrics = column(&readable_metrics, col_name);
            let metrics = as_struct(&metrics);
            for bound in ["lower_bound", "upper_bound"] {
                assert_eq!(
                    *metrics.field_by_name(bound).unwrap().field_type,
                    primitive(expected.clone()),
                    "{col_name}.{bound}"
                );
            }
        }
    }

    #[test]
    fn test_ids_start_above_metadata_schema_highest() {
        let data_schema = schema(vec![
            (1, "a", primitive(PrimitiveType::Long)),
            (2, "b", primitive(PrimitiveType::String)),
        ]);

        // 145 is the highest id of the base files table; a partitioned table also carries
        // partition field ids from 1000 up.
        for highest in [145, 1002] {
            let readable_metrics =
                readable_metrics_schema(&data_schema, &metadata_schema(highest)).unwrap();

            let ids = all_ids(&readable_metrics);
            // 2 column structs * (1 + 6 fields) + the readable_metrics field itself.
            assert_eq!(ids.len(), 15);
            assert!(
                ids.iter().all(|id| *id > highest),
                "ids {ids:?} should all exceed {highest}"
            );

            let mut unique = ids.clone();
            unique.sort_unstable();
            unique.dedup();
            assert_eq!(unique.len(), ids.len(), "ids {ids:?} should be unique");
        }
    }

    #[test]
    fn test_nested_struct_uses_qualified_names() {
        let location = Type::Struct(StructType::new(vec![
            NestedField::optional(2, "lat", primitive(PrimitiveType::Double)).into(),
            NestedField::optional(3, "lon", primitive(PrimitiveType::Double)).into(),
        ]));
        let data_schema = schema(vec![
            (1, "id", primitive(PrimitiveType::Long)),
            (4, "location", location),
        ]);

        let readable_metrics =
            readable_metrics_schema(&data_schema, &metadata_schema(145)).unwrap();

        // The `location` struct itself is not primitive, so only its leaves appear.
        assert_eq!(column_names(&readable_metrics), vec![
            "id",
            "location.lat",
            "location.lon"
        ]);
    }

    #[test]
    fn test_list_and_map_inner_fields_included() {
        let list = Type::List(ListType::new(
            NestedField::list_element(2, primitive(PrimitiveType::Long), true).into(),
        ));
        let map = Type::Map(MapType::new(
            NestedField::map_key_element(4, primitive(PrimitiveType::String)).into(),
            NestedField::map_value_element(5, primitive(PrimitiveType::Long), true).into(),
        ));
        let data_schema = schema(vec![(1, "l", list), (3, "m", map)]);

        let readable_metrics =
            readable_metrics_schema(&data_schema, &metadata_schema(145)).unwrap();

        assert_eq!(column_names(&readable_metrics), vec![
            "l.element",
            "m.key",
            "m.value"
        ]);
    }

    #[test]
    fn test_no_primitive_columns() {
        // Matches Java, which emits an empty struct rather than dropping the field.
        let wrapper = Type::Struct(StructType::new(vec![
            NestedField::optional(2, "inner", Type::Struct(StructType::new(vec![]))).into(),
        ]));
        let data_schema = schema(vec![(1, "wrapper", wrapper)]);

        let readable_metrics =
            readable_metrics_schema(&data_schema, &metadata_schema(145)).unwrap();

        assert_eq!(readable_metrics.name, "readable_metrics");
        assert!(column_names(&readable_metrics).is_empty());
    }

    #[test]
    fn test_deterministic() {
        let data_schema = schema(vec![
            (1, "z", primitive(PrimitiveType::Long)),
            (2, "a", primitive(PrimitiveType::String)),
            (3, "m", primitive(PrimitiveType::Int)),
            (4, "b", primitive(PrimitiveType::Double)),
        ]);
        let metadata_table_schema = metadata_schema(145);

        let first = readable_metrics_schema(&data_schema, &metadata_table_schema).unwrap();
        for _ in 0..10 {
            let next = readable_metrics_schema(&data_schema, &metadata_table_schema).unwrap();
            assert_eq!(first, next);
        }
    }

    /// `id: long`, `name: string` — the data schema the value-side tests report metrics for.
    fn value_test_schema() -> Schema {
        schema(vec![
            (1, "id", primitive(PrimitiveType::Long)),
            (2, "name", primitive(PrimitiveType::String)),
        ])
    }

    /// A data file with no metrics at all, to be extended by the builder calls in each test.
    fn data_file() -> DataFileBuilder {
        let mut builder = DataFileBuilder::default();
        builder
            .content(DataContentType::Data)
            .file_format(DataFileFormat::Parquet)
            .file_path("s3://bucket/1.parquet".to_string())
            .file_size_in_bytes(1024)
            .record_count(10)
            .partition_spec_id(0)
            .partition(Struct::empty());
        builder
    }

    fn metrics_array(data_schema: &Schema, files: &[DataFile]) -> StructArray {
        let field = readable_metrics_schema(data_schema, &metadata_schema(145)).unwrap();
        readable_metrics_array(data_schema, &field, files)
            .unwrap()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap()
            .clone()
    }

    /// The metrics struct of one data column, e.g. `readable_metrics.name`.
    fn metrics_of(readable_metrics: &StructArray, column: &str) -> StructArray {
        readable_metrics
            .column_by_name(column)
            .unwrap_or_else(|| panic!("no metrics for column {column}"))
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap()
            .clone()
    }

    fn counts_of(metrics: &StructArray, metric: &str) -> Int64Array {
        metrics
            .column_by_name(metric)
            .unwrap_or_else(|| panic!("no metric {metric}"))
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .clone()
    }

    #[test]
    fn test_all_metrics_present() {
        let data_schema = value_test_schema();
        let file = data_file()
            .column_sizes(HashMap::from([(1, 512), (2, 1024)]))
            .value_counts(HashMap::from([(1, 10), (2, 10)]))
            .null_value_counts(HashMap::from([(1, 0), (2, 3)]))
            .nan_value_counts(HashMap::from([(1, 1), (2, 2)]))
            .lower_bounds(HashMap::from([
                (1, Datum::long(1)),
                (2, Datum::string("aardvark")),
            ]))
            .upper_bounds(HashMap::from([
                (1, Datum::long(99)),
                (2, Datum::string("zebra")),
            ]))
            .build()
            .unwrap();

        let readable_metrics = metrics_array(&data_schema, &[file]);
        assert_eq!(readable_metrics.len(), 1);

        let id = metrics_of(&readable_metrics, "id");
        assert_eq!(counts_of(&id, "column_size").value(0), 512);
        assert_eq!(counts_of(&id, "value_count").value(0), 10);
        assert_eq!(counts_of(&id, "null_value_count").value(0), 0);
        assert_eq!(counts_of(&id, "nan_value_count").value(0), 1);
        assert_eq!(
            id.column_by_name("lower_bound")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            1
        );

        let name = metrics_of(&readable_metrics, "name");
        assert_eq!(counts_of(&name, "column_size").value(0), 1024);
        assert_eq!(counts_of(&name, "null_value_count").value(0), 3);
        // Bounds are typed as the data column, so `name`'s are strings.
        let lower = name.column_by_name("lower_bound").unwrap();
        let lower = lower.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(lower.value(0), "aardvark");
        let upper = name.column_by_name("upper_bound").unwrap();
        let upper = upper.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(upper.value(0), "zebra");
    }

    #[test]
    fn test_missing_metrics_are_null() {
        let data_schema = value_test_schema();
        let readable_metrics = metrics_array(&data_schema, &[data_file().build().unwrap()]);

        for column in ["id", "name"] {
            let metrics = metrics_of(&readable_metrics, column);
            assert_eq!(metrics.len(), 1);
            for metric in metrics.columns() {
                assert!(metric.is_null(0), "{column} metric should be null");
            }
        }
    }

    #[test]
    fn test_multiple_files() {
        let data_schema = value_test_schema();
        let files = vec![
            data_file()
                .column_sizes(HashMap::from([(1, 512)]))
                .lower_bounds(HashMap::from([(2, Datum::string("a"))]))
                .build()
                .unwrap(),
            // No metrics for `id`, so its row is null while `name`'s is not.
            data_file()
                .lower_bounds(HashMap::from([(2, Datum::string("b"))]))
                .build()
                .unwrap(),
            data_file()
                .column_sizes(HashMap::from([(1, 4096)]))
                .build()
                .unwrap(),
        ];

        let readable_metrics = metrics_array(&data_schema, &files);
        assert_eq!(readable_metrics.len(), 3);

        let id_sizes = counts_of(&metrics_of(&readable_metrics, "id"), "column_size");
        assert_eq!(id_sizes.value(0), 512);
        assert!(id_sizes.is_null(1));
        assert_eq!(id_sizes.value(2), 4096);

        let name = metrics_of(&readable_metrics, "name");
        let lower = name.column_by_name("lower_bound").unwrap();
        let lower = lower.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(lower.value(0), "a");
        assert_eq!(lower.value(1), "b");
        assert!(lower.is_null(2));
    }

    #[test]
    fn test_no_files() {
        let data_schema = value_test_schema();
        let readable_metrics = metrics_array(&data_schema, &[]);

        assert_eq!(readable_metrics.len(), 0);
        assert_eq!(metrics_of(&readable_metrics, "id").len(), 0);
    }

    #[test]
    fn test_projection() {
        let data_schema = value_test_schema();
        let file = data_file()
            .column_sizes(HashMap::from([(1, 512), (2, 1024)]))
            .value_counts(HashMap::from([(1, 10), (2, 10)]))
            .lower_bounds(HashMap::from([(2, Datum::string("a"))]))
            .build()
            .unwrap();

        // Only the `name` column, and only two of its six metrics.
        let projection: NestedFieldRef = NestedField::optional(
            900,
            "readable_metrics",
            Type::Struct(StructType::new(vec![
                NestedField::optional(
                    901,
                    "name",
                    Type::Struct(StructType::new(vec![
                        NestedField::optional(902, "column_size", primitive(PrimitiveType::Long))
                            .into(),
                        NestedField::optional(903, "lower_bound", primitive(PrimitiveType::String))
                            .into(),
                    ])),
                )
                .into(),
            ])),
        )
        .into();

        let array = readable_metrics_array(&data_schema, &projection, &[file]).unwrap();
        let readable_metrics = array.as_any().downcast_ref::<StructArray>().unwrap();

        assert_eq!(readable_metrics.num_columns(), 1);
        assert!(readable_metrics.column_by_name("id").is_none());

        let name = metrics_of(readable_metrics, "name");
        let metric_names: Vec<&str> = name
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect();
        assert_eq!(metric_names, vec!["column_size", "lower_bound"]);
        assert_eq!(counts_of(&name, "column_size").value(0), 1024);
    }

    #[test]
    fn test_stale_bound_of_the_wrong_type_is_null() {
        let data_schema = value_test_schema();
        // Schema evolution can leave behind a bound written under an older type: `name` is a
        // string, but the stored bound is an int.
        let file = data_file()
            .lower_bounds(HashMap::from([(2, Datum::int(7))]))
            .upper_bounds(HashMap::from([(2, Datum::string("zebra"))]))
            .build()
            .unwrap();

        let readable_metrics = metrics_array(&data_schema, &[file]);
        let name = metrics_of(&readable_metrics, "name");

        assert!(name.column_by_name("lower_bound").unwrap().is_null(0));
        // The well-typed bound on the same column still comes through.
        let upper = name.column_by_name("upper_bound").unwrap();
        let upper = upper.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(upper.value(0), "zebra");
    }

    #[test]
    fn test_unknown_column_is_an_error() {
        let data_schema = value_test_schema();
        let field: NestedFieldRef = NestedField::optional(
            900,
            "readable_metrics",
            Type::Struct(StructType::new(vec![
                NestedField::optional(901, "dropped", Type::Struct(StructType::new(vec![]))).into(),
            ])),
        )
        .into();

        let error = readable_metrics_array(&data_schema, &field, &[data_file().build().unwrap()])
            .unwrap_err();
        assert!(
            error.message().contains("not a column of the data table"),
            "unexpected error: {error}"
        );
    }
}
