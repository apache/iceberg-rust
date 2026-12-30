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

//! Decides which table field each column of a data file holds.
//!
//! After [`resolve_field_ids`], a column holds a table field's values only if it carries that
//! field's ID, so projection, filters, and equality deletes treat every other field as missing.

use std::collections::HashSet;
use std::sync::Arc;

use arrow_schema::{DataType, Field, Fields, Schema as ArrowSchema, SchemaRef as ArrowSchemaRef};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

use super::projection::{apply_name_mapping_to_arrow_schema, parquet_field_id};
use crate::error::Result;
use crate::scan::FileScanTask;
use crate::spec::Transform;

/// Returns whether any field, at any depth, carries a field ID. The name mapping applies only to
/// files where none does.
pub(super) fn has_field_ids(fields: &Fields) -> bool {
    fields.iter().any(|field| has_field_id(field))
}

fn has_field_id(field: &Field) -> bool {
    field.metadata().contains_key(PARQUET_FIELD_ID_META_KEY)
        || match field.data_type() {
            DataType::Struct(children) => has_field_ids(children),
            DataType::List(child)
            | DataType::LargeList(child)
            | DataType::FixedSizeList(child, _)
            | DataType::ListView(child)
            | DataType::LargeListView(child)
            | DataType::Map(child, _) => has_field_id(child),
            _ => false,
        }
}

/// Assigns field IDs to the schema of a file that has none, following the spec's
/// [column projection](https://iceberg.apache.org/spec/#column-projection) rules. A top-level
/// column whose field has an identity partition gets no ID, because the partition value, null
/// included, comes before the name mapping.
pub(super) fn resolve_field_ids(
    file_schema: &ArrowSchemaRef,
    task: &FileScanTask,
) -> Result<ArrowSchemaRef> {
    let Some(name_mapping) = task.name_mapping() else {
        return Ok(Arc::clone(file_schema));
    };
    let mapped = apply_name_mapping_to_arrow_schema(Arc::clone(file_schema), name_mapping)?;
    let (Some(partition_spec), Some(_)) = (task.partition_spec(), task.partition()) else {
        return Ok(mapped);
    };
    let identity_source_ids: HashSet<i32> = partition_spec
        .fields()
        .iter()
        .filter(|field| field.transform == Transform::Identity)
        .map(|field| field.source_id)
        .collect();
    let fields: Fields = file_schema
        .fields()
        .iter()
        .zip(mapped.fields())
        .map(|(file_field, mapped_field)| {
            let has_partition_value =
                parquet_field_id(mapped_field).is_some_and(|id| identity_source_ids.contains(&id));
            Arc::clone(if has_partition_value {
                file_field
            } else {
                mapped_field
            })
        })
        .collect();
    Ok(Arc::new(ArrowSchema::new_with_metadata(
        fields,
        mapped.metadata().clone(),
    )))
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeSet, HashMap};
    use std::fs::File;
    use std::sync::Arc;

    use arrow_array::cast::AsArray;
    use arrow_array::types::Int64Type;
    use arrow_array::{Array, ArrayRef, Int64Array, ListArray, RecordBatch, StructArray};
    use arrow_buffer::OffsetBuffer;
    use arrow_schema::{DataType, Field, Fields, Schema as ArrowSchema};
    use futures::TryStreamExt;
    use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
    use tempfile::TempDir;

    use super::has_field_ids;
    use crate::arrow::{ArrowReaderBuilder, ArrowReaderOptions};
    use crate::expr::{Bind, Predicate, Reference};
    use crate::io::FileIO;
    use crate::metadata_columns::RESERVED_FIELD_ID_POS;
    use crate::scan::{FileScanTask, FileScanTaskDeleteFile, FileScanTaskStream};
    use crate::spec::{
        DataContentType, DataFileFormat, Datum, ListType, Literal, NameMapping, NestedField,
        PartitionSpec, PrimitiveType, Schema, SchemaRef, Struct, StructType, Transform, Type,
    };
    use crate::test_utils::name_mapping_of;
    use crate::{Result, Runtime};

    const PARTITION_VALUE: i64 = 7;
    const INITIAL_DEFAULT: i64 = 9;

    /// Values of a long column in the two rows of a test file.
    type Values = [Option<i64>; 2];

    fn table_schema() -> SchemaRef {
        let long = || Type::Primitive(PrimitiveType::Long);
        Arc::new(
            Schema::builder()
                .with_schema_id(1)
                .with_fields(vec![
                    NestedField::optional(1, "a", long()).into(),
                    NestedField::optional(2, "b", long()).into(),
                    NestedField::optional(3, "p", long()).into(),
                    NestedField::optional(
                        4,
                        "l",
                        Type::List(ListType::new(
                            NestedField::list_element(5, long(), false).into(),
                        )),
                    )
                    .into(),
                    NestedField::optional(6, "d", long())
                        .with_initial_default(Literal::long(INITIAL_DEFAULT))
                        .into(),
                ])
                .build()
                .unwrap(),
        )
    }

    /// Partition data for an identity partition on `p`.
    fn partition(value: Option<i64>) -> Option<Struct> {
        Some(Struct::from_iter([value.map(Literal::long)]))
    }

    fn field(name: &str, data_type: DataType, id: Option<i32>) -> Field {
        let metadata = id.map(|id| (PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string()));
        Field::new(name, data_type, true).with_metadata(HashMap::from_iter(metadata))
    }

    fn write_parquet(path: &str, columns: Vec<(Field, ArrayRef)>) {
        let (fields, arrays): (Vec<_>, Vec<_>) = columns.into_iter().unzip();
        let batch = RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), arrays).unwrap();
        let mut writer =
            ArrowWriter::try_new(File::create(path).unwrap(), batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }

    fn long_column(name: &str, id: Option<i32>, values: &[Option<i64>]) -> (Field, ArrayRef) {
        (
            field(name, DataType::Int64, id),
            Arc::new(Int64Array::from(values.to_vec())),
        )
    }

    struct TestFile {
        dir: TempDir,
        schema: SchemaRef,
        name_mapping: Option<Arc<NameMapping>>,
        partition: Option<Struct>,
    }

    impl TestFile {
        fn new(
            columns: Vec<(Field, ArrayRef)>,
            name_mapped: bool,
            partition: Option<Struct>,
        ) -> Self {
            let file = Self {
                dir: TempDir::new().unwrap(),
                schema: table_schema(),
                name_mapping: name_mapped.then(|| name_mapping_of(&table_schema())),
                partition,
            };
            write_parquet(&file.path("data"), columns);
            file
        }

        fn path(&self, name: &str) -> String {
            format!("{}/{name}.parquet", self.dir.path().to_str().unwrap())
        }

        fn equality_delete(&self, field_id: i32, value: Option<i64>) -> FileScanTaskDeleteFile {
            let path = self.path(&format!("delete-{field_id}-{value:?}"));
            write_parquet(&path, vec![long_column("key", Some(field_id), &[value])]);
            FileScanTaskDeleteFile::builder()
                .with_file_size_in_bytes(std::fs::metadata(&path).unwrap().len())
                .with_file_path(path)
                .with_file_type(DataContentType::EqualityDeletes)
                .with_file_format(DataFileFormat::Parquet)
                .with_partition_spec_id(0)
                .with_equality_ids(Some(vec![field_id]))
                .build()
                .unwrap()
        }

        async fn read(
            &self,
            project_field_ids: Vec<i32>,
            predicate: Option<Predicate>,
            deletes: Vec<FileScanTaskDeleteFile>,
            row_selection_enabled: bool,
        ) -> Result<Vec<RecordBatch>> {
            let schema = self.schema.clone();
            let partition_spec = self.partition.is_some().then(|| {
                Arc::new(
                    PartitionSpec::builder(schema.clone())
                        .add_partition_field("p", "p", Transform::Identity)
                        .unwrap()
                        .build()
                        .unwrap(),
                )
            });
            let path = self.path("data");
            let task = FileScanTask::builder()
                .with_file_size_in_bytes(std::fs::metadata(&path).unwrap().len())
                .with_start(0)
                .with_length(0)
                .with_data_file_path(path)
                .with_data_file_format(DataFileFormat::Parquet)
                .with_schema(schema.clone())
                .with_project_field_ids(project_field_ids)
                .with_predicate(predicate.map(|p| p.bind(schema, true).unwrap()))
                .with_deletes(deletes)
                .with_partition_spec(partition_spec)
                .with_partition(self.partition.clone())
                .with_name_mapping(self.name_mapping.clone())
                .with_case_sensitive(true)
                .build()?;
            let options = ArrowReaderOptions::builder()
                .with_row_group_filtering_enabled(true)
                .with_row_selection_enabled(row_selection_enabled)
                .build();
            ArrowReaderBuilder::new(FileIO::new_with_fs(), Runtime::current())
                .with_options(options)
                .build()
                .read(Box::pin(futures::stream::iter([Ok(task)])) as FileScanTaskStream)?
                .stream()
                .try_collect()
                .await
        }

        async fn read_longs(&self, project_field_ids: Vec<i32>) -> Result<Vec<Vec<Option<i64>>>> {
            let num_columns = project_field_ids.len();
            let batches = self.read(project_field_ids, None, vec![], false).await?;
            Ok((0..num_columns)
                .map(|i| {
                    batches
                        .iter()
                        .flat_map(|batch| {
                            let column =
                                arrow_cast::cast(batch.column(i), &DataType::Int64).unwrap();
                            column
                                .as_primitive::<Int64Type>()
                                .iter()
                                .collect::<Vec<_>>()
                        })
                        .collect()
                })
                .collect())
        }

        /// Positions of the rows that `predicate` and `deletes` keep.
        async fn read_positions(
            &self,
            predicate: Option<Predicate>,
            deletes: Vec<FileScanTaskDeleteFile>,
            row_selection_enabled: bool,
        ) -> Result<Vec<i64>> {
            let batches = self
                .read(
                    vec![RESERVED_FIELD_ID_POS],
                    predicate,
                    deletes,
                    row_selection_enabled,
                )
                .await?;
            Ok(batches
                .iter()
                .flat_map(|batch| {
                    batch
                        .column(0)
                        .as_primitive::<Int64Type>()
                        .values()
                        .to_vec()
                })
                .collect())
        }
    }

    fn positions(values: &Values, keep: impl Fn(Option<i64>) -> bool) -> Vec<i64> {
        (0..)
            .zip(values)
            .filter(|(_, value)| keep(**value))
            .map(|(position, _)| position)
            .collect()
    }

    /// Reads the file through projection, filters, and equality deletes, and checks that every
    /// path sees the same `expected` values for the fields `a`, `b`, `p`, and `d`.
    async fn assert_reads_as(
        columns: &[(&str, Option<i32>, Values)],
        name_mapped: bool,
        partition: Option<Struct>,
        expected: [Values; 4],
    ) {
        let file = TestFile::new(
            columns
                .iter()
                .map(|(name, id, values)| long_column(name, *id, values))
                .collect(),
            name_mapped,
            partition,
        );
        let fields = [(1, "a"), (2, "b"), (3, "p"), (6, "d")];
        let mut mismatches = vec![];
        let mut check = |read: String, actual: String, expected: String| {
            if actual != expected {
                mismatches.push(format!("{read}: read {actual}, expected {expected}"));
            }
        };

        let all_ids = fields.iter().map(|(id, _)| *id).collect();
        check(
            "project a, b, p, d".to_string(),
            format!("{:?}", file.read_longs(all_ids).await),
            format!("{:?}", Ok::<_, ()>(expected)),
        );

        let probes: BTreeSet<i64> = columns
            .iter()
            .flat_map(|(_, _, values)| values)
            .chain(expected.iter().flatten())
            .flatten()
            .copied()
            .collect();
        for ((id, name), values) in fields.into_iter().zip(&expected) {
            check(
                format!("project {name}"),
                format!("{:?}", file.read_longs(vec![id]).await),
                format!("{:?}", Ok::<_, ()>([values])),
            );
            for probe in probes.iter().copied().map(Some).chain([None]) {
                let predicate = match probe {
                    Some(value) => Reference::new(name).equal_to(Datum::long(value)),
                    None => Reference::new(name).is_null(),
                };
                let delete = file.equality_delete(id, probe);
                for row_selection in [false, true] {
                    check(
                        format!("filter {predicate}, row selection {row_selection}"),
                        format!(
                            "rows {:?}",
                            file.read_positions(Some(predicate.clone()), vec![], row_selection)
                                .await
                        ),
                        format!("rows {:?}", Ok::<_, ()>(positions(values, |v| v == probe))),
                    );
                    check(
                        format!(
                            "equality delete {name} = {probe:?}, row selection {row_selection}"
                        ),
                        format!(
                            "rows {:?}",
                            file.read_positions(None, vec![delete.clone()], row_selection)
                                .await
                        ),
                        format!("rows {:?}", Ok::<_, ()>(positions(values, |v| v != probe))),
                    );
                }
            }
        }
        assert!(
            mismatches.is_empty(),
            "{} mismatches:\n{}",
            mismatches.len(),
            mismatches.join("\n")
        );
    }

    const NULLS: Values = [None, None];
    const DEFAULTS: Values = [Some(INITIAL_DEFAULT), Some(INITIAL_DEFAULT)];
    const PARTITION: Values = [Some(PARTITION_VALUE), Some(PARTITION_VALUE)];

    #[tokio::test]
    async fn test_embedded_ids_take_precedence_over_name_mapping_and_partition() {
        let columns = [
            ("b", Some(1), [Some(1), None]),
            ("a", Some(2), [Some(3), Some(4)]),
            ("p", Some(3), [Some(10), Some(20)]),
        ];
        for name_mapped in [false, true] {
            assert_reads_as(&columns, name_mapped, partition(Some(PARTITION_VALUE)), [
                columns[0].2,
                columns[1].2,
                columns[2].2,
                DEFAULTS,
            ])
            .await;
        }
    }

    #[tokio::test]
    async fn test_name_mapping_ignored_when_only_later_column_has_id() {
        let columns = [
            ("x", None, [Some(5), Some(6)]),
            ("b", Some(1), [Some(7), Some(8)]),
        ];
        assert_reads_as(&columns, true, None, [columns[1].2, NULLS, NULLS, DEFAULTS]).await;
    }

    #[tokio::test]
    async fn test_positions_ignored_when_only_later_column_has_id() {
        let columns = [
            ("x", None, [Some(5), Some(6)]),
            ("b", Some(1), [Some(7), Some(8)]),
        ];
        assert_reads_as(&columns, false, None, [
            columns[1].2,
            NULLS,
            NULLS,
            DEFAULTS,
        ])
        .await;
    }

    #[tokio::test]
    async fn test_name_mapping_ignored_when_last_column_has_no_id() {
        let columns = [
            ("x", Some(1), [Some(5), None]),
            ("d", None, [Some(7), Some(8)]),
        ];
        assert_reads_as(&columns, true, None, [columns[0].2, NULLS, NULLS, DEFAULTS]).await;
    }

    #[tokio::test]
    async fn test_partition_value_takes_precedence_over_name_mapped_column() {
        let columns = [
            ("p", None, [Some(10), Some(20)]),
            ("a", None, [Some(1), None]),
        ];
        for value in [Some(PARTITION_VALUE), None] {
            assert_reads_as(&columns, true, partition(value), [
                columns[1].2,
                NULLS,
                [value, value],
                DEFAULTS,
            ])
            .await;
        }
    }

    #[tokio::test]
    async fn test_columns_without_ids_or_name_mapping_are_not_read() {
        let columns = [
            ("a", None, [Some(1), None]),
            ("b", None, [Some(3), Some(4)]),
            ("p", None, [Some(10), Some(20)]),
        ];
        for (partition, p) in [(None, NULLS), (partition(Some(PARTITION_VALUE)), PARTITION)] {
            assert_reads_as(&columns, false, partition, [NULLS, NULLS, p, DEFAULTS]).await;
        }
    }

    #[tokio::test]
    async fn test_partition_value_used_for_column_missing_from_file() {
        let columns = [("a", None, [Some(1), None])];
        for (name_mapped, a) in [(false, NULLS), (true, columns[0].2)] {
            assert_reads_as(&columns, name_mapped, partition(Some(PARTITION_VALUE)), [
                a, NULLS, PARTITION, DEFAULTS,
            ])
            .await;
        }
    }

    #[tokio::test]
    async fn test_name_mapped_column_takes_precedence_over_initial_default() {
        let columns = [
            ("d", None, [Some(5), None]),
            ("p", None, [Some(10), Some(20)]),
            ("a", None, [Some(1), Some(2)]),
        ];
        assert_reads_as(&columns, true, None, [
            columns[2].2,
            NULLS,
            columns[1].2,
            columns[0].2,
        ])
        .await;
    }

    #[tokio::test]
    async fn test_list_reads_the_same_alone_and_with_another_column() {
        let list = |id, element_name, element_id| {
            let element = Arc::new(field(element_name, DataType::Int64, element_id));
            let values = Arc::new(Int64Array::from(vec![1, 2, 3]));
            let offsets = OffsetBuffer::from_lengths([2, 1]);
            let array = ListArray::new(element.clone(), offsets, values, None);
            (
                field("l", DataType::List(element), id),
                Arc::new(array) as ArrayRef,
            )
        };
        let stored = Some(vec![vec![1, 2], vec![3]]);
        // The columns before the list put it at position 4, its field ID.
        let leading = |id: Option<i32>| {
            ["a", "b", "p"]
                .into_iter()
                .zip(1..)
                .map(|(name, i)| long_column(name, id.map(|_| i), &[Some(5), Some(6)]))
                .collect::<Vec<_>>()
        };

        let mut mismatches = vec![];
        for (case, leading_id, list, name_mapped, expected) in [
            (
                "IDs on every field",
                Some(1),
                list(Some(4), "element", Some(5)),
                false,
                stored.clone(),
            ),
            (
                "no ID on the element",
                Some(1),
                list(Some(4), "element", None),
                false,
                None,
            ),
            ("name mapping", None, list(None, "item", None), true, stored),
            (
                "no IDs or name mapping",
                None,
                list(None, "item", None),
                false,
                None,
            ),
        ] {
            let mut columns = leading(leading_id);
            columns.push(list);
            let file = TestFile::new(columns, name_mapped, None);
            for project in [vec![4], vec![1, 4], vec![4, 1]] {
                let index = project.iter().position(|id| *id == 4).unwrap();
                let batches = file.read(project.clone(), None, vec![], false).await;
                let actual = batches.map(|batches| {
                    let list = batches[0].column(index).as_list::<i32>().clone();
                    (list.null_count() < list.len()).then(|| {
                        list.iter()
                            .map(|row| row.unwrap().as_primitive::<Int64Type>().values().to_vec())
                            .collect::<Vec<_>>()
                    })
                });
                let (actual, expected) = (
                    format!("{actual:?}"),
                    format!("{:?}", Ok::<_, ()>(expected.clone())),
                );
                if actual != expected {
                    mismatches.push(format!(
                        "{case}, project {project:?}: read {actual}, expected {expected}"
                    ));
                }
            }
        }
        assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
    }

    #[tokio::test]
    async fn test_unresolved_required_field_fails_every_read_that_uses_it() {
        let long = || Type::Primitive(PrimitiveType::Long);
        let file = TestFile {
            dir: TempDir::new().unwrap(),
            schema: Arc::new(
                Schema::builder()
                    .with_fields(vec![
                        NestedField::required(1, "v", long()).into(),
                        NestedField::optional(2, "o", long()).into(),
                    ])
                    .build()
                    .unwrap(),
            ),
            name_mapping: None,
            partition: None,
        };
        write_parquet(&file.path("data"), vec![
            long_column("v", None, &[Some(10), Some(20)]),
            long_column("o", None, &[Some(1), Some(2)]),
        ]);
        let filter = || Some(Reference::new("v").equal_to(Datum::long(10)));
        let delete = file.equality_delete(1, Some(10));
        for (project, predicate, deletes) in [
            (1, None, vec![]),
            (1, filter(), vec![]),
            (2, filter(), vec![]),
            (2, None, vec![delete]),
        ] {
            let case = format!("project {project}, filter {predicate:?}, deletes {deletes:?}");
            let result = file.read(vec![project], predicate, deletes, false).await;
            let error = result.expect_err(&case).to_string();
            assert!(
                error.contains("Missing required field: v"),
                "{case}: {error}"
            );
        }
        assert_eq!(file.read_longs(vec![2]).await.unwrap(), [[None, None]]);
    }

    /// Reads one `long` column of a file and a struct `s` with a `long` child `x`, and returns
    /// `s.x` per row, or `None` for a null struct.
    async fn read_struct(
        ids: Option<(i32, i32)>,
        name_mapped: bool,
        project_field_ids: Vec<i32>,
    ) -> Vec<Option<Option<i64>>> {
        let long = || Type::Primitive(PrimitiveType::Long);
        let child = NestedField::optional(3, "x", long()).into();
        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::optional(1, "a", long()).into(),
                    NestedField::optional(2, "s", Type::Struct(StructType::new(vec![child])))
                        .into(),
                ])
                .build()
                .unwrap(),
        );
        let children = Fields::from(vec![field(
            "x",
            DataType::Int64,
            ids.map(|(_, child)| child),
        )]);
        let values: ArrayRef = Arc::new(Int64Array::from(vec![Some(5), None]));
        let array = StructArray::new(children.clone(), vec![values], None);
        let file = TestFile {
            dir: TempDir::new().unwrap(),
            name_mapping: name_mapped.then(|| name_mapping_of(&schema)),
            schema,
            partition: None,
        };
        write_parquet(&file.path("data"), vec![
            long_column("a", ids.map(|_| 1), &[Some(1), Some(2)]),
            (
                field("s", DataType::Struct(children), ids.map(|(id, _)| id)),
                Arc::new(array),
            ),
        ]);
        let index = project_field_ids.iter().position(|id| *id == 2).unwrap();
        let batches = file
            .read(project_field_ids, None, vec![], false)
            .await
            .unwrap();
        let array = batches[0].column(index).as_struct();
        let values = array.column(0).as_primitive::<Int64Type>();
        (0..array.len())
            .map(|row| {
                array
                    .is_valid(row)
                    .then(|| values.is_valid(row).then(|| values.value(row)))
            })
            .collect()
    }

    #[tokio::test]
    async fn test_struct_reads_the_same_alone_and_with_another_column() {
        let stored = vec![Some(Some(5)), Some(None)];
        let null_struct = vec![None, None];
        for (case, ids, name_mapped, expected) in [
            ("IDs on every field", Some((2, 3)), false, &stored),
            ("name mapping", None, true, &stored),
            ("no IDs or name mapping", None, false, &null_struct),
        ] {
            for project in [vec![2], vec![1, 2], vec![2, 1]] {
                assert_eq!(
                    &read_struct(ids, name_mapped, project.clone()).await,
                    expected,
                    "{case}, project {project:?}"
                );
            }
        }
    }

    #[test]
    fn test_has_field_ids_at_any_depth() {
        let nested_types = |id| {
            let child = Arc::new(field("x", DataType::Int64, id));
            let key = Arc::new(field("key", DataType::Int64, None));
            let entries = DataType::Struct(Fields::from(vec![key, child.clone()]));
            [
                DataType::Struct(Fields::from(vec![child.clone()])),
                DataType::List(child.clone()),
                DataType::LargeList(child.clone()),
                DataType::FixedSizeList(child.clone(), 2),
                DataType::ListView(child.clone()),
                DataType::LargeListView(child),
                DataType::Map(Arc::new(field("key_value", entries, None)), false),
            ]
        };
        for (id, expected) in [(None, false), (Some(1), true)] {
            for data_type in nested_types(id) {
                let fields = Fields::from(vec![
                    field("a", DataType::Int64, None),
                    field("b", data_type.clone(), None),
                ]);
                assert_eq!(has_field_ids(&fields), expected, "{data_type}");
            }
        }
        assert!(!has_field_ids(&Fields::empty()));
    }
}
