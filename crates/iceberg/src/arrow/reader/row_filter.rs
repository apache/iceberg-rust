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

//! Predicate-driven row filtering for `ArrowReader`: constructing Arrow `RowFilter`s
//! from Iceberg predicates, row-group selection based on column statistics, and
//! row-selection via the Parquet page index. Also includes byte-range row-group
//! filtering used for file splitting.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_schema::ArrowError;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{ArrowPredicateFn, RowFilter, RowSelection};
use parquet::file::metadata::ParquetMetaData;
use parquet::schema::types::SchemaDescriptor;

use super::{ArrowReader, PredicateConverter};
use crate::arrow::record_batch_transformer::RecordBatchTransformerBuilder;
use crate::error::{Result, invalid_data};
use crate::expr::BoundPredicate;
use crate::expr::visitors::bound_predicate_visitor::visit;
use crate::expr::visitors::page_index_evaluator::PageIndexEvaluator;
use crate::expr::visitors::row_group_metrics_evaluator::RowGroupMetricsEvaluator;
use crate::spec::{NestedFieldRef, Schema, Type, prune_columns};
use crate::{Error, ErrorKind};

impl ArrowReader {
    pub(super) fn get_row_filter(
        predicates: &BoundPredicate,
        parquet_schema: &SchemaDescriptor,
        iceberg_field_ids: &HashSet<i32>,
        field_id_map: &HashMap<i32, usize>,
        snapshot_schema: &Schema,
    ) -> Result<RowFilter> {
        // Collect Parquet column indices from field ids, keeping each column's field id.
        // If the field id is not found in Parquet schema, it will be ignored due to schema evolution.
        let mut columns = Vec::with_capacity(iceberg_field_ids.len());
        columns.extend(
            iceberg_field_ids
                .iter()
                .filter_map(|field_id| field_id_map.get(field_id).map(|&idx| (idx, *field_id))),
        );
        // Leaf order is the filter batch's column order, so the transformer below passes the
        // batch through unchanged when no column needs converting.
        columns.sort_unstable();
        let (column_indices, field_ids): (Vec<_>, Vec<_>) = columns.into_iter().unzip();

        // The converter that converts `BoundPredicates` to `ArrowPredicates`
        let mut converter = PredicateConverter {
            parquet_schema,
            column_map: field_id_map,
            column_indices: &column_indices,
        };

        // After collecting required leaf column indices used in the predicate,
        // creates the projection mask for the Arrow predicates.
        let projection_mask = ProjectionMask::leaves(parquet_schema, column_indices.clone());
        let mut predicate_func = visit(&mut converter, predicates)?;
        // Predicates are bound to the table schema, so convert the filter columns to it, as the
        // reader does for its output (e.g. `int` read as `long`).
        let filter_schema = filter_schema(snapshot_schema, &field_ids)?;
        let root_ids: Vec<i32> = filter_schema
            .as_struct()
            .fields()
            .iter()
            .map(|f| f.id)
            .collect();
        let mut transformer =
            RecordBatchTransformerBuilder::new(Arc::new(filter_schema), &root_ids).build();
        let arrow_predicate = ArrowPredicateFn::new(projection_mask, move |batch| {
            let batch = transformer
                .process_record_batch(batch)
                .map_err(|err| ArrowError::ExternalError(Box::new(err)))?;
            predicate_func(batch)
        });
        Ok(RowFilter::new(vec![Box::new(arrow_predicate)]))
    }

    pub(super) fn get_selected_row_group_indices(
        predicate: &BoundPredicate,
        parquet_metadata: &Arc<ParquetMetaData>,
        field_id_map: &HashMap<i32, usize>,
        snapshot_schema: &Schema,
        candidate_row_groups: &[usize],
    ) -> Result<Vec<usize>> {
        let row_groups_metadata = parquet_metadata.row_groups();
        let mut results = Vec::with_capacity(candidate_row_groups.len());

        for &idx in candidate_row_groups {
            let row_group_metadata = row_groups_metadata.get(idx).ok_or_else(|| {
                Error::new(
                    ErrorKind::DataInvalid,
                    format!(
                        "row group index {idx} out of range ({} row groups)",
                        row_groups_metadata.len()
                    ),
                )
            })?;
            if RowGroupMetricsEvaluator::eval(
                predicate,
                row_group_metadata,
                field_id_map,
                snapshot_schema,
            )? {
                results.push(idx);
            }
        }

        Ok(results)
    }

    /// Computes a [`RowSelection`] by evaluating the filter predicate against
    /// the Parquet page index (column index + offset index).
    ///
    /// Returns `Ok(None)` when the Parquet file lacks column or offset index
    /// metadata (common with older files written before page indexes became
    /// standard). In that case page-level pruning is simply skipped; row-group
    /// filtering and the Arrow row filter still apply the predicate.
    ///
    /// `Ok(Some(empty))` case means that all rows were filtered by the predicate - returning zero rows
    pub(super) fn get_row_selection_for_filter_predicate(
        predicate: &BoundPredicate,
        parquet_metadata: &Arc<ParquetMetaData>,
        selected_row_groups: &Option<Vec<usize>>,
        field_id_map: &HashMap<i32, usize>,
        snapshot_schema: &Schema,
    ) -> Result<Option<RowSelection>> {
        let Some(page_index) = parquet_metadata.page_index() else {
            tracing::debug!("PageIndex was absent while reading this file");
            return Ok(None);
        };

        if !page_index.has_column_indexes() {
            tracing::debug!("ColumnIndex was absent while reading this file");
            return Ok(None);
        }

        if !page_index.has_offset_indexes() {
            tracing::debug!("OffsetIndex was absent while reading this file");
            return Ok(None);
        }

        // If all row groups were filtered out, return an empty RowSelection (select no rows)
        //
        if let Some(selected_row_groups) = selected_row_groups
            && selected_row_groups.is_empty()
        {
            return Ok(Some(RowSelection::from(Vec::new())));
        }

        let mut selected_row_groups_idx = 0;

        let mut results = Vec::new();
        for (idx, row_group_metadata) in parquet_metadata.row_groups().iter().enumerate() {
            if let Some(selected_row_groups) = selected_row_groups {
                // skip row groups that aren't present in selected_row_groups
                if idx == selected_row_groups[selected_row_groups_idx] {
                    selected_row_groups_idx += 1;
                } else {
                    continue;
                }
            }

            let selections_for_page = PageIndexEvaluator::eval(
                predicate,
                &parquet_metadata.page_index_for_row_group(idx),
                row_group_metadata,
                field_id_map,
                snapshot_schema,
            )?;

            results.push(selections_for_page);

            if let Some(selected_row_groups) = selected_row_groups
                && selected_row_groups_idx == selected_row_groups.len()
            {
                break;
            }
        }

        Ok(Some(
            results.into_iter().flatten().collect::<Vec<_>>().into(),
        ))
    }

    /// Filters row groups by byte range to support Iceberg's file splitting.
    ///
    /// Engines split a data file into multiple scan tasks, each covering a byte range
    /// `[start, start+length)`. Normally Iceberg planning aligns these splits to row group
    /// boundaries using the data file's `split_offsets` metadata, so a task's range never
    /// bisects a row group. But when `split_offsets` is missing (e.g. a manually written or
    /// non-conforming file), planning falls back to tiling the file at the requested split
    /// size, and a task's range can land in the middle of a row group.
    ///
    /// A row group must be read by exactly one task, otherwise its rows are duplicated. We
    /// assign ownership by the row group's midpoint: a task owns a row group only if its range
    /// contains that midpoint. Because the tasks tile the file contiguously and disjointly,
    /// each midpoint falls in exactly one task. This matches parquet-mr's `BlockMetaData`
    /// midpoint semantics. For a whole-file task (`start=0, length=fileSize`, as iceberg-rust's
    /// own planner emits) every midpoint lies in range, so all row groups are selected.
    pub(super) fn filter_row_groups_by_byte_range(
        parquet_metadata: &Arc<ParquetMetaData>,
        start: u64,
        length: u64,
    ) -> Result<Vec<usize>> {
        let row_groups = parquet_metadata.row_groups();
        let mut selected = Vec::new();
        let end = start + length;

        // Row groups are stored sequentially after the 4-byte magic header.
        let mut current_byte_offset = 4u64;

        for (idx, row_group) in row_groups.iter().enumerate() {
            let row_group_size = row_group.compressed_size() as u64;
            let row_group_midpoint = current_byte_offset + row_group_size / 2;

            // Half-open ownership: a midpoint on a task boundary belongs to the upper task,
            // so exactly one task ever claims a given row group.
            if start <= row_group_midpoint && row_group_midpoint < end {
                selected.push(idx);
            }

            current_byte_offset += row_group_size;
        }

        Ok(selected)
    }
}

/// The top-level fields holding `leaf_ids`, pruned to those leaves, in leaf order (the filter
/// batch's column order). Only these fields are converted, so the transformer's per-file setup
/// does not grow with the table's width. Fails for a leaf that is not in `snapshot_schema`,
/// because skipping it would shift the columns the predicate reads.
fn filter_schema(snapshot_schema: &Schema, leaf_ids: &[i32]) -> Result<Schema> {
    let mut roots: Vec<NestedFieldRef> = Vec::with_capacity(leaf_ids.len());
    for &id in leaf_ids {
        let accessor = snapshot_schema
            .accessor_by_field_id(id)
            .ok_or_else(|| invalid_data!("Predicate field id {id} is not in the scan schema"))?;
        let root = &snapshot_schema.as_struct().fields()[accessor.position()];
        if !roots.iter().any(|r| r.id == root.id) {
            roots.push(Arc::clone(root));
        }
    }
    let roots = Schema::builder().with_fields(roots).build()?;
    let Type::Struct(pruned) = prune_columns(&roots, leaf_ids.iter().copied(), false)? else {
        unreachable!("prune_columns returns a struct");
    };
    Schema::builder()
        .with_fields(pruned.fields().to_vec())
        .build()
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::fs::File;
    use std::sync::Arc;

    use arrow_array::cast::AsArray;
    use arrow_array::types::Int64Type;
    use arrow_array::{
        ArrayRef, Date32Array, Decimal128Array, Float32Array, Int32Array, Int64Array,
        LargeStringArray, RecordBatch, StringArray, TimestampMicrosecondArray,
    };
    use arrow_schema::{DataType, Field, Schema as ArrowSchema};
    use futures::TryStreamExt;
    use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
    use parquet::basic::Compression;
    use parquet::file::metadata::page_index::PageIndexProvider;
    use parquet::file::metadata::{FileMetaData, ParquetMetaData, ParquetMetaDataBuilder};
    use parquet::file::properties::{EnabledStatistics, WriterProperties};
    use parquet::schema::parser::parse_message_type;
    use parquet::schema::types::SchemaDescriptor;
    use tempfile::TempDir;

    use super::filter_schema;
    use crate::Runtime;
    use crate::arrow::{
        ArrowReader, ArrowReaderBuilder, ArrowReaderOptions as ReaderOptions, ParquetReadOptions,
    };
    use crate::expr::{Bind, BoundPredicate, Predicate, Reference};
    use crate::io::FileIO;
    use crate::scan::{FileScanTask, FileScanTaskDeleteFile, FileScanTaskStream};
    use crate::spec::{
        DataContentType, DataFileFormat, Datum, Literal, NestedField, NestedFieldRef,
        PartitionSpec, PrimitiveType, Schema, SchemaRef, Struct, StructType, Transform, Type,
    };

    async fn test_perform_read(
        predicate: Predicate,
        schema: SchemaRef,
        table_location: String,
        reader: ArrowReader,
    ) -> Vec<Option<String>> {
        let tasks = {
            let task = FileScanTask::builder()
                .with_file_size_in_bytes(
                    std::fs::metadata(format!("{table_location}/1.parquet"))
                        .unwrap()
                        .len(),
                )
                .with_start(0)
                .with_length(0)
                .with_data_file_path(format!("{table_location}/1.parquet"))
                .with_data_file_format(DataFileFormat::Parquet)
                .with_schema(schema.clone())
                .with_project_field_ids(vec![1])
                .with_predicate(Some(predicate.bind(schema, true).unwrap()))
                .with_case_sensitive(false)
                .build()
                .unwrap();
            Box::pin(futures::stream::iter(vec![Ok(task)])) as FileScanTaskStream
        };

        let result = reader
            .read(tasks)
            .unwrap()
            .stream()
            .try_collect::<Vec<RecordBatch>>()
            .await
            .unwrap();

        result[0].columns()[0]
            .as_string_opt::<i32>()
            .unwrap()
            .iter()
            .map(|v| v.map(ToOwned::to_owned))
            .collect::<Vec<_>>()
    }

    fn setup_kleene_logic(
        data_for_col_a: Vec<Option<String>>,
        col_a_type: DataType,
    ) -> (FileIO, SchemaRef, String, TempDir) {
        let schema = Arc::new(
            Schema::builder()
                .with_schema_id(1)
                .with_fields(vec![
                    NestedField::optional(1, "a", Type::Primitive(PrimitiveType::String)).into(),
                ])
                .build()
                .unwrap(),
        );

        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("a", col_a_type.clone(), true).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                "1".to_string(),
            )])),
        ]));

        let tmp_dir = TempDir::new().unwrap();
        let table_location = tmp_dir.path().to_str().unwrap().to_string();

        let file_io = FileIO::new_with_fs();

        let col = match col_a_type {
            DataType::Utf8 => Arc::new(StringArray::from(data_for_col_a)) as ArrayRef,
            DataType::LargeUtf8 => Arc::new(LargeStringArray::from(data_for_col_a)) as ArrayRef,
            _ => panic!("unexpected col_a_type"),
        };

        let to_write = RecordBatch::try_new(arrow_schema.clone(), vec![col]).unwrap();

        // Write the Parquet files
        let props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .build();

        let file = File::create(format!("{table_location}/1.parquet")).unwrap();
        let mut writer =
            ArrowWriter::try_new(file, to_write.schema(), Some(props.clone())).unwrap();

        writer.write(&to_write).expect("Writing batch");

        // writer must be closed to write footer
        writer.close().unwrap();

        (file_io, schema, table_location, tmp_dir)
    }

    #[tokio::test]
    async fn test_kleene_logic_or_behaviour() {
        // a IS NULL OR a = 'foo'
        let predicate = Reference::new("a")
            .is_null()
            .or(Reference::new("a").equal_to(Datum::string("foo")));

        // Table data: [NULL, "foo", "bar"]
        let data_for_col_a = vec![None, Some("foo".to_string()), Some("bar".to_string())];

        // Expected: [NULL, "foo"].
        let expected = vec![None, Some("foo".to_string())];

        let (file_io, schema, table_location, _temp_dir) =
            setup_kleene_logic(data_for_col_a, DataType::Utf8);
        let reader = ArrowReaderBuilder::new(file_io, Runtime::current()).build();

        let result_data = test_perform_read(predicate, schema, table_location, reader).await;

        assert_eq!(result_data, expected);
    }

    #[tokio::test]
    async fn test_kleene_logic_and_behaviour() {
        // a IS NOT NULL AND a != 'foo'
        let predicate = Reference::new("a")
            .is_not_null()
            .and(Reference::new("a").not_equal_to(Datum::string("foo")));

        // Table data: [NULL, "foo", "bar"]
        let data_for_col_a = vec![None, Some("foo".to_string()), Some("bar".to_string())];

        // Expected: ["bar"].
        let expected = vec![Some("bar".to_string())];

        let (file_io, schema, table_location, _temp_dir) =
            setup_kleene_logic(data_for_col_a, DataType::Utf8);
        let reader = ArrowReaderBuilder::new(file_io, Runtime::current()).build();

        let result_data = test_perform_read(predicate, schema, table_location, reader).await;

        assert_eq!(result_data, expected);
    }

    #[tokio::test]
    async fn test_predicate_cast_literal() {
        let predicates = vec![
            // a == 'foo'
            (Reference::new("a").equal_to(Datum::string("foo")), vec![
                Some("foo".to_string()),
            ]),
            // a != 'foo'
            (
                Reference::new("a").not_equal_to(Datum::string("foo")),
                vec![Some("bar".to_string())],
            ),
            // STARTS_WITH(a, 'foo')
            (Reference::new("a").starts_with(Datum::string("f")), vec![
                Some("foo".to_string()),
            ]),
            // NOT STARTS_WITH(a, 'foo')
            (
                Reference::new("a").not_starts_with(Datum::string("f")),
                vec![Some("bar".to_string())],
            ),
            // a < 'foo'
            (Reference::new("a").less_than(Datum::string("foo")), vec![
                Some("bar".to_string()),
            ]),
            // a <= 'foo'
            (
                Reference::new("a").less_than_or_equal_to(Datum::string("foo")),
                vec![Some("foo".to_string()), Some("bar".to_string())],
            ),
            // a > 'foo'
            (
                Reference::new("a").greater_than(Datum::string("bar")),
                vec![Some("foo".to_string())],
            ),
            // a >= 'foo'
            (
                Reference::new("a").greater_than_or_equal_to(Datum::string("foo")),
                vec![Some("foo".to_string())],
            ),
            // a IN ('foo', 'bar')
            (
                Reference::new("a").is_in([Datum::string("foo"), Datum::string("baz")]),
                vec![Some("foo".to_string())],
            ),
            // a NOT IN ('foo', 'bar')
            (
                Reference::new("a").is_not_in([Datum::string("foo"), Datum::string("baz")]),
                vec![Some("bar".to_string())],
            ),
        ];

        // Table data: ["foo", "bar"]
        let data_for_col_a = vec![Some("foo".to_string()), Some("bar".to_string())];

        let (file_io, schema, table_location, _temp_dir) =
            setup_kleene_logic(data_for_col_a, DataType::LargeUtf8);
        let reader = ArrowReaderBuilder::new(file_io, Runtime::current()).build();

        for (predicate, expected) in predicates {
            println!("testing predicate {predicate}");
            let result_data = test_perform_read(
                predicate.clone(),
                schema.clone(),
                table_location.clone(),
                reader.clone(),
            )
            .await;

            assert_eq!(result_data, expected, "predicate={predicate}");
        }
    }

    /// Writes `column` as field 1, with and without a field id, reads it back as `iceberg_type`
    /// under `predicate`, and checks the values that survive (`None` when no row does).
    async fn assert_promoted_reads(
        column: ArrayRef,
        iceberg_type: PrimitiveType,
        predicate: Predicate,
        expected: Option<ArrayRef>,
    ) {
        let tmp = TempDir::new().unwrap();
        let schema = value_schema(Type::Primitive(iceberg_type));
        let reader = ArrowReaderBuilder::new(FileIO::new_with_fs(), Runtime::current()).build();
        for with_field_id in [true, false] {
            // Without a field id, the reader assigns one by position.
            let path = format!("{}/{with_field_id}.parquet", tmp.path().to_str().unwrap());
            let field = if with_field_id {
                field_with_id("v", column.data_type().clone(), 1)
            } else {
                Field::new("v", column.data_type().clone(), false)
            };
            let arrow_schema = Arc::new(ArrowSchema::new(vec![field]));
            let batch = RecordBatch::try_new(arrow_schema.clone(), vec![column.clone()]).unwrap();
            write_row_groups(&path, arrow_schema, vec![batch], false);

            let (batches, _) = read_once(
                reader.clone(),
                &path,
                schema.clone(),
                vec![1],
                predicate.clone(),
                None,
                vec![],
            )
            .await;
            let actual = collapse(&batches).map(|batch| Arc::clone(batch.column(0)));
            assert_eq!(
                actual, expected,
                "{predicate}, with_field_id = {with_field_id}"
            );
        }
    }

    /// The filter schema holds each filter leaf's top-level field, pruned to the filter leaves,
    /// in leaf order. A leaf missing from the schema fails.
    #[test]
    fn test_filter_schema_prunes_nested_roots() {
        let person = |fields: Vec<NestedFieldRef>| {
            NestedField::required(2, "person", Type::Struct(StructType::new(fields))).into()
        };
        let n = || NestedField::required(3, "n", Type::Primitive(PrimitiveType::Long)).into();
        let m = || NestedField::optional(4, "m", Type::Primitive(PrimitiveType::Int)).into();
        let id = || NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into();
        let schema = Schema::builder()
            .with_fields(vec![id(), person(vec![n(), m()])])
            .build()
            .unwrap();

        for (leaf_ids, expected_fields) in [
            (vec![3], vec![person(vec![n()])]),
            (vec![4, 1, 3], vec![person(vec![n(), m()]), id()]),
            (vec![], vec![]),
        ] {
            let filter_schema = filter_schema(&schema, &leaf_ids).unwrap();
            assert_eq!(
                filter_schema.as_struct().fields(),
                expected_fields,
                "{leaf_ids:?}"
            );
        }
        assert!(filter_schema(&schema, &[3, 9]).is_err());
    }

    /// A file written before a type promotion keeps the old physical type, so the row
    /// filter must compare its values promoted to the table type.
    #[tokio::test]
    async fn test_predicate_on_promoted_column() {
        let v = || Reference::new("v");
        // The literal is out of `int` range.
        assert_promoted_reads(
            Arc::new(Int32Array::from(vec![1, 2])),
            PrimitiveType::Long,
            v().less_than(Datum::long(i64::from(i32::MAX) + 1)),
            Some(Arc::new(Int64Array::from(vec![1, 2]))),
        )
        .await;
        // 0.1f32 promotes to a double slightly above 0.1, so it no longer equals 0.1.
        assert_promoted_reads(
            Arc::new(Float32Array::from(vec![0.1])),
            PrimitiveType::Double,
            v().equal_to(Datum::double(0.1)),
            None,
        )
        .await;
        // 2024-01-01 promotes to midnight, which is before noon on that day.
        assert_promoted_reads(
            Arc::new(Date32Array::from(vec![19723])),
            PrimitiveType::Timestamp,
            v().less_than(Datum::timestamp_from_str("2024-01-01T12:00:00").unwrap()),
            Some(Arc::new(TimestampMicrosecondArray::from(vec![
                1_704_067_200_000_000,
            ]))),
        )
        .await;
    }

    /// Verifies that file splits respect byte ranges and only read specific row groups.
    #[tokio::test]
    async fn test_file_splits_respect_byte_ranges() {
        use arrow_array::Int32Array;
        use parquet::file::reader::{FileReader, SerializedFileReader};

        let schema = Arc::new(
            Schema::builder()
                .with_schema_id(1)
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                ])
                .build()
                .unwrap(),
        );

        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int32, false).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                "1".to_string(),
            )])),
        ]));

        let tmp_dir = TempDir::new().unwrap();
        let table_location = tmp_dir.path().to_str().unwrap().to_string();
        let file_path = format!("{table_location}/multi_row_group.parquet");

        // Force each batch into its own row group for testing byte range filtering.
        let batch1 = RecordBatch::try_new(arrow_schema.clone(), vec![Arc::new(Int32Array::from(
            (0..100).collect::<Vec<i32>>(),
        ))])
        .unwrap();
        let batch2 = RecordBatch::try_new(arrow_schema.clone(), vec![Arc::new(Int32Array::from(
            (100..200).collect::<Vec<i32>>(),
        ))])
        .unwrap();
        let batch3 = RecordBatch::try_new(arrow_schema.clone(), vec![Arc::new(Int32Array::from(
            (200..300).collect::<Vec<i32>>(),
        ))])
        .unwrap();

        let props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .set_max_row_group_row_count(Some(100))
            .build();

        let file = File::create(&file_path).unwrap();
        let mut writer = ArrowWriter::try_new(file, arrow_schema.clone(), Some(props)).unwrap();
        writer.write(&batch1).expect("Writing batch 1");
        writer.write(&batch2).expect("Writing batch 2");
        writer.write(&batch3).expect("Writing batch 3");
        writer.close().unwrap();

        // Read the file metadata to get row group byte positions
        let file = File::open(&file_path).unwrap();
        let reader = SerializedFileReader::new(file).unwrap();
        let metadata = reader.metadata();

        println!("File has {} row groups", metadata.num_row_groups());
        assert_eq!(metadata.num_row_groups(), 3, "Expected 3 row groups");

        // Get byte positions for each row group
        let row_group_0 = metadata.row_group(0);
        let row_group_1 = metadata.row_group(1);
        let row_group_2 = metadata.row_group(2);

        let rg0_start = 4u64; // Parquet files start with 4-byte magic "PAR1"
        let rg1_start = rg0_start + row_group_0.compressed_size() as u64;
        let rg2_start = rg1_start + row_group_1.compressed_size() as u64;
        let file_end = rg2_start + row_group_2.compressed_size() as u64;

        println!(
            "Row group 0: {} rows, starts at byte {}, {} bytes compressed",
            row_group_0.num_rows(),
            rg0_start,
            row_group_0.compressed_size()
        );
        println!(
            "Row group 1: {} rows, starts at byte {}, {} bytes compressed",
            row_group_1.num_rows(),
            rg1_start,
            row_group_1.compressed_size()
        );
        println!(
            "Row group 2: {} rows, starts at byte {}, {} bytes compressed",
            row_group_2.num_rows(),
            rg2_start,
            row_group_2.compressed_size()
        );

        let file_io = FileIO::new_with_fs();
        let reader = ArrowReaderBuilder::new(file_io, Runtime::current()).build();

        // Task 1: read only the first row group
        let task1 = FileScanTask::builder()
            .with_file_size_in_bytes(std::fs::metadata(&file_path).unwrap().len())
            .with_start(rg0_start)
            .with_length(row_group_0.compressed_size() as u64)
            .with_data_file_path(file_path.clone())
            .with_data_file_format(DataFileFormat::Parquet)
            .with_schema(schema.clone())
            .with_project_field_ids(vec![1])
            .with_record_count(Some(100))
            .with_case_sensitive(false)
            .build()
            .unwrap();

        // Task 2: read the second and third row groups
        let task2 = FileScanTask::builder()
            .with_file_size_in_bytes(std::fs::metadata(&file_path).unwrap().len())
            .with_start(rg1_start)
            .with_length(file_end - rg1_start)
            .with_data_file_path(file_path.clone())
            .with_data_file_format(DataFileFormat::Parquet)
            .with_schema(schema.clone())
            .with_project_field_ids(vec![1])
            .with_record_count(Some(200))
            .with_case_sensitive(false)
            .build()
            .unwrap();

        let tasks1 = Box::pin(futures::stream::iter(vec![Ok(task1)])) as FileScanTaskStream;
        let result1 = reader
            .clone()
            .read(tasks1)
            .unwrap()
            .stream()
            .try_collect::<Vec<RecordBatch>>()
            .await
            .unwrap();

        let total_rows_task1: usize = result1.iter().map(|b| b.num_rows()).sum();
        println!(
            "Task 1 (bytes {}-{}) returned {} rows",
            rg0_start,
            rg0_start + row_group_0.compressed_size() as u64,
            total_rows_task1
        );

        let tasks2 = Box::pin(futures::stream::iter(vec![Ok(task2)])) as FileScanTaskStream;
        let result2 = reader
            .read(tasks2)
            .unwrap()
            .stream()
            .try_collect::<Vec<RecordBatch>>()
            .await
            .unwrap();

        let total_rows_task2: usize = result2.iter().map(|b| b.num_rows()).sum();
        println!("Task 2 (bytes {rg1_start}-{file_end}) returned {total_rows_task2} rows");

        assert_eq!(
            total_rows_task1, 100,
            "Task 1 should read only the first row group (100 rows), but got {total_rows_task1} rows"
        );

        assert_eq!(
            total_rows_task2, 200,
            "Task 2 should read only the second+third row groups (200 rows), but got {total_rows_task2} rows"
        );

        // Verify the actual data values are correct (not just the row count)
        if total_rows_task1 > 0 {
            let first_batch = &result1[0];
            let id_col = first_batch
                .column(0)
                .as_primitive::<arrow_array::types::Int32Type>();
            let first_val = id_col.value(0);
            let last_val = id_col.value(id_col.len() - 1);
            println!("Task 1 data range: {first_val} to {last_val}");

            assert_eq!(first_val, 0, "Task 1 should start with id=0");
            assert_eq!(last_val, 99, "Task 1 should end with id=99");
        }

        if total_rows_task2 > 0 {
            let first_batch = &result2[0];
            let id_col = first_batch
                .column(0)
                .as_primitive::<arrow_array::types::Int32Type>();
            let first_val = id_col.value(0);
            println!("Task 2 first value: {first_val}");

            assert_eq!(first_val, 100, "Task 2 should start with id=100, not id=0");
        }

        // Combining byte-range and predicate row-group filtering should narrow the
        // split's candidates instead of evaluating and intersecting independent lists.
        // This task owns row groups 1 and 2, while the predicate can match row groups
        // 0 and 2. Only row group 2 should be read.
        let predicate = Reference::new("id")
            .less_than(Datum::int(100))
            .or(Reference::new("id").greater_than_or_equal_to(Datum::int(200)))
            .bind(schema.clone(), true)
            .unwrap();

        // Test the pruning decision directly, not just the final filtered rows.
        let parquet_metadata = Arc::new((*metadata).clone());
        let field_id_map = HashMap::from([(1, 0)]);
        for (candidates, expected) in [(vec![1, 2], vec![2]), (vec![0, 1], vec![0])] {
            let selected = ArrowReader::get_selected_row_group_indices(
                &predicate,
                &parquet_metadata,
                &field_id_map,
                schema.as_ref(),
                &candidates,
            )
            .unwrap();
            assert_eq!(selected, expected);
        }

        let task = FileScanTask::builder()
            .with_file_size_in_bytes(std::fs::metadata(&file_path).unwrap().len())
            .with_start(rg1_start)
            .with_length(file_end - rg1_start)
            .with_data_file_path(file_path.clone())
            .with_data_file_format(DataFileFormat::Parquet)
            .with_schema(schema.clone())
            .with_project_field_ids(vec![1])
            .with_predicate(Some(predicate))
            .with_record_count(Some(200))
            .with_case_sensitive(false)
            .build()
            .unwrap();

        let reader = ArrowReaderBuilder::new(FileIO::new_with_fs(), Runtime::current())
            .with_options(
                ReaderOptions::builder()
                    .with_row_group_filtering_enabled(true)
                    .build(),
            )
            .build();
        let tasks = Box::pin(futures::stream::iter(vec![Ok(task)])) as FileScanTaskStream;
        let result = reader
            .read(tasks)
            .unwrap()
            .stream()
            .try_collect::<Vec<RecordBatch>>()
            .await
            .unwrap();

        let mut ids = Vec::new();
        for batch in &result {
            let id_col = batch
                .column(0)
                .as_primitive::<arrow_array::types::Int32Type>();
            ids.extend((0..id_col.len()).map(|index| id_col.value(index)));
        }

        assert_eq!(ids, (200..300).collect::<Vec<_>>());
    }

    /// A single data file split into multiple sub-row-group byte ranges (as Spark/Iceberg
    /// planning produces when split-size is smaller than a row group) must still yield each
    /// row exactly once. The previous overlap-based selection let every split whose byte range
    /// touched a row group read it, duplicating rows; ownership by midpoint reads each row group
    /// from exactly one split.
    #[tokio::test]
    async fn test_sub_row_group_splits_do_not_duplicate_rows() {
        use arrow_array::Int32Array;

        let schema = Arc::new(
            Schema::builder()
                .with_schema_id(1)
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                ])
                .build()
                .unwrap(),
        );

        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int32, false).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                "1".to_string(),
            )])),
        ]));

        let tmp_dir = TempDir::new().unwrap();
        let table_location = tmp_dir.path().to_str().unwrap().to_string();
        let file_path = format!("{table_location}/sub_split.parquet");

        // Three row groups of 100 rows each (ids 0..300).
        let props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .set_max_row_group_row_count(Some(100))
            .build();
        let file = File::create(&file_path).unwrap();
        let mut writer = ArrowWriter::try_new(file, arrow_schema.clone(), Some(props)).unwrap();
        for chunk in [0..100, 100..200, 200..300] {
            let batch = RecordBatch::try_new(arrow_schema.clone(), vec![Arc::new(
                Int32Array::from(chunk.collect::<Vec<i32>>()),
            )])
            .unwrap();
            writer.write(&batch).expect("Writing batch");
        }
        writer.close().unwrap();

        let file_size = std::fs::metadata(&file_path).unwrap().len();
        let file_io = FileIO::new_with_fs();
        let reader = ArrowReaderBuilder::new(file_io, Runtime::current()).build();

        // Tile the whole file into 64-byte splits, mirroring Spark's split-size planning, and
        // read every split. A 64-byte split is far smaller than a row group, so each row group
        // is touched by several splits but must be owned (read) by exactly one.
        let mut ids = Vec::new();
        let split_size = 64u64;
        let mut start = 0u64;
        while start < file_size {
            let length = split_size.min(file_size - start);
            let task = FileScanTask::builder()
                .with_file_size_in_bytes(file_size)
                .with_start(start)
                .with_length(length)
                .with_data_file_path(file_path.clone())
                .with_data_file_format(DataFileFormat::Parquet)
                .with_schema(schema.clone())
                .with_project_field_ids(vec![1])
                .with_case_sensitive(false)
                .build()
                .unwrap();

            let tasks = Box::pin(futures::stream::iter(vec![Ok(task)])) as FileScanTaskStream;
            let batches = reader
                .clone()
                .read(tasks)
                .unwrap()
                .stream()
                .try_collect::<Vec<RecordBatch>>()
                .await
                .unwrap();

            for batch in &batches {
                let col = batch
                    .column(0)
                    .as_primitive::<arrow_array::types::Int32Type>();
                ids.extend(col.values().iter().copied());
            }

            start += length;
        }

        ids.sort_unstable();
        assert_eq!(
            ids,
            (0..300).collect::<Vec<i32>>(),
            "each row must be read exactly once across all splits, got {} rows",
            ids.len()
        );
    }

    /// When a split boundary lands exactly on a row group's midpoint, half-open ownership
    /// (`start <= midpoint < end`) must hand that row group to the upper split only: the lower
    /// split ends at the midpoint and so excludes it, the upper split starts at the midpoint and
    /// so claims it. Two splits meeting exactly at the middle row group's midpoint must therefore
    /// read every row once, with the middle row group going to the upper split.
    #[tokio::test]
    async fn test_split_boundary_on_row_group_midpoint() {
        use arrow_array::Int32Array;
        use parquet::file::reader::{FileReader, SerializedFileReader};

        let schema = Arc::new(
            Schema::builder()
                .with_schema_id(1)
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                ])
                .build()
                .unwrap(),
        );

        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int32, false).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                "1".to_string(),
            )])),
        ]));

        let tmp_dir = TempDir::new().unwrap();
        let table_location = tmp_dir.path().to_str().unwrap().to_string();
        let file_path = format!("{table_location}/midpoint.parquet");

        // Three row groups of 100 rows each (ids 0..300).
        let props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .set_max_row_group_row_count(Some(100))
            .build();
        let file = File::create(&file_path).unwrap();
        let mut writer = ArrowWriter::try_new(file, arrow_schema.clone(), Some(props)).unwrap();
        for chunk in [0..100, 100..200, 200..300] {
            let batch = RecordBatch::try_new(arrow_schema.clone(), vec![Arc::new(
                Int32Array::from(chunk.collect::<Vec<i32>>()),
            )])
            .unwrap();
            writer.write(&batch).expect("Writing batch");
        }
        writer.close().unwrap();

        // Locate the middle row group's exact midpoint. Row groups are stored back to back after
        // the 4-byte magic header.
        let metadata = SerializedFileReader::new(File::open(&file_path).unwrap())
            .unwrap()
            .metadata()
            .clone();
        assert_eq!(metadata.num_row_groups(), 3);
        let rg1_start = 4 + metadata.row_group(0).compressed_size() as u64;
        let rg1_size = metadata.row_group(1).compressed_size() as u64;
        let rg1_midpoint = rg1_start + rg1_size / 2;
        let file_end = rg1_start + rg1_size + metadata.row_group(2).compressed_size() as u64;

        let file_size = std::fs::metadata(&file_path).unwrap().len();
        let file_io = FileIO::new_with_fs();
        let reader = ArrowReaderBuilder::new(file_io, Runtime::current()).build();

        // Two splits meeting exactly at rg1's midpoint. The lower split ends there, the upper
        // starts there; the middle row group must fall to the upper split alone.
        let mut per_split = Vec::new();
        for (start, end) in [(0, rg1_midpoint), (rg1_midpoint, file_end)] {
            let task = FileScanTask::builder()
                .with_file_size_in_bytes(file_size)
                .with_start(start)
                .with_length(end - start)
                .with_data_file_path(file_path.clone())
                .with_data_file_format(DataFileFormat::Parquet)
                .with_schema(schema.clone())
                .with_project_field_ids(vec![1])
                .with_case_sensitive(false)
                .build()
                .unwrap();

            let tasks = Box::pin(futures::stream::iter(vec![Ok(task)])) as FileScanTaskStream;
            let batches = reader
                .clone()
                .read(tasks)
                .unwrap()
                .stream()
                .try_collect::<Vec<RecordBatch>>()
                .await
                .unwrap();

            let mut ids = Vec::new();
            for batch in &batches {
                let col = batch
                    .column(0)
                    .as_primitive::<arrow_array::types::Int32Type>();
                ids.extend(col.values().iter().copied());
            }
            per_split.push(ids);
        }

        assert_eq!(
            per_split[0],
            (0..100).collect::<Vec<i32>>(),
            "lower split, ending at rg1's midpoint, must read only rg0"
        );
        assert_eq!(
            per_split[1],
            (100..300).collect::<Vec<i32>>(),
            "upper split, starting at rg1's midpoint, must read rg1 and rg2"
        );
    }

    fn int_schema() -> SchemaRef {
        Arc::new(
            Schema::builder()
                .with_schema_id(1)
                .with_fields(vec![Arc::new(NestedField::required(
                    1,
                    "x",
                    Type::Primitive(PrimitiveType::Int),
                ))])
                .build()
                .unwrap(),
        )
    }

    fn simple_predicate(schema: SchemaRef) -> BoundPredicate {
        Reference::new("x")
            .greater_than(Datum::int(0))
            .bind(schema.clone(), false)
            .unwrap()
    }

    fn field_id_map() -> HashMap<i32, usize> {
        let mut m = HashMap::new();
        m.insert(1_i32, 0_usize);
        m
    }

    fn metadata_no_page_indexes() -> Arc<ParquetMetaData> {
        let msg_type = parse_message_type("message schema { REQUIRED INT32 x; }").unwrap();
        let schema_desc = Arc::new(SchemaDescriptor::new(Arc::new(msg_type)));
        let file_meta = FileMetaData::new(2, 0, None, None, schema_desc.clone(), None);
        Arc::new(ParquetMetaDataBuilder::new(file_meta).build())
    }

    #[derive(Debug)]
    struct TestPageIndexProvider {
        has_column_indexes: bool,
        has_offset_indexes: bool,
    }

    impl PageIndexProvider for TestPageIndexProvider {
        fn has_offset_indexes(&self) -> bool {
            self.has_offset_indexes
        }

        fn has_column_indexes(&self) -> bool {
            self.has_column_indexes
        }

        fn column_index(
            &self,
            _: usize,
            _: usize,
        ) -> Option<&parquet::file::page_index::column_index::ColumnIndexMetaData> {
            None
        }

        fn offset_index(
            &self,
            _: usize,
            _: usize,
        ) -> Option<&parquet::file::page_index::offset_index::OffsetIndexMetaData> {
            None
        }

        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
    }

    fn metadata_column_index_only() -> Arc<ParquetMetaData> {
        let msg_type = parse_message_type("message schema { REQUIRED INT32 x; }").unwrap();
        let schema_desc = Arc::new(SchemaDescriptor::new(Arc::new(msg_type)));
        let file_meta = FileMetaData::new(2, 0, None, None, schema_desc, None);
        Arc::new(
            ParquetMetaDataBuilder::new(file_meta)
                .set_page_index(Some(Arc::new(TestPageIndexProvider {
                    has_column_indexes: true,
                    has_offset_indexes: false,
                })))
                .build(),
        )
    }

    fn metadata_with_both_indexes() -> Arc<ParquetMetaData> {
        let msg_type = parse_message_type("message schema { REQUIRED INT32 x; }").unwrap();
        let schema_desc = Arc::new(SchemaDescriptor::new(Arc::new(msg_type)));
        let file_meta = FileMetaData::new(2, 0, None, None, schema_desc, None);
        Arc::new(
            ParquetMetaDataBuilder::new(file_meta)
                .set_page_index(Some(Arc::new(TestPageIndexProvider {
                    has_column_indexes: true,
                    has_offset_indexes: true,
                })))
                .build(),
        )
    }

    /// A `FileScanTask` built or deserialized outside `TableScan` carries an
    /// un-normalized predicate, so a raw `Not(...)` can reach the reader.
    #[tokio::test]
    async fn test_not_predicate_read_returns_matching_rows() {
        use arrow_array::Int32Array;

        let schema = int_schema();
        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("x", DataType::Int32, false).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                "1".to_string(),
            )])),
        ]));

        let tmp_dir = TempDir::new().unwrap();
        let table_location = tmp_dir.path().to_str().unwrap().to_string();
        let file_path = format!("{table_location}/not_pred.parquet");

        let file = File::create(&file_path).unwrap();
        let mut writer = ArrowWriter::try_new(file, arrow_schema.clone(), None).unwrap();
        let batch = RecordBatch::try_new(arrow_schema.clone(), vec![Arc::new(Int32Array::from(
            (0..=10).collect::<Vec<i32>>(),
        ))])
        .unwrap();
        writer.write(&batch).expect("Writing batch");
        writer.close().unwrap();

        // NOT(x > 5) == x <= 5, bound without rewriting, as a non-TableScan caller
        // would supply it.
        let predicate = (!Reference::new("x").greater_than(Datum::int(5)))
            .bind(schema.clone(), false)
            .unwrap();
        assert!(
            matches!(predicate, BoundPredicate::Not(_)),
            "test must drive a raw Not(...) node"
        );

        let reader = ArrowReaderBuilder::new(FileIO::new_with_fs(), Runtime::current())
            .with_options(
                ReaderOptions::builder()
                    .with_row_group_filtering_enabled(true)
                    .build(),
            )
            .build();

        let task = FileScanTask::builder()
            .with_file_size_in_bytes(std::fs::metadata(&file_path).unwrap().len())
            .with_start(0)
            .with_length(0)
            .with_data_file_path(file_path)
            .with_data_file_format(DataFileFormat::Parquet)
            .with_schema(schema.clone())
            .with_project_field_ids(vec![1])
            .with_predicate(Some(predicate))
            .with_case_sensitive(false)
            .build()
            .unwrap();

        let tasks = Box::pin(futures::stream::iter(vec![Ok(task)])) as FileScanTaskStream;
        let batches = reader
            .read(tasks)
            .unwrap()
            .stream()
            .try_collect::<Vec<RecordBatch>>()
            .await
            .unwrap();

        let mut values = Vec::new();
        for batch in &batches {
            let col = batch
                .column(0)
                .as_primitive::<arrow_array::types::Int32Type>();
            values.extend(col.values().iter().copied());
        }

        assert_eq!(values, (0..=5).collect::<Vec<i32>>());
    }

    #[tokio::test]
    async fn test_not_predicate_read_through_page_index() {
        use arrow_array::Int32Array;
        use parquet::file::reader::{FileReader, SerializedFileReader};
        use parquet::file::serialized_reader::ReadOptionsBuilder;

        let schema = int_schema();
        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("x", DataType::Int32, false).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                "1".to_string(),
            )])),
        ]));

        let tmp_dir = TempDir::new().unwrap();
        let table_location = tmp_dir.path().to_str().unwrap().to_string();
        let file_path = format!("{table_location}/not_pred_pages.parquet");

        let file = File::create(&file_path).unwrap();
        let mut writer = ArrowWriter::try_new(file, arrow_schema.clone(), None).unwrap();
        let batch = RecordBatch::try_new(arrow_schema.clone(), vec![Arc::new(Int32Array::from(
            (0..100).collect::<Vec<i32>>(),
        ))])
        .unwrap();
        writer.write(&batch).expect("Writing batch");
        writer.close().unwrap();

        {
            let f = File::open(&file_path).unwrap();
            let opts = ReadOptionsBuilder::new().with_page_index().build();
            let rdr = SerializedFileReader::new_with_options(f, opts).unwrap();
            assert!(
                rdr.metadata()
                    .page_index()
                    .is_some_and(|page_index| page_index.has_column_indexes()),
                "fixture must carry a column index so the page-index path runs"
            );
        }

        // NOT(x >= 50) == x < 50, as a non-TableScan caller would supply it.
        let predicate = (!Reference::new("x").greater_than_or_equal_to(Datum::int(50)))
            .bind(schema.clone(), false)
            .unwrap();
        assert!(matches!(predicate, BoundPredicate::Not(_)));

        let reader = ArrowReaderBuilder::new(FileIO::new_with_fs(), Runtime::current())
            .with_options(
                ReaderOptions::builder()
                    .with_row_group_filtering_enabled(false)
                    .with_row_selection_enabled(true)
                    .build(),
            )
            .build();

        let task = FileScanTask::builder()
            .with_file_size_in_bytes(std::fs::metadata(&file_path).unwrap().len())
            .with_start(0)
            .with_length(0)
            .with_data_file_path(file_path)
            .with_data_file_format(DataFileFormat::Parquet)
            .with_schema(schema.clone())
            .with_project_field_ids(vec![1])
            .with_predicate(Some(predicate))
            .with_case_sensitive(false)
            .build()
            .unwrap();

        let tasks = Box::pin(futures::stream::iter(vec![Ok(task)])) as FileScanTaskStream;
        let batches = reader
            .read(tasks)
            .unwrap()
            .stream()
            .try_collect::<Vec<RecordBatch>>()
            .await
            .unwrap();

        let mut values = Vec::new();
        for batch in &batches {
            let col = batch
                .column(0)
                .as_primitive::<arrow_array::types::Int32Type>();
            values.extend(col.values().iter().copied());
        }

        assert_eq!(values, (0..50).collect::<Vec<i32>>());
    }

    #[test]
    fn test_row_group_pruning_rejects_invalid_candidate() {
        let schema = int_schema();
        let predicate = simple_predicate(schema.clone());
        let metadata = metadata_no_page_indexes();

        let err = ArrowReader::get_selected_row_group_indices(
            &predicate,
            &metadata,
            &field_id_map(),
            schema.as_ref(),
            &[0],
        )
        .unwrap_err();

        assert_eq!(err.kind(), crate::ErrorKind::DataInvalid);
    }

    /// Testing suite regarding: https://github.com/apache/iceberg-rust/issues/2452
    /// Testing when: both indices are absent, some present, both present
    #[test]
    fn test_absent_column_index_returns_ok_none() {
        let schema = int_schema();
        let predicate = simple_predicate(schema.clone());
        let metadata = metadata_no_page_indexes();
        let field_id_map = field_id_map();

        let result = ArrowReader::get_row_selection_for_filter_predicate(
            &predicate,
            &metadata,
            &None,
            &field_id_map,
            schema.as_ref(),
        );

        assert!(
            result.is_ok(),
            "expected Ok(_), got Err: {:?}",
            result.unwrap_err()
        );
        assert!(
            result.unwrap().is_none(),
            "expected Ok(None) when column index is absent"
        );
    }

    #[test]
    fn test_absent_offset_index_returns_ok_none() {
        let schema = int_schema();
        let predicate = simple_predicate(schema.clone());
        let metadata = metadata_column_index_only();
        let field_id_map = field_id_map();

        let result = ArrowReader::get_row_selection_for_filter_predicate(
            &predicate,
            &metadata,
            &None,
            &field_id_map,
            schema.as_ref(),
        );

        assert!(
            result.is_ok(),
            "expected Ok(_), got Err: {:?}",
            result.unwrap_err()
        );
        assert!(
            result.unwrap().is_none(),
            "expected Ok(None) when offset index is absent"
        );
    }

    #[test]
    fn test_absent_column_index_with_selected_row_groups_returns_ok_none() {
        let schema = int_schema();
        let predicate = simple_predicate(schema.clone());
        let metadata = metadata_no_page_indexes();
        let field_id_map = field_id_map();
        let selected = Some(vec![0usize, 1]);

        let result = ArrowReader::get_row_selection_for_filter_predicate(
            &predicate,
            &metadata,
            &selected,
            &field_id_map,
            schema.as_ref(),
        );

        assert!(result.is_ok());
        assert!(
            result.unwrap().is_none(),
            "absent column index must short-circuit before selected_row_groups is inspected"
        );
    }

    #[test]
    fn test_absent_offset_index_with_selected_row_groups_returns_ok_none() {
        let schema = int_schema();
        let predicate = simple_predicate(schema.clone());
        let metadata = metadata_column_index_only();
        let field_id_map = field_id_map();
        let selected = Some(vec![0usize]);

        let result = ArrowReader::get_row_selection_for_filter_predicate(
            &predicate,
            &metadata,
            &selected,
            &field_id_map,
            schema.as_ref(),
        );

        assert!(result.is_ok());
        assert!(
            result.unwrap().is_none(),
            "absent offset index must short-circuit before selected_row_groups is inspected"
        );
    }

    #[test]
    fn test_absent_column_index_with_empty_selected_row_groups_returns_ok_none() {
        let schema = int_schema();
        let predicate = simple_predicate(schema.clone());
        let metadata = metadata_no_page_indexes();
        let field_id_map = field_id_map();
        let selected: Option<Vec<usize>> = Some(vec![]);

        let result = ArrowReader::get_row_selection_for_filter_predicate(
            &predicate,
            &metadata,
            &selected,
            &field_id_map,
            schema.as_ref(),
        );

        assert!(result.is_ok());
        assert!(
            result.unwrap().is_none(),
            "column index check must fire before the empty-selected-row-groups branch"
        );
    }

    #[test]
    fn test_both_indexes_present_empty_selected_row_groups_returns_ok_some_empty() {
        let schema = int_schema();
        let predicate = simple_predicate(schema.clone());
        let metadata = metadata_with_both_indexes();
        let field_id_map = field_id_map();
        let selected: Option<Vec<usize>> = Some(vec![]);

        let result = ArrowReader::get_row_selection_for_filter_predicate(
            &predicate,
            &metadata,
            &selected,
            &field_id_map,
            schema.as_ref(),
        );

        assert!(
            result.is_ok(),
            "expected Ok(_), got Err: {:?}",
            result.unwrap_err()
        );

        let row_selection = result.unwrap().expect(
            "expected Ok(Some(_)) when both indexes are present and all row groups are filtered",
        );

        assert_eq!(
            row_selection.row_count(),
            0,
            "RowSelection must be empty (zero rows selected) when selected_row_groups is empty"
        );
    }

    /// Full-suite regression test for issue: https://github.com/apache/iceberg-rust/issues/2452
    #[tokio::test]
    async fn test_scan_without_page_indexes_does_not_error() {
        // Building schema (both iceberg and arrow for RecordBatch)
        let iceberg_schema = Arc::new(
            Schema::builder()
                .with_schema_id(1)
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                    NestedField::optional(2, "name", Type::Primitive(PrimitiveType::String)).into(),
                ])
                .build()
                .unwrap(),
        );

        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int32, false).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                "1".to_string(),
            )])),
            Field::new("name", DataType::Utf8, true).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                "2".to_string(),
            )])),
        ]));

        let tmp_dir = TempDir::new().unwrap();
        let file_path = format!("{}/data.parquet", tmp_dir.path().to_str().unwrap());

        let props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            // Disabling page statistics
            .set_statistics_enabled(EnabledStatistics::None)
            .build();

        let batch = RecordBatch::try_new(arrow_schema.clone(), vec![
            Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5])) as ArrayRef,
            Arc::new(StringArray::from(vec![
                Some("alice"),
                Some("bob"),
                None,
                Some("dana"),
                Some("eve"),
            ])) as ArrayRef,
        ])
        .unwrap();

        let file = File::create(&file_path).unwrap();
        let mut writer = ArrowWriter::try_new(file, arrow_schema.clone(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        // Truly exercising a file without column/offset index
        {
            use parquet::file::reader::{FileReader, SerializedFileReader};
            let f = File::open(&file_path).unwrap();
            let rdr = SerializedFileReader::new(f).unwrap();
            assert!(
                rdr.metadata().page_index().is_none(),
                "test fixture must produce a file without a column index"
            );
        }

        // Predicate: id > 2
        let predicate = Reference::new("id")
            .greater_than(Datum::int(2))
            .bind(iceberg_schema.clone(), false)
            .unwrap();

        let file_io = FileIO::new_with_fs();
        let reader = ArrowReaderBuilder::new(file_io.clone(), Runtime::current())
            // Enabling row selection ()
            .with_options(
                ReaderOptions::builder()
                    .with_row_selection_enabled(true)
                    .build(),
            )
            .build();

        let file_size = std::fs::metadata(&file_path).unwrap().len();
        let task = FileScanTask::builder()
            .with_file_size_in_bytes(file_size)
            .with_start(0)
            .with_length(0)
            .with_data_file_path(file_path.clone())
            .with_data_file_format(DataFileFormat::Parquet)
            .with_schema(iceberg_schema.clone())
            .with_project_field_ids(vec![1, 2])
            .with_predicate(Some(predicate))
            .with_case_sensitive(false)
            .build()
            .unwrap();

        let stream = Box::pin(futures::stream::iter(vec![Ok(task)])) as FileScanTaskStream;
        let batches: Vec<RecordBatch> = reader
            .read(stream)
            .unwrap()
            .stream()
            .try_collect()
            .await
            .unwrap();

        let ids: Vec<i32> = batches
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();

        assert_eq!(
            ids,
            vec![3, 4, 5],
            "predicate must still be enforced via Arrow row filter even without page indexes"
        );

        // Absent index + position delete field present
        let pos_del_path = format!("{}/pos-del.parquet", tmp_dir.path().to_str().unwrap());

        // Build the position delete Arrow schema (standard Iceberg layout).
        let pos_del_arrow_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("file_path", DataType::Utf8, false),
            Field::new("pos", DataType::Int64, false),
        ]));

        let pos_del_batch = RecordBatch::try_new(pos_del_arrow_schema.clone(), vec![
            // Both deletions reference the same data file
            Arc::new(StringArray::from(vec![
                file_path.as_str(),
                file_path.as_str(),
            ])) as ArrayRef,
            // Delete by index - index-0 (`1` in test case) and index-2 (`3` in test case)
            Arc::new(Int64Array::from(vec![0i64, 2i64])) as ArrayRef,
        ])
        .unwrap();

        // Write position delete file also without indices
        let pos_del_props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .set_statistics_enabled(EnabledStatistics::None)
            .build();

        let pos_del_file = File::create(&pos_del_path).unwrap();
        let mut pos_del_writer = ArrowWriter::try_new(
            pos_del_file,
            pos_del_arrow_schema.clone(),
            Some(pos_del_props),
        )
        .unwrap();
        pos_del_writer.write(&pos_del_batch).unwrap();
        pos_del_writer.close().unwrap();

        // Predicate: id > 1 (note that `3` was also removed by position delete)
        let predicate_sub2 = Reference::new("id")
            .greater_than(Datum::int(1))
            .bind(iceberg_schema.clone(), false)
            .unwrap();

        let reader_sub2 = ArrowReaderBuilder::new(file_io.clone(), Runtime::current())
            .with_options(
                ReaderOptions::builder()
                    .with_row_selection_enabled(true)
                    .build(),
            )
            .build();

        let task_sub2 = FileScanTask::builder()
            .with_file_size_in_bytes(file_size)
            .with_start(0)
            .with_length(0)
            .with_data_file_path(file_path.clone())
            .with_data_file_format(DataFileFormat::Parquet)
            .with_schema(iceberg_schema.clone())
            .with_project_field_ids(vec![1, 2])
            .with_predicate(Some(predicate_sub2))
            .with_deletes(vec![
                FileScanTaskDeleteFile::builder()
                    .with_file_path(pos_del_path.clone())
                    .with_file_type(DataContentType::PositionDeletes)
                    .with_file_format(DataFileFormat::Parquet)
                    .with_partition_spec_id(0)
                    .with_file_size_in_bytes(std::fs::metadata(&pos_del_path).unwrap().len())
                    .build()
                    .unwrap(),
            ])
            .with_case_sensitive(false)
            .build()
            .unwrap();

        let stream_sub2 =
            Box::pin(futures::stream::iter(vec![Ok(task_sub2)])) as FileScanTaskStream;
        let batches_sub2: Vec<RecordBatch> = reader_sub2
            .read(stream_sub2)
            .unwrap()
            .stream()
            .try_collect()
            .await
            .unwrap();

        let ids_sub2: Vec<i32> = batches_sub2
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();

        assert_eq!(
            ids_sub2,
            vec![2, 4, 5],
            "positional deletes must be applied correctly even when page indexes are absent"
        );
    }

    // Bloom filter pushdown: on-vs-off equivalence
    // Pushdown must never change results. An encoding bug in the probe shows up as
    // rows the bloom filter drops and the row filter keeps, so every case below
    // reads the same file twice and compares. Fixtures spread each row group's
    // values across the whole domain, so min/max statistics cannot prune and any
    // reduction in bytes read is attributable to the bloom filter.

    const ROWS_PER_GROUP: i32 = 20_000;
    const GROUPS: i32 = 3;
    /// Gap between consecutive values in a row group, so a value can be absent from
    /// the file yet still sit inside every row group's min/max range.
    const STRIDE: i32 = 30;

    /// The `i`th value of row group `group`, spread across the whole domain.
    fn interleaved(group: i32, i: i32) -> i32 {
        i * STRIDE + group
    }

    fn field_with_id(name: &str, ty: DataType, id: i32) -> Field {
        Field::new(name, ty, false).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            id.to_string(),
        )]))
    }

    /// Writes one row group per batch, optionally with bloom filters.
    fn write_row_groups(
        path: &str,
        arrow_schema: Arc<ArrowSchema>,
        row_groups: Vec<RecordBatch>,
        with_bloom_filters: bool,
    ) {
        let mut props = WriterProperties::builder().set_compression(Compression::UNCOMPRESSED);
        if with_bloom_filters {
            props = props
                .set_bloom_filter_enabled(true)
                .set_bloom_filter_max_ndv(ROWS_PER_GROUP as u64);
        }

        let file = File::create(path).unwrap();
        let mut writer = ArrowWriter::try_new(file, arrow_schema, Some(props.build())).unwrap();
        for batch in row_groups {
            writer.write(&batch).unwrap();
            // Force a row group boundary so each batch is independently prunable.
            writer.flush().unwrap();
        }
        writer.close().unwrap();
    }

    async fn read_once(
        reader: ArrowReader,
        file_path: &str,
        schema: Arc<Schema>,
        project_field_ids: Vec<i32>,
        predicate: Predicate,
        partition: Option<(Arc<PartitionSpec>, Struct)>,
        deletes: Vec<FileScanTaskDeleteFile>,
    ) -> (Vec<RecordBatch>, u64) {
        let (partition_spec, partition) = partition.unzip();
        let task = FileScanTask::builder()
            .with_file_size_in_bytes(std::fs::metadata(file_path).unwrap().len())
            .with_start(0)
            .with_length(0)
            .with_data_file_path(file_path.to_string())
            .with_data_file_format(DataFileFormat::Parquet)
            .with_schema(schema.clone())
            .with_project_field_ids(project_field_ids)
            .with_predicate(Some(predicate.bind(schema, true).unwrap()))
            .with_deletes(deletes)
            .with_partition(partition)
            .with_partition_spec(partition_spec)
            .with_case_sensitive(false)
            .build()
            .unwrap();

        let tasks = Box::pin(futures::stream::iter(vec![Ok(task)])) as FileScanTaskStream;
        let result = reader.read(tasks).unwrap();
        let metrics = result.metrics().clone();
        let batches: Vec<RecordBatch> = result.stream().try_collect().await.unwrap();

        (batches, metrics.bytes_read())
    }

    /// Batch boundaries differ when fewer row groups are read, so collapse to a
    /// single batch before comparing. `None` means no rows at all.
    fn collapse(batches: &[RecordBatch]) -> Option<RecordBatch> {
        let first = batches.first()?;
        Some(arrow_select::concat::concat_batches(&first.schema(), batches).unwrap())
    }

    /// Reads the file with pushdown on and off, asserts the rows are identical, and
    /// returns the rows plus (bytes_on, bytes_off).
    async fn assert_pushdown_agrees(
        case: &str,
        file_path: &str,
        schema: Arc<Schema>,
        project_field_ids: Vec<i32>,
        predicate: Predicate,
    ) -> (Option<RecordBatch>, u64, u64) {
        let read = |bloom_enabled| {
            let reader = ArrowReaderBuilder::new(FileIO::new_with_fs(), Runtime::current())
                .with_options(
                    ReaderOptions::builder()
                        .with_bloom_filter_enabled(bloom_enabled)
                        .build(),
                )
                // Keep the fixed footer prefetch small so the byte measurement reflects
                // row group I/O rather than a constant metadata read.
                .with_parquet_options(
                    ParquetReadOptions::builder()
                        .with_metadata_size_hint(8 * 1024)
                        .build(),
                )
                .build();
            read_once(
                reader,
                file_path,
                schema.clone(),
                project_field_ids.clone(),
                predicate.clone(),
                None,
                vec![],
            )
        };
        let (off, bytes_off) = read(false).await;
        let (on, bytes_on) = read(true).await;

        let off = collapse(&off);
        let on = collapse(&on);
        assert_eq!(
            on, off,
            "{case}: bloom filter pushdown changed the rows returned"
        );

        (on, bytes_on, bytes_off)
    }

    fn rows(batch: &Option<RecordBatch>) -> usize {
        batch.as_ref().map_or(0, |b| b.num_rows())
    }

    fn value_schema(iceberg_type: Type) -> Arc<Schema> {
        Arc::new(
            Schema::builder()
                .with_schema_id(1)
                .with_fields(vec![NestedField::required(1, "v", iceberg_type).into()])
                .build()
                .unwrap(),
        )
    }

    /// Writes a single-column file, one row group per group index.
    fn write_value_fixture(
        path: &str,
        data_type: DataType,
        make_group: impl Fn(i32) -> ArrayRef,
        with_bloom_filters: bool,
    ) {
        let arrow_schema = Arc::new(ArrowSchema::new(vec![field_with_id("v", data_type, 1)]));
        let row_groups = (0..GROUPS)
            .map(|g| RecordBatch::try_new(arrow_schema.clone(), vec![make_group(g)]).unwrap())
            .collect();
        write_row_groups(path, arrow_schema, row_groups, with_bloom_filters);
    }

    /// The core check for one physical encoding: a value that is present must
    /// survive pushdown, and one that is absent must prune every row group. The
    /// first catches a probe that encodes wrongly and drops real rows; the second
    /// catches a probe that silently never prunes.
    async fn assert_prunes_and_agrees(
        case: &str,
        file_path: &str,
        schema: Arc<Schema>,
        present: Datum,
        absent: Datum,
    ) {
        let (on, bytes_on, bytes_off) = assert_pushdown_agrees(
            &format!("{case}/present"),
            file_path,
            schema.clone(),
            vec![1],
            Reference::new("v").equal_to(present),
        )
        .await;
        assert_eq!(rows(&on), 1, "{case}/present: expected one matching row");
        assert!(
            bytes_on < bytes_off,
            "{case}/present: pushdown must skip row groups: {bytes_on} vs {bytes_off}"
        );

        let (on, bytes_on, bytes_off) = assert_pushdown_agrees(
            &format!("{case}/absent"),
            file_path,
            schema,
            vec![1],
            Reference::new("v").equal_to(absent),
        )
        .await;
        assert_eq!(rows(&on), 0, "{case}/absent: expected no matching rows");
        assert!(
            bytes_on * 2 < bytes_off,
            "{case}/absent: pruning every row group should cut reads sharply: \
             {bytes_on} vs {bytes_off}"
        );
    }

    /// Value present in exactly one row group: `interleaved(1, 51)`.
    const PRESENT_INT: i32 = 51 * STRIDE + 1;
    /// Not congruent to any group index mod STRIDE, so absent from the file while
    /// still inside every row group's min/max range.
    const ABSENT_INT: i32 = 7;

    fn int_group(g: i32) -> ArrayRef {
        Arc::new(Int32Array::from(
            (0..ROWS_PER_GROUP)
                .map(|i| interleaved(g, i))
                .collect::<Vec<_>>(),
        ))
    }

    #[tokio::test]
    async fn test_bloom_pushdown_int32_eq() {
        let tmp = TempDir::new().unwrap();
        let path = format!("{}/int32.parquet", tmp.path().to_str().unwrap());
        write_value_fixture(&path, DataType::Int32, int_group, true);

        assert_prunes_and_agrees(
            "int32",
            &path,
            value_schema(Type::Primitive(PrimitiveType::Int)),
            Datum::int(PRESENT_INT),
            Datum::int(ABSENT_INT),
        )
        .await;
    }

    /// `IN` takes a different evaluator path from `eq`: it must keep the row group
    /// when any literal might be present, and prune only when all are absent.
    #[tokio::test]
    async fn test_bloom_pushdown_int32_in() {
        let tmp = TempDir::new().unwrap();
        let path = format!("{}/int32_in.parquet", tmp.path().to_str().unwrap());
        write_value_fixture(&path, DataType::Int32, int_group, true);
        let schema = value_schema(Type::Primitive(PrimitiveType::Int));

        // One present literal keeps its row group; the absent one must not suppress it.
        let (on, bytes_on, bytes_off) = assert_pushdown_agrees(
            "int32_in/mixed",
            &path,
            schema.clone(),
            vec![1],
            Reference::new("v").is_in([Datum::int(PRESENT_INT), Datum::int(ABSENT_INT)]),
        )
        .await;
        assert_eq!(rows(&on), 1);
        assert!(bytes_on < bytes_off, "{bytes_on} vs {bytes_off}");

        // All literals absent: every row group prunes.
        let (on, bytes_on, bytes_off) = assert_pushdown_agrees(
            "int32_in/all_absent",
            &path,
            schema,
            vec![1],
            Reference::new("v").is_in([Datum::int(ABSENT_INT), Datum::int(ABSENT_INT + 1)]),
        )
        .await;
        assert_eq!(rows(&on), 0);
        assert!(bytes_on * 2 < bytes_off, "{bytes_on} vs {bytes_off}");
    }

    #[tokio::test]
    async fn test_bloom_pushdown_string_eq() {
        let tmp = TempDir::new().unwrap();
        let path = format!("{}/string.parquet", tmp.path().to_str().unwrap());
        write_value_fixture(
            &path,
            DataType::Utf8,
            |g| {
                Arc::new(StringArray::from(
                    (0..ROWS_PER_GROUP)
                        .map(|i| format!("{:016}", interleaved(g, i)))
                        .collect::<Vec<_>>(),
                ))
            },
            true,
        );

        assert_prunes_and_agrees(
            "string",
            &path,
            value_schema(Type::Primitive(PrimitiveType::String)),
            Datum::string(format!("{PRESENT_INT:016}")),
            Datum::string(format!("{ABSENT_INT:016}")),
        )
        .await;
    }

    /// Decimal precision decides the Parquet physical type, and the probe has to be
    /// encoded to match: precision 9 -> INT32, 15 -> INT64, 25 -> FIXED_LEN_BYTE_ARRAY.
    /// Each width is a separate arm of `check_in_bloom_filter`.
    async fn check_decimal_width(name: &str, precision: u32) {
        const SCALE: u32 = 2;
        let tmp = TempDir::new().unwrap();
        let path = format!("{}/{name}.parquet", tmp.path().to_str().unwrap());

        write_value_fixture(
            &path,
            DataType::Decimal128(precision as u8, SCALE as i8),
            |g| {
                let values: Vec<i128> = (0..ROWS_PER_GROUP)
                    .map(|i| i128::from(interleaved(g, i)))
                    .collect();
                Arc::new(
                    Decimal128Array::from(values)
                        .with_precision_and_scale(precision as u8, SCALE as i8)
                        .unwrap(),
                )
            },
            true,
        );

        let datum = |mantissa: i32| {
            Datum::decimal_with_precision(
                crate::spec::decimal_utils::decimal_from_i128_with_scale(
                    i128::from(mantissa),
                    SCALE,
                ),
                precision,
            )
            .unwrap()
        };

        assert_prunes_and_agrees(
            name,
            &path,
            value_schema(Type::Primitive(PrimitiveType::Decimal {
                precision,
                scale: SCALE,
            })),
            datum(PRESENT_INT),
            datum(ABSENT_INT),
        )
        .await;
    }

    #[tokio::test]
    async fn test_bloom_pushdown_decimal_int32() {
        check_decimal_width("decimal_int32", 9).await;
    }

    #[tokio::test]
    async fn test_bloom_pushdown_decimal_int64() {
        check_decimal_width("decimal_int64", 15).await;
    }

    #[tokio::test]
    async fn test_bloom_pushdown_decimal_fixed_len_byte_array() {
        check_decimal_width("decimal_flba", 25).await;
    }

    /// Widening a decimal's precision does not rewrite existing files, so the file
    /// keeps its original physical width while the bound literal arrives at the new
    /// precision. Deriving the probe encoding from the schema instead of the file
    /// would miss every entry the writer inserted and prune matching row groups.
    #[tokio::test]
    async fn test_bloom_pushdown_decimal_widened_precision() {
        const SCALE: u32 = 2;
        let tmp = TempDir::new().unwrap();
        let path = format!("{}/decimal_widened.parquet", tmp.path().to_str().unwrap());

        // File written at precision 9 -> INT32.
        write_value_fixture(
            &path,
            DataType::Decimal128(9, SCALE as i8),
            |g| {
                let values: Vec<i128> = (0..ROWS_PER_GROUP)
                    .map(|i| i128::from(interleaved(g, i)))
                    .collect();
                Arc::new(
                    Decimal128Array::from(values)
                        .with_precision_and_scale(9, SCALE as i8)
                        .unwrap(),
                )
            },
            true,
        );

        // Table schema has since widened to precision 30.
        let schema = value_schema(Type::Primitive(PrimitiveType::Decimal {
            precision: 30,
            scale: SCALE,
        }));
        let datum = |mantissa: i32| {
            Datum::decimal_with_precision(
                crate::spec::decimal_utils::decimal_from_i128_with_scale(
                    i128::from(mantissa),
                    SCALE,
                ),
                30,
            )
            .unwrap()
        };

        assert_prunes_and_agrees(
            "decimal_widened",
            &path,
            schema,
            datum(PRESENT_INT),
            datum(ABSENT_INT),
        )
        .await;
    }

    /// `Sbbf` hashes raw IEEE bytes, so `-0.0` and `0.0` are distinct entries. Arrow's
    /// float equality is bitwise too, for an independent reason: `ArrowNativeTypeOp::is_eq`
    /// implements total-order (`total_cmp`) semantics as `to_bits() == to_bits()`, so
    /// `-0.0 != 0.0` and `NaN == NaN` there. That agreement is what makes it safe to prune
    /// a row group holding only the opposite zero: if `is_eq` ever became IEEE-lenient,
    /// those pruned rows would be rows the row filter should have returned. A probe that
    /// canonicalized the sign instead only over-keeps, costing pruning rather than
    /// correctness — but it would also hide such a change from this test.
    ///
    /// Each row group pairs its zero with a larger filler value so its min/max range spans
    /// the other zero. Neither statistics path can prune it, so the bloom-off read really
    /// does evaluate `is_eq` against `ROWS_PER_GROUP - 1` copies of the opposite zero: that
    /// arm is the control pinning arrow's semantics, and IEEE-lenient equality would double
    /// the row count it returns. Pairing with a filler also avoids relying on the writer
    /// widening a single-value group's bounds to `[-0.0, +0.0]`.
    #[tokio::test]
    async fn test_bloom_pushdown_float_signed_zero() {
        const FILLER: f32 = 5.0;
        let tmp = TempDir::new().unwrap();
        let path = format!("{}/float_zero.parquet", tmp.path().to_str().unwrap());

        // Row group 0 holds -0.0 and never +0.0; row group 1 the reverse; row group 2
        // neither zero.
        write_value_fixture(
            &path,
            DataType::Float32,
            |g| {
                let zero = match g {
                    0 => -0.0f32,
                    1 => 0.0f32,
                    _ => 7.5f32,
                };
                let mut values = vec![zero; ROWS_PER_GROUP as usize - 1];
                values.push(FILLER);
                Arc::new(Float32Array::from(values))
            },
            true,
        );

        let schema = value_schema(Type::Primitive(PrimitiveType::Float));
        let zero_rows = ROWS_PER_GROUP as usize - 1;

        for (label, probe) in [("positive_zero", 0.0f32), ("negative_zero", -0.0f32)] {
            let (on, _, _) = assert_pushdown_agrees(
                label,
                &path,
                schema.clone(),
                vec![1],
                Reference::new("v").equal_to(Datum::float(probe)),
            )
            .await;
            // Only the group holding this exact zero matches, on both paths.
            assert_eq!(
                rows(&on),
                zero_rows,
                "{label}: expected only the row group holding this zero to match"
            );
        }
    }

    /// A file with no bloom filters at all must read identically with the option on,
    /// exercising the conservative might-match path end to end.
    #[tokio::test]
    async fn test_bloom_pushdown_file_without_bloom_filters() {
        let tmp = TempDir::new().unwrap();
        let path = format!("{}/no_filters.parquet", tmp.path().to_str().unwrap());
        write_value_fixture(&path, DataType::Int32, int_group, false);

        let (on, _, _) = assert_pushdown_agrees(
            "no_filters",
            &path,
            value_schema(Type::Primitive(PrimitiveType::Int)),
            vec![1],
            Reference::new("v").equal_to(Datum::int(PRESENT_INT)),
        )
        .await;
        assert_eq!(rows(&on), 1);
    }

    /// Writes a file that stores only field 1 (`a`), with values 1, 2, 3.
    fn write_file_without_b() -> (String, TempDir) {
        let tmp_dir = TempDir::new().unwrap();
        let file_path = format!("{}/1.parquet", tmp_dir.path().to_str().unwrap());
        let arrow_schema = Arc::new(ArrowSchema::new(vec![field_with_id(
            "a",
            DataType::Int64,
            1,
        )]));
        let batch = RecordBatch::try_new(arrow_schema.clone(), vec![Arc::new(Int64Array::from(
            vec![1, 2, 3],
        ))])
        .unwrap();
        write_row_groups(&file_path, arrow_schema, vec![batch], false);
        (file_path, tmp_dir)
    }

    fn schema_with_b(b: NestedField) -> SchemaRef {
        Arc::new(
            Schema::builder()
                .with_schema_id(1)
                .with_fields(vec![
                    NestedField::required(1, "a", Type::Primitive(PrimitiveType::Long)).into(),
                    b.into(),
                ])
                .build()
                .unwrap(),
        )
    }

    #[tokio::test]
    async fn test_predicates_on_missing_nullable_column() {
        let schema = schema_with_b(NestedField::optional(
            2,
            "b",
            Type::Primitive(PrimitiveType::String),
        ));
        let (missing_path, tmp_dir) = write_file_without_b();
        let null_path = format!("{}/null-b.parquet", tmp_dir.path().display());
        let null_schema = Arc::new(ArrowSchema::new(vec![
            field_with_id("a", DataType::Int64, 1),
            field_with_id("b", DataType::Utf8, 2).with_nullable(true),
        ]));
        let null_batch = RecordBatch::try_new(null_schema.clone(), vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::new_null(3)),
        ])
        .unwrap();
        write_row_groups(&null_path, null_schema, vec![null_batch], false);
        let spec = Arc::new(
            PartitionSpec::builder(schema.clone())
                .with_spec_id(7)
                .add_partition_field("b", "b", Transform::Identity)
                .unwrap()
                .build()
                .unwrap(),
        );
        let partition = Struct::from_iter([Some(Literal::string("m"))]);

        let reader = ArrowReaderBuilder::new(FileIO::new_with_fs(), Runtime::current())
            .with_options(
                ReaderOptions::builder()
                    .with_row_group_filtering_enabled(false)
                    .build(),
            )
            .build();
        for predicate in [
            Reference::new("b").less_than(Datum::string("z")),
            Reference::new("b").less_than_or_equal_to(Datum::string("z")),
            Reference::new("b").is_not_in([Datum::string("x"), Datum::string("y")]),
            Reference::new("b").not_starts_with(Datum::string("x")),
        ] {
            for projected in [vec![1], vec![1, 2]] {
                for (path, partition, expected) in [
                    (&null_path, None, 0),
                    (&missing_path, None, 0),
                    (&missing_path, Some((spec.clone(), partition.clone())), 3),
                ] {
                    let (batches, _) = read_once(
                        reader.clone(),
                        path,
                        schema.clone(),
                        projected.clone(),
                        predicate.clone(),
                        partition,
                        vec![],
                    )
                    .await;
                    assert_eq!(
                        batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
                        expected,
                        "{predicate} on {path}, projection {projected:?}"
                    );
                }
            }
        }
    }

    /// Every operator must treat a column missing from the file exactly like a column
    /// stored as all nulls: dropped for comparison, set, and string predicates, and
    /// kept only for `IS NULL`. `NOT`-wrapped forms are exercised end to end, through
    /// the pipeline's `rewrite_not`, which is what makes them match as well.
    #[tokio::test]
    async fn test_missing_column_matches_stored_nulls_all_operators() {
        let schema = schema_with_b(NestedField::optional(
            2,
            "b",
            Type::Primitive(PrimitiveType::String),
        ));
        let (missing_path, tmp_dir) = write_file_without_b();
        let null_path = format!("{}/null-b.parquet", tmp_dir.path().display());
        let null_schema = Arc::new(ArrowSchema::new(vec![
            field_with_id("a", DataType::Int64, 1),
            field_with_id("b", DataType::Utf8, 2).with_nullable(true),
        ]));
        let null_batch = RecordBatch::try_new(null_schema.clone(), vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::new_null(3)),
        ])
        .unwrap();
        write_row_groups(&null_path, null_schema, vec![null_batch], false);

        let reader = ArrowReaderBuilder::new(FileIO::new_with_fs(), Runtime::current())
            .with_options(
                ReaderOptions::builder()
                    .with_row_group_filtering_enabled(false)
                    .build(),
            )
            .build();
        let b = || Reference::new("b");
        let x = || Datum::string("x");
        for (predicate, expected) in [
            (b().less_than(Datum::string("z")), 0),
            (b().less_than_or_equal_to(Datum::string("z")), 0),
            (b().greater_than(x()), 0),
            (b().greater_than_or_equal_to(x()), 0),
            (b().equal_to(x()), 0),
            (b().not_equal_to(x()), 0),
            (b().is_in([x(), Datum::string("y")]), 0),
            (b().is_not_in([x(), Datum::string("y")]), 0),
            (b().starts_with(x()), 0),
            (b().not_starts_with(x()), 0),
            (b().is_null(), 3),
            (b().is_not_null(), 0),
            (!b().less_than(Datum::string("z")), 0),
            (!b().equal_to(x()), 0),
        ] {
            for projected in [vec![1], vec![1, 2]] {
                for (path, name) in [(&missing_path, "missing"), (&null_path, "stored nulls")] {
                    let (batches, _) = read_once(
                        reader.clone(),
                        path,
                        schema.clone(),
                        projected.clone(),
                        predicate.clone(),
                        None,
                        vec![],
                    )
                    .await;
                    assert_eq!(
                        batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
                        expected,
                        "{predicate} on {name} column, projection {projected:?}"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn test_missing_required_filter_only_column_comparisons() {
        let schema = schema_with_b(NestedField::required(
            2,
            "b",
            Type::Primitive(PrimitiveType::String),
        ));
        let (path, _tmp_dir) = write_file_without_b();
        let reader = ArrowReaderBuilder::new(FileIO::new_with_fs(), Runtime::current())
            .with_options(
                ReaderOptions::builder()
                    .with_row_group_filtering_enabled(false)
                    .build(),
            )
            .build();
        for predicate in [
            Reference::new("b").less_than(Datum::string("z")),
            Reference::new("b").less_than_or_equal_to(Datum::string("z")),
            Reference::new("b").greater_than(Datum::string("x")),
            Reference::new("b").greater_than_or_equal_to(Datum::string("x")),
            Reference::new("b").equal_to(Datum::string("x")),
            Reference::new("b").is_not_in([Datum::string("x"), Datum::string("y")]),
            Reference::new("b").not_starts_with(Datum::string("x")),
        ] {
            let (batches, _) = read_once(
                reader.clone(),
                &path,
                schema.clone(),
                vec![1],
                predicate.clone(),
                None,
                vec![],
            )
            .await;
            assert_eq!(
                batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
                0,
                "{predicate}"
            );
        }
    }

    /// Reads the file from [`write_file_without_b`], in which `b` reads as 7 on every row through
    /// `schema` or `partition`, and asserts the rows each predicate keeps. Each predicate, and each
    /// equality delete on `b`, must keep or drop all three rows as if `b` were stored as 7.
    async fn assert_absent_b_reads_as_7(
        schema: SchemaRef,
        partition: Option<(Arc<PartitionSpec>, Struct)>,
        cases: Vec<(Predicate, usize)>,
    ) {
        let (file_path, tmp_dir) = write_file_without_b();
        let read = async |row_selection_enabled, predicate, deletes| {
            let reader = ArrowReaderBuilder::new(FileIO::new_with_fs(), Runtime::current())
                .with_options(
                    ReaderOptions::builder()
                        .with_row_selection_enabled(row_selection_enabled)
                        .build(),
                )
                .build();
            let (batches, _) = read_once(
                reader,
                &file_path,
                schema.clone(),
                vec![1, 2],
                predicate,
                partition.clone(),
                deletes,
            )
            .await;
            batches
        };

        let batches = read(false, Predicate::AlwaysTrue, vec![]).await;
        assert_eq!(
            batches[0].column(1).as_primitive::<Int64Type>().values(),
            &[7, 7, 7]
        );

        // The keep predicate for a deleted value `v` is `b IS NULL OR b != v`, and `b IS NOT NULL`
        // for a deleted null.
        let delete_field = Field::new("b", DataType::Int64, true).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            "2".to_string(),
        )]));
        let delete_schema = Arc::new(ArrowSchema::new(vec![delete_field]));
        let deletes: Vec<_> = [(Some(7), 0), (Some(5), 3), (None, 3)]
            .into_iter()
            .enumerate()
            .map(|(i, (deleted_b, rows))| {
                let delete_path =
                    format!("{}/eq-del-{i}.parquet", tmp_dir.path().to_str().unwrap());
                let batch = RecordBatch::try_new(delete_schema.clone(), vec![Arc::new(
                    Int64Array::from(vec![deleted_b]),
                )])
                .unwrap();
                write_row_groups(&delete_path, delete_schema.clone(), vec![batch], false);
                let delete = FileScanTaskDeleteFile::builder()
                    .with_file_size_in_bytes(std::fs::metadata(&delete_path).unwrap().len())
                    .with_file_path(delete_path)
                    .with_file_type(DataContentType::EqualityDeletes)
                    .with_file_format(DataFileFormat::Parquet)
                    .with_partition_spec_id(0)
                    .with_equality_ids(Some(vec![2]))
                    .build()
                    .unwrap();
                (deleted_b, delete, rows)
            })
            .collect();

        for row_selection_enabled in [false, true] {
            for (predicate, expected) in &cases {
                let batches = read(row_selection_enabled, predicate.clone(), vec![]).await;
                let rows = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
                assert_eq!(
                    rows, *expected,
                    "{predicate}, row_selection_enabled = {row_selection_enabled}"
                );
            }
            for (deleted_b, delete, expected) in &deletes {
                let batches = read(row_selection_enabled, Predicate::AlwaysTrue, vec![
                    delete.clone(),
                ])
                .await;
                let rows = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
                assert_eq!(
                    rows, *expected,
                    "equality delete on b = {deleted_b:?}, row_selection_enabled = {row_selection_enabled}"
                );
            }
        }
    }

    /// A file written before column `b` was added with `initial-default` 7.
    #[tokio::test]
    async fn test_predicate_on_absent_column_uses_initial_default() {
        let schema = schema_with_b(
            NestedField::optional(2, "b", Type::Primitive(PrimitiveType::Long))
                .with_initial_default(Literal::long(7)),
        );
        let b = || Reference::new("b");
        assert_absent_b_reads_as_7(schema, None, vec![
            (b().equal_to(Datum::long(7)), 3),
            (b().is_not_null(), 3),
            (b().is_in([Datum::long(7), Datum::long(8)]), 3),
            (b().greater_than(Datum::long(5)), 3),
            (b().less_than(Datum::long(8)), 3),
            (b().less_than_or_equal_to(Datum::long(7)), 3),
            (b().is_not_in([Datum::long(5), Datum::long(6)]), 3),
            (b().equal_to(Datum::long(8)), 0),
            (b().is_null(), 0),
            (b().less_than(Datum::long(7)), 0),
            (b().less_than_or_equal_to(Datum::long(6)), 0),
            (b().is_not_in([Datum::long(6), Datum::long(7)]), 0),
        ])
        .await;
    }

    /// A file that doesn't store its identity partition column `b`, as after a Hive migration or
    /// `add_files`, with partition value 7.
    #[tokio::test]
    async fn test_predicate_on_absent_identity_partition_column_uses_partition_value() {
        let schema = schema_with_b(NestedField::optional(
            2,
            "b",
            Type::Primitive(PrimitiveType::Long),
        ));
        let partition_spec = PartitionSpec::builder(schema.clone())
            .add_partition_field("b", "b", Transform::Identity)
            .unwrap()
            .build()
            .unwrap();
        let partition = Struct::from_iter([Some(Literal::long(7))]);
        let b = || Reference::new("b");
        assert_absent_b_reads_as_7(schema, Some((Arc::new(partition_spec), partition)), vec![
            (b().equal_to(Datum::long(7)), 3),
            (b().is_not_null(), 3),
            (b().less_than(Datum::long(8)), 3),
            (b().less_than_or_equal_to(Datum::long(7)), 3),
            (b().is_not_in([Datum::long(5), Datum::long(6)]), 3),
            (b().equal_to(Datum::long(8)), 0),
            (b().is_null(), 0),
            (b().less_than(Datum::long(7)), 0),
            (b().less_than_or_equal_to(Datum::long(6)), 0),
            (b().is_not_in([Datum::long(6), Datum::long(7)]), 0),
        ])
        .await;
    }

    /// A file written before string column `b` was added with `initial-default` "m":
    /// every predicate reads `b` as "m" on every row, through the residual and the
    /// row filter composing.
    #[tokio::test]
    async fn test_predicates_on_missing_column_with_initial_default() {
        let schema = schema_with_b(
            NestedField::optional(2, "b", Type::Primitive(PrimitiveType::String))
                .with_initial_default(Literal::string("m")),
        );
        let (path, _tmp_dir) = write_file_without_b();
        let reader = ArrowReaderBuilder::new(FileIO::new_with_fs(), Runtime::current())
            .with_options(
                ReaderOptions::builder()
                    .with_row_group_filtering_enabled(false)
                    .build(),
            )
            .build();
        for (predicate, expected) in [
            (Reference::new("b").less_than(Datum::string("z")), 3),
            (Reference::new("b").less_than(Datum::string("a")), 0),
            (
                Reference::new("b").less_than_or_equal_to(Datum::string("m")),
                3,
            ),
            (
                Reference::new("b").less_than_or_equal_to(Datum::string("l")),
                0,
            ),
            (
                Reference::new("b").is_not_in([Datum::string("x"), Datum::string("y")]),
                3,
            ),
            (Reference::new("b").is_not_in([Datum::string("m")]), 0),
            (Reference::new("b").not_starts_with(Datum::string("x")), 3),
            (Reference::new("b").not_starts_with(Datum::string("m")), 0),
        ] {
            for projected in [vec![1], vec![1, 2]] {
                let (batches, _) = read_once(
                    reader.clone(),
                    &path,
                    schema.clone(),
                    projected.clone(),
                    predicate.clone(),
                    None,
                    vec![],
                )
                .await;
                assert_eq!(
                    batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
                    expected,
                    "{predicate} with initial-default, projection {projected:?}"
                );
            }
        }
    }

    /// `region` was added to the existing struct `s` after this file was written, and the
    /// file's identity partition value for `s.region` is "us": every row reads
    /// `s.region = "us"`, so filters fold on the partition value instead of treating the
    /// missing leaf as null.
    #[tokio::test]
    async fn test_nested_predicate_on_absent_leaf_uses_identity_partition() {
        let schema = Arc::new(
            Schema::builder()
                .with_schema_id(1)
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                    NestedField::optional(
                        2,
                        "s",
                        Type::Struct(StructType::new(vec![
                            NestedField::optional(
                                3,
                                "region",
                                Type::Primitive(PrimitiveType::String),
                            )
                            .into(),
                            NestedField::optional(4, "x", Type::Primitive(PrimitiveType::Long))
                                .into(),
                        ])),
                    )
                    .into(),
                ])
                .build()
                .unwrap(),
        );
        let tmp_dir = TempDir::new().unwrap();
        let path = format!("{}/nested-leaf.parquet", tmp_dir.path().display());
        let s_field = Field::new(
            "s",
            DataType::Struct(vec![field_with_id("x", DataType::Int64, 4)].into()),
            true,
        )
        .with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            "2".to_string(),
        )]));
        let file_schema = Arc::new(ArrowSchema::new(vec![
            field_with_id("id", DataType::Int64, 1),
            s_field,
        ]));
        let s_array = arrow_array::StructArray::new(
            arrow_schema::Fields::from(vec![field_with_id("x", DataType::Int64, 4)]),
            vec![Arc::new(Int64Array::from(vec![10, 20])) as ArrayRef],
            None,
        );
        let batch = RecordBatch::try_new(file_schema.clone(), vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(s_array),
        ])
        .unwrap();
        write_row_groups(&path, file_schema, vec![batch], false);

        let spec = Arc::new(
            PartitionSpec::builder(schema.clone())
                .with_spec_id(7)
                .add_partition_field("s.region", "region", Transform::Identity)
                .unwrap()
                .build()
                .unwrap(),
        );
        let partition = Struct::from_iter([Some(Literal::string("us"))]);
        let reader = ArrowReaderBuilder::new(FileIO::new_with_fs(), Runtime::current())
            .with_options(
                ReaderOptions::builder()
                    .with_row_group_filtering_enabled(false)
                    .build(),
            )
            .build();

        // Projection fills the missing leaf from the partition value.
        let (batches, _) = read_once(
            reader.clone(),
            &path,
            schema.clone(),
            vec![1, 2],
            Predicate::AlwaysTrue,
            Some((spec.clone(), partition.clone())),
            vec![],
        )
        .await;
        let s_col = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<arrow_array::StructArray>()
            .unwrap();
        let region = s_col
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(region.iter().collect::<Vec<_>>(), vec![
            Some("us"),
            Some("us")
        ]);

        for (label, part, cases) in [
            (
                "partitioned",
                Some((spec.clone(), partition.clone())),
                vec![
                    (Reference::new("s.region").less_than(Datum::string("z")), 2),
                    (Reference::new("s.region").equal_to(Datum::string("us")), 2),
                    (Reference::new("s.region").less_than(Datum::string("a")), 0),
                    (Reference::new("s.region").is_null(), 0),
                ],
            ),
            ("unpartitioned", None, vec![
                (Reference::new("s.region").less_than(Datum::string("z")), 0),
                (Reference::new("s.region").is_null(), 2),
            ]),
        ] {
            for (predicate, expected) in cases {
                let (batches, _) = read_once(
                    reader.clone(),
                    &path,
                    schema.clone(),
                    vec![1, 2],
                    predicate.clone(),
                    part.clone(),
                    vec![],
                )
                .await;
                assert_eq!(
                    batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
                    expected,
                    "{label} {predicate}"
                );
            }
        }
    }

    /// The whole struct `s` is absent from the file. Projection returns null for `s`,
    /// so `s.region` reads as null in filters too, even when the file's identity
    /// partition value for `s.region` is "us".
    #[tokio::test]
    async fn test_nested_predicate_on_absent_struct_is_null_despite_identity_partition() {
        let schema = Arc::new(
            Schema::builder()
                .with_schema_id(1)
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                    NestedField::optional(
                        2,
                        "s",
                        Type::Struct(StructType::new(vec![
                            NestedField::optional(
                                3,
                                "region",
                                Type::Primitive(PrimitiveType::String),
                            )
                            .into(),
                        ])),
                    )
                    .into(),
                ])
                .build()
                .unwrap(),
        );
        let tmp_dir = TempDir::new().unwrap();
        let path = format!("{}/nested-struct.parquet", tmp_dir.path().display());
        let file_schema = Arc::new(ArrowSchema::new(vec![field_with_id(
            "id",
            DataType::Int64,
            1,
        )]));
        let batch =
            RecordBatch::try_new(file_schema.clone(), vec![Arc::new(Int64Array::from(vec![
                1, 2,
            ]))])
            .unwrap();
        write_row_groups(&path, file_schema, vec![batch], false);

        let spec = Arc::new(
            PartitionSpec::builder(schema.clone())
                .with_spec_id(7)
                .add_partition_field("s.region", "region", Transform::Identity)
                .unwrap()
                .build()
                .unwrap(),
        );
        let partition = Struct::from_iter([Some(Literal::string("us"))]);
        let reader = ArrowReaderBuilder::new(FileIO::new_with_fs(), Runtime::current())
            .with_options(
                ReaderOptions::builder()
                    .with_row_group_filtering_enabled(false)
                    .build(),
            )
            .build();

        // Projection returns null for the absent struct, partition value notwithstanding.
        let (batches, _) = read_once(
            reader.clone(),
            &path,
            schema.clone(),
            vec![1, 2],
            Predicate::AlwaysTrue,
            Some((spec.clone(), partition.clone())),
            vec![],
        )
        .await;
        let s_col = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<arrow_array::StructArray>()
            .unwrap();
        let region = s_col
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(region.iter().collect::<Vec<_>>(), vec![None, None]);

        for (label, part, cases) in [
            (
                "partitioned",
                Some((spec.clone(), partition.clone())),
                vec![
                    (Reference::new("s.region").less_than(Datum::string("z")), 0),
                    (Reference::new("s.region").equal_to(Datum::string("us")), 0),
                    (Reference::new("s.region").less_than(Datum::string("a")), 0),
                    (Reference::new("s.region").is_null(), 2),
                ],
            ),
            ("unpartitioned", None, vec![
                (Reference::new("s.region").less_than(Datum::string("z")), 0),
                (Reference::new("s.region").is_null(), 2),
            ]),
        ] {
            for (predicate, expected) in cases {
                let (batches, _) = read_once(
                    reader.clone(),
                    &path,
                    schema.clone(),
                    vec![1, 2],
                    predicate.clone(),
                    part.clone(),
                    vec![],
                )
                .await;
                assert_eq!(
                    batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
                    expected,
                    "{label} {predicate}"
                );
            }
        }
    }

    /// `region` nested in `t` within `s` was added after this file was written, and the
    /// file's identity partition value for `s.t.region` is "us": both ancestor structs
    /// are present in the file, so filters fold on the partition value.
    #[tokio::test]
    async fn test_deeply_nested_predicate_on_absent_leaf_uses_identity_partition() {
        let schema = Arc::new(
            Schema::builder()
                .with_schema_id(1)
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                    NestedField::optional(
                        2,
                        "s",
                        Type::Struct(StructType::new(vec![
                            NestedField::optional(
                                3,
                                "t",
                                Type::Struct(StructType::new(vec![
                                    NestedField::optional(
                                        4,
                                        "region",
                                        Type::Primitive(PrimitiveType::String),
                                    )
                                    .into(),
                                    NestedField::optional(
                                        5,
                                        "y",
                                        Type::Primitive(PrimitiveType::Long),
                                    )
                                    .into(),
                                ])),
                            )
                            .into(),
                            NestedField::optional(6, "x", Type::Primitive(PrimitiveType::Long))
                                .into(),
                        ])),
                    )
                    .into(),
                ])
                .build()
                .unwrap(),
        );
        let tmp_dir = TempDir::new().unwrap();
        let path = format!("{}/deep-nested-leaf.parquet", tmp_dir.path().display());
        let t_field = Field::new(
            "t",
            DataType::Struct(vec![field_with_id("y", DataType::Int64, 5)].into()),
            true,
        )
        .with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            "3".to_string(),
        )]));
        let s_field = Field::new(
            "s",
            DataType::Struct(vec![t_field.clone(), field_with_id("x", DataType::Int64, 6)].into()),
            true,
        )
        .with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            "2".to_string(),
        )]));
        let file_schema = Arc::new(ArrowSchema::new(vec![
            field_with_id("id", DataType::Int64, 1),
            s_field,
        ]));
        let t_array = arrow_array::StructArray::new(
            arrow_schema::Fields::from(vec![field_with_id("y", DataType::Int64, 5)]),
            vec![Arc::new(Int64Array::from(vec![10, 20])) as ArrayRef],
            None,
        );
        let s_array = arrow_array::StructArray::new(
            arrow_schema::Fields::from(vec![t_field, field_with_id("x", DataType::Int64, 6)]),
            vec![
                Arc::new(t_array) as ArrayRef,
                Arc::new(Int64Array::from(vec![100, 200])) as ArrayRef,
            ],
            None,
        );
        let batch = RecordBatch::try_new(file_schema.clone(), vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(s_array),
        ])
        .unwrap();
        write_row_groups(&path, file_schema, vec![batch], false);

        let spec = Arc::new(
            PartitionSpec::builder(schema.clone())
                .with_spec_id(7)
                .add_partition_field("s.t.region", "region", Transform::Identity)
                .unwrap()
                .build()
                .unwrap(),
        );
        let partition = Struct::from_iter([Some(Literal::string("us"))]);
        let reader = ArrowReaderBuilder::new(FileIO::new_with_fs(), Runtime::current())
            .with_options(
                ReaderOptions::builder()
                    .with_row_group_filtering_enabled(false)
                    .build(),
            )
            .build();

        // Projection fills the missing leaf from the partition value.
        let (batches, _) = read_once(
            reader.clone(),
            &path,
            schema.clone(),
            vec![1, 2],
            Predicate::AlwaysTrue,
            Some((spec.clone(), partition.clone())),
            vec![],
        )
        .await;
        let s_col = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<arrow_array::StructArray>()
            .unwrap();
        let t_col = s_col
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::StructArray>()
            .unwrap();
        let region = t_col
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(region.iter().collect::<Vec<_>>(), vec![
            Some("us"),
            Some("us")
        ]);

        for (label, part, cases) in [
            (
                "partitioned",
                Some((spec.clone(), partition.clone())),
                vec![
                    (
                        Reference::new("s.t.region").less_than(Datum::string("z")),
                        2,
                    ),
                    (
                        Reference::new("s.t.region").equal_to(Datum::string("us")),
                        2,
                    ),
                    (
                        Reference::new("s.t.region").less_than(Datum::string("a")),
                        0,
                    ),
                    (Reference::new("s.t.region").is_null(), 0),
                ],
            ),
            ("unpartitioned", None, vec![
                (
                    Reference::new("s.t.region").less_than(Datum::string("z")),
                    0,
                ),
                (Reference::new("s.t.region").is_null(), 2),
            ]),
        ] {
            for (predicate, expected) in cases {
                let (batches, _) = read_once(
                    reader.clone(),
                    &path,
                    schema.clone(),
                    vec![1, 2],
                    predicate.clone(),
                    part.clone(),
                    vec![],
                )
                .await;
                assert_eq!(
                    batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
                    expected,
                    "{label} {predicate}"
                );
            }
        }
    }
}
