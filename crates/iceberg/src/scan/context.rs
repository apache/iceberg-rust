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
use std::sync::Arc;

use futures::channel::mpsc::Sender;
use futures::{SinkExt, TryFutureExt};

use crate::delete_file_index::DeleteFileIndex;
use crate::expr::{Bind, BoundPredicate, Predicate, PredicateOperator};
use crate::scan::{
    BoundPredicates, ColumnStatsColumns, ExpressionEvaluatorCache, FileScanTask,
    FileScanTaskColumnStats, ManifestEvaluatorCache, PartitionFilterCache,
    split_offsets_are_well_defined,
};
use crate::spec::{
    DataFile, ManifestContentType, ManifestEntryRef, ManifestFile, ManifestList,
    ManifestListReader, ManifestReader, NameMapping, PartitionSpecRef, PrimitiveType, SchemaRef,
    SnapshotRef, SortOrderRef, StructType, TableMetadataRef,
};
use crate::{Error, ErrorKind, Result};

/// Wraps a [`ManifestFile`] alongside the objects that are needed
/// to process it in a thread-safe manner
pub(crate) struct ManifestFileContext {
    manifest_file: ManifestFile,

    sender: Sender<ManifestEntryContext>,

    field_ids: Arc<Vec<i32>>,
    bound_predicates: Option<Arc<BoundPredicates>>,
    manifest_reader: Arc<ManifestReader>,
    snapshot_schema: SchemaRef,
    expression_evaluator_cache: Arc<ExpressionEvaluatorCache>,
    delete_file_index: DeleteFileIndex,
    name_mapping: Option<Arc<NameMapping>>,
    case_sensitive: bool,
    partition_spec: Option<PartitionSpecRef>,
    unified_partition_type: Option<Arc<StructType>>,
    sort_orders: Arc<HashMap<i64, SortOrderRef>>,
    column_stats_columns: Option<ColumnStatsColumns>,
}

/// Wraps a [`ManifestEntryRef`] alongside the objects that are needed
/// to process it in a thread-safe manner
pub(crate) struct ManifestEntryContext {
    pub manifest_entry: ManifestEntryRef,

    pub expression_evaluator_cache: Arc<ExpressionEvaluatorCache>,
    pub field_ids: Arc<Vec<i32>>,
    pub bound_predicates: Option<Arc<BoundPredicates>>,
    pub partition_spec_id: i32,
    pub snapshot_schema: SchemaRef,
    pub delete_file_index: DeleteFileIndex,
    pub name_mapping: Option<Arc<NameMapping>>,
    pub case_sensitive: bool,
    pub partition_spec: Option<PartitionSpecRef>,
    pub unified_partition_type: Option<Arc<StructType>>,
    pub sort_order_id: Option<i32>,
    pub sort_order: Option<SortOrderRef>,
    pub column_stats_columns: Option<ColumnStatsColumns>,
}

/// Returns whether any `int` or `float` field of `written` is widened in `current`, to
/// `long`/`double` or to `unknown` once its source column is dropped, i.e. partition
/// values written with `written` need normalizing before they compare against predicates
/// bound to the current schema or against delete-file partitions.
fn partition_types_differ(current: &StructType, written: &StructType) -> bool {
    current.fields().iter().zip(written.fields()).any(|(c, w)| {
        matches!(
            (
                w.field_type.as_primitive_type(),
                c.field_type.as_primitive_type()
            ),
            (
                Some(PrimitiveType::Int),
                Some(PrimitiveType::Long | PrimitiveType::Unknown)
            ) | (
                Some(PrimitiveType::Float),
                Some(PrimitiveType::Double | PrimitiveType::Unknown)
            )
        )
    })
}

impl ManifestFileContext {
    /// Fetches the manifest and streams its live entries to the context's channel.
    pub(crate) async fn fetch_manifest_and_stream_manifest_entries(self) -> Result<()> {
        let ManifestFileContext {
            manifest_reader,
            manifest_file,
            bound_predicates,
            snapshot_schema,
            field_ids,
            mut sender,
            expression_evaluator_cache,
            delete_file_index,
            name_mapping,
            case_sensitive,
            partition_spec,
            unified_partition_type,
            sort_orders,
            column_stats_columns,
        } = self;

        let manifest = manifest_reader.read(&manifest_file).await?;

        // A manifest written under an older schema stores partition values in that
        // schema's (narrower) types. When the current partition type widens the one the
        // manifest was written with (e.g. an int source column promoted to long), widen
        // each entry's partition tuple here so the pruning evaluator and the delete-file
        // index compare like-typed values. The gate compares the partition types
        // themselves, not schema ids, since v1 may omit them (defaulting to 0). Column
        // bounds are widened lazily where the metrics evaluator compares them.
        let promotion_target: Option<(StructType, StructType)> = match partition_spec.as_ref() {
            Some(spec) => {
                let current = spec.partition_type(&snapshot_schema)?;
                let written = spec.partition_type(manifest.metadata().schema())?;
                partition_types_differ(&current, &written).then_some((current, written))
            }
            None => None,
        };

        for manifest_entry in manifest.entries() {
            if !manifest_entry.is_alive() {
                continue;
            }

            let manifest_entry = match promotion_target.as_ref() {
                Some((current, written)) => {
                    let mut entry = manifest_entry.as_ref().clone();
                    entry.data_file.partition =
                        entry.data_file.promoted_partition(current, written)?;
                    Arc::new(entry)
                }
                None => manifest_entry.clone(),
            };

            // Carry the raw id through unresolved, then resolve it to an order for the
            // reader. The resolved order is `None` for the unsorted order (empty fields) so
            // that `Some` always means genuinely sorted, matching Java's `isSorted()` gate;
            // the raw id above keeps the "physically sorted but definition dropped" case
            // recoverable.
            let sort_order_id = manifest_entry.data_file().sort_order_id();
            let sort_order = sort_order_id
                .and_then(|id| sort_orders.get(&(id as i64)))
                .filter(|order| !order.is_unsorted())
                .cloned();

            let manifest_entry_context = ManifestEntryContext {
                manifest_entry,
                expression_evaluator_cache: expression_evaluator_cache.clone(),
                field_ids: field_ids.clone(),
                partition_spec_id: manifest_file.partition_spec_id,
                bound_predicates: bound_predicates.clone(),
                snapshot_schema: snapshot_schema.clone(),
                delete_file_index: delete_file_index.clone(),
                name_mapping: name_mapping.clone(),
                case_sensitive,
                partition_spec: partition_spec.clone(),
                unified_partition_type: unified_partition_type.clone(),
                sort_order_id,
                sort_order,
                column_stats_columns: column_stats_columns.clone(),
            };

            sender
                .send(manifest_entry_context)
                .map_err(|_| Error::new(ErrorKind::Unexpected, "mpsc channel SendError"))
                .await?;
        }

        Ok(())
    }
}

impl ManifestEntryContext {
    /// consume this `ManifestEntryContext`, returning a `FileScanTask`
    /// created from it
    pub(crate) async fn into_file_scan_task(self) -> Result<FileScanTask> {
        let deletes = self
            .delete_file_index
            .get_deletes_for_data_file(
                self.manifest_entry.data_file(),
                self.manifest_entry.sequence_number(),
            )
            .await?;

        let predicate = self.bound_predicates.map(|predicates| {
            let nan_value_counts = self.manifest_entry.data_file().nan_value_counts();
            if predicates.snapshot_predicate_has_is_nan && !nan_value_counts.is_empty() {
                simplify_is_nan(&predicates.snapshot_bound_predicate, nan_value_counts)
            } else {
                predicates.snapshot_bound_predicate.clone()
            }
        });

        FileScanTask::builder()
            .with_file_size_in_bytes(self.manifest_entry.file_size_in_bytes())
            .with_start(0)
            .with_length(self.manifest_entry.file_size_in_bytes())
            .with_record_count(Some(self.manifest_entry.record_count()))
            .with_first_row_id(self.manifest_entry.data_file().first_row_id())
            .with_data_sequence_number(self.manifest_entry.sequence_number())
            .with_data_file_path(self.manifest_entry.file_path().to_string())
            .with_data_file_format(self.manifest_entry.file_format())
            .with_schema(self.snapshot_schema)
            .with_project_field_ids(self.field_ids.to_vec())
            .with_predicate(predicate)
            .with_deletes(deletes)
            .with_partition(Some(self.manifest_entry.data_file.partition.clone()))
            .with_partition_spec(self.partition_spec.clone())
            .with_name_mapping(self.name_mapping)
            .with_unified_partition_type(self.unified_partition_type.clone())
            .with_case_sensitive(self.case_sensitive)
            .with_key_metadata(self.manifest_entry.data_file.key_metadata().map(Box::from))
            .with_sort_order_id(self.sort_order_id)
            .with_sort_order(self.sort_order)
            .with_column_stats(self.column_stats_columns.as_deref().map(|columns| {
                FileScanTaskColumnStats::from_data_file(self.manifest_entry.data_file(), columns)
            }))
            .with_split_offsets(split_offsets_if_well_defined(
                self.manifest_entry.data_file(),
            ))
            .build()
    }

    /// Consume this `ManifestEntryContext`, returning a COW rewrite file candidate.
    ///
    /// The scan task keeps everything planned for a normal read (projection,
    /// delete files, partition metadata, ...) except the row predicate: the
    /// candidate was already selected by that predicate during planning, and
    /// the rewrite must read the whole file.
    pub(crate) async fn into_cow_rewrite_file(self) -> Result<crate::cow_rewrite::CowRewriteFile> {
        let old_data_file = self.manifest_entry.data_file().clone();
        let mut scan_task = self.into_file_scan_task().await?;
        scan_task.clear_predicate();

        Ok(crate::cow_rewrite::CowRewriteFile {
            old_data_file,
            scan_task,
        })
    }
}

/// Returns the data file's split offsets, or `None` if they are absent or not well defined.
fn split_offsets_if_well_defined(data_file: &DataFile) -> Option<Vec<u64>> {
    let offsets: Vec<u64> = data_file
        .split_offsets()?
        .iter()
        .map(|&offset| u64::try_from(offset).ok())
        .collect::<Option<_>>()?;
    split_offsets_are_well_defined(&offsets, data_file.file_size_in_bytes()).then_some(offsets)
}

fn contains_is_nan(predicate: &BoundPredicate) -> bool {
    match predicate {
        BoundPredicate::And(expr) | BoundPredicate::Or(expr) => {
            let [lhs, rhs] = expr.inputs();
            contains_is_nan(lhs) || contains_is_nan(rhs)
        }
        BoundPredicate::Unary(expr) => expr.op() == PredicateOperator::IsNan,
        BoundPredicate::AlwaysTrue
        | BoundPredicate::AlwaysFalse
        | BoundPredicate::Not(_)
        | BoundPredicate::Binary(_)
        | BoundPredicate::Set(_) => false,
    }
}

/// Replaces each `IS NAN` term whose field has a recorded NaN count of 0 with
/// `AlwaysFalse` and folds constants. Leaves `NOT NAN`, `NOT` subtrees, and fields
/// without a zero NaN count unchanged.
fn simplify_is_nan(
    predicate: &BoundPredicate,
    nan_value_counts: &HashMap<i32, u64>,
) -> BoundPredicate {
    match predicate {
        BoundPredicate::Unary(expr)
            if expr.op() == PredicateOperator::IsNan
                && nan_value_counts.get(&expr.term().field().id) == Some(&0) =>
        {
            BoundPredicate::AlwaysFalse
        }
        BoundPredicate::And(expr) => {
            let [lhs, rhs] = expr.inputs();
            let lhs = simplify_is_nan(lhs, nan_value_counts);
            if matches!(lhs, BoundPredicate::AlwaysFalse) {
                return BoundPredicate::AlwaysFalse;
            }
            let rhs = simplify_is_nan(rhs, nan_value_counts);
            match (lhs, rhs) {
                (_, BoundPredicate::AlwaysFalse) => BoundPredicate::AlwaysFalse,
                (BoundPredicate::AlwaysTrue, other) | (other, BoundPredicate::AlwaysTrue) => other,
                (lhs, rhs) => lhs.and(rhs),
            }
        }
        BoundPredicate::Or(expr) => {
            let [lhs, rhs] = expr.inputs();
            let lhs = simplify_is_nan(lhs, nan_value_counts);
            if matches!(lhs, BoundPredicate::AlwaysTrue) {
                return BoundPredicate::AlwaysTrue;
            }
            let rhs = simplify_is_nan(rhs, nan_value_counts);
            match (lhs, rhs) {
                (_, BoundPredicate::AlwaysTrue) => BoundPredicate::AlwaysTrue,
                (BoundPredicate::AlwaysFalse, other) | (other, BoundPredicate::AlwaysFalse) => {
                    other
                }
                (lhs, rhs) => lhs.or(rhs),
            }
        }
        BoundPredicate::AlwaysTrue
        | BoundPredicate::AlwaysFalse
        | BoundPredicate::Not(_)
        | BoundPredicate::Unary(_)
        | BoundPredicate::Binary(_)
        | BoundPredicate::Set(_) => predicate.clone(),
    }
}

/// PlanContext wraps a [`SnapshotRef`] alongside all the other
/// objects that are required to perform a scan file plan.
#[derive(Debug)]
pub(crate) struct PlanContext {
    pub snapshot: SnapshotRef,

    pub table_metadata: TableMetadataRef,
    /// The schema the scan projects. For a scan of the current state, this is
    /// the table's current schema, not the snapshot's; for time travel, it is
    /// the schema the snapshot was written with.
    pub snapshot_schema: SchemaRef,
    pub case_sensitive: bool,
    pub predicate: Option<Arc<Predicate>>,
    pub snapshot_bound_predicate: Option<Arc<BoundPredicate>>,
    pub manifest_list_reader: ManifestListReader,
    pub manifest_reader: Arc<ManifestReader>,
    pub field_ids: Arc<Vec<i32>>,
    pub name_mapping: Option<Arc<NameMapping>>,

    pub partition_filter_cache: Arc<PartitionFilterCache>,
    pub manifest_evaluator_cache: Arc<ManifestEvaluatorCache>,
    pub expression_evaluator_cache: Arc<ExpressionEvaluatorCache>,

    pub unified_partition_type: Option<Arc<StructType>>,

    /// The table's sort orders keyed by id, precomputed once so each
    /// [`ManifestFileContext`] carries only this narrow map rather than the full table
    /// metadata. Mirrors how `unified_partition_type` carries a precomputed value.
    pub sort_orders: Arc<HashMap<i64, SortOrderRef>>,

    /// Field ids whose column statistics each [`FileScanTask`] retains, or `None` to retain none.
    pub column_stats_columns: Option<ColumnStatsColumns>,

    /// Whether planned delete files omit the file size recorded in their manifest entry.
    pub ignore_delete_file_sizes: bool,
}

impl PlanContext {
    pub(crate) async fn get_manifest_list(&self) -> Result<Arc<ManifestList>> {
        self.manifest_list_reader.load().await
    }

    /// Returns the partition filter for a manifest. See [`PartitionFilterCache::get`] for the
    /// always-true fallback when the manifest's spec cannot be resolved against the scan schema.
    fn get_partition_filter(&self, manifest_file: &ManifestFile) -> Result<Arc<BoundPredicate>> {
        let partition_spec_id = manifest_file.partition_spec_id;

        let partition_filter = self.partition_filter_cache.get(
            partition_spec_id,
            &self.table_metadata,
            &self.snapshot_schema,
            self.case_sensitive,
            self.predicate
                .as_ref()
                .ok_or(Error::new(
                    ErrorKind::Unexpected,
                    "Expected a predicate but none present",
                ))?
                .as_ref()
                .bind(self.snapshot_schema.clone(), self.case_sensitive)?,
        )?;

        Ok(partition_filter)
    }

    pub(crate) fn build_manifest_file_contexts(
        &self,
        manifest_list: Arc<ManifestList>,
        tx_data: Sender<ManifestEntryContext>,
        delete_file_idx: DeleteFileIndex,
        delete_file_tx: Sender<ManifestEntryContext>,
    ) -> Result<Box<impl Iterator<Item = Result<ManifestFileContext>> + 'static>> {
        let mut manifest_files = manifest_list.entries().iter().collect::<Vec<_>>();
        // Sort manifest files to process delete manifests first.
        // This avoids a deadlock where the producer blocks on sending data manifest entries
        // (because the data channel is full) while the delete manifest consumer is waiting
        // for delete manifest entries (which haven't been produced yet).
        // By processing delete manifests first, we ensure the delete consumer can finish,
        // which then allows the data consumer to start draining the data channel.
        manifest_files.sort_by_key(|m| match m.content {
            ManifestContentType::Deletes => 0,
            ManifestContentType::Data => 1,
        });

        let snapshot_predicate_has_is_nan = self
            .snapshot_bound_predicate
            .as_deref()
            .is_some_and(contains_is_nan);

        // TODO: Ideally we could ditch this intermediate Vec as we return an iterator.
        let mut filtered_mfcs = vec![];
        for manifest_file in manifest_files {
            let is_delete = manifest_file.content == ManifestContentType::Deletes;
            let has_live_files =
                manifest_file.has_added_files() || manifest_file.has_existing_files();
            if is_delete && !has_live_files {
                continue;
            }
            let tx = if is_delete {
                delete_file_tx.clone()
            } else {
                tx_data.clone()
            };

            let partition_bound_predicate = if self.predicate.is_some() {
                let partition_bound_predicate = self.get_partition_filter(manifest_file)?;

                // evaluate the ManifestFile against the partition filter. Skip
                // if it cannot contain any matching rows
                if !self
                    .manifest_evaluator_cache
                    .get(
                        manifest_file.partition_spec_id,
                        partition_bound_predicate.clone(),
                    )
                    .eval(manifest_file)?
                {
                    continue;
                }

                Some(partition_bound_predicate)
            } else {
                None
            };

            if !has_live_files {
                continue;
            }
            let mfc = self.create_manifest_file_context(
                manifest_file,
                partition_bound_predicate,
                snapshot_predicate_has_is_nan,
                tx,
                delete_file_idx.clone(),
            );

            filtered_mfcs.push(Ok(mfc));
        }

        Ok(Box::new(filtered_mfcs.into_iter()))
    }

    fn create_manifest_file_context(
        &self,
        manifest_file: &ManifestFile,
        partition_filter: Option<Arc<BoundPredicate>>,
        snapshot_predicate_has_is_nan: bool,
        sender: Sender<ManifestEntryContext>,
        delete_file_index: DeleteFileIndex,
    ) -> ManifestFileContext {
        let bound_predicates =
            if let (Some(ref partition_bound_predicate), Some(snapshot_bound_predicate)) =
                (partition_filter, &self.snapshot_bound_predicate)
            {
                Some(Arc::new(BoundPredicates {
                    partition_bound_predicate: partition_bound_predicate.as_ref().clone(),
                    snapshot_bound_predicate: snapshot_bound_predicate.as_ref().clone(),
                    snapshot_predicate_has_is_nan,
                }))
            } else {
                None
            };

        ManifestFileContext {
            manifest_file: manifest_file.clone(),
            bound_predicates,
            sender,
            manifest_reader: self.manifest_reader.clone(),
            snapshot_schema: self.snapshot_schema.clone(),
            field_ids: self.field_ids.clone(),
            expression_evaluator_cache: self.expression_evaluator_cache.clone(),
            delete_file_index,
            name_mapping: self.name_mapping.clone(),
            case_sensitive: self.case_sensitive,
            partition_spec: self
                .table_metadata
                .partition_spec_by_id(manifest_file.partition_spec_id)
                .cloned(),
            unified_partition_type: self.unified_partition_type.clone(),
            sort_orders: self.sort_orders.clone(),
            column_stats_columns: self.column_stats_columns.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use super::{contains_is_nan, simplify_is_nan};
    use crate::expr::{Bind, BoundPredicate, Predicate, Reference};
    use crate::spec::{Datum, NestedField, PrimitiveType, Schema, SchemaRef, StructType, Type};

    fn nan_test_schema() -> SchemaRef {
        Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::optional(1, "x", Type::Primitive(PrimitiveType::Double)).into(),
                    NestedField::optional(2, "y", Type::Primitive(PrimitiveType::Float)).into(),
                    NestedField::optional(3, "z", Type::Primitive(PrimitiveType::Long)).into(),
                    NestedField::optional(4, "w", Type::Primitive(PrimitiveType::Double)).into(),
                    NestedField::optional(
                        5,
                        "s",
                        Type::Struct(StructType::new(vec![
                            NestedField::optional(6, "f", Type::Primitive(PrimitiveType::Double))
                                .into(),
                        ])),
                    )
                    .into(),
                ])
                .build()
                .unwrap(),
        )
    }

    #[test]
    fn test_contains_is_nan() {
        let schema = nan_test_schema();
        let bind = |predicate: Predicate| predicate.bind(schema.clone(), true).unwrap();
        let x = || Reference::new("x");
        let y = || Reference::new("y");
        let z = || Reference::new("z");

        let cases = [
            ("is_nan leaf", x().is_nan(), true),
            (
                "or with is_nan",
                x().greater_than(Datum::double(2.0)).or(x().is_nan()),
                true,
            ),
            (
                "nested is_nan",
                x().greater_than(Datum::double(2.0))
                    .and(z().equal_to(Datum::long(1)))
                    .or(y().less_than(Datum::float(5.0_f32)).and(x().is_nan())),
                true,
            ),
            ("not_nan leaf", x().is_not_nan(), false),
            (
                "no is_nan terms",
                x().greater_than(Datum::double(2.0)).and(z().is_null()),
                false,
            ),
            ("always_true", Predicate::AlwaysTrue, false),
            ("always_false", Predicate::AlwaysFalse, false),
            ("raw not wrapping is_nan", !x().is_nan(), false),
        ];

        for (label, predicate, expected) in cases {
            assert_eq!(contains_is_nan(&bind(predicate)), expected, "{label}");
        }
    }

    #[test]
    fn test_simplify_is_nan() {
        let schema = nan_test_schema();
        let bind = |predicate: Predicate| predicate.bind(schema.clone(), true).unwrap();
        let x = || Reference::new("x");
        let y = || Reference::new("y");
        let z = || Reference::new("z");
        let w = || Reference::new("w");
        let sf = || Reference::new("s.f");

        let nan_counts = HashMap::from([(1, 0), (2, 2), (6, 0)]);

        let cases = [
            (
                "x > 2 OR x IS NAN folds to x > 2",
                bind(x().greater_than(Datum::double(2.0)).or(x().is_nan())),
                bind(x().greater_than(Datum::double(2.0))),
            ),
            (
                "x IS NAN OR x > 2 folds to x > 2",
                bind(x().is_nan().or(x().greater_than(Datum::double(2.0)))),
                bind(x().greater_than(Datum::double(2.0))),
            ),
            (
                "x > 2 AND x IS NAN folds to AlwaysFalse",
                bind(x().greater_than(Datum::double(2.0)).and(x().is_nan())),
                BoundPredicate::AlwaysFalse,
            ),
            (
                "x IS NAN AND x > 2 folds to AlwaysFalse",
                bind(x().is_nan().and(x().greater_than(Datum::double(2.0)))),
                BoundPredicate::AlwaysFalse,
            ),
            (
                "(x > 2 AND x IS NAN) OR z = 1 folds across levels",
                bind(
                    x().greater_than(Datum::double(2.0))
                        .and(x().is_nan())
                        .or(z().equal_to(Datum::long(1))),
                ),
                bind(z().equal_to(Datum::long(1))),
            ),
            (
                "standalone x IS NAN",
                bind(x().is_nan()),
                BoundPredicate::AlwaysFalse,
            ),
            (
                "NOT NAN stays unchanged",
                bind(x().is_not_nan()),
                bind(x().is_not_nan()),
            ),
            (
                "AND with NOT NAN stays unchanged",
                bind(x().greater_than(Datum::double(2.0)).and(x().is_not_nan())),
                bind(x().greater_than(Datum::double(2.0)).and(x().is_not_nan())),
            ),
            (
                "positive NaN count keeps IS NAN",
                bind(y().greater_than(Datum::float(2.0_f32)).or(y().is_nan())),
                bind(y().greater_than(Datum::float(2.0_f32)).or(y().is_nan())),
            ),
            (
                "missing NaN count keeps IS NAN",
                bind(w().greater_than(Datum::double(2.0)).or(w().is_nan())),
                bind(w().greater_than(Datum::double(2.0)).or(w().is_nan())),
            ),
            (
                "mixed fields simplify only zero-count field",
                bind(
                    x().greater_than(Datum::double(2.0))
                        .or(x().is_nan())
                        .and(y().greater_than(Datum::float(2.0_f32)).or(y().is_nan())),
                ),
                bind(
                    x().greater_than(Datum::double(2.0))
                        .and(y().greater_than(Datum::float(2.0_f32)).or(y().is_nan())),
                ),
            ),
            (
                "nested field with zero NaN count simplifies",
                bind(sf().greater_than(Datum::double(2.0)).or(sf().is_nan())),
                bind(sf().greater_than(Datum::double(2.0))),
            ),
            (
                "raw NOT subtree stays unchanged",
                bind(!x().is_nan()),
                bind(!x().is_nan()),
            ),
            (
                "AlwaysTrue AND simplifies",
                BoundPredicate::AlwaysTrue
                    .and(bind(x().greater_than(Datum::double(2.0)).or(x().is_nan()))),
                bind(x().greater_than(Datum::double(2.0))),
            ),
            (
                "AlwaysTrue OR short-circuits to AlwaysTrue",
                BoundPredicate::AlwaysTrue.or(bind(x().is_nan())),
                BoundPredicate::AlwaysTrue,
            ),
        ];

        for (label, input, expected) in cases {
            assert_eq!(simplify_is_nan(&input, &nan_counts), expected, "{label}");
        }
    }
}
