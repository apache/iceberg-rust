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
use std::sync::atomic::Ordering;

use futures::channel::mpsc::Sender;
use futures::{SinkExt, TryFutureExt};

use super::metrics::PlanningCounters;
use crate::delete_file_index::DeleteFileIndex;
use crate::expr::{Bind, BoundPredicate, Predicate};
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
    metrics: Arc<PlanningCounters>,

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
    pub metrics: Arc<PlanningCounters>,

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
            metrics,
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

        let scanned = match manifest_file.content {
            ManifestContentType::Data => &metrics.scanned_data_manifests,
            ManifestContentType::Deletes => &metrics.scanned_delete_manifests,
        };
        scanned.fetch_add(1, Ordering::Relaxed);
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
                metrics: metrics.clone(),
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
        let data_file_size = self.manifest_entry.file_size_in_bytes();
        let delete_file_size = deletes
            .iter()
            .map(|delete| {
                if delete.is_deletion_vector() {
                    delete.content_size_in_bytes().unwrap_or(0)
                } else {
                    delete.file_size_in_bytes().unwrap_or(0)
                }
            })
            .sum::<u64>();
        let delete_files = deletes.len() as u64;
        let metrics = self.metrics.clone();

        let task = FileScanTask::builder()
            .with_file_size_in_bytes(data_file_size)
            .with_start(0)
            .with_length(data_file_size)
            .with_record_count(Some(self.manifest_entry.record_count()))
            .with_first_row_id(self.manifest_entry.data_file().first_row_id())
            .with_data_sequence_number(self.manifest_entry.sequence_number())
            .with_data_file_path(self.manifest_entry.file_path().to_string())
            .with_data_file_format(self.manifest_entry.file_format())
            .with_schema(self.snapshot_schema)
            .with_project_field_ids(self.field_ids.to_vec())
            .with_predicate(
                self.bound_predicates
                    .map(|x| x.as_ref().snapshot_bound_predicate.clone()),
            )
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
            .build()?;

        metrics.result_data_files.fetch_add(1, Ordering::Relaxed);
        metrics
            .total_file_size_in_bytes
            .fetch_add(data_file_size, Ordering::Relaxed);
        if delete_files != 0 {
            metrics
                .result_delete_files
                .fetch_add(delete_files, Ordering::Relaxed);
            metrics
                .total_delete_file_size_in_bytes
                .fetch_add(delete_file_size, Ordering::Relaxed);
        }
        Ok(task)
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

/// PlanContext wraps a [`SnapshotRef`] alongside all the other
/// objects that are required to perform a scan file plan.
#[derive(Debug)]
pub(crate) struct PlanContext {
    pub snapshot: SnapshotRef,
    pub report_metadata: HashMap<String, String>,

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
        metrics: Arc<PlanningCounters>,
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

        let delete_manifests = manifest_files
            .iter()
            .filter(|manifest| manifest.content == ManifestContentType::Deletes)
            .count() as u64;
        metrics
            .total_delete_manifests
            .store(delete_manifests, Ordering::Relaxed);
        metrics.total_data_manifests.store(
            manifest_files.len() as u64 - delete_manifests,
            Ordering::Relaxed,
        );

        // TODO: Ideally we could ditch this intermediate Vec as we return an iterator.
        let mut filtered_mfcs = vec![];
        for manifest_file in manifest_files {
            let is_delete = manifest_file.content == ManifestContentType::Deletes;
            let has_live_files =
                manifest_file.has_added_files() || manifest_file.has_existing_files();
            if is_delete && !has_live_files {
                metrics
                    .skipped_delete_manifests
                    .fetch_add(1, Ordering::Relaxed);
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
                    let skipped = if is_delete {
                        &metrics.skipped_delete_manifests
                    } else {
                        &metrics.skipped_data_manifests
                    };
                    skipped.fetch_add(1, Ordering::Relaxed);
                    continue;
                }

                Some(partition_bound_predicate)
            } else {
                None
            };

            if !has_live_files {
                metrics
                    .skipped_data_manifests
                    .fetch_add(1, Ordering::Relaxed);
                continue;
            }
            let mfc = self.create_manifest_file_context(
                manifest_file,
                partition_bound_predicate,
                tx,
                delete_file_idx.clone(),
                metrics.clone(),
            );

            filtered_mfcs.push(Ok(mfc));
        }

        Ok(Box::new(filtered_mfcs.into_iter()))
    }

    fn create_manifest_file_context(
        &self,
        manifest_file: &ManifestFile,
        partition_filter: Option<Arc<BoundPredicate>>,
        sender: Sender<ManifestEntryContext>,
        delete_file_index: DeleteFileIndex,
        metrics: Arc<PlanningCounters>,
    ) -> ManifestFileContext {
        let bound_predicates =
            if let (Some(ref partition_bound_predicate), Some(snapshot_bound_predicate)) =
                (partition_filter, &self.snapshot_bound_predicate)
            {
                Some(Arc::new(BoundPredicates {
                    partition_bound_predicate: partition_bound_predicate.as_ref().clone(),
                    snapshot_bound_predicate: snapshot_bound_predicate.as_ref().clone(),
                }))
            } else {
                None
            };

        ManifestFileContext {
            manifest_file: manifest_file.clone(),
            metrics,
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
