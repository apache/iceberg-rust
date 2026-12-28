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

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use futures::channel::mpsc::Sender;
use futures::{SinkExt, TryFutureExt};

use crate::delete_file_index::DeleteFileIndex;
use crate::expr::{Bind, BoundPredicate, Predicate};
use crate::scan::{
    BoundPredicates, ColumnStatsColumns, ExpressionEvaluatorCache, FileScanTask,
    FileScanTaskColumnStats, FileScanTaskDeleteFile, ManifestEvaluatorCache, PartitionFilterCache,
    split_offsets_are_well_defined,
};
use crate::spec::{
    DataFile, ManifestContentType, ManifestEntryRef, ManifestFile, ManifestList,
    ManifestListReader, ManifestReader, NameMapping, NestedFieldRef, PartitionSpecRef,
    PrimitiveType, Schema, SchemaRef, SnapshotRef, SortOrderRef, StructType, TableMetadata,
    TableMetadataRef,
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
    dropped_fields: Arc<HashMap<i32, NestedFieldRef>>,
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
    pub dropped_fields: Arc<HashMap<i32, NestedFieldRef>>,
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
            dropped_fields,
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
                dropped_fields: dropped_fields.clone(),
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
        let equality_delete_schema =
            equality_delete_schema(&self.snapshot_schema, &deletes, &self.dropped_fields)?;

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
            .with_equality_delete_schema(equality_delete_schema)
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

/// Returns the top-level fields of the table's schemas that `schema` does not have, keyed by
/// field id. A field in several schemas is taken from the one with the highest id, so that it has
/// its widest type.
pub(crate) fn dropped_fields(
    metadata: &TableMetadata,
    schema: &Schema,
) -> HashMap<i32, NestedFieldRef> {
    let mut schemas: Vec<_> = metadata.schemas_iter().collect();
    schemas.sort_unstable_by_key(|schema| schema.schema_id());
    schemas
        .into_iter()
        .flat_map(|schema| schema.as_struct().fields())
        .filter(|field| schema.field_by_id(field.id).is_none())
        .map(|field| (field.id, field.clone()))
        .collect()
}

/// Returns `schema` plus the equality fields of `deletes` that are only in `dropped_fields`, or
/// `None` if there are none. The spec still applies an equality delete whose column was dropped.
fn equality_delete_schema(
    schema: &Schema,
    deletes: &[FileScanTaskDeleteFile],
    dropped_fields: &HashMap<i32, NestedFieldRef>,
) -> Result<Option<SchemaRef>> {
    let dropped: BTreeMap<i32, &NestedFieldRef> = deletes
        .iter()
        .filter_map(FileScanTaskDeleteFile::equality_ids)
        .flatten()
        .filter_map(|id| Some((*id, dropped_fields.get(id)?)))
        .collect();
    if dropped.is_empty() {
        return Ok(None);
    }

    let mut fields = schema.as_struct().fields().to_vec();
    for (id, field) in dropped {
        let mut field = field.as_ref().clone();
        // A column added after the drop can have the same name. Fields are resolved by id, so
        // the dropped one can take any free name.
        while fields.iter().any(|other| other.name == field.name) {
            field.name = format!("{}_{id}", field.name);
        }
        fields.push(field.into());
    }
    Ok(Some(Arc::new(
        Schema::builder()
            .with_schema_id(schema.schema_id())
            .with_fields(fields)
            .build()?,
    )))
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

    /// The fields of the table's other schemas that `snapshot_schema` does not have, keyed by
    /// field id. Equality deletes may still use them.
    pub dropped_fields: Arc<HashMap<i32, NestedFieldRef>>,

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
            dropped_fields: self.dropped_fields.clone(),
            column_stats_columns: self.column_stats_columns.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::{DataContentType, DataFileFormat, NestedField, Type};

    #[test]
    fn test_equality_delete_schema_adds_dropped_fields() {
        let field = |id, name: &str, ty| NestedFieldRef::from(NestedField::optional(id, name, ty));
        let schema_of = |fields: Vec<NestedFieldRef>| {
            Schema::builder()
                .with_schema_id(3)
                .with_fields(fields)
                .build()
                .unwrap()
        };
        let deletes_on = |ids: Vec<i32>| {
            vec![
                FileScanTaskDeleteFile::builder()
                    .with_file_path("eq-del.parquet".to_string())
                    .with_file_type(DataContentType::EqualityDeletes)
                    .with_file_format(DataFileFormat::Parquet)
                    .with_partition_spec_id(0)
                    .with_file_size_in_bytes(100)
                    .with_equality_ids(Some(ids))
                    .build()
                    .unwrap(),
            ]
        };
        let id = field(1, "id", Type::Primitive(PrimitiveType::Long));
        let new_a = field(4, "a", Type::Primitive(PrimitiveType::String));
        let dropped_a = field(2, "a", Type::Primitive(PrimitiveType::Int));
        let dropped_b = field(3, "b", Type::Primitive(PrimitiveType::Int));
        let schema = schema_of(vec![id.clone(), new_a.clone()]);
        let dropped_fields = HashMap::from([(2, dropped_a), (3, dropped_b.clone())]);

        assert_eq!(
            equality_delete_schema(&schema, &deletes_on(vec![1]), &dropped_fields).unwrap(),
            None
        );
        assert_eq!(
            equality_delete_schema(&schema, &deletes_on(vec![1, 3]), &dropped_fields).unwrap(),
            Some(Arc::new(schema_of(vec![
                id.clone(),
                new_a.clone(),
                dropped_b
            ])))
        );
        assert_eq!(
            equality_delete_schema(&schema, &deletes_on(vec![2]), &dropped_fields).unwrap(),
            Some(Arc::new(schema_of(vec![
                id,
                new_a,
                field(2, "a_2", Type::Primitive(PrimitiveType::Int))
            ]))),
            "a dropped field whose name was reused is renamed"
        );
    }
}
