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

//! Checks that commits made since an action started do not conflict with it.

use std::collections::HashSet;
use std::sync::Arc;

use futures::{StreamExt, TryStreamExt, stream};
use typed_builder::TypedBuilder;

use crate::delete_file_index::PopulatedDeleteFileIndex;
use crate::error::Result;
use crate::scan::DeleteFileContext;
use crate::spec::{
    DataContentType, DataFile, DataFileFormat, FormatVersion, INITIAL_SEQUENCE_NUMBER, Manifest,
    ManifestContentType, ManifestFile, ManifestStatus, Operation, SnapshotRef,
};
use crate::table::Table;
use crate::util::available_parallelism;
use crate::util::snapshot::ancestors_between;
use crate::{Error, ErrorKind};

/// Delete files are added in "overwrite" and "delete" operations.
const ADDED_DELETE_FILES_OPERATIONS: &[Operation] = &[Operation::Overwrite, Operation::Delete];
/// Deletion vectors are added in "overwrite", "delete" and "replace" operations.
const ADDED_DVS_OPERATIONS: &[Operation] =
    &[Operation::Overwrite, Operation::Delete, Operation::Replace];
/// Data files are removed in "overwrite", "replace" and "delete" operations.
const REMOVED_DATA_FILES_OPERATIONS: &[Operation] =
    &[Operation::Overwrite, Operation::Replace, Operation::Delete];
const REMOVED_DATA_FILES_SKIP_DELETE_OPERATIONS: &[Operation] =
    &[Operation::Overwrite, Operation::Replace];

/// The snapshots of a validation window that match a set of operations,
/// newest first, each with the manifests it added.
type ValidationHistory = Vec<(i64, Vec<ManifestFile>)>;

/// Conflict checks for one commit attempt of a snapshot-producing action.
///
/// Each check reads the snapshots committed after the starting snapshot, up to
/// and including the parent. A check that finds a conflict, or whose history
/// does not reach the starting snapshot, fails with an
/// [`ErrorKind::PreconditionFailed`] error that is not retryable.
#[derive(TypedBuilder)]
pub(crate) struct CommitValidator<'a> {
    table: &'a Table,
    /// The snapshot the attempt commits on top of.
    parent: Option<&'a SnapshotRef>,
    /// The snapshot the action read the table at. `None` means the table had
    /// no snapshot then, so every ancestor is checked, and a check fails if
    /// the first snapshot has expired.
    starting_snapshot_id: Option<i64>,
}

impl CommitValidator<'_> {
    /// Fails if a delete file that applies to any of `data_files` was added
    /// since the starting snapshot.
    pub(crate) async fn validate_no_new_deletes_for(&self, data_files: &[DataFile]) -> Result<()> {
        self.validate_no_new_deletes(data_files, false).await
    }

    /// Fails if a position delete file or deletion vector that applies to any
    /// of `data_files` was added since the starting snapshot.
    pub(crate) async fn validate_no_new_position_deletes_for(
        &self,
        data_files: &[DataFile],
    ) -> Result<()> {
        self.validate_no_new_deletes(data_files, true).await
    }

    async fn validate_no_new_deletes(
        &self,
        data_files: &[DataFile],
        ignore_equality_deletes: bool,
    ) -> Result<()> {
        let Some(parent) = self.parent else {
            return Ok(());
        };
        if data_files.is_empty() || self.table.metadata().format_version() == FormatVersion::V1 {
            return Ok(());
        }

        let starting_sequence_number = self.starting_sequence_number();
        let history = self
            .validation_history(
                parent,
                ADDED_DELETE_FILES_OPERATIONS,
                ManifestContentType::Deletes,
            )
            .await?;

        // One index per snapshot: an index holds at most one deletion vector
        // per data file, which holds within a snapshot but not across the
        // snapshots of the window.
        for (_, manifests) in &history {
            let index = self
                .delete_file_index(manifests, starting_sequence_number)
                .await?;
            for data_file in data_files {
                let deletes =
                    index.get_deletes_for_data_file(data_file, Some(starting_sequence_number))?;
                if ignore_equality_deletes {
                    if deletes
                        .iter()
                        .any(|delete| delete.file_type() == DataContentType::PositionDeletes)
                    {
                        return Err(conflict(format!(
                            "Cannot commit, found new position delete for replaced data file: {}",
                            data_file.file_path()
                        )));
                    }
                } else if !deletes.is_empty() {
                    return Err(conflict(format!(
                        "Cannot commit, found new delete for replaced data file: {}",
                        data_file.file_path()
                    )));
                }
            }
        }

        Ok(())
    }

    /// Fails if any of `required_data_files` was removed from the table since
    /// the starting snapshot.
    ///
    /// With `skip_deletes`, files removed by "delete" operations are ignored.
    pub(crate) async fn validate_data_files_exist(
        &self,
        required_data_files: &HashSet<String>,
        skip_deletes: bool,
    ) -> Result<()> {
        let Some(parent) = self.parent else {
            return Ok(());
        };
        if required_data_files.is_empty() {
            return Ok(());
        }

        let operations = if skip_deletes {
            REMOVED_DATA_FILES_SKIP_DELETE_OPERATIONS
        } else {
            REMOVED_DATA_FILES_OPERATIONS
        };
        let history = self
            .validation_history(parent, operations, ManifestContentType::Data)
            .await?;
        let (new_snapshot_ids, manifests) = flatten(history, ManifestFile::has_deleted_files);

        let missing: Vec<String> = self
            .read_manifests(&manifests)
            .await?
            .iter()
            .flat_map(|manifest| manifest.entries())
            .filter(|entry| {
                entry.status() == ManifestStatus::Deleted
                    && entry
                        .snapshot_id()
                        .is_some_and(|id| new_snapshot_ids.contains(&id))
                    && required_data_files.contains(entry.file_path())
            })
            .map(|entry| entry.file_path().to_string())
            .collect();

        if !missing.is_empty() {
            return Err(conflict(format!(
                "Cannot commit, missing data files: {}",
                missing.join(", ")
            )));
        }

        Ok(())
    }

    /// Fails if a deletion vector for any of `referenced_data_files` was added
    /// since the starting snapshot.
    pub(crate) async fn validate_no_new_dvs_for(
        &self,
        referenced_data_files: &HashSet<String>,
    ) -> Result<()> {
        let Some(parent) = self.parent else {
            return Ok(());
        };
        if referenced_data_files.is_empty() {
            return Ok(());
        }

        let history = self
            .validation_history(parent, ADDED_DVS_OPERATIONS, ManifestContentType::Deletes)
            .await?;
        let (new_snapshot_ids, manifests) = flatten(history, ManifestFile::has_added_files);

        for manifest in self.read_manifests(&manifests).await? {
            for entry in manifest.entries() {
                if !entry.is_alive()
                    || entry.file_format() != DataFileFormat::Puffin
                    || !entry
                        .snapshot_id()
                        .is_some_and(|id| new_snapshot_ids.contains(&id))
                {
                    continue;
                }
                if let Some(data_file) = entry.data_file().referenced_data_file()
                    && referenced_data_files.contains(&data_file)
                {
                    return Err(conflict(format!(
                        "Found concurrently added DV for {data_file}: {}",
                        entry.file_path()
                    )));
                }
            }
        }

        Ok(())
    }

    /// Falls back to the initial sequence number when the starting snapshot
    /// is unset or expired, which only widens what counts as a conflict.
    fn starting_sequence_number(&self) -> i64 {
        self.starting_snapshot_id
            .and_then(|id| self.table.metadata().snapshot_by_id(id))
            .map_or(INITIAL_SEQUENCE_NUMBER, |snapshot| {
                snapshot.sequence_number()
            })
    }

    /// Walks from `parent` back to the starting snapshot and returns the
    /// snapshots whose operation is in `operations`, each with the manifests
    /// of `content` it added.
    ///
    /// Fails if the walk ends before it reaches the starting snapshot.
    async fn validation_history(
        &self,
        parent: &SnapshotRef,
        operations: &[Operation],
        content: ManifestContentType,
    ) -> Result<ValidationHistory> {
        let metadata = self.table.metadata_ref();
        let mut matching = vec![];
        let mut last = None;
        for snapshot in
            ancestors_between(&metadata, parent.snapshot_id(), self.starting_snapshot_id)
        {
            if operations.contains(&snapshot.summary().operation) {
                matching.push(snapshot.clone());
            }
            last = Some(snapshot);
        }

        if let Some(last) = last
            && last.parent_snapshot_id() != self.starting_snapshot_id
        {
            let starting = self
                .starting_snapshot_id
                .map_or("none".to_string(), |id| id.to_string());
            return Err(conflict(format!(
                "Cannot determine history between starting snapshot {starting} and the last known ancestor {}",
                last.snapshot_id()
            )));
        }

        stream::iter(matching.iter().map(|snapshot| async move {
            let snapshot_id = snapshot.snapshot_id();
            let manifest_list = self.table.manifest_list_reader(snapshot).load().await?;
            let manifests = manifest_list
                .entries()
                .iter()
                .filter(|m| m.content == content && m.added_snapshot_id == snapshot_id)
                .cloned()
                .collect();
            Ok((snapshot_id, manifests))
        }))
        .buffered(available_parallelism().get())
        .try_collect()
        .await
    }

    /// Indexes the live delete files of `manifests` that are newer than
    /// `starting_sequence_number`.
    async fn delete_file_index(
        &self,
        manifests: &[ManifestFile],
        starting_sequence_number: i64,
    ) -> Result<PopulatedDeleteFileIndex> {
        let metadata = self.table.metadata();
        let mut delete_files = vec![];
        for (manifest_file, manifest) in manifests.iter().zip(self.read_manifests(manifests).await?)
        {
            let partition_spec = metadata.partition_spec_by_id(manifest_file.partition_spec_id);
            delete_files.extend(
                manifest
                    .entries()
                    .iter()
                    .filter(|entry| {
                        entry.is_alive() && entry.sequence_number() > Some(starting_sequence_number)
                    })
                    .map(|entry| DeleteFileContext {
                        manifest_entry: entry.clone(),
                        partition_spec_id: manifest_file.partition_spec_id,
                        partition_spec: partition_spec.cloned(),
                    }),
            );
        }
        PopulatedDeleteFileIndex::new(delete_files)
    }

    /// Reads `manifests` and returns them in the same order.
    async fn read_manifests(&self, manifests: &[ManifestFile]) -> Result<Vec<Arc<Manifest>>> {
        let reader = self.table.manifest_reader();
        stream::iter(manifests.iter().map(|manifest| reader.read(manifest)))
            .buffered(available_parallelism().get())
            .try_collect()
            .await
    }
}

/// Splits `history` into its snapshot ids and the manifests that pass `keep`.
fn flatten(
    history: ValidationHistory,
    keep: fn(&ManifestFile) -> bool,
) -> (HashSet<i64>, Vec<ManifestFile>) {
    let snapshot_ids = history.iter().map(|(id, _)| *id).collect();
    let manifests = history
        .into_iter()
        .flat_map(|(_, manifests)| manifests)
        .filter(keep)
        .collect();
    (snapshot_ids, manifests)
}

fn conflict(message: String) -> Error {
    Error::new(ErrorKind::PreconditionFailed, message)
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};

    use rstest::rstest;
    use uuid::Uuid;

    use super::CommitValidator;
    use crate::spec::{
        DataFile, Datum, INITIAL_SEQUENCE_NUMBER, Literal, ManifestContentType, Operation, Struct,
        Transform, UnboundPartitionField, UnboundPartitionSpec,
    };
    use crate::table::Table;
    use crate::test_utils::{
        append_to, data_file, delete_file, deletion_vector, equality_delete_file, with_snapshot,
    };
    use crate::transaction::Transaction;
    use crate::transaction::snapshot::merging::{MergingIntent, MergingSnapshotProducer};
    use crate::transaction::snapshot::{
        SnapshotCommitInput, generate_snapshot_id, manifest_list_path, manifest_path,
        new_manifest_writer, write_snapshot_commit,
    };
    use crate::transaction::tests::{make_v2_minimal_table, make_v3_minimal_table};
    use crate::{ErrorKind, TableUpdate};

    async fn commit(table: &Table, intent: MergingIntent) -> Table {
        let updates = MergingSnapshotProducer::new(intent)
            .apply(table)
            .await
            .unwrap()
            .take_updates();
        Transaction::update_table_metadata(table.clone(), &updates).unwrap()
    }

    fn validate_from<'a>(table: &'a Table, started: &Table) -> CommitValidator<'a> {
        CommitValidator::builder()
            .table(table)
            .parent(table.metadata().current_snapshot())
            .starting_snapshot_id(started.metadata().current_snapshot_id())
            .build()
    }

    fn paths(paths: &[&str]) -> HashSet<String> {
        paths.iter().map(|p| p.to_string()).collect()
    }

    /// `started` with the snapshot of `current` committed as `operation`. The
    /// producers cannot commit a "replace" snapshot.
    fn with_operation(started: &Table, current: &Table, operation: Operation) -> Table {
        let mut snapshot = current
            .metadata()
            .current_snapshot()
            .unwrap()
            .as_ref()
            .clone();
        snapshot.summary.operation = operation;
        with_snapshot(started, snapshot.into())
    }

    #[tokio::test]
    async fn test_deletes_are_checked_only_after_the_starting_snapshot() {
        let base = make_v2_minimal_table();
        let a = data_file(&base, "test/a.parquet", 1);
        let started = append_to(&base, vec![a.clone()]).await;
        let current = commit(
            &started,
            MergingIntent::builder()
                .operation(Operation::Delete)
                .added_delete_files(vec![delete_file(&base, "test/a-deletes.parquet")])
                .build(),
        )
        .await;

        let err = validate_from(&current, &started)
            .validate_no_new_deletes_for(std::slice::from_ref(&a))
            .await
            .unwrap_err();
        assert_eq!(
            (err.kind(), err.message(), err.retryable()),
            (
                ErrorKind::PreconditionFailed,
                "Cannot commit, found new delete for replaced data file: test/a.parquet",
                false
            )
        );

        validate_from(&current, &current)
            .validate_no_new_deletes_for(&[a])
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_delete_file_added_together_with_a_data_file_conflicts() {
        let base = make_v2_minimal_table();
        let a = data_file(&base, "test/a.parquet", 1);
        let started = append_to(&base, vec![a.clone()]).await;
        let current = commit(
            &started,
            MergingIntent::builder()
                .operation(Operation::Overwrite)
                .added_data_files(vec![data_file(&base, "test/b.parquet", 1)])
                .added_delete_files(vec![delete_file(&base, "test/a-deletes.parquet")])
                .build(),
        )
        .await;

        let err = validate_from(&current, &started)
            .validate_no_new_deletes_for(&[a])
            .await
            .unwrap_err();
        assert_eq!(
            (err.kind(), err.message()),
            (
                ErrorKind::PreconditionFailed,
                "Cannot commit, found new delete for replaced data file: test/a.parquet"
            )
        );
    }

    #[tokio::test]
    async fn test_no_starting_snapshot_checks_every_snapshot() {
        let base = make_v2_minimal_table();
        let a = data_file(&base, "test/a.parquet", 1);
        let table = append_to(&base, vec![a.clone()]).await;
        let current = commit(
            &table,
            MergingIntent::builder()
                .operation(Operation::Delete)
                .added_delete_files(vec![delete_file(&base, "test/a-deletes.parquet")])
                .build(),
        )
        .await;

        let err = CommitValidator::builder()
            .table(&current)
            .parent(current.metadata().current_snapshot())
            .starting_snapshot_id(None)
            .build()
            .validate_no_new_deletes_for(&[a])
            .await
            .unwrap_err();
        assert_eq!(
            (err.kind(), err.message()),
            (
                ErrorKind::PreconditionFailed,
                "Cannot commit, found new delete for replaced data file: test/a.parquet"
            )
        );
    }

    #[tokio::test]
    async fn test_no_starting_snapshot_fails_when_the_first_snapshot_expired() {
        let base = make_v2_minimal_table();
        let first = append_to(&base, vec![data_file(&base, "test/a.parquet", 1)]).await;
        let second = append_to(&first, vec![data_file(&base, "test/b.parquet", 1)]).await;
        let second_id = second.metadata().current_snapshot_id().unwrap();
        let expired = Transaction::update_table_metadata(second, &[TableUpdate::RemoveSnapshots {
            snapshot_ids: vec![first.metadata().current_snapshot_id().unwrap()],
        }])
        .unwrap();

        let err = validate_from(&expired, &base)
            .validate_data_files_exist(&paths(&["test/a.parquet"]), false)
            .await
            .unwrap_err();
        assert_eq!(
            (err.kind(), err.message().to_string()),
            (
                ErrorKind::PreconditionFailed,
                format!(
                    "Cannot determine history between starting snapshot none and the last known ancestor {second_id}"
                )
            )
        );
    }

    #[tokio::test]
    async fn test_snapshots_after_the_parent_are_not_checked() {
        let base = make_v2_minimal_table();
        let a = data_file(&base, "test/a.parquet", 1);
        let started = append_to(&base, vec![a.clone()]).await;
        let current = commit(
            &started,
            MergingIntent::builder()
                .operation(Operation::Delete)
                .added_delete_files(vec![delete_file(&base, "test/a-deletes.parquet")])
                .build(),
        )
        .await;

        CommitValidator::builder()
            .table(&current)
            .parent(started.metadata().current_snapshot())
            .starting_snapshot_id(started.metadata().current_snapshot_id())
            .build()
            .validate_no_new_deletes_for(&[a])
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_position_delete_check_ignores_equality_deletes() {
        let base = make_v2_minimal_table();
        let a = data_file(&base, "test/a.parquet", 1);
        let started = append_to(&base, vec![a.clone()]).await;
        let current = commit(
            &started,
            MergingIntent::builder()
                .operation(Operation::Delete)
                .added_delete_files(vec![equality_delete_file(&base, "test/eq.parquet")])
                .build(),
        )
        .await;
        let validator = validate_from(&current, &started);

        validator
            .validate_no_new_position_deletes_for(std::slice::from_ref(&a))
            .await
            .unwrap();
        let err = validator
            .validate_no_new_deletes_for(&[a])
            .await
            .unwrap_err();
        assert_eq!(
            (err.kind(), err.message()),
            (
                ErrorKind::PreconditionFailed,
                "Cannot commit, found new delete for replaced data file: test/a.parquet"
            )
        );
    }

    #[tokio::test]
    async fn test_equality_delete_ruled_out_by_column_stats_is_not_a_conflict() {
        let base = make_v2_minimal_table();
        let with_bounds = |mut file: DataFile, lower: i64, upper: i64| {
            file.null_value_counts.insert(2, 0);
            file.lower_bounds.insert(2, Datum::long(lower));
            file.upper_bounds.insert(2, Datum::long(upper));
            file
        };
        let a = with_bounds(data_file(&base, "test/a.parquet", 1), 1, 10);
        let b = with_bounds(data_file(&base, "test/b.parquet", 1), 11, 20);
        let started = append_to(&base, vec![a.clone(), b.clone()]).await;
        let mut deletes = with_bounds(equality_delete_file(&base, "test/eq.parquet"), 15, 15);
        deletes.equality_ids = Some(vec![2]);
        let current = commit(
            &started,
            MergingIntent::builder()
                .operation(Operation::Delete)
                .added_delete_files(vec![deletes])
                .build(),
        )
        .await;
        let validator = validate_from(&current, &started);

        validator.validate_no_new_deletes_for(&[a]).await.unwrap();
        let err = validator
            .validate_no_new_deletes_for(&[b])
            .await
            .unwrap_err();
        assert_eq!(
            (err.kind(), err.message()),
            (
                ErrorKind::PreconditionFailed,
                "Cannot commit, found new delete for replaced data file: test/b.parquet"
            )
        );
    }

    #[tokio::test]
    async fn test_delete_file_keeps_the_partition_spec_of_its_manifest() {
        let base =
            Transaction::update_table_metadata(make_v2_minimal_table(), &[TableUpdate::AddSpec {
                spec: UnboundPartitionSpec::builder()
                    .with_spec_id(1)
                    .add_partition_field(
                        UnboundPartitionField::builder()
                            .source_ids(vec![2])
                            .name("y")
                            .transform(Transform::Identity)
                            .build()
                            .unwrap(),
                    )
                    .unwrap()
                    .build(),
            }])
            .unwrap();
        let a = data_file(&base, "test/a.parquet", 1);
        let started = append_to(&base, vec![a.clone()]).await;
        let mut other_spec = delete_file(&base, "test/other-spec-deletes.parquet");
        other_spec.partition_spec_id = 1;
        other_spec.partition = Struct::from_iter([Some(Literal::long(400))]);
        let current = commit(
            &started,
            MergingIntent::builder()
                .operation(Operation::Delete)
                .added_delete_files(vec![
                    delete_file(&base, "test/a-deletes.parquet"),
                    other_spec,
                ])
                .build(),
        )
        .await;

        let err = validate_from(&current, &started)
            .validate_no_new_position_deletes_for(&[a])
            .await
            .unwrap_err();
        assert_eq!(
            (err.kind(), err.message()),
            (
                ErrorKind::PreconditionFailed,
                "Cannot commit, found new position delete for replaced data file: test/a.parquet"
            )
        );
    }

    #[tokio::test]
    async fn test_delete_carried_over_by_a_manifest_rewrite_is_not_new() {
        let base = make_v2_minimal_table();
        let a = data_file(&base, "test/a.parquet", 1);
        let table = append_to(&base, vec![a.clone()]).await;
        let removed = delete_file(&base, "test/removed-deletes.parquet");
        let started = commit(
            &table,
            MergingIntent::builder()
                .operation(Operation::Delete)
                .added_delete_files(vec![
                    removed.clone(),
                    delete_file(&base, "test/kept-deletes.parquet"),
                ])
                .build(),
        )
        .await;
        // Rewrites the delete manifest: the kept delete file becomes `Existing`.
        let current = commit(
            &started,
            MergingIntent::builder()
                .operation(Operation::Delete)
                .removed_delete_files(vec![removed])
                .build(),
        )
        .await;

        validate_from(&current, &started)
            .validate_no_new_deletes_for(&[a])
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_replaced_deletion_vectors_are_indexed_per_snapshot() {
        let base = make_v3_minimal_table();
        let a = data_file(&base, "test/a.parquet", 1);
        let started = append_to(&base, vec![a.clone()]).await;
        let first_dv = deletion_vector(&base, "test/dv-1.puffin", "test/a.parquet", 4);
        let table = commit(
            &started,
            MergingIntent::builder()
                .operation(Operation::Delete)
                .added_delete_files(vec![first_dv.clone()])
                .build(),
        )
        .await;
        let current = commit(
            &table,
            MergingIntent::builder()
                .operation(Operation::Delete)
                .removed_delete_files(vec![first_dv])
                .added_delete_files(vec![deletion_vector(
                    &base,
                    "test/dv-2.puffin",
                    "test/a.parquet",
                    4,
                )])
                .build(),
        )
        .await;

        let err = validate_from(&current, &started)
            .validate_no_new_position_deletes_for(&[a])
            .await
            .unwrap_err();
        assert_eq!(
            (err.kind(), err.message()),
            (
                ErrorKind::PreconditionFailed,
                "Cannot commit, found new position delete for replaced data file: test/a.parquet"
            )
        );
    }

    #[tokio::test]
    async fn test_removed_data_file_is_missing_unless_delete_operations_are_skipped() {
        let base = make_v2_minimal_table();
        let a = data_file(&base, "test/a.parquet", 1);
        let started = append_to(&base, vec![
            a.clone(),
            data_file(&base, "test/b.parquet", 1),
        ])
        .await;
        let current = commit(
            &started,
            MergingIntent::builder()
                .operation(Operation::Delete)
                .removed_data_files(vec![a])
                .build(),
        )
        .await;
        let validator = validate_from(&current, &started);
        let required = paths(&["test/a.parquet", "test/b.parquet"]);

        let err = validator
            .validate_data_files_exist(&required, false)
            .await
            .unwrap_err();
        assert_eq!(
            (err.kind(), err.message()),
            (
                ErrorKind::PreconditionFailed,
                "Cannot commit, missing data files: test/a.parquet"
            )
        );

        validator
            .validate_data_files_exist(&required, true)
            .await
            .unwrap();
        validator
            .validate_data_files_exist(&paths(&["test/b.parquet"]), false)
            .await
            .unwrap();
    }

    #[rstest]
    #[tokio::test]
    async fn test_data_file_removed_by_an_overwrite_or_replace_is_missing(
        #[values(Operation::Overwrite, Operation::Replace)] operation: Operation,
        #[values(false, true)] skip_deletes: bool,
    ) {
        let base = make_v2_minimal_table();
        let a = data_file(&base, "test/a.parquet", 1);
        let started = append_to(&base, vec![a.clone()]).await;
        let current = commit(
            &started,
            MergingIntent::builder()
                .operation(Operation::Overwrite)
                .added_data_files(vec![data_file(&base, "test/a-rewritten.parquet", 1)])
                .removed_data_files(vec![a])
                .build(),
        )
        .await;
        let current = with_operation(&started, &current, operation);

        let err = validate_from(&current, &started)
            .validate_data_files_exist(&paths(&["test/a.parquet"]), skip_deletes)
            .await
            .unwrap_err();
        assert_eq!(
            (err.kind(), err.message()),
            (
                ErrorKind::PreconditionFailed,
                "Cannot commit, missing data files: test/a.parquet"
            )
        );
    }

    #[tokio::test]
    async fn test_deletion_vector_added_for_a_referenced_data_file_conflicts() {
        let base = make_v3_minimal_table();
        let started = append_to(&base, vec![
            data_file(&base, "test/a.parquet", 1),
            data_file(&base, "test/b.parquet", 1),
        ])
        .await;
        let current = commit(
            &started,
            MergingIntent::builder()
                .operation(Operation::Delete)
                .added_delete_files(vec![deletion_vector(
                    &base,
                    "test/dv.puffin",
                    "test/a.parquet",
                    4,
                )])
                .build(),
        )
        .await;
        let validator = validate_from(&current, &started);

        let err = validator
            .validate_no_new_dvs_for(&paths(&["test/a.parquet"]))
            .await
            .unwrap_err();
        assert_eq!(
            (err.kind(), err.message()),
            (
                ErrorKind::PreconditionFailed,
                "Found concurrently added DV for test/a.parquet: test/dv.puffin"
            )
        );

        validator
            .validate_no_new_dvs_for(&paths(&["test/b.parquet"]))
            .await
            .unwrap();
    }

    /// A manifest merge puts the deletion vectors that a commit adds, keeps
    /// and removes in one manifest. Only the added one is new.
    #[rstest]
    #[tokio::test]
    async fn test_only_added_deletion_vectors_of_a_merged_manifest_conflict(
        #[values(Operation::Overwrite, Operation::Replace)] operation: Operation,
    ) {
        let base = make_v3_minimal_table();
        let dv = |name: &str| {
            deletion_vector(
                &base,
                &format!("test/{name}.puffin"),
                &format!("test/{name}.parquet"),
                4,
            )
        };
        let table = append_to(&base, vec![
            data_file(&base, "test/added.parquet", 1),
            data_file(&base, "test/kept.parquet", 1),
            data_file(&base, "test/removed.parquet", 1),
        ])
        .await;
        let started = commit(
            &table,
            MergingIntent::builder()
                .operation(Operation::Delete)
                .added_delete_files(vec![dv("kept"), dv("removed")])
                .build(),
        )
        .await;

        let metadata = started.metadata();
        let started_id = metadata.current_snapshot_id().unwrap();
        let sequence_number = metadata.last_sequence_number();
        let snapshot_id = generate_snapshot_id(&started);
        let commit_uuid = Uuid::now_v7();
        let mut writer = new_manifest_writer(
            &started,
            manifest_path(&started, commit_uuid, 0).unwrap(),
            snapshot_id,
            ManifestContentType::Deletes,
            metadata.current_schema().clone(),
            metadata.default_partition_spec().clone(),
        )
        .unwrap();
        writer
            .add_file(dv("added"), metadata.next_sequence_number())
            .unwrap();
        writer
            .add_existing_file(
                dv("kept"),
                started_id,
                sequence_number,
                Some(sequence_number),
            )
            .unwrap();
        writer
            .add_delete_file(dv("removed"), sequence_number, Some(sequence_number))
            .unwrap();
        let updates = write_snapshot_commit(&started, SnapshotCommitInput {
            snapshot_id,
            manifest_list_path: manifest_list_path(&started, snapshot_id, 0, commit_uuid).unwrap(),
            operation: Operation::Overwrite,
            properties: HashMap::new(),
            added_files: &[dv("added")],
            removed_files: &[],
            removed_delete_files: &[dv("removed")],
            manifests: vec![writer.write_manifest_file().await.unwrap()],
            truncate_full_table: false,
        })
        .await
        .unwrap()
        .take_updates();
        let current = Transaction::update_table_metadata(started.clone(), &updates).unwrap();
        let current = with_operation(&started, &current, operation);
        let validator = validate_from(&current, &started);

        validator
            .validate_no_new_dvs_for(&paths(&["test/kept.parquet", "test/removed.parquet"]))
            .await
            .unwrap();
        let err = validator
            .validate_no_new_dvs_for(&paths(&["test/added.parquet"]))
            .await
            .unwrap_err();
        assert_eq!(
            (err.kind(), err.message()),
            (
                ErrorKind::PreconditionFailed,
                "Found concurrently added DV for test/added.parquet: test/added.puffin"
            )
        );
    }

    #[tokio::test]
    async fn test_path_scoped_position_delete_is_not_a_deletion_vector() {
        let base = make_v2_minimal_table();
        let started = append_to(&base, vec![data_file(&base, "test/a.parquet", 1)]).await;
        let mut deletes = delete_file(&base, "test/a-deletes.parquet");
        deletes.referenced_data_file = Some("test/a.parquet".to_string());
        let current = commit(
            &started,
            MergingIntent::builder()
                .operation(Operation::Delete)
                .added_delete_files(vec![deletes])
                .build(),
        )
        .await;

        validate_from(&current, &started)
            .validate_no_new_dvs_for(&paths(&["test/a.parquet"]))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_starting_snapshot_outside_the_history_fails() {
        let base = make_v2_minimal_table();
        let table = append_to(&base, vec![data_file(&base, "test/a.parquet", 1)]).await;
        let current_id = table.metadata().current_snapshot_id().unwrap();

        let err = CommitValidator::builder()
            .table(&table)
            .parent(table.metadata().current_snapshot())
            .starting_snapshot_id(Some(current_id + 1))
            .build()
            .validate_data_files_exist(&paths(&["test/a.parquet"]), false)
            .await
            .unwrap_err();
        assert_eq!(
            (err.kind(), err.message().to_string()),
            (
                ErrorKind::PreconditionFailed,
                format!(
                    "Cannot determine history between starting snapshot {} and the last known ancestor {current_id}",
                    current_id + 1
                )
            )
        );
    }

    #[tokio::test]
    async fn test_starting_snapshot_off_the_current_lineage_fails() {
        let base = make_v2_minimal_table();
        let started = append_to(&base, vec![data_file(&base, "test/a.parquet", 1)]).await;
        let sibling = append_to(&base, vec![data_file(&base, "test/b.parquet", 1)]).await;
        let current = with_snapshot(
            &started,
            sibling.metadata().current_snapshot().unwrap().clone(),
        );
        let started_id = started.metadata().current_snapshot_id().unwrap();
        let current_id = current.metadata().current_snapshot_id().unwrap();

        let err = validate_from(&current, &started)
            .validate_data_files_exist(&paths(&["test/a.parquet"]), false)
            .await
            .unwrap_err();
        assert_eq!(
            (err.kind(), err.message().to_string()),
            (
                ErrorKind::PreconditionFailed,
                format!(
                    "Cannot determine history between starting snapshot {started_id} and the last known ancestor {current_id}"
                )
            )
        );
    }

    #[tokio::test]
    async fn test_expired_starting_snapshot_checks_from_the_initial_sequence_number() {
        let base = make_v2_minimal_table();
        let a = data_file(&base, "test/a.parquet", 1);
        let started = append_to(&base, vec![a.clone()]).await;
        let current = commit(
            &started,
            MergingIntent::builder()
                .operation(Operation::Delete)
                .added_delete_files(vec![delete_file(&base, "test/a-deletes.parquet")])
                .build(),
        )
        .await;
        let expired =
            Transaction::update_table_metadata(current, &[TableUpdate::RemoveSnapshots {
                snapshot_ids: vec![started.metadata().current_snapshot_id().unwrap()],
            }])
            .unwrap();
        let validator = validate_from(&expired, &started);

        assert_eq!(
            validator.starting_sequence_number(),
            INITIAL_SEQUENCE_NUMBER
        );
        let err = validator
            .validate_no_new_deletes_for(&[a])
            .await
            .unwrap_err();
        assert_eq!(
            (err.kind(), err.message()),
            (
                ErrorKind::PreconditionFailed,
                "Cannot commit, found new delete for replaced data file: test/a.parquet"
            )
        );
    }

    #[tokio::test]
    async fn test_empty_input_passes_without_reading_the_history() {
        let base = make_v2_minimal_table();
        let table = append_to(&base, vec![data_file(&base, "test/a.parquet", 1)]).await;
        let current_id = table.metadata().current_snapshot_id().unwrap();
        let validator = CommitValidator::builder()
            .table(&table)
            .parent(table.metadata().current_snapshot())
            .starting_snapshot_id(Some(current_id + 1))
            .build();

        validator.validate_no_new_deletes_for(&[]).await.unwrap();
        validator
            .validate_data_files_exist(&HashSet::new(), false)
            .await
            .unwrap();
        validator
            .validate_no_new_dvs_for(&HashSet::new())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_table_without_snapshots_has_no_conflicts() {
        let table = make_v2_minimal_table();
        let a = data_file(&table, "test/a.parquet", 1);
        let required = paths(&["test/a.parquet"]);
        let validator = validate_from(&table, &table);

        validator.validate_no_new_deletes_for(&[a]).await.unwrap();
        validator
            .validate_data_files_exist(&required, false)
            .await
            .unwrap();
        validator.validate_no_new_dvs_for(&required).await.unwrap();
    }
}
