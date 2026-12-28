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

use async_trait::async_trait;
use uuid::Uuid;

use crate::error::{Result, invalid_data};
use crate::spec::{
    CREATED_MANIFESTS_COUNT, KEPT_MANIFESTS_COUNT, ManifestFile, Operation,
    PROCESSED_MANIFEST_ENTRY_COUNT, REPLACED_MANIFESTS_COUNT, UNASSIGNED_SEQUENCE_NUMBER,
    UNASSIGNED_SNAPSHOT_ID,
};
use crate::table::Table;
use crate::transaction::action::CommitStatus;
use crate::transaction::snapshot::{
    OwnedArtifacts, SnapshotCommitInput, generate_snapshot_id, manifest_list_path,
    write_snapshot_commit,
};
use crate::transaction::{ActionCommit, TransactionAction};

/// A transaction action that replaces manifests of the current snapshot with new
/// manifests that track the same live files.
///
/// This is the counterpart of `RewriteManifests` in Iceberg Java for callers that
/// write the replacement manifests themselves (`deleteManifest` / `addManifest`),
/// for example to compact many small manifests or to cluster entries by partition.
/// The files of the table do not change: the new snapshot has the `replace`
/// operation.
///
/// Replacement manifests must be written without a snapshot id
/// (`ManifestWriterBuilder::new(.., None, ..)`, or `new_from_encrypted` with an output
/// encrypted by `Table::encryption_manager` when the table has one) and contain only
/// existing entries (`ManifestWriter::add_existing_file`), so that every file keeps the
/// snapshot id and the sequence numbers it was added with. The commit assigns the new
/// snapshot's id and sequence number to them and lists them before the manifests that
/// are kept.
///
/// The commit fails if
/// - a manifest to delete is not in the current snapshot (for example because a
///   concurrent commit rewrote it),
/// - an added manifest has added or deleted entries, or already belongs to a snapshot,
/// - the added manifests do not track the same number of live files as the deleted
///   ones.
#[derive(Clone)]
pub struct RewriteManifestsAction {
    commit_uuid: Option<Uuid>,
    snapshot_properties: HashMap<String, String>,
    deleted_manifests: Vec<ManifestFile>,
    added_manifests: Vec<ManifestFile>,
}

impl RewriteManifestsAction {
    pub(crate) fn new() -> Self {
        Self {
            commit_uuid: None,
            snapshot_properties: HashMap::default(),
            deleted_manifests: vec![],
            added_manifests: vec![],
        }
    }

    /// Deletes a manifest of the current snapshot. Its live files must be tracked by
    /// the manifests added with [`RewriteManifestsAction::add_manifest`].
    pub fn delete_manifest(mut self, manifest: ManifestFile) -> Self {
        if !self
            .deleted_manifests
            .iter()
            .any(|m| m.manifest_path == manifest.manifest_path)
        {
            self.deleted_manifests.push(manifest);
        }
        self
    }

    /// Adds a manifest that replaces deleted ones.
    ///
    /// The manifest must have been written without a snapshot id and must contain
    /// only existing entries.
    pub fn add_manifest(mut self, manifest: ManifestFile) -> Self {
        self.added_manifests.push(manifest);
        self
    }

    /// Set commit UUID for the snapshot.
    pub fn set_commit_uuid(mut self, commit_uuid: Uuid) -> Self {
        self.commit_uuid = Some(commit_uuid);
        self
    }

    /// Set snapshot summary properties.
    pub fn set_snapshot_properties(mut self, snapshot_properties: HashMap<String, String>) -> Self {
        self.snapshot_properties = snapshot_properties;
        self
    }

    fn validate_added_manifests(&self) -> Result<()> {
        for manifest in &self.added_manifests {
            if manifest.has_added_files() {
                return Err(invalid_data!("Cannot add manifest with added files"));
            }
            if manifest.has_deleted_files() {
                return Err(invalid_data!("Cannot add manifest with deleted files"));
            }
            if manifest.added_snapshot_id != UNASSIGNED_SNAPSHOT_ID {
                return Err(invalid_data!("Snapshot id must be assigned during commit"));
            }
            if manifest.sequence_number != UNASSIGNED_SEQUENCE_NUMBER {
                return Err(invalid_data!("Sequence must be assigned during commit"));
            }
        }
        Ok(())
    }
}

/// Number of live files tracked by `manifests`, from their file counts.
fn active_files_count(manifests: &[ManifestFile]) -> Result<u64> {
    let mut count = 0;
    for manifest in manifests {
        let (Some(added), Some(existing)) =
            (manifest.added_files_count, manifest.existing_files_count)
        else {
            return Err(invalid_data!(
                "Missing file counts in {}",
                manifest.manifest_path
            ));
        };
        count += u64::from(added) + u64::from(existing);
    }
    Ok(count)
}

/// Retry-persistent state of one rewrite: the snapshot identity and the manifest
/// lists written so far.
pub(crate) struct RewriteManifestsState {
    commit_uuid: Uuid,
    snapshot_id: Option<i64>,
    attempt: u64,
    /// Manifest lists written by every attempt. The replacement manifests belong to
    /// the caller and are not part of it.
    owned_artifacts: OwnedArtifacts,
}

#[async_trait]
impl TransactionAction for RewriteManifestsAction {
    type State = RewriteManifestsState;

    fn new_state(&self) -> RewriteManifestsState {
        RewriteManifestsState {
            commit_uuid: self.commit_uuid.unwrap_or_else(Uuid::now_v7),
            snapshot_id: None,
            attempt: 0,
            owned_artifacts: OwnedArtifacts::default(),
        }
    }

    async fn commit(
        &self,
        state: &mut RewriteManifestsState,
        table: &Table,
    ) -> Result<ActionCommit> {
        self.validate_added_manifests()?;

        let Some(snapshot) = table.metadata().current_snapshot() else {
            return Err(invalid_data!(
                "Cannot rewrite manifests of a table without a current snapshot"
            ));
        };
        let manifest_list = table.manifest_list_reader(snapshot).load().await?;
        let current_manifests = manifest_list.entries();

        // Manifests to delete must still be in the current snapshot. This runs on
        // every attempt, so a concurrent commit that rewrote one of them fails the
        // rewrite instead of dropping its changes.
        let current_paths: HashSet<&str> = current_manifests
            .iter()
            .map(|m| m.manifest_path.as_str())
            .collect();
        if let Some(missing) = self
            .deleted_manifests
            .iter()
            .find(|m| !current_paths.contains(m.manifest_path.as_str()))
        {
            return Err(invalid_data!(
                "Deleted manifest {} could not be found in the latest snapshot {}",
                missing.manifest_path,
                snapshot.snapshot_id()
            ));
        }

        let created = active_files_count(&self.added_manifests)?;
        let replaced = active_files_count(&self.deleted_manifests)?;
        if created != replaced {
            return Err(invalid_data!(
                "Replaced and created manifests must have the same number of active files: {created} (new), {replaced} (old)"
            ));
        }

        let deleted_paths: HashSet<&str> = self
            .deleted_manifests
            .iter()
            .map(|m| m.manifest_path.as_str())
            .collect();
        let kept_manifests: Vec<ManifestFile> = current_manifests
            .iter()
            .filter(|m| !deleted_paths.contains(m.manifest_path.as_str()))
            .cloned()
            .collect();

        let snapshot_id = *state
            .snapshot_id
            .get_or_insert_with(|| generate_snapshot_id(table));

        let mut properties = self.snapshot_properties.clone();
        properties.insert(
            CREATED_MANIFESTS_COUNT.to_string(),
            self.added_manifests.len().to_string(),
        );
        properties.insert(
            KEPT_MANIFESTS_COUNT.to_string(),
            kept_manifests.len().to_string(),
        );
        properties.insert(
            REPLACED_MANIFESTS_COUNT.to_string(),
            self.deleted_manifests.len().to_string(),
        );
        // No entry is read by the commit itself: the manifests were written by the caller.
        properties.insert(PROCESSED_MANIFEST_ENTRY_COUNT.to_string(), "0".to_string());

        // New manifests come first, as in Java; the manifest list writer assigns the
        // sequence number of the new snapshot to them.
        let mut manifests: Vec<ManifestFile> = self
            .added_manifests
            .iter()
            .cloned()
            .map(|mut manifest| {
                manifest.added_snapshot_id = snapshot_id;
                manifest
            })
            .collect();
        manifests.extend(kept_manifests);

        let manifest_list_path =
            manifest_list_path(table, snapshot_id, state.attempt, state.commit_uuid)?;
        state.attempt += 1;
        state
            .owned_artifacts
            .record_manifest_list(manifest_list_path.clone(), &manifests);

        write_snapshot_commit(table, SnapshotCommitInput {
            snapshot_id,
            manifest_list_path,
            operation: Operation::Replace,
            properties,
            added_files: &[],
            removed_files: &[],
            removed_delete_files: &[],
            manifests,
            truncate_full_table: false,
        })
        .await
    }

    async fn cleanup(self, state: RewriteManifestsState, table: &Table, status: CommitStatus) {
        state
            .owned_artifacts
            .cleanup(table, state.snapshot_id, status)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::TableUpdate;
    use crate::spec::{
        DataFile, FormatVersion, ManifestStatus, ManifestWriterBuilder, SnapshotRef,
    };
    use crate::test_utils::{append_to, commit_with_fresh_state, data_file};
    use crate::transaction::Transaction;
    use crate::transaction::tests::{make_v2_minimal_table, make_v3_minimal_table};

    /// Appends every file in a snapshot of its own, so each gets its own manifest.
    async fn append_each(mut table: Table, files: Vec<DataFile>) -> Table {
        for file in files {
            table = append_to(&table, vec![file]).await;
        }
        table
    }

    async fn current_manifests(table: &Table) -> Vec<ManifestFile> {
        let snapshot = table.metadata().current_snapshot().unwrap();
        let manifest_list = table.manifest_list_reader(snapshot).load().await.unwrap();
        manifest_list.entries().to_vec()
    }

    /// Writes a manifest without a snapshot id that tracks the live files of
    /// `manifests` as existing entries.
    async fn write_replacement(
        table: &Table,
        manifests: &[ManifestFile],
        name: &str,
    ) -> ManifestFile {
        let metadata = table.metadata();
        let path = format!("{}/{name}", metadata.metadata_location().unwrap());
        let output = table.file_io().new_output(path).unwrap();
        let builder = ManifestWriterBuilder::new(
            output,
            None,
            metadata.current_schema().clone(),
            metadata.default_partition_spec().as_ref().clone(),
        );
        let mut writer = match metadata.format_version() {
            FormatVersion::V1 => builder.build_v1(),
            FormatVersion::V2 => builder.build_v2_data(),
            FormatVersion::V3 => builder.build_v3_data(),
        };
        for manifest_file in manifests {
            let manifest = table.manifest_reader().read(manifest_file).await.unwrap();
            for entry in manifest.entries().iter().filter(|e| e.is_alive()) {
                writer
                    .add_existing_file(
                        entry.data_file().clone(),
                        entry.snapshot_id().unwrap(),
                        entry.sequence_number().unwrap(),
                        entry.file_sequence_number,
                    )
                    .unwrap();
            }
        }
        writer.write_manifest_file().await.unwrap()
    }

    /// (path, snapshot id, data sequence number, file sequence number) of the live
    /// entries of `manifests`.
    async fn live_entries(
        table: &Table,
        manifests: &[ManifestFile],
    ) -> Vec<(String, i64, i64, Option<i64>)> {
        let mut entries = vec![];
        for manifest_file in manifests {
            let manifest = table.manifest_reader().read(manifest_file).await.unwrap();
            for entry in manifest.entries().iter().filter(|e| e.is_alive()) {
                entries.push((
                    entry.file_path().to_string(),
                    entry.snapshot_id().unwrap(),
                    entry.sequence_number().unwrap(),
                    entry.file_sequence_number,
                ));
            }
        }
        entries
    }

    fn added_snapshot(updates: &[TableUpdate]) -> SnapshotRef {
        match &updates[0] {
            TableUpdate::AddSnapshot { snapshot } => SnapshotRef::new(snapshot.clone()),
            _ => unreachable!(),
        }
    }

    #[tokio::test]
    async fn test_rewrite_manifests_replaces_manifests() {
        let table = make_v2_minimal_table();
        let files = (0..3)
            .map(|i| data_file(&table, &format!("test/{i}.parquet"), 1))
            .collect();
        let table = append_each(table, files).await;
        let manifests = current_manifests(&table).await;
        assert_eq!(manifests.len(), 3);
        let entries_before = live_entries(&table, &manifests).await;

        // Replace two of the three manifests with one.
        let replacement = write_replacement(&table, &manifests[..2], "replacement-m0.avro").await;
        assert_eq!(replacement.existing_files_count, Some(2));
        let action = Transaction::new(&table)
            .rewrite_manifests()
            .delete_manifest(manifests[0].clone())
            .delete_manifest(manifests[1].clone())
            // A manifest deleted twice is deleted once.
            .delete_manifest(manifests[1].clone())
            .add_manifest(replacement.clone());
        let mut commit = commit_with_fresh_state(action, &table).await.unwrap();
        let updates = commit.take_updates();
        let snapshot = added_snapshot(&updates);

        assert_eq!(snapshot.summary().operation, Operation::Replace);
        let summary = &snapshot.summary().additional_properties;
        assert_eq!(summary.get(CREATED_MANIFESTS_COUNT).unwrap(), "1");
        assert_eq!(summary.get(KEPT_MANIFESTS_COUNT).unwrap(), "1");
        assert_eq!(summary.get(REPLACED_MANIFESTS_COUNT).unwrap(), "2");
        assert_eq!(summary.get(PROCESSED_MANIFEST_ENTRY_COUNT).unwrap(), "0");
        // The files of the table do not change.
        assert_eq!(summary.get("total-data-files").unwrap(), "3");
        assert_eq!(summary.get("total-records").unwrap(), "3");
        assert!(!summary.contains_key("added-data-files"));
        assert!(!summary.contains_key("deleted-data-files"));

        let table = Transaction::update_table_metadata(table, &updates).unwrap();
        let rewritten = current_manifests(&table).await;
        // The new manifest comes first and belongs to the new snapshot.
        assert_eq!(rewritten.len(), 2);
        assert_eq!(rewritten[0].manifest_path, replacement.manifest_path);
        assert_eq!(rewritten[0].added_snapshot_id, snapshot.snapshot_id());
        assert_eq!(rewritten[0].sequence_number, snapshot.sequence_number());
        // Its minimum sequence number is the smallest of the files it tracks.
        let replaced_entries = live_entries(&table, &manifests[..2]).await;
        let min_sequence_number = replaced_entries.iter().map(|e| e.2).min().unwrap();
        assert!(min_sequence_number < snapshot.sequence_number());
        assert_eq!(rewritten[0].min_sequence_number, min_sequence_number);
        assert_eq!(rewritten[0].added_files_count, Some(0));
        assert_eq!(rewritten[0].existing_files_count, Some(2));
        assert_eq!(rewritten[0].deleted_files_count, Some(0));
        assert_eq!(rewritten[1], manifests[2]);

        // Every file keeps the snapshot id and sequence numbers it was added with.
        let manifest = table.manifest_reader().read(&rewritten[0]).await.unwrap();
        assert!(
            manifest
                .entries()
                .iter()
                .all(|e| e.status() == ManifestStatus::Existing)
        );
        assert_eq!(live_entries(&table, &rewritten).await, entries_before);
    }

    #[tokio::test]
    async fn test_rewrite_manifests_validates_manifests() {
        let table = make_v2_minimal_table();
        let files = (0..2)
            .map(|i| data_file(&table, &format!("test/{i}.parquet"), 1))
            .collect();
        let table = append_each(table, files).await;
        let manifests = current_manifests(&table).await;
        let replacement = write_replacement(&table, &manifests, "replacement-m0.avro").await;

        let commit_error = async |action: RewriteManifestsAction, table: &Table| {
            commit_with_fresh_state(action, table)
                .await
                .err()
                .expect("the commit should fail")
                .to_string()
        };
        let rewrite = || Transaction::new(&table).rewrite_manifests();

        // The replacement must track as many live files as the deleted manifests.
        let action = rewrite()
            .delete_manifest(manifests[0].clone())
            .add_manifest(replacement.clone());
        assert!(commit_error(action, &table).await.contains(
            "Replaced and created manifests must have the same number of active files: 2 (new), 1 (old)"
        ));

        // A manifest with added files cannot replace another.
        let action = rewrite()
            .delete_manifest(manifests[0].clone())
            .add_manifest(manifests[1].clone());
        assert!(
            commit_error(action, &table)
                .await
                .contains("Cannot add manifest with added files")
        );

        // A replacement that already belongs to a snapshot is rejected.
        let mut assigned = replacement.clone();
        assigned.added_snapshot_id = 1;
        let action = rewrite().add_manifest(assigned);
        assert!(
            commit_error(action, &table)
                .await
                .contains("Snapshot id must be assigned during commit")
        );

        // A replacement with deleted entries is rejected.
        let mut with_deletes = replacement.clone();
        with_deletes.deleted_files_count = Some(1);
        let action = rewrite().add_manifest(with_deletes);
        assert!(
            commit_error(action, &table)
                .await
                .contains("Cannot add manifest with deleted files")
        );

        // A replacement that already has a sequence number is rejected.
        let mut sequenced = replacement.clone();
        sequenced.sequence_number = 1;
        let action = rewrite().add_manifest(sequenced);
        assert!(
            commit_error(action, &table)
                .await
                .contains("Sequence must be assigned during commit")
        );

        // File counts are needed to compare the live files.
        let mut uncounted = replacement.clone();
        uncounted.existing_files_count = None;
        let action = rewrite()
            .delete_manifest(manifests[0].clone())
            .add_manifest(uncounted);
        assert!(commit_error(action, &table).await.contains(&format!(
            "Missing file counts in {}",
            replacement.manifest_path
        )));

        // Commit the rewrite, then try to delete the replaced manifests again: they
        // are not in the current snapshot anymore.
        let action = rewrite()
            .delete_manifest(manifests[0].clone())
            .delete_manifest(manifests[1].clone())
            .add_manifest(replacement.clone());
        let mut commit = commit_with_fresh_state(action, &table).await.unwrap();
        let rewritten =
            Transaction::update_table_metadata(table.clone(), &commit.take_updates()).unwrap();
        let stale = Transaction::new(&rewritten)
            .rewrite_manifests()
            .delete_manifest(manifests[0].clone());
        let snapshot_id = rewritten.metadata().current_snapshot_id().unwrap();
        assert!(commit_error(stale, &rewritten).await.contains(&format!(
            "Deleted manifest {} could not be found in the latest snapshot {snapshot_id}",
            manifests[0].manifest_path
        )));

        // A table without a snapshot has no manifests to rewrite.
        let empty = make_v2_minimal_table();
        let action = Transaction::new(&empty).rewrite_manifests();
        assert!(
            commit_error(action, &empty)
                .await
                .contains("Cannot rewrite manifests of a table without a current snapshot")
        );
    }

    #[tokio::test]
    async fn test_rewrite_manifests_keeps_row_lineage() {
        let table = make_v3_minimal_table();
        let files = vec![
            data_file(&table, "test/0.parquet", 10),
            data_file(&table, "test/1.parquet", 20),
        ];
        let table = append_each(table, files).await;
        assert_eq!(table.metadata().next_row_id(), 30);
        let manifests = current_manifests(&table).await;
        let first_row_ids = async |table: &Table, manifests: &[ManifestFile]| {
            let mut ids = vec![];
            for manifest_file in manifests {
                let manifest = table.manifest_reader().read(manifest_file).await.unwrap();
                for entry in manifest.entries() {
                    ids.push((
                        entry.file_path().to_string(),
                        entry.data_file().first_row_id(),
                    ));
                }
            }
            ids.sort();
            ids
        };
        let ids_before = first_row_ids(&table, &manifests).await;
        assert_eq!(ids_before, vec![
            ("test/0.parquet".to_string(), Some(0)),
            ("test/1.parquet".to_string(), Some(10)),
        ]);

        let replacement = write_replacement(&table, &manifests, "replacement-m0.avro").await;
        let action = Transaction::new(&table)
            .rewrite_manifests()
            .delete_manifest(manifests[0].clone())
            .delete_manifest(manifests[1].clone())
            .add_manifest(replacement);
        let mut commit = commit_with_fresh_state(action, &table).await.unwrap();
        let updates = commit.take_updates();
        let snapshot = added_snapshot(&updates);
        // The manifest list assigns a first row id to the new data manifest and counts
        // its existing rows, as in Java. The files keep the row ids they have.
        assert_eq!(snapshot.row_range(), Some((30, 30)));
        let table = Transaction::update_table_metadata(table, &updates).unwrap();
        assert_eq!(table.metadata().next_row_id(), 60);
        let rewritten = current_manifests(&table).await;
        assert_eq!(rewritten.len(), 1);
        assert_eq!(rewritten[0].first_row_id, Some(30));
        assert_eq!(first_row_ids(&table, &rewritten).await, ids_before);
    }

    #[tokio::test]
    async fn test_rewrite_manifests_retry_keeps_concurrently_appended_manifest() {
        let table = make_v2_minimal_table();
        let files = (0..2)
            .map(|i| data_file(&table, &format!("test/{i}.parquet"), 1))
            .collect();
        let s0 = append_each(table, files).await;
        let manifests = current_manifests(&s0).await;
        let replacement = write_replacement(&s0, &manifests[..1], "replacement-m0.avro").await;
        let action = Transaction::new(&s0)
            .rewrite_manifests()
            .delete_manifest(manifests[0].clone())
            .add_manifest(replacement.clone());
        let mut state = action.new_state();
        let mut first = action.commit(&mut state, &s0).await.unwrap();
        let first = added_snapshot(&first.take_updates());

        // A concurrent fast append commits first, so the rewrite retries on its snapshot.
        let s1 = append_to(&s0, vec![data_file(&s0, "test/b.parquet", 1)]).await;
        // The retry keeps every other manifest of that snapshot, in its order.
        let kept: Vec<ManifestFile> = current_manifests(&s1)
            .await
            .into_iter()
            .filter(|m| m.manifest_path != manifests[0].manifest_path)
            .collect();
        assert_eq!(kept.len(), 2);
        let mut retry = action.commit(&mut state, &s1).await.unwrap();
        let updates = retry.take_updates();
        let second = added_snapshot(&updates);
        assert_eq!(second.snapshot_id(), first.snapshot_id());
        assert_ne!(second.manifest_list(), first.manifest_list());

        let s2 = Transaction::update_table_metadata(s1, &updates).unwrap();
        let rewritten = current_manifests(&s2).await;
        assert_eq!(rewritten[0].manifest_path, replacement.manifest_path);
        assert_eq!(rewritten[1..], kept);
    }

    async fn existing(table: &Table, paths: &[&str]) -> Vec<bool> {
        let mut existing = vec![];
        for path in paths {
            existing.push(table.file_io().exists(path).await.unwrap());
        }
        existing
    }

    /// A table with one manifest, an action that replaces it, and the replacement.
    async fn rewrite_of_single_manifest() -> (Table, RewriteManifestsAction, ManifestFile) {
        let table = make_v2_minimal_table();
        let table = append_to(&table, vec![data_file(&table, "test/0.parquet", 1)]).await;
        let manifests = current_manifests(&table).await;
        let replacement = write_replacement(&table, &manifests, "replacement-m0.avro").await;
        let action = Transaction::new(&table)
            .rewrite_manifests()
            .delete_manifest(manifests[0].clone())
            .add_manifest(replacement.clone());
        (table, action, replacement)
    }

    #[tokio::test]
    async fn test_rewrite_manifests_cleanup_after_commit_deletes_uncommitted_manifest_list() {
        let (table, action, replacement) = rewrite_of_single_manifest().await;
        let mut state = action.new_state();
        let mut first = action.commit(&mut state, &table).await.unwrap();
        let first = added_snapshot(&first.take_updates());
        let mut retry = action.commit(&mut state, &table).await.unwrap();
        let updates = retry.take_updates();
        let second = added_snapshot(&updates);
        let committed = Transaction::update_table_metadata(table.clone(), &updates).unwrap();

        action
            .cleanup(state, &committed, CommitStatus::Committed)
            .await;

        assert_eq!(
            existing(&table, &[
                first.manifest_list(),
                second.manifest_list(),
                &replacement.manifest_path
            ])
            .await,
            vec![false, true, true]
        );
    }

    #[tokio::test]
    async fn test_rewrite_manifests_cleanup_after_failure_keeps_replacement_manifest() {
        let (table, action, replacement) = rewrite_of_single_manifest().await;
        let mut state = action.new_state();
        let mut attempt = action.commit(&mut state, &table).await.unwrap();
        let snapshot = added_snapshot(&attempt.take_updates());

        action.cleanup(state, &table, CommitStatus::Failed).await;

        assert_eq!(
            existing(&table, &[
                snapshot.manifest_list(),
                &replacement.manifest_path
            ])
            .await,
            vec![false, true]
        );
    }
}
