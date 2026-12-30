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
use crate::spec::{DataContentType, DataFile, Operation};
use crate::table::Table;
use crate::transaction::action::CommitStatus;
use crate::transaction::snapshot::merging::{MergingIntent, MergingSnapshotProducer};
use crate::transaction::snapshot::validate_files_not_live;
use crate::transaction::{ActionCommit, TransactionAction};
use crate::{Error, ErrorKind};

/// Adds data files and removes listed data files by path.
///
/// The operation is `Overwrite` when files are both added and removed, otherwise `Delete` or
/// `Append`. There is no row-filter mode, and files committed concurrently are not checked.
#[derive(Clone)]
pub struct OverwriteAction {
    check_duplicate: bool,
    commit_uuid: Option<Uuid>,
    snapshot_properties: HashMap<String, String>,
    added_data_files: Vec<DataFile>,
    added_paths: HashSet<String>,
    deleted_data_files: Vec<DataFile>,
}

impl OverwriteAction {
    pub(crate) fn new() -> Self {
        Self {
            check_duplicate: true,
            commit_uuid: None,
            snapshot_properties: HashMap::default(),
            added_data_files: vec![],
            added_paths: HashSet::new(),
            deleted_data_files: vec![],
        }
    }

    /// Set whether to reject added paths already live in the table (enabled by default).
    pub fn with_check_duplicate(mut self, v: bool) -> Self {
        self.check_duplicate = v;
        self
    }

    /// Add data files to the snapshot. Duplicate paths keep the first occurrence.
    pub fn add_data_files(mut self, data_files: impl IntoIterator<Item = DataFile>) -> Self {
        for data_file in data_files {
            if self.added_paths.insert(data_file.file_path.clone()) {
                self.added_data_files.push(data_file);
            }
        }
        self
    }

    /// Specify data files to be removed from the table in this overwrite.
    ///
    /// Files are matched by path against the current snapshot's live data files, and the
    /// summary counts the committed entries' metrics.
    ///
    /// # Errors
    ///
    /// The commit fails with [`crate::ErrorKind::DataInvalid`] for non-data files, for
    /// paths this overwrite also adds and for paths that are not live in the current snapshot.
    pub fn delete_data_files(mut self, data_files: impl IntoIterator<Item = DataFile>) -> Self {
        self.deleted_data_files.extend(data_files);
        self
    }

    /// Set commit UUID for the snapshot.
    ///
    /// The UUID names the metadata files this action writes, so it must be
    /// unique to one execution of one action. Two actions or transactions
    /// that reuse a UUID write to the same paths, and when one of them fails
    /// the cleanup of its files deletes the other's.
    pub fn set_commit_uuid(mut self, commit_uuid: Uuid) -> Self {
        self.commit_uuid = Some(commit_uuid);
        self
    }

    /// Set snapshot summary properties.
    pub fn set_snapshot_properties(mut self, snapshot_properties: HashMap<String, String>) -> Self {
        self.snapshot_properties = snapshot_properties;
        self
    }

    fn validate(&self) -> Result<()> {
        if self.added_data_files.is_empty() && self.deleted_data_files.is_empty() {
            return Err(Error::new(
                ErrorKind::PreconditionFailed,
                "No added or deleted data files found",
            ));
        }
        if let Some(data_file) = self
            .added_data_files
            .iter()
            .chain(&self.deleted_data_files)
            .find(|f| f.content_type() != DataContentType::Data)
        {
            return Err(invalid_data!(
                "Only data content type is allowed for overwrite, got {:?} for {}",
                data_file.content_type(),
                data_file.file_path()
            ));
        }
        if let Some(data_file) = self
            .deleted_data_files
            .iter()
            .find(|f| self.added_paths.contains(f.file_path()))
        {
            return Err(invalid_data!(
                "Cannot delete and add the same path in one overwrite: {}",
                data_file.file_path()
            ));
        }
        Ok(())
    }
}

#[async_trait]
impl TransactionAction for OverwriteAction {
    type State = MergingSnapshotProducer;

    fn new_state(&self) -> MergingSnapshotProducer {
        let operation = match (
            self.added_data_files.is_empty(),
            self.deleted_data_files.is_empty(),
        ) {
            (true, false) => Operation::Delete,
            (false, true) => Operation::Append,
            _ => Operation::Overwrite,
        };
        MergingSnapshotProducer::new(
            MergingIntent::builder()
                .commit_uuid(self.commit_uuid.unwrap_or_else(Uuid::now_v7))
                .operation(operation)
                .snapshot_properties(self.snapshot_properties.clone())
                .added_data_files(self.added_data_files.clone())
                .removed_data_files(self.deleted_data_files.clone())
                .fail_missing_delete_paths(true)
                .build(),
        )
    }

    async fn commit(
        &self,
        state: &mut MergingSnapshotProducer,
        table: &Table,
    ) -> Result<ActionCommit> {
        self.validate()?;
        if self.check_duplicate {
            validate_files_not_live(table, &self.added_data_files).await?;
        }
        state.apply(table).await
    }

    async fn cleanup(self, state: MergingSnapshotProducer, table: &Table, status: CommitStatus) {
        state.cleanup(table, status).await
    }
}

#[cfg(test)]
mod tests {
    use crate::memory::tests::new_memory_catalog;
    use crate::spec::{
        DataContentType, DataFile, ManifestContentType, ManifestList, ManifestStatus, Operation,
    };
    use crate::table::Table;
    use crate::test_utils::{append_to, commit_with_fresh_state, data_file};
    use crate::transaction::snapshot::merging::{MergingIntent, MergingSnapshotProducer};
    use crate::transaction::tests::{make_v2_minimal_table, make_v3_minimal_table_in_catalog};
    use crate::transaction::{ApplyTransactionAction, Transaction};
    use crate::{Catalog, ErrorKind};

    async fn current_manifest_entries(table: &Table) -> Vec<(ManifestStatus, String)> {
        let snapshot = table.metadata().current_snapshot().unwrap();
        let manifest_list = table.manifest_list_reader(snapshot).load().await.unwrap();

        let mut entries = vec![];
        for manifest_file in manifest_list.entries() {
            let manifest = table.manifest_reader().read(manifest_file).await.unwrap();
            for entry in manifest.entries() {
                entries.push((entry.status(), entry.file_path().to_string()));
            }
        }
        entries.sort_by(|a, b| a.1.cmp(&b.1));
        entries
    }

    async fn append(catalog: &impl Catalog, table: &Table, files: Vec<DataFile>) -> Table {
        let tx = Transaction::new(table);
        let action = tx.fast_append().add_data_files(files);
        action.apply(tx).unwrap().commit(catalog).await.unwrap()
    }

    #[tokio::test]
    async fn test_partial_overwrite_then_delete() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        let file_a = data_file(&table, "test/a.parquet", 1);
        let file_b = data_file(&table, "test/b.parquet", 1);
        let table = append(&catalog, &table, vec![file_a.clone(), file_b.clone()]).await;

        let tx = Transaction::new(&table);
        let action = tx
            .overwrite()
            .add_data_files(vec![data_file(&table, "test/c.parquet", 1)])
            .delete_data_files(vec![file_a]);
        let table = action.apply(tx).unwrap().commit(&catalog).await.unwrap();

        let snapshot = table.metadata().current_snapshot().unwrap();
        assert_eq!(snapshot.summary().operation, Operation::Overwrite);
        let summary = &snapshot.summary().additional_properties;
        assert_eq!(summary["added-data-files"], "1");
        assert_eq!(summary["deleted-data-files"], "1");
        assert_eq!(summary["deleted-records"], "1");
        assert_eq!(summary["total-data-files"], "2");
        assert_eq!(summary["total-records"], "2");
        assert_eq!(current_manifest_entries(&table).await, [
            (ManifestStatus::Deleted, "test/a.parquet".to_string()),
            (ManifestStatus::Existing, "test/b.parquet".to_string()),
            (ManifestStatus::Added, "test/c.parquet".to_string()),
        ]);

        let tx = Transaction::new(&table);
        let action = tx.overwrite().delete_data_files(vec![file_b]);
        let table = action.apply(tx).unwrap().commit(&catalog).await.unwrap();
        let snapshot = table.metadata().current_snapshot().unwrap();
        assert_eq!(snapshot.summary().operation, Operation::Delete);
        assert_eq!(
            snapshot.summary().additional_properties["total-data-files"],
            "1"
        );

        let tx = Transaction::new(&table);
        let action = tx
            .overwrite()
            .add_data_files(vec![data_file(&table, "test/d.parquet", 1)]);
        let table = action.apply(tx).unwrap().commit(&catalog).await.unwrap();
        let snapshot = table.metadata().current_snapshot().unwrap();
        assert_eq!(snapshot.summary().operation, Operation::Append);
    }

    #[tokio::test]
    async fn test_empty_overwrite_action() {
        let table = make_v2_minimal_table();
        let action = Transaction::new(&table).overwrite();
        let err = commit_with_fresh_state(action, &table).await.err().unwrap();
        assert_eq!(err.kind(), ErrorKind::PreconditionFailed);
    }

    #[tokio::test]
    async fn test_overwrite_rejects_deleting_a_file_the_table_does_not_have() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        let file_a = data_file(&table, "test/a.parquet", 1);
        let table = append(&catalog, &table, vec![file_a.clone()]).await;

        let action = Transaction::new(&table).overwrite().delete_data_files(vec![
            file_a,
            data_file(&table, "test/never-committed.parquet", 1),
        ]);
        let err = commit_with_fresh_state(action, &table).await.err().unwrap();
        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert!(
            err.message().contains("test/never-committed.parquet"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn test_overwrite_rejects_readding_a_live_path() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        let file = data_file(&table, "test/a.parquet", 1);
        let table = append(&catalog, &table, vec![file.clone()]).await;

        let add = Transaction::new(&table)
            .overwrite()
            .add_data_files([file.clone()]);
        let delete_and_add = add
            .clone()
            .with_check_duplicate(false)
            .delete_data_files([file]);
        for action in [add, delete_and_add] {
            let err = commit_with_fresh_state(action, &table).await.err().unwrap();
            assert_eq!(err.kind(), ErrorKind::DataInvalid);
            assert!(err.message().contains("test/a.parquet"), "{err}");
        }
    }

    #[tokio::test]
    async fn test_overwrite_deletes_every_live_copy_of_a_path() {
        let catalog = new_memory_catalog().await;
        let mut table = make_v3_minimal_table_in_catalog(&catalog).await;
        let file_a = data_file(&table, "test/a.parquet", 1);
        for _ in 0..2 {
            let tx = Transaction::new(&table);
            let action = tx
                .fast_append()
                .with_check_duplicate(false)
                .add_data_files(vec![file_a.clone()]);
            table = action.apply(tx).unwrap().commit(&catalog).await.unwrap();
        }

        let tx = Transaction::new(&table);
        let action = tx.overwrite().delete_data_files(vec![file_a]);
        let table = action.apply(tx).unwrap().commit(&catalog).await.unwrap();

        let summary = table.metadata().current_snapshot().unwrap().summary();
        assert_eq!(summary.additional_properties["deleted-data-files"], "2");
        assert_eq!(summary.additional_properties["total-data-files"], "0");
        assert_eq!(current_manifest_entries(&table).await, [
            (ManifestStatus::Deleted, "test/a.parquet".to_string()),
            (ManifestStatus::Deleted, "test/a.parquet".to_string()),
        ]);
    }

    #[tokio::test]
    async fn test_overwrite_rejects_non_data_deletions() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        for content in [
            DataContentType::PositionDeletes,
            DataContentType::EqualityDeletes,
        ] {
            let file = DataFile {
                content,
                ..data_file(&table, "test/deletes.parquet", 1)
            };
            let action = Transaction::new(&table)
                .overwrite()
                .delete_data_files(vec![file]);
            let err = commit_with_fresh_state(action, &table).await.err().unwrap();
            assert_eq!(err.kind(), ErrorKind::DataInvalid);
            assert!(err.message().contains("Only data content type is allowed"));
        }
    }

    #[tokio::test]
    async fn test_overwrite_preserves_delete_manifests_and_rejects_their_paths() {
        let base = make_v2_minimal_table();
        let table = append_to(&base, vec![data_file(&base, "test/a.parquet", 1)]).await;
        let deletes = DataFile {
            content: DataContentType::PositionDeletes,
            ..data_file(&table, "test/deletes.parquet", 1)
        };
        let mut producer = MergingSnapshotProducer::new(
            MergingIntent::builder()
                .operation(Operation::Overwrite)
                .added_delete_files(vec![deletes])
                .build(),
        );
        let updates = producer.apply(&table).await.unwrap().take_updates();
        let table = Transaction::update_table_metadata(table, &updates).unwrap();

        let action = Transaction::new(&table)
            .overwrite()
            .delete_data_files([data_file(&table, "test/deletes.parquet", 1)]);
        let err = commit_with_fresh_state(action, &table).await.err().unwrap();
        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert!(err.message().contains("test/deletes.parquet"), "{err}");

        let delete_manifest = |list: &ManifestList| {
            list.entries()
                .iter()
                .find(|m| m.content == ManifestContentType::Deletes)
                .unwrap()
                .clone()
        };
        let snapshot = table.metadata().current_snapshot().unwrap();
        let original = delete_manifest(&table.manifest_list_reader(snapshot).load().await.unwrap());
        let action = Transaction::new(&table)
            .overwrite()
            .delete_data_files([data_file(&table, "test/a.parquet", 1)]);
        let updates = commit_with_fresh_state(action, &table)
            .await
            .unwrap()
            .take_updates();
        let table = Transaction::update_table_metadata(table, &updates).unwrap();
        let snapshot = table.metadata().current_snapshot().unwrap();
        let preserved =
            delete_manifest(&table.manifest_list_reader(snapshot).load().await.unwrap());
        assert_eq!(preserved, original);
    }
}
