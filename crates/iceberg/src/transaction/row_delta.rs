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
use crate::spec::{DataContentType, DataFile, DataFileFormat, Operation};
use crate::table::Table;
use crate::transaction::action::CommitStatus;
use crate::transaction::snapshot::manifest_filter::RemovedFileIdentity;
use crate::transaction::snapshot::merging::{MergingIntent, MergingSnapshotProducer};
use crate::transaction::snapshot::visit_live_files;
use crate::transaction::{ActionCommit, TransactionAction};
use crate::{Error, ErrorKind};

/// Commits row-level changes in one snapshot.
///
/// For copy-on-write (CoW), remove the original data files and add their replacements
/// from a [`CowRewriteResult`](crate::cow_rewrite::CowRewriteResult).
/// For merge-on-read (MoR), add delete files and optionally new data files.
/// The caller writes the files before committing the delta.
#[derive(Clone)]
pub struct RowDeltaAction {
    added_data_files: Vec<DataFile>,
    removed_data_files: Vec<DataFile>,
    added_delete_files: Vec<DataFile>,
    removed_delete_files: Vec<DataFile>,
    commit_uuid: Option<Uuid>,
    snapshot_properties: HashMap<String, String>,
    starting_snapshot_id: Option<i64>,
}

impl RowDeltaAction {
    pub(crate) fn new() -> Self {
        Self {
            added_data_files: vec![],
            removed_data_files: vec![],
            added_delete_files: vec![],
            removed_delete_files: vec![],
            commit_uuid: None,
            snapshot_properties: HashMap::new(),
            starting_snapshot_id: None,
        }
    }

    /// Add new or rewritten data files. Added paths must be unique and not already live.
    pub fn add_data_files(mut self, data_files: impl IntoIterator<Item = DataFile>) -> Self {
        self.added_data_files.extend(data_files);
        self
    }

    /// Remove data files by path. Each file must be live in the current snapshot.
    pub fn remove_data_files(mut self, data_files: impl IntoIterator<Item = DataFile>) -> Self {
        self.removed_data_files.extend(data_files);
        self
    }

    /// Add equality deletes, v2 position deletes, or v3 deletion vectors.
    /// Each file must have a new path. Vectors may share a new Puffin file.
    /// Replacing a deletion vector requires removing the old vector in the same delta.
    pub fn add_delete_files(mut self, delete_files: impl IntoIterator<Item = DataFile>) -> Self {
        self.added_delete_files.extend(delete_files);
        self
    }

    /// Remove live delete files. Deletion vectors are identified by Puffin path and blob range.
    pub fn remove_delete_files(mut self, delete_files: impl IntoIterator<Item = DataFile>) -> Self {
        self.removed_delete_files.extend(delete_files);
        self
    }

    /// Set the UUID used to name metadata files. It must be unique to this execution.
    pub fn set_commit_uuid(mut self, commit_uuid: Uuid) -> Self {
        self.commit_uuid = Some(commit_uuid);
        self
    }

    /// Attach custom properties to the snapshot summary.
    pub fn set_snapshot_properties(mut self, snapshot_properties: HashMap<String, String>) -> Self {
        self.snapshot_properties = snapshot_properties;
        self
    }

    /// Require this exact snapshot to remain current on every commit attempt.
    /// Use this when the changes depend on the rows read from a particular snapshot.
    pub fn validate_from_snapshot(mut self, snapshot_id: i64) -> Self {
        self.starting_snapshot_id = Some(snapshot_id);
        self
    }

    fn operation(&self) -> Operation {
        if !self.added_data_files.is_empty()
            && self.added_delete_files.is_empty()
            && self.removed_data_files.is_empty()
            && self.removed_delete_files.is_empty()
        {
            Operation::Append
        } else if !self.added_delete_files.is_empty() && self.added_data_files.is_empty() {
            Operation::Delete
        } else {
            Operation::Overwrite
        }
    }

    fn validate(&self, table: &Table) -> Result<()> {
        if let Some(expected) = self.starting_snapshot_id
            && table.metadata().current_snapshot_id() != Some(expected)
        {
            return Err(invalid_data!(
                "Cannot commit row delta from stale snapshot {expected}, current snapshot: {:?}",
                table.metadata().current_snapshot_id()
            ));
        }

        if self.added_data_files.is_empty()
            && self.removed_data_files.is_empty()
            && self.added_delete_files.is_empty()
            && self.removed_delete_files.is_empty()
        {
            return Err(Error::new(
                ErrorKind::PreconditionFailed,
                "A row delta must add or remove files",
            ));
        }

        for file in self.added_data_files.iter().chain(&self.removed_data_files) {
            if file.content_type() != DataContentType::Data {
                return Err(invalid_data!("Expected a data file: {}", file.file_path()));
            }
        }
        for file in self
            .added_delete_files
            .iter()
            .chain(&self.removed_delete_files)
        {
            if file.content_type() == DataContentType::Data {
                return Err(invalid_data!(
                    "Expected a delete file: {}",
                    file.file_path()
                ));
            }
        }
        Ok(())
    }

    /// Checks delete metadata and collects the data paths that need a vector conflict check.
    fn validate_added_deletes(&self) -> Result<HashMap<&str, Option<&DataFile>>> {
        let mut targets = HashMap::new();
        let mut blobs = HashSet::new();
        for file in &self.added_delete_files {
            let path = file.file_path();
            if file.content_type() == DataContentType::EqualityDeletes
                && file.equality_ids.as_ref().is_none_or(Vec::is_empty)
            {
                return Err(invalid_data!("Missing equality field IDs for {path}"));
            }
            if file.file_format() != DataFileFormat::Puffin {
                if file.content_offset().is_some() || file.content_size_in_bytes().is_some() {
                    return Err(invalid_data!("Unexpected blob range on delete file {path}"));
                }
                continue;
            }
            let (DataContentType::PositionDeletes, Some(target), Some(offset @ 0..), Some(1..)) = (
                file.content_type(),
                file.referenced_data_file.as_deref(),
                file.content_offset(),
                file.content_size_in_bytes(),
            ) else {
                return Err(invalid_data!("Invalid deletion vector: {path}"));
            };
            // Multiple vectors may share a Puffin file, but not a blob or a target.
            if !blobs.insert((path, offset)) || targets.insert(target, Some(file)).is_some() {
                return Err(invalid_data!(
                    "Duplicate deletion vector for {target} in {path}"
                ));
            }
        }
        Ok(targets)
    }

    async fn validate_additions(&self, table: &Table) -> Result<()> {
        let mut paths = HashMap::new();
        for file in self.added_data_files.iter().chain(&self.added_delete_files) {
            let path = file.file_path();
            if file.content_type() == DataContentType::Data
                && file.file_format() == DataFileFormat::Puffin
            {
                return Err(invalid_data!("Cannot add Puffin data file {path}"));
            }
            if let Some(previous) = paths.insert(path, file.file_format())
                && (previous != DataFileFormat::Puffin || previous != file.file_format())
            {
                return Err(invalid_data!("Duplicate file in row delta: {path}"));
            }
        }
        if paths.is_empty() {
            return Ok(());
        }

        let mut dv_targets = self.validate_added_deletes()?;
        for file in &self.added_data_files {
            validate_dv_target(table, file, &mut dv_targets)?;
        }
        for file in &self.removed_data_files {
            if dv_targets.contains_key(file.file_path()) {
                return Err(invalid_data!(
                    "Cannot add a deletion vector for removed data file {}",
                    file.file_path()
                ));
            }
        }
        let removed: HashSet<_> = self
            .removed_delete_files
            .iter()
            .filter(|file| file.file_format() == DataFileFormat::Puffin)
            .map(RemovedFileIdentity::try_of)
            .collect::<Result<_>>()?;

        visit_live_files(table, |file| {
            if paths.contains_key(file.file_path()) {
                return Err(invalid_data!(
                    "Cannot add a live file: {}",
                    file.file_path()
                ));
            }
            if file.content_type() == DataContentType::Data {
                validate_dv_target(table, file, &mut dv_targets)?;
            } else if file.file_format() == DataFileFormat::Puffin
                && let Some(target) = file.referenced_data_file.as_deref()
                && dv_targets.contains_key(target)
                && !removed.contains(&RemovedFileIdentity::try_of(file)?)
            {
                return Err(invalid_data!(
                    "A deletion vector already exists for {target}"
                ));
            }
            Ok(())
        })
        .await?;
        if let Some(target) = dv_targets
            .iter()
            .filter(|(_, dv)| dv.is_some())
            .map(|(path, _)| path)
            .min()
        {
            return Err(invalid_data!(
                "Missing data file for deletion vector: {target}"
            ));
        }
        Ok(())
    }
}

fn validate_dv_target(
    table: &Table,
    data: &DataFile,
    targets: &mut HashMap<&str, Option<&DataFile>>,
) -> Result<()> {
    // Keep matched paths for conflict checks even if the delete manifest arrives last.
    let Some(vector) = targets.get_mut(data.file_path()).and_then(Option::take) else {
        return Ok(());
    };
    if data.partition_spec_id == vector.partition_spec_id {
        if data.partition() == vector.partition() {
            return Ok(());
        }
        // An older manifest may store the partition value before type promotion.
        let metadata = table.metadata();
        if let Some(spec) = metadata.partition_spec_by_id(data.partition_spec_id)
            && spec.resolve(metadata.current_schema(), data.partition().clone())?
                == *vector.partition()
        {
            return Ok(());
        }
    }
    Err(invalid_data!(
        "Deletion vector {} must match the partition and spec of data file {}",
        vector.file_path(),
        data.file_path()
    ))
}

#[async_trait]
impl TransactionAction for RowDeltaAction {
    type State = MergingSnapshotProducer;

    fn new_state(&self) -> Self::State {
        MergingSnapshotProducer::new(
            MergingIntent::builder()
                .commit_uuid(self.commit_uuid.unwrap_or_else(Uuid::now_v7))
                .operation(self.operation())
                .snapshot_properties(self.snapshot_properties.clone())
                .added_data_files(self.added_data_files.clone())
                .removed_data_files(self.removed_data_files.clone())
                .added_delete_files(self.added_delete_files.clone())
                .removed_delete_files(self.removed_delete_files.clone())
                .fail_missing_delete_paths(true)
                .build(),
        )
    }

    async fn commit(&self, state: &mut Self::State, table: &Table) -> Result<ActionCommit> {
        self.validate(table)?;
        self.validate_additions(table).await?;
        state.apply(table).await
    }

    async fn cleanup(self, state: Self::State, table: &Table, status: CommitStatus) {
        state.cleanup(table, status).await
    }
}

#[cfg(test)]
mod tests {
    use futures::TryStreamExt;

    use super::*;
    use crate::memory::tests::new_memory_catalog;
    use crate::spec::{Literal, Struct};
    use crate::test_utils::{
        append_to, commit_with_fresh_state, data_file, delete_file, deletion_vector,
        equality_delete_file,
    };
    use crate::transaction::tests::{
        make_v2_minimal_table, make_v3_minimal_table, make_v3_minimal_table_in_catalog,
    };
    use crate::transaction::{ApplyTransactionAction, Transaction};

    async fn commit(table: &Table, delta: RowDeltaAction) -> Table {
        let updates = commit_with_fresh_state(delta, table)
            .await
            .unwrap()
            .take_updates();
        Transaction::update_table_metadata(table.clone(), &updates).unwrap()
    }

    async fn scan(table: &Table) -> Vec<(String, Vec<String>)> {
        let mut tasks: Vec<_> = table
            .scan()
            .build()
            .unwrap()
            .plan_files()
            .await
            .unwrap()
            .map_ok(|task| {
                let deletes = task
                    .deletes()
                    .iter()
                    .map(|d| d.file_path().to_owned())
                    .collect();
                (task.data_file_path().to_owned(), deletes)
            })
            .try_collect()
            .await
            .unwrap();
        tasks.sort_unstable();
        tasks
    }

    #[tokio::test]
    async fn test_cannot_reuse_live_path_in_a_rewrite() {
        let table = make_v2_minimal_table();
        let file = data_file(&table, "a.parquet", 2);
        let table = append_to(&table, vec![file.clone()]).await;
        let delta = Transaction::new(&table)
            .row_delta()
            .remove_data_files([file])
            .add_data_files([data_file(&table, "a.parquet", 1)]);
        let err = commit_with_fresh_state(delta, &table).await.err().unwrap();
        assert_eq!(err.kind(), ErrorKind::DataInvalid);
    }

    #[tokio::test]
    async fn test_cow_repeated_rewrite_keeps_deleted_files_out_of_scans() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        let a = data_file(&table, "a.parquet", 2);
        let b = data_file(&table, "b.parquet", 3);
        let c = data_file(&table, "c.parquet", 4);
        let tx = Transaction::new(&table);
        let delta = tx.row_delta().add_data_files([a.clone(), b.clone(), c]);
        let table = delta.apply(tx).unwrap().commit(&catalog).await.unwrap();
        let base = table.metadata().current_snapshot().unwrap();
        assert_eq!(base.summary().operation, Operation::Append);

        let tx = Transaction::new(&table);
        let delta = tx
            .row_delta()
            .validate_from_snapshot(base.snapshot_id())
            .remove_data_files([a])
            .add_data_files([data_file(&table, "replacement.parquet", 1)])
            .set_snapshot_properties(HashMap::from([("job".into(), "update".into())]));
        let table = delta.apply(tx).unwrap().commit(&catalog).await.unwrap();
        let summary = table.metadata().current_snapshot().unwrap().summary();
        assert_eq!(summary.operation, Operation::Overwrite);
        assert_eq!(summary.additional_properties["job"], "update");
        assert_eq!(summary.additional_properties["deleted-records"], "2");
        assert_eq!(summary.additional_properties["total-records"], "8");

        // The second rewrite reads the manifest that recorded a's deletion.
        let tx = Transaction::new(&table);
        let delta = tx.row_delta().remove_data_files([b]);
        let table = delta.apply(tx).unwrap().commit(&catalog).await.unwrap();
        assert_eq!(scan(&table).await, [
            ("c.parquet".into(), vec![]),
            ("replacement.parquet".into(), vec![]),
        ]);
    }

    #[tokio::test]
    async fn test_equality_delete_applies_only_to_older_rows() {
        let table = make_v2_minimal_table();
        let table = append_to(&table, vec![data_file(&table, "a.parquet", 2)]).await;
        let delete = equality_delete_file(&table, "eq.parquet");
        let delta = Transaction::new(&table)
            .row_delta()
            .add_delete_files([delete])
            .add_data_files([data_file(&table, "b.parquet", 1)]);
        let table = commit(&table, delta).await;
        let summary = table.metadata().current_snapshot().unwrap().summary();
        assert_eq!(summary.operation, Operation::Overwrite);
        assert_eq!(summary.additional_properties["added-equality-deletes"], "1");
        assert_eq!(scan(&table).await, [
            ("a.parquet".into(), vec!["eq.parquet".into()]),
            ("b.parquet".into(), vec![]),
        ]);
    }

    #[tokio::test]
    async fn test_add_and_remove_position_delete() {
        let table = make_v2_minimal_table();
        let table = append_to(&table, vec![data_file(&table, "a.parquet", 2)]).await;
        let delete = delete_file(&table, "pos.parquet");
        let delta = Transaction::new(&table)
            .row_delta()
            .add_delete_files([delete.clone()]);
        let table = commit(&table, delta).await;
        let summary = table.metadata().current_snapshot().unwrap().summary();
        assert_eq!(summary.operation, Operation::Delete);
        assert_eq!(summary.additional_properties["added-position-deletes"], "1");
        let expected = [("a.parquet".into(), vec!["pos.parquet".into()])];
        assert_eq!(scan(&table).await, expected);

        let delta = Transaction::new(&table)
            .row_delta()
            .remove_delete_files([delete])
            .add_data_files([data_file(&table, "b.parquet", 1)]);
        let table = commit(&table, delta).await;
        let summary = table.metadata().current_snapshot().unwrap().summary();
        assert_eq!(summary.operation, Operation::Overwrite);
        assert_eq!(scan(&table).await, [
            ("a.parquet".into(), vec![]),
            ("b.parquet".into(), vec![]),
        ]);
    }

    #[tokio::test]
    async fn test_deletion_vector_must_match_data_partition() {
        let table = make_v3_minimal_table();
        let table = append_to(&table, vec![data_file(&table, "a.parquet", 2)]).await;
        let mut vector = deletion_vector(&table, "dv.puffin", "a.parquet", 4);
        vector.partition = Struct::from_iter([Some(Literal::long(301))]);
        let delta = Transaction::new(&table)
            .row_delta()
            .add_delete_files([vector]);
        let err = commit_with_fresh_state(delta, &table).await.err().unwrap();
        assert_eq!(err.kind(), ErrorKind::DataInvalid);
    }

    #[tokio::test]
    async fn test_replacing_one_vector_in_a_shared_puffin_file() {
        let table = make_v3_minimal_table();
        let a = deletion_vector(&table, "shared.puffin", "a.parquet", 4);
        let b = deletion_vector(&table, "shared.puffin", "b.parquet", 14);
        let replacement = deletion_vector(&table, "new.puffin", "a.parquet", 4);
        let delta = Transaction::new(&table)
            .row_delta()
            .add_data_files([
                data_file(&table, "a.parquet", 2),
                data_file(&table, "b.parquet", 2),
            ])
            .add_delete_files([a.clone(), b]);
        let table = commit(&table, delta).await;

        let delta = Transaction::new(&table)
            .row_delta()
            .add_delete_files([replacement]);
        let err = commit_with_fresh_state(delta.clone(), &table)
            .await
            .err()
            .unwrap();
        assert_eq!(err.kind(), ErrorKind::DataInvalid);

        let table = commit(&table, delta.remove_delete_files([a])).await;
        assert_eq!(scan(&table).await, [
            ("a.parquet".into(), vec!["new.puffin".into()]),
            ("b.parquet".into(), vec!["shared.puffin".into()]),
        ]);
    }

    #[tokio::test]
    async fn test_stale_snapshot_on_retry() {
        let table = make_v2_minimal_table();
        let table = append_to(&table, vec![data_file(&table, "a.parquet", 2)]).await;
        let delta = Transaction::new(&table)
            .row_delta()
            .validate_from_snapshot(table.metadata().current_snapshot_id().unwrap())
            .add_data_files([data_file(&table, "b.parquet", 1)]);
        let mut state = delta.new_state();
        delta.commit(&mut state, &table).await.unwrap();
        let rebased = append_to(&table, vec![data_file(&table, "other.parquet", 1)]).await;
        let err = delta.commit(&mut state, &rebased).await.err().unwrap();
        assert_eq!(err.kind(), ErrorKind::DataInvalid);
    }

    #[tokio::test]
    async fn test_cow_cannot_replace_a_missing_file() {
        let table = make_v2_minimal_table();
        let delta = Transaction::new(&table)
            .row_delta()
            .remove_data_files([data_file(&table, "missing.parquet", 2)])
            .add_data_files([data_file(&table, "replacement.parquet", 1)]);
        let err = commit_with_fresh_state(delta, &table).await.err().unwrap();
        assert_eq!(err.kind(), ErrorKind::DataInvalid);
    }

    #[tokio::test]
    async fn test_reject_data_in_delete_manifest() {
        let table = make_v2_minimal_table();
        let delta = Transaction::new(&table)
            .row_delta()
            .add_delete_files([data_file(&table, "a.parquet", 1)]);
        let err = commit_with_fresh_state(delta, &table).await.err().unwrap();
        assert_eq!(err.kind(), ErrorKind::DataInvalid);
    }
}
