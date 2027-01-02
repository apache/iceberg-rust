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

//! Persistent producer for snapshot actions that add and remove data and
//! delete files.

use std::collections::HashMap;

use typed_builder::TypedBuilder;
use uuid::Uuid;

use super::manifest_filter::ManifestFilterManager;
use super::{
    AddedManifests, AttemptContext, OwnedArtifacts, SnapshotCommitInput, current_manifests,
    generate_snapshot_id, manifest_list_path, validated_added_files, write_added_manifest,
    write_snapshot_commit,
};
use crate::error::{Result, invalid_data};
use crate::spec::{
    DataContentType, DataFile, DataFileFormat, FormatVersion, ManifestContentType, ManifestFile,
    Operation,
};
use crate::table::Table;
use crate::transaction::ActionCommit;
use crate::transaction::action::CommitStatus;

/// What a merging action asks the producer to do.
///
/// Fixed for one logical execution; the producer derives everything else from
/// it and the table of the current attempt. The action validates the
/// table-independent parts, such as content types, before each attempt. A path
/// may be both removed and added: the producer marks the old entry `Deleted`
/// and writes a new `Added` one, so whether to allow it is the action's call.
#[derive(TypedBuilder)]
pub(crate) struct MergingIntent {
    /// Overrides the generated commit UUID.
    #[builder(default, setter(strip_option))]
    commit_uuid: Option<Uuid>,
    operation: Operation,
    #[builder(default)]
    snapshot_properties: HashMap<String, String>,
    #[builder(default)]
    added_data_files: Vec<DataFile>,
    #[builder(default)]
    added_delete_files: Vec<DataFile>,
    #[builder(default)]
    removed_data_files: Vec<DataFile>,
    #[builder(default)]
    removed_delete_files: Vec<DataFile>,
    /// Whether a removed file that is no longer live fails the commit.
    ///
    /// Off by default: a retry after a concurrent commit removed the same
    /// file still commits, which is harmless for actions such as a
    /// merge-on-read delete replacing a position delete file. Actions that
    /// must not double-remove (a rewrite whose replacement files would
    /// otherwise duplicate rows) turn it on.
    #[builder(default)]
    fail_missing_delete_paths: bool,
    /// Whether the summary resets table totals (a full-table overwrite).
    #[builder(default)]
    truncate_full_table: bool,
}

impl MergingIntent {
    pub(crate) fn commit_uuid(&self) -> Option<Uuid> {
        self.commit_uuid
    }

    pub(crate) fn operation(&self) -> &Operation {
        &self.operation
    }

    pub(crate) fn snapshot_properties(&self) -> &HashMap<String, String> {
        &self.snapshot_properties
    }

    pub(crate) fn added_data_files(&self) -> &[DataFile] {
        &self.added_data_files
    }

    pub(crate) fn added_delete_files(&self) -> &[DataFile] {
        &self.added_delete_files
    }

    pub(crate) fn removed_data_files(&self) -> &[DataFile] {
        &self.removed_data_files
    }

    pub(crate) fn removed_delete_files(&self) -> &[DataFile] {
        &self.removed_delete_files
    }

    pub(crate) fn fail_missing_delete_paths(&self) -> bool {
        self.fail_missing_delete_paths
    }

    pub(crate) fn truncate_full_table(&self) -> bool {
        self.truncate_full_table
    }
}

/// Retry-persistent state for an action that adds and removes data and delete
/// files.
///
/// One producer lives for one logical execution of an action and is driven once
/// per attempt via [`MergingSnapshotProducer::apply`]. Per attempt it takes the
/// current snapshot's manifests, rewrites those that reference a removed file,
/// appends manifests for the added files, and writes a manifest list. Identity
/// (commit UUID, snapshot id) is fixed on first use; rewritten and added
/// manifests are reused across attempts while their inputs are unchanged.
pub(crate) struct MergingSnapshotProducer {
    intent: MergingIntent,
    /// Fixed when the producer is created, so every attempt shares one UUID.
    commit_uuid: Uuid,
    /// Resolved against the table on the first attempt, then stable.
    snapshot_id: Option<i64>,
    /// Incremented per attempt; distinguishes manifest-list paths.
    attempt: u64,
    /// Numbers every manifest this producer writes, including rewrites. Never
    /// reset, so paths never collide across attempts.
    manifest_counter: u64,
    data_filter: ManifestFilterManager,
    delete_filter: ManifestFilterManager,
    /// Manifests written for the added files, reused across attempts.
    added_manifests: Option<AddedManifests>,
    /// Metadata files written by this producer (manifests, including
    /// rewrites, and every attempt's manifest list), consumed by
    /// [`MergingSnapshotProducer::cleanup`].
    owned_artifacts: OwnedArtifacts,
}

impl MergingSnapshotProducer {
    pub(crate) fn new(intent: MergingIntent) -> Self {
        Self {
            commit_uuid: intent.commit_uuid().unwrap_or_else(Uuid::now_v7),
            data_filter: ManifestFilterManager::builder()
                .content(ManifestContentType::Data)
                .files_to_remove(intent.removed_data_files())
                .fail_missing_delete_paths(intent.fail_missing_delete_paths())
                .build(),
            delete_filter: ManifestFilterManager::builder()
                .content(ManifestContentType::Deletes)
                .files_to_remove(intent.removed_delete_files())
                .fail_missing_delete_paths(intent.fail_missing_delete_paths())
                .dangling_dvs_for(intent.removed_data_files())
                .build(),
            intent,
            snapshot_id: None,
            attempt: 0,
            manifest_counter: 0,
            added_manifests: None,
            owned_artifacts: OwnedArtifacts::default(),
        }
    }

    /// Produces the resulting manifest set for the current table and writes
    /// this attempt's snapshot.
    pub(crate) async fn apply(&mut self, table: &Table) -> Result<ActionCommit> {
        let snapshot_id = self.snapshot_id(table);
        // Built by hand rather than by a method on `self`, so the filters and
        // the added-manifest cache stay borrowable alongside it.
        let mut ctx = AttemptContext {
            table,
            snapshot_id,
            commit_uuid: self.commit_uuid,
            manifest_counter: &mut self.manifest_counter,
            owned_artifacts: &mut self.owned_artifacts,
        };

        let manifests = current_manifests(table).await?;

        // Removals first: filtering only touches the current snapshot's
        // manifests, never the ones this producer adds.
        let data = self.data_filter.filter(&mut ctx, manifests).await?;
        let data_replaced = data.replaced_manifests_count();
        let (manifests, removed_data_files) = data.into_parts();
        // TODO: also drop delete files whose data sequence number is below the
        // smallest `min_sequence_number` left in `manifests`, as Java's
        // `dropDeleteFilesOlderThan` does; they can no longer match any row.
        let deletes = self.delete_filter.filter(&mut ctx, manifests).await?;
        let deletes_replaced = deletes.replaced_manifests_count();
        let (manifests, removed_delete_files) = deletes.into_parts();
        // A manifest from an earlier snapshot whose entries are all `Deleted`
        // has nothing left to contribute; dropping it keeps the manifest list
        // from growing with every commit. This commit's own rewrites stay even
        // when delete-only, since they record what it removed.
        let mut manifests: Vec<ManifestFile> = manifests
            .into_iter()
            .filter(|m| {
                m.has_added_files() || m.has_existing_files() || m.added_snapshot_id == snapshot_id
            })
            .collect();

        manifests.extend(
            Self::added_manifests(&self.intent, &mut self.added_manifests, &mut ctx).await?,
        );

        let manifest_list_path = self.next_manifest_list_path(table, snapshot_id, &manifests)?;

        let added_files: Vec<DataFile> = self
            .intent
            .added_data_files()
            .iter()
            .chain(self.intent.added_delete_files())
            .cloned()
            .collect();

        write_snapshot_commit(table, SnapshotCommitInput {
            snapshot_id,
            manifest_list_path,
            operation: self.intent.operation().clone(),
            properties: self.intent.snapshot_properties().clone(),
            added_files: &added_files,
            removed_files: &removed_data_files,
            removed_delete_files: &removed_delete_files,
            manifests,
            manifests_replaced: data_replaced + deletes_replaced,
            truncate_full_table: self.intent.truncate_full_table(),
        })
        .await
    }

    fn snapshot_id(&mut self, table: &Table) -> i64 {
        *self
            .snapshot_id
            .get_or_insert_with(|| generate_snapshot_id(table))
    }

    /// Deletes the metadata files this producer wrote that the transaction's
    /// terminal result does not need. `table` is the committed table when
    /// `status` is [`CommitStatus::Committed`].
    pub(crate) async fn cleanup(self, table: &Table, status: CommitStatus) {
        self.owned_artifacts
            .cleanup(table, self.snapshot_id, status)
            .await
    }

    /// Allocates this attempt's manifest list path and records it as owned,
    /// along with the owned manifests among `manifests`, before it is written.
    fn next_manifest_list_path(
        &mut self,
        table: &Table,
        snapshot_id: i64,
        manifests: &[ManifestFile],
    ) -> Result<String> {
        let path = manifest_list_path(table, snapshot_id, self.attempt, self.commit_uuid)?;
        self.attempt += 1;
        self.owned_artifacts
            .record_manifest_list(path.clone(), manifests);
        Ok(path)
    }

    /// Returns the manifests for the added files, writing them only if no
    /// reusable set exists for the current format version. Data and delete
    /// files are grouped separately by partition spec.
    async fn added_manifests(
        intent: &MergingIntent,
        cache: &mut Option<AddedManifests>,
        ctx: &mut AttemptContext<'_>,
    ) -> Result<Vec<ManifestFile>> {
        let format_version = ctx.format_version();

        if let Some(cached) = cache
            && cached.format_version() == format_version
        {
            cached.check_partition_specs(ctx.table)?;
            return Ok(cached.manifests().to_vec());
        }

        for file in intent.added_delete_files() {
            validate_delete_file_format(file, format_version)?;
        }
        let data_files_by_spec = validated_added_files(ctx.table, intent.added_data_files())?;
        let delete_files_by_spec = validated_added_files(ctx.table, intent.added_delete_files())?;

        let mut manifests = Vec::new();
        for (content, groups) in [
            (ManifestContentType::Data, data_files_by_spec),
            (ManifestContentType::Deletes, delete_files_by_spec),
        ] {
            // TODO(#3499): roll at the target size and write concurrently.
            for group in groups {
                let path = ctx.next_manifest_path()?;
                manifests.push(
                    write_added_manifest(
                        ctx.table,
                        path,
                        ctx.snapshot_id,
                        content,
                        group.partition_spec.spec_id(),
                        group.data_files.iter().copied(),
                    )
                    .await?,
                );
            }
        }

        *cache = Some(
            AddedManifests::builder()
                .manifests(manifests.clone())
                .format_version(format_version)
                .build(),
        );
        Ok(manifests)
    }
}

/// Checks that a delete file's format is allowed by the table's version: v1
/// has no deletes, v2 has no deletion vectors, and v3 position deletes must be
/// deletion vectors.
fn validate_delete_file_format(file: &DataFile, format_version: FormatVersion) -> Result<()> {
    let is_dv = file.file_format() == DataFileFormat::Puffin;
    match format_version {
        FormatVersion::V1 => Err(invalid_data!(
            "Cannot add delete files to a format version 1 table"
        )),
        FormatVersion::V2 if is_dv => Err(invalid_data!(
            "Cannot add deletion vector {} to a format version 2 table",
            file.file_path()
        )),
        FormatVersion::V3 if file.content_type() == DataContentType::PositionDeletes && !is_dv => {
            Err(invalid_data!(
                "Position deletes must be deletion vectors in a format version 3 table: {}",
                file.file_path()
            ))
        }
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use rstest::rstest;

    use super::{MergingIntent, MergingSnapshotProducer};
    use crate::spec::{
        DataContentType, DataFile, DataFileBuilder, DataFileFormat, FormatVersion, Literal,
        ManifestContentType, ManifestStatus, Operation, SnapshotRef, Struct,
    };
    use crate::table::Table;
    use crate::test_utils::{append_to, data_file};
    use crate::transaction::tests::{
        make_v1_table, make_v2_minimal_table, make_v3_minimal_table, with_bucket_partition_spec,
    };
    use crate::{ErrorKind, TableUpdate};

    fn delete_file(table: &Table, path: &str) -> DataFile {
        DataFileBuilder::default()
            .content(DataContentType::PositionDeletes)
            .file_path(path.to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(50)
            .record_count(1)
            .partition_spec_id(table.metadata().default_partition_spec_id())
            .partition(Struct::from_iter([Some(Literal::long(300))]))
            .build()
            .unwrap()
    }

    fn intent(operation: Operation) -> MergingIntent {
        MergingIntent::builder()
            .operation(operation)
            .fail_missing_delete_paths(true)
            .build()
    }

    fn added_snapshot(commit: &mut crate::transaction::ActionCommit) -> SnapshotRef {
        commit
            .take_updates()
            .into_iter()
            .find_map(|u| match u {
                TableUpdate::AddSnapshot { snapshot } => Some(SnapshotRef::new(snapshot)),
                _ => None,
            })
            .expect("apply should add a snapshot")
    }

    /// Reads every (status, path) pair in the manifest at `manifest_path`.
    async fn entries_of(
        table: &Table,
        manifest: &crate::spec::ManifestFile,
    ) -> Vec<(ManifestStatus, String)> {
        let mut entries: Vec<_> = table
            .manifest_reader()
            .read(manifest)
            .await
            .unwrap()
            .entries()
            .iter()
            .map(|e| (e.status(), e.file_path().to_string()))
            .collect();
        entries.sort_by(|a, b| a.1.cmp(&b.1));
        entries
    }

    /// Removing one of two files in a manifest rewrites it with one `Deleted`
    /// and one `Existing` entry; a manifest without removed files is carried
    /// forward by path.
    #[tokio::test]
    async fn test_remove_data_file_rewrites_only_its_manifest() {
        let base = make_v2_minimal_table();
        // Two commits so the current snapshot has two data manifests.
        let table = append_to(&base, vec![
            data_file(&base, "test/a.parquet", 1),
            data_file(&base, "test/b.parquet", 1),
        ])
        .await;
        let table = append_to(&table, vec![data_file(&base, "test/c.parquet", 1)]).await;
        let current = table.metadata().current_snapshot().unwrap();
        let before = table.manifest_list_reader(current).load().await.unwrap();
        assert_eq!(before.entries().len(), 2);
        let untouched = before
            .entries()
            .iter()
            .find(|m| m.added_files_count == Some(1))
            .unwrap()
            .manifest_path
            .clone();

        let mut i = intent(Operation::Delete);
        i.removed_data_files = vec![data_file(&base, "test/a.parquet", 1)];
        let mut producer = MergingSnapshotProducer::new(i);
        let mut commit = producer.apply(&table).await.unwrap();
        let snapshot = added_snapshot(&mut commit);

        let after = table.manifest_list_reader(&snapshot).load().await.unwrap();
        assert_eq!(after.entries().len(), 2);
        assert!(after.entries().iter().any(|m| m.manifest_path == untouched));
        let rewritten = after
            .entries()
            .iter()
            .find(|m| m.added_snapshot_id == snapshot.snapshot_id())
            .expect("a rewritten manifest belongs to the new snapshot");
        assert_eq!(rewritten.deleted_files_count, Some(1));
        assert_eq!(rewritten.existing_files_count, Some(1));
        assert_eq!(entries_of(&table, rewritten).await, vec![
            (ManifestStatus::Deleted, "test/a.parquet".to_string()),
            (ManifestStatus::Existing, "test/b.parquet".to_string()),
        ]);

        let summary = &snapshot.summary().additional_properties;
        assert_eq!(summary.get("deleted-data-files").unwrap(), "1");
        assert_eq!(summary.get("total-data-files").unwrap(), "2");
        assert_eq!(summary.get("manifests-created").unwrap(), "1");
        assert_eq!(summary.get("manifests-kept").unwrap(), "1");
        assert_eq!(summary.get("manifests-replaced").unwrap(), "1");
    }

    /// Added data and delete files go into separate manifests of the right
    /// content type, and the summary counts both.
    #[tokio::test]
    async fn test_add_data_and_delete_files() {
        let table = make_v2_minimal_table();
        let mut i = intent(Operation::Overwrite);
        i.added_data_files = vec![data_file(&table, "test/d.parquet", 3)];
        i.added_delete_files = vec![delete_file(&table, "test/d-deletes.parquet")];
        let mut producer = MergingSnapshotProducer::new(i);
        let mut commit = producer.apply(&table).await.unwrap();
        let snapshot = added_snapshot(&mut commit);

        let list = table.manifest_list_reader(&snapshot).load().await.unwrap();
        let mut contents: Vec<_> = list.entries().iter().map(|m| m.content).collect();
        contents.sort_by_key(|c| *c as i32);
        assert_eq!(contents, vec![
            ManifestContentType::Data,
            ManifestContentType::Deletes
        ]);

        let summary = &snapshot.summary().additional_properties;
        assert_eq!(summary.get("added-data-files").unwrap(), "1");
        assert_eq!(summary.get("added-delete-files").unwrap(), "1");
        assert_eq!(summary.get("added-records").unwrap(), "3");
        assert_eq!(summary.get("manifests-created").unwrap(), "2");
        assert_eq!(summary.get("manifests-kept").unwrap(), "0");
        assert_eq!(summary.get("manifests-replaced").unwrap(), "0");
    }

    #[tokio::test]
    async fn test_added_files_are_grouped_by_content_and_partition_spec() {
        for base in [
            make_v1_table(),
            make_v2_minimal_table(),
            make_v3_minimal_table(),
        ] {
            let old_file = data_file(&base, "test/old.parquet", 3);
            let other_old_file = data_file(&base, "test/other-old.parquet", 5);
            let table = with_bucket_partition_spec(base.clone());
            let mut new_file = data_file(&table, "test/new.parquet", 7);
            new_file.partition =
                Struct::from_iter([Some(Literal::long(300)), Some(Literal::int(3))]);
            let new_spec_id = new_file.partition_spec_id;
            let mut i = intent(Operation::Overwrite);
            i.added_data_files = vec![new_file.clone(), old_file.clone(), other_old_file.clone()];
            let mut expected = vec![
                (ManifestContentType::Data, 0, vec![old_file, other_old_file]),
                (ManifestContentType::Data, new_spec_id, vec![new_file]),
            ];
            let format_version = table.metadata().format_version();
            let mut total_size = 300;
            if format_version != FormatVersion::V1 {
                let old_eq = equality_delete_file(&base, "test/old-eq.parquet");
                let old_pos = if format_version == FormatVersion::V2 {
                    delete_file(&base, "test/old-pos.parquet")
                } else {
                    deletion_vector(&base, "test/old-dv.puffin", "test/old.parquet", 4)
                };
                let mut new_eq = equality_delete_file(&table, "test/new-eq.parquet");
                new_eq.partition = expected[1].2[0].partition.clone();
                let mut new_pos = if format_version == FormatVersion::V2 {
                    delete_file(&table, "test/new-pos.parquet")
                } else {
                    deletion_vector(&table, "test/new-dv.puffin", "test/new.parquet", 4)
                };
                new_pos.partition = new_eq.partition.clone();
                total_size += 100 + 2 * old_pos.file_size_in_bytes();
                i.added_delete_files = vec![
                    new_eq.clone(),
                    old_eq.clone(),
                    new_pos.clone(),
                    old_pos.clone(),
                ];
                expected.extend([
                    (ManifestContentType::Deletes, 0, vec![old_eq, old_pos]),
                    (ManifestContentType::Deletes, new_spec_id, vec![
                        new_eq, new_pos,
                    ]),
                ]);
            }

            let mut producer = MergingSnapshotProducer::new(i);
            let snapshot = added_snapshot(&mut producer.apply(&table).await.unwrap());
            let list = table.manifest_list_reader(&snapshot).load().await.unwrap();
            let mut actual = Vec::new();
            for manifest_file in list.entries() {
                let manifest = table.manifest_reader().read(manifest_file).await.unwrap();
                assert_eq!(
                    manifest.metadata().partition_spec(),
                    table
                        .metadata()
                        .partition_spec_by_id(manifest_file.partition_spec_id)
                        .unwrap()
                        .as_ref()
                );
                let files = manifest
                    .entries()
                    .iter()
                    .map(|entry| entry.data_file().clone())
                    .collect::<Vec<_>>();
                actual.push((
                    manifest_file.content,
                    manifest_file.partition_spec_id,
                    files,
                ));
            }
            if let Some(mut row_id) = snapshot.first_row_id() {
                for (content, _, files) in &mut expected {
                    if *content == ManifestContentType::Data {
                        for file in files {
                            file.first_row_id = Some(row_id.try_into().unwrap());
                            row_id += file.record_count();
                        }
                    }
                }
            }
            assert_eq!(actual, expected);

            let deletes = if format_version == FormatVersion::V1 {
                "0"
            } else {
                "4"
            };
            let mut expected_summary = HashMap::from([
                ("added-data-files".to_string(), "3".to_string()),
                ("added-records".to_string(), "15".to_string()),
                ("added-files-size".to_string(), total_size.to_string()),
                ("changed-partition-count".to_string(), "2".to_string()),
                ("total-data-files".to_string(), "3".to_string()),
                ("total-delete-files".to_string(), deletes.to_string()),
                ("total-records".to_string(), "15".to_string()),
                ("total-files-size".to_string(), total_size.to_string()),
                ("total-position-deletes".to_string(), "0".to_string()),
                ("total-equality-deletes".to_string(), "0".to_string()),
                ("manifests-created".to_string(), expected.len().to_string()),
                ("manifests-kept".to_string(), "0".to_string()),
                ("manifests-replaced".to_string(), "0".to_string()),
                (
                    "iceberg-version".to_string(),
                    format!("Apache Iceberg Rust {}", env!("CARGO_PKG_VERSION")),
                ),
            ]);
            if format_version != FormatVersion::V1 {
                expected_summary.extend([
                    ("added-delete-files".to_string(), "4".to_string()),
                    ("added-position-delete-files".to_string(), "2".to_string()),
                    ("added-equality-delete-files".to_string(), "2".to_string()),
                    ("added-position-deletes".to_string(), "2".to_string()),
                    ("added-equality-deletes".to_string(), "2".to_string()),
                    ("total-position-deletes".to_string(), "2".to_string()),
                    ("total-equality-deletes".to_string(), "2".to_string()),
                ]);
            }
            assert_eq!(snapshot.summary().additional_properties, expected_summary);

            let retry = added_snapshot(&mut producer.apply(&table).await.unwrap());
            let retry_list = table.manifest_list_reader(&retry).load().await.unwrap();
            assert_eq!(retry_list.entries(), list.entries());
            assert_eq!(retry.summary(), snapshot.summary());
            assert_eq!(producer.manifest_counter as usize, expected.len());
        }
    }

    #[tokio::test]
    async fn test_added_files_use_original_spec_after_default_changes() {
        let table = make_v2_minimal_table();
        let mut i = intent(Operation::Overwrite);
        i.added_data_files = vec![data_file(&table, "test/a.parquet", 3)];
        i.added_delete_files = vec![delete_file(&table, "test/deletes.parquet")];
        let mut producer = MergingSnapshotProducer::new(i);
        let first = added_snapshot(&mut producer.apply(&table).await.unwrap());
        let first_list = table.manifest_list_reader(&first).load().await.unwrap();
        let rebased = with_bucket_partition_spec(table);
        let second = added_snapshot(&mut producer.apply(&rebased).await.unwrap());
        let second_list = rebased.manifest_list_reader(&second).load().await.unwrap();
        assert_eq!(second_list.entries(), first_list.entries());
        assert_eq!(second.summary(), first.summary());
        assert_eq!(producer.manifest_counter, 2);
    }

    #[tokio::test]
    async fn test_added_files_reject_unknown_partition_specs() {
        let table = make_v2_minimal_table();
        for mut file in [
            data_file(&table, "test/unknown.parquet", 1),
            equality_delete_file(&table, "test/unknown-eq.parquet"),
            delete_file(&table, "test/unknown-pos.parquet"),
        ] {
            file.partition_spec_id = 123;
            let expected_message = format!(
                "Cannot find partition spec 123 for data file {}",
                file.file_path()
            );
            let mut i = intent(Operation::Overwrite);
            i.added_data_files = vec![data_file(&table, "test/valid.parquet", 1)];
            if file.content_type() == DataContentType::Data {
                i.added_data_files.push(file);
            } else {
                i.added_delete_files.push(file);
            }
            let mut producer = MergingSnapshotProducer::new(i);
            let err = producer.apply(&table).await.err().unwrap();
            assert_eq!(
                (err.kind(), err.message(), producer.manifest_counter),
                (ErrorKind::DataInvalid, expected_message.as_str(), 0)
            );
        }
    }

    #[tokio::test]
    async fn test_added_files_validate_their_own_partition_type() {
        let base = make_v2_minimal_table();
        let table = with_bucket_partition_spec(base.clone());
        for file in [
            data_file(&base, "test/invalid.parquet", 1),
            equality_delete_file(&base, "test/invalid-eq.parquet"),
            delete_file(&base, "test/invalid-pos.parquet"),
        ] {
            for partition in [
                Struct::from_iter([Some(Literal::long(300)), Some(Literal::int(3))]),
                Struct::from_iter([Some(Literal::string("invalid"))]),
            ] {
                let file = DataFile {
                    partition,
                    ..file.clone()
                };
                let expected_message = format!(
                    "DataInvalid, context: {{ file_path: {}, partition_spec_id: 0 }} => {}",
                    file.file_path(),
                    if file.partition().fields().len() == 1 {
                        "Partition value is not compatible partition type"
                    } else {
                        "Partition value is not compatible with partition type"
                    }
                );
                let mut i = intent(Operation::Overwrite);
                if file.content_type() == DataContentType::Data {
                    i.added_data_files.push(file);
                } else {
                    i.added_delete_files.push(file);
                }
                let mut producer = MergingSnapshotProducer::new(i);
                let err = producer.apply(&table).await.err().unwrap();
                assert_eq!(
                    (err.kind(), err.to_string(), producer.manifest_counter),
                    (ErrorKind::DataInvalid, expected_message, 0)
                );
            }
        }
    }

    /// A retry reuses both the rewritten and the added manifests; only the
    /// manifest list is written again.
    #[tokio::test]
    async fn test_retry_reuses_rewritten_and_added_manifests() {
        let base = make_v2_minimal_table();
        let table = append_to(&base, vec![
            data_file(&base, "test/a.parquet", 1),
            data_file(&base, "test/b.parquet", 1),
        ])
        .await;

        let mut i = intent(Operation::Overwrite);
        i.removed_data_files = vec![data_file(&base, "test/a.parquet", 1)];
        i.added_data_files = vec![data_file(&base, "test/x.parquet", 1)];
        let mut producer = MergingSnapshotProducer::new(i);

        let mut first = producer.apply(&table).await.unwrap();
        let mut second = producer.apply(&table).await.unwrap();
        let first = added_snapshot(&mut first);
        let second = added_snapshot(&mut second);

        assert_eq!(first.snapshot_id(), second.snapshot_id());
        assert_ne!(first.manifest_list(), second.manifest_list());

        let paths = |list: std::sync::Arc<crate::spec::ManifestList>| {
            let mut p: Vec<_> = list
                .entries()
                .iter()
                .map(|m| m.manifest_path.clone())
                .collect();
            p.sort();
            p
        };
        let first_paths = paths(table.manifest_list_reader(&first).load().await.unwrap());
        let second_paths = paths(table.manifest_list_reader(&second).load().await.unwrap());
        assert_eq!(first_paths, second_paths);
        // One rewrite plus one added manifest.
        assert_eq!(producer.manifest_counter, 2);
        assert_eq!(producer.attempt, 2);
        for snapshot in [&first, &second] {
            let summary = &snapshot.summary().additional_properties;
            assert_eq!(summary.get("manifests-created").unwrap(), "2");
            assert_eq!(summary.get("manifests-kept").unwrap(), "0");
            assert_eq!(summary.get("manifests-replaced").unwrap(), "1");
        }
    }

    /// A retry rebased onto a table that dropped the spec the added manifest
    /// was written under cannot reuse that manifest.
    #[tokio::test]
    async fn test_retry_rejects_removed_partition_spec() {
        let base = make_v2_minimal_table();
        let data = data_file(&base, "test/x.parquet", 1);
        let base = with_bucket_partition_spec(base);
        let mut file = delete_file(&base, "test/deletes.parquet");
        file.partition = Struct::from_iter([Some(Literal::long(300)), Some(Literal::int(3))]);

        let mut i = intent(Operation::Overwrite);
        i.added_data_files = vec![data];
        i.added_delete_files = vec![file];
        let mut producer = MergingSnapshotProducer::new(i);
        producer.apply(&base).await.unwrap();
        let cached = &producer.added_manifests.as_ref().unwrap().manifests()[1];
        let expected_message = format!(
            "Cannot find partition spec {} for cached manifest {}",
            cached.partition_spec_id, cached.manifest_path
        );

        let metadata = base
            .metadata()
            .clone()
            .into_builder(None)
            .set_default_partition_spec(0)
            .unwrap()
            .remove_partition_specs(&[base.metadata().default_partition_spec_id()])
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let rebased = base.into_builder().metadata(metadata).build().unwrap();
        let err = producer
            .apply(&rebased)
            .await
            .err()
            .expect("cached manifest's spec must still exist");
        assert_eq!(
            (err.kind(), err.message()),
            (ErrorKind::DataInvalid, expected_message.as_str())
        );
    }

    /// A blob range belongs to a deletion vector; a Parquet delete file that
    /// carries one is rejected rather than matched against nothing.
    #[tokio::test]
    async fn test_remove_non_puffin_file_with_blob_range_fails() {
        let base = make_v2_minimal_table();
        let table = append_to(&base, vec![data_file(&base, "test/a.parquet", 1)]).await;

        let mut bad = delete_file(&table, "test/d-deletes.parquet");
        bad.content_offset = Some(4);
        bad.content_size_in_bytes = Some(8);
        let mut i = intent(Operation::Delete);
        i.removed_delete_files = vec![bad];
        let err = MergingSnapshotProducer::new(i)
            .apply(&table)
            .await
            .err()
            .expect("a blob range on a Parquet file must be rejected");
        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert!(err.message().contains("test/d-deletes.parquet"), "{err}");
        assert!(err.message().contains("Puffin"), "{err}");
    }

    /// A retry that finds the table upgraded to v2 redoes the rewrite of
    /// `a`'s manifest and the added manifest. After a commit only the second
    /// attempt's files stay; after a failure none of the producer's files do.
    /// `a`'s source manifest is not the producer's and always stays.
    #[rstest]
    #[case::committed(crate::transaction::action::CommitStatus::Committed)]
    #[case::failed(crate::transaction::action::CommitStatus::Failed)]
    #[tokio::test]
    async fn test_cleanup_after_a_rewrite_across_attempts(
        #[case] status: crate::transaction::action::CommitStatus,
    ) {
        use crate::spec::FormatVersion;
        use crate::test_utils::with_snapshot;
        use crate::transaction::action::CommitStatus;

        let base = make_v1_table();
        let table = append_to(&base, vec![
            data_file(&base, "test/a.parquet", 1),
            data_file(&base, "test/b.parquet", 1),
        ])
        .await;
        let source = table
            .manifest_list_reader(table.metadata().current_snapshot().unwrap())
            .load()
            .await
            .unwrap()
            .entries()[0]
            .manifest_path
            .clone();
        let mut i = intent(Operation::Overwrite);
        i.removed_data_files = vec![data_file(&base, "test/a.parquet", 1)];
        i.added_data_files = vec![data_file(&base, "test/x.parquet", 1)];
        let mut producer = MergingSnapshotProducer::new(i);
        let first = added_snapshot(&mut producer.apply(&table).await.unwrap());
        let metadata = table
            .metadata()
            .clone()
            .into_builder(None)
            .upgrade_format_version(FormatVersion::V2)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let upgraded = table
            .clone()
            .into_builder()
            .metadata(metadata)
            .build()
            .unwrap();
        let second = added_snapshot(&mut producer.apply(&upgraded).await.unwrap());

        // The manifest list and the manifests each attempt wrote.
        let mut written = vec![];
        for snapshot in [&first, &second] {
            let list = table.manifest_list_reader(snapshot).load().await.unwrap();
            let mut files: Vec<String> = list
                .entries()
                .iter()
                .filter(|m| m.added_snapshot_id == snapshot.snapshot_id())
                .map(|m| m.manifest_path.clone())
                .collect();
            files.push(snapshot.manifest_list().to_string());
            written.push(files);
        }
        let [first_files, second_files] = written.try_into().unwrap();
        assert_eq!((first_files.len(), second_files.len()), (3, 3));

        let (terminal, expected) = match status {
            CommitStatus::Committed => (with_snapshot(&upgraded, second.clone()), {
                let mut kept = second_files.clone();
                kept.push(source.clone());
                kept
            }),
            _ => (upgraded.clone(), vec![source.clone()]),
        };
        producer.cleanup(&terminal, status).await;

        let mut remaining = vec![];
        for path in first_files.iter().chain(&second_files).chain([&source]) {
            if table.file_io().exists(path).await.unwrap() {
                remaining.push(path.clone());
            }
        }
        assert_eq!(remaining, expected);
    }

    /// Removing a file that is not live anywhere fails and names the file.
    #[tokio::test]
    async fn test_remove_missing_file_fails() {
        let base = make_v2_minimal_table();
        let table = append_to(&base, vec![data_file(&base, "test/a.parquet", 1)]).await;

        let mut i = intent(Operation::Delete);
        i.removed_data_files = vec![data_file(&base, "test/nope.parquet", 1)];
        let err = MergingSnapshotProducer::new(i)
            .apply(&table)
            .await
            .err()
            .expect("removing a file that is not live must fail");
        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert!(err.message().contains("test/nope.parquet"));
    }

    /// A file removed by a concurrent commit is no longer live on the rebased
    /// table, so the retry fails rather than silently succeeding.
    #[tokio::test]
    async fn test_rebase_onto_table_without_removed_file_fails() {
        let base = make_v2_minimal_table();
        let s1 = append_to(&base, vec![data_file(&base, "test/a.parquet", 1)]).await;

        let mut i = intent(Operation::Delete);
        i.removed_data_files = vec![data_file(&base, "test/a.parquet", 1)];
        let mut producer = MergingSnapshotProducer::new(i);
        producer.apply(&s1).await.unwrap();

        // Concurrent writer removed `a` first; our retry rebases onto that.
        let mut other = intent(Operation::Delete);
        other.removed_data_files = vec![data_file(&base, "test/a.parquet", 1)];
        let mut other_commit = MergingSnapshotProducer::new(other)
            .apply(&s1)
            .await
            .unwrap();
        let s2_snapshot = added_snapshot(&mut other_commit);
        let s2 = {
            use crate::spec::{MAIN_BRANCH, SnapshotReference, SnapshotRetention};
            let metadata = s1
                .metadata()
                .clone()
                .into_builder(None)
                .add_snapshot(s2_snapshot.as_ref().clone())
                .unwrap()
                .set_ref(
                    MAIN_BRANCH,
                    SnapshotReference::new(
                        s2_snapshot.snapshot_id(),
                        SnapshotRetention::branch(None, None, None),
                    ),
                )
                .unwrap()
                .build()
                .unwrap()
                .metadata;
            s1.clone()
                .into_builder()
                .metadata(metadata)
                .build()
                .unwrap()
        };

        let err = producer
            .apply(&s2)
            .await
            .err()
            .expect("file already removed concurrently must not be removed twice");
        assert_eq!(err.kind(), ErrorKind::DataInvalid);
    }

    /// Multi-action replay (RFC §5.2): action A's manifest keeps its path across
    /// attempts, but after a rebase the manifest list assigns it a new sequence
    /// number. Action B's rewrite of that manifest bakes the inherited sequence
    /// numbers into its `Existing`/`Deleted` entries, so B must not reuse a
    /// rewrite made under the previous sequence number.
    #[tokio::test]
    async fn test_rewrite_is_not_reused_when_source_manifest_sequence_number_changes() {
        use super::super::simple::{AppendIntent, SimpleSnapshotProducer};
        use crate::test_utils::with_snapshot;

        let s0 = make_v2_minimal_table();

        // Action A appends x and y; action B removes x from A's manifest.
        let mut a = SimpleSnapshotProducer::new(AppendIntent {
            commit_uuid: None,
            snapshot_properties: HashMap::new(),
            data_files: vec![
                data_file(&s0, "test/x.parquet", 1),
                data_file(&s0, "test/y.parquet", 1),
            ],
        });
        let mut b_intent = intent(Operation::Delete);
        b_intent.removed_data_files = vec![data_file(&s0, "test/x.parquet", 1)];
        let mut b = MergingSnapshotProducer::new(b_intent);

        // Attempt 0 on S0.
        let sa0 = added_snapshot(&mut a.apply(&s0).await.unwrap());
        let after_a0 = with_snapshot(&s0, sa0.clone());
        let sb0 = added_snapshot(&mut b.apply(&after_a0).await.unwrap());

        // A concurrent commit lands on S0, taking the next sequence number. The
        // retry rebases onto it: A reuses its manifest but it now inherits a new
        // sequence number, and B sees the same manifest path under it.
        let s1 = append_to(&s0, vec![data_file(&s0, "test/other.parquet", 1)]).await;
        let sa1 = added_snapshot(&mut a.apply(&s1).await.unwrap());
        let after_a1 = with_snapshot(&s1, sa1.clone());
        let sb1 = added_snapshot(&mut b.apply(&after_a1).await.unwrap());
        assert_eq!(sa1.sequence_number(), sa0.sequence_number() + 1);

        // B's rewritten manifest in each attempt.
        let rewritten_in = |table: Table, snapshot: SnapshotRef| async move {
            let list = table.manifest_list_reader(&snapshot).load().await.unwrap();
            let rewritten = list
                .entries()
                .iter()
                .find(|m| m.added_snapshot_id == snapshot.snapshot_id())
                .cloned()
                .unwrap();
            let manifest = table.manifest_reader().read(&rewritten).await.unwrap();
            let y = manifest
                .entries()
                .iter()
                .find(|e| e.file_path() == "test/y.parquet")
                .unwrap();
            (rewritten.manifest_path.clone(), y.sequence_number())
        };
        let (path0, y_seq0) = rewritten_in(after_a0, sb0).await;
        let (path1, y_seq1) = rewritten_in(after_a1, sb1).await;

        // `y` stays live under A's snapshot, whose sequence number moved; the
        // rewrite that keeps it as `Existing` must carry the new one.
        assert_eq!(y_seq0, Some(sa0.sequence_number()));
        assert_eq!(y_seq1, Some(sa1.sequence_number()));
        assert_ne!(
            path0, path1,
            "a rewrite under a different sequence number is a new file"
        );
    }

    /// Removing a data file from a v1 table: v1 entries read with sequence
    /// number 0, which satisfies the writer, and v1 serialization drops the
    /// field again. The rewritten manifest is readable and `b` stays live.
    #[tokio::test]
    async fn test_remove_data_file_from_v1_table() {
        let base = make_v1_table();
        let table = append_to(&base, vec![
            data_file(&base, "test/a.parquet", 1),
            data_file(&base, "test/b.parquet", 1),
        ])
        .await;

        let mut i = intent(Operation::Delete);
        i.removed_data_files = vec![data_file(&base, "test/a.parquet", 1)];
        let mut commit = MergingSnapshotProducer::new(i).apply(&table).await.unwrap();
        let snapshot = added_snapshot(&mut commit);

        let list = table.manifest_list_reader(&snapshot).load().await.unwrap();
        let rewritten = list
            .entries()
            .iter()
            .find(|m| m.added_snapshot_id == snapshot.snapshot_id())
            .unwrap();
        let manifest = table.manifest_reader().read(rewritten).await.unwrap();
        let mut live: Vec<_> = manifest
            .entries()
            .iter()
            .filter(|e| e.is_alive())
            .map(|e| e.file_path().to_string())
            .collect();
        live.sort();
        assert_eq!(live, vec!["test/b.parquet".to_string()]);
        // Both the rewritten entries and the snapshot stay at v1's sequence number 0.
        assert!(
            manifest
                .entries()
                .iter()
                .all(|e| e.sequence_number() == Some(0))
        );
        assert_eq!(snapshot.sequence_number(), 0);
        assert_eq!(
            snapshot
                .summary()
                .additional_properties
                .get("deleted-data-files")
                .unwrap(),
            "1"
        );
    }

    /// A manifest written under an earlier schema is rewritten under the
    /// current one; its partition spec still binds because partition source
    /// columns cannot be dropped.
    #[tokio::test]
    async fn test_rewrite_manifest_written_under_earlier_schema() {
        use crate::spec::{NestedField, PrimitiveType, Type};

        let base = make_v2_minimal_table();
        let table = append_to(&base, vec![
            data_file(&base, "test/a.parquet", 1),
            data_file(&base, "test/b.parquet", 1),
        ])
        .await;

        // Evolve the schema after the manifest was written.
        let new_schema = table
            .metadata()
            .current_schema()
            .as_ref()
            .clone()
            .into_builder()
            .with_fields([
                NestedField::optional(100, "added", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()
            .unwrap();
        let metadata = table
            .metadata()
            .clone()
            .into_builder(None)
            .add_current_schema(new_schema)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let evolved = table
            .clone()
            .into_builder()
            .metadata(metadata)
            .build()
            .unwrap();
        assert_ne!(
            evolved.metadata().current_schema_id(),
            table.metadata().current_schema_id()
        );

        let mut i = intent(Operation::Delete);
        i.removed_data_files = vec![data_file(&base, "test/a.parquet", 1)];
        let mut commit = MergingSnapshotProducer::new(i)
            .apply(&evolved)
            .await
            .unwrap();
        let snapshot = added_snapshot(&mut commit);

        let list = evolved
            .manifest_list_reader(&snapshot)
            .load()
            .await
            .unwrap();
        let rewritten = list
            .entries()
            .iter()
            .find(|m| m.added_snapshot_id == snapshot.snapshot_id())
            .unwrap();
        assert_eq!(
            rewritten.partition_spec_id,
            table.metadata().default_partition_spec_id()
        );
        assert_eq!(entries_of(&evolved, rewritten).await, vec![
            (ManifestStatus::Deleted, "test/a.parquet".to_string()),
            (ManifestStatus::Existing, "test/b.parquet".to_string()),
        ]);
        // Partition values survive the rewrite under the new schema.
        let manifest = evolved.manifest_reader().read(rewritten).await.unwrap();
        for entry in manifest.entries() {
            assert_eq!(
                entry.data_file().partition(),
                &Struct::from_iter([Some(Literal::long(300))])
            );
        }
    }

    /// A manifest's partition values are encoded for the partition type its
    /// spec had when it was written. Promoting the source column (`int` to
    /// `long`) changes that type under the current schema; the rewrite must
    /// keep the entries readable and their partition values intact.
    #[tokio::test]
    async fn test_rewrite_manifest_after_partition_source_type_promotion() {
        use crate::TableIdent;
        use crate::io::FileIO;
        use crate::spec::{
            FormatVersion, NestedField, PartitionSpec, PrimitiveType, Schema, SortOrder,
            TableMetadataBuilder, Transform, Type,
        };
        use crate::test_utils::test_runtime;

        let int_schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "x", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()
            .unwrap();
        let spec = PartitionSpec::builder(int_schema.clone())
            .add_partition_field("x", "x", Transform::Identity)
            .unwrap()
            .build()
            .unwrap();
        let metadata = TableMetadataBuilder::new(
            int_schema,
            spec,
            SortOrder::unsorted_order(),
            "memory:///table".to_string(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        let base = Table::builder()
            .metadata(metadata)
            .metadata_location("memory:///table/metadata/v1.json")
            .identifier(TableIdent::from_strs(["ns", "t"]).unwrap())
            .file_io(FileIO::new_with_memory())
            .runtime(test_runtime())
            .build()
            .unwrap();

        let int_file = |path: &str| {
            DataFileBuilder::default()
                .content(DataContentType::Data)
                .file_path(path.to_string())
                .file_format(DataFileFormat::Parquet)
                .file_size_in_bytes(100)
                .record_count(1)
                .partition_spec_id(base.metadata().default_partition_spec_id())
                .partition(Struct::from_iter([Some(Literal::int(7))]))
                .build()
                .unwrap()
        };
        let table = append_to(&base, vec![
            int_file("test/a.parquet"),
            int_file("test/b.parquet"),
        ])
        .await;

        // Promote x: int -> long.
        let long_schema = Schema::builder()
            .with_schema_id(1)
            .with_fields(vec![
                NestedField::required(1, "x", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .unwrap();
        let metadata = table
            .metadata()
            .clone()
            .into_builder(None)
            .add_current_schema(long_schema)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let promoted = table
            .clone()
            .into_builder()
            .metadata(metadata)
            .build()
            .unwrap();

        let mut i = intent(Operation::Delete);
        i.removed_data_files = vec![int_file("test/a.parquet")];
        let mut commit = MergingSnapshotProducer::new(i)
            .apply(&promoted)
            .await
            .unwrap();
        let snapshot = added_snapshot(&mut commit);

        let list = promoted
            .manifest_list_reader(&snapshot)
            .load()
            .await
            .unwrap();
        let rewritten = list
            .entries()
            .iter()
            .find(|m| m.added_snapshot_id == snapshot.snapshot_id())
            .unwrap();
        assert_eq!(entries_of(&promoted, rewritten).await, vec![
            (ManifestStatus::Deleted, "test/a.parquet".to_string()),
            (ManifestStatus::Existing, "test/b.parquet".to_string()),
        ]);
        let manifest = promoted.manifest_reader().read(rewritten).await.unwrap();
        for entry in manifest.entries() {
            assert_eq!(
                entry.data_file().partition(),
                &Struct::from_iter([Some(Literal::int(7))])
            );
        }
    }

    /// On v3, existing entries keep the row ids they were assigned when first
    /// committed, and the rewritten manifest gets its own range from the list
    /// writer.
    #[tokio::test]
    async fn test_rewrite_preserves_first_row_ids_on_v3() {
        use crate::transaction::tests::make_v3_minimal_table;

        let base = make_v3_minimal_table();
        let table = append_to(&base, vec![
            data_file(&base, "test/a.parquet", 5),
            data_file(&base, "test/b.parquet", 7),
        ])
        .await;
        let before = table.metadata().current_snapshot().unwrap();
        let before_list = table.manifest_list_reader(before).load().await.unwrap();
        let before_manifest = table
            .manifest_reader()
            .read(&before_list.entries()[0])
            .await
            .unwrap();
        let b_row_id = before_manifest
            .entries()
            .iter()
            .find(|e| e.file_path() == "test/b.parquet")
            .unwrap()
            .data_file()
            .first_row_id();
        assert_eq!(b_row_id, Some(5));

        let mut i = intent(Operation::Delete);
        i.removed_data_files = vec![data_file(&base, "test/a.parquet", 5)];
        let mut commit = MergingSnapshotProducer::new(i).apply(&table).await.unwrap();
        let snapshot = added_snapshot(&mut commit);

        let list = table.manifest_list_reader(&snapshot).load().await.unwrap();
        let rewritten = list
            .entries()
            .iter()
            .find(|m| m.added_snapshot_id == snapshot.snapshot_id())
            .unwrap();
        let manifest = table.manifest_reader().read(rewritten).await.unwrap();
        let b = manifest
            .entries()
            .iter()
            .find(|e| e.file_path() == "test/b.parquet")
            .unwrap();
        assert_eq!(b.data_file().first_row_id(), b_row_id);
        // The new snapshot starts its range where the table's next_row_id was.
        assert_eq!(
            snapshot.first_row_id(),
            Some(table.metadata().next_row_id())
        );
    }

    #[tokio::test]
    async fn test_added_data_file_with_first_row_id_fails() {
        let table = make_v2_minimal_table();
        let mut i = intent(Operation::Overwrite);
        i.added_data_files = vec![DataFile {
            first_row_id: Some(5),
            ..data_file(&table, "test/a.parquet", 5)
        }];
        let err = MergingSnapshotProducer::new(i)
            .apply(&table)
            .await
            .err()
            .expect("a caller-set first_row_id on an added file must fail");
        assert_eq!(
            (err.kind(), err.message()),
            (
                ErrorKind::DataInvalid,
                "Cannot add data file test/a.parquet with first_row_id 5: first_row_id must not be assigned for added files"
            )
        );
    }

    #[tokio::test]
    async fn test_rewrite_added_file_inherits_first_row_id_on_v3() {
        use crate::transaction::tests::make_v3_minimal_table;

        let base = make_v3_minimal_table();
        let table = append_to(&base, vec![data_file(&base, "test/a.parquet", 5)]).await;

        let mut i = intent(Operation::Overwrite);
        i.removed_data_files = vec![data_file(&base, "test/a.parquet", 5)];
        i.added_data_files = vec![data_file(&base, "test/b.parquet", 5)];
        let mut commit = MergingSnapshotProducer::new(i).apply(&table).await.unwrap();
        let snapshot = added_snapshot(&mut commit);

        let list = table.manifest_list_reader(&snapshot).load().await.unwrap();
        let mut first_row_ids = Vec::new();
        for manifest_file in list.entries() {
            let manifest = table.manifest_reader().read(manifest_file).await.unwrap();
            for entry in manifest.entries() {
                first_row_ids.push((
                    entry.status(),
                    entry.file_path().to_string(),
                    entry.data_file().first_row_id(),
                ));
            }
        }
        // a.parquet held row ids 0..5, so the snapshot's range starts at 5.
        assert_eq!(first_row_ids, vec![
            (
                ManifestStatus::Deleted,
                "test/a.parquet".to_string(),
                Some(0)
            ),
            (ManifestStatus::Added, "test/b.parquet".to_string(), Some(5)),
        ]);
    }

    /// Every manifest the producer writes, including rewrites, is recorded as
    /// owned before the write starts.
    #[tokio::test]
    async fn test_owned_artifacts_cover_rewrites_and_added_manifests() {
        let base = make_v2_minimal_table();
        let table = append_to(&base, vec![data_file(&base, "test/a.parquet", 1)]).await;

        let mut i = intent(Operation::Overwrite);
        i.removed_data_files = vec![data_file(&base, "test/a.parquet", 1)];
        i.added_data_files = vec![data_file(&base, "test/x.parquet", 1)];
        let mut producer = MergingSnapshotProducer::new(i);
        let mut commit = producer.apply(&table).await.unwrap();
        let snapshot = added_snapshot(&mut commit);

        let list = table.manifest_list_reader(&snapshot).load().await.unwrap();
        for m in list.entries() {
            if m.added_snapshot_id == snapshot.snapshot_id() {
                assert!(producer.owned_artifacts.paths.contains(&m.manifest_path));
            }
        }
        assert!(
            producer
                .owned_artifacts
                .paths
                .contains(snapshot.manifest_list())
        );
        // One rewrite, one added manifest, one manifest list.
        assert_eq!(producer.owned_artifacts.paths.len(), 3);
    }

    #[tokio::test]
    async fn test_delete_files_rejected_on_v1_table() {
        let table = make_v1_table();
        let mut i = intent(Operation::Overwrite);
        i.added_delete_files = vec![delete_file(&table, "test/d-deletes.parquet")];
        let err = MergingSnapshotProducer::new(i)
            .apply(&table)
            .await
            .err()
            .expect("v1 tables cannot hold delete files");
        assert_eq!(err.kind(), ErrorKind::DataInvalid);
    }

    /// A deletion vector for `data_path`: one blob of a Puffin file, located
    /// by offset and size.
    fn deletion_vector(table: &Table, path: &str, data_path: &str, offset: i64) -> DataFile {
        DataFileBuilder::default()
            .content(DataContentType::PositionDeletes)
            .file_path(path.to_string())
            .file_format(DataFileFormat::Puffin)
            .file_size_in_bytes(200)
            .record_count(1)
            .partition_spec_id(table.metadata().default_partition_spec_id())
            .partition(Struct::from_iter([Some(Literal::long(300))]))
            .referenced_data_file(Some(data_path.to_string()))
            .content_offset(Some(offset))
            .content_size_in_bytes(Some(10))
            .build()
            .unwrap()
    }

    fn equality_delete_file(table: &Table, path: &str) -> DataFile {
        DataFileBuilder::default()
            .content(DataContentType::EqualityDeletes)
            .file_path(path.to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(50)
            .record_count(1)
            .partition_spec_id(table.metadata().default_partition_spec_id())
            .partition(Struct::from_iter([Some(Literal::long(300))]))
            .equality_ids(Some(vec![1]))
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn test_deletion_vector_rejected_on_v2_table() {
        let table = make_v2_minimal_table();
        let mut i = intent(Operation::Overwrite);
        i.added_delete_files = vec![deletion_vector(
            &table,
            "test/dv.puffin",
            "test/d.parquet",
            4,
        )];
        let err = MergingSnapshotProducer::new(i)
            .apply(&table)
            .await
            .err()
            .expect("v2 tables cannot hold deletion vectors");
        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert!(err.message().contains("test/dv.puffin"));
    }

    #[tokio::test]
    async fn test_position_delete_file_rejected_on_v3_table() {
        use crate::transaction::tests::make_v3_minimal_table;

        let table = make_v3_minimal_table();
        let mut i = intent(Operation::Overwrite);
        i.added_delete_files = vec![delete_file(&table, "test/d-deletes.parquet")];
        let err = MergingSnapshotProducer::new(i)
            .apply(&table)
            .await
            .err()
            .expect("v3 position deletes must be deletion vectors");
        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert!(err.message().contains("test/d-deletes.parquet"));
    }

    /// v3 still accepts equality delete files and deletion vectors.
    #[tokio::test]
    async fn test_v3_accepts_equality_deletes_and_deletion_vectors() {
        use crate::transaction::tests::make_v3_minimal_table;

        let table = make_v3_minimal_table();
        let mut i = intent(Operation::Overwrite);
        i.added_delete_files = vec![
            equality_delete_file(&table, "test/eq.parquet"),
            deletion_vector(&table, "test/dv.puffin", "test/d.parquet", 4),
        ];
        let mut commit = MergingSnapshotProducer::new(i).apply(&table).await.unwrap();
        let snapshot = added_snapshot(&mut commit);
        assert_eq!(
            snapshot
                .summary()
                .additional_properties
                .get("added-delete-files")
                .unwrap(),
            "2"
        );
    }

    /// Two deletion vectors share one Puffin file. Removing one marks only
    /// that blob's entry `Deleted`; the other stays `Existing`.
    #[tokio::test]
    async fn test_remove_one_deletion_vector_keeps_others_in_same_puffin_file() {
        use crate::transaction::tests::make_v3_minimal_table;

        let base = make_v3_minimal_table();
        let dv_a = deletion_vector(&base, "test/dvs.puffin", "test/a.parquet", 4);
        let dv_b = deletion_vector(&base, "test/dvs.puffin", "test/b.parquet", 14);

        let mut add = intent(Operation::Overwrite);
        add.added_data_files = vec![data_file(&base, "test/a.parquet", 1)];
        add.added_delete_files = vec![dv_a.clone(), dv_b.clone()];
        let mut commit = MergingSnapshotProducer::new(add)
            .apply(&base)
            .await
            .unwrap();
        let table = crate::test_utils::with_snapshot(&base, added_snapshot(&mut commit));

        let mut remove = intent(Operation::Delete);
        remove.removed_delete_files = vec![dv_a.clone()];
        let mut commit = MergingSnapshotProducer::new(remove)
            .apply(&table)
            .await
            .unwrap();
        let snapshot = added_snapshot(&mut commit);

        let list = table.manifest_list_reader(&snapshot).load().await.unwrap();
        let rewritten = list
            .entries()
            .iter()
            .find(|m| {
                m.added_snapshot_id == snapshot.snapshot_id()
                    && m.content == ManifestContentType::Deletes
            })
            .expect("the delete manifest is rewritten");
        let manifest = table.manifest_reader().read(rewritten).await.unwrap();
        let mut entries: Vec<_> = manifest
            .entries()
            .iter()
            .map(|e| (e.status(), e.data_file().content_offset()))
            .collect();
        entries.sort_by_key(|(_, offset)| *offset);
        assert_eq!(entries, vec![
            (ManifestStatus::Deleted, dv_a.content_offset()),
            (ManifestStatus::Existing, dv_b.content_offset()),
        ]);
        let summary = &snapshot.summary().additional_properties;
        assert_eq!(summary.get("removed-delete-files").unwrap(), "1");
        assert_eq!(summary.get("total-delete-files").unwrap(), "1");
        assert_eq!(summary.get("manifests-created").unwrap(), "1");
        assert_eq!(summary.get("manifests-kept").unwrap(), "1");
        assert_eq!(summary.get("manifests-replaced").unwrap(), "1");
    }

    /// Removing a data file on v3 also marks its deletion vector `Deleted`,
    /// even though the intent names no delete files. A DV for another data
    /// file in the same Puffin file stays `Existing`, and a removed data file
    /// without a DV is fine under `fail_missing_delete_paths`.
    #[tokio::test]
    async fn test_remove_data_file_also_removes_its_deletion_vector() {
        use crate::test_utils::with_snapshot;
        use crate::transaction::tests::make_v3_minimal_table;

        let base = make_v3_minimal_table();
        let dv_a = deletion_vector(&base, "test/dvs.puffin", "test/a.parquet", 4);
        let dv_b = deletion_vector(&base, "test/dvs.puffin", "test/b.parquet", 14);

        let mut add = intent(Operation::Overwrite);
        add.added_data_files = vec![
            data_file(&base, "test/a.parquet", 1),
            data_file(&base, "test/b.parquet", 1),
            data_file(&base, "test/c.parquet", 1),
        ];
        add.added_delete_files = vec![dv_a.clone(), dv_b.clone()];
        let mut commit = MergingSnapshotProducer::new(add)
            .apply(&base)
            .await
            .unwrap();
        let table = with_snapshot(&base, added_snapshot(&mut commit));

        let mut remove = intent(Operation::Delete);
        remove.removed_data_files = vec![
            data_file(&base, "test/a.parquet", 1),
            data_file(&base, "test/c.parquet", 1),
        ];
        let mut commit = MergingSnapshotProducer::new(remove)
            .apply(&table)
            .await
            .unwrap();
        let snapshot = added_snapshot(&mut commit);

        let list = table.manifest_list_reader(&snapshot).load().await.unwrap();
        let rewritten_deletes = list
            .entries()
            .iter()
            .find(|m| {
                m.added_snapshot_id == snapshot.snapshot_id()
                    && m.content == ManifestContentType::Deletes
            })
            .expect("the delete manifest is rewritten for the dangling DV");
        let manifest = table
            .manifest_reader()
            .read(rewritten_deletes)
            .await
            .unwrap();
        let mut entries: Vec<_> = manifest
            .entries()
            .iter()
            .map(|e| (e.status(), e.data_file().referenced_data_file()))
            .collect();
        entries.sort_by_key(|(_, data)| data.clone());
        assert_eq!(entries, vec![
            (ManifestStatus::Deleted, Some("test/a.parquet".to_string())),
            (ManifestStatus::Existing, Some("test/b.parquet".to_string())),
        ]);

        let summary = &snapshot.summary().additional_properties;
        assert_eq!(summary.get("deleted-data-files").unwrap(), "2");
        assert_eq!(summary.get("removed-delete-files").unwrap(), "1");
        assert_eq!(summary.get("total-data-files").unwrap(), "1");
        assert_eq!(summary.get("total-delete-files").unwrap(), "1");
        assert_eq!(summary.get("manifests-created").unwrap(), "2");
        assert_eq!(summary.get("manifests-kept").unwrap(), "0");
        assert_eq!(summary.get("manifests-replaced").unwrap(), "2");
    }

    /// With missing-file failures off, a file removed by a concurrent commit
    /// is skipped and the attempt commits; nothing is rewritten for it.
    #[tokio::test]
    async fn test_missing_removed_file_is_skipped_when_not_failing() {
        let base = make_v2_minimal_table();
        let table = append_to(&base, vec![data_file(&base, "test/a.parquet", 1)]).await;

        let mut i = intent(Operation::Delete);
        i.removed_data_files = vec![data_file(&base, "test/nope.parquet", 1)];
        i.fail_missing_delete_paths = false;
        let mut producer = MergingSnapshotProducer::new(i);
        let mut commit = producer.apply(&table).await.unwrap();
        let snapshot = added_snapshot(&mut commit);

        let list = table.manifest_list_reader(&snapshot).load().await.unwrap();
        assert!(
            list.entries()
                .iter()
                .all(|m| m.added_snapshot_id != snapshot.snapshot_id())
        );
        assert_eq!(producer.manifest_counter, 0);
        let summary = &snapshot.summary().additional_properties;
        assert_eq!(summary.get("total-data-files").unwrap(), "1");
        assert!(!summary.contains_key("deleted-data-files"));
    }

    /// A concurrent format upgrade invalidates both caches: the rewrite, whose
    /// entries were written without v2 sequence numbers, and the added
    /// manifest, whose entries must now inherit one.
    #[tokio::test]
    async fn test_rewrite_and_added_manifest_are_redone_when_format_version_changes() {
        use crate::spec::FormatVersion;

        let base = make_v1_table();
        let table = append_to(&base, vec![
            data_file(&base, "test/a.parquet", 1),
            data_file(&base, "test/b.parquet", 1),
        ])
        .await;

        let table = with_bucket_partition_spec(table);
        let mut new_file = data_file(&table, "test/y.parquet", 1);
        new_file.partition = Struct::from_iter([Some(Literal::long(300)), Some(Literal::int(3))]);
        let mut i = intent(Operation::Overwrite);
        i.removed_data_files = vec![data_file(&base, "test/a.parquet", 1)];
        i.added_data_files = vec![new_file, data_file(&base, "test/x.parquet", 1)];
        let mut producer = MergingSnapshotProducer::new(i);
        let mut first = producer.apply(&table).await.unwrap();
        let first = added_snapshot(&mut first);
        assert_eq!(producer.manifest_counter, 3);

        let metadata = table
            .metadata()
            .clone()
            .into_builder(None)
            .upgrade_format_version(FormatVersion::V2)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let upgraded = table
            .clone()
            .into_builder()
            .metadata(metadata)
            .build()
            .unwrap();

        let mut second = producer.apply(&upgraded).await.unwrap();
        let second = added_snapshot(&mut second);
        assert_eq!(producer.manifest_counter, 6);

        let own_paths = |list: std::sync::Arc<crate::spec::ManifestList>, snapshot_id: i64| {
            let mut p: Vec<_> = list
                .entries()
                .iter()
                .filter(|m| m.added_snapshot_id == snapshot_id)
                .map(|m| m.manifest_path.clone())
                .collect();
            p.sort();
            p
        };
        let first_list = table.manifest_list_reader(&first).load().await.unwrap();
        let second_list = upgraded.manifest_list_reader(&second).load().await.unwrap();
        let first_paths = own_paths(first_list, first.snapshot_id());
        let second_paths = own_paths(second_list.clone(), second.snapshot_id());
        assert_eq!(first_paths.len(), 3);
        assert_eq!(second_paths.len(), 3);
        assert!(first_paths.iter().all(|p| !second_paths.contains(p)));

        // Under v2 the added entry inherits the new sequence number, while the
        // rewritten entries keep the v1 data's sequence number 0.
        for m in second_list
            .entries()
            .iter()
            .filter(|m| m.added_snapshot_id == second.snapshot_id())
        {
            let manifest = upgraded.manifest_reader().read(m).await.unwrap();
            for entry in manifest.entries() {
                let expected = if entry.status() == ManifestStatus::Added {
                    second.sequence_number()
                } else {
                    0
                };
                assert_eq!(
                    entry.sequence_number(),
                    Some(expected),
                    "{}",
                    entry.file_path()
                );
            }
        }
    }

    /// A manifest left with only `Deleted` entries by an earlier snapshot is
    /// dropped by the next commit; the one this commit writes is kept.
    #[tokio::test]
    async fn test_delete_only_manifest_from_earlier_snapshot_is_dropped() {
        use crate::test_utils::with_snapshot;

        let base = make_v2_minimal_table();
        let table = append_to(&base, vec![data_file(&base, "test/a.parquet", 1)]).await;

        let mut remove = intent(Operation::Delete);
        remove.removed_data_files = vec![data_file(&base, "test/a.parquet", 1)];
        let mut commit = MergingSnapshotProducer::new(remove)
            .apply(&table)
            .await
            .unwrap();
        let s1 = added_snapshot(&mut commit);
        let s1_summary = &s1.summary().additional_properties;
        assert_eq!(s1_summary.get("manifests-created").unwrap(), "1");
        assert_eq!(s1_summary.get("manifests-kept").unwrap(), "0");
        assert_eq!(s1_summary.get("manifests-replaced").unwrap(), "1");
        let s1_list = table.manifest_list_reader(&s1).load().await.unwrap();
        assert_eq!(s1_list.entries().len(), 1);
        assert_eq!(s1_list.entries()[0].deleted_files_count, Some(1));
        assert_eq!(s1_list.entries()[0].existing_files_count, Some(0));
        let table = with_snapshot(&table, s1);

        let mut add = intent(Operation::Append);
        add.added_data_files = vec![data_file(&base, "test/b.parquet", 1)];
        let mut commit = MergingSnapshotProducer::new(add)
            .apply(&table)
            .await
            .unwrap();
        let s2 = added_snapshot(&mut commit);
        let s2_list = table.manifest_list_reader(&s2).load().await.unwrap();
        assert_eq!(s2_list.entries().len(), 1);
        assert_eq!(s2_list.entries()[0].added_snapshot_id, s2.snapshot_id());
        let s2_summary = &s2.summary().additional_properties;
        assert_eq!(s2_summary.get("total-data-files").unwrap(), "1");
        assert_eq!(s2_summary.get("manifests-created").unwrap(), "1");
        assert_eq!(s2_summary.get("manifests-kept").unwrap(), "0");
        assert_eq!(s2_summary.get("manifests-replaced").unwrap(), "0");
    }
}
