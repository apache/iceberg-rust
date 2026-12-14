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

//! Persistent producer for append-shaped snapshot actions.

use std::collections::{BTreeMap, HashMap};

use uuid::Uuid;

use super::{
    AddedManifests, AttemptContext, OwnedArtifacts, SnapshotCommitInput, current_manifests,
    generate_snapshot_id, manifest_list_path, validate_partition_value, write_added_manifest,
    write_snapshot_commit,
};
use crate::error::{Result, invalid_data};
use crate::spec::{DataFile, ManifestContentType, ManifestFile, Operation, PartitionSpecRef};
use crate::table::Table;
use crate::transaction::ActionCommit;
use crate::transaction::action::CommitStatus;

/// What an append-shaped action asks the producer to do.
///
/// Fixed for one logical execution; the producer derives everything else from
/// it and the table of the current attempt.
pub(crate) struct AppendIntent {
    /// Overrides the generated commit UUID.
    pub commit_uuid: Option<Uuid>,
    pub snapshot_properties: HashMap<String, String>,
    /// Data files to add. The action validates them before each attempt.
    pub data_files: Vec<DataFile>,
}

/// Retry-persistent state for an append-shaped action: added data files go
/// into new manifests, and the current snapshot's manifests are carried
/// forward untouched (no filtering, no merging).
///
/// One producer lives for one logical execution of an action. It is driven
/// once per attempt via [`SimpleSnapshotProducer::apply`]: logical identity
/// (commit UUID, snapshot id) is fixed on first use, the manifests written for
/// the added files are reused across attempts while their semantic inputs are
/// unchanged, and every attempt writes a fresh manifest list under a distinct
/// path.
pub(crate) struct SimpleSnapshotProducer {
    intent: AppendIntent,
    /// Fixed when the producer is created, so every attempt shares one UUID.
    commit_uuid: Uuid,
    /// Resolved against the table on the first attempt, then stable.
    snapshot_id: Option<i64>,
    /// Incremented per attempt; distinguishes manifest-list paths.
    attempt: u64,
    /// Numbers this producer's manifests. Never reset, so reused manifests keep
    /// their paths and new ones never collide with earlier attempts.
    manifest_counter: u64,
    /// Manifests written for the added files, reused across attempts.
    added_manifests: Option<AddedManifests>,
    /// Metadata files written by this producer (manifests and every attempt's
    /// manifest list), consumed by [`SimpleSnapshotProducer::cleanup`].
    owned_artifacts: OwnedArtifacts,
}

struct DataFileGroup<'a> {
    partition_spec: PartitionSpecRef,
    data_files: Vec<&'a DataFile>,
}

impl SimpleSnapshotProducer {
    pub(crate) fn new(intent: AppendIntent) -> Self {
        Self {
            commit_uuid: intent.commit_uuid.unwrap_or_else(Uuid::now_v7),
            intent,
            snapshot_id: None,
            attempt: 0,
            manifest_counter: 0,
            added_manifests: None,
            owned_artifacts: OwnedArtifacts::default(),
        }
    }

    /// Produces the resulting manifest set for the current
    /// table and writes this attempt's snapshot.
    pub(crate) async fn apply(&mut self, table: &Table) -> Result<ActionCommit> {
        let snapshot_id = self.snapshot_id(table);

        let mut manifests = current_manifests(table).await?;
        if !self.intent.data_files.is_empty() {
            let mut ctx = AttemptContext {
                table,
                snapshot_id,
                commit_uuid: self.commit_uuid,
                manifest_counter: &mut self.manifest_counter,
                owned_artifacts: &mut self.owned_artifacts,
            };
            manifests.extend(
                Self::added_manifests(&self.intent.data_files, &mut self.added_manifests, &mut ctx)
                    .await?,
            );
        }

        let manifest_list_path = self.next_manifest_list_path(table, snapshot_id, &manifests)?;

        write_snapshot_commit(table, SnapshotCommitInput {
            snapshot_id,
            manifest_list_path,
            operation: Operation::Append,
            properties: self.intent.snapshot_properties.clone(),
            added_files: &self.intent.data_files,
            removed_files: &[],
            removed_delete_files: &[],
            manifests,
            truncate_full_table: false,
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
    /// reusable set exists for the current format version.
    async fn added_manifests(
        data_files: &[DataFile],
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

        let data_files_by_spec = validated_added_data_files(ctx.table, data_files)?;

        // TODO(#3499): roll a group over at the target manifest size, and
        // write the resulting manifests concurrently.
        let mut manifests = Vec::with_capacity(data_files_by_spec.len());
        for group in data_files_by_spec {
            let path = ctx.next_manifest_path()?;
            manifests.push(
                write_added_manifest(
                    ctx.table,
                    path,
                    ctx.snapshot_id,
                    ManifestContentType::Data,
                    group.partition_spec.spec_id(),
                    group.data_files.iter().copied(),
                )
                .await?,
            );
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

fn validated_added_data_files<'a>(
    table: &Table,
    data_files: &'a [DataFile],
) -> Result<Vec<DataFileGroup<'a>>> {
    let metadata = table.metadata();
    // BTreeMap keeps added manifests in deterministic partition spec order.
    let mut data_files_by_spec: BTreeMap<i32, Vec<&DataFile>> = BTreeMap::new();
    for data_file in data_files {
        data_files_by_spec
            .entry(data_file.partition_spec_id)
            .or_default()
            .push(data_file);
    }

    data_files_by_spec
        .into_iter()
        .map(|(spec_id, data_files)| {
            let partition_spec = metadata.partition_spec_by_id(spec_id).ok_or_else(|| {
                invalid_data!(
                    "Cannot find partition spec {} for data file {}",
                    spec_id,
                    data_files[0].file_path()
                )
            })?;
            let partition_type = partition_spec.partition_type(metadata.current_schema())?;
            for data_file in &data_files {
                validate_partition_value(data_file.partition(), &partition_type).map_err(
                    |err| {
                        err.with_context("file_path", data_file.file_path())
                            .with_context("partition_spec_id", spec_id.to_string())
                    },
                )?;
            }
            Ok(DataFileGroup {
                partition_spec: partition_spec.clone(),
                data_files,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use uuid::Uuid;

    use super::{AppendIntent, SimpleSnapshotProducer};
    use crate::spec::{
        DataContentType, DataFile, DataFileBuilder, DataFileFormat, FormatVersion, Literal,
        NestedField, PrimitiveType, Snapshot, SnapshotRef, Struct, Type, UnboundPartitionSpec,
    };
    use crate::table::Table;
    use crate::test_utils::with_snapshot;
    use crate::transaction::action::CommitStatus;
    use crate::transaction::tests::{
        make_v1_table, make_v2_minimal_table, with_bucket_partition_spec,
    };
    use crate::{ErrorKind, TableUpdate};

    fn data_file(table: &Table, path: &str) -> DataFile {
        DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path(path.to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(1)
            .partition_spec_id(table.metadata().default_partition_spec_id())
            .partition(Struct::from_iter([Some(Literal::long(300))]))
            .build()
            .unwrap()
    }

    fn producer(data_files: Vec<DataFile>) -> SimpleSnapshotProducer {
        producer_with_uuid(None, data_files)
    }

    fn producer_with_uuid(
        commit_uuid: Option<Uuid>,
        data_files: Vec<DataFile>,
    ) -> SimpleSnapshotProducer {
        SimpleSnapshotProducer::new(AppendIntent {
            commit_uuid,
            snapshot_properties: HashMap::new(),
            data_files,
        })
    }

    fn added_snapshot(commit: &mut crate::transaction::ActionCommit) -> SnapshotRef {
        commit
            .take_updates()
            .into_iter()
            .find_map(|u| match u {
                TableUpdate::AddSnapshot { snapshot } => Some(SnapshotRef::new(snapshot)),
                _ => None,
            })
            .expect("append should add a snapshot")
    }

    /// The minimal table has no current snapshot, so `current_manifests` is
    /// empty and the only manifest in the result is the one we wrote.
    #[tokio::test]
    async fn test_retry_reuses_identity_and_added_manifest() {
        let table = make_v2_minimal_table();
        let requested_uuid = Uuid::now_v7();
        let mut producer = producer_with_uuid(Some(requested_uuid), vec![data_file(
            &table,
            "test/1.parquet",
        )]);

        let mut first = producer.apply(&table).await.unwrap();
        let mut second = producer.apply(&table).await.unwrap();

        let first_snapshot = added_snapshot(&mut first);
        let second_snapshot = added_snapshot(&mut second);

        // Identity is stable across attempts.
        assert_eq!(producer.commit_uuid, requested_uuid);
        assert_eq!(first_snapshot.snapshot_id(), second_snapshot.snapshot_id());
        assert_eq!(producer.snapshot_id, Some(first_snapshot.snapshot_id()));

        // Each attempt writes its own manifest list under a distinct path.
        assert_ne!(
            first_snapshot.manifest_list(),
            second_snapshot.manifest_list()
        );
        assert!(first_snapshot.manifest_list().contains("-0-"));
        assert!(second_snapshot.manifest_list().contains("-1-"));

        // Both manifest lists point at the same, single added manifest.
        let first_list = table
            .manifest_list_reader(&first_snapshot)
            .load()
            .await
            .unwrap();
        let second_list = table
            .manifest_list_reader(&second_snapshot)
            .load()
            .await
            .unwrap();
        assert_eq!(first_list.entries().len(), 1);
        assert_eq!(second_list.entries().len(), 1);
        assert_eq!(
            first_list.entries()[0].manifest_path,
            second_list.entries()[0].manifest_path
        );
        assert_eq!(producer.manifest_counter, 1);

        // One manifest plus two manifest lists are owned.
        assert_eq!(producer.owned_artifacts.paths().len(), 3);
    }

    async fn exists(table: &Table, path: &str) -> bool {
        table.file_io().exists(path).await.unwrap()
    }

    /// Runs two attempts of one append on `table`. Returns the producer, each
    /// attempt's snapshot, and the manifest both attempts share.
    async fn two_attempts(
        table: &Table,
    ) -> (SimpleSnapshotProducer, SnapshotRef, SnapshotRef, String) {
        let mut producer = producer(vec![data_file(table, "test/1.parquet")]);
        let first = added_snapshot(&mut producer.apply(table).await.unwrap());
        let second = added_snapshot(&mut producer.apply(table).await.unwrap());
        let list = table.manifest_list_reader(&second).load().await.unwrap();
        let manifest = list.entries()[0].manifest_path.clone();
        (producer, first, second, manifest)
    }

    /// After a commit, the manifest list of the committed snapshot and the
    /// manifest it references stay; the other attempt's manifest list goes.
    /// Which attempt the catalog accepted is read from the committed table.
    #[tokio::test]
    async fn test_cleanup_after_commit_keeps_what_the_committed_snapshot_references() {
        for first_attempt_committed in [false, true] {
            let table = make_v2_minimal_table();
            let (producer, first, second, manifest) = two_attempts(&table).await;
            let (committed, discarded) = if first_attempt_committed {
                (first, second)
            } else {
                (second, first)
            };

            producer
                .cleanup(
                    &with_snapshot(&table, committed.clone()),
                    CommitStatus::Committed,
                )
                .await;

            assert!(exists(&table, committed.manifest_list()).await);
            assert!(exists(&table, &manifest).await);
            assert!(!exists(&table, discarded.manifest_list()).await);
        }
    }

    /// A manifest written under v1 is replaced when a retry finds the table
    /// upgraded. Once the retry commits, the v1 manifest is unreferenced.
    #[tokio::test]
    async fn test_cleanup_after_commit_deletes_manifests_the_retry_replaced() {
        let table = make_v1_table();
        let mut producer = producer(vec![data_file(&table, "test/1.parquet")]);
        let first = added_snapshot(&mut producer.apply(&table).await.unwrap());
        let first_list = table.manifest_list_reader(&first).load().await.unwrap();
        let v1_manifest = first_list.entries()[0].manifest_path.clone();

        let metadata = table
            .metadata()
            .clone()
            .into_builder(None)
            .upgrade_format_version(FormatVersion::V2)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let upgraded = table.clone().with_metadata(Arc::new(metadata)).unwrap();
        let second = added_snapshot(&mut producer.apply(&upgraded).await.unwrap());
        let second_list = upgraded.manifest_list_reader(&second).load().await.unwrap();
        let v2_manifest = second_list.entries()[0].manifest_path.clone();
        assert_ne!(v1_manifest, v2_manifest);

        producer
            .cleanup(
                &with_snapshot(&upgraded, second.clone()),
                CommitStatus::Committed,
            )
            .await;

        assert!(exists(&table, second.manifest_list()).await);
        assert!(exists(&table, &v2_manifest).await);
        assert!(!exists(&table, first.manifest_list()).await);
        assert!(!exists(&table, &v1_manifest).await);
    }

    #[tokio::test]
    async fn test_cleanup_after_failure_deletes_every_owned_file() {
        let table = make_v2_minimal_table();
        let (producer, first, second, manifest) = two_attempts(&table).await;
        for path in [first.manifest_list(), second.manifest_list(), &manifest] {
            assert!(exists(&table, path).await);
        }

        producer.cleanup(&table, CommitStatus::Failed).await;

        for path in [first.manifest_list(), second.manifest_list(), &manifest] {
            assert!(!exists(&table, path).await, "{path} should be deleted");
        }
    }

    /// Nothing is deleted unless the table shows which of the producer's files
    /// were committed: not when the outcome is unknown, not when the table
    /// lacks the producer's snapshot, and not when that snapshot has a manifest
    /// list the producer did not write.
    #[tokio::test]
    async fn test_cleanup_deletes_nothing_when_what_was_committed_is_not_established() {
        let base = make_v2_minimal_table();
        let (_, _, probe, _) = two_attempts(&base).await;
        let foreign = SnapshotRef::new(
            Snapshot::builder()
                .with_snapshot_id(probe.snapshot_id())
                .with_sequence_number(probe.sequence_number())
                .with_timestamp_ms(probe.timestamp_ms())
                .with_manifest_list("memory:///table/metadata/snap-not-written-here.avro")
                .with_summary(probe.summary().clone())
                .build(),
        );

        for case in [
            "unknown outcome",
            "snapshot absent",
            "foreign manifest list",
        ] {
            let table = make_v2_minimal_table();
            let (mut producer, first, second, manifest) = two_attempts(&table).await;
            let (status, terminal_table) = match case {
                "unknown outcome" => (CommitStatus::Unknown, with_snapshot(&table, second.clone())),
                "snapshot absent" => (CommitStatus::Committed, table.clone()),
                _ => {
                    // The table holds a snapshot with the producer's id whose
                    // manifest list is not one of the producer's.
                    producer.snapshot_id = Some(foreign.snapshot_id());
                    (
                        CommitStatus::Committed,
                        with_snapshot(&table, foreign.clone()),
                    )
                }
            };

            producer.cleanup(&terminal_table, status).await;

            for path in [first.manifest_list(), second.manifest_list(), &manifest] {
                assert!(exists(&table, path).await, "{case}: {path} should be kept");
            }
        }
    }

    /// The manifest's embedded schema still describes the same files after a
    /// concurrent schema change, so the manifest stays valid (as in Java).
    #[tokio::test]
    async fn test_added_manifest_is_reused_across_schema_change() {
        let table = make_v2_minimal_table();
        let mut producer = producer(vec![data_file(&table, "test/1.parquet")]);

        let mut first = producer.apply(&table).await.unwrap();
        let first_snapshot = added_snapshot(&mut first);

        // Rebase onto a table whose current schema changed.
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
        let rebased = table.clone().with_metadata(Arc::new(metadata)).unwrap();

        let mut second = producer.apply(&rebased).await.unwrap();
        let second_snapshot = added_snapshot(&mut second);

        let first_list = table
            .manifest_list_reader(&first_snapshot)
            .load()
            .await
            .unwrap();
        let second_list = rebased
            .manifest_list_reader(&second_snapshot)
            .load()
            .await
            .unwrap();
        assert_eq!(
            first_list.entries()[0].manifest_path,
            second_list.entries()[0].manifest_path
        );
        assert_eq!(producer.manifest_counter, 1);
    }

    #[tokio::test]
    async fn test_append_uses_file_spec_after_default_spec_changes() {
        let table = make_v2_minimal_table();
        let mut state = producer(vec![data_file(&table, "test/1.parquet")]);
        let first_snapshot = added_snapshot(&mut state.apply(&table).await.unwrap());
        let first_list = table
            .manifest_list_reader(&first_snapshot)
            .load()
            .await
            .unwrap();

        let rebased = with_bucket_partition_spec(table);
        let retried_snapshot = added_snapshot(&mut state.apply(&rebased).await.unwrap());
        let retried_list = rebased
            .manifest_list_reader(&retried_snapshot)
            .load()
            .await
            .unwrap();
        assert_eq!(first_list.entries(), retried_list.entries());
        assert_eq!(retried_snapshot.summary(), first_snapshot.summary());
    }

    #[tokio::test]
    async fn test_append_rejects_unknown_partition_spec() {
        let table = make_v2_minimal_table();
        let mut file = data_file(&table, "test/unknown.parquet");
        file.partition_spec_id = 123;
        let mut state = producer(vec![data_file(&table, "test/valid.parquet"), file]);
        let err = state
            .apply(&table)
            .await
            .err()
            .expect("unknown partition spec must be rejected");
        assert_eq!(
            (err.kind(), err.message()),
            (
                ErrorKind::DataInvalid,
                "Cannot find partition spec 123 for data file test/unknown.parquet"
            )
        );
        assert_eq!(state.manifest_counter, 0);
    }

    #[tokio::test]
    async fn test_retry_rejects_removed_partition_spec() {
        let table = make_v2_minimal_table();
        let old_file = data_file(&table, "test/old.parquet");
        let table = with_bucket_partition_spec(table);
        let mut new_file = data_file(&table, "test/new.parquet");
        new_file.partition = Struct::from_iter([Some(Literal::long(300)), Some(Literal::int(3))]);
        let mut state = producer(vec![new_file, old_file]);
        state.apply(&table).await.unwrap();
        let removed_manifest = &state.added_manifests.as_ref().unwrap().manifests[1];
        let expected_message = format!(
            "Cannot find partition spec {} for cached manifest {}",
            removed_manifest.partition_spec_id, removed_manifest.manifest_path
        );

        let metadata = table
            .metadata()
            .clone()
            .into_builder(None)
            .set_default_partition_spec(0)
            .unwrap()
            .remove_partition_specs(&[table.metadata().default_partition_spec_id()])
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let rebased = table.with_metadata(Arc::new(metadata)).unwrap();
        let err = state
            .apply(&rebased)
            .await
            .err()
            .expect("cached manifest's spec must still exist");
        assert_eq!(
            (err.kind(), err.message()),
            (ErrorKind::DataInvalid, expected_message.as_str())
        );
    }

    /// Per spec, a v1 manifest's entries always read with sequence number 0, so
    /// a v1 manifest written before a concurrent format upgrade cannot carry the
    /// sequence number the retry's v2 manifest list assigns. The upgrade must
    /// invalidate the cached manifest.
    #[tokio::test]
    async fn test_added_manifests_are_rewritten_when_format_version_changes() {
        let table = make_v1_table();
        let partitioned_file = data_file(&table, "test/1.parquet");
        let metadata = table
            .metadata()
            .clone()
            .into_builder(None)
            .add_default_partition_spec(UnboundPartitionSpec::builder().build())
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let table = table.with_metadata(Arc::new(metadata)).unwrap();
        let mut unpartitioned_file = partitioned_file.clone();
        unpartitioned_file.file_path = "test/2.parquet".to_string();
        unpartitioned_file.partition_spec_id = table.metadata().default_partition_spec_id();
        unpartitioned_file.partition = Struct::empty();
        let mut producer = producer(vec![unpartitioned_file.clone(), partitioned_file.clone()]);

        let mut first = producer.apply(&table).await.unwrap();
        let first_snapshot = added_snapshot(&mut first);

        // A concurrent commit upgraded the table; schema and spec are unchanged.
        let metadata = table
            .metadata()
            .clone()
            .into_builder(None)
            .upgrade_format_version(FormatVersion::V2)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let upgraded = table.clone().with_metadata(Arc::new(metadata)).unwrap();
        assert_eq!(
            upgraded.metadata().current_schema_id(),
            table.metadata().current_schema_id()
        );

        let mut second = producer.apply(&upgraded).await.unwrap();
        let second_snapshot = added_snapshot(&mut second);

        let first_list = table
            .manifest_list_reader(&first_snapshot)
            .load()
            .await
            .unwrap();
        let second_list = upgraded
            .manifest_list_reader(&second_snapshot)
            .load()
            .await
            .unwrap();
        let expected_spec_ids = vec![0, unpartitioned_file.partition_spec_id];
        for list in [&first_list, &second_list] {
            let actual_spec_ids = list
                .entries()
                .iter()
                .map(|manifest| manifest.partition_spec_id)
                .collect::<Vec<_>>();
            assert_eq!(actual_spec_ids, expected_spec_ids);
        }
        assert_eq!(producer.manifest_counter, 4);

        let mut actual_files = Vec::new();
        for (first_added, second_added) in first_list.entries().iter().zip(second_list.entries()) {
            assert_ne!(first_added.manifest_path, second_added.manifest_path);
            let manifest = upgraded.manifest_reader().read(second_added).await.unwrap();
            let files = manifest
                .entries()
                .iter()
                .map(|entry| (entry.sequence_number(), entry.data_file().clone()))
                .collect::<Vec<_>>();
            actual_files.push((second_added.partition_spec_id, files));
        }
        let sequence_number = Some(second_snapshot.sequence_number());
        let expected_files = vec![
            (0, vec![(sequence_number, partitioned_file)]),
            (unpartitioned_file.partition_spec_id, vec![(
                sequence_number,
                unpartitioned_file,
            )]),
        ];
        assert_eq!(actual_files, expected_files);
        assert_ne!(second_snapshot.sequence_number(), 0);
    }
}
