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

//! Snapshot production for transaction actions.
//!
//! Producers (see [`simple`]) own retry-persistent state: identity, reusable
//! artifacts, and the action's intent. This module holds what they share: the
//! stateless functions that translate explicit inputs into Iceberg metadata
//! and files, never select operation policy and never cache across calls, and
//! the state types every producer keeps the same way ([`AddedManifests`],
//! [`OwnedArtifacts`]).

// TODO(#1607): remove the allows once `RowDeltaAction` consumes the merging
// producer.
#[allow(dead_code)]
pub(crate) mod manifest_filter;
#[allow(dead_code)]
pub(crate) mod merging;
pub(crate) mod simple;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use futures::TryStreamExt;
use futures::stream::FuturesUnordered;
use typed_builder::TypedBuilder;
use uuid::Uuid;

use crate::error::{Result, invalid_data};
use crate::spec::{
    DataFile, DataFileFormat, FormatVersion, MAIN_BRANCH, ManifestContentType, ManifestEntry,
    ManifestFile, ManifestListWriter, ManifestStatus, ManifestWriter, ManifestWriterBuilder,
    Operation, PartitionSpecRef, SchemaRef, Snapshot, SnapshotReference, SnapshotRetention,
    SnapshotSummaryCollector, Struct, StructType, Summary, TableProperties, manifests_length,
    set_iceberg_version, update_snapshot_summaries,
};
use crate::table::Table;
use crate::transaction::ActionCommit;
use crate::transaction::action::CommitStatus;
use crate::{Error, ErrorKind, TableRequirement, TableUpdate};

/// Generates a positive snapshot id not already present in `table`.
pub(crate) fn generate_snapshot_id(table: &Table) -> i64 {
    loop {
        let (lhs, rhs) = Uuid::new_v4().as_u64_pair();
        let snapshot_id = (lhs ^ rhs) as i64 & i64::MAX;
        if table.metadata().snapshot_by_id(snapshot_id).is_none() {
            return snapshot_id;
        }
    }
}

/// Returns the metadata path for a producer-owned manifest.
///
/// `counter` must be unique per `commit_uuid` for the lifetime of the producer,
/// so that no attempt overwrites a manifest written by an earlier one.
pub(crate) fn manifest_path(table: &Table, commit_uuid: Uuid, counter: u64) -> Result<String> {
    Ok(format!(
        "{}/{}-m{}.{}",
        table.metadata().metadata_location()?,
        commit_uuid,
        counter,
        DataFileFormat::Avro
    ))
}

/// Returns the metadata path for one attempt's manifest list.
///
/// Each attempt gets a distinct `attempt` number so the path is write-once.
pub(crate) fn manifest_list_path(
    table: &Table,
    snapshot_id: i64,
    attempt: u64,
    commit_uuid: Uuid,
) -> Result<String> {
    Ok(format!(
        "{}/snap-{}-{}-{}.{}",
        table.metadata().metadata_location()?,
        snapshot_id,
        attempt,
        commit_uuid,
        DataFileFormat::Avro
    ))
}

/// Creates a manifest writer at `path`, honoring the table's format version and
/// encryption configuration, under the given schema and partition spec.
pub(crate) fn new_manifest_writer(
    table: &Table,
    path: String,
    snapshot_id: i64,
    content: ManifestContentType,
    schema: SchemaRef,
    partition_spec: PartitionSpecRef,
) -> Result<ManifestWriter> {
    let output_file = table.file_io().new_output(path)?;
    let partition_spec = partition_spec.as_ref().clone();

    let builder = if let Some(em) = table.encryption_manager() {
        ManifestWriterBuilder::new_from_encrypted(
            em.encrypt(output_file),
            Some(snapshot_id),
            schema,
            partition_spec,
        )?
    } else {
        ManifestWriterBuilder::new(output_file, Some(snapshot_id), schema, partition_spec)
    };

    match table.metadata().format_version() {
        FormatVersion::V1 => Ok(builder.build_v1()),
        FormatVersion::V2 => match content {
            ManifestContentType::Data => Ok(builder.build_v2_data()),
            ManifestContentType::Deletes => Ok(builder.build_v2_deletes()),
        },
        FormatVersion::V3 => match content {
            ManifestContentType::Data => Ok(builder.build_v3_data()),
            ManifestContentType::Deletes => Ok(builder.build_v3_deletes()),
        },
    }
}

/// Checks that a partition value is compatible with the partition type.
pub(crate) fn validate_partition_value(
    partition_value: &Struct,
    partition_type: &StructType,
) -> Result<()> {
    if partition_value.fields().len() != partition_type.fields().len() {
        return Err(invalid_data!(
            "Partition value is not compatible with partition type"
        ));
    }

    for (value, field) in partition_value.fields().iter().zip(partition_type.fields()) {
        let field = field.field_type.as_primitive_type().ok_or_else(|| {
            Error::new(
                ErrorKind::Unexpected,
                "Partition field should only be primitive type.",
            )
        })?;
        if let Some(value) = value
            && !field.compatible(&value.as_primitive_literal().unwrap())
        {
            return Err(invalid_data!(
                "Partition value is not compatible partition type"
            ));
        }
    }
    Ok(())
}

/// Returns the current snapshot's manifests that a new snapshot carries forward.
///
/// Delete-only manifests are kept too: they record which files were removed and
/// must persist across snapshots until `expire_snapshots` cleans them up.
/// Dropping them lets the removed files reappear as live data (see #2148).
pub(crate) async fn current_manifests(table: &Table) -> Result<Vec<ManifestFile>> {
    let Some(snapshot) = table.metadata().current_snapshot() else {
        return Ok(vec![]);
    };

    let manifest_list = table.manifest_list_reader(snapshot).load().await?;

    Ok(manifest_list
        .entries()
        .iter()
        .filter(|entry| {
            entry.has_added_files() || entry.has_existing_files() || entry.has_deleted_files()
        })
        .cloned()
        .collect())
}

/// What one attempt writes metadata files against: the table the attempt
/// commits to, the identity every path carries, and the counters that keep
/// paths unique across attempts.
///
/// Borrowed from the producer for one `apply`, so a helper cannot hold a stale
/// table across attempts, and every file written is recorded as owned by the
/// helper that allocates its path.
pub(crate) struct AttemptContext<'a> {
    pub(crate) table: &'a Table,
    pub(crate) snapshot_id: i64,
    pub(crate) commit_uuid: Uuid,
    /// Numbers every manifest the producer writes. Never reset, so paths never
    /// collide across attempts.
    pub(crate) manifest_counter: &'a mut u64,
    /// Metadata files the producer wrote; consumed by terminal cleanup.
    pub(crate) owned_artifacts: &'a mut OwnedArtifacts,
}

impl AttemptContext<'_> {
    pub(crate) fn format_version(&self) -> FormatVersion {
        self.table.metadata().format_version()
    }

    /// Allocates the next manifest path and records it as owned before
    /// anything is written, so a partial write is still cleaned up.
    pub(crate) fn next_manifest_path(&mut self) -> Result<String> {
        let path = manifest_path(self.table, self.commit_uuid, *self.manifest_counter)?;
        *self.manifest_counter += 1;
        self.owned_artifacts.record_manifest(path.clone());
        Ok(path)
    }
}

/// The metadata files one producer wrote across the attempts of one
/// execution: its manifests and every attempt's manifest list.
///
/// Data and delete files the action was given are not recorded here; the
/// producer does not own them.
#[derive(Default)]
pub(crate) struct OwnedArtifacts {
    /// Every path the producer allocated. A path is recorded before its file
    /// is written, so a file left by a failed write is covered too.
    paths: HashSet<String>,
    /// For each manifest list, the owned manifests it references. A manifest
    /// list also references manifests the producer carried forward; those are
    /// not owned and not recorded.
    manifests_by_list: HashMap<String, Vec<String>>,
}

impl OwnedArtifacts {
    /// Records a manifest the producer is about to write.
    fn record_manifest(&mut self, path: String) {
        self.paths.insert(path);
    }

    /// Records a manifest list the producer is about to write, together with
    /// the owned manifests among `manifests`, the entries it will hold.
    fn record_manifest_list(&mut self, path: String, manifests: &[ManifestFile]) {
        let owned = manifests
            .iter()
            .filter(|manifest| self.paths.contains(&manifest.manifest_path))
            .map(|manifest| manifest.manifest_path.clone())
            .collect();
        self.manifests_by_list.insert(path.clone(), owned);
        self.paths.insert(path);
    }

    /// Deletes the recorded files that the terminal result does not need.
    ///
    /// - [`CommitStatus::Failed`]: nothing was committed, so every file goes.
    /// - [`CommitStatus::Committed`]: `table` is the committed table. The
    ///   manifest list of the snapshot `snapshot_id` and the manifests it
    ///   references stay; files from other attempts go. If `table` does not
    ///   have that snapshot, or its manifest list is not one recorded here,
    ///   what the table references cannot be established and every file stays.
    /// - [`CommitStatus::Unknown`]: the commit may have been applied, so every
    ///   file stays.
    ///
    /// Best effort: files that cannot be deleted are logged and left for
    /// orphan file cleanup.
    async fn cleanup(self, table: &Table, snapshot_id: Option<i64>, status: CommitStatus) {
        let retained = match status {
            CommitStatus::Failed => HashSet::new(),
            CommitStatus::Committed => match self.referenced_paths(table, snapshot_id) {
                Some(retained) => retained,
                None => return,
            },
            CommitStatus::Unknown => return,
        };

        let paths: Vec<String> = self
            .paths
            .iter()
            .filter(|path| !retained.contains(path.as_str()))
            .cloned()
            .collect();
        if paths.is_empty() {
            return;
        }
        // One stream, so storage that deletes in batches (S3's DeleteObjects)
        // makes one request per batch rather than one per file.
        if let Err(error) = table
            .file_io()
            .delete_stream(futures::stream::iter(paths.clone()))
            .await
        {
            tracing::debug!(
                ?paths,
                %error,
                "Failed to delete metadata files that were not committed"
            );
        }
    }

    /// The recorded files that the snapshot `snapshot_id` of `table`
    /// references, or `None` if that cannot be established.
    fn referenced_paths(&self, table: &Table, snapshot_id: Option<i64>) -> Option<HashSet<&str>> {
        let snapshot = table.metadata().snapshot_by_id(snapshot_id?)?;
        let (manifest_list, manifests) = self
            .manifests_by_list
            .get_key_value(snapshot.manifest_list())?;
        Some(
            std::iter::once(manifest_list)
                .chain(manifests)
                .map(String::as_str)
                .collect(),
        )
    }
}

/// The manifests a producer wrote for one execution's added files.
///
/// Reusable while the table's format version is unchanged. Per spec, sequence
/// number inheritance does not apply to v1 manifests, so one written before a
/// concurrent upgrade cannot carry the v2 sequence number a retry assigns and
/// must be rewritten. The schema is not a guard: the manifest's embedded schema
/// describes the files it was written for, which do not change. Nor is the
/// default partition spec: the files name their own spec, which stays valid as
/// long as the table still has it; see [`Self::check_partition_specs`].
#[derive(TypedBuilder)]
pub(crate) struct AddedManifests {
    /// Manifests grouped by content type and partition spec.
    manifests: Vec<ManifestFile>,
    format_version: FormatVersion,
}

impl AddedManifests {
    pub(crate) fn manifests(&self) -> &[ManifestFile] {
        &self.manifests
    }

    pub(crate) fn format_version(&self) -> FormatVersion {
        self.format_version
    }

    /// Fails if a partition spec these manifests were written under is no
    /// longer in `table`: a concurrent commit removed it, so a retry rebased
    /// onto that table cannot carry them.
    pub(crate) fn check_partition_specs(&self, table: &Table) -> Result<()> {
        for manifest in &self.manifests {
            if table
                .metadata()
                .partition_spec_by_id(manifest.partition_spec_id)
                .is_none()
            {
                return Err(invalid_data!(
                    "Cannot find partition spec {} for cached manifest {}",
                    manifest.partition_spec_id,
                    manifest.manifest_path
                ));
            }
        }
        Ok(())
    }
}

struct DataFileGroup<'a> {
    partition_spec: PartitionSpecRef,
    data_files: Vec<&'a DataFile>,
}

fn validated_added_files<'a>(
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

/// Writes one manifest at `path` holding `files` as `Added` entries, all of
/// which must belong to `partition_spec_id`, and returns its manifest-list entry.
pub(crate) async fn write_added_manifest<'a>(
    table: &Table,
    path: String,
    snapshot_id: i64,
    content: ManifestContentType,
    partition_spec_id: i32,
    files: impl IntoIterator<Item = &'a DataFile>,
) -> Result<ManifestFile> {
    let metadata = table.metadata();
    let partition_spec = metadata
        .partition_spec_by_id(partition_spec_id)
        .ok_or_else(|| invalid_data!("Unknown partition spec id {partition_spec_id}"))?;

    let mut writer = new_manifest_writer(
        table,
        path,
        snapshot_id,
        content,
        metadata.current_schema().clone(),
        partition_spec.clone(),
    )?;
    let format_version = metadata.format_version();
    for file in files {
        let builder = ManifestEntry::builder()
            .status(ManifestStatus::Added)
            .data_file(file.clone());
        let entry = if format_version == FormatVersion::V1 {
            builder.snapshot_id(snapshot_id).build()
        } else {
            // For format version > 1, the snapshot id is inherited from the
            // manifest list, so a rebase does not require rewriting the manifest.
            builder.build()
        };
        writer.add_entry(entry)?;
    }
    writer.write_manifest_file().await
}

/// Fails if any of `data_files` is already live in the table's current snapshot.
///
/// Must run against each attempt's base, since a concurrent commit may have
/// added one of these files. Manifest reads go through the table's object
/// cache, so manifests unchanged by a rebase are not re-read.
pub(crate) async fn validate_files_not_live(table: &Table, data_files: &[DataFile]) -> Result<()> {
    let Some(current_snapshot) = table.metadata().current_snapshot() else {
        return Ok(());
    };

    let new_files: HashSet<&str> = data_files.iter().map(|df| df.file_path()).collect();
    if new_files.is_empty() {
        return Ok(());
    }

    let manifest_list = table.manifest_list_reader(current_snapshot).load().await?;
    let runtime = table.runtime();
    let manifest_reader = Arc::new(table.manifest_reader());
    let total_bytes = manifests_length(manifest_list.entries());

    let new_files_ref = &new_files;
    let referenced_files: Vec<String> = manifest_list
        .entries()
        .iter()
        .cloned()
        .map(|entry| {
            let manifest_reader = manifest_reader.clone();
            runtime
                .io()
                .spawn(async move { manifest_reader.read_among(&entry, total_bytes).await })
        })
        .collect::<FuturesUnordered<_>>()
        .try_fold(Vec::new(), |mut acc, manifest| async move {
            acc.extend(
                manifest?
                    .entries()
                    .iter()
                    .filter(|e| new_files_ref.contains(e.file_path()) && e.is_alive())
                    .map(|e| e.file_path().to_string()),
            );
            Ok(acc)
        })
        .await?;

    if !referenced_files.is_empty() {
        return Err(invalid_data!(
            "Cannot add files that are already referenced by table, files: {}",
            referenced_files.join(", ")
        ));
    }

    Ok(())
}

/// Builds a snapshot summary from an explicit set of file changes.
///
/// User-supplied `properties` are applied first, then the computed metrics
/// overwrite any colliding keys. This matches iceberg-java
/// (`SnapshotProducer.summary`), where computed `added-*`/`total-*` values are
/// written after user properties so a user cannot shadow them with a bad (or
/// merely wrong) value that would corrupt the snapshot summary.
fn build_summary(
    table: &Table,
    operation: Operation,
    mut properties: HashMap<String, String>,
    added_files: &[DataFile],
    removed_files: &[DataFile],
    removed_delete_files: &[DataFile],
    truncate_full_table: bool,
) -> Result<Summary> {
    let metadata = table.metadata();
    let mut collector = SnapshotSummaryCollector::default();

    collector.set_partition_summary_limit(
        metadata
            .properties()
            .get(TableProperties::PROPERTY_WRITE_PARTITION_SUMMARY_LIMIT)
            .and_then(|limit| limit.parse().ok())
            .unwrap_or(TableProperties::PROPERTY_WRITE_PARTITION_SUMMARY_LIMIT_DEFAULT),
    );

    for data_file in added_files {
        let partition_spec = metadata
            .partition_spec_by_id(data_file.partition_spec_id)
            .ok_or_else(|| {
                invalid_data!("Unknown partition spec id {}", data_file.partition_spec_id)
            })?;
        collector.add_file(
            data_file,
            metadata.current_schema().clone(),
            partition_spec.clone(),
        );
    }

    let mut schemas_by_spec = HashMap::new();
    for data_file in removed_files.iter().chain(removed_delete_files) {
        let partition_spec = metadata
            .partition_spec_by_id(data_file.partition_spec_id)
            .ok_or_else(|| {
                invalid_data!("Unknown partition spec id {}", data_file.partition_spec_id)
            })?;
        // A dropped source column keeps its type, such as a decimal's scale, only in an
        // older schema.
        let schema = schemas_by_spec
            .entry(data_file.partition_spec_id)
            .or_insert_with(|| {
                metadata
                    .schemas_iter()
                    .filter(|schema| {
                        let mut source_ids = partition_spec.fields().iter().map(|f| f.source_id);
                        source_ids.all(|id| schema.field_by_id(id).is_some())
                    })
                    .max_by_key(|schema| schema.schema_id())
                    .unwrap_or(metadata.current_schema())
                    .clone()
            });
        // The partition value keeps the literal type it was written with; the
        // summary key renders it under the type the schema declares now.
        let partition = partition_spec.resolve(schema, data_file.partition().clone())?;
        if &partition == data_file.partition() {
            collector.remove_file(data_file, schema.clone(), partition_spec.clone());
        } else {
            let mut resolved = data_file.clone();
            resolved.partition = partition;
            collector.remove_file(&resolved, schema.clone(), partition_spec.clone());
        }
    }

    properties.extend(collector.build());

    let mut summary = update_snapshot_summaries(
        Summary {
            operation,
            additional_properties: properties,
        },
        metadata.current_snapshot().map(|s| s.summary()),
        truncate_full_table,
    )?;
    // Recorded last so it also overrides a user-supplied `iceberg-version`.
    set_iceberg_version(&mut summary.additional_properties);
    Ok(summary)
}

/// Everything one attempt needs to turn a resulting manifest set into a snapshot.
///
/// The producer resolves identity (`snapshot_id`, `manifest_list_path`) and the
/// manifest set; the attempt-sensitive values (parent, sequence number, row-id
/// allocation) are read from `table` by [`write_snapshot_commit`].
pub(crate) struct SnapshotCommitInput<'a> {
    pub snapshot_id: i64,
    pub manifest_list_path: String,
    pub operation: Operation,
    pub properties: HashMap<String, String>,
    /// Data and delete files added by this commit.
    pub added_files: &'a [DataFile],
    /// Must match the data files marked Deleted by this commit, including their metrics.
    pub removed_files: &'a [DataFile],
    /// Must match the delete files marked Deleted by this commit, including their metrics.
    pub removed_delete_files: &'a [DataFile],
    pub manifests: Vec<ManifestFile>,
    /// Whether the summary resets table totals (a full-table overwrite).
    pub truncate_full_table: bool,
}

/// Writes the attempt's manifest list, assembles the snapshot, and returns the
/// resulting updates and requirements as an [`ActionCommit`].
pub(crate) async fn write_snapshot_commit(
    table: &Table,
    input: SnapshotCommitInput<'_>,
) -> Result<ActionCommit> {
    let SnapshotCommitInput {
        snapshot_id,
        manifest_list_path,
        operation,
        properties,
        added_files,
        removed_files,
        removed_delete_files,
        manifests,
        truncate_full_table,
    } = input;

    let deleted_count = |content: ManifestContentType| {
        manifests
            .iter()
            .filter(|m| m.added_snapshot_id == snapshot_id && m.content == content)
            .filter_map(|m| m.deleted_files_count)
            .map(u64::from)
            .sum::<u64>()
    };
    debug_assert_eq!(
        deleted_count(ManifestContentType::Data),
        removed_files.len() as u64,
        "deleted files must match this commit's manifest entries"
    );
    debug_assert_eq!(
        deleted_count(ManifestContentType::Deletes),
        removed_delete_files.len() as u64,
        "deleted delete files must match this commit's manifest entries"
    );

    let metadata = table.metadata();
    let parent_snapshot_id = metadata.current_snapshot_id();
    let next_seq_num = metadata.next_sequence_number();
    let first_row_id = metadata.next_row_id();

    let summary = build_summary(
        table,
        operation,
        properties,
        added_files,
        removed_files,
        removed_delete_files,
        truncate_full_table,
    )
    .map_err(|err| {
        Error::new(ErrorKind::Unexpected, "Failed to create snapshot summary.").with_source(err)
    })?;

    let raw_output = table.file_io().new_output(manifest_list_path.clone())?;
    let (writer, encrypted_output) = match table.encryption_manager() {
        Some(em) => {
            let encrypted_output = em.encrypt(raw_output);
            (
                encrypted_output.writer().await?,
                Some((em.clone(), encrypted_output)),
            )
        }
        None => (raw_output.writer().await?, None),
    };

    let mut manifest_list_writer = match metadata.format_version() {
        FormatVersion::V1 => ManifestListWriter::v1(writer, snapshot_id, parent_snapshot_id),
        FormatVersion::V2 => {
            ManifestListWriter::v2(writer, snapshot_id, parent_snapshot_id, next_seq_num)
        }
        FormatVersion::V3 => ManifestListWriter::v3(
            writer,
            snapshot_id,
            parent_snapshot_id,
            next_seq_num,
            Some(first_row_id),
        ),
    };

    manifest_list_writer.add_manifests(manifests.into_iter())?;
    let writer_next_row_id = manifest_list_writer.next_row_id();
    let file_metadata = manifest_list_writer.close().await?;

    let encryption_key_id = match encrypted_output {
        Some((em, encrypted_output)) => Some(
            em.encrypt_manifest_list_key_metadata(
                &encrypted_output.key_metadata_with_saved_file_metadata(&file_metadata),
            )
            .await?,
        ),
        None => None,
    };

    // Later than the parent and the last snapshot log entry, even when their writer had a clock
    // running ahead. After a replace, the table has no parent snapshot but keeps its log.
    let parent_ms = metadata.current_snapshot().map(|s| s.timestamp_ms());
    let last_logged_ms = metadata.history().last().map(|entry| entry.timestamp_ms());
    let now_ms = chrono::Utc::now().timestamp_millis();
    let timestamp_ms = parent_ms
        .max(last_logged_ms)
        .map_or(now_ms, |last_ms| now_ms.max(last_ms.saturating_add(1)));

    let snapshot = Snapshot::builder()
        .with_manifest_list(manifest_list_path)
        .with_snapshot_id(snapshot_id)
        .with_parent_snapshot_id(parent_snapshot_id)
        .with_sequence_number(next_seq_num)
        .with_summary(summary)
        .with_schema_id(metadata.current_schema_id())
        .with_encryption_key_id(encryption_key_id)
        .with_timestamp_ms(timestamp_ms);

    let snapshot = match writer_next_row_id {
        Some(next_row_id) => snapshot
            .with_row_range(first_row_id, next_row_id - first_row_id)
            .build(),
        None => snapshot.build(),
    };

    let mut updates: Vec<TableUpdate> = table
        .encryption_manager()
        .map(|em| {
            em.with_encryption_keys(|keys| {
                keys.values()
                    .filter(|k| metadata.encryption_key(k.key_id()).is_none())
                    .map(|k| TableUpdate::AddEncryptionKey {
                        encryption_key: k.clone(),
                    })
                    .collect()
            })
        })
        .unwrap_or_default();

    // `SetSnapshotRef` replaces the whole reference, so keep the retention of `main`, as Java does.
    let main_retention = match metadata.refs.get(MAIN_BRANCH) {
        Some(main) if main.is_branch() => main.retention.clone(),
        _ => SnapshotRetention::branch(None, None, None),
    };

    updates.extend([
        TableUpdate::AddSnapshot { snapshot },
        TableUpdate::SetSnapshotRef {
            ref_name: MAIN_BRANCH.to_string(),
            reference: SnapshotReference::new(snapshot_id, main_retention),
        },
    ]);

    let requirements = vec![
        TableRequirement::UuidMatch {
            uuid: metadata.uuid(),
        },
        TableRequirement::RefSnapshotIdMatch {
            r#ref: MAIN_BRANCH.to_string(),
            snapshot_id: parent_snapshot_id,
        },
    ];

    Ok(ActionCommit::new(updates, requirements))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use uuid::Uuid;

    use super::*;
    use crate::ErrorKind;
    use crate::spec::{
        DataContentType, DataFileBuilder, Literal, Manifest, NestedField, PartitionSpec,
        PrimitiveType, Schema, SortOrder, TableMetadataBuilder, Transform, Type,
    };
    use crate::test_utils::{append_to, data_file, with_snapshot};
    use crate::transaction::tests::make_v2_minimal_table;
    use crate::transaction::{ReplaceTableAction, Transaction};

    fn deleted_file(table: &Table) -> DataFile {
        data_file(table, "test/deleted.parquet", 2)
    }

    #[tokio::test]
    async fn test_commit_keeps_main_branch_retention() {
        let table = make_v2_minimal_table();
        let table = append_to(&table, vec![data_file(&table, "test/1.parquet", 1)]).await;
        let retention =
            SnapshotRetention::branch(Some(9), Some(3_456_000_000), Some(2_592_000_000));
        let main = SnapshotReference::new(
            table.metadata().current_snapshot_id().unwrap(),
            retention.clone(),
        );
        let metadata = table
            .metadata()
            .clone()
            .into_builder(None)
            .set_ref(MAIN_BRANCH, main)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let table = table.into_builder().metadata(metadata).build().unwrap();

        let table = append_to(&table, vec![data_file(&table, "test/2.parquet", 1)]).await;

        assert_eq!(table.metadata().refs[MAIN_BRANCH].retention, retention);
    }

    /// A table whose `main` is at a snapshot taken at `timestamp_ms`.
    async fn table_with_main_at(timestamp_ms: i64) -> Table {
        let table = make_v2_minimal_table();
        let appended = append_to(&table, vec![data_file(&table, "test/1.parquet", 1)]).await;
        let mut snapshot = appended
            .metadata()
            .current_snapshot()
            .unwrap()
            .as_ref()
            .clone();
        snapshot.timestamp_ms = timestamp_ms;
        with_snapshot(&table, Arc::new(snapshot))
    }

    #[tokio::test]
    async fn test_snapshot_after_a_parent_ahead_of_the_clock_gets_the_parent_timestamp_plus_one() {
        let parent_ms = chrono::Utc::now().timestamp_millis() + 2 * 60 * 60_000;
        let table = make_v2_minimal_table();
        let appended = append_to(&table, vec![data_file(&table, "test/1.parquet", 1)]).await;
        let mut parent = appended
            .metadata()
            .current_snapshot()
            .unwrap()
            .as_ref()
            .clone();
        parent.timestamp_ms = parent_ms;
        let main = appended.metadata().refs[MAIN_BRANCH].clone();
        // Moving `main` to an existing snapshot logs the commit time, so only the parent is ahead.
        let table = Transaction::update_table_metadata(table, &[TableUpdate::AddSnapshot {
            snapshot: parent,
        }])
        .unwrap();
        let table = Transaction::update_table_metadata(table, &[TableUpdate::SetSnapshotRef {
            ref_name: MAIN_BRANCH.to_string(),
            reference: main,
        }])
        .unwrap();
        assert!(table.metadata().history().last().unwrap().timestamp_ms() < parent_ms);

        let table = append_to(&table, vec![data_file(&table, "test/2.parquet", 1)]).await;

        assert_eq!(
            table.metadata().current_snapshot().unwrap().timestamp_ms(),
            parent_ms + 1
        );
    }

    #[tokio::test]
    async fn test_snapshot_after_a_replace_gets_the_last_logged_timestamp_plus_one() {
        let logged_ms = chrono::Utc::now().timestamp_millis() + 2 * 60 * 60_000;
        let table = table_with_main_at(logged_ms).await;
        let metadata = table.metadata();
        let replaced = ReplaceTableAction::new(&table, metadata.current_schema().as_ref().clone())
            .set_partition_spec(metadata.default_partition_spec().as_ref().clone())
            .staged_table()
            .unwrap();
        assert!(replaced.metadata().current_snapshot().is_none());

        let table = append_to(&replaced, vec![data_file(&replaced, "test/2.parquet", 1)]).await;

        assert_eq!(
            table.metadata().current_snapshot().unwrap().timestamp_ms(),
            logged_ms + 1
        );
    }

    #[tokio::test]
    async fn test_snapshot_after_an_older_parent_gets_the_current_time() {
        let table = table_with_main_at(1_555_100_955_770).await;

        let before_ms = chrono::Utc::now().timestamp_millis();
        let table = append_to(&table, vec![data_file(&table, "test/2.parquet", 1)]).await;
        let after_ms = chrono::Utc::now().timestamp_millis();

        let timestamp_ms = table.metadata().current_snapshot().unwrap().timestamp_ms();
        assert!(
            (before_ms..=after_ms).contains(&timestamp_ms),
            "{timestamp_ms} not in {before_ms}..={after_ms}"
        );
    }

    #[tokio::test]
    async fn test_validate_files_not_live_sees_files_added_by_rebase() {
        // No current snapshot: nothing is live, so nothing is a duplicate.
        let table = make_v2_minimal_table();
        let files = vec![data_file(&table, "test/dup.parquet", 1)];
        validate_files_not_live(&table, &files).await.unwrap();

        // A concurrent writer commits the same file; validating against that
        // base must detect it.
        let rebased = append_to(&table, files.clone()).await;
        let err = validate_files_not_live(&rebased, &files)
            .await
            .expect_err("file committed concurrently must be detected");
        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert!(err.message().contains("test/dup.parquet"));

        // A different file is not flagged.
        validate_files_not_live(&rebased, &[data_file(&table, "test/other.parquet", 1)])
            .await
            .unwrap();
    }

    #[test]
    fn test_metadata_paths_carry_identity_and_attempt() {
        let table = make_v2_minimal_table();
        let uuid = Uuid::nil();

        assert!(
            manifest_path(&table, uuid, 3)
                .unwrap()
                .ends_with("00000000-0000-0000-0000-000000000000-m3.avro")
        );
        assert!(
            manifest_list_path(&table, 7, 2, uuid)
                .unwrap()
                .ends_with("snap-7-2-00000000-0000-0000-0000-000000000000.avro")
        );
    }

    #[test]
    fn test_summary_counts_deleted_data_files() {
        let table = make_v2_minimal_table();
        let deleted = deleted_file(&table);

        let summary = build_summary(
            &table,
            Operation::Delete,
            HashMap::new(),
            &[],
            &[deleted],
            &[],
            false,
        )
        .unwrap();
        let properties = &summary.additional_properties;

        assert_eq!(properties.get("deleted-data-files").unwrap(), "1");
        assert_eq!(properties.get("deleted-records").unwrap(), "2");
        assert_eq!(properties.get("removed-files-size").unwrap(), "100");
    }

    /// A partition value written before its source column was promoted keeps
    /// the old literal type. The summary key renders it under the promoted
    /// type: a `float` widened to `double` prints as Java does.
    #[test]
    fn test_summary_renders_partition_value_under_promoted_type() {
        let f = |ty| Arc::new(NestedField::required(1, "f", Type::Primitive(ty)));
        let schema = |fields: Vec<_>| Schema::builder().with_fields(fields).build().unwrap();
        let base = schema(vec![f(PrimitiveType::Float)]);
        let spec = PartitionSpec::builder(base.clone())
            .add_partition_field("f", "f", Transform::Identity)
            .unwrap()
            .build()
            .unwrap();
        let table = make_v2_minimal_table();
        let metadata = TableMetadataBuilder::new(
            base,
            spec,
            SortOrder::unsorted_order(),
            table.metadata().location().to_string(),
            FormatVersion::V2,
            HashMap::from([(
                TableProperties::PROPERTY_WRITE_PARTITION_SUMMARY_LIMIT.to_string(),
                "10".to_string(),
            )]),
        )
        .unwrap()
        .add_current_schema(schema(vec![f(PrimitiveType::Double)]))
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        let table = table.into_builder().metadata(metadata).build().unwrap();
        let deleted = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path("test/deleted.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(2)
            .partition_spec_id(0)
            .partition(Struct::from_iter([Some(Literal::float(0.1_f32))]))
            .build()
            .unwrap();

        let summary = build_summary(
            &table,
            Operation::Delete,
            HashMap::new(),
            &[],
            &[deleted],
            &[],
            false,
        )
        .unwrap();

        // Not exact in f32: the widened double is rendered, as Java does.
        assert!(
            summary
                .additional_properties
                .contains_key("partitions.f=0.10000000149011612"),
            "{:?}",
            summary.additional_properties
        );
    }

    #[test]
    fn test_summary_keeps_decimal_scale_of_dropped_partition_source() {
        let decimal = PrimitiveType::Decimal {
            precision: 9,
            scale: 2,
        };
        let d = Arc::new(NestedField::required(1, "d", Type::Primitive(decimal)));
        let x = |ty| Arc::new(NestedField::required(2, "x", Type::Primitive(ty)));
        let schema = |fields: Vec<_>| Schema::builder().with_fields(fields).build().unwrap();
        let base = schema(vec![d.clone(), x(PrimitiveType::Int)]);
        let spec = PartitionSpec::builder(base.clone())
            .add_partition_field("d", "d", Transform::Identity)
            .unwrap()
            .add_partition_field("x", "x", Transform::Identity)
            .unwrap()
            .build()
            .unwrap();
        let table = make_v2_minimal_table();
        let metadata = TableMetadataBuilder::new(
            base,
            spec,
            SortOrder::unsorted_order(),
            table.metadata().location().to_string(),
            FormatVersion::V2,
            HashMap::from([(
                TableProperties::PROPERTY_WRITE_PARTITION_SUMMARY_LIMIT.to_string(),
                "10".to_string(),
            )]),
        )
        .unwrap()
        .add_current_schema(schema(vec![d, x(PrimitiveType::Long)]))
        .unwrap()
        .add_default_partition_spec(Default::default())
        .unwrap()
        .add_current_schema(schema(vec![x(PrimitiveType::Long)]))
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        let table = table.into_builder().metadata(metadata).build().unwrap();
        let deleted = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path("test/deleted.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(2)
            .partition_spec_id(0)
            .partition(Struct::from_iter([
                Some(Literal::decimal(123)),
                Some(Literal::int(5)),
            ]))
            .build()
            .unwrap();

        let summary = build_summary(
            &table,
            Operation::Delete,
            HashMap::new(),
            &[],
            &[deleted],
            &[],
            false,
        )
        .unwrap();

        assert!(
            summary
                .additional_properties
                .contains_key("partitions.d=1.23/x=5")
        );
    }

    #[cfg(debug_assertions)]
    #[tokio::test]
    #[should_panic(expected = "deleted files must match this commit's manifest entries")]
    async fn test_commit_rejects_unrecorded_deletions() {
        let table = make_v2_minimal_table();
        let deleted = deleted_file(&table);
        let snapshot_id = generate_snapshot_id(&table);

        write_snapshot_commit(&table, SnapshotCommitInput {
            snapshot_id,
            manifest_list_path: manifest_list_path(&table, snapshot_id, 0, Uuid::now_v7()).unwrap(),
            operation: Operation::Delete,
            properties: HashMap::new(),
            added_files: &[],
            removed_files: &[deleted],
            removed_delete_files: &[],
            manifests: vec![],
            truncate_full_table: false,
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn test_new_manifest_writer_uses_the_given_schema_and_spec() {
        let table = make_v2_minimal_table();
        let schema = Arc::new(
            Schema::builder()
                .with_schema_id(7)
                .with_fields(vec![
                    NestedField::required(1, "a", Type::Primitive(PrimitiveType::Long)).into(),
                ])
                .build()
                .unwrap(),
        );
        let partition_spec = Arc::new(
            PartitionSpec::builder(schema.clone())
                .with_spec_id(3)
                .add_partition_field("a", "a", Transform::Identity)
                .unwrap()
                .build()
                .unwrap(),
        );

        let commit_uuid = Uuid::now_v7();
        let snapshot_id = generate_snapshot_id(&table);
        let first = new_manifest_writer(
            &table,
            manifest_path(&table, commit_uuid, 0).unwrap(),
            snapshot_id,
            ManifestContentType::Data,
            schema.clone(),
            partition_spec.clone(),
        )
        .unwrap()
        .write_manifest_file()
        .await
        .unwrap();
        let second = new_manifest_writer(
            &table,
            manifest_path(&table, commit_uuid, 1).unwrap(),
            snapshot_id,
            ManifestContentType::Data,
            schema.clone(),
            partition_spec,
        )
        .unwrap()
        .write_manifest_file()
        .await
        .unwrap();

        assert_ne!(first.manifest_path, second.manifest_path);

        let bytes = table
            .file_io()
            .new_input(&first.manifest_path)
            .unwrap()
            .read()
            .await
            .unwrap();
        let metadata = Manifest::parse_avro(&bytes).unwrap().into_parts().1;

        // Not the table's defaults, which are schema 0 and spec 0.
        assert_eq!(metadata.schema_id(), 7);
        assert_eq!(metadata.schema().as_ref(), schema.as_ref());
        assert_eq!(metadata.partition_spec().spec_id(), 3);
        assert_eq!(first.partition_spec_id, 3);
    }
}
