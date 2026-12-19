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
use crate::spec::{DataContentType, DataFile};
use crate::table::Table;
use crate::transaction::action::CommitStatus;
use crate::transaction::snapshot::simple::{AppendIntent, SimpleSnapshotProducer};
use crate::transaction::snapshot::validate_files_not_live;
use crate::transaction::{ActionCommit, TransactionAction};
use crate::{Error, ErrorKind};

/// FastAppendAction is a transaction action for fast append data files to the table.
#[derive(Clone)]
pub struct FastAppendAction {
    check_duplicate: bool,
    /// Overrides the commit UUID of the producer created in `new_state`.
    commit_uuid: Option<Uuid>,
    snapshot_properties: HashMap<String, String>,
    /// Free of duplicate paths; see [`Self::add_data_files`].
    added_data_files: Vec<DataFile>,
    /// Paths already in `added_data_files`.
    added_paths: HashSet<String>,
}

impl FastAppendAction {
    pub(crate) fn new() -> Self {
        Self {
            check_duplicate: true,
            commit_uuid: None,
            snapshot_properties: HashMap::default(),
            added_data_files: vec![],
            added_paths: HashSet::new(),
        }
    }

    /// Set whether to check duplicate files
    pub fn with_check_duplicate(mut self, v: bool) -> Self {
        self.check_duplicate = v;
        self
    }

    /// Add data files to the snapshot.
    ///
    /// A path added more than once keeps its first occurrence, so a manifest
    /// never references the same file twice. This is independent of the
    /// `check_duplicate`-gated check against files already in the table.
    pub fn add_data_files(mut self, data_files: impl IntoIterator<Item = DataFile>) -> Self {
        for data_file in data_files {
            if self.added_paths.insert(data_file.file_path.clone()) {
                self.added_data_files.push(data_file);
            }
        }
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

    /// Checks the parts of this action that do not depend on the table.
    fn validate(&self) -> Result<()> {
        // TODO: Allowing snapshot property setup with no added data files is a workaround.
        // We should clean it up after all necessary actions are supported.
        // For details, please refer to https://github.com/apache/iceberg-rust/issues/1548
        if self.added_data_files.is_empty() && self.snapshot_properties.is_empty() {
            return Err(Error::new(
                ErrorKind::PreconditionFailed,
                "No added data files or added snapshot properties found when write a manifest file",
            ));
        }
        if let Some(data_file) = self
            .added_data_files
            .iter()
            .find(|f| f.content_type() != DataContentType::Data)
        {
            return Err(invalid_data!(
                "Only data content type is allowed for fast append, got {:?} for {}",
                data_file.content_type(),
                data_file.file_path()
            ));
        }
        Ok(())
    }
}

#[async_trait]
impl TransactionAction for FastAppendAction {
    type State = SimpleSnapshotProducer;

    fn new_state(&self) -> SimpleSnapshotProducer {
        SimpleSnapshotProducer::new(AppendIntent {
            commit_uuid: self.commit_uuid,
            snapshot_properties: self.snapshot_properties.clone(),
            data_files: self.added_data_files.clone(),
        })
    }

    async fn commit(
        &self,
        state: &mut SimpleSnapshotProducer,
        table: &Table,
    ) -> Result<ActionCommit> {
        self.validate()?;
        if self.check_duplicate {
            validate_files_not_live(table, &self.added_data_files).await?;
        }
        state.apply(table).await
    }

    async fn cleanup(self, state: SimpleSnapshotProducer, table: &Table, status: CommitStatus) {
        state.cleanup(table, status).await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::fs;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU32, Ordering};

    use minijinja::{AutoEscape, Environment, Value, context};
    use tempfile::TempDir;
    use uuid::Uuid;

    use crate::catalog::{MockCatalog, UpdateTableResult};
    use crate::encryption::kms::MemoryKeyManagementClient;
    use crate::encryption::{SensitiveBytes, StandardKeyMetadata};
    use crate::io::FileIO;
    use crate::spec::{
        DataContentType, DataFile, DataFileBuilder, DataFileFormat, FormatVersion, Literal,
        MAIN_BRANCH, ManifestEntry, ManifestListWriter, ManifestStatus, ManifestWriterBuilder,
        SnapshotRef, Struct, TableMetadata, TableProperties,
    };
    use crate::table::Table;
    use crate::test_utils::{
        commit_with_fresh_state, data_file, make_encrypted_table, test_runtime,
    };
    use crate::transaction::snapshot::manifest_path;
    use crate::transaction::tests::{
        make_v1_table, make_v2_minimal_table, make_v3_minimal_table, with_bucket_partition_spec,
        with_retry_properties,
    };
    use crate::transaction::{ApplyTransactionAction, FastAppendAction, Transaction};
    use crate::{
        CommitErrorKind, Error, ErrorKind, TableCommit, TableIdent, TableRequirement, TableUpdate,
    };

    fn render_template(template: &str, ctx: Value) -> String {
        let mut env = Environment::new();
        env.set_auto_escape_callback(|_| AutoEscape::None);
        env.render_str(template, ctx).unwrap()
    }

    /// Builds a table whose current snapshot's manifest list contains a data manifest
    /// followed by a delete-only manifest (one entry with `ManifestStatus::Deleted`,
    /// so `deleted_files_count > 0` while `added_files_count == existing_files_count == 0`).
    ///
    /// Returns the table plus the `manifest_path` of the delete-only manifest so callers
    /// can assert whether a subsequent append carries it forward.
    async fn make_table_with_delete_only_manifest() -> (Table, TempDir, String) {
        let tmp_dir = TempDir::new().unwrap();
        let table_location = tmp_dir.path().join("table1");
        let manifest_list_location = table_location.join("metadata/manifests_list_1.avro");
        let table_metadata_location = table_location.join("metadata/v1.json");

        let file_io = FileIO::new_with_fs();

        let template = fs::read_to_string(format!(
            "{}/testdata/example_table_metadata_v2.json",
            env!("CARGO_MANIFEST_DIR")
        ))
        .unwrap();
        // The template has two snapshots; point the current one at our manifest list.
        let metadata_json = render_template(&template, context! {
            table_location => &table_location,
            manifest_list_1_location => &manifest_list_location,
            manifest_list_2_location => &manifest_list_location,
            table_metadata_1_location => &table_metadata_location,
        });
        let table_metadata = serde_json::from_str::<TableMetadata>(&metadata_json).unwrap();

        let table = Table::builder()
            .metadata(table_metadata)
            .identifier(TableIdent::from_strs(["db", "table1"]).unwrap())
            .file_io(file_io)
            .metadata_location(table_metadata_location.to_str().unwrap())
            .runtime(test_runtime())
            .build()
            .unwrap();

        let current_snapshot = table.metadata().current_snapshot().unwrap();
        let schema = current_snapshot.schema(table.metadata()).unwrap();
        let partition_spec = table.metadata().default_partition_spec();

        let next_manifest_file = |location: &str| {
            table
                .file_io()
                .new_output(format!(
                    "{}/metadata/manifest_{}.avro",
                    location,
                    Uuid::new_v4()
                ))
                .unwrap()
        };
        let table_location_str = table_location.to_str().unwrap().to_string();

        // Data manifest: one Added data file.
        let mut data_writer = ManifestWriterBuilder::new(
            next_manifest_file(&table_location_str),
            Some(current_snapshot.snapshot_id()),
            schema.clone(),
            partition_spec.as_ref().clone(),
        )
        .build_v2_data();
        data_writer
            .add_entry(
                ManifestEntry::builder()
                    .status(ManifestStatus::Added)
                    .data_file(
                        DataFileBuilder::default()
                            .partition_spec_id(0)
                            .content(DataContentType::Data)
                            .file_path(format!("{table_location_str}/data.parquet"))
                            .file_format(DataFileFormat::Parquet)
                            .file_size_in_bytes(100)
                            .record_count(1)
                            .partition(Struct::from_iter([Some(Literal::long(100))]))
                            .build()
                            .unwrap(),
                    )
                    .build(),
            )
            .unwrap();
        let data_manifest = data_writer.write_manifest_file().await.unwrap();

        // Delete-only manifest: a single Deleted entry, nothing added or existing.
        let mut delete_writer = ManifestWriterBuilder::new(
            next_manifest_file(&table_location_str),
            Some(current_snapshot.snapshot_id()),
            schema.clone(),
            partition_spec.as_ref().clone(),
        )
        .build_v2_data();
        delete_writer
            .add_delete_entry(
                ManifestEntry::builder()
                    .status(ManifestStatus::Deleted)
                    .sequence_number(0)
                    .file_sequence_number(0)
                    .data_file(
                        DataFileBuilder::default()
                            .partition_spec_id(0)
                            .content(DataContentType::Data)
                            .file_path(format!("{table_location_str}/removed.parquet"))
                            .file_format(DataFileFormat::Parquet)
                            .file_size_in_bytes(100)
                            .record_count(1)
                            .partition(Struct::from_iter([Some(Literal::long(100))]))
                            .build()
                            .unwrap(),
                    )
                    .build(),
            )
            .unwrap();
        let delete_manifest = delete_writer.write_manifest_file().await.unwrap();
        let delete_manifest_path = delete_manifest.manifest_path.clone();

        // Sanity: the delete manifest really is delete-only.
        assert!(delete_manifest.has_deleted_files());
        assert!(!delete_manifest.has_added_files());
        assert!(!delete_manifest.has_existing_files());

        let mut manifest_list_writer = ManifestListWriter::v2(
            table
                .file_io()
                .new_output(current_snapshot.manifest_list())
                .unwrap()
                .writer()
                .await
                .unwrap(),
            current_snapshot.snapshot_id(),
            current_snapshot.parent_snapshot_id(),
            current_snapshot.sequence_number(),
        );
        manifest_list_writer
            .add_manifests(vec![data_manifest, delete_manifest].into_iter())
            .unwrap();
        manifest_list_writer.close().await.unwrap();

        (table, tmp_dir, delete_manifest_path)
    }

    /// Regression test for #2148: a `fast_append` must carry delete-only manifests
    /// forward into the new snapshot. Dropping them lets the files they mark as
    /// removed reappear as live data on the next append.
    #[tokio::test]
    async fn test_fast_append_preserves_delete_only_manifest() {
        let (table, _tmp_dir, delete_manifest_path) = make_table_with_delete_only_manifest().await;

        // Append a new data file via the public transaction API.
        let new_file = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path(format!("{}/appended.parquet", table.metadata().location()))
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(1)
            .partition_spec_id(table.metadata().default_partition_spec_id())
            .partition(Struct::from_iter([Some(Literal::long(100))]))
            .build()
            .unwrap();

        let tx = Transaction::new(&table);
        let action = tx.fast_append().add_data_files(vec![new_file]);
        let mut action_commit = commit_with_fresh_state(action, &table).await.unwrap();
        let updates = action_commit.take_updates();

        let new_snapshot: SnapshotRef = if let TableUpdate::AddSnapshot { snapshot } = &updates[0] {
            SnapshotRef::new(snapshot.clone())
        } else {
            unreachable!("first update of a fast append should be AddSnapshot")
        };

        let manifest_list = table
            .manifest_list_reader(&new_snapshot)
            .load()
            .await
            .unwrap();

        assert!(
            manifest_list
                .entries()
                .iter()
                .any(|m| m.manifest_path == delete_manifest_path),
            "delete-only manifest {delete_manifest_path} was dropped from the new snapshot's \
             manifest list; the files it removed would reappear as live data"
        );
    }

    /// Load the data files written by a single-manifest fast-append commit.
    async fn committed_data_files(table: &Table, updates: &[TableUpdate]) -> Vec<DataFile> {
        let TableUpdate::AddSnapshot { snapshot } = &updates[0] else {
            unreachable!("first update is always AddSnapshot")
        };
        let manifest_list = table
            .manifest_list_reader(&SnapshotRef::new(snapshot.clone()))
            .load()
            .await
            .unwrap();
        assert_eq!(1, manifest_list.entries().len());
        table
            .manifest_reader()
            .read(&manifest_list.entries()[0])
            .await
            .unwrap()
            .entries()
            .iter()
            .map(|entry| entry.data_file().clone())
            .collect()
    }

    #[tokio::test]
    async fn test_fast_append_writes_encrypted_manifest() {
        let table = make_encrypted_table().await;
        assert!(
            table.encryption_manager().is_some(),
            "fixture table should have an EncryptionManager"
        );

        let new_file = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path("memory:///table/data/00000.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .partition(Struct::empty())
            .record_count(100)
            .file_size_in_bytes(4096)
            .partition_spec_id(table.metadata().default_partition_spec_id())
            .build()
            .unwrap();

        let tx = Transaction::new(&table);
        let action = tx.fast_append().add_data_files(vec![new_file]);
        let mut action_commit = commit_with_fresh_state(action, &table).await.unwrap();
        let updates = action_commit.take_updates();

        let new_snapshot: SnapshotRef = updates
            .iter()
            .find_map(|u| match u {
                TableUpdate::AddSnapshot { snapshot } => Some(SnapshotRef::new(snapshot.clone())),
                _ => None,
            })
            .expect("a fast append should emit an AddSnapshot update");

        let manifest_list_key_metadata = table
            .encryption_manager()
            .unwrap()
            .decrypt_manifest_list_key_metadata(new_snapshot.encryption_key_id().unwrap())
            .await
            .unwrap();
        let manifest_list_size = table
            .file_io()
            .new_input(new_snapshot.manifest_list())
            .unwrap()
            .metadata()
            .await
            .unwrap()
            .size;
        assert_eq!(
            manifest_list_key_metadata.file_length(),
            Some(manifest_list_size)
        );

        let manifest_list = table
            .manifest_list_reader(&new_snapshot)
            .load()
            .await
            .unwrap();
        let manifest_file = manifest_list
            .entries()
            .iter()
            .find(|m| m.added_files_count.unwrap_or(0) > 0)
            .expect("new snapshot should carry the appended data manifest");

        // The manifest list entry must carry decodable key metadata.
        let key_metadata_bytes = manifest_file
            .key_metadata
            .as_ref()
            .expect("encrypted manifest must record key metadata");
        let key_metadata = StandardKeyMetadata::decode(key_metadata_bytes)
            .expect("recorded key metadata must decode as StandardKeyMetadata");
        let manifest_size = table
            .file_io()
            .new_input(&manifest_file.manifest_path)
            .unwrap()
            .metadata()
            .await
            .unwrap()
            .size;
        assert_eq!(key_metadata.file_length(), Some(manifest_size));
        assert_eq!(manifest_file.manifest_length, manifest_size as i64);

        // The reader self-decrypts using the recorded key metadata and must
        // recover the entry we appended. Because the read goes through the
        // decryption path, this succeeding also proves the bytes
        // on disk were genuinely encrypted (not silently written as plaintext).
        let manifest = table.manifest_reader().read(manifest_file).await.unwrap();
        assert_eq!(manifest.entries().len(), 1);
        assert_eq!(
            manifest.entries()[0].data_file().file_path(),
            "memory:///table/data/00000.parquet"
        );
    }

    #[tokio::test]
    async fn test_fast_append_rejects_delete_files() {
        let table = make_v2_minimal_table();
        let delete_file = DataFileBuilder::default()
            .content(DataContentType::EqualityDeletes)
            .file_path("test/1-deletes.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(1)
            .partition_spec_id(table.metadata().default_partition_spec_id())
            .partition(Struct::from_iter([Some(Literal::long(300))]))
            .equality_ids(Some(vec![1]))
            .build()
            .unwrap();

        let tx = Transaction::new(&table);
        let action = tx.fast_append().add_data_files(vec![delete_file]);
        let err = commit_with_fresh_state(action, &table)
            .await
            .err()
            .expect("delete files must be rejected");
        assert_eq!(err.kind(), ErrorKind::DataInvalid);
    }

    #[tokio::test]
    async fn test_empty_data_append_action() {
        let table = make_v2_minimal_table();
        let tx = Transaction::new(&table);
        let action = tx.fast_append().add_data_files(vec![]);
        assert!(commit_with_fresh_state(action, &table).await.is_err());
    }

    /// A `fast_append` must write the manifest list and the manifest
    /// files under the `write.metadata.path` prefix when configured,
    /// rather than the default `<location>/metadata` directory.
    #[tokio::test]
    async fn test_fast_append_honors_write_metadata_path() {
        let base = make_v2_minimal_table();
        let metadata_root = format!("{}/custom-meta", base.metadata().location());
        let metadata = base
            .metadata()
            .clone()
            .into_builder(None)
            .set_properties(HashMap::from([(
                "write.metadata.path".to_string(),
                metadata_root.clone(),
            )]))
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let table = base.into_builder().metadata(metadata).build().unwrap();

        let data_file = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path(format!("{}/data/1.parquet", table.metadata().location()))
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(1)
            .partition_spec_id(table.metadata().default_partition_spec_id())
            .partition(Struct::from_iter([Some(Literal::long(300))]))
            .build()
            .unwrap();

        let tx = Transaction::new(&table);
        let action = tx.fast_append().add_data_files(vec![data_file]);
        let mut action_commit = commit_with_fresh_state(action, &table).await.unwrap();
        let updates = action_commit.take_updates();

        let new_snapshot: SnapshotRef = if let TableUpdate::AddSnapshot { snapshot } = &updates[0] {
            SnapshotRef::new(snapshot.clone())
        } else {
            unreachable!("first update of a fast append should be AddSnapshot")
        };

        let prefix = format!("{metadata_root}/");

        // Manifest list
        assert!(
            new_snapshot.manifest_list().starts_with(prefix.as_str()),
            "manifest list {} not under configured write.metadata.path {metadata_root}",
            new_snapshot.manifest_list()
        );

        // Manifest files
        let manifest_list = table
            .manifest_list_reader(&new_snapshot)
            .load()
            .await
            .unwrap();
        assert!(
            !manifest_list.entries().is_empty(),
            "expected at least one manifest entry"
        );
        for entry in manifest_list.entries() {
            assert!(
                entry.manifest_path.starts_with(prefix.as_str()),
                "manifest {} not under configured write.metadata.path {metadata_root}",
                entry.manifest_path
            );
        }
    }

    #[tokio::test]
    async fn test_set_snapshot_properties() {
        let table = make_v2_minimal_table();
        let tx = Transaction::new(&table);

        let mut snapshot_properties = HashMap::new();
        snapshot_properties.insert("key".to_string(), "val".to_string());

        let data_file = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path("test/1.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(1)
            .partition_spec_id(table.metadata().default_partition_spec_id())
            .partition(Struct::from_iter([Some(Literal::long(300))]))
            .build()
            .unwrap();

        let action = tx
            .fast_append()
            .set_snapshot_properties(snapshot_properties)
            .add_data_files(vec![data_file]);
        let mut action_commit = commit_with_fresh_state(action, &table).await.unwrap();
        let updates = action_commit.take_updates();

        // Check customized properties is contained in snapshot summary properties.
        let new_snapshot = if let TableUpdate::AddSnapshot { snapshot } = &updates[0] {
            snapshot
        } else {
            unreachable!()
        };
        assert_eq!(
            new_snapshot
                .summary()
                .additional_properties
                .get("key")
                .unwrap(),
            "val"
        );
    }

    /// See `testdata/manifests_lists/README.md`.
    const FIXTURE_MASTER_KEY_ID: &str = "master-1";
    const FIXTURE_MASTER_KEY_BYTES: [u8; 16] = [
        0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e,
        0x0f,
    ];

    async fn make_v3_encrypted_table() -> Table {
        let json = fs::read_to_string(format!(
            "{}/testdata/table_metadata/TableMetadataV3ValidEncryption.json",
            env!("CARGO_MANIFEST_DIR")
        ))
        .unwrap();
        let metadata = serde_json::from_str::<TableMetadata>(&json).unwrap();

        let kms = MemoryKeyManagementClient::new();
        kms.add_master_key_bytes(
            FIXTURE_MASTER_KEY_ID,
            SensitiveBytes::new(FIXTURE_MASTER_KEY_BYTES),
        )
        .unwrap();

        let file_io = FileIO::new_with_memory();

        let manifest_list_bytes = fs::read(format!(
            "{}/testdata/manifests_lists/manifest-list-v3-encrypted.avro",
            env!("CARGO_MANIFEST_DIR")
        ))
        .unwrap();
        let parent_manifest_list = metadata.current_snapshot().unwrap().manifest_list();
        file_io
            .new_output(parent_manifest_list)
            .unwrap()
            .write(manifest_list_bytes.into())
            .await
            .unwrap();

        Table::builder()
            .metadata(metadata)
            .metadata_location("memory:///table/metadata/v1.json")
            .identifier(TableIdent::from_strs(["ns1", "enc"]).unwrap())
            .file_io(file_io)
            .kms_client(Arc::new(kms))
            .runtime(test_runtime())
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn test_commit_with_encryption_adds_keys_and_records_snapshot_key_id() {
        let table = make_v3_encrypted_table().await;

        let data_file = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path("test/1.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(1)
            .partition_spec_id(table.metadata().default_partition_spec_id())
            .partition(Struct::empty())
            .build()
            .unwrap();

        let tx = Transaction::new(&table);
        let action = tx.fast_append().add_data_files(vec![data_file]);
        let mut action_commit = commit_with_fresh_state(action, &table).await.unwrap();
        let updates = action_commit.take_updates();

        let added_key_ids: Vec<String> = updates
            .iter()
            .filter_map(|u| match u {
                TableUpdate::AddEncryptionKey { encryption_key } => {
                    Some(encryption_key.key_id().to_string())
                }
                _ => None,
            })
            .collect();
        assert!(!added_key_ids.is_empty(), "got {updates:?}");

        // Encryption keys are added before the snapshot, so it isn't updates[0] here.
        let new_snapshot = updates
            .iter()
            .find_map(|u| match u {
                TableUpdate::AddSnapshot { snapshot } => Some(snapshot),
                _ => None,
            })
            .expect("commit should add a snapshot");

        let snapshot_key_id = new_snapshot
            .encryption_key_id()
            .expect("encrypted snapshot should record its manifest-list key id");
        assert!(
            added_key_ids.iter().any(|id| id == snapshot_key_id),
            "snapshot key id {snapshot_key_id} not in added keys {added_key_ids:?}"
        );

        let new_snapshot_ref: SnapshotRef = Arc::new(new_snapshot.clone());
        let manifest_list = table
            .manifest_list_reader(&new_snapshot_ref)
            .load()
            .await
            .expect("newly written encrypted manifest list should decrypt and parse");
        assert_eq!(
            manifest_list.entries().len(),
            1,
            "append should record exactly the one new data manifest"
        );
    }

    #[tokio::test]
    async fn test_snapshot_properties_cannot_override_computed_metrics() {
        // A user-supplied snapshot property must not shadow a computed metric key
        // such as `added-data-files`. Matching iceberg-java, the computed value
        // wins, so the summary reflects the real count and a bad value can neither
        // corrupt the summary nor panic total computation (see #2184-adjacent fix).
        let table = make_v2_minimal_table();
        let tx = Transaction::new(&table);

        let mut snapshot_properties = HashMap::new();
        // Both a benign-but-wrong value and a non-integer value collide with
        // computed metric keys; neither should reach the final summary.
        snapshot_properties.insert("added-data-files".to_string(), "9999".to_string());
        snapshot_properties.insert("added-records".to_string(), "not-a-number".to_string());

        let data_file = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path("test/1.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(1)
            .partition_spec_id(table.metadata().default_partition_spec_id())
            .partition(Struct::from_iter([Some(Literal::long(300))]))
            .build()
            .unwrap();

        let action = tx
            .fast_append()
            .set_snapshot_properties(snapshot_properties)
            .add_data_files(vec![data_file]);
        // Must not panic during total computation.
        let mut action_commit = commit_with_fresh_state(action, &table).await.unwrap();
        let updates = action_commit.take_updates();

        let new_snapshot = if let TableUpdate::AddSnapshot { snapshot } = &updates[0] {
            snapshot
        } else {
            unreachable!()
        };
        let props = &new_snapshot.summary().additional_properties;

        // Computed metric wins over the user's colliding values.
        assert_eq!(
            props.get("added-data-files").unwrap(),
            "1",
            "computed added-data-files must override the user-supplied value"
        );
        assert_eq!(
            props.get("added-records").unwrap(),
            "1",
            "computed added-records must override the user-supplied non-integer value"
        );
    }

    #[tokio::test]
    async fn test_snapshot_summary_records_writer_identity() {
        let table = make_v2_minimal_table();
        let tx = Transaction::new(&table);

        let snapshot_properties = HashMap::from([
            ("key".to_string(), "val".to_string()),
            ("iceberg-version".to_string(), "caller".to_string()),
        ]);

        let action = tx
            .fast_append()
            .set_snapshot_properties(snapshot_properties);
        let mut action_commit = commit_with_fresh_state(action, &table).await.unwrap();
        let updates = action_commit.take_updates();

        let new_snapshot = if let TableUpdate::AddSnapshot { snapshot } = &updates[0] {
            snapshot
        } else {
            unreachable!()
        };
        let props = &new_snapshot.summary().additional_properties;
        let version = env!("CARGO_PKG_VERSION");

        assert_eq!(
            props.get("iceberg-version").unwrap(),
            &format!("Apache Iceberg Rust {version}")
        );
        assert_eq!(props.get("key").unwrap(), "val");
    }

    #[tokio::test]
    async fn test_append_snapshot_properties() {
        let table = make_v2_minimal_table();
        let tx = Transaction::new(&table);

        let mut snapshot_properties = HashMap::new();
        snapshot_properties.insert("key".to_string(), "val".to_string());

        let action = tx
            .fast_append()
            .set_snapshot_properties(snapshot_properties);
        let mut action_commit = commit_with_fresh_state(action, &table).await.unwrap();
        let updates = action_commit.take_updates();

        // Check customized properties is contained in snapshot summary properties.
        let new_snapshot = if let TableUpdate::AddSnapshot { snapshot } = &updates[0] {
            snapshot
        } else {
            unreachable!()
        };
        assert_eq!(
            new_snapshot
                .summary()
                .additional_properties
                .get("key")
                .unwrap(),
            "val"
        );
    }

    #[tokio::test]
    async fn test_fast_append_file_with_incompatible_partition_value() {
        let table = make_v2_minimal_table();
        let tx = Transaction::new(&table);
        let action = tx.fast_append();

        // check add data file with incompatible partition value
        let data_file = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path("test/3.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(1)
            .partition_spec_id(table.metadata().default_partition_spec_id())
            .partition(Struct::from_iter([Some(Literal::string("test"))]))
            .build()
            .unwrap();

        let action = action.add_data_files(vec![data_file.clone()]);

        assert!(commit_with_fresh_state(action, &table).await.is_err());
    }

    #[tokio::test]
    async fn test_fast_append_dedupes_intra_batch_duplicate_paths() {
        let table = make_v2_minimal_table();
        let tx = Transaction::new(&table);

        let make_file = |size: u64, records: u64| {
            DataFileBuilder::default()
                .content(DataContentType::Data)
                .file_path("test/dup.parquet".to_string())
                .file_format(DataFileFormat::Parquet)
                .file_size_in_bytes(size)
                .record_count(records)
                .partition_spec_id(table.metadata().default_partition_spec_id())
                .partition(Struct::from_iter([Some(Literal::long(1))]))
                .build()
                .unwrap()
        };

        // Same path three times, across two `add_data_files` calls: the manifest
        // keeps a single entry, the first one.
        let action = tx
            .fast_append()
            .add_data_files(vec![make_file(100, 10), make_file(200, 20)])
            .add_data_files(vec![make_file(300, 30)]);
        let mut action_commit = commit_with_fresh_state(action, &table).await.unwrap();
        let files = committed_data_files(&table, &action_commit.take_updates()).await;
        assert_eq!(1, files.len());
        assert_eq!(100, files[0].file_size_in_bytes());
    }

    #[tokio::test]
    async fn test_fast_append_dedupes_regardless_of_check_duplicate_flag() {
        let table = make_v2_minimal_table();
        let tx = Transaction::new(&table);

        let make_file = || {
            DataFileBuilder::default()
                .content(DataContentType::Data)
                .file_path("test/dup.parquet".to_string())
                .file_format(DataFileFormat::Parquet)
                .file_size_in_bytes(100)
                .record_count(10)
                .partition_spec_id(table.metadata().default_partition_spec_id())
                .partition(Struct::from_iter([Some(Literal::long(1))]))
                .build()
                .unwrap()
        };

        // `check_duplicate` only gates the cross-snapshot check; intra-batch dedupe runs regardless.
        let action = tx
            .fast_append()
            .with_check_duplicate(false)
            .add_data_files(vec![make_file(), make_file()]);
        let mut action_commit = commit_with_fresh_state(action, &table).await.unwrap();
        let files = committed_data_files(&table, &action_commit.take_updates()).await;
        assert_eq!(1, files.len());
    }

    #[tokio::test]
    async fn test_fast_append() {
        let table = make_v2_minimal_table();
        let tx = Transaction::new(&table);
        let action = tx.fast_append();

        let data_file = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path("test/3.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(1)
            .partition_spec_id(table.metadata().default_partition_spec_id())
            .partition(Struct::from_iter([Some(Literal::long(300))]))
            .build()
            .unwrap();

        let action = action.add_data_files(vec![data_file.clone()]);
        let mut action_commit = commit_with_fresh_state(action, &table).await.unwrap();
        let updates = action_commit.take_updates();
        let requirements = action_commit.take_requirements();

        // check updates and requirements
        assert!(
            matches!((&updates[0],&updates[1]), (TableUpdate::AddSnapshot { snapshot },TableUpdate::SetSnapshotRef { reference,ref_name }) if snapshot.snapshot_id() == reference.snapshot_id && ref_name == MAIN_BRANCH)
        );
        assert_eq!(
            vec![
                TableRequirement::UuidMatch {
                    uuid: table.metadata().uuid()
                },
                TableRequirement::RefSnapshotIdMatch {
                    r#ref: MAIN_BRANCH.to_string(),
                    snapshot_id: table.metadata().current_snapshot_id
                }
            ],
            requirements
        );

        // check manifest list
        let new_snapshot: SnapshotRef = if let TableUpdate::AddSnapshot { snapshot } = &updates[0] {
            SnapshotRef::new(snapshot.clone())
        } else {
            unreachable!()
        };
        let manifest_list = table
            .manifest_list_reader(&new_snapshot)
            .load()
            .await
            .unwrap();
        assert_eq!(1, manifest_list.entries().len());
        assert_eq!(
            manifest_list.entries()[0].sequence_number,
            new_snapshot.sequence_number()
        );

        // check manifest
        let manifest = table
            .manifest_reader()
            .read(&manifest_list.entries()[0])
            .await
            .unwrap();
        assert_eq!(1, manifest.entries().len());
        assert_eq!(
            new_snapshot.sequence_number(),
            manifest.entries()[0]
                .sequence_number()
                .expect("Inherit sequence number by load manifest")
        );

        assert_eq!(
            new_snapshot.snapshot_id(),
            manifest.entries()[0].snapshot_id().unwrap()
        );
        assert_eq!(data_file, *manifest.entries()[0].data_file());
    }

    #[tokio::test]
    async fn test_fast_append_groups_files_by_partition_spec() {
        for table in [
            make_v1_table(),
            make_v2_minimal_table(),
            make_v3_minimal_table(),
        ] {
            let metadata = table
                .metadata()
                .clone()
                .into_builder(None)
                .set_properties(HashMap::from([(
                    TableProperties::PROPERTY_WRITE_PARTITION_SUMMARY_LIMIT.to_string(),
                    "2".to_string(),
                )]))
                .unwrap()
                .build()
                .unwrap()
                .metadata;
            let table = table.into_builder().metadata(metadata).build().unwrap();
            let table = with_bucket_partition_spec(table)
                .into_builder()
                .metadata_location(
                    "s3://bucket/test/location/metadata/00000-9c12d441-03fe-4693-9a96-a0705ddf69c1.metadata.json",
                )
                .build()
                .unwrap();
            let old_file = DataFileBuilder::default()
                .content(DataContentType::Data)
                .file_path("test/old.parquet".to_string())
                .file_format(DataFileFormat::Parquet)
                .file_size_in_bytes(100)
                .record_count(1)
                .partition_spec_id(0)
                .partition(Struct::from_iter([Some(Literal::long(300))]))
                .build()
                .unwrap();
            let mut other_old_file = old_file.clone();
            other_old_file.file_path = "test/other-old.parquet".to_string();
            let mut new_file = old_file.clone();
            new_file.file_path = "test/new.parquet".to_string();
            new_file.partition_spec_id = table.metadata().default_partition_spec_id();
            new_file.partition =
                Struct::from_iter([Some(Literal::long(300)), Some(Literal::int(3))]);

            let action = Transaction::new(&table).fast_append().add_data_files(vec![
                new_file.clone(),
                old_file.clone(),
                other_old_file.clone(),
            ]);
            let mut commit = commit_with_fresh_state(action, &table).await.unwrap();
            let table = TableCommit::builder()
                .ident(table.identifier().clone())
                .updates(commit.take_updates())
                .requirements(commit.take_requirements())
                .build()
                .apply(table)
                .unwrap();
            let snapshot = table.metadata().current_snapshot().unwrap();
            let list = table.manifest_list_reader(snapshot).load().await.unwrap();
            let mut files_by_spec = Vec::new();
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
                files_by_spec.push((manifest_file.partition_spec_id, files));
            }
            let mut expected = vec![
                (0, vec![old_file.clone(), other_old_file]),
                (new_file.partition_spec_id, vec![new_file.clone()]),
            ];
            if let Some(mut row_id) = snapshot.first_row_id() {
                for (_, files) in &mut expected {
                    for file in files {
                        file.first_row_id = Some(row_id.try_into().unwrap());
                        row_id += file.record_count;
                    }
                }
            }
            assert_eq!(files_by_spec, expected);

            let expected_summary = HashMap::from([
                ("added-data-files".to_string(), "3".to_string()),
                ("added-records".to_string(), "3".to_string()),
                ("added-files-size".to_string(), "300".to_string()),
                ("changed-partition-count".to_string(), "2".to_string()),
                ("total-data-files".to_string(), "3".to_string()),
                ("total-delete-files".to_string(), "0".to_string()),
                ("total-records".to_string(), "3".to_string()),
                ("total-files-size".to_string(), "300".to_string()),
                ("total-position-deletes".to_string(), "0".to_string()),
                ("total-equality-deletes".to_string(), "0".to_string()),
                (
                    "partitions.x=300".to_string(),
                    "added-data-files=2,added-files-size=200,added-records=2".to_string(),
                ),
                (
                    "partitions.x=300/y_bucket=3".to_string(),
                    "added-data-files=1,added-files-size=100,added-records=1".to_string(),
                ),
                (
                    "iceberg-version".to_string(),
                    format!("Apache Iceberg Rust {}", env!("CARGO_PKG_VERSION")),
                ),
            ]);
            let mut actual_summary = snapshot.summary().additional_properties.clone();
            for (key, value) in &mut actual_summary {
                if key.starts_with("partitions.") {
                    let mut metrics = value.split(',').collect::<Vec<_>>();
                    metrics.sort_unstable();
                    *value = metrics.join(",");
                }
            }
            assert_eq!(actual_summary, expected_summary);
        }
    }

    #[tokio::test]
    async fn test_fast_append_validates_non_default_partition_type() {
        let table = with_bucket_partition_spec(make_v2_minimal_table());
        let data_file = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path("test/invalid.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(1)
            .partition_spec_id(0)
            .partition(Struct::from_iter([
                Some(Literal::long(300)),
                Some(Literal::int(3)),
            ]))
            .build()
            .unwrap();
        let action = Transaction::new(&table)
            .fast_append()
            .add_data_files(vec![data_file]);
        let err = commit_with_fresh_state(action, &table)
            .await
            .err()
            .expect("partition must match the file's spec");
        assert_eq!(
            (err.kind(), err.to_string()),
            (
                ErrorKind::DataInvalid,
                "DataInvalid, context: { file_path: test/invalid.parquet, partition_spec_id: 0 } => Partition value is not compatible with partition type".to_string()
            )
        );
    }

    /// Two writers append concurrently. Writer A starts from S0, but writer B
    /// commits S1 first, so A's first attempt fails the `RefSnapshotIdMatch`
    /// requirement and A rebases onto S1 to commit S2.
    ///
    /// The producer state survives the retry: A's manifest is written once and
    /// reused, while parent, sequence number, manifest list and summary are
    /// recomputed against S1 (see #3418).
    #[tokio::test]
    async fn test_fast_append_retry_rebases_onto_concurrent_commit() {
        let (s1, s2) = rebase_onto_concurrent_commit(make_v2_minimal_table()).await;
        assert_eq!(s1.first_row_id(), None);
        assert_eq!(s2.first_row_id(), None);
    }

    /// On a v3 table the retry must also move the row range: S2's first row id
    /// is S1's `next_row_id`, not S0's.
    #[tokio::test]
    async fn test_fast_append_retry_rebases_row_range_onto_concurrent_commit() {
        let (s1, s2) = rebase_onto_concurrent_commit(make_v3_minimal_table()).await;

        // B's single-row file takes row 0 in S1, so A's file starts at row 1.
        assert_eq!(s1.row_range(), Some((0, 1)));
        assert_eq!(s2.row_range(), Some((1, 1)));
    }

    /// What the mock catalog does with one `update_table` call.
    #[derive(Clone, Copy, Debug)]
    enum CatalogReply {
        /// Applies the commit.
        Commit,
        /// Rejects it as a retryable conflict.
        Conflict,
        /// Rejects it as a retryable conflict, and the next `load_table` fails
        /// once with a retryable error.
        ConflictThenLoadFails,
        /// Fails with an error of this kind, retryable or not.
        Fail(ErrorKind, bool),
        /// Applies the commit and returns metadata the transaction cannot
        /// load: a v3 table with an encryption key, and no KMS client.
        CommitWithUnloadableMetadata,
    }

    fn catalog_error(kind: ErrorKind, retryable: bool) -> Error {
        Error::new(kind, <&str>::from(kind)).with_retryable(retryable)
    }

    /// The files one fast append wrote across its attempts.
    struct AppendFiles {
        table: Table,
        manifest: String,
        /// The manifest list submitted by each attempt, in order.
        manifest_lists: Vec<String>,
    }

    impl AppendFiles {
        fn all(&self) -> Vec<String> {
            let mut all = self.manifest_lists.clone();
            all.push(self.manifest.clone());
            all
        }

        /// The written files that still exist, in the order of `all`.
        async fn existing(&self) -> Vec<String> {
            let mut existing = vec![];
            for path in self.all() {
                if self.table.file_io().exists(&path).await.unwrap() {
                    existing.push(path);
                }
            }
            existing
        }
    }

    /// Commits one fast append through a catalog that answers its attempts
    /// with `replies`, in order, allowing `replies.len() - 1` retries.
    /// Returns the commit's result, the catalog's table afterwards, and the
    /// files the append wrote.
    async fn commit_fast_append(
        replies: Vec<CatalogReply>,
    ) -> (crate::Result<Table>, Table, AppendFiles) {
        let retries = (replies.len() - 1).to_string();
        // A runtime of its own, so that no task is alive on it once the
        // cleanup `commit` spawned has finished.
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        let s0 = with_retry_properties(make_v2_minimal_table(), &retries)
            .into_builder()
            .runtime(crate::Runtime::new(&runtime))
            .metadata_location(
                "memory:///table/metadata/00000-9c12d441-03fe-4693-9a96-a0705ddf69c1.metadata.json",
            )
            .build()
            .unwrap();

        let current = Arc::new(std::sync::Mutex::new(s0.clone()));
        let load_fails = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut catalog = MockCatalog::new();
        let (load, fail_load) = (current.clone(), load_fails.clone());
        catalog.expect_load_table().returning_st(move |_| {
            let result = if fail_load.swap(false, Ordering::SeqCst) {
                Err(catalog_error(ErrorKind::Unexpected, true))
            } else {
                Ok(load.lock().unwrap().clone())
            };
            Box::pin(async move { result })
        });
        let manifest_lists = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (submitted, base, calls) = (manifest_lists.clone(), current.clone(), AtomicU32::new(0));
        catalog
            .expect_update_table()
            .times(1..=replies.len())
            .returning_st(move |mut commit| {
                let updates = commit.take_updates();
                submitted
                    .lock()
                    .unwrap()
                    .extend(updates.iter().filter_map(|u| match u {
                        TableUpdate::AddSnapshot { snapshot } => {
                            Some(snapshot.manifest_list().to_string())
                        }
                        _ => None,
                    }));
                let commit = TableCommit::builder()
                    .ident(commit.identifier().clone())
                    .updates(updates)
                    .requirements(commit.take_requirements())
                    .build();
                let mut current = base.lock().unwrap();
                let apply = || {
                    commit
                        .apply(current.clone())
                        .inspect(|applied| *current = applied.clone())
                };
                let result = match replies[calls.fetch_add(1, Ordering::SeqCst) as usize] {
                    CatalogReply::Commit => apply().and_then(|t| UpdateTableResult::from_table(&t)),
                    CatalogReply::CommitWithUnloadableMetadata => apply().and_then(|applied| {
                        let metadata = applied
                            .metadata()
                            .clone()
                            .into_builder(None)
                            .upgrade_format_version(FormatVersion::V3)?
                            .set_properties(HashMap::from([(
                                TableProperties::PROPERTY_ENCRYPTION_KEY_ID.to_string(),
                                "key".to_string(),
                            )]))?
                            .build()?
                            .metadata;
                        Ok(UpdateTableResult::builder()
                            .metadata_location(applied.metadata_location_result()?)
                            .metadata(Arc::new(metadata))
                            .build())
                    }),
                    CatalogReply::Conflict => Err(catalog_error(
                        ErrorKind::Commit(CommitErrorKind::Conflict),
                        true,
                    )),
                    CatalogReply::ConflictThenLoadFails => {
                        load_fails.store(true, Ordering::SeqCst);
                        Err(catalog_error(
                            ErrorKind::Commit(CommitErrorKind::Conflict),
                            true,
                        ))
                    }
                    CatalogReply::Fail(kind, retryable) => Err(catalog_error(kind, retryable)),
                };
                Box::pin(async move { result })
            });

        let commit_uuid = Uuid::now_v7();
        let tx = Transaction::new(&s0);
        let tx = tx
            .fast_append()
            .set_commit_uuid(commit_uuid)
            .add_data_files(vec![data_file(&s0, "test/a.parquet", 1)])
            .apply(tx)
            .unwrap();
        let result = tx.commit(&catalog).await;
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while runtime.metrics().num_alive_tasks() > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("cleanup did not finish");
        runtime.shutdown_background();

        let manifest_lists = manifest_lists.lock().unwrap().clone();
        let catalog_table = current.lock().unwrap().clone();
        let files = AppendFiles {
            manifest: manifest_path(&s0, commit_uuid, 0).unwrap(),
            table: s0,
            manifest_lists,
        };
        (result, catalog_table, files)
    }

    /// After a commit, the manifest list of an earlier attempt is deleted; the
    /// committed one and its manifest are kept. A retryable error is retried
    /// whatever its kind. A retryable `load_table` failure before the retry is
    /// retried too; the third reply only adds a retry for it and is never used.
    #[tokio::test]
    async fn test_commit_deletes_manifest_lists_of_rejected_attempts() {
        use CatalogReply::*;
        for replies in [
            vec![Conflict, Commit],
            vec![Fail(ErrorKind::Unexpected, true), Commit],
            vec![ConflictThenLoadFails, Commit, Commit],
        ] {
            let (result, catalog_table, files) = commit_fast_append(replies.clone()).await;

            assert_eq!(
                result.unwrap().metadata(),
                catalog_table.metadata(),
                "{replies:?}"
            );
            let [_, second] = files.manifest_lists.as_slice() else {
                panic!(
                    "{replies:?}: expected two submissions, got {:?}",
                    files.manifest_lists
                );
            };
            assert_eq!(
                files.existing().await,
                vec![second.clone(), files.manifest.clone()],
                "{replies:?}"
            );
        }
    }

    /// Every conflict is certain, so every file is deleted, whether the
    /// retries run out or the conflict is not retryable.
    #[tokio::test]
    async fn test_failed_commit_deletes_every_metadata_file_it_wrote() {
        use CatalogReply::*;
        for (replies, attempts) in [
            (vec![Conflict, Conflict], 2),
            (
                vec![
                    Fail(ErrorKind::Commit(CommitErrorKind::Conflict), false),
                    Commit,
                ],
                1,
            ),
        ] {
            let (result, _, files) = commit_fast_append(replies.clone()).await;

            assert_eq!(
                result.unwrap_err().kind(),
                ErrorKind::Commit(CommitErrorKind::Conflict),
                "{replies:?}"
            );
            assert_eq!(files.manifest_lists.len(), attempts, "{replies:?}");
            assert_eq!(files.existing().await, Vec::<String>::new(), "{replies:?}");
        }
    }

    /// An `update_table` error other than a conflict may follow a commit the
    /// catalog applied, and so may an `Ok` whose metadata cannot be loaded.
    /// When the last attempt ends that way, even after a conflict, the
    /// transaction deletes none of its files.
    #[tokio::test]
    async fn test_commit_deletes_nothing_after_an_uncertain_update() {
        use CatalogReply::*;
        use ErrorKind::{PreconditionFailed, Unexpected};

        for (replies, expected_error, attempts) in [
            (
                vec![Conflict, Fail(Unexpected, true)],
                (Unexpected, "Unexpected"),
                2,
            ),
            (
                vec![
                    Conflict,
                    Fail(ErrorKind::Commit(CommitErrorKind::StateUnknown), false),
                ],
                (
                    ErrorKind::Commit(CommitErrorKind::StateUnknown),
                    "CommitStateUnknown",
                ),
                2,
            ),
            (
                vec![CommitWithUnloadableMetadata, Commit],
                (
                    PreconditionFailed,
                    "Table has encryption.key-id set but no KeyManagementClient was provided to TableBuilder",
                ),
                1,
            ),
        ] {
            let (result, _, files) = commit_fast_append(replies.clone()).await;

            let error = result.unwrap_err();
            assert_eq!(
                (error.kind(), error.message()),
                expected_error,
                "{replies:?}"
            );
            assert_eq!(files.manifest_lists.len(), attempts, "{replies:?}");
            assert_eq!(files.existing().await, files.all(), "{replies:?}");
        }
    }

    #[tokio::test]
    async fn test_commit_returns_before_cleanup_deletes_finish() {
        use bytes::Bytes;
        use futures::stream::BoxStream;

        use crate::io::{
            FileIOBuilder, FileMetadata, FileRead, FileWrite, InputFile, MemoryStorage, OutputFile,
            Storage, StorageConfig, StorageFactory,
        };

        #[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
        struct StuckDeleteStorage {
            #[serde(skip)]
            inner: MemoryStorage,
        }

        #[async_trait::async_trait]
        #[typetag::serde(name = "test_stuck_delete_storage")]
        impl Storage for StuckDeleteStorage {
            async fn exists(&self, path: &str) -> crate::Result<bool> {
                self.inner.exists(path).await
            }
            async fn metadata(&self, path: &str) -> crate::Result<FileMetadata> {
                self.inner.metadata(path).await
            }
            async fn read(&self, path: &str) -> crate::Result<Bytes> {
                self.inner.read(path).await
            }
            async fn reader(&self, path: &str) -> crate::Result<Box<dyn FileRead>> {
                self.inner.reader(path).await
            }
            async fn write(&self, path: &str, bs: Bytes) -> crate::Result<()> {
                self.inner.write(path, bs).await
            }
            async fn writer(&self, path: &str) -> crate::Result<Box<dyn FileWrite>> {
                self.inner.writer(path).await
            }
            async fn delete(&self, _path: &str) -> crate::Result<()> {
                std::future::pending().await
            }
            async fn delete_prefix(&self, _path: &str) -> crate::Result<()> {
                std::future::pending().await
            }
            async fn delete_stream(&self, _paths: BoxStream<'static, String>) -> crate::Result<()> {
                std::future::pending().await
            }
            fn new_input(&self, path: &str) -> crate::Result<InputFile> {
                self.inner.new_input(path)
            }
            fn new_output(&self, path: &str) -> crate::Result<OutputFile> {
                self.inner.new_output(path)
            }
        }

        #[derive(Debug, serde::Serialize, serde::Deserialize)]
        struct StuckDeleteStorageFactory;

        #[typetag::serde(name = "test_stuck_delete_storage_factory")]
        impl StorageFactory for StuckDeleteStorageFactory {
            fn build(&self, _config: &StorageConfig) -> crate::Result<Arc<dyn Storage>> {
                Ok(Arc::new(StuckDeleteStorage::default()))
            }
        }

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        let s0 = with_retry_properties(make_v2_minimal_table(), "1")
            .into_builder()
            .file_io(FileIOBuilder::new(Arc::new(StuckDeleteStorageFactory)).build())
            .runtime(crate::Runtime::new(&runtime))
            .metadata_location(
                "memory:///table/metadata/00000-9c12d441-03fe-4693-9a96-a0705ddf69c1.metadata.json",
            )
            .build()
            .unwrap();

        let mut catalog = MockCatalog::new();
        let load = s0.clone();
        catalog
            .expect_load_table()
            .returning_st(move |_| Box::pin(std::future::ready(Ok(load.clone()))));
        let (base, calls) = (s0.clone(), AtomicU32::new(0));
        catalog.expect_update_table().returning_st(move |commit| {
            let result = if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                Err(catalog_error(
                    ErrorKind::Commit(CommitErrorKind::Conflict),
                    true,
                ))
            } else {
                commit
                    .apply(base.clone())
                    .and_then(|t| UpdateTableResult::from_table(&t))
            };
            Box::pin(std::future::ready(result))
        });

        let tx = Transaction::new(&s0);
        let tx = tx
            .fast_append()
            .add_data_files(vec![data_file(&s0, "test/a.parquet", 1)])
            .apply(tx)
            .unwrap();
        let result =
            tokio::time::timeout(std::time::Duration::from_secs(5), tx.commit(&catalog)).await;
        runtime.shutdown_background();

        assert!(result.expect("commit waited for cleanup").is_ok());
    }

    /// Runs the concurrent-append rebase scenario on `s0` and returns the
    /// snapshots committed by writer B (S1) and writer A (S2).
    async fn rebase_onto_concurrent_commit(s0: Table) -> (SnapshotRef, SnapshotRef) {
        // `TableCommit::apply` derives the next metadata location from the
        // current one, so it needs a well-formed name.
        let s0 = with_retry_properties(s0, "3")
            .into_builder()
            .metadata_location(
                "memory:///table/metadata/00000-9c12d441-03fe-4693-9a96-a0705ddf69c1.metadata.json",
            )
            .build()
            .unwrap();
        let data_file = |path: &str| {
            DataFileBuilder::default()
                .content(DataContentType::Data)
                .file_path(path.to_string())
                .file_format(DataFileFormat::Parquet)
                .file_size_in_bytes(100)
                .record_count(1)
                .partition_spec_id(s0.metadata().default_partition_spec_id())
                .partition(Struct::from_iter([Some(Literal::long(300))]))
                .build()
                .unwrap()
        };

        // Writer B commits S1 on top of S0.
        let mut b_commit = commit_with_fresh_state(
            FastAppendAction::new().add_data_files(vec![data_file("test/b.parquet")]),
            &s0,
        )
        .await
        .unwrap();
        let s1 = TableCommit::builder()
            .ident(s0.identifier().clone())
            .updates(b_commit.take_updates())
            .requirements(b_commit.take_requirements())
            .build()
            .apply(s0.clone())
            .unwrap();
        let s1_snapshot = s1.metadata().current_snapshot().unwrap().clone();

        // The catalog serves S0 to A's first attempt and S1 afterwards; every
        // update is validated against S1, so the first attempt's
        // `RefSnapshotIdMatch { snapshot_id: None }` fails with a real conflict.
        let mut mock_catalog = MockCatalog::new();
        let loads = AtomicU32::new(0);
        let (load_s0, load_s1) = (s0.clone(), s1.clone());
        mock_catalog
            .expect_load_table()
            .times(2)
            .returning_st(move |_| {
                let table = if loads.fetch_add(1, Ordering::SeqCst) == 0 {
                    load_s0.clone()
                } else {
                    load_s1.clone()
                };
                Box::pin(async move { Ok(table) })
            });
        let apply_s1 = s1.clone();
        mock_catalog
            .expect_update_table()
            .times(2)
            .returning_st(move |commit| {
                let s1 = apply_s1.clone();
                Box::pin(async move { UpdateTableResult::from_table(&commit.apply(s1)?) })
            });

        // Writer A starts from S0.
        let a_uuid = Uuid::now_v7();
        let tx = Transaction::new(&s0);
        let tx = tx
            .fast_append()
            .set_commit_uuid(a_uuid)
            .add_data_files(vec![data_file("test/a.parquet")])
            .apply(tx)
            .unwrap();
        let s2 = tx.commit(&mock_catalog).await.unwrap();
        let s2_snapshot = s2.metadata().current_snapshot().unwrap().clone();

        // S2 is rebased onto S1, not S0.
        assert_eq!(
            s2_snapshot.parent_snapshot_id(),
            Some(s1_snapshot.snapshot_id())
        );
        assert_eq!(
            s2_snapshot.sequence_number(),
            s1_snapshot.sequence_number() + 1
        );
        // The committed manifest list is A's second attempt.
        assert!(
            s2_snapshot
                .manifest_list()
                .ends_with(&format!("-1-{a_uuid}.avro")),
            "unexpected manifest list path {}",
            s2_snapshot.manifest_list()
        );

        // S2 carries B's manifest forward and adds A's. A's manifest is the one
        // written during the first attempt (counter 0), reused after rebase.
        let manifest_list = s2.manifest_list_reader(&s2_snapshot).load().await.unwrap();
        assert_eq!(manifest_list.entries().len(), 2);
        let b_manifest = manifest_list
            .entries()
            .iter()
            .find(|m| m.added_snapshot_id == s1_snapshot.snapshot_id())
            .expect("S2 should carry B's manifest forward");
        let a_manifest = manifest_list
            .entries()
            .iter()
            .find(|m| m.added_snapshot_id == s2_snapshot.snapshot_id())
            .expect("S2 should add A's manifest");
        assert!(
            a_manifest
                .manifest_path
                .ends_with(&format!("{a_uuid}-m0.avro")),
            "unexpected manifest path {}",
            a_manifest.manifest_path
        );
        assert_eq!(a_manifest.sequence_number, s2_snapshot.sequence_number());
        assert_eq!(b_manifest.sequence_number, s1_snapshot.sequence_number());

        // Summary totals are computed against S1, not S0.
        let summary = &s2_snapshot.summary().additional_properties;
        assert_eq!(summary.get("added-data-files").unwrap(), "1");
        assert_eq!(summary.get("total-data-files").unwrap(), "2");
        assert_eq!(summary.get("total-records").unwrap(), "2");

        (s1_snapshot, s2_snapshot)
    }
}
