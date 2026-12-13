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

use std::sync::Arc;

use super::ManifestList;
use crate::encryption::{EncryptedInputFile, EncryptionManager};
use crate::error::Result;
use crate::io::FileIO;
use crate::io::object_cache::ObjectCache;
use crate::spec::{SnapshotRef, TableMetadataRef};
use crate::{Error, ErrorKind};

/// A manifest list reader that encapsulates the logic for loading, parsing and caching a
/// [`ManifestList`] from a snapshot.
#[derive(Debug)]
pub struct ManifestListReader {
    snapshot: SnapshotRef,
    file_io: FileIO,
    table_metadata: TableMetadataRef,
    encryption_manager: Option<Arc<EncryptionManager>>,
    object_cache: Arc<ObjectCache>,
}

impl ManifestListReader {
    pub(crate) fn new(
        snapshot: SnapshotRef,
        file_io: FileIO,
        table_metadata: TableMetadataRef,
        encryption_manager: Option<Arc<EncryptionManager>>,
        object_cache: Arc<ObjectCache>,
    ) -> Self {
        Self {
            snapshot,
            file_io,
            table_metadata,
            encryption_manager,
            object_cache,
        }
    }

    /// Returns the [`ManifestList`] for this snapshot, loading it only if the reader's cache does
    /// not already hold it.
    ///
    /// The returned manifest list may be shared with the cache and other readers.
    pub async fn load(&self) -> Result<Arc<ManifestList>> {
        self.object_cache
            .get_or_load_manifest_list(self.manifest_list_location()?, self.load_uncached())
            .await
    }

    fn manifest_list_location(&self) -> Result<&str> {
        self.snapshot.manifest_list().ok_or_else(|| {
            Error::new(
                ErrorKind::FeatureUnsupported,
                format!(
                    "Cannot read manifests from snapshot {}: root manifests are not supported",
                    self.snapshot.snapshot_id()
                ),
            )
        })
    }

    async fn load_uncached(&self) -> Result<ManifestList> {
        let manifest_list_content = match self.snapshot.encryption_key_id() {
            Some(key_id) => {
                let em = self.encryption_manager.as_ref().ok_or_else(|| {
                    Error::new(
                        ErrorKind::PreconditionFailed,
                        "Snapshot has encryption_key_id but no EncryptionManager configured on Table",
                    )
                })?;
                let key_metadata = em.decrypt_manifest_list_key_metadata(key_id).await?;
                let input = self.file_io.new_input(self.manifest_list_location()?)?;
                EncryptedInputFile::new(input, key_metadata).read().await?
            }
            None => {
                self.file_io
                    .new_input(self.manifest_list_location()?)?
                    .read()
                    .await?
            }
        };
        ManifestList::parse_with_version(
            &manifest_list_content,
            self.table_metadata.format_version(),
        )
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use super::ManifestListReader;
    use crate::encryption::kms::MemoryKeyManagementClient;
    use crate::encryption::{EncryptionManager, SensitiveBytes};
    use crate::io::FileIO;
    use crate::io::object_cache::ObjectCache;
    use crate::spec::{
        FormatVersion, ManifestContentType, Operation, Snapshot, SnapshotRef, Summary,
        TableMetadata, TableMetadataRef,
    };
    use crate::test_utils::scan::TableTestFixture;

    fn encryption_test_metadata() -> TableMetadata {
        let path = format!(
            "{}/testdata/table_metadata/TableMetadataV3ValidEncryption.json",
            env!("CARGO_MANIFEST_DIR"),
        );
        let json = std::fs::read_to_string(path).unwrap();
        serde_json::from_str(&json).unwrap()
    }

    #[tokio::test]
    async fn load_manifest_list_errors_when_encrypted_but_no_manager_configured() {
        let mut metadata = encryption_test_metadata();

        let manifest_list_path = format!(
            "{}/testdata/manifests_lists/manifest-list-v3-encrypted.avro",
            env!("CARGO_MANIFEST_DIR"),
        );
        let snapshot = metadata.snapshots.get_mut(&1).unwrap();
        let mut patched = snapshot.as_ref().clone();
        patched.manifest_list = Some(manifest_list_path);
        *snapshot = Arc::new(patched);

        let snapshot_ref = metadata.current_snapshot().unwrap().clone();
        let metadata_ref = TableMetadataRef::new(metadata);

        let err = ManifestListReader::new(
            snapshot_ref,
            FileIO::new_with_fs(),
            metadata_ref,
            None,
            Arc::new(ObjectCache::with_disabled_cache()),
        )
        .load()
        .await
        .unwrap_err();
        assert_eq!(err.kind(), crate::ErrorKind::PreconditionFailed);
    }

    #[tokio::test]
    async fn load_manifest_list_decrypts_roundtrip() {
        let mut metadata = encryption_test_metadata();

        let manifest_list_path = format!(
            "{}/testdata/manifests_lists/manifest-list-v3-encrypted.avro",
            env!("CARGO_MANIFEST_DIR"),
        );
        let snapshot = metadata.snapshots.get_mut(&1).unwrap();
        let mut patched = snapshot.as_ref().clone();
        patched.manifest_list = Some(manifest_list_path);
        *snapshot = Arc::new(patched);

        let kms = MemoryKeyManagementClient::new();
        kms.add_master_key_bytes(
            "master-1",
            SensitiveBytes::new([
                0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d,
                0x0e, 0x0f,
            ]),
        )
        .unwrap();

        let mgr = EncryptionManager::builder()
            .kms_client(Arc::new(kms) as Arc<dyn crate::encryption::kms::KeyManagementClient>)
            .table_key_id("master-1")
            .encryption_keys(metadata.encryption_keys.clone())
            .build();

        let snapshot_ref = metadata.current_snapshot().unwrap().clone();
        let metadata_ref = TableMetadataRef::new(metadata);

        let manifest_list = ManifestListReader::new(
            snapshot_ref,
            FileIO::new_with_fs(),
            metadata_ref,
            Some(Arc::new(mgr)),
            Arc::new(ObjectCache::with_disabled_cache()),
        )
        .load()
        .await
        .unwrap();
        assert_eq!(manifest_list.entries().len(), 0);
    }

    #[tokio::test]
    async fn test_cached_load_ignores_schema_id() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;

        let current_snapshot = fixture.table.metadata().current_snapshot().unwrap();

        // The spec marks `schema-id` optional in every version (v1-v3), so a
        // snapshot may omit it; fetching its manifest list must not depend on the
        // schema-id being present.
        let snapshot_without_schema_id: SnapshotRef = Snapshot::builder()
            .with_snapshot_id(current_snapshot.snapshot_id())
            .with_sequence_number(current_snapshot.sequence_number())
            .with_timestamp_ms(current_snapshot.timestamp_ms())
            .with_manifest_list(current_snapshot.manifest_list().unwrap())
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::new(),
            })
            .build()
            .into();
        assert!(snapshot_without_schema_id.schema_id().is_none());
        assert!(current_snapshot.schema_id().is_some());

        // Cold miss: the schema-id-less snapshot populates the cache.
        let inserted = fixture
            .table
            .manifest_list_reader(&snapshot_without_schema_id)
            .load()
            .await
            .unwrap();
        assert_eq!(inserted.entries().len(), 1);

        // Warm hit: the original snapshot carries a schema-id but points at the same
        // manifest-list location, so it returns the same cached entry.
        let cached = fixture
            .table
            .manifest_list_reader(current_snapshot)
            .load()
            .await
            .unwrap();
        assert!(
            Arc::ptr_eq(&inserted, &cached),
            "snapshots with and without schema-id at one location must share a cache entry"
        );
    }

    #[tokio::test]
    async fn test_cached_load_serves_v1_parse_after_upgrade() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_v1_manifest_files().await;

        let current_snapshot = fixture.table.metadata().current_snapshot().unwrap();

        // The manifest list on disk is v1. The fixture table is v2, so a copy of it
        // with v1 metadata models the state before an in-place upgrade; the fixture
        // table models the state after it. `with_metadata` keeps the cache, so both
        // drive lookups at the same location through one cache.
        let mut metadata_v1 = fixture.table.metadata().clone();
        metadata_v1.format_version = FormatVersion::V1;
        let table_v1 = fixture
            .table
            .clone()
            .with_metadata(Arc::new(metadata_v1))
            .unwrap();
        assert_ne!(
            fixture.table.metadata().format_version,
            table_v1.metadata().format_version,
            "setup invariant: the two tables must differ in format version"
        );

        // Cold miss under v1 parses the v1 bytes as v1: content defaults to Data and
        // the sequence number to 0.
        let cached_under_v1 = table_v1
            .manifest_list_reader(current_snapshot)
            .load()
            .await
            .unwrap();
        let entry = cached_under_v1.entries().first().unwrap();
        assert_eq!(entry.content, ManifestContentType::Data);
        assert_eq!(entry.sequence_number, 0);

        // Warm hit under v2 at the same location returns the cached v1 parse rather
        // than reparsing the v1 bytes as v2, so the upgraded caller sees the same
        // correct content.
        let cached_under_v2 = fixture
            .table
            .manifest_list_reader(current_snapshot)
            .load()
            .await
            .unwrap();
        assert!(
            Arc::ptr_eq(&cached_under_v1, &cached_under_v2),
            "lookups at one location must share a cache entry across format versions"
        );
    }
}
