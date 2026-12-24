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

//! Table API for Apache Iceberg

use std::sync::Arc;

use crate::arrow::ArrowReaderBuilder;
use crate::encryption::EncryptionManager;
use crate::encryption::kms::KeyManagementClient;
use crate::error::invalid_data;
use crate::inspect::MetadataTable;
use crate::io::FileIO;
use crate::io::object_cache::ObjectCache;
use crate::runtime::Runtime;
use crate::scan::{IncrementalAppendScanBuilder, TableScanBuilder};
use crate::spec::{
    ManifestListReader, ManifestReader, SchemaRef, SnapshotRef, TableMetadata, TableMetadataRef,
};
use crate::{Labels, Result, TableIdent};

/// Builder to create table scan.
pub struct TableBuilder {
    file_io: Option<FileIO>,
    metadata_location: Option<String>,
    metadata: Option<TableMetadataRef>,
    identifier: Option<TableIdent>,
    kms_client: Option<Arc<dyn KeyManagementClient>>,
    readonly: bool,
    disable_cache: bool,
    cache_size_bytes: Option<u64>,
    object_cache: Option<Arc<ObjectCache>>,
    runtime: Option<Runtime>,
    labels: Option<Labels>,
}

impl TableBuilder {
    pub(crate) fn new() -> Self {
        Self {
            file_io: None,
            metadata_location: None,
            metadata: None,
            identifier: None,
            kms_client: None,
            readonly: false,
            disable_cache: false,
            cache_size_bytes: None,
            object_cache: None,
            runtime: None,
            labels: None,
        }
    }

    /// required - sets the necessary FileIO to use for the table
    pub fn file_io(mut self, file_io: FileIO) -> Self {
        self.file_io = Some(file_io);
        self
    }

    /// optional - sets the tables metadata location
    pub fn metadata_location<T: Into<String>>(mut self, metadata_location: T) -> Self {
        self.metadata_location = Some(metadata_location.into());
        self
    }

    /// required - passes in the TableMetadata to use for the Table
    pub fn metadata<T: Into<TableMetadataRef>>(mut self, metadata: T) -> Self {
        self.metadata = Some(metadata.into());
        self
    }

    /// required - passes in the TableIdent to use for the Table
    pub fn identifier(mut self, identifier: TableIdent) -> Self {
        self.identifier = Some(identifier);
        self.object_cache = None;
        self
    }

    /// specifies if the Table is readonly or not (default not)
    pub fn readonly(mut self, readonly: bool) -> Self {
        self.readonly = readonly;
        self
    }

    /// specifies if the Table's metadata cache will be disabled,
    /// so that reads of Manifests and ManifestLists will never
    /// get cached.
    pub fn disable_cache(mut self) -> Self {
        self.disable_cache = true;
        self.object_cache = None;
        self
    }

    /// optionally set a non-default metadata cache size
    pub fn cache_size_bytes(mut self, cache_size_bytes: u64) -> Self {
        self.cache_size_bytes = Some(cache_size_bytes);
        self.object_cache = None;
        self
    }

    /// Set the Runtime for this table to use when spawning tasks.
    pub fn runtime(mut self, runtime: Runtime) -> Self {
        self.runtime = Some(runtime);
        self
    }

    /// optional - sets the KMS client used to unwrap keys for table encryption.
    ///
    /// If the table metadata has the `encryption.key-id` property set, a
    /// [`KeyManagementClient`] must be provided here so the table can build
    /// an [`EncryptionManager`]; otherwise [`Self::build`] will return an error.
    pub fn kms_client(mut self, kms_client: Arc<dyn KeyManagementClient>) -> Self {
        self.kms_client = Some(kms_client);
        self
    }

    /// optional - sets the labels the catalog returned with the table
    pub fn labels(mut self, labels: Labels) -> Self {
        self.labels = Some(labels);
        self
    }

    /// build the Table
    pub fn build(self) -> Result<Table> {
        let Self {
            file_io,
            metadata_location,
            metadata,
            identifier,
            kms_client,
            readonly,
            disable_cache,
            cache_size_bytes,
            object_cache,
            runtime,
            labels,
        } = self;

        let Some(file_io) = file_io else {
            return Err(invalid_data!(
                "FileIO must be provided with TableBuilder.file_io()"
            ));
        };

        let Some(metadata) = metadata else {
            return Err(invalid_data!(
                "TableMetadataRef must be provided with TableBuilder.metadata()"
            ));
        };

        let Some(identifier) = identifier else {
            return Err(invalid_data!(
                "TableIdent must be provided with TableBuilder.identifier()"
            ));
        };

        let Some(runtime) = runtime else {
            return Err(invalid_data!(
                "Runtime must be provided with TableBuilder.runtime()"
            ));
        };

        let encryption_manager =
            EncryptionManager::from_table_metadata(kms_client.as_ref(), &metadata)?;

        let object_cache = if let Some(object_cache) = object_cache {
            object_cache
        } else if disable_cache {
            Arc::new(ObjectCache::with_disabled_cache())
        } else if let Some(cache_size_bytes) = cache_size_bytes {
            Arc::new(ObjectCache::new_with_capacity(cache_size_bytes))
        } else {
            Arc::new(ObjectCache::new())
        };

        Ok(Table {
            file_io,
            metadata_location,
            metadata,
            identifier,
            readonly,
            object_cache,
            runtime,
            encryption_manager,
            labels,
        })
    }
}

/// Table represents a table in the catalog.
#[derive(Debug, Clone)]
pub struct Table {
    file_io: FileIO,
    metadata_location: Option<String>,
    metadata: TableMetadataRef,
    identifier: TableIdent,
    readonly: bool,
    object_cache: Arc<ObjectCache>,
    runtime: Runtime,
    encryption_manager: Option<Arc<EncryptionManager>>,
    labels: Option<Labels>,
}

impl Table {
    /// Sets the [`Table`] labels and returns an updated instance.
    pub(crate) fn with_labels(mut self, labels: Option<Labels>) -> Self {
        self.labels = labels;
        self
    }

    /// Returns this table bound to `runtime`, sharing its manifest cache.
    ///
    /// Tasks such as scan planning and reads are spawned on `runtime`. A table rebuilt
    /// through [`Table::builder`] starts with an empty cache.
    pub fn with_runtime(mut self, runtime: Runtime) -> Self {
        self.runtime = runtime;
        self
    }

    /// Returns a TableBuilder to build a table
    pub fn builder() -> TableBuilder {
        TableBuilder::new()
    }

    /// Converts this [`Table`] into a [`TableBuilder`] pre-populated with its current state.
    pub fn into_builder(self) -> TableBuilder {
        let cache_size_bytes = self.object_cache.cache_size_bytes();
        let (disable_cache, cache_size_bytes) = if cache_size_bytes == 0 {
            (true, None)
        } else {
            (false, Some(cache_size_bytes))
        };

        TableBuilder {
            file_io: Some(self.file_io),
            metadata_location: self.metadata_location,
            metadata: Some(self.metadata),
            identifier: Some(self.identifier),
            kms_client: self.encryption_manager.map(|em| em.kms_client().clone()),
            readonly: self.readonly,
            disable_cache,
            cache_size_bytes,
            object_cache: Some(self.object_cache),
            runtime: Some(self.runtime),
            labels: self.labels,
        }
    }

    /// Returns table identifier.
    pub fn identifier(&self) -> &TableIdent {
        &self.identifier
    }
    /// Returns current metadata.
    pub fn metadata(&self) -> &TableMetadata {
        &self.metadata
    }

    /// Returns current metadata ref.
    pub fn metadata_ref(&self) -> TableMetadataRef {
        self.metadata.clone()
    }

    /// Returns current metadata location.
    pub fn metadata_location(&self) -> Option<&str> {
        self.metadata_location.as_deref()
    }

    /// Returns current metadata location in a result.
    pub fn metadata_location_result(&self) -> Result<&str> {
        self.metadata_location.as_deref().ok_or(invalid_data!(
            "Metadata location does not exist for table: {}",
            self.identifier
        ))
    }

    /// Returns file io used in this table.
    pub fn file_io(&self) -> &FileIO {
        &self.file_io
    }

    /// Drops every manifest and manifest list cached for this table and its clones.
    pub(crate) fn invalidate_object_cache(&self) {
        self.object_cache.invalidate_all();
    }

    /// Returns the [`EncryptionManager`] for this table, if encryption is
    /// configured.
    ///
    /// A manager is present iff the table metadata has the
    /// `encryption.key-id` property set and a [`KeyManagementClient`] was
    /// supplied to the [`TableBuilder`].
    pub fn encryption_manager(&self) -> Option<&Arc<EncryptionManager>> {
        self.encryption_manager.as_ref()
    }

    /// Creates a table scan.
    pub fn scan(&self) -> TableScanBuilder<'_> {
        TableScanBuilder::new(self)
    }

    /// Creates an incremental append scan starting from the given snapshot (exclusive).
    ///
    /// Returns only data files added in APPEND snapshots after `from_snapshot_id`,
    /// up to `to_snapshot_id` or the current snapshot if `None`.
    ///
    /// If `from_snapshot_id` is `None` the scan starts from the oldest ancestor of
    /// the end snapshot, inclusive.
    ///
    /// Building fails if `from_snapshot_id` equals the end snapshot, matching Java:
    /// an exclusive range needs an ancestor of the end snapshot whose parent is the
    /// from-snapshot. Use [`Self::incremental_append_scan_inclusive`] to scan a
    /// single snapshot.
    pub fn incremental_append_scan(
        &self,
        from_snapshot_id: Option<i64>,
        to_snapshot_id: Option<i64>,
    ) -> IncrementalAppendScanBuilder<'_> {
        IncrementalAppendScanBuilder::new(self, from_snapshot_id, to_snapshot_id, false)
    }

    /// Creates an incremental append scan starting from the given snapshot (inclusive).
    ///
    /// Returns only data files added in APPEND snapshots from `from_snapshot_id` (inclusive),
    /// up to `to_snapshot_id` or the current snapshot if `None`.
    ///
    /// If `from_snapshot_id` is `None` the scan starts from the oldest ancestor of
    /// the end snapshot, inclusive, so this behaves identically to
    /// [`Self::incremental_append_scan`].
    pub fn incremental_append_scan_inclusive(
        &self,
        from_snapshot_id: Option<i64>,
        to_snapshot_id: Option<i64>,
    ) -> IncrementalAppendScanBuilder<'_> {
        IncrementalAppendScanBuilder::new(self, from_snapshot_id, to_snapshot_id, true)
    }

    /// Creates a metadata table which provides table-like APIs for inspecting metadata.
    /// See [`MetadataTable`] for more details.
    pub fn inspect(&self) -> MetadataTable<'_> {
        MetadataTable::new(self)
    }

    /// Returns the [`Runtime`] for this table.
    pub(crate) fn runtime(&self) -> &Runtime {
        &self.runtime
    }

    /// Returns the flag indicating whether the `Table` is readonly or not
    pub fn readonly(&self) -> bool {
        self.readonly
    }

    /// Returns the labels the catalog returned with the table, if any.
    ///
    /// `None` means the catalog returned no labels (or `null`); an empty labels
    /// object gives `Some` with empty `object_labels` and `fields`.
    pub fn labels(&self) -> Option<&Labels> {
        self.labels.as_ref()
    }

    /// Returns the current schema as a shared reference.
    pub fn current_schema_ref(&self) -> SchemaRef {
        self.metadata.current_schema().clone()
    }

    /// Creates a [`ManifestListReader`] for the given snapshot that shares this table's cache.
    pub fn manifest_list_reader(&self, snapshot: &SnapshotRef) -> ManifestListReader {
        ManifestListReader::new(
            snapshot.clone(),
            self.file_io.clone(),
            self.metadata.clone(),
            self.encryption_manager.clone(),
            self.object_cache.clone(),
        )
    }

    /// Creates a [`ManifestReader`] for loading manifests referenced by this table that shares
    /// this table's cache.
    ///
    /// The reader parses manifests on this table's [`Runtime::cpu`] handle, so
    /// [`ManifestReader::read`] returns an
    /// [`ErrorKind::Unexpected`](crate::ErrorKind::Unexpected) error once that
    /// runtime has shut down.
    pub fn manifest_reader(&self) -> ManifestReader {
        ManifestReader::new(
            self.file_io.clone(),
            self.runtime.clone(),
            self.object_cache.clone(),
        )
    }

    /// Create a reader for the table.
    pub fn reader_builder(&self) -> ArrowReaderBuilder {
        ArrowReaderBuilder::new(self.file_io.clone(), self.runtime().clone())
    }
}

/// `StaticTable` is a read-only table struct that can be created from a metadata file or from `TableMetaData` without a catalog.
/// It can only be used to read metadata and for table scan.
/// # Examples
///
/// ```rust, no_run
/// # use iceberg::io::FileIO;
/// # use iceberg::table::StaticTable;
/// # use iceberg::TableIdent;
/// # async fn example() {
/// let metadata_file_location = "s3://bucket_name/path/to/metadata.json";
/// let file_io = FileIO::new_with_fs();
/// let static_identifier = TableIdent::from_strs(["static_ns", "static_table"]).unwrap();
/// let static_table =
///     StaticTable::from_metadata_file(&metadata_file_location, static_identifier, file_io)
///         .await
///         .unwrap();
/// let snapshot_id = static_table
///     .metadata()
///     .current_snapshot()
///     .unwrap()
///     .snapshot_id();
/// # }
/// ```
#[derive(Debug, Clone)]
pub struct StaticTable(Table);

impl StaticTable {
    /// Creates a static table from a given `TableMetadata` and `FileIO`
    pub async fn from_metadata(
        metadata: TableMetadata,
        table_ident: TableIdent,
        file_io: FileIO,
    ) -> Result<Self> {
        let table = Table::builder()
            .metadata(metadata)
            .identifier(table_ident)
            .file_io(file_io.clone())
            .runtime(Runtime::try_current()?)
            .readonly(true)
            .build();

        Ok(Self(table?))
    }
    /// Creates a static table directly from metadata file and `FileIO`
    pub async fn from_metadata_file(
        metadata_location: &str,
        table_ident: TableIdent,
        file_io: FileIO,
    ) -> Result<Self> {
        let metadata = TableMetadata::read_from(&file_io, metadata_location).await?;

        let table = Table::builder()
            .metadata(metadata)
            .metadata_location(metadata_location)
            .identifier(table_ident)
            .file_io(file_io.clone())
            .runtime(Runtime::try_current()?)
            .readonly(true)
            .build();

        Ok(Self(table?))
    }

    /// Create a TableScanBuilder for the static table.
    pub fn scan(&self) -> TableScanBuilder<'_> {
        self.0.scan()
    }

    /// Creates an incremental append scan starting from the given snapshot (exclusive).
    pub fn incremental_append_scan(
        &self,
        from_snapshot_id: Option<i64>,
        to_snapshot_id: Option<i64>,
    ) -> IncrementalAppendScanBuilder<'_> {
        self.0
            .incremental_append_scan(from_snapshot_id, to_snapshot_id)
    }

    /// Creates an incremental append scan starting from the given snapshot (inclusive).
    pub fn incremental_append_scan_inclusive(
        &self,
        from_snapshot_id: Option<i64>,
        to_snapshot_id: Option<i64>,
    ) -> IncrementalAppendScanBuilder<'_> {
        self.0
            .incremental_append_scan_inclusive(from_snapshot_id, to_snapshot_id)
    }

    /// Get TableMetadataRef for the static table
    pub fn metadata(&self) -> TableMetadataRef {
        self.0.metadata_ref()
    }

    /// Consumes the `StaticTable` and return it as a `Table`
    /// Please use this method carefully as the Table it returns remains detached from a catalog
    /// and can't be used to perform modifications on the table.
    pub fn into_table(self) -> Table {
        self.0
    }

    /// Create a reader for the table.
    pub fn reader_builder(&self) -> ArrowReaderBuilder {
        self.0.reader_builder()
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;
    use crate::ErrorKind;
    use crate::encryption::SensitiveBytes;
    use crate::encryption::kms::MemoryKeyManagementClient;
    use crate::spec::TableProperties;
    use crate::test_utils::scan::TableTestFixture;

    fn load_test_metadata(filename: &str) -> TableMetadata {
        let path = format!(
            "{}/testdata/table_metadata/{}",
            env!("CARGO_MANIFEST_DIR"),
            filename
        );
        let json = fs::read_to_string(path).unwrap();
        serde_json::from_str(&json).unwrap()
    }

    #[tokio::test]
    async fn test_static_table_from_file() {
        let metadata_file_name = "TableMetadataV2Valid.json";
        let metadata_file_path = format!(
            "{}/testdata/table_metadata/{}",
            env!("CARGO_MANIFEST_DIR"),
            metadata_file_name
        );
        let file_io = FileIO::new_with_fs();
        let static_identifier = TableIdent::from_strs(["static_ns", "static_table"]).unwrap();
        let static_table =
            StaticTable::from_metadata_file(&metadata_file_path, static_identifier, file_io)
                .await
                .unwrap();
        let snapshot_id = static_table
            .metadata()
            .current_snapshot()
            .unwrap()
            .snapshot_id();
        assert_eq!(
            snapshot_id, 3055729675574597004,
            "snapshot id from metadata don't match"
        );
    }

    #[tokio::test]
    async fn test_static_into_table() {
        let metadata_file_name = "TableMetadataV2Valid.json";
        let metadata_file_path = format!(
            "{}/testdata/table_metadata/{}",
            env!("CARGO_MANIFEST_DIR"),
            metadata_file_name
        );
        let file_io = FileIO::new_with_fs();
        let static_identifier = TableIdent::from_strs(["static_ns", "static_table"]).unwrap();
        let static_table =
            StaticTable::from_metadata_file(&metadata_file_path, static_identifier, file_io)
                .await
                .unwrap();
        let table = static_table.into_table();
        assert!(table.readonly());
        assert_eq!(table.identifier.name(), "static_table");
        assert_eq!(
            table.metadata_location(),
            Some(metadata_file_path).as_deref()
        );
    }

    #[tokio::test]
    async fn test_table_readonly_flag() {
        let metadata_file_name = "TableMetadataV2Valid.json";
        let metadata_file_path = format!(
            "{}/testdata/table_metadata/{}",
            env!("CARGO_MANIFEST_DIR"),
            metadata_file_name
        );
        let file_io = FileIO::new_with_fs();
        let metadata_file = file_io.new_input(metadata_file_path).unwrap();
        let metadata_file_content = metadata_file.read().await.unwrap();
        let table_metadata =
            serde_json::from_slice::<TableMetadata>(&metadata_file_content).unwrap();
        let static_identifier = TableIdent::from_strs(["ns", "table"]).unwrap();
        let table = Table::builder()
            .metadata(table_metadata)
            .identifier(static_identifier)
            .file_io(file_io.clone())
            .runtime(Runtime::try_current().unwrap())
            .build()
            .unwrap();
        assert!(!table.readonly());
        assert_eq!(table.identifier.name(), "table");
    }

    /// `with_runtime` must move both the table's own spawns and its manifest
    /// parses onto the new runtime, while the rebound table keeps serving what
    /// the original already cached.
    #[tokio::test]
    async fn test_table_with_runtime_moves_work_and_keeps_object_cache() {
        let old = tokio::runtime::Builder::new_multi_thread().build().unwrap();
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;
        // Built on `old` from the start, so its manifest readers parse on `old`
        // too; `with_runtime` on a table built elsewhere would not show that.
        let table = Table::builder()
            .metadata(fixture.table.metadata().clone())
            .identifier(fixture.table.identifier().clone())
            .file_io(fixture.table.file_io().clone())
            .runtime(Runtime::new(&old))
            .build()
            .unwrap();

        // Load the manifest list through the original table so it is cached.
        let snapshot = table.metadata().current_snapshot().unwrap().clone();
        let manifest_list = table.manifest_list_reader(&snapshot).load().await.unwrap();
        // With the old runtime shut down, every spawn below succeeds only if
        // `rebound` uses the new one.
        old.shutdown_background();

        let rebound = table.clone().with_runtime(Runtime::try_current().unwrap());
        assert_eq!(
            rebound.runtime().io().spawn(async { 42 }).await.unwrap(),
            42
        );

        // The rebound table parses a manifest it has not seen on the new runtime.
        let manifest_file = manifest_list.entries()[0].clone();
        rebound
            .manifest_reader()
            .read(&manifest_file)
            .await
            .unwrap();

        // And it still holds the manifest list the original table loaded: with
        // the file gone, only a cache hit can answer.
        fs::remove_file(snapshot.manifest_list()).unwrap();
        let from_cache = rebound
            .manifest_list_reader(&snapshot)
            .load()
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&manifest_list, &from_cache));
    }

    #[tokio::test]
    async fn test_table_readers_serve_repeat_reads_from_object_cache() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;
        let table = &fixture.table;
        let snapshot = table.metadata().current_snapshot().unwrap();

        let manifest_list = table.manifest_list_reader(snapshot).load().await.unwrap();
        let manifest_file = &manifest_list.entries()[0];
        let manifest = table.manifest_reader().read(manifest_file).await.unwrap();

        // With both files gone, only a cache hit can answer the readers below.
        fs::remove_file(snapshot.manifest_list()).unwrap();
        fs::remove_file(&manifest_file.manifest_path).unwrap();

        let list_reader = table.manifest_list_reader(snapshot);
        let manifest_reader = table.manifest_reader();
        assert!(Arc::ptr_eq(
            &manifest_list,
            &list_reader.load().await.unwrap()
        ));
        assert!(Arc::ptr_eq(
            &manifest,
            &manifest_reader.read(manifest_file).await.unwrap()
        ));
    }

    #[tokio::test]
    async fn test_table_readers_keep_error_kind_of_failed_loads() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;
        let table = &fixture.table;
        let snapshot = table.metadata().current_snapshot().unwrap();

        let manifest_list = table.manifest_list_reader(snapshot).load().await.unwrap();
        let manifest_file = &manifest_list.entries()[0];
        fs::remove_file(&manifest_file.manifest_path).unwrap();
        let err = table
            .manifest_reader()
            .read(manifest_file)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert!(
            err.to_string().contains(&manifest_file.manifest_path),
            "{err}"
        );

        // The fixture never writes the parent snapshot's manifest list.
        let parent = snapshot.parent_snapshot(table.metadata()).unwrap();
        let err = table
            .manifest_list_reader(&parent)
            .load()
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert!(err.to_string().contains(parent.manifest_list()), "{err}");
    }

    fn make_kms() -> Arc<dyn KeyManagementClient> {
        let kms = MemoryKeyManagementClient::new();
        kms.add_master_key("master-1").unwrap();
        Arc::new(kms)
    }

    #[tokio::test]
    async fn table_decrypts_manifest_list_via_object_cache() {
        // The fixture contains a snapshot with key-id, encryption-keys (KEK + wrapped DEK),
        // all generated with the master key bytes below.
        let mut metadata: TableMetadata = load_test_metadata("TableMetadataV3ValidEncryption.json");

        // Point the snapshot's manifest-list at the testdata file on disk.
        let manifest_list_path = format!(
            "{}/testdata/manifests_lists/manifest-list-v3-encrypted.avro",
            env!("CARGO_MANIFEST_DIR"),
        );
        let snapshot = metadata.snapshots.get_mut(&1).unwrap();
        let mut patched = snapshot.as_ref().clone();
        patched.manifest_list = manifest_list_path;
        *snapshot = Arc::new(patched);

        // Seed the KMS with the same master key bytes used to generate the fixture.
        let kms: Arc<dyn KeyManagementClient> = {
            let k = MemoryKeyManagementClient::new();
            k.add_master_key_bytes(
                "master-1",
                SensitiveBytes::new([
                    0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c,
                    0x0d, 0x0e, 0x0f,
                ]),
            )
            .unwrap();
            Arc::new(k)
        };

        let table = Table::builder()
            .file_io(FileIO::new_with_fs())
            .metadata(metadata)
            .identifier(TableIdent::from_strs(["ns", "enc"]).unwrap())
            .kms_client(kms)
            .runtime(Runtime::try_current().unwrap())
            .build()
            .unwrap();

        let snapshot_ref = table.metadata().current_snapshot().unwrap();
        let manifest_list = table
            .manifest_list_reader(snapshot_ref)
            .load()
            .await
            .unwrap();
        assert_eq!(manifest_list.entries().len(), 0);
    }

    #[tokio::test]
    async fn into_builder_rebuilds_the_encryption_manager() {
        let metadata = load_test_metadata("TableMetadataV3ValidEncryption.json");
        let mut loaded = metadata.clone();
        loaded.encryption_keys.clear();
        let table = Table::builder()
            .file_io(FileIO::new_with_memory())
            .metadata(loaded)
            .identifier(TableIdent::from_strs(["ns", "enc"]).unwrap())
            .kms_client(make_kms())
            .runtime(Runtime::try_current().unwrap())
            .build()
            .unwrap();

        let table = table
            .into_builder()
            .metadata(metadata.clone())
            .build()
            .unwrap();

        table
            .encryption_manager()
            .unwrap()
            .with_encryption_keys(|keys| assert_eq!(*keys, metadata.encryption_keys));
    }

    #[tokio::test]
    async fn into_builder_preserves_table_state_and_cache_config() {
        let metadata = load_test_metadata("TableMetadataV3ValidMinimal.json");
        let runtime = Runtime::try_current().unwrap();
        let labels = Labels {
            object_labels: std::collections::HashMap::from([(
                "owner".to_string(),
                "finance".to_string(),
            )]),
            fields: vec![],
        };

        let custom_cache_table = Table::builder()
            .file_io(FileIO::new_with_memory())
            .metadata(metadata.clone())
            .metadata_location("s3://bucket/metadata/v1.metadata.json")
            .identifier(TableIdent::from_strs(["ns", "tbl"]).unwrap())
            .readonly(true)
            .cache_size_bytes(1024)
            .labels(labels.clone())
            .runtime(runtime.clone())
            .build()
            .unwrap();

        let original_cache = Arc::clone(&custom_cache_table.object_cache);
        let rebuilt = custom_cache_table
            .into_builder()
            .metadata_location("s3://bucket/metadata/v2.metadata.json")
            .build()
            .unwrap();
        assert_eq!(
            rebuilt.identifier(),
            &TableIdent::from_strs(["ns", "tbl"]).unwrap()
        );
        assert_eq!(
            rebuilt.metadata_location(),
            Some("s3://bucket/metadata/v2.metadata.json")
        );
        assert!(rebuilt.readonly());
        assert_eq!(rebuilt.labels(), Some(&labels));
        assert_eq!(rebuilt.object_cache.cache_size_bytes(), 1024);
        assert!(Arc::ptr_eq(&original_cache, &rebuilt.object_cache));

        let resized = rebuilt
            .into_builder()
            .cache_size_bytes(2048)
            .build()
            .unwrap();
        assert_eq!(resized.object_cache.cache_size_bytes(), 2048);
        assert!(!Arc::ptr_eq(&original_cache, &resized.object_cache));

        let disabled_cache_table = Table::builder()
            .file_io(FileIO::new_with_memory())
            .metadata(metadata)
            .identifier(TableIdent::from_strs(["ns", "disabled"]).unwrap())
            .disable_cache()
            .runtime(runtime)
            .build()
            .unwrap();

        let rebuilt_disabled = disabled_cache_table.into_builder().build().unwrap();
        assert_eq!(rebuilt_disabled.object_cache.cache_size_bytes(), 0);
        assert!(!rebuilt_disabled.readonly());
    }

    #[tokio::test]
    async fn table_builder_errors_when_encryption_key_id_set_but_no_kms() {
        let metadata: TableMetadata = load_test_metadata("TableMetadataV3ValidEncryption.json");

        let err = Table::builder()
            .file_io(FileIO::new_with_memory())
            .metadata(metadata)
            .identifier(TableIdent::from_strs(["ns", "enc"]).unwrap())
            .runtime(Runtime::try_current().unwrap())
            .build()
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::PreconditionFailed);
    }

    #[tokio::test]
    async fn table_builder_skips_encryption_on_pre_v3_table() {
        // Encryption is a v3 spec feature; pre-v3 tables silently skip
        // encryption even if encryption.key-id is set.
        let mut metadata: TableMetadata = load_test_metadata("TableMetadataV2ValidMinimal.json");
        metadata.properties.insert(
            TableProperties::PROPERTY_ENCRYPTION_KEY_ID.to_string(),
            "master-1".to_string(),
        );

        let table = Table::builder()
            .file_io(FileIO::new_with_memory())
            .metadata(metadata)
            .identifier(TableIdent::from_strs(["ns", "enc"]).unwrap())
            .kms_client(make_kms())
            .runtime(Runtime::try_current().unwrap())
            .build()
            .unwrap();
        assert!(table.encryption_manager().is_none());
    }

    #[tokio::test]
    async fn table_builder_skips_encryption_when_property_absent() {
        let metadata: TableMetadata = load_test_metadata("TableMetadataV3ValidMinimal.json");
        let table = Table::builder()
            .file_io(FileIO::new_with_memory())
            .metadata(metadata)
            .identifier(TableIdent::from_strs(["ns", "plain"]).unwrap())
            .kms_client(make_kms())
            .runtime(Runtime::try_current().unwrap())
            .build()
            .unwrap();
        assert!(table.encryption_manager().is_none());
    }
}
