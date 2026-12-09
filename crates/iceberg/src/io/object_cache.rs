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

use std::mem::size_of_val;
use std::sync::{Arc, OnceLock};

use crate::encryption::EncryptionManager;
use crate::io::FileIO;
use crate::runtime::Runtime;
use crate::spec::{
    Manifest, ManifestFile, ManifestList, ManifestListReader, ManifestReader, SnapshotRef,
    TableMetadataRef,
};
use crate::{Error, ErrorKind, Result};

const DEFAULT_CACHE_SIZE_BYTES: u64 = 32 * 1024 * 1024; // 32MB

#[derive(Clone, Debug)]
pub(crate) enum CachedItem {
    ManifestList(Arc<ManifestList>),
    Manifest(Arc<Manifest>),
}

#[derive(Clone, Debug, Hash, Eq, PartialEq)]
pub(crate) enum CachedObjectKey {
    // Keyed by location alone. A location holds one set of immutable bytes, and
    // a cache is bound to one table, so the first access parses those bytes
    // under the table's then-current format version and every later access
    // shares that entry. The version can still shift under a live cache across
    // an in-place upgrade (`Table::with_metadata`), which is why the key omits it.
    ManifestList(String),
    // Keyed by the path plus every manifest-list value that `ManifestReader`
    // inherits onto the parsed entries. The same physical manifest can be
    // referenced under different values: `first_row_id` differs across
    // snapshots and branches, and `sequence_number` differs when a transaction
    // retry reuses a manifest it wrote under an earlier attempt's manifest
    // list. A key missing any of these would serve one reference's inherited
    // values for another.
    Manifest(ManifestKey),
}

/// Identifies a parsed manifest: its path plus every manifest-list value the
/// reader inherits onto its entries. Two references to one physical manifest
/// with different inherited values parse to different entries, so anything
/// derived from parsed entries must be keyed by this, not by path alone.
#[derive(Clone, Debug, Hash, Eq, PartialEq)]
pub(crate) struct ManifestKey {
    path: String,
    added_snapshot_id: i64,
    sequence_number: i64,
    first_row_id: Option<u64>,
}

impl ManifestKey {
    pub(crate) fn new(manifest_file: &ManifestFile) -> Self {
        Self {
            path: manifest_file.manifest_path.clone(),
            added_snapshot_id: manifest_file.added_snapshot_id,
            sequence_number: manifest_file.sequence_number,
            first_row_id: manifest_file.first_row_id,
        }
    }
}

/// Caches metadata objects deserialized from immutable files
#[derive(Clone, Debug)]
pub struct ObjectCache {
    cache: Arc<OnceLock<moka::future::Cache<CachedObjectKey, CachedItem>>>,
    file_io: FileIO,
    cache_size_bytes: u64,
    encryption_manager: Option<Arc<EncryptionManager>>,
    /// Manifests that miss the cache are parsed on this runtime's cpu handle.
    runtime: Runtime,
}

impl ObjectCache {
    /// Creates a new [`ObjectCache`]
    /// with the default cache size
    pub(crate) fn new(
        file_io: FileIO,
        encryption_manager: Option<Arc<EncryptionManager>>,
        runtime: Runtime,
    ) -> Self {
        Self::new_with_capacity(
            file_io,
            DEFAULT_CACHE_SIZE_BYTES,
            encryption_manager,
            runtime,
        )
    }

    /// Creates a new [`ObjectCache`]
    /// with a specific cache size
    pub(crate) fn new_with_capacity(
        file_io: FileIO,
        cache_size_bytes: u64,
        encryption_manager: Option<Arc<EncryptionManager>>,
        runtime: Runtime,
    ) -> Self {
        Self {
            cache: Arc::new(OnceLock::new()),
            file_io,
            cache_size_bytes,
            encryption_manager,
            runtime,
        }
    }

    /// Creates a new [`ObjectCache`]
    /// with caching disabled
    pub(crate) fn with_disabled_cache(
        file_io: FileIO,
        encryption_manager: Option<Arc<EncryptionManager>>,
        runtime: Runtime,
    ) -> Self {
        Self::new_with_capacity(file_io, 0, encryption_manager, runtime)
    }

    /// Returns this cache bound to `runtime`. The returned cache shares its
    /// entries with `self`: the moka cache sits behind a shared `Arc`, so
    /// cloning neither copies nor drops anything already cached.
    pub(crate) fn with_runtime(&self, runtime: Runtime) -> Self {
        Self {
            runtime,
            ..self.clone()
        }
    }

    /// Returns this cache, sharing its entries, using `encryption_manager`.
    pub(crate) fn with_encryption_manager(
        &self,
        encryption_manager: Option<Arc<EncryptionManager>>,
    ) -> Self {
        Self {
            encryption_manager,
            ..self.clone()
        }
    }

    fn cache(&self) -> Option<&moka::future::Cache<CachedObjectKey, CachedItem>> {
        if self.cache_size_bytes == 0 {
            return None;
        }
        Some(self.cache.get_or_init(|| {
            moka::future::Cache::builder()
                .weigher(|_, val: &CachedItem| match val {
                    CachedItem::ManifestList(item) => size_of_val(item.as_ref()),
                    CachedItem::Manifest(item) => size_of_val(item.as_ref()),
                } as u32)
                .max_capacity(self.cache_size_bytes)
                .build()
        }))
    }

    /// Retrieves an Arc [`Manifest`] from the cache
    /// or retrieves one from FileIO and parses it if not present
    pub(crate) async fn get_manifest(&self, manifest_file: &ManifestFile) -> Result<Arc<Manifest>> {
        let Some(cache) = self.cache() else {
            return ManifestReader::new(self.file_io.clone(), self.runtime.clone())
                .read(manifest_file)
                .await
                .map(Arc::new);
        };

        let key = CachedObjectKey::Manifest(ManifestKey::new(manifest_file));

        let cache_entry = cache
            .entry_by_ref(&key)
            .or_try_insert_with(self.fetch_and_parse_manifest(manifest_file))
            .await
            .map_err(|err| {
                Error::new(
                    ErrorKind::Unexpected,
                    format!("Failed to load manifest {}", manifest_file.manifest_path),
                )
                .with_source(err)
            })?
            .into_value();

        match cache_entry {
            CachedItem::Manifest(arc_manifest) => Ok(arc_manifest),
            _ => Err(Error::new(
                ErrorKind::Unexpected,
                format!("cached object for key '{key:?}' is not a Manifest"),
            )),
        }
    }

    /// Inserts an already parsed [`Manifest`] under the key
    /// [`ObjectCache::get_manifest`] uses for `manifest_file`, so that a later
    /// lookup reuses it instead of fetching and parsing the file again.
    ///
    /// Returns `false` when the cache is disabled and nothing was stored. An
    /// existing entry for the same key is kept: both are parses of the same
    /// immutable file.
    pub(crate) async fn insert_manifest(
        &self,
        manifest_file: &ManifestFile,
        manifest: Arc<Manifest>,
    ) -> bool {
        let Some(cache) = self.cache() else {
            return false;
        };
        let key = CachedObjectKey::Manifest(ManifestKey::new(manifest_file));
        cache
            .entry(key)
            .or_insert(CachedItem::Manifest(manifest))
            .await;
        true
    }

    /// Retrieves an Arc [`ManifestList`] from the cache
    /// or retrieves one from FileIO and parses it if not present
    pub(crate) async fn get_manifest_list(
        &self,
        snapshot: &SnapshotRef,
        table_metadata: &TableMetadataRef,
    ) -> Result<Arc<ManifestList>> {
        let Some(cache) = self.cache() else {
            return ManifestListReader::new(
                snapshot.clone(),
                self.file_io.clone(),
                table_metadata.clone(),
                self.encryption_manager.clone(),
            )
            .load()
            .await
            .map(Arc::new);
        };

        let key = CachedObjectKey::ManifestList(snapshot.manifest_list().to_string());
        let cache_entry = cache
            .entry_by_ref(&key)
            .or_try_insert_with(self.fetch_and_parse_manifest_list(snapshot, table_metadata))
            .await
            .map_err(|err| {
                Arc::try_unwrap(err).unwrap_or_else(|err| {
                    Error::new(
                        ErrorKind::Unexpected,
                        "Failed to load manifest list in cache",
                    )
                    .with_source(err)
                })
            })?
            .into_value();

        match cache_entry {
            CachedItem::ManifestList(arc_manifest_list) => Ok(arc_manifest_list),
            _ => Err(Error::new(
                ErrorKind::Unexpected,
                format!("cached object for path '{key:?}' is not a manifest list"),
            )),
        }
    }

    async fn fetch_and_parse_manifest(&self, manifest_file: &ManifestFile) -> Result<CachedItem> {
        let manifest = ManifestReader::new(self.file_io.clone(), self.runtime.clone())
            .read(manifest_file)
            .await?;

        Ok(CachedItem::Manifest(Arc::new(manifest)))
    }

    async fn fetch_and_parse_manifest_list(
        &self,
        snapshot: &SnapshotRef,
        table_metadata: &TableMetadataRef,
    ) -> Result<CachedItem> {
        let manifest_list = ManifestListReader::new(
            snapshot.clone(),
            self.file_io.clone(),
            table_metadata.clone(),
            self.encryption_manager.clone(),
        )
        .load()
        .await?;

        Ok(CachedItem::ManifestList(Arc::new(manifest_list)))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::fs;

    use minijinja::value::Value;
    use minijinja::{AutoEscape, Environment, context};
    use tempfile::TempDir;
    use uuid::Uuid;

    use super::*;
    use crate::TableIdent;
    use crate::io::{FileIO, OutputFile};
    use crate::spec::{
        DataContentType, DataFileBuilder, DataFileFormat, FormatVersion, Literal,
        ManifestContentType, ManifestEntry, ManifestListWriter, ManifestStatus,
        ManifestWriterBuilder, Operation, Snapshot, Struct, Summary, TableMetadata,
    };
    use crate::table::Table;
    use crate::test_utils::test_runtime;

    fn render_template(template: &str, ctx: Value) -> String {
        let mut env = Environment::new();
        env.set_auto_escape_callback(|_| AutoEscape::None);
        env.render_str(template, ctx).unwrap()
    }

    struct TableTestFixture {
        table_location: String,
        table: Table,
    }

    impl TableTestFixture {
        fn new() -> Self {
            let tmp_dir = TempDir::new().unwrap();
            let table_location = tmp_dir.path().join("table1");
            let manifest_list1_location = table_location.join("metadata/manifests_list_1.avro");
            let manifest_list2_location = table_location.join("metadata/manifests_list_2.avro");
            let table_metadata1_location = table_location.join("metadata/v1.json");

            let file_io = FileIO::new_with_fs();

            let table_metadata = {
                let template_json_str = fs::read_to_string(format!(
                    "{}/testdata/example_table_metadata_v2.json",
                    env!("CARGO_MANIFEST_DIR")
                ))
                .unwrap();
                let metadata_json = render_template(&template_json_str, context! {
                    table_location => &table_location,
                    manifest_list_1_location => &manifest_list1_location,
                    manifest_list_2_location => &manifest_list2_location,
                    table_metadata_1_location => &table_metadata1_location,
                });
                serde_json::from_str::<TableMetadata>(&metadata_json).unwrap()
            };

            let table = Table::builder()
                .metadata(table_metadata)
                .identifier(TableIdent::from_strs(["db", "table1"]).unwrap())
                .file_io(file_io.clone())
                .metadata_location(table_metadata1_location.as_os_str().to_str().unwrap())
                .runtime(test_runtime())
                .build()
                .unwrap();

            Self {
                table_location: table_location.to_str().unwrap().to_string(),
                table,
            }
        }

        fn next_manifest_file(&self) -> OutputFile {
            self.table
                .file_io()
                .new_output(format!(
                    "{}/metadata/manifest_{}.avro",
                    self.table_location,
                    Uuid::new_v4()
                ))
                .unwrap()
        }

        async fn setup_manifest_files(&mut self) {
            let current_snapshot = self.table.metadata().current_snapshot().unwrap();
            let current_schema = current_snapshot.schema(self.table.metadata()).unwrap();
            let current_partition_spec = self.table.metadata().default_partition_spec();

            // Write data files
            let mut writer = ManifestWriterBuilder::new(
                self.next_manifest_file(),
                Some(current_snapshot.snapshot_id()),
                current_schema.clone(),
                current_partition_spec.as_ref().clone(),
            )
            .build_v2_data();
            writer
                .add_entry(
                    ManifestEntry::builder()
                        .status(ManifestStatus::Added)
                        .data_file(
                            DataFileBuilder::default()
                                .partition_spec_id(0)
                                .content(DataContentType::Data)
                                .file_path(format!("{}/1.parquet", &self.table_location))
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
            let data_file_manifest = writer.write_manifest_file().await.unwrap();

            // Write to manifest list
            let manifest_list_writer = self
                .table
                .file_io()
                .new_output(current_snapshot.manifest_list())
                .unwrap()
                .writer()
                .await
                .unwrap();
            let mut manifest_list_write = ManifestListWriter::v2(
                manifest_list_writer,
                current_snapshot.snapshot_id(),
                current_snapshot.parent_snapshot_id(),
                current_snapshot.sequence_number(),
            );
            manifest_list_write
                .add_manifests(vec![data_file_manifest].into_iter())
                .unwrap();
            manifest_list_write.close().await.unwrap();
        }

        async fn setup_v1_manifest_files(&mut self) {
            let current_snapshot = self.table.metadata().current_snapshot().unwrap();
            let current_schema = current_snapshot.schema(self.table.metadata()).unwrap();
            let current_partition_spec = self.table.metadata().default_partition_spec();

            // Write data files
            let mut writer = ManifestWriterBuilder::new(
                self.next_manifest_file(),
                Some(current_snapshot.snapshot_id()),
                current_schema.clone(),
                current_partition_spec.as_ref().clone(),
            )
            .build_v1();
            writer
                .add_entry(
                    ManifestEntry::builder()
                        .status(ManifestStatus::Added)
                        .data_file(
                            DataFileBuilder::default()
                                .partition_spec_id(0)
                                .content(DataContentType::Data)
                                .file_path(format!("{}/1.parquet", &self.table_location))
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
            let data_file_manifest = writer.write_manifest_file().await.unwrap();

            // Write to manifest list
            let manifest_list_writer = self
                .table
                .file_io()
                .new_output(current_snapshot.manifest_list())
                .unwrap()
                .writer()
                .await
                .unwrap();
            let mut manifest_list_write = ManifestListWriter::v1(
                manifest_list_writer,
                current_snapshot.snapshot_id(),
                current_snapshot.parent_snapshot_id(),
            );
            manifest_list_write
                .add_manifests(vec![data_file_manifest].into_iter())
                .unwrap();
            manifest_list_write.close().await.unwrap();
        }
    }

    #[test]
    fn cache_initializes_once_on_first_use() {
        let original =
            ObjectCache::new_with_capacity(FileIO::new_with_memory(), 1024, None, test_runtime());
        let cloned = original.clone();
        let another_clone = original.clone();
        assert!(original.cache.get().is_none());
        drop(original);
        assert!(cloned.cache.get().is_none());
        assert!(another_clone.cache.get().is_none());

        let cache = cloned.cache().unwrap();
        assert!(std::ptr::eq(cache, another_clone.cache().unwrap()));
        assert_eq!(cache.policy().max_capacity(), Some(1024));
    }

    #[tokio::test]
    async fn test_get_manifest_list_and_manifest_from_disabled_cache() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;

        let object_cache =
            ObjectCache::with_disabled_cache(fixture.table.file_io().clone(), None, test_runtime());

        let result_manifest_list = object_cache
            .get_manifest_list(
                fixture.table.metadata().current_snapshot().unwrap(),
                &fixture.table.metadata_ref(),
            )
            .await
            .unwrap();

        assert_eq!(result_manifest_list.entries().len(), 1);

        let manifest_file = result_manifest_list.entries().first().unwrap();
        let result_manifest = object_cache.get_manifest(manifest_file).await.unwrap();

        assert_eq!(
            result_manifest
                .entries()
                .first()
                .unwrap()
                .file_path()
                .split("/")
                .last()
                .unwrap(),
            "1.parquet"
        );
        assert!(object_cache.cache.get().is_none());
    }

    #[tokio::test]
    async fn test_get_manifest_list_and_manifest_from_default_cache() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;

        let object_cache = ObjectCache::new(fixture.table.file_io().clone(), None, test_runtime());
        let cloned = object_cache.clone();
        assert!(object_cache.cache.get().is_none());

        // not in cache
        let result_manifest_list = object_cache
            .get_manifest_list(
                fixture.table.metadata().current_snapshot().unwrap(),
                &fixture.table.metadata_ref(),
            )
            .await
            .unwrap();

        assert_eq!(result_manifest_list.entries().len(), 1);

        // retrieve cached version
        let first_manifest_list = result_manifest_list;
        let result_manifest_list = cloned
            .get_manifest_list(
                fixture.table.metadata().current_snapshot().unwrap(),
                &fixture.table.metadata_ref(),
            )
            .await
            .unwrap();

        assert!(Arc::ptr_eq(&first_manifest_list, &result_manifest_list));

        let manifest_file = result_manifest_list.entries().first().unwrap();

        // not in cache
        let result_manifest = object_cache.get_manifest(manifest_file).await.unwrap();

        assert_eq!(
            result_manifest
                .entries()
                .first()
                .unwrap()
                .file_path()
                .split("/")
                .last()
                .unwrap(),
            "1.parquet"
        );

        // retrieve cached version
        let cached_manifest = cloned.get_manifest(manifest_file).await.unwrap();
        assert!(Arc::ptr_eq(&result_manifest, &cached_manifest));
    }

    #[tokio::test]
    async fn test_get_manifest_list_with_no_schema_id() {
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
            .with_manifest_list(current_snapshot.manifest_list())
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::new(),
            })
            .build()
            .into();
        assert!(snapshot_without_schema_id.schema_id().is_none());
        assert!(current_snapshot.schema_id().is_some());

        let object_cache = ObjectCache::new(fixture.table.file_io().clone(), None, test_runtime());

        // Cold miss: the schema-id-less snapshot populates the cache.
        let inserted = object_cache
            .get_manifest_list(&snapshot_without_schema_id, &fixture.table.metadata_ref())
            .await
            .unwrap();
        assert_eq!(inserted.entries().len(), 1);

        // Warm hit: the original snapshot carries a schema-id but points at the same
        // manifest-list location, so it returns the same cached entry.
        let cached = object_cache
            .get_manifest_list(current_snapshot, &fixture.table.metadata_ref())
            .await
            .unwrap();
        assert!(
            Arc::ptr_eq(&inserted, &cached),
            "snapshots with and without schema-id at one location must share a cache entry"
        );
    }

    #[tokio::test]
    async fn test_get_manifest_list_serves_cached_v1_parse_after_upgrade() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_v1_manifest_files().await;

        let current_snapshot = fixture.table.metadata().current_snapshot().unwrap();

        // The manifest list on disk is v1. The fixture table is v2, so clone its
        // metadata as v1 to model the state before an in-place upgrade; the real
        // metadata_ref models the state after it. Both drive lookups at the same
        // location through one cache.
        let metadata_v2 = fixture.table.metadata_ref();
        let mut metadata_v1 = fixture.table.metadata().clone();
        metadata_v1.format_version = FormatVersion::V1;
        let metadata_v1: TableMetadataRef = Arc::new(metadata_v1);
        assert_ne!(
            metadata_v2.format_version, metadata_v1.format_version,
            "setup invariant: the two metadata refs must differ in format version"
        );

        let object_cache = ObjectCache::new(fixture.table.file_io().clone(), None, test_runtime());

        // Cold miss under v1 parses the v1 bytes as v1: content defaults to Data and
        // the sequence number to 0.
        let cached_under_v1 = object_cache
            .get_manifest_list(current_snapshot, &metadata_v1)
            .await
            .unwrap();
        let entry = cached_under_v1.entries().first().unwrap();
        assert_eq!(entry.content, ManifestContentType::Data);
        assert_eq!(entry.sequence_number, 0);

        // Warm hit under v2 at the same location returns the cached v1 parse rather
        // than reparsing the v1 bytes as v2, so the upgraded caller sees the same
        // correct content.
        let cached_under_v2 = object_cache
            .get_manifest_list(current_snapshot, &metadata_v2)
            .await
            .unwrap();
        assert!(
            Arc::ptr_eq(&cached_under_v1, &cached_under_v2),
            "lookups at one location must share a cache entry across format versions"
        );
        let entry = cached_under_v2.entries().first().unwrap();
        assert_eq!(entry.content, ManifestContentType::Data);
        assert_eq!(entry.sequence_number, 0);
    }

    #[tokio::test]
    async fn test_get_manifest_keys_on_first_row_id() {
        use crate::spec::{NestedField, PartitionSpec, PrimitiveType, Schema, SchemaRef, Type};

        let io = FileIO::new_with_memory();
        let path = "memory:///metadata/first_row_id_manifest.avro";

        let schema: SchemaRef = Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .unwrap()
            .into();
        let partition_spec = PartitionSpec::builder(schema.clone())
            .with_spec_id(0)
            .build()
            .unwrap();

        let mut writer = ManifestWriterBuilder::new(
            io.new_output(path).unwrap(),
            Some(1),
            schema,
            partition_spec,
        )
        .build_v3_data();
        writer
            .add_entry(
                ManifestEntry::builder()
                    .status(ManifestStatus::Added)
                    .data_file(
                        DataFileBuilder::default()
                            .content(DataContentType::Data)
                            .file_path(path.to_string())
                            .file_format(DataFileFormat::Parquet)
                            .file_size_in_bytes(100)
                            .record_count(1)
                            .build()
                            .unwrap(),
                    )
                    .build(),
            )
            .unwrap();
        let manifest_file = writer.write_manifest_file().await.unwrap();

        // Two manifest-list references to the same physical manifest carrying
        // different offsets, as time travel or two branches would produce.
        let mut manifest_file_a = manifest_file.clone();
        manifest_file_a.first_row_id = Some(1000);
        let mut manifest_file_b = manifest_file;
        manifest_file_b.first_row_id = Some(2000);

        let object_cache = ObjectCache::new(io, None, test_runtime());

        let manifest_a = object_cache.get_manifest(&manifest_file_a).await.unwrap();
        let manifest_b = object_cache.get_manifest(&manifest_file_b).await.unwrap();

        // A cache keyed on path alone would serve manifest_a's inherited ids for
        // the second read; keying on first_row_id keeps them distinct.
        assert_eq!(
            manifest_a.entries()[0].data_file().first_row_id(),
            Some(1000)
        );
        assert_eq!(
            manifest_b.entries()[0].data_file().first_row_id(),
            Some(2000)
        );
    }

    /// A transaction retry reuses the manifest it wrote during an earlier
    /// attempt, but the retry's manifest list assigns it a newer sequence
    /// number. Entries inherit that number on read, so a cache that already
    /// holds the earlier attempt's parse must not serve it for the retry.
    #[tokio::test]
    async fn test_get_manifest_keys_on_sequence_number() {
        use crate::spec::{NestedField, PartitionSpec, PrimitiveType, Schema, SchemaRef, Type};

        let io = FileIO::new_with_memory();
        let path = "memory:///metadata/retried_manifest.avro";

        let schema: SchemaRef = Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .unwrap()
            .into();
        let partition_spec = PartitionSpec::builder(schema.clone())
            .with_spec_id(0)
            .build()
            .unwrap();

        // A v2 manifest: entries carry no sequence number of their own and
        // `first_row_id` stays `None`, so only the sequence number distinguishes
        // the two references below.
        let mut writer = ManifestWriterBuilder::new(
            io.new_output(path).unwrap(),
            Some(1),
            schema,
            partition_spec,
        )
        .build_v2_data();
        writer
            .add_entry(
                ManifestEntry::builder()
                    .status(ManifestStatus::Added)
                    .data_file(
                        DataFileBuilder::default()
                            .content(DataContentType::Data)
                            .file_path(path.to_string())
                            .file_format(DataFileFormat::Parquet)
                            .file_size_in_bytes(100)
                            .record_count(1)
                            .build()
                            .unwrap(),
                    )
                    .build(),
            )
            .unwrap();
        let manifest_file = writer.write_manifest_file().await.unwrap();
        assert_eq!(manifest_file.first_row_id, None);

        // First attempt's manifest list assigns 35; after a rebase the retry's
        // manifest list assigns 36 to the same physical manifest.
        let mut first_attempt = manifest_file.clone();
        first_attempt.sequence_number = 35;
        let mut retry = manifest_file;
        retry.sequence_number = 36;

        let object_cache = ObjectCache::new(io, None, test_runtime());

        let first = object_cache.get_manifest(&first_attempt).await.unwrap();
        let second = object_cache.get_manifest(&retry).await.unwrap();

        assert_eq!(first.entries()[0].sequence_number(), Some(35));
        assert_eq!(second.entries()[0].sequence_number(), Some(36));
    }

    #[tokio::test]
    async fn test_seeded_manifest_is_reused_without_reading_the_file() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;
        let table = fixture.table.clone();

        let object_cache = table.object_cache();
        let manifest_list = object_cache
            .get_manifest_list(
                table.metadata().current_snapshot().unwrap(),
                &table.metadata_ref(),
            )
            .await
            .unwrap();
        let manifest_file = manifest_list.entries().first().unwrap();

        // A caller parses the manifest itself, then seeds it through a clone.
        let parsed = Arc::new(table.manifest_reader().read(manifest_file).await.unwrap());
        assert!(
            table
                .clone()
                .seed_manifest_cache(manifest_file, parsed.clone())
                .await
        );

        // The file is gone: only the seeded entry can answer.
        table
            .file_io()
            .delete(&manifest_file.manifest_path)
            .await
            .unwrap();
        let cached = object_cache.get_manifest(manifest_file).await.unwrap();
        assert!(Arc::ptr_eq(&parsed, &cached));

        // A second seed keeps the first entry.
        let other = Arc::new(Manifest::new(parsed.metadata().clone(), Vec::new()));
        assert!(table.seed_manifest_cache(manifest_file, other).await);
        let cached = object_cache.get_manifest(manifest_file).await.unwrap();
        assert!(Arc::ptr_eq(&parsed, &cached));
    }

    #[tokio::test]
    async fn test_seed_manifest_is_a_no_op_for_a_disabled_cache() {
        let mut fixture = TableTestFixture::new();
        fixture.setup_manifest_files().await;
        let object_cache = ObjectCache::new(fixture.table.file_io().clone(), None);
        let manifest_list = object_cache
            .get_manifest_list(
                fixture.table.metadata().current_snapshot().unwrap(),
                &fixture.table.metadata_ref(),
            )
            .await
            .unwrap();
        let manifest_file = manifest_list.entries().first().unwrap();
        let parsed = Arc::new(
            fixture
                .table
                .manifest_reader()
                .read(manifest_file)
                .await
                .unwrap(),
        );

        let disabled = ObjectCache::with_disabled_cache(fixture.table.file_io().clone(), None);
        assert!(
            !disabled
                .insert_manifest(manifest_file, parsed.clone())
                .await
        );
        let read = disabled.get_manifest(manifest_file).await.unwrap();
        assert!(!Arc::ptr_eq(&parsed, &read));
    }
}
