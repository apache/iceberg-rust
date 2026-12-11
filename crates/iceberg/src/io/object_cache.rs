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

use std::fmt;
use std::future::Future;
use std::mem::size_of_val;
use std::sync::{Arc, OnceLock};

use crate::spec::{Manifest, ManifestFile, ManifestList};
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
    // shares that entry. The key omits the format version even if the version
    // upgrades across table snapshots.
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
#[derive(Clone)]
pub struct ObjectCache {
    cache: Arc<OnceLock<moka::future::Cache<CachedObjectKey, CachedItem>>>,
    cache_size_bytes: u64,
}

// moka's `Debug` prints every entry, which would dump each cached manifest.
impl fmt::Debug for ObjectCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ObjectCache")
            .field("cache_size_bytes", &self.cache_size_bytes)
            .field(
                "entry_count",
                &self.cache.get().map(|cache| cache.entry_count()),
            )
            .finish()
    }
}

impl ObjectCache {
    /// Creates a new [`ObjectCache`]
    /// with the default cache size
    pub(crate) fn new() -> Self {
        Self::new_with_capacity(DEFAULT_CACHE_SIZE_BYTES)
    }

    /// Creates a new [`ObjectCache`]
    /// with a specific cache size
    pub(crate) fn new_with_capacity(cache_size_bytes: u64) -> Self {
        Self {
            cache: Arc::new(OnceLock::new()),
            cache_size_bytes,
        }
    }

    /// Creates a new [`ObjectCache`]
    /// with caching disabled
    pub(crate) fn with_disabled_cache() -> Self {
        Self::new_with_capacity(0)
    }

    /// Returns the configured cache capacity in bytes (`0` means caching is disabled).
    pub(crate) fn cache_size_bytes(&self) -> u64 {
        self.cache_size_bytes
    }

    /// Drops every cached entry, without initializing a cache that was never used.
    pub(crate) fn invalidate_all(&self) {
        if let Some(cache) = self.cache.get() {
            cache.invalidate_all();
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

    /// Returns the cached [`Manifest`] for `manifest_file`, or awaits `load`
    /// and caches its result if not present
    pub(crate) async fn get_or_load_manifest(
        &self,
        manifest_file: &ManifestFile,
        load: impl Future<Output = Result<Manifest>>,
    ) -> Result<Arc<Manifest>> {
        let Some(cache) = self.cache() else {
            return load.await.map(Arc::new);
        };

        let key = CachedObjectKey::Manifest(ManifestKey::new(manifest_file));

        let cache_entry = cache
            .entry_by_ref(&key)
            .or_try_insert_with(async {
                load.await
                    .map(|manifest| CachedItem::Manifest(Arc::new(manifest)))
            })
            .await
            .map_err(|err| {
                Error::new(
                    err.kind(),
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

    /// Returns the cached [`ManifestList`] stored at `location`, or awaits
    /// `load` and caches its result if not present
    pub(crate) async fn get_or_load_manifest_list(
        &self,
        location: &str,
        load: impl Future<Output = Result<ManifestList>>,
    ) -> Result<Arc<ManifestList>> {
        let Some(cache) = self.cache() else {
            return load.await.map(Arc::new);
        };

        let key = CachedObjectKey::ManifestList(location.to_string());
        let cache_entry = cache
            .entry_by_ref(&key)
            .or_try_insert_with(async {
                load.await
                    .map(|manifest_list| CachedItem::ManifestList(Arc::new(manifest_list)))
            })
            .await
            .map_err(|err| {
                Error::new(
                    err.kind(),
                    format!("Failed to load manifest list {location}"),
                )
                .with_source(err)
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
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;
    use crate::spec::FormatVersion;

    fn testdata(path: &str) -> Vec<u8> {
        fs::read(format!("{}/testdata/{path}", env!("CARGO_MANIFEST_DIR"))).unwrap()
    }

    fn test_manifest_list() -> ManifestList {
        ManifestList::parse_with_version(
            &testdata("manifests_lists/manifest-list-v2-1.avro"),
            FormatVersion::V2,
        )
        .unwrap()
    }

    fn test_manifest() -> Manifest {
        Manifest::parse_avro(&testdata("manifests/pyiceberg-v2-data.avro")).unwrap()
    }

    /// A loader that fails, so a lookup that returns `Ok` must have been a hit.
    async fn not_loaded<T>() -> Result<T> {
        Err(Error::new(ErrorKind::Unexpected, "loader must not run"))
    }

    #[test]
    fn cache_initializes_once_on_first_use() {
        let original = ObjectCache::new_with_capacity(1024);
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
    async fn test_debug_omits_cached_entries() {
        let object_cache = ObjectCache::new_with_capacity(1024 * 1024);
        assert_eq!(
            format!("{object_cache:?}"),
            "ObjectCache { cache_size_bytes: 1048576, entry_count: None }"
        );

        object_cache
            .get_or_load_manifest_list("memory:///metadata/snap-1.avro", async {
                Ok(test_manifest_list())
            })
            .await
            .unwrap();
        object_cache.cache().unwrap().run_pending_tasks().await;
        assert_eq!(
            format!("{object_cache:?}"),
            "ObjectCache { cache_size_bytes: 1048576, entry_count: Some(1) }"
        );
    }

    #[tokio::test]
    async fn test_hit_skips_load_and_is_shared_across_clones() {
        let object_cache = ObjectCache::new();
        let cloned = object_cache.clone();
        let location = "memory:///metadata/snap-1.avro";

        let manifest_list = object_cache
            .get_or_load_manifest_list(location, async { Ok(test_manifest_list()) })
            .await
            .unwrap();
        let manifest_file = &manifest_list.entries()[0];
        let manifest = object_cache
            .get_or_load_manifest(manifest_file, async { Ok(test_manifest()) })
            .await
            .unwrap();

        let cached_manifest_list = cloned
            .get_or_load_manifest_list(location, not_loaded())
            .await
            .unwrap();
        let cached_manifest = cloned
            .get_or_load_manifest(manifest_file, not_loaded())
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&manifest_list, &cached_manifest_list));
        assert!(Arc::ptr_eq(&manifest, &cached_manifest));
    }

    #[tokio::test]
    async fn test_disabled_cache_always_loads() {
        let object_cache = ObjectCache::with_disabled_cache();
        let location = "memory:///metadata/snap-1.avro";

        let manifest_list = object_cache
            .get_or_load_manifest_list(location, async { Ok(test_manifest_list()) })
            .await
            .unwrap();
        let manifest_file = &manifest_list.entries()[0];
        object_cache
            .get_or_load_manifest(manifest_file, async { Ok(test_manifest()) })
            .await
            .unwrap();

        assert!(
            object_cache
                .get_or_load_manifest_list(location, not_loaded())
                .await
                .is_err()
        );
        assert!(
            object_cache
                .get_or_load_manifest(manifest_file, not_loaded())
                .await
                .is_err()
        );
        assert!(object_cache.cache.get().is_none());
    }
}
