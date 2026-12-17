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

//! Utility functions for catalog operations.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use futures::{StreamExt, TryStreamExt, stream};

use crate::Result;
use crate::io::FileIO;
use crate::io::object_cache::ObjectCache;
use crate::spec::{ManifestFile, ManifestListReader, ManifestReader, TableMetadata};
use crate::table::Table;

const DELETE_CONCURRENCY: usize = 10;

/// Deletes all data and metadata files referenced by the given table metadata.
///
/// This mirrors the Java implementation's `CatalogUtil.dropTableData`.
/// It collects all manifest files, manifest lists, previous metadata files,
/// statistics files, and partition statistics files, then deletes them.
///
/// Data files within manifests are only deleted if the `gc.enabled` table
/// property is `true` (the default), to avoid corrupting other tables that
/// may share the same data files.
///
/// When it returns, `table_info`'s manifest cache, shared with its clones, is
/// cleared, since its entries may name deleted files.
pub async fn drop_table_data(table_info: &Table) -> Result<()> {
    let result = delete_table_files(table_info).await;
    // The table's cached manifests may name files the purge deleted.
    table_info.invalidate_object_cache();
    result
}

/// Deletes the files referenced by `table_info`.
///
/// Manifests and manifest lists are read uncached: each is read once, and caching
/// them would keep every parsed manifest in memory until the purge ends.
async fn delete_table_files(table_info: &Table) -> Result<()> {
    let mut manifest_lists_to_delete: HashSet<String> = HashSet::new();
    let mut manifests_to_delete: HashMap<String, ManifestFile> = HashMap::new();

    let metadata = table_info.metadata_ref();
    let io = table_info.file_io();
    let uncached = Arc::new(ObjectCache::with_disabled_cache());
    // Load all manifest lists concurrently
    let results: Vec<_> =
        futures::future::try_join_all(metadata.snapshots().map(|snapshot| async {
            let manifest_list = ManifestListReader::new(
                snapshot.clone(),
                io.clone(),
                metadata.clone(),
                table_info.encryption_manager().cloned(),
                uncached.clone(),
            )
            .load()
            .await?;
            Ok::<_, crate::Error>((snapshot.manifest_list().to_string(), manifest_list))
        }))
        .await?;

    for (manifest_list_location, manifest_list) in results {
        if !manifest_list_location.is_empty() {
            manifest_lists_to_delete.insert(manifest_list_location);
        }
        for manifest_file in manifest_list.entries() {
            manifests_to_delete.insert(manifest_file.manifest_path.clone(), manifest_file.clone());
        }
    }

    // Delete data files only if gc.enabled is true, to avoid corrupting shared tables
    if metadata.table_properties().gc_enabled()? {
        let manifest_reader =
            ManifestReader::new(io.clone(), table_info.runtime().clone(), uncached);
        delete_data_files(io, &manifest_reader, &manifests_to_delete).await?;
    }

    // Delete manifest files
    let manifest_paths: Vec<String> = manifests_to_delete.into_keys().collect();
    io.delete_stream(stream::iter(manifest_paths)).await?;

    // Delete manifest lists
    io.delete_stream(stream::iter(manifest_lists_to_delete))
        .await?;

    // Delete previous metadata files
    let prev_metadata_paths: Vec<String> = metadata
        .metadata_log()
        .iter()
        .map(|m| m.metadata_file.clone())
        .collect();
    io.delete_stream(stream::iter(prev_metadata_paths)).await?;

    // Delete statistics files
    let stats_paths: Vec<String> = metadata
        .statistics_iter()
        .map(|s| s.statistics_path.clone())
        .collect();
    io.delete_stream(stream::iter(stats_paths)).await?;

    // Delete partition statistics files
    let partition_stats_paths: Vec<String> = metadata
        .partition_statistics_iter()
        .map(|s| s.statistics_path.clone())
        .collect();
    io.delete_stream(stream::iter(partition_stats_paths))
        .await?;

    // Delete the current metadata file
    if let Some(location) = table_info.metadata_location() {
        io.delete(location).await?;
    }

    Ok(())
}

/// Deletes the previous metadata files tracked by `base` that `new` no longer tracks, if
/// `write.metadata.delete-after-commit.enabled` is `true` on `new`.
///
/// This mirrors the Java implementation's `CatalogUtil.deleteRemovedMetadataFiles`. Call it
/// only after `new` has been committed over `base`. Deletion is best-effort: failures are
/// logged rather than returned, since the commit has already succeeded.
pub async fn delete_removed_metadata_files(io: &FileIO, base: &TableMetadata, new: &TableMetadata) {
    match new
        .table_properties()
        .metadata_delete_after_commit_enabled()
    {
        Ok(true) => {}
        Ok(false) => return,
        Err(e) => {
            tracing::warn!("Skipping deletion of removed metadata files: {e}");
            return;
        }
    }

    let retained: HashSet<&str> = new
        .metadata_log()
        .iter()
        .map(|log| log.metadata_file.as_str())
        .collect();
    let removed = base
        .metadata_log()
        .iter()
        .map(|log| log.metadata_file.as_str())
        .filter(|path| !retained.contains(path));

    stream::iter(removed)
        .for_each_concurrent(DELETE_CONCURRENCY, |path| async move {
            if let Err(e) = io.delete(path).await {
                tracing::warn!("Failed to delete removed metadata file {path}: {e}");
            }
        })
        .await;
}

/// Reads manifests concurrently and deletes the data files referenced within.
async fn delete_data_files(
    io: &FileIO,
    manifest_reader: &ManifestReader,
    manifest_files: &HashMap<String, ManifestFile>,
) -> Result<()> {
    let total_bytes = manifest_files
        .values()
        .map(|m| u64::try_from(m.manifest_length).unwrap_or(0))
        .sum();
    stream::iter(manifest_files.values().map(Ok))
        .try_for_each_concurrent(DELETE_CONCURRENCY, |manifest_file| async move {
            let manifest = manifest_reader
                .read_among(manifest_file, total_bytes)
                .await?;
            let data_file_paths = manifest
                .entries()
                .iter()
                .map(|entry| entry.data_file.file_path().to_string())
                .collect::<Vec<_>>();

            io.delete_stream(stream::iter(data_file_paths)).await
        })
        .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::scan::TableTestFixture;
    use crate::test_utils::{append_to, data_file};

    #[tokio::test]
    async fn test_drop_table_data_clears_object_cache() {
        let fixture = TableTestFixture::new_empty();
        let data_file_path = format!("{}/data/a.parquet", fixture.table_location);
        let table = append_to(&fixture.table, vec![data_file(
            &fixture.table,
            &data_file_path,
            1,
        )])
        .await;
        let snapshot = table.metadata().current_snapshot().unwrap();
        let manifest_list = table.manifest_list_reader(snapshot).load().await.unwrap();
        let manifest_file = &manifest_list.entries()[0];
        table.manifest_reader().read(manifest_file).await.unwrap();

        drop_table_data(&table).await.unwrap();

        // With the files deleted, a read can only succeed from the cache.
        assert!(table.manifest_list_reader(snapshot).load().await.is_err());
        assert!(table.manifest_reader().read(manifest_file).await.is_err());
    }
}
