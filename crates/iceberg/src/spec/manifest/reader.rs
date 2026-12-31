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

use bytes::Bytes;
use futures::future::try_join_all;
use tokio::sync::{Semaphore, SemaphorePermit};

use super::{Manifest, ManifestMetadata};
use crate::avro::{Part, split};
use crate::encryption::{EncryptedInputFile, StandardKeyMetadata};
use crate::error::{Result, invalid_data};
use crate::io::FileIO;
use crate::io::object_cache::ObjectCache;
use crate::runtime::{Runtime, RuntimeHandle};
use crate::spec::{ManifestContentType, ManifestEntry, ManifestFile};
use crate::{Error, ErrorKind};

/// Reads a manifest file referenced by a manifest list entry, transparently
/// decrypting it when the entry records key metadata and caching the result.
#[derive(Debug)]
pub struct ManifestReader {
    file_io: FileIO,
    /// Manifests are parsed on this runtime's cpu handle, so many manifests, and
    /// the parts of a large one, decode in parallel instead of on the calling task.
    runtime: Runtime,
    object_cache: Arc<ObjectCache>,
    /// How many tasks this reader parses manifests on at once.
    max_parse_tasks: usize,
    /// Holds `max_parse_tasks` permits, one per parse task.
    parse_tasks: Arc<Semaphore>,
}

impl ManifestReader {
    /// Create a manifest reader that parses manifests on `runtime` and caches
    /// them in `object_cache`.
    pub(crate) fn new(file_io: FileIO, runtime: Runtime, object_cache: Arc<ObjectCache>) -> Self {
        let max_parse_tasks = runtime.cpu().workers();
        Self {
            file_io,
            runtime,
            object_cache,
            max_parse_tasks,
            parse_tasks: Arc::new(Semaphore::new(max_parse_tasks)),
        }
    }

    /// Parses manifests on at most `tasks` tasks at once, or on one per cpu worker
    /// if `tasks` is 0, which `try_for_each_concurrent` takes as no limit.
    pub(crate) fn with_max_parse_tasks(mut self, tasks: usize) -> Self {
        let workers = self.runtime.cpu().workers();
        self.max_parse_tasks = if tasks == 0 {
            workers
        } else {
            workers.min(tasks)
        };
        self.parse_tasks = Arc::new(Semaphore::new(self.max_parse_tasks));
        self
    }

    #[cfg(test)]
    pub(crate) fn max_parse_tasks(&self) -> usize {
        self.max_parse_tasks
    }

    /// Returns the manifest described by `manifest_file`, reading, decrypting
    /// and parsing it only if the reader's cache does not already hold it.
    ///
    /// The returned manifest may be shared with the cache and other readers.
    ///
    /// The file is fetched on the calling task and parsed on the reader's cpu
    /// runtime. A parse that panics, or a cpu runtime that has shut down, returns
    /// an [`ErrorKind::Unexpected`](crate::ErrorKind::Unexpected) error naming the
    /// manifest.
    pub async fn read(&self, manifest_file: &ManifestFile) -> Result<Arc<Manifest>> {
        self.read_among(manifest_file, 0).await
    }

    /// Like [`Self::read`], for one of several manifests read together that hold
    /// `total_bytes` in all. A large manifest gets parse tasks in proportion to its
    /// share of those bytes, so many large manifests parse whole.
    pub(crate) async fn read_among(
        &self,
        manifest_file: &ManifestFile,
        total_bytes: u64,
    ) -> Result<Arc<Manifest>> {
        self.object_cache
            .get_or_load_manifest(
                manifest_file,
                self.read_uncached(manifest_file, total_bytes),
            )
            .await
    }

    async fn read_uncached(
        &self,
        manifest_file: &ManifestFile,
        total_bytes: u64,
    ) -> Result<Manifest> {
        let input_file = self.file_io.new_input(&manifest_file.manifest_path)?;
        let key_metadata = manifest_file
            .key_metadata
            .as_deref()
            .map(StandardKeyMetadata::decode)
            .transpose()?;
        let bytes = match key_metadata {
            Some(key_metadata) => {
                EncryptedInputFile::new(input_file, key_metadata)
                    .read()
                    .await?
            }
            None => input_file.read().await?,
        };

        let parts = parse_parts(bytes.len(), self.max_parse_tasks, total_bytes);
        let (cpu, parse_tasks) = (self.runtime.cpu().clone(), self.parse_tasks.clone());
        let path = manifest_file.manifest_path.clone();
        // The parse waits for its tasks on the cpu runtime, so a freed task starts the
        // next parse there instead of waking the caller to spawn it.
        let (metadata, mut entries) = self
            .runtime
            .cpu()
            .spawn(async move {
                let tasks = take_parse_tasks(&parse_tasks, parts).await?;
                parse(&cpu, bytes, &path, tasks).await
            })
            .abort_on_drop()
            .await
            // A `JoinError` names no manifest; a parse error already does.
            .map_err(|err| err.with_context("manifest", &manifest_file.manifest_path))??;

        for entry in &mut entries {
            entry.inherit_data(manifest_file);
        }

        self.assign_first_row_ids(manifest_file, &mut entries)?;

        Ok(Manifest::new(metadata, entries))
    }

    /// Assigns `first_row_id` to the live data-file entries, following the
    /// row-lineage inheritance rules in
    /// <https://github.com/apache/iceberg/blob/main/format/spec.md#first-row-id-inheritance>.
    ///
    /// With a manifest-level `first_row_id`, each live entry lacking one is
    /// assigned the running id, which then advances by that entry's record
    /// count; entries that already carry a `first_row_id` keep it and do not
    /// advance the counter. Without a manifest-level `first_row_id`, any
    /// inherited per-entry value is cleared so callers never observe a stale id.
    fn assign_first_row_ids(
        &self,
        manifest_file: &ManifestFile,
        entries: &mut [ManifestEntry],
    ) -> Result<()> {
        // A `first_row_id` is only valid on data manifests. Delete files always
        // have a null `first_row_id`, so there is nothing to assign or clear; a
        // stray value on a delete manifest is a spec violation by the writer,
        // which we surface without failing the read.
        if manifest_file.content != ManifestContentType::Data {
            if let Some(manifest_first_row_id) = manifest_file.first_row_id {
                tracing::warn!(
                    "Ignoring first_row_id {manifest_first_row_id} on delete manifest {}",
                    manifest_file.manifest_path
                );
            }

            return Ok(());
        }

        let Some(manifest_first_row_id) = manifest_file.first_row_id else {
            // A data manifest with no manifest-level `first_row_id` predates row
            // lineage; clear any per-entry value inherited from an earlier read.
            for entry in entries {
                entry.data_file.first_row_id = None;
            }

            return Ok(());
        };

        let mut next_row_id = i64::try_from(manifest_first_row_id).map_err(|_| {
            invalid_data!("Invalid first_row_id: {manifest_first_row_id} (exceeds i64::MAX)")
        })?;

        for entry in entries {
            if !entry.is_alive() {
                continue;
            }

            if entry.data_file.first_row_id.is_none() {
                let file_first_row_id = next_row_id;
                entry.data_file.first_row_id = Some(file_first_row_id);
                let record_count = entry.data_file.record_count;
                next_row_id = file_first_row_id.checked_add_unsigned(record_count).ok_or_else(|| {
                    invalid_data!("Row ID overflow assigning first_row_id in {}. File first_row_id: {file_first_row_id}, record count: {record_count}",
                            manifest_file.manifest_path)
                })?;
            }
        }

        Ok(())
    }
}

/// The total length of `manifests`, as [`ManifestReader::read_among`] takes it.
pub(crate) fn manifests_length<'a>(manifests: impl IntoIterator<Item = &'a ManifestFile>) -> u64 {
    manifests
        .into_iter()
        .map(|m| u64::try_from(m.manifest_length).unwrap_or(0))
        .fold(0, u64::saturating_add)
}

/// Minimum bytes per part when parsing a manifest in parallel.
///
/// Each part parses the manifest's header again, about 0.3 ms for a 150-column
/// table against about 9 ms to decode 512 KiB of entries. On 16 threads, 256 KiB
/// parts parse a 4 MiB manifest about 10% faster than 512 KiB parts for about 20%
/// more CPU, and 1 MiB parts are about 40% slower.
const PARSE_PART_BYTES: usize = 512 << 10;

/// Parts a manifest of `len` bytes is parsed in with `tasks` parse tasks, among
/// manifests of `total` bytes read together: one per [`PARSE_PART_BYTES`], up to its
/// share of the tasks, `tasks * len / total` rounded up.
fn parse_parts(len: usize, tasks: usize, total: u64) -> usize {
    let len64 = len as u64;
    let tasks = if total > len64 {
        // At most `tasks`, because `len64 < total`, so the cast doesn't truncate.
        (tasks as u128 * u128::from(len64)).div_ceil(u128::from(total)) as usize
    } else {
        tasks
    };
    (len / PARSE_PART_BYTES).min(tasks)
}

/// One parse task from `tasks`, waiting for it while all are taken, and up to
/// `parts` in all if more are free.
async fn take_parse_tasks(tasks: &Semaphore, parts: usize) -> Result<SemaphorePermit<'_>> {
    let mut held = tasks.acquire().await.map_err(|err| {
        Error::new(ErrorKind::Unexpected, "Manifest parse tasks closed").with_source(err)
    })?;
    let more = parts.saturating_sub(1).min(tasks.available_permits());
    if let Ok(more) = u32::try_from(more)
        && let Ok(extra) = tasks.try_acquire_many(more)
    {
        held.merge(extra);
    }
    Ok(held)
}

/// Hands back any permits in `tasks` beyond `keep`.
fn keep_parse_tasks(tasks: &mut SemaphorePermit<'_>, keep: usize) {
    if tasks.num_permits() > keep {
        drop(tasks.split(tasks.num_permits() - keep));
    }
}

/// Parses the manifest `bytes` in parts of its Avro blocks at once on `cpu` (see
/// [`split`]), up to one part per permit in `tasks`, its entries kept in file order.
/// Permits `split` doesn't use, and all but one on the whole-file parse, are handed
/// back before parsing. If the parts don't parse to the entries their blocks hold, the
/// whole file is parsed on the calling task, as it is when it doesn't split. A manifest
/// whose schema or metadata is invalid fails to parse in every part, then once more
/// whole, before its error is returned.
async fn parse(
    cpu: &RuntimeHandle,
    bytes: Bytes,
    path: &str,
    mut tasks: SemaphorePermit<'_>,
) -> Result<(ManifestMetadata, Vec<ManifestEntry>)> {
    // A `JoinError` (the parse panicked, or the cpu runtime shut down) names no
    // manifest; a parse error already does.
    let named = |err: Error| err.with_context("manifest", path);
    let parts = tasks.num_permits();
    if let Some(parts) = split(&bytes, parts) {
        keep_parse_tasks(&mut tasks, parts.len());
        let parses = parts.into_iter().map(|part| {
            let (bytes, path) = (bytes.clone(), path.to_string());
            cpu.spawn(async move { parse_part(&bytes, &part, &path) })
                .abort_on_drop()
        });
        let parsed: Option<Vec<_>> = try_join_all(parses)
            .await
            .map_err(named)?
            .into_iter()
            .collect();
        if let Some(parts) = parsed {
            let mut entries = Vec::with_capacity(parts.iter().map(|(_, e)| e.len()).sum());
            let mut metadata = None;
            for (part_metadata, part_entries) in parts {
                metadata.get_or_insert(part_metadata);
                entries.extend(part_entries);
            }
            if let Some(metadata) = metadata {
                return Ok((metadata, entries));
            }
        }
        tracing::debug!("Manifest {path} could not be parsed in parts. Parsing the whole file.");
    } else if parts > 1 {
        tracing::debug!("Manifest {path} could not be split into parts. Parsing the whole file.");
    }
    keep_parse_tasks(&mut tasks, 1);
    Manifest::try_from_avro_bytes(&bytes, Some(path))
}

/// `part` of `bytes` parsed, or `None` if it doesn't parse to the entries its blocks hold.
fn parse_part(
    bytes: &[u8],
    part: &Part,
    path: &str,
) -> Option<(ManifestMetadata, Vec<ManifestEntry>)> {
    Manifest::try_from_avro_blocks(
        &bytes[..part.header],
        &bytes[part.blocks.clone()],
        Some(path),
    )
    .ok()
    .filter(|(_, entries)| entries.len() as u64 == part.objects)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use rand::rngs::StdRng;
    use rand::{RngCore, SeedableRng};

    use super::*;
    use crate::ErrorKind;
    use crate::encryption::{EncryptedOutputFile, StandardKeyMetadata};
    use crate::io::FileIO;
    use crate::spec::{
        DataContentType, DataFile, DataFileBuilder, DataFileFormat, ManifestEntry, ManifestStatus,
        ManifestWriterBuilder, NestedField, PartitionSpec, PrimitiveType, Schema, Struct, Type,
    };
    use crate::test_utils::{test_runtime, uncached_manifest_reader};

    #[tokio::test]
    async fn test_read_plaintext_manifest_inherits_entries() {
        let schema = test_schema();
        let partition_spec = PartitionSpec::builder(schema.clone())
            .with_spec_id(0)
            .build()
            .unwrap();

        let io = FileIO::new_with_memory();
        let path = "memory:///table/metadata/plain.avro";
        let mut writer = ManifestWriterBuilder::new(
            io.new_output(path).unwrap(),
            Some(1),
            schema.clone(),
            partition_spec,
        )
        .build_v2_data();
        writer.add_entry(test_entry()).unwrap();
        // Writing the manifest yields the manifest list entry describing it.
        let manifest_file = writer.write_manifest_file().await.unwrap();

        let manifest = uncached_manifest_reader(io, test_runtime())
            .read(&manifest_file)
            .await
            .unwrap();
        assert_eq!(manifest.entries().len(), 1);
        assert_eq!(
            manifest.entries()[0].data_file().file_path(),
            "memory:///table/data/00000.parquet"
        );
        // Entries must inherit values from the manifest list entry.
        assert_eq!(
            manifest.entries()[0].sequence_number(),
            Some(manifest_file.sequence_number)
        );
        assert_eq!(
            manifest.entries()[0].snapshot_id(),
            Some(manifest_file.added_snapshot_id)
        );
    }

    /// Per spec, inheritance does not apply to v1: a v1 manifest's entries read
    /// with sequence number 0 even when the manifest list entry referencing them
    /// carries a nonzero one.
    #[tokio::test]
    async fn test_read_v1_manifest_defaults_sequence_number_to_zero() {
        let schema = test_schema();
        let partition_spec = PartitionSpec::builder(schema.clone())
            .with_spec_id(0)
            .build()
            .unwrap();

        let io = FileIO::new_with_memory();
        let path = "memory:///table/metadata/v1.avro";
        let mut writer = ManifestWriterBuilder::new(
            io.new_output(path).unwrap(),
            Some(1),
            schema.clone(),
            partition_spec,
        )
        .build_v1();
        writer.add_entry(test_entry()).unwrap();
        let mut manifest_file = writer.write_manifest_file().await.unwrap();
        manifest_file.sequence_number = 36;

        let manifest = uncached_manifest_reader(io, test_runtime())
            .read(&manifest_file)
            .await
            .unwrap();
        assert_eq!(manifest.entries()[0].sequence_number(), Some(0));
        assert_eq!(manifest.entries()[0].file_sequence_number, Some(0));
    }

    /// A parse spawned on a shut-down cpu runtime fails with a `JoinError`,
    /// which names no file; the reader must add the manifest path itself.
    #[tokio::test]
    async fn test_read_names_manifest_when_parse_is_cancelled() {
        let schema = test_schema();
        let partition_spec = PartitionSpec::builder(schema.clone())
            .with_spec_id(0)
            .build()
            .unwrap();

        let io = FileIO::new_with_memory();
        let path = "memory:///table/metadata/cancelled.avro";
        let mut writer = ManifestWriterBuilder::new(
            io.new_output(path).unwrap(),
            Some(1),
            schema.clone(),
            partition_spec,
        )
        .build_v2_data();
        writer.add_entry(test_entry()).unwrap();
        let manifest_file = writer.write_manifest_file().await.unwrap();

        let cpu_rt = tokio::runtime::Builder::new_multi_thread().build().unwrap();
        let runtime = Runtime::new(&cpu_rt);
        cpu_rt.shutdown_background();

        let err = uncached_manifest_reader(io, runtime)
            .read(&manifest_file)
            .await
            .expect_err("a cancelled parse must fail the read");
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(err.to_string().contains(path), "{err}");
    }

    #[tokio::test]
    async fn test_read_encrypted_manifest_roundtrip() {
        let schema = test_schema();
        let partition_spec = PartitionSpec::builder(schema.clone())
            .with_spec_id(0)
            .build()
            .unwrap();

        let io = FileIO::new_with_memory();
        let path = "memory:///table/metadata/encrypted.avro";
        let encrypted_output =
            EncryptedOutputFile::new(io.new_output(path).unwrap(), key_metadata());

        let mut writer = ManifestWriterBuilder::new_from_encrypted(
            encrypted_output,
            Some(1),
            schema.clone(),
            partition_spec,
        )
        .unwrap()
        .build_v3_data();
        writer.add_entry(test_entry()).unwrap();
        // The returned manifest list entry records the key metadata.
        let manifest_file = writer.write_manifest_file().await.unwrap();
        assert!(manifest_file.key_metadata.is_some());

        // Reading with the recorded key metadata must recover the entry.
        let manifest = uncached_manifest_reader(io.clone(), test_runtime())
            .read(&manifest_file)
            .await
            .unwrap();
        assert_eq!(manifest.entries().len(), 1);
        assert_eq!(
            manifest.entries()[0].data_file().file_path(),
            "memory:///table/data/00000.parquet"
        );

        // Without the key metadata the encrypted bytes must not read as plaintext.
        let mut plaintext_entry = manifest_file.clone();
        plaintext_entry.key_metadata = None;
        assert!(
            uncached_manifest_reader(io, test_runtime())
                .read(&plaintext_entry)
                .await
                .is_err(),
            "encrypted manifest must not parse as plaintext"
        );
    }

    #[tokio::test]
    async fn test_cached_read_keys_on_first_row_id() {
        let schema = test_schema();
        let partition_spec = PartitionSpec::builder(schema.clone())
            .with_spec_id(0)
            .build()
            .unwrap();

        let io = FileIO::new_with_memory();
        let path = "memory:///table/metadata/first_row_id.avro";
        let mut writer = ManifestWriterBuilder::new(
            io.new_output(path).unwrap(),
            Some(1),
            schema,
            partition_spec,
        )
        .build_v3_data();
        writer.add_entry(test_entry()).unwrap();
        let manifest_file = writer.write_manifest_file().await.unwrap();

        // Two manifest-list references to the same physical manifest carrying
        // different offsets, as time travel or two branches would produce.
        let mut manifest_file_a = manifest_file.clone();
        manifest_file_a.first_row_id = Some(1000);
        let mut manifest_file_b = manifest_file;
        manifest_file_b.first_row_id = Some(2000);

        let reader = ManifestReader::new(io, test_runtime(), Arc::new(ObjectCache::new()));
        let manifest_a = reader.read(&manifest_file_a).await.unwrap();
        let manifest_b = reader.read(&manifest_file_b).await.unwrap();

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
    async fn test_cached_read_keys_on_sequence_number() {
        let schema = test_schema();
        let partition_spec = PartitionSpec::builder(schema.clone())
            .with_spec_id(0)
            .build()
            .unwrap();

        // A v2 manifest: entries carry no sequence number of their own and
        // `first_row_id` stays `None`, so only the sequence number distinguishes
        // the two references below.
        let io = FileIO::new_with_memory();
        let path = "memory:///table/metadata/retried.avro";
        let mut writer = ManifestWriterBuilder::new(
            io.new_output(path).unwrap(),
            Some(1),
            schema,
            partition_spec,
        )
        .build_v2_data();
        writer.add_entry(test_entry()).unwrap();
        let manifest_file = writer.write_manifest_file().await.unwrap();
        assert_eq!(manifest_file.first_row_id, None);

        // First attempt's manifest list assigns 35; after a rebase the retry's
        // manifest list assigns 36 to the same physical manifest.
        let mut first_attempt = manifest_file.clone();
        first_attempt.sequence_number = 35;
        let mut retry = manifest_file;
        retry.sequence_number = 36;

        let reader = ManifestReader::new(io, test_runtime(), Arc::new(ObjectCache::new()));
        let first = reader.read(&first_attempt).await.unwrap();
        let second = reader.read(&retry).await.unwrap();

        assert_eq!(first.entries()[0].sequence_number(), Some(35));
        assert_eq!(second.entries()[0].sequence_number(), Some(36));
    }

    const BIG_PATH: &str = "memory:///table/metadata/big.avro";

    /// Writes a v2 data manifest of `entries` entries at [`BIG_PATH`], each with
    /// `padding` random bytes of key metadata.
    async fn write_manifest(io: &FileIO, entries: u64, padding: usize) -> ManifestFile {
        let schema = test_schema();
        let partition_spec = PartitionSpec::builder(schema.clone())
            .with_spec_id(0)
            .build()
            .unwrap();
        let mut writer = ManifestWriterBuilder::new(
            io.new_output(BIG_PATH).unwrap(),
            Some(1),
            schema,
            partition_spec,
        )
        .build_v2_data();
        let mut rng = StdRng::seed_from_u64(0);
        for i in 0..entries {
            let mut entry = test_entry();
            entry.data_file.file_path = format!("memory:///table/data/{i:05}.parquet");
            entry.data_file.record_count = i;
            if padding > 0 {
                let mut bytes = vec![0; padding];
                rng.fill_bytes(&mut bytes);
                entry.data_file.key_metadata = Some(bytes);
            }
            writer.add_entry(entry).unwrap();
        }
        writer.write_manifest_file().await.unwrap()
    }

    /// A v2 data manifest of 3,000 entries, which spans several Avro blocks.
    async fn big_manifest() -> Bytes {
        let io = FileIO::new_with_memory();
        write_manifest(&io, 3000, 0).await;
        io.new_input(BIG_PATH).unwrap().read().await.unwrap()
    }

    /// `manifest` with the first block of its second part, when split into `parts`,
    /// corrupted so that the part fails to parse.
    fn corrupt_part(manifest: &[u8], parts: usize) -> Vec<u8> {
        let mut bytes = manifest.to_vec();
        // Skip the object count and size of the second part's first block, and give
        // its deflate data the reserved block type.
        let mut at = split(&bytes, parts).unwrap()[1].blocks.start;
        for _ in 0..2 {
            while bytes[at] & 0x80 != 0 {
                at += 1;
            }
            at += 1;
        }
        bytes[at] |= 0b110;
        assert!(split(&bytes, parts).is_some());
        bytes
    }

    #[test]
    fn test_parse_parts() {
        const MIB: usize = 1 << 20;
        // (bytes, tasks, bytes read together as a multiple of `bytes`, parts)
        for (len, tasks, together, parts) in [
            (MIB - 1, 8, 0, 1),
            (MIB, 8, 0, 2),
            (64 * MIB, 8, 0, 8),
            (64 * MIB, 1, 0, 1),
            (64 * MIB, 16, 1, 16),
            (64 * MIB, 16, 4, 4),
            (64 * MIB, 16, 3, 6),
            (64 * MIB, 16, 64, 1),
            (MIB, 16, 4, 2),
        ] {
            assert_eq!(
                parse_parts(len, tasks, len as u64 * together),
                parts,
                "{len} bytes, {tasks} tasks, {together}x read together"
            );
        }
    }

    #[test]
    fn test_manifests_length_saturates() {
        let mut corrupt = manifest_file(ManifestContentType::Data, None);
        corrupt.manifest_length = i64::MAX;
        assert_eq!(manifests_length([&corrupt, &corrupt, &corrupt]), u64::MAX);
    }

    #[tokio::test]
    async fn test_take_parse_tasks_stays_within_the_limit() {
        let workers = |n| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(n)
                .build()
                .unwrap()
        };
        let (four, two) = (workers(4), workers(2));
        let reader = uncached_manifest_reader(FileIO::new_with_memory(), Runtime::new(&four));
        let a = take_parse_tasks(&reader.parse_tasks, 10).await.unwrap();
        assert_eq!(a.num_permits(), 4);
        drop(a);
        let b = take_parse_tasks(&reader.parse_tasks, 1).await.unwrap();
        let c = take_parse_tasks(&reader.parse_tasks, 10).await.unwrap();
        assert_eq!((b.num_permits(), c.num_permits()), (1, 3));

        // The cpu runtime's workers cap the limit, and stand in for a limit of 0,
        // which `try_for_each_concurrent` takes as no limit.
        for tasks in [4, 0] {
            let reader = uncached_manifest_reader(FileIO::new_with_memory(), Runtime::new(&two))
                .with_max_parse_tasks(tasks);
            assert_eq!(reader.max_parse_tasks, 2, "limit {tasks}");
        }
        four.shutdown_background();
        two.shutdown_background();
    }

    /// A read waits for a parse task while the reader's tasks are all taken.
    #[tokio::test]
    async fn test_read_waits_for_a_parse_task() {
        let schema = test_schema();
        let partition_spec = PartitionSpec::builder(schema.clone())
            .with_spec_id(0)
            .build()
            .unwrap();
        let io = FileIO::new_with_memory();
        let mut writer = ManifestWriterBuilder::new(
            io.new_output("memory:///table/metadata/waits.avro")
                .unwrap(),
            Some(1),
            schema,
            partition_spec,
        )
        .build_v2_data();
        writer.add_entry(test_entry()).unwrap();
        let manifest_file = writer.write_manifest_file().await.unwrap();
        let reader = uncached_manifest_reader(io, test_runtime()).with_max_parse_tasks(1);

        let taken = reader.parse_tasks.acquire().await.unwrap();
        let mut read = std::pin::pin!(reader.read(&manifest_file));
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(100), read.as_mut())
                .await
                .is_err()
        );
        drop(taken);
        read.await.unwrap();
    }

    /// A manifest parsed in parts of its Avro blocks reads the same entries, in
    /// order, as one parsed whole, and each part parses on its own.
    #[tokio::test]
    async fn test_parse_in_parts_matches_whole_parse() {
        let testdata = |name| format!("{}/testdata/manifests/{name}", env!("CARGO_MANIFEST_DIR"));
        let pyiceberg = testdata("pyiceberg-v2-data.avro");
        // One block, repeated so the file splits.
        let repeat_block = |path: &str| -> Bytes {
            let one_block = std::fs::read(path).unwrap();
            let sync = &one_block[one_block.len() - 16..];
            let block = &one_block[one_block.windows(16).position(|w| w == sync).unwrap() + 16..];
            [&one_block[..], block, block, block].concat().into()
        };
        // Its header defines a named type twice.
        let repeated = testdata("repeated-decimal-type-definitions.avro");
        let java = testdata("java-v2-nested-bucket.avro");
        let manifests = [
            (BIG_PATH, big_manifest().await),
            (
                pyiceberg.as_str(),
                std::fs::read(&pyiceberg).unwrap().into(),
            ),
            (repeated.as_str(), repeat_block(&repeated)),
            (java.as_str(), repeat_block(&java)),
        ];
        let tasks = Semaphore::new(4);
        for (path, bytes) in manifests {
            let parts = split(&bytes, 4).expect(path);
            for part in &parts {
                assert!(parse_part(&bytes, part, path).is_some(), "{path}");
            }
            let permit = take_parse_tasks(&tasks, 4).await.unwrap();
            let parsed = parse(test_runtime().cpu(), bytes.clone(), path, permit)
                .await
                .unwrap();
            assert_eq!(tasks.available_permits(), 4, "{path}");
            assert_eq!(
                parsed,
                Manifest::try_from_avro_bytes(&bytes, Some(path)).unwrap()
            );
        }
    }

    /// A read through `read_among` returns its parse tasks when the manifest parses in
    /// parts and when a part fails, and dropping a read stops its parse task.
    #[test]
    fn test_read_among_returns_parse_tasks() {
        let tokio = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_time()
            .build()
            .unwrap();
        let io = FileIO::new_with_memory();
        let reader =
            uncached_manifest_reader(io.clone(), Runtime::new(&tokio)).with_max_parse_tasks(2);
        let tasks = &reader.parse_tasks;

        tokio.block_on(async {
            // Large enough for `read_among` to split it, with few entries to decode.
            let file = write_manifest(&io, 8, 160 << 10).await;
            let bytes = io.new_input(BIG_PATH).unwrap().read().await.unwrap();
            let total = manifests_length([&file]);
            assert_eq!(parse_parts(bytes.len(), 2, total), 2);
            assert_eq!(split(&bytes, 2).unwrap().len(), 2);

            let manifest = reader.read_among(&file, total).await.unwrap();
            assert_eq!(manifest.entries().len(), 8);
            assert_eq!(tasks.available_permits(), 2);

            let corrupt = Bytes::from(corrupt_part(&bytes, 2));
            let mut corrupt_file = file.clone();
            corrupt_file.manifest_path = "memory:///table/metadata/corrupt.avro".to_string();
            io.new_output(&corrupt_file.manifest_path)
                .unwrap()
                .write(corrupt.clone())
                .await
                .unwrap();
            let err = reader.read_among(&corrupt_file, total).await.unwrap_err();
            let whole = Manifest::try_from_avro_bytes(&corrupt, Some(&corrupt_file.manifest_path))
                .unwrap_err();
            assert_eq!(err.to_string(), whole.to_string());
            assert_eq!(tasks.available_permits(), 2);

            // With every permit taken, the spawned parse task releases its handle on
            // `parse_tasks` only if dropping the read aborts it.
            let taken = tasks.acquire_many(2).await.unwrap();
            let mut read = Box::pin(reader.read_among(&file, total));
            assert!(futures::poll!(read.as_mut()).is_pending());
            assert_eq!(Arc::strong_count(tasks), 2);
            drop(read);
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                while Arc::strong_count(tasks) > 1 {
                    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                }
            })
            .await
            .unwrap();
            drop(taken);
            assert_eq!(tasks.available_permits(), 2);
        });
    }

    /// A part that fails to parse fails the read with the whole file's parse error.
    #[tokio::test]
    async fn test_parse_returns_whole_file_error_when_a_part_fails() {
        let bytes = corrupt_part(&big_manifest().await, 4);
        let tasks = Semaphore::new(4);

        let err = parse(
            test_runtime().cpu(),
            Bytes::from(bytes.clone()),
            BIG_PATH,
            take_parse_tasks(&tasks, 4).await.unwrap(),
        )
        .await
        .unwrap_err();
        assert_eq!(tasks.available_permits(), 4);
        let whole = Manifest::try_from_avro_bytes(&bytes, Some(BIG_PATH)).unwrap_err();
        assert_eq!(err.to_string(), whole.to_string());
    }

    #[tokio::test]
    async fn test_parse_part_checks_entry_count() {
        let bytes = big_manifest().await;
        let mut part = split(&bytes, 4).unwrap().remove(0);
        assert!(parse_part(&bytes, &part, BIG_PATH).is_some());
        part.objects += 1;
        assert!(parse_part(&bytes, &part, BIG_PATH).is_none());
    }

    fn test_schema() -> Arc<Schema> {
        Arc::new(
            Schema::builder()
                .with_fields(vec![Arc::new(NestedField::optional(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Long),
                ))])
                .build()
                .unwrap(),
        )
    }

    fn test_entry() -> ManifestEntry {
        ManifestEntry {
            status: ManifestStatus::Added,
            snapshot_id: None,
            sequence_number: None,
            file_sequence_number: None,
            data_file: DataFile {
                content: DataContentType::Data,
                file_path: "memory:///table/data/00000.parquet".to_string(),
                file_format: DataFileFormat::Parquet,
                partition: Struct::empty(),
                record_count: 1,
                file_size_in_bytes: 4096,
                column_sizes: HashMap::new(),
                value_counts: HashMap::new(),
                null_value_counts: HashMap::new(),
                nan_value_counts: HashMap::new(),
                lower_bounds: HashMap::new(),
                upper_bounds: HashMap::new(),
                key_metadata: None,
                split_offsets: None,
                equality_ids: None,
                sort_order_id: None,
                partition_spec_id: 0,
                first_row_id: None,
                referenced_data_file: None,
                content_offset: None,
                content_size_in_bytes: None,
                absent_metrics: Default::default(),
            },
        }
    }

    fn key_metadata() -> StandardKeyMetadata {
        StandardKeyMetadata::try_new(b"0123456789abcdef").unwrap()
    }

    /// A reader with an unused in-memory `FileIO`, for exercising the pure
    /// row-id assignment logic without touching storage.
    fn test_reader() -> ManifestReader {
        uncached_manifest_reader(FileIO::new_with_memory(), test_runtime())
    }

    /// Builds a data-file manifest entry with the given status, record count,
    /// and pre-existing `first_row_id`.
    fn data_entry(
        status: ManifestStatus,
        record_count: u64,
        first_row_id: Option<i64>,
    ) -> ManifestEntry {
        let data_file = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path("s3://bucket/table/data/00000.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(4096)
            .record_count(record_count)
            .first_row_id(first_row_id)
            .build()
            .unwrap();

        ManifestEntry::builder()
            .status(status)
            .data_file(data_file)
            .build()
    }

    /// Builds a manifest file with the given content type and manifest-level
    /// `first_row_id`. Other fields are irrelevant to row-id assignment.
    fn manifest_file(content: ManifestContentType, first_row_id: Option<u64>) -> ManifestFile {
        ManifestFile {
            manifest_path: "memory:///m.avro".to_string(),
            manifest_length: 0,
            partition_spec_id: 0,
            content,
            sequence_number: 0,
            min_sequence_number: 0,
            added_snapshot_id: 0,
            added_files_count: None,
            existing_files_count: None,
            deleted_files_count: None,
            added_rows_count: None,
            existing_rows_count: None,
            deleted_rows_count: None,
            partitions: None,
            key_metadata: None,
            first_row_id,
        }
    }

    #[test]
    fn test_assign_first_row_ids_interleaved() {
        let manifest = manifest_file(ManifestContentType::Data, Some(10));
        let mut entries = vec![
            data_entry(ManifestStatus::Added, 3, None),
            // A pre-assigned entry between two assigned ones: it keeps its id and
            // must not advance the running counter.
            data_entry(ManifestStatus::Added, 5, Some(100)),
            // A deleted entry with a pre-set id: it is skipped, so the id is
            // preserved verbatim and does not advance the counter.
            data_entry(ManifestStatus::Deleted, 7, Some(999)),
            data_entry(ManifestStatus::Existing, 2, None),
        ];

        test_reader()
            .assign_first_row_ids(&manifest, &mut entries)
            .unwrap();

        assert_eq!(entries[0].data_file.first_row_id, Some(10));
        assert_eq!(entries[1].data_file.first_row_id, Some(100));
        assert_eq!(entries[2].data_file.first_row_id, Some(999));
        // 10 + 3 = 13; the preserved and deleted entries in between do not move it.
        assert_eq!(entries[3].data_file.first_row_id, Some(13));
    }

    #[test]
    fn test_assign_first_row_ids_clears_without_manifest_first_row_id() {
        // A data manifest with no manifest-level first_row_id predates row
        // lineage: any per-entry value inherited from an earlier read is cleared
        // so callers never observe a stale id.
        let manifest = manifest_file(ManifestContentType::Data, None);
        let mut entries = vec![
            data_entry(ManifestStatus::Added, 3, None),
            data_entry(ManifestStatus::Existing, 5, Some(100)),
        ];

        test_reader()
            .assign_first_row_ids(&manifest, &mut entries)
            .unwrap();

        assert_eq!(entries[0].data_file.first_row_id, None);
        assert_eq!(entries[1].data_file.first_row_id, None);
    }

    #[test]
    fn test_assign_first_row_ids_ignores_delete_manifest() {
        // A stray first_row_id on a delete manifest is a writer-side spec
        // violation; the read ignores it rather than failing, and does not
        // assign ids to the entries.
        let manifest = manifest_file(ManifestContentType::Deletes, Some(10));
        let mut entries = vec![data_entry(ManifestStatus::Added, 3, None)];

        test_reader()
            .assign_first_row_ids(&manifest, &mut entries)
            .unwrap();

        assert_eq!(entries[0].data_file.first_row_id, None);
    }

    #[test]
    fn test_assign_first_row_ids_rejects_oversized_manifest_first_row_id() {
        // A manifest-level first_row_id above i64::MAX cannot be represented as the
        // signed running counter and must be rejected.
        let manifest = manifest_file(ManifestContentType::Data, Some(i64::MAX as u64 + 1));
        let mut entries = vec![data_entry(ManifestStatus::Added, 3, None)];

        let err = test_reader()
            .assign_first_row_ids(&manifest, &mut entries)
            .expect_err("an oversized manifest first_row_id must be rejected");
        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert!(err.message().contains("Invalid first_row_id"));
    }

    #[test]
    fn test_assign_first_row_ids_rejects_counter_overflow() {
        // Advancing the running counter past i64::MAX must be rejected rather than
        // wrapping to a negative value that would corrupt subsequent assignments.
        let manifest = manifest_file(ManifestContentType::Data, Some(i64::MAX as u64));
        let mut entries = vec![data_entry(ManifestStatus::Added, 1, None)];

        let err = test_reader()
            .assign_first_row_ids(&manifest, &mut entries)
            .expect_err("counter overflow past i64::MAX must be rejected");
        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert!(err.message().contains("Row ID overflow"));
    }
}
