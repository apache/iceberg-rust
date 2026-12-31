<!--
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->


# RFC: Plan Scans over Arrow Manifests

**Status:** Draft  
**Target:** Apache Iceberg Rust (`iceberg-rust`)  
**Tracking issue:** [#3936](https://github.com/apache/iceberg-rust/issues/3936)

## 1. Motivation and Scope

### 1.1 Problem Statement

iceberg-rust decodes manifests and manifest lists twice. Scan planning and
transactions use the serde readers, `Manifest::parse_avro` and
`ManifestList::parse_with_version`. The Arrow readers, `read_manifest_entries`
and `read_manifest_list`, came from
[#3262](https://github.com/apache/iceberg-rust/issues/3262) so `pyiceberg-core`
could return manifests to PyIceberg as Arrow batches.
[#3936](https://github.com/apache/iceberg-rust/issues/3936) describes what
keeping both costs: the readers accept different files, fixes land in one reader
at a time, and the partition and metrics evaluators need an Arrow version next
to the struct version.

The spec already defines a manifest as [a valid Iceberg data
file](https://github.com/apache/iceberg/blob/a1c7e0cb9d3205f45331c53b1a97a99193cc8ba6/format/spec.md?plain=1#L864),
read with column projection. Format version 4, which [is not formally adopted
yet](https://github.com/apache/iceberg/blob/a1c7e0cb9d3205f45331c53b1a97a99193cc8ba6/format/spec.md?plain=1#L29),
would add a third decoder: its root and leaf manifests are Parquet files that
store column statistics as typed columns, and a root manifest can reference v1
to v3 Avro manifests. Reading manifests the way iceberg-rust reads data files
covers all three.

### 1.2 Scope

- Plan scans over Arrow batches: read the manifest list and manifests with the
  Arrow readers, prune with Arrow evaluators, and build `FileScanTask`s from the
  rows that remain.
- Keep `ManifestEntry`, `DataFile`, and `ManifestFile` for callers that need
  structs, such as transactions and `inspect`, by converting batches.
- Keep `Manifest::parse_avro` and `ManifestList::parse_with_version` as shims
  over the Arrow readers, and remove the serde readers.
- Share the reader that restores Iceberg field IDs from Avro files with the File
  Format API RFC ([#3958](https://github.com/apache/iceberg-rust/issues/3958)).
- Write manifests and manifest lists through `arrow-avro` too, so one Avro
  library reads and writes them.

### 1.3 Non-Goals

- Changing the Iceberg spec. The readers decode manifests as the spec defines
  them, and every change in this RFC is internal to iceberg-rust.
- Reading v4 manifests. The design keeps planning independent of the manifest
  format, but iceberg-rust doesn't read v4 metadata yet.

## 2. Proof of Concept

The proof of concept linked from this RFC's pull request plans scans with the
Arrow readers when `TableScanBuilder::with_arrow_manifests(true)` is set. It
caches decoded batches in the table's `ObjectCache`, and it builds on
[#3724](https://github.com/apache/iceberg-rust/issues/3724) and
[#3949](https://github.com/apache/iceberg-rust/issues/3949). The whole `iceberg`
library test suite passes with the Arrow path forced on.

The results below time `plan_files` on format v2 tables written by fast appends
and read from local disk. Each data file has statistics for all 12 columns, and
the table has an identity partition with 16 values. A cold plan runs with the
table's cache disabled. A warm plan reuses a table whose cache, at the default
32 MiB, an earlier plan filled. Each speedup divides a build's serde time by its
own Arrow time, so above 1.00x is faster. One build uses `arrow-avro` 60.2. The
other uses arrow-rs `main` at 6b68d17 with prototypes for parsing the writer
schema in one pass
([apache/arrow-rs#12722](https://github.com/apache/arrow-rs/issues/12722)) and
sizing buffers to the rows decoded
([apache/arrow-rs#12723](https://github.com/apache/arrow-rs/issues/12723)). The
serde columns show the 60.2 build's times. The prototypes build's serde times
were within 4% of them. The runs are local, on an Apple M5 Max with thin LTO, so
they show direction, not what server CPUs will see.

| Table | Filter | Serde cold | Arrow cold, 60.2 | Arrow cold, prototypes | Serde warm | Arrow warm, 60.2 | Arrow warm, prototypes |
|---|---|--:|--:|--:|--:|--:|--:|
| 1,000 manifests of 1 entry | none | 36.6 ms | 3.35x | 4.38x | 1.36 ms | 0.06x | 0.75x |
| 1,000 manifests of 1 entry | metrics | 35.8 ms | 3.16x | 4.02x | 1.23 ms | 0.06x | 0.71x |
| 1,000 manifests of 1 entry | partition | 3.41 ms | 2.86x | 3.26x | 0.227 ms | 1.08x | 1.07x |
| 10 manifests of 1,000 entries | none | 22.4 ms | 1.59x | 1.54x | 11.6 ms | 0.95x | 0.95x |
| 10 manifests of 1,000 entries | metrics | 20.8 ms | 6.34x | 6.14x | 10.5 ms | 10.2x | 8.83x |
| 10 manifests of 1,000 entries | partition | 20.9 ms | 5.40x | 5.26x | 10.2 ms | 6.11x | 5.98x |

Cold planning is faster in every case. The serde path pays for two things the
Arrow path avoids. `apache-avro` validates every field name of each header
schema through a shared `regex-lite` pattern behind one mutex, so the parallel
parsing from [#3670](https://github.com/apache/iceberg-rust/issues/3670)
contends on it. On 1,000 one-entry manifests without a filter, replacing that
validator took serde planning from 37.2 ms to 16.5 ms in an earlier run, as
[this
comment](https://github.com/apache/iceberg-rust/issues/3936#issuecomment-7753568833)
shows. The serde reader also decodes every column's bounds for every entry,
where the Arrow path converts each live entry with only the bounds the filter
references. Filtered scans of large manifests gain the most.

Warm planning on 60.2 shows the memory cost covered in section 3.4. With the
prototypes, warm planning matches or beats the serde path except on small
manifests that no filter prunes, where it is about 0.5 ms slower per 1,000
manifests. The serde path serves its cached structs as they are. The Arrow path
runs each manifest's selection as a task, converts each live row to a
`ManifestEntry` before evaluating it, and only then drops the rows that fail the
metrics filter. Two planned changes target that work, though neither has been
measured: the metrics mask
([#3722](https://github.com/apache/iceberg-rust/issues/3722)) drops rows before
conversion, and building `FileScanTask`s from rows (layer 5) removes the
conversion for the rows that pass.

The serde path's cache weighs each struct by its stack size only
([#1720](https://github.com/apache/iceberg-rust/issues/1720)), so its warm
numbers come from a cache with no effective memory bound. The Arrow path's cache
counts the batches' Arrow memory.

## 3. Design

### 3.1 Layers

1. **`arrow-avro`.**
   [apache/arrow-rs#12725](https://github.com/apache/arrow-rs/issues/12725)
   tracks the reader changes that matter for manifests: parsing the writer
   schema in one pass, sizing buffers to the rows decoded, reusing decoders
   across files with one schema, and keeping `field-id` on record fields
   ([apache/arrow-rs#12744](https://github.com/apache/arrow-rs/issues/12744)).
2. **One Avro reader that restores Iceberg field IDs.** It parses the container
   header, selects blocks for a split, restores field IDs and logical types from
   `avro.schema`, converts array-backed maps, and projects to an Iceberg schema.
   For data files without field IDs, the File Format API RFC's reader also
   applies a name mapping or positional fallback, so the shared reader carries
   those too. Manifests always have field IDs. Today `ProjectingReader` in
   `arrow/manifest.rs` restores field IDs and projects for manifests, and the
   File Format API RFC's `AvroFormatModel` needs the same thing for data files.
   Splitting at block boundaries would give large manifests the parallel
   decoding that [#3939](https://github.com/apache/iceberg-rust/issues/3939)
   proposes for the serde reader. Splits can decode in parallel, but first row
   ID inheritance is a running sum over the manifest, so it runs over the
   decoded batches in file order.
3. **Manifests as files.** Reading a manifest is reading a file with a
   projection: the `manifest_entry` schema with the partition type, or the
   `manifest_file` schema. The existing inheritance step then fills snapshot
   IDs, sequence numbers, and first row IDs from the `ManifestFile`. Readers
   return batches with their schema, the shape of the File Format API RFC's
   `FileReader`, so a v4 Parquet manifest reads through the same interface. The
   layers above still find statistics columns by name, so they would need to
   read v4's typed `content_stats` as well.
4. **Pruning over batches.** `ManifestFilter`
   ([#3724](https://github.com/apache/iceberg-rust/issues/3724)) masks the
   manifest list. A partition mask
   ([#3721](https://github.com/apache/iceberg-rust/issues/3721)) and a metrics
   mask ([#3722](https://github.com/apache/iceberg-rust/issues/3722)) mask the
   entries. Each returns a `BooleanArray`.
5. **Planning.** `FileScanTask`s and the delete file index come from the entries
   that survive. Data manifests decode statistics only for the columns a filter
   references and the columns a scan asks to keep, the rule Java's v4 planner
   uses. Delete manifests decode every statistic, because the delete file index
   reads the `file_path` bounds of position deletes, which no filter references.
   Planning for a rewrite that writes files back keeps every statistic.
6. **Structs at the edges.** A crate-internal conversion module turns rows into
   `ManifestEntry`, `DataFile`, and `ManifestFile`. Transactions, `inspect`, and
   the shims use it.
7. **Caching.** `ObjectCache` holds the decoded batches of the manifest list and
   of each manifest, as it holds structs today. A manifest that misses is
   decoded, filtered, and inserted in one cpu task.

### 3.2 Where the Proof of Concept Stops

- Entries are filtered per row, after converting each live row with the
  statistics of the referenced columns only. The masks from
  [#3721](https://github.com/apache/iceberg-rust/issues/3721) and
  [#3722](https://github.com/apache/iceberg-rust/issues/3722) would filter
  before conversion.
- The per-entry stage that builds tasks is unchanged, so planning still sends
  one context per surviving entry between tasks.
- The manifest list's surviving rows are converted to `ManifestFile` structs on
  every plan.
- A manifest that misses the cache is looked up, decoded, and inserted in
  separate steps, so concurrent plans that miss the same manifest each decode
  it. The struct cache coalesces those misses today, and the design keeps that.
- The proof of concept reads partition fields without field IDs as null, and
  reads a manifest list without a `format-version` header as v1. Section 3.3
  keeps the serde readers' behavior for both.
- The public batch readers in section 4 aren't in the proof of concept, which
  keeps its batch cache crate-internal.
- The reader is the existing `ProjectingReader`. Sharing it with the File Format
  API RFC is not done.

### 3.3 Shims and Behavior

`ManifestReader`, `ManifestListReader`, `Manifest::parse_avro`, and
`ManifestList::parse_with_version` keep their signatures and their behavior: for
every file the serde readers read correctly, they return the same structs. The
Arrow path keeps two behaviors of the serde readers to meet that. Partition
fields written without field IDs match by name, as
[#3566](https://github.com/apache/iceberg-rust/pull/3566) kept on purpose. A
manifest list without a `format-version` header, which the spec doesn't require
of manifest lists, reads with the format version the caller gives. `parse_avro`
gets no `ManifestFile`, so it reads without inheritance, as it does today.

The differences that remain fix files the serde readers misread. The Arrow
reader matches entry fields by ID, which resolves
[#3650](https://github.com/apache/iceberg-rust/issues/3650), so the fix in
[#3872](https://github.com/apache/iceberg-rust/issues/3872) for v1 lists written
with other field names matters only while the serde readers remain. Tests that
read the same files through both readers (step 3 of the adoption plan) check
that nothing else differs.

Once the serde readers are gone, `ManifestReader::read` converts the cached
batches to structs with every statistic on each call, because transactions need
the whole entry. That cost is part of what step 5 of the adoption plan measures.

The pull request that removes the serde readers and `with_arrow_manifests` is
marked as a breaking change, with `!` in its title, so the changelog lists it.

### 3.4 Caching

`ObjectCache` holds the batches of the manifest list and of each manifest, keyed
as it keys structs today, and weighs them by their Arrow memory. Without this
cache, every plan of a snapshot would decode every manifest again, where the
serde path serves cached structs. Every plan would then cost as much as a cold
one: 8.46 ms on 1,000 one-entry manifests with the prototypes, against 1.36 ms
for the serde path warm.

Batches cost more memory than the file they come from. With `arrow-avro` 60.2, a
one-entry manifest of about 4 KB decodes into about 180 KB of batches, because
the decoder sizes its buffers for 1,024 rows. The default 32 MiB cache then
holds about 186 of the 1,000 manifests in the warm benchmark, so most warm plans
miss. Those plans took 21 ms, longer than a cold plan at 10.9 ms. The extra cost
of missing a full cache hasn't been investigated. Sizing buffers to the rows
decoded
([apache/arrow-rs#12723](https://github.com/apache/arrow-rs/issues/12723))
brings a one-entry manifest to about 7.6 KB, and all 1,000 fit. A manifest of
1,000 entries decodes into about 1.4 MB on either build, so more than about 23
of them overflow the default cache. These sizes come from the benchmark's batch
memory report. Copying a batch with `take` before caching also brings it to
about 7 KB on 60.2. Its cost on a cold plan hasn't been measured, so it is an
alternative to waiting for
[apache/arrow-rs#12723](https://github.com/apache/arrow-rs/issues/12723) only
once it is.

Reusing parsed schemas and decoders across manifests with the same header
([apache/arrow-rs#12724](https://github.com/apache/arrow-rs/issues/12724)) would
speed up cache misses only, so the design doesn't depend on it.

### 3.5 Until the Serde Readers Are Removed

- Interoperability fixes continue in the serde readers while users depend on
  them. Each fix adds a test that reads the same file through both readers and
  compares the structs, using files from
  [apache/iceberg-verification](https://github.com/apache/iceberg-verification)
  where they exist.
- New pruning logic goes into the Arrow evaluators only, and the struct
  evaluators get bug fixes only. Pruning added to the struct manifest evaluator
  ([#3888](https://github.com/apache/iceberg-rust/issues/3888)) had to be
  repeated for `ManifestFilter`
  ([#3724](https://github.com/apache/iceberg-rust/issues/3724)).

### 3.6 Dependency on `arrow-avro`

Planning would depend on `arrow-avro`'s reader behavior, and a reader bug would
be fixed in arrow-rs. iceberg-rust requires `arrow-avro = "60.2"`, so a 60.x
minor or patch release reaches users through `cargo update`, without an
iceberg-rust release. arrow-rs releases monthly on a [published
schedule](https://github.com/apache/arrow-rs/blob/6b68d17890f6ad0d0bb772794f7151643e7afe7e/README.md?plain=1#L60-L69)
with release issues filed ahead of time, and it cuts patch releases on request:
the 59.3.3 release
([apache/arrow-rs#12162](https://github.com/apache/arrow-rs/issues/12162))
listed the two fixes it was cut for. Until a fix ships, iceberg-rust works
around the bug in its own Avro reader, as `ProjectingReader` already does for
field IDs, array-backed maps, and timestamp time zones. As an example of the
turnaround, the 59.3.3 release issue was opened on 2026-11-10 and the release
was tagged on 2026-11-13.

## 4. API Changes

The batch readers become public, so callers can read manifests as Arrow through
the table's cache without converting them to structs. They return whole decoded
manifests rather than a stream, because the cache holds whole manifests, and
they give the schema the way the File Format API RFC's `FileReader` does:

```rust
/// The decoded batches of one manifest or manifest list.
pub struct ManifestBatches { /* private */ }

impl ManifestBatches {
    /// The schema of every batch, with Iceberg field IDs in field metadata.
    pub fn schema(&self) -> &SchemaRef;
    pub fn batches(&self) -> &[RecordBatch];
}

impl ManifestReader {
    /// Every entry of the manifest, including deleted ones, with inherited
    /// values filled in. Served from the table's cache when it holds them.
    pub async fn read_batches(&self, manifest_file: &ManifestFile) -> Result<Arc<ManifestBatches>>;
}

impl ManifestListReader {
    /// Every manifest in the snapshot's manifest list. Served from the
    /// table's cache when it holds them.
    pub async fn load_batches(&self) -> Result<Arc<ManifestBatches>>;
}
```

The schemas are the ones `read_manifest_entries` and `read_manifest_list` return
today. Planning also gets a transition switch:

```rust
impl TableScanBuilder<'_> {
    /// Plans with the Arrow manifest readers instead of the serde readers.
    pub fn with_arrow_manifests(self, enabled: bool) -> Self;
}
```

Removing the switch with the serde readers is a breaking change, so it is
deprecated in the release that flips the default and removed in the next.
`ManifestReader::read`, `ManifestListReader::load`, `read_manifest_entries`, and
`read_manifest_list` keep their signatures. The conversion module stays
crate-internal. It is the part that callers inside the crate use:

```rust
/// The fields whose bounds a conversion decodes.
pub(crate) enum StatsFields<'a> {
    All,
    Only(&'a HashSet<i32>),
}

impl ManifestEntryLayout {
    /// Where each column of a manifest's batches sits, resolved once per manifest.
    pub(crate) fn try_new(schema: &ArrowSchema, partition_type: StructType) -> Result<Self>;
}

impl<'a> ManifestEntryColumns<'a> {
    pub(crate) fn try_new(batch: &'a RecordBatch, layout: &ManifestEntryLayout) -> Result<Self>;
    pub(crate) fn is_alive(&self, row: usize) -> bool;
    pub(crate) fn entry(
        &self,
        row: usize,
        schema: &Schema,
        partition_spec_id: i32,
        fields: StatsFields,
    ) -> Result<ManifestEntry>;
}

pub(crate) fn manifest_files(
    batch: &RecordBatch,
    keep: impl Fn(usize) -> bool,
) -> Result<Vec<ManifestFile>>;
```

## 5. Relationship to the File Format API RFC

The File Format API RFC
([#3958](https://github.com/apache/iceberg-rust/issues/3958)) keeps format
integrations out of the core crate and lists "Changing the encoding of
manifests" as a non-goal. Planning runs in the core crate, which already depends
on `arrow-avro` for the manifest readers. The Avro reader of layer 2 starts in
the core crate, which already depends on `arrow-avro` for the manifest readers,
and moves to `AvroFormatModel` later, as @blackmwk
[suggested](https://github.com/apache/iceberg-rust/pull/3982#discussion_r5014344319).
The two RFCs then share one implementation, and the core crate still doesn't
depend on the integration crate. @blackmwk [plans a separate
RFC](https://github.com/apache/iceberg-rust/pull/3958#discussion_r4958586911)
for `iceberg-core` and `iceberg-api` crates. The shared reader would move with
the rest of the core crate's format code under that RFC.

```text
crates/
├── iceberg/src/
│   ├── avro/
│   │   ├── ocf.rs                  container headers and split boundaries
│   │   └── rehydrate.rs            Iceberg field IDs and logical types
│   ├── arrow/
│   │   ├── manifest.rs             manifest and manifest list readers, inheritance
│   │   ├── manifest_filter.rs      manifest list mask
│   │   └── manifest_convert.rs     rows to ManifestEntry, DataFile, ManifestFile
│   └── formats/                    File Format API traits
└── integrations/format/avro/src/
    ├── lib.rs
    ├── read.rs                     AvroFormatModel reader over iceberg::avro
    └── write/                      writer and appender, unchanged
```

In v4 a leaf manifest is a Parquet data file, so the same `FileReader` would
read data files and manifests.

## 6. Other Implementations

Java, PyIceberg, and Go decode each manifest entry into an object and run the
partition and metrics evaluators on that object, so every entry is decoded
whether it matches or not. They differ in what they skip:

- Java's planner for v1 to v3 drops statistics when the scan has no row filter.
  A row filter brings back the statistics of every column
  ([`ManifestReader`](https://github.com/apache/iceberg/blob/a1c7e0cb9d3205f45331c53b1a97a99193cc8ba6/core/src/main/java/org/apache/iceberg/ManifestReader.java#L272-L288)).
  For v4 snapshots, `DataTableScan` uses
  [`FilePlanner`](https://github.com/apache/iceberg/blob/a1c7e0cb9d3205f45331c53b1a97a99193cc8ba6/core/src/main/java/org/apache/iceberg/DataTableScan.java#L65-L70),
  whose manifest reader projects statistics only for the fields the filter
  references and the fields the scan asks to keep
  ([`V4ManifestReader`](https://github.com/apache/iceberg/blob/a1c7e0cb9d3205f45331c53b1a97a99193cc8ba6/core/src/main/java/org/apache/iceberg/V4ManifestReader.java#L622-L629)).
  That is the rule the proof of concept applies to data manifests.
- PyIceberg reads every entry with the full v3 read schema
  ([`manifest.py`](https://github.com/apache/iceberg-python/blob/7733a1ad5e8a0aea3d9d3811e419f8a4343d9248/pyiceberg/manifest.py#L956-L960))
  and filters after inheritance is applied
  ([`table/__init__.py`](https://github.com/apache/iceberg-python/blob/7733a1ad5e8a0aea3d9d3811e419f8a4343d9248/pyiceberg/table/__init__.py#L2552-L2554)).
  It does not call the Arrow readers that `pyiceberg-core` exposes.
- Go drops `column_sizes` and `distinct_counts` and, without a row filter, the
  pruning statistics
  ([`manifest_projection.go`](https://github.com/apache/iceberg-go/blob/73a46c579477b894cd32d50e32145864659c63b6/manifest_projection.go#L112-L182),
  [`table/scanner.go`](https://github.com/apache/iceberg-go/blob/73a46c579477b894cd32d50e32145864659c63b6/table/scanner.go#L1378-L1384)).
  With a filter it decodes the bounds of every column. Its Avro library matches
  fields by name.

This RFC keeps the struct types those implementations expose, as the shims and
the conversion module, so callers that want objects still get them. What changes
is the order of work: the filter runs on columns, and only the entries that pass
become objects.

## 7. Alternatives Considered

- **Keep both decoders.** Every fix and every evaluator change lands twice, and
  v4 adds a third decoder.
- **Make the serde readers faster.** Removing the validator lock and splitting
  large manifests ([#3939](https://github.com/apache/iceberg-rust/issues/3939))
  speed up the serde path, but keep two decoders and two sets of evaluators.
- **Decode v4 manifests with `parquet::record`.** That adds a second way to read
  Parquet next to `ArrowReader`.

## 8. Adoption Plan

1. The `arrow-avro` changes in
   [apache/arrow-rs#12725](https://github.com/apache/arrow-rs/issues/12725),
   independent of iceberg-rust.
2. The Arrow evaluators from Task 4 of
   [#3262](https://github.com/apache/iceberg-rust/issues/3262):
   [#3720](https://github.com/apache/iceberg-rust/issues/3720),
   [#3721](https://github.com/apache/iceberg-rust/issues/3721), and
   [#3722](https://github.com/apache/iceberg-rust/issues/3722).
3. The conversion module, the shims, and tests that read the same files through
   both readers: repeated named-type definitions, Java's sanitized partition
   names, partition fields without field IDs, and partition type promotion.
4. Planning over cached batches behind `with_arrow_manifests`, off by default.
5. Cold and warm measurements on server CPUs, including tables whose manifests
   overflow the default cache and the cost of `ManifestReader::read` for
   transactions. The results decide whether the default cache size changes.
6. The default flips, and `with_arrow_manifests` is deprecated. This step weighs
   the warm regression that step 5 measures on small manifests that no filter
   prunes against the cost of keeping a second decoder. It waits for two fixes
   in `arrow-avro`: buffers sized to the rows decoded
   ([apache/arrow-rs#12723](https://github.com/apache/arrow-rs/issues/12723)) or
   a measured copy before caching, without which warm planning of small
   manifests is many times slower, and the reader hang on trailing block bytes
   ([apache/arrow-rs#12492](https://github.com/apache/arrow-rs/issues/12492)),
   without which a malformed manifest makes planning loop forever where the
   serde reader returns an error.
7. A release later, the serde readers and `with_arrow_manifests` are removed.
8. The splitting from
   [#3939](https://github.com/apache/iceberg-rust/issues/3939) in the shared
   Avro reader.
9. Manifest and manifest list writers move to `arrow-avro` once it writes custom
   header metadata
   ([apache/arrow-rs#12743](https://github.com/apache/arrow-rs/issues/12743)).
   This needs a conversion from `ManifestEntry` and `ManifestFile` to Arrow
   batches, which v4's Parquet manifests need as well.

Each step gets an issue under
[#3936](https://github.com/apache/iceberg-rust/issues/3936) once this RFC is
accepted.

## 9. Open Questions

- Is a warm regression of about 0.5 ms per 1,000 unpruned small manifests
  acceptable in exchange for removing the serde path?
- Where should the server-CPU measurements run, given that iceberg-rust has no
  benchmark runner?
