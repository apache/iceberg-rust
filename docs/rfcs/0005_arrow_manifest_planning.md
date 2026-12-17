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
**Tracking issue:** [#3262](https://github.com/apache/iceberg-rust/issues/3262)

## 1. Motivation and Scope

### 1.1 Problem Statement

iceberg-rust decodes manifests and manifest lists twice. Scan planning and
transactions use the serde readers, `Manifest::parse_avro` and
`ManifestList::parse_with_version`. The Arrow readers, `read_manifest_entries`
and `read_manifest_list`, came from [#3262](https://github.com/apache/iceberg-rust/issues/3262) so `pyiceberg-core` could return
manifests to PyIceberg as Arrow batches. [#3936](https://github.com/apache/iceberg-rust/issues/3936) describes what keeping both
costs: the readers accept different files, fixes land in one reader at a time,
and the partition and metrics evaluators need an Arrow version next to the
struct version.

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

### 1.3 Non-Goals

- Changing the Iceberg spec. The readers decode manifests as the spec defines
  them, and every change in this RFC is internal to iceberg-rust.
- Writing manifests through Arrow. The writers stay on `apache-avro` until
  `arrow-avro` writes the schema it encodes with ([apache/arrow-rs#12728](https://github.com/apache/arrow-rs/issues/12728)) and
  custom header metadata ([apache/arrow-rs#12743](https://github.com/apache/arrow-rs/issues/12743)).
- Reading v4 manifests. The design keeps planning independent of the manifest
  format, but iceberg-rust doesn't read v4 metadata yet.

## 2. Proof of Concept

The proof of concept linked from this RFC's pull request plans scans with the
Arrow readers when `TableScanBuilder::with_arrow_manifests(true)` is set. It
depends on two of the `arrow-avro` changes from [apache/arrow-rs#12725](https://github.com/apache/arrow-rs/issues/12725): parsing
the writer schema in one pass ([apache/arrow-rs#12722](https://github.com/apache/arrow-rs/issues/12722)) and sizing buffers to the
rows decoded ([apache/arrow-rs#12723](https://github.com/apache/arrow-rs/issues/12723)). The whole `iceberg` library test suite
passes with the Arrow path forced on.

The results below time cold `plan_files`, with the table's cache disabled, on
format v2 tables written by fast appends and read from local disk. Each data
file has statistics for all 12 columns, and the table has an identity partition
with 16 values. Speedup is the serde time divided by the Arrow time in the same
build, and the serde times come from the `arrow-avro` 60.2 build. Both builds
run the proof of concept, which builds on [#3724](https://github.com/apache/iceberg-rust/issues/3724) and [#3949](https://github.com/apache/iceberg-rust/issues/3949). One uses `arrow-avro`
60.2, and the other uses arrow-rs `main` at 6b68d17 with prototypes for
[apache/arrow-rs#12722](https://github.com/apache/arrow-rs/issues/12722) and [apache/arrow-rs#12723](https://github.com/apache/arrow-rs/issues/12723). The serde times moved by up to
13% between the two builds, which is this run's noise floor, so the arrow-rs
prototypes made no measurable difference on manifests with 1,000 entries. The
runs are local, on an Apple M5 Max with thin LTO, so they show direction, not
what server CPUs will see.

| Table | Filter | Tasks | Serde | Arrow, `arrow-avro` 60.2 | Arrow, arrow-rs prototypes |
|---|---|--:|--:|--:|--:|
| 1,000 manifests of 1 entry | none | 1,000 | 37.1 ms | 3.50x | 4.28x |
| 1,000 manifests of 1 entry | metrics | 10 | 36.7 ms | 3.24x | 4.04x |
| 1,000 manifests of 1 entry | partition | 63 | 3.49 ms | 2.82x | 3.27x |
| 10 manifests of 1,000 entries | none | 10,000 | 23.7 ms | 1.58x | 1.46x |
| 10 manifests of 1,000 entries | metrics | 10 | 21.6 ms | 5.96x | 5.21x |
| 10 manifests of 1,000 entries | partition | 625 | 21.7 ms | 5.16x | 4.55x |

The two paths differ in three ways, and planning has not been profiled to split
the gain between them. First, `apache-avro` validates every field name of each
header schema through a shared `regex-lite` pattern behind one mutex, so the
parallel parsing from [#3670](https://github.com/apache/iceberg-rust/issues/3670) contends on it. On 1,000 single-entry manifests
without a filter, replacing that validator took serde planning from 37.2 ms to
16.5 ms in an earlier run. Second, the serde reader decodes every column's
bounds for every entry, and the Arrow path converts each live entry with only
the bounds of the columns the filter references. Third, the serde path sends
every entry to the per-entry stage that evaluates filters and builds tasks, and
the Arrow path sends only the entries that pass. With a filter on large
manifests, that is 10 entries instead of 10,000. The decode measurements are in
[this
comment](https://github.com/apache/iceberg-rust/issues/3936#issuecomment-7753568833).

## 3. Design

### 3.1 Layers

1. **`arrow-avro`.** [apache/arrow-rs#12725](https://github.com/apache/arrow-rs/issues/12725) tracks the reader changes that matter
   for manifests: parsing the writer schema in one pass, sizing buffers to the
   rows decoded, reusing decoders across files with one schema, and keeping
   `field-id` on record fields ([apache/arrow-rs#12744](https://github.com/apache/arrow-rs/issues/12744)).
2. **One Avro reader that restores Iceberg field IDs.** It parses the container
   header, selects blocks for a split, restores field IDs and logical types from
   `avro.schema`, converts array-backed maps, and projects to an Iceberg schema.
   Today `ProjectingReader` in `arrow/manifest.rs` restores field IDs and
   projects for manifests, and the File Format API RFC's `AvroFormatModel` needs
   the same thing for data files. Splitting at block boundaries would give large
   manifests the parallel decoding that [#3939](https://github.com/apache/iceberg-rust/issues/3939) proposes for the serde reader.
   Splits can decode in parallel, but first row ID inheritance is a running sum
   over the manifest, so it runs over the decoded batches in file order.
3. **Manifests as files.** Reading a manifest is reading a file with a
   projection: the `manifest_entry` schema with the partition type, or the
   `manifest_file` schema. The existing inheritance step then fills snapshot
   IDs, sequence numbers, and first row IDs from the `ManifestFile`. Readers
   return a stream of batches with its schema, the shape of the File Format API
   RFC's `FileReader`, so v4 Parquet manifests can plug in below the layers that
   follow.
4. **Pruning over batches.** `ManifestFilter` ([#3724](https://github.com/apache/iceberg-rust/issues/3724)) masks the manifest list. A
   partition mask ([#3721](https://github.com/apache/iceberg-rust/issues/3721)) and a metrics mask ([#3722](https://github.com/apache/iceberg-rust/issues/3722)) mask the entries. Each
   returns a `BooleanArray`.
5. **Planning.** `FileScanTask`s and the delete file index come from the entries
   that survive. Data manifests decode statistics only for the columns a filter
   references and the columns a scan asks to keep, the rule Java's v4 planner
   uses. Delete manifests decode every statistic, because the delete file index
   reads the `file_path` bounds of position deletes, which no filter references.
   Planning for a rewrite that writes files back keeps every statistic.
6. **Structs at the edges.** A crate-internal conversion module turns rows into
   `ManifestEntry`, `DataFile`, and `ManifestFile`. Transactions, `inspect`, and
   the shims use it.
7. **Caching.** `ObjectCache` holds batches instead of structs.

### 3.2 Where the Proof of Concept Stops

- Entries are filtered per row, after converting each live row with the
  statistics of the referenced columns only. The masks from [#3721](https://github.com/apache/iceberg-rust/issues/3721) and [#3722](https://github.com/apache/iceberg-rust/issues/3722)
  would filter before conversion.
- The per-entry stage that builds tasks is unchanged, so planning still sends
  one context per surviving entry between tasks.
- Manifests are read without the cache.
- The reader is the existing `ProjectingReader`. Sharing it with the File Format
  API RFC is not done.

### 3.3 Shims and Behavior Changes

`Manifest::parse_avro` and `ManifestList::parse_with_version` stay public and
convert batches. `parse_avro` gets no `ManifestFile`, so it reads without
inheritance, as it does today. `parse_with_version` would read the format
version from the list's `format-version` header, as `read_manifest_list` does,
and ignore its `version` argument. A list without the header reads as v1. The
Arrow reader matches fields by ID, so the shims resolve [#3650](https://github.com/apache/iceberg-rust/issues/3650), and the fix in
[#3872](https://github.com/apache/iceberg-rust/issues/3872) for v1 lists written with other field names is no longer needed. While
both readers exist, tests check that the same files produce the same structs
through either one.

### 3.4 Caching and Reuse

Caching batches costs memory per entry. `arrow-avro` sizes a batch's buffers for
1,024 rows, so a one-entry manifest decodes into 188 KB. Sizing buffers to the
rows decoded ([apache/arrow-rs#12723](https://github.com/apache/arrow-rs/issues/12723)) brings that to 7.4 KB. Reusing work across
manifests with the same header saves most of a small manifest's decode time.
Manifests written with one format version and one partition spec share their
Avro schema, but iceberg-rust's writer emits the other header keys in varying
order, so a cache key has to sort them.

## 4. API Changes

The only new public item is the transition switch:

```rust
impl TableScanBuilder<'_> {
    /// Plans with the Arrow manifest readers instead of the serde readers.
    pub fn with_arrow_manifests(self, enabled: bool) -> Self;
}
```

Removing it with the serde readers is a breaking change, so it is deprecated for
a release first. `ManifestReader::read`, `ManifestListReader::load`,
`read_manifest_entries`, and `read_manifest_list` keep their signatures. The
batch streams and the conversion module are crate-internal. The conversion
module is the part that callers inside the crate use:

```rust
/// The fields whose bounds a conversion decodes.
pub(crate) enum StatsFields<'a> {
    All,
    Only(&'a HashSet<i32>),
}

impl<'a> ManifestEntryColumns<'a> {
    pub(crate) fn try_new(batch: &'a RecordBatch, partition_type: &StructType) -> Result<Self>;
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

The File Format API RFC ([#3958](https://github.com/apache/iceberg-rust/issues/3958)) keeps format integrations out of the core crate
and lists manifest encoding as a non-goal. Planning runs in the core crate,
which already depends on `arrow-avro` for the manifest readers. This RFC
proposes that the Avro reader of layer 2 live in the core crate, with
`AvroFormatModel` wrapping it, so the two RFCs share one implementation. The
core crate still doesn't depend on the integration crate. @blackmwk [plans a
separate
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
  large manifests ([#3939](https://github.com/apache/iceberg-rust/issues/3939)) speed up the serde path, but keep two decoders and two
  sets of evaluators.
- **Decode v4 manifests with `parquet::record`.** That adds a second way to read
  Parquet next to `ArrowReader`.

## 8. Adoption Plan

1. The `arrow-avro` changes in [apache/arrow-rs#12725](https://github.com/apache/arrow-rs/issues/12725), independent of
   iceberg-rust.
2. The Arrow evaluators from Task 4 of [#3262](https://github.com/apache/iceberg-rust/issues/3262): [#3720](https://github.com/apache/iceberg-rust/issues/3720), [#3721](https://github.com/apache/iceberg-rust/issues/3721), and [#3722](https://github.com/apache/iceberg-rust/issues/3722).
3. The conversion module, the shims, and tests that compare both readers.
4. Planning over batches behind `with_arrow_manifests`, off by default.
5. Caching batches and reusing per-schema work, because tables cache manifests
   by default and the proof of concept bypasses the cache.
6. Measurements on server CPUs of cold and warm planning and of the cost of
   converting rows to structs, then the default flips.
7. Removal of the serde readers, with the splitting from [#3939](https://github.com/apache/iceberg-rust/issues/3939) in the shared
   Avro reader.

Each step gets an issue under [#3262](https://github.com/apache/iceberg-rust/issues/3262) once this RFC is accepted.

## 9. Open Questions

- Should the Avro reader live in the core crate and back the File Format API
  RFC's `AvroFormatModel`?
- Should the batch streams become public, with `schema(&self) -> &SchemaRef` as
  in the File Format API RFC's `FileReader`? No caller outside the crate needs
  them yet.
- Are the shims' behavior changes acceptable, or do callers need the serde
  behavior for some release?
- How should `ObjectCache` bound the memory of cached batches?
- Where should the server-CPU measurements run, given that iceberg-rust has no
  benchmark runner?
