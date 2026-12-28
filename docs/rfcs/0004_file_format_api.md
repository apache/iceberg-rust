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

# RFC: File Format API

**Status** Draft

**Target** Apache Iceberg Rust (`iceberg-rust`)

## 1. Motivation and Scope

### 1.1 Mixed Formats

A snapshot can contain Parquet data files and Avro delete files. The scan
must choose a reader for each file using the format in its manifest entry.

### 1.2 Engine Types

A `FormatModel` pairs a file format with an engine's record or batch type
and its schema type. The same model handles data, equality deletes, and
position deletes. The Parquet and Avro integrations use Arrow. Other
engines can provide models for their own types.

### 1.3 Non-Goals

Manifest encoding and the set of formats in the Iceberg specification
stay unchanged. A prototype can extend `DataFileFormat` locally to
benchmark Vortex or Lance. Using a new identifier in interoperable
tables requires a spec change agreed on the
[Iceberg dev list](https://iceberg.apache.org/community/).

## 2. High-Level Architecture

```text
FormatModel
├── reader_builder()   → FileReaderBuilder   → FileReader
└── appender_builder() → FileAppenderBuilder → FileAppender
```

Each builder opens one file per call to `build`. A caller that knows the
format can use the concrete model directly. A scan that discovers the
format at runtime looks up a model in `FormatModelRegistry`.

For partitioned writes, either routing strategy can use any content
writer builder. The built-in writers compose as follows.

```text
PartitionedWriter                 FanoutWriter<B> or ClusteredWriter<B>
└── B: ContentWriterBuilder       creates one ContentWriter per partition
    └── ContentWriter             handles data or one kind of delete
        └── RollingFileAppender   manages a sequence of files
            └── FileAppender      writes one physical file
```

### 2.1 Registering Models

Applications register models explicitly. The registry uses the pair
(`DataFileFormat`, Rust data type) as the key. It rejects duplicate keys
and checks the requested schema type at lookup.

`DynFormatModel` and `DynFileAppender` adapt the typed traits for dynamic
dispatch. Format authors implement only the typed traits.

## 3. Core Traits and Types (`iceberg::formats`)

### 3.1 Module Layout

The initial release keeps the Parquet and Avro models in the `iceberg`
crate alongside the shared traits. Each format module exposes its model
and concrete builders.

```text
crates/
├── iceberg/src/
│   ├── formats/
│   │   ├── mod.rs                 public API and dynamic adapters
│   │   ├── model.rs               FormatModel, DynFormatModel
│   │   ├── registry.rs            FormatModelRegistry
│   │   ├── read.rs                reader traits and context
│   │   ├── parquet/               mod.rs, read.rs, write.rs
│   │   ├── avro/                  mod.rs, ocf.rs, read/, write/
│   │   └── write/
│   │       ├── mod.rs             appender traits and context
│   │       ├── rolling.rs         RollingFileAppender, FilePaths
│   │       ├── content.rs         content traits and shared configuration
│   │       ├── data.rs            data writers
│   │       ├── equality_delete.rs equality delete writers
│   │       ├── position_delete.rs position delete writers
│   │       └── partitioned.rs     PartitionedWriter, FanoutWriter, ClusteredWriter
│   └── arrow/format.rs            ArrowBatchReader and conversions
├── integrations/format/vortex/    example crate for VortexFormatModel
└── integration_tests/tests/file_formats.rs
```

A separate crate can depend on `iceberg` and implement `FormatModel`.
The Vortex example assumes the local `DataFileFormat` extension described
in [section 1.3](#13-non-goals).

### 3.2 `FormatModel`

The associated types ensure that both builders use the same data and
schema types. The engine schema describes the in-memory representation.
The Iceberg schema describes the table or file.

```rust
pub trait FormatModel: Debug + Send + Sync + 'static {
    type Data: Send + 'static;
    type Schema: Send + Sync + 'static;
    type ReaderBuilder: FileReaderBuilder<Data = Self::Data, Schema = Self::Schema>;
    type AppenderBuilder: FileAppenderBuilder<Data = Self::Data, Schema = Self::Schema>;

    fn format(&self) -> DataFileFormat;
    fn reader_builder(&self) -> Self::ReaderBuilder;
    fn appender_builder(&self) -> Self::AppenderBuilder;
}
```

### 3.3 Per-File Contexts

| Context | What the caller supplies |
| --- | --- |
| `ReaderBuilderContext<S>` | An `InputFile` and read options, including projection, splits, and filters |
| `AppenderBuilderContext<S>` | `FileIO`, an output path, and options for creating the file |

Each call to `build` borrows the builder and consumes the context. Both
contexts are `#[non_exhaustive]` with public fields so external implementations
can move values out without cloning. Callers can supply a string map in
`context.properties` and override entries with `set(key, value)` on registry
builders.

### 3.4 Readers

```rust
pub trait FileReaderBuilder: Send + Sync + 'static {
    type Data: Send + 'static;
    type Schema: Send + Sync + 'static;
    type Reader: FileReader<Data = Self::Data, Schema = Self::Schema>;

    fn build(
        &self,
        context: ReaderBuilderContext<Self::Schema>,
    ) -> impl Future<Output = Result<Self::Reader>> + Send;
}

pub trait FileReader: Stream<Item = Result<Self::Data>> + Send + 'static {
    type Data: Send + 'static;
    type Schema: Send + Sync + 'static;

    fn schema(&self) -> &Self::Schema;
}
```

A reader exposes its output schema before the first batch, even for an
empty file. Readers project the fields needed by the scan from data and
delete files. Row positions stay relative to the original file across
splits and pruning. Predicate pushdown is optional.

### 3.5 File Appenders and Their Builders

```rust
pub trait FileAppenderBuilder: Send + Sync + 'static {
    type Data: Send + 'static;
    type Schema: Send + Sync + 'static;
    type Appender: FileAppender<Data = Self::Data, Output = DataFileBuilder> + 'static;

    fn build(
        &self,
        context: AppenderBuilderContext<Self::Schema>,
    ) -> impl Future<Output = Result<Self::Appender>> + Send;
}

pub trait FileAppender: Send {
    type Data: Send + 'static;
    type Output: Send;

    fn write<'a>(&'a mut self, data: &'a Self::Data) -> impl Future<Output = Result<()>> + Send;
    fn current_row_num(&self) -> usize;
    fn current_written_size(&self) -> usize;
    fn close(self) -> impl Future<Output = Result<Self::Output>> + Send;
    fn abort(self) -> impl Future<Output = Result<()>> + Send;
}
```

A physical appender closes one file and returns a `DataFileBuilder` with
its metadata and statistics. `current_written_size()` measures encoded
bytes. A format may estimate the size of unfinished work such as an open
Parquet row group. The final file size is the actual stored length.

At every layer, `close` returns the completed output. To abandon a write,
including after a write error, call `abort`. It propagates to all active
writers and discards partial files or multipart uploads where supported.
If `close` fails, it must attempt cleanup before returning the error.
Dropping a writer cannot guarantee asynchronous cleanup.

Files closed during rolling or partition changes belong to the write
attempt. Track them independently of `close`, for example with a unique
path prefix per attempt, so the caller can remove its uncommitted files
if the attempt fails.

### 3.6 Single Files and Content Writers

A single-file builder targets a specific path and completes one `DataFile`
on close. A `ContentWriterBuilder` creates a writer for one partition,
or for unpartitioned input with `build(None)`.

| Single-file builder | Content writer builder | Content writer |
| --- | --- | --- |
| `DataWriteBuilder` | `DataWriterBuilder` | `DataWriter` |
| `EqualityDeleteWriteBuilder` | `EqualityDeleteWriterBuilder` | `EqualityDeleteWriter` |
| `PositionDeleteWriteBuilder` | `PositionDeleteWriterBuilder` | `PositionDeleteWriter` |

```rust
pub trait ContentWriterBuilder: Send + Sync {
    type Writer: ContentWriter;

    fn build(
        &self,
        partition: Option<PartitionKey>,
    ) -> impl Future<Output = Result<Self::Writer>> + Send;
}

pub trait ContentWriter: Send {
    type Data: Send + 'static;

    fn write<'a>(&'a mut self, data: &'a Self::Data) -> impl Future<Output = Result<()>> + Send;
    fn close(self) -> impl Future<Output = Result<Vec<DataFile>>> + Send;
    fn abort(self) -> impl Future<Output = Result<()>> + Send;
}
```

The built-in builders share settings through `ContentWriterConfig`.
`engine_schema(S)` and `creation_mode(FileCreationMode)` apply to every
partition and rolled file. The default `FailIfExists` checks the path
before creation. `Overwrite` skips that check. Concurrent writers still
need unique paths.

## 4. Parquet and Avro Models

Both models use Arrow `RecordBatch` and `SchemaRef`. Their reader builders
return an `ArrowBatchReader`.

### 4.1 `ParquetFormatModel`

`ParquetReaderBuilder` and `ParquetAppenderBuilder` map supported properties
to `ParquetReadOptions` and `WriterProperties`. The reader supports
row-group pruning, page selection, and predicate pushdown.

### 4.2 `AvroFormatModel`

`AvroReaderBuilder` selects container blocks and preserves file-relative
positions. `AvroAppenderBuilder` creates an `AvroFileAppender` that counts
the encoded bytes emitted by the Avro container writer.

## 5. Catalogs, Scans, and Partitioned Writes

### 5.1 Registry Ownership

Each `Catalog` owns an initially empty registry. `Catalog::format_model_registry`
and `Table::format_model_registry` expose the same registrations, including
for tables loaded earlier. Metadata access and scan planning work with an
empty registry. Workers receiving `FileScanTask` values can supply their
own process-local registry to `ArrowReaderBuilder`.

### 5.2 Dispatch and Fallback

Arrow scans resolve data and delete files independently. When no model
matches a Parquet file, the scan uses the built-in Parquet reader.
Errors from registered models propagate to the caller. All other formats
and all direct registry reads and writes require a matching model.

### 5.3 Filtering, Deletes, and Row Lineage

The scan determines which deletes apply and projects any extra equality
keys and row positions it needs. It applies position deletes (including
deletion vectors) and equality deletes, evaluates residual predicates,
handles row lineage, and returns only the requested columns.

A separate [scan RFC for #3902](https://github.com/apache/iceberg-rust/issues/3902)
will cover a memory-format-independent `DeleteLoader` that returns a
`DeleteFilter`, built-in Arrow support, and optional delete pushdown.

### 5.4 Rolling Files Within a Partition

`RollingFileAppender` wraps a `FileAppenderBuilder`. It closes the current
file when a write brings its encoded size to or above the target.
`FilePaths` combines a `LocationGenerator` and a `FileNameGenerator` to
generate each path. On close, the rolling appender returns a
`Vec<DataFileBuilder>`. The content writer adds partition and content
metadata to produce the final `Vec<DataFile>`.

### 5.5 Partitioned Writes

```rust
pub trait PartitionedWriter: Send {
    type Data: Send + 'static;

    fn write<'a>(
        &'a mut self,
        partition: &'a PartitionKey,
        data: &'a Self::Data,
    ) -> impl Future<Output = Result<()>> + Send;

    fn close(self) -> impl Future<Output = Result<Vec<DataFile>>> + Send;
    fn abort(self) -> impl Future<Output = Result<()>> + Send;
}
```

Both strategies route by spec ID and partition values. The
`ContentWriterBuilder` fixes the input type at compile time. Custom
content writers can manage their own files without using `FileAppender`.

| Strategy | Open writers | Input order |
| --- | --- | --- |
| `FanoutWriter<B>` | One per active partition | Accepts interleaved partitions, such as A, B, A |
| `ClusteredWriter<B>` | One at a time | Closes A on the first B and rejects a later A |

## 6. Encryption Across Formats

Per-file contexts carry encryption settings. Each format handles its
encoding. Encrypted rolling writes use fresh key material for every file.

## 7. Compatibility and Rollout

### 7.1 Catalogs

Custom catalogs must expose a registry and share it with their tables.
Applications explicitly register models, including those shipped with
`iceberg`. Default registrations and any future crate split are deferred
to a separate RFC.

### 7.2 Writers

Existing `iceberg::writer` APIs remain available. Before deprecation,
the Parquet property mapping should cover [Comet's writer settings][comet-writer]
for `created_by`, untruncated statistics, and row groups limited by bytes
alone.

[comet-writer]: https://github.com/apache/datafusion-comet/blob/3f670ac1e6827b24e51c2b0cf9bd12b82d05243a/native/core/src/execution/operators/iceberg_write.rs#L2312-L2335
