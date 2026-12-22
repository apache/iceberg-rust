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

### 1.1 Problem Statement

An Iceberg table can contain Parquet data files and Avro delete files in the
same snapshot. Each manifest entry identifies the file's format. A scan must
open each file with the right decoder, even when its format differs from the
table's current write default.

Today, `TableScan::to_arrow` and `BasicDeleteFileLoader` open data and delete
files through Parquet readers. The existing file writer interface accepts Arrow
`RecordBatch` values. An engine that uses its own row type has to convert to
Arrow to use that interface, even if the underlying format library already
supports the engine's rows.

This RFC adapts the [Iceberg Java File Format API][java-formats] to async Rust.
A format model pairs a storage format with an engine's data and schema types.
The same model can open data files, equality deletes, and position deletes.
[Appendix A](#appendix-a-format-apis-in-java-pyiceberg-and-rust) compares
the proposed API with Iceberg Java and PyIceberg.

### 1.2 Scope

- Define the engine-independent traits, per-file options, registry, and content
  writers in `iceberg::formats`.
- Provide Arrow models for Parquet and Avro in separate integration crates.
  Applications choose which models to register.
- Give each catalog its own registry and expose it through the same accessor
  as a table. Tables, scans, and delete loaders share the catalog's models.
- Define reusable content writers for data, equality deletes, and position
  deletes. Each writer manages the files for one partition.
- Provide fanout and clustered writers that route records or batches to
  content writers using the partition spec ID and values.
- Carry encryption settings to the format that implements them.

### 1.3 Non-Goals

- Implementing ORC or adding formats to the Iceberg specification. ORC
  already has a [`file_format` value in manifests][file-formats]. A prototype
  can extend `DataFileFormat` locally to benchmark Vortex or Lance. To use
  a new identifier in interoperable tables, start a proposal on the
  [Iceberg dev list][dev-list] and agree on a specification change.
- Changing the encoding of manifests, Puffin statistics, or V3 deletion
  vectors. The scan loads deletion vectors and passes the resulting row
  positions to the data reader.
- Loading shared libraries at runtime, inferring variant shredding, or
  automatically choosing a write format from table properties.
- Generalizing `TableScan::to_arrow` to arbitrary engine types. Engines with
  their own representations can use the file API directly.

[file-formats]: https://github.com/apache/iceberg/blob/1206dce6e7ce2deedeb511b5db12a4e9561ca2a9/format/spec.md?plain=1#L935
[dev-list]: https://iceberg.apache.org/community/

---

## 2. High-Level Architecture

A caller that knows the model can use its concrete builders directly. When a
manifest determines the format at runtime, the caller can select a model
through `FormatModelRegistry`. Both paths use the same typed builders.
Each call to `build(&self, context)` borrows the builder and takes ownership
of the options for one file. A read context carries an `InputFile`. An
appender context carries the `FileIO` and output path.

```text
FormatModelRegistry
├── read_builder(format, context)
│   └── ReadBuilder<D, S>
│       └── model.open_reader(context)
│           └── FileReaderBuilder::build → FileReader → schema and stream
└── appender_builder(format, context)
    └── ModelAppenderBuilder<D, S>
        └── model.open_writer(context)
            └── FileAppenderBuilder::build → FileAppender → DataFileBuilder
```

Here `D` is one record or batch and `S` is its engine schema. Both Arrow
integrations use `arrow_array::RecordBatch` and `arrow_schema::SchemaRef`.
A second engine can register its own data type for the same format.
`iceberg::spec::SchemaRef` always denotes an Iceberg schema.

For a partitioned write, choose a routing strategy and a content builder.
The builder determines the writer and its input type. In this example,
partition A has rolled into a second file while B still has one file.

```text
FanoutWriter<DataWriterBuilder<…>>          implements PartitionedWriter
├── DataWriterBuilder<…>                    implements ContentWriterBuilder
├── (spec 1, tuple A) → DataWriter<…>       implements ContentWriter
│   └── RollingFileAppender → file A1, file A2
└── (spec 1, tuple B) → DataWriter<…>       implements ContentWriter
    └── RollingFileAppender → file B1
```

`FanoutWriter<B>` and `ClusteredWriter<B>` both take a
`B: ContentWriterBuilder`. The builder can create data, equality delete,
or position delete writers. An engine can also supply its own content
builder without implementing the physical file API.

### 2.1 Registering Models

In the initial design, each catalog starts with an empty `FormatModelRegistry`.
The example below shows how an application can register models explicitly.
The registry takes each model by value and infers its data and schema types.

We plan to register some models by default. This requires a separate RFC
on splitting `iceberg` into smaller crates. The format integrations currently
depend on `iceberg`, so importing them into `iceberg` would create a dependency
cycle.

Metadata access must remain independent of the registry. Loading table
metadata and reading manifest lists and manifests during scan planning
must work even when the registry is empty.

The Parquet and Avro models are `#[non_exhaustive]`. Callers use
`default()` or `new()` so each model can gain configuration fields
without changing registration code.

```rust
use iceberg::{Catalog, Result};
use iceberg_format_avro::AvroFormatModel;
use iceberg_format_parquet::ParquetFormatModel;

fn register_formats(catalog: &dyn Catalog) -> Result<()> {
    let registry = catalog.format_model_registry();
    registry.register(ParquetFormatModel::default())?;
    registry.register(AvroFormatModel::default())
}
```

### 2.2 Using a Table's Registry

The caller chooses the format for each file. The example writes one batch to
an unpartitioned data file, then opens that file using the format recorded in
its `DataFile`. The reader can report its output schema before the first poll,
including when the file has no rows.

```rust
use std::collections::HashMap;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef as ArrowSchemaRef;
use iceberg::Result;
use iceberg::formats::{AppenderBuilderContext, BoxFileReader, FileAppender, ReaderBuilderContext};
use iceberg::spec::DataFileFormat;
use iceberg::table::Table;

async fn write_and_open(
    table: &Table,
    format: DataFileFormat,
    path: &str,
    batch: &RecordBatch,
    read_properties: HashMap<String, String>,
) -> Result<BoxFileReader<RecordBatch, ArrowSchemaRef>> {
    let registry = table.format_model_registry();
    let context = AppenderBuilderContext::new(table.file_io().clone(), path);
    let mut appender = registry
        .data_write_builder::<RecordBatch, ArrowSchemaRef>(format, context)?
        .schema(table.current_schema_ref())
        .build()
        .await?;
    appender.write(batch).await?;
    let file = appender.close().await?;

    let input = table.file_io().new_input(file.file_path())?;
    let mut context = ReaderBuilderContext::new(input);
    context.file_size_in_bytes = Some(file.file_size_in_bytes());
    context.properties = read_properties;
    registry
        .read_builder::<RecordBatch, ArrowSchemaRef>(file.file_format(), context)?
        .project(table.current_schema_ref())
        .build()
        .await
}
```

Closing this single-file appender returns a `DataFile`. The caller
decides when to add the file to a snapshot. A direct file read only applies
deletes the caller supplies. It does not look up the table's delete files.

---

## 3. Core Traits and Types (`iceberg::formats`)

### 3.1 Module Layout

The core crate defines the contracts. Each integration crate depends on
`iceberg` and exports its model, reader builder, appender builder, and appender
from its crate root. The core crate has no dependency on either integration.

```text
crates/
├── iceberg/src/
│   ├── formats/
│   │   ├── mod.rs                  public exports, including formats::dynamic
│   │   ├── model.rs                FormatModel and DynFormatModel
│   │   ├── registry.rs             FormatModelRegistry and lookup key
│   │   ├── test_utils.rs           shared fixtures for non-Arrow models
│   │   ├── read.rs                 readers, read context, and builders
│   │   └── write/
│   │       ├── mod.rs              appenders, appender context, and shared builders
│   │       ├── content.rs          content traits and shared configuration
│   │       ├── partitioned.rs      PartitionedWriter, FanoutWriter and ClusteredWriter
│   │       ├── data.rs
│   │       ├── equality_delete.rs
│   │       ├── position_delete.rs
│   │       └── rolling.rs          RollingFileAppender and FilePaths
│   └── arrow/format.rs             ArrowBatchReader and Arrow conversions
├── integrations/format/
│   ├── parquet/src/
│   │   ├── lib.rs
│   │   ├── read.rs
│   │   └── write.rs
│   └── avro/src/
│       ├── lib.rs
│       ├── ocf.rs                  container headers and split boundaries
│       ├── read/
│       │   ├── mod.rs              reader
│       │   └── rehydrate.rs        Iceberg field IDs and logical types
│       └── write/
│           ├── mod.rs              appender builder and appender
│           └── convert.rs          Avro type conversion
└── integration_tests/tests/file_formats.rs
```

### 3.2 `FormatModel`

The model fixes the types of its data, schema, and two reusable builders.
An engine that needs no separate schema representation can use `()` for
`Schema`. The signatures below omit imports and use `iceberg::Result`.

```rust
pub trait FormatModel: Debug + Send + Sync + 'static {
    type Data: Send + 'static;
    type Schema: Send + Sync + 'static;
    type ReadBuilder: FileReaderBuilder<Data = Self::Data, Schema = Self::Schema>;
    type AppenderBuilder: FileAppenderBuilder<Data = Self::Data, Schema = Self::Schema>;

    fn format(&self) -> DataFileFormat;

    fn read_builder(&self) -> Self::ReadBuilder;

    fn appender_builder(&self) -> Self::AppenderBuilder;
}
```

The model's `read_builder()` and `appender_builder()` take no arguments.
An engine can reuse a reader builder across projections or an appender
builder across storage backends. Each call to `build` supplies its own
context.

### 3.3 Per-File Contexts

`ReaderBuilderContext::new(input_file)` and
`AppenderBuilderContext::new(file_io, output_path)` supply defaults for
every optional setting. Both structs are `#[non_exhaustive]`.
Their public fields let callers set options directly and let implementors
move owned values out with a destructuring pattern ending in `..`. New
options can be added with defaults without changing the builder traits.

For example, a caller that knows it is reading Avro can open a typed reader
directly. This read uses the file schema and requests batches of 1,024 rows.

```rust
use iceberg::Result;
use iceberg::arrow::ArrowBatchReader;
use iceberg::formats::{FileReaderBuilder, FormatModel, ReaderBuilderContext};
use iceberg::io::InputFile;
use iceberg_format_avro::AvroFormatModel;

async fn open_avro(input: InputFile) -> Result<ArrowBatchReader> {
    let builder = AvroFormatModel::default().read_builder();
    let mut context = ReaderBuilderContext::new(input);
    context.batch_size = Some(1024);
    builder.build(context).await
}
```

Registry callers pass the same contexts to `read_builder` and
`appender_builder`. To configure multiple properties, assign a map to
`context.properties` or extend the existing map before passing the context
to the registry. The returned `ReadBuilder<D, S>` or `ModelAppenderBuilder<D, S>`
can override individual properties with `set(key, value)`. Calling
`build().await` moves the context into the model.

### 3.4 Readers

```rust
pub trait FileReader: Stream<Item = Result<Self::Data>> + Send + 'static {
    type Data: Send + 'static;
    type Schema: Send + Sync + 'static;

    fn schema(&self) -> &Self::Schema;
}
```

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
```

`FileReader::schema()` describes the records or batches the stream yields.
A reader determines that schema when opening the file, before decoding any
data rows. The future returned by `build` reports errors opening the file.
The stream yields decoding errors as `Err` items.

```rust
#[non_exhaustive]
pub struct ReaderBuilderContext<S> {
    pub input_file: InputFile,
    pub file_size_in_bytes: Option<u64>,
    pub split: Option<Range<u64>>,
    pub projected_schema: Option<SchemaRef>,
    pub engine_projection: Option<S>,
    pub case_sensitive: bool,
    pub filter: Option<BoundPredicate>,
    pub position_deletes: Option<Arc<DeleteVector>>,
    pub equality_deletes: Vec<Arc<EqualityDeleteSet>>,
    pub properties: HashMap<String, String>,
    pub batch_size: Option<usize>,
    pub id_to_constant: HashMap<i32, Literal>,
    pub name_mapping: Option<Arc<NameMapping>>,
    pub key_metadata: Option<SensitiveBytes>,
}
```

By default the reader opens the full file, requests case-sensitive matching,
and lets the format choose a batch size. Callers can override those defaults
with `split`, `case_sensitive`, and `batch_size`.

- `file_size_in_bytes` is the size of the entire file, even when reading a
  split. Scans pass the size from the data task or delete loader. When the
  size is known, Parquet can locate the footer without a separate metadata
  request. If the caller leaves it as `None`, Parquet queries `InputFile`
  for the size.
- `project` supplies an Iceberg schema for field selection and evolution.
  Omitting it reads the file schema. The equality-delete loader uses that
  behavior to evolve only the equality columns.
- `engine_projection` optionally selects the engine representation of the
  projected data. For example, an Arrow caller can request a wider integer
  representation. `schema()` reports the resulting engine schema.
- `split(start..end)` selects the format's read units for a byte range
  with an inclusive start and exclusive end. `None` reads the whole file.
  An empty range such as `0..0` selects no rows. The scan converts the start
  and length from `FileScanTask` into a range. For compatibility, it passes
  `None` when both are zero. Row positions remain relative to the whole file.
- `id_to_constant` supplies values by Iceberg field ID. `with_name_mapping`
  supplies a mapping for files without embedded IDs.
- `filter` is a pushdown hint. A caller that requires exact results must
  apply the residual predicate. `TableScan::to_arrow` handles this for scans.
- A reader **must** exclude rows covered by `position_deletes` or any of
  the `equality_deletes` before returning them. Both default to no deletes.
  Positions are relative to the original file, even after pruning and split
  selection. Each equality set exposes its ordered field IDs, types and keys.
  A key matches when all its fields match, including nulls matching nulls.
  The caller includes the equality fields in the Iceberg projection. A model
  that cannot apply the supplied deletes must return `FeatureUnsupported`.
- `with_key_metadata` stores encoded key metadata in `SensitiveBytes`.

#### V4 column files

A model reads one physical file. Today a `FileScanTask` describes one data
file and its deletes. To support [V4 column files][column-files], the scan
would use field IDs to decide which file supplies each projected field.
It would open a reader for each required file and combine the columns by
original row position, including positions of deleted rows. The scan would
then apply deletes and residual predicates to the assembled rows.

For example, if a byte split in the base file covers rows `[1000, 2000)`,
the scan needs those same positions from a column file. Even two Parquet
files can store those rows at different byte offsets and in different row
groups. `split` therefore stays local to one file. The scan could read
and trim the column file to the required positions. When we add column
file support, we can extend the non-exhaustive `ReaderBuilderContext` with
an optional row range so readers can skip unrelated rows. This RFC keeps
the current task and byte split semantics.

[column-files]: https://github.com/apache/iceberg/blob/1206dce6e7ce2deedeb511b5db12a4e9561ca2a9/format/spec.md?plain=1#L1904-L1931

### 3.5 File Appenders and Their Builders

`FileAppender` accepts records or batches and reports the row count and
size of the current file. Its associated `Output` type determines what
`close` returns.

```rust
pub trait FileAppender: Send {
    type Data: Send + 'static;
    type Output: Send;

    fn write<'a>(&'a mut self, data: &'a Self::Data) -> impl Future<Output = Result<()>> + Send;

    fn current_row_num(&self) -> usize;

    fn current_written_size(&self) -> usize;

    fn close(self) -> impl Future<Output = Result<Self::Output>> + Send;
}

pub trait FileAppenderBuilder: Send + Sync + 'static {
    type Data: Send + 'static;
    type Schema: Send + Sync + 'static;
    type Appender: FileAppender<Data = Self::Data, Output = DataFileBuilder> + 'static;

    fn build(
        &self,
        context: AppenderBuilderContext<Self::Schema>,
    ) -> impl Future<Output = Result<Self::Appender>> + Send;
}
```

A format implementation handles one physical file at a time.
`FileAppenderBuilder::build` opens the file, and the appender returns a
`DataFileBuilder` with file metadata and statistics on close.

`current_written_size()` reports the encoded bytes buffered or flushed for
the current file. A format may estimate the encoded size of data still in
progress, such as an open Parquet row group. Input batch memory is excluded.
The final `DataFile` records the actual stored size, including any footer
and encryption overhead added at close.

Rolling is optional and independent of the file format. `FileAppender` and
`FileAppenderBuilder` expose no rolling methods. Callers can wrap a builder
in `RollingFileAppender` (section 5.4), which decides when to close each file
and generates the next path. On close, the wrapper returns a
`Vec<DataFileBuilder>` in creation order. The content writers in section 3.6
complete the Iceberg metadata for each file.

```rust
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum FileCreationMode {
    #[default]
    FailIfExists,
    Overwrite,
}

#[derive(Clone)]
#[non_exhaustive]
pub struct AppenderBuilderContext<S> {
    pub file_io: FileIO,
    pub output_path: String,
    pub schema: Option<SchemaRef>,
    pub engine_schema: Option<S>,
    pub content: DataContentType,
    pub properties: HashMap<String, String>,
    pub metadata: HashMap<String, String>,
    pub creation_mode: FileCreationMode,
    pub key_metadata: Option<StandardKeyMetadata>,
    pub encryption_key: Option<SecureKey>,
    pub aad_prefix: Option<Box<[u8]>>,
}
```

The Parquet and Avro appenders create their own `OutputFile` with
`file_io.new_output(output_path)`. The context is cloneable when `S: Clone`.
Opening a single file places no `Clone` requirement on the engine schema.

The default content is `DataContentType::Data` and all maps start empty.
`schema` describes the file and `engine_schema` describes incoming values.
The Arrow models require an Iceberg schema for data and equality deletes.
Position deletes use a fixed schema.

`context.properties` and `set` configure the writer. The `meta` and `meta_all`
methods add entries to the file's metadata.

Single-file and content writers default to `FileCreationMode::FailIfExists`.
Parquet and Avro call `exists()` before writing and return `PreconditionFailed`
if the target exists. The check and file creation are separate operations,
so concurrent writers still need unique paths. `FileCreationMode::Overwrite`
skips the check and allows replacing the file. The single-file builders
offer `overwrite()` as a shortcut for this mode.

### 3.6 Single Files and Content Writers

Choose the builder by how many files the caller manages. For example,
`DataWriteBuilder` targets a specific path and produces one `DataFile`.
`DataWriterBuilder` creates a writer per partition, each of which can
produce several files.

#### Writing a specific file

Each registry method below takes `(format, context)` and returns a builder
that wraps `ModelAppenderBuilder<D, S>`. For data and equality deletes,
callers can set the schema in `AppenderBuilderContext` or call `schema` on
the builder. Calling `build().await` opens a
`FileAppender<Data = D, Output = DataFile>`.

| Registry method | Single-file builder |
| --- | --- |
| `data_write_builder` | `DataWriteBuilder<D, S>` |
| `equality_delete_write_builder` | `EqualityDeleteWriteBuilder<D, S>` |
| `position_delete_write_builder` | `PositionDeleteWriteBuilder<D, S>` |

All three builders validate partition metadata. A partitioned spec requires
a tuple with one value per partition field. With no spec or partition, the
writer uses the default spec ID and an empty tuple.

- **Data files** require a schema and may record a sort order.
- **Equality deletes** require a schema and a nonempty list of distinct
  equality field IDs. Each ID must name a primitive field outside lists and
  maps. Floating-point fields are ineligible. The writer sets the
  `delete-type` and `delete-field-ids` metadata entries, records `equality_ids`
  in the `DataFile`, and accepts an optional sort order.
- **Position deletes** use `position_delete_schema()`, with `file_path`
  (field ID 2147483546) and `pos` (field ID 2147483545). The builder sets
  `delete-type` to `position` and exposes no schema, equality ID, or sort
  order setters. If the exact lower and upper bounds of `file_path` identify
  one path, the writer sets `referenced_data_file` to that path.

#### Writing a partition

A `ContentWriter` owns the lifecycle of all files for one partition.
`ContentWriterBuilder` creates independent writers from shared configuration.
These traits have no `FileAppender` bound. An engine can implement them
using its own storage and return the resulting Iceberg files directly.

```rust
pub trait ContentWriter: Send {
    type Data: Send + 'static;

    fn write<'a>(&'a mut self, data: &'a Self::Data) -> impl Future<Output = Result<()>> + Send;
    fn close(self) -> impl Future<Output = Result<Vec<DataFile>>> + Send;
}

pub trait ContentWriterBuilder: Send + Sync {
    type Writer: ContentWriter;

    fn build(
        &self,
        partition: Option<PartitionKey>,
    ) -> impl Future<Output = Result<Self::Writer>> + Send;
}
```

`build(Some(key))` binds the writer to a partition. `build(None)` creates
an unpartitioned writer. Both accept the engine's data by reference.
Closing consumes the writer and returns every completed file.

| Reusable builder | Content writer | Required content settings |
| --- | --- | --- |
| `DataWriterBuilder` | `DataWriter` | Data schema |
| `EqualityDeleteWriterBuilder` | `EqualityDeleteWriter` | Delete schema and equality field IDs |
| `PositionDeleteWriterBuilder` | `PositionDeleteWriter` | Uses the canonical position-delete schema |

Each built-in builder owns a `ContentWriterConfig<D, S, L, N>` with the
registered model, a template `AppenderBuilderContext<S>`, target file size,
and optional encryption key size. The private `FilePaths<L, N>` holds a
`LocationGenerator` and a `FileNameGenerator`. All partitions share the
same `Arc<FilePaths<L, N>>`, so each file gets a name from one sequence.
The location generator combines that name with the partition key. The
generator types default to `DefaultLocationGenerator` and
`DefaultFileNameGenerator`.

Use `ContentWriterConfig::engine_schema` to supply the engine's incoming
schema of type `S`. It is independent of the Iceberg schema that describes
the data or delete file. Use `ContentWriterConfig::creation_mode` to select
the file creation policy. The built-in data, equality delete, and position
delete writers pass both settings to every appender they open, including
after a roll or when starting a new partition.

Each built-in content writer owns a
`RollingFileAppender<DynFormatModelRef<D, S>, L, N>`. On close, the writer
applies partition and content metadata to each returned `DataFileBuilder`
and returns `Vec<DataFile>`. These writers require `D: Sync` and `S: Clone`
for rolling. Custom content writers can choose their own file lifecycle.

### 3.7 Registry Lookup and Dynamic Dispatch

`FormatModelRegistry::new()` creates an empty registry. Clones share the same
entries through an `Arc<RwLock<...>>`. Each catalog creates its own registry,
so registering a model in one catalog has no effect on another.

`register<F: FormatModel>(&self, model: F) -> Result<()>` derives a private
`FormatModelKey` from two fields.

| Field | Meaning |
| --- | --- |
| `file_format: DataFileFormat` | Physical format reported by `model.format()` |
| `data_type_id: TypeId` | Rust type identity of `F::Data` |

The entry stores the data and schema type IDs and a type-erased shared model.
Each key admits exactly one schema type. Registering a second model for that
key returns `ErrorKind::DataInvalid`, even if it uses a different schema type.

`model::<D, S>(format)` looks up the key for `D`, checks the stored schema
type against `TypeId::of::<S>()`, and downcasts the stored value to a
`DynFormatModelRef<D, S>`. A missing entry returns
`ErrorKind::FeatureUnsupported` and lists the formats registered for `D`
in alphabetical order. The message distinguishes an empty registry from
one with models only for other data types. A mismatched schema returns
`ErrorKind::DataInvalid`. The registry clones the shared handle before any
file I/O, so it never holds a registry lock across an await.

The `iceberg::formats::dynamic` module exposes two object-safe adapters
and their type aliases. Blanket implementations adapt each `FormatModel`
and any `FileAppender + 'static`. Format authors implement only the typed
traits.

```rust
pub trait DynFormatModel: Debug + Send + Sync + 'static {
    type Data: Send + 'static;
    type Schema: Send + Sync + 'static;

    fn format(&self) -> DataFileFormat;
    fn open_reader(
        &self,
        context: ReaderBuilderContext<Self::Schema>,
    ) -> BoxFuture<'_, Result<BoxFileReader<Self::Data, Self::Schema>>>;

    fn open_writer(
        &self,
        context: AppenderBuilderContext<Self::Schema>,
    ) -> BoxFuture<'_, Result<BoxFileAppender<Self::Data, DataFileBuilder>>>;
}

pub type DynFormatModelRef<D, S> = Arc<dyn DynFormatModel<Data = D, Schema = S>>;
```

```rust
pub trait DynFileAppender: Send + 'static {
    type Data: Send + 'static;
    type Output: Send;

    fn write<'a>(&'a mut self, data: &'a Self::Data) -> BoxFuture<'a, Result<()>>;
    fn current_row_num(&self) -> usize;
    fn current_written_size(&self) -> usize;
    fn close(self: Box<Self>) -> BoxFuture<'static, Result<Self::Output>>;
}

pub type BoxFileAppender<D, O> = Box<dyn DynFileAppender<Data = D, Output = O>>;
```

The registry performs one lookup when creating a fluent builder. Each
builder holds a `DynFormatModelRef<D, S>` and calls the corresponding
method on that model. The model uses its concrete builder internally.

| Registry call | Operation on the shared model | Success value of `build().await` |
| --- | --- | --- |
| `read_builder::<D, S>(format, context)` | `open_reader` | `BoxFileReader<D, S>` |
| `appender_builder::<D, S>(format, context)` | `open_writer` | `BoxFileAppender<D, DataFileBuilder>` |

The reader already has an object-safe interface. Its boxed form preserves
both the stream and `schema()`.

```rust
pub type BoxFileReader<D, S> = Pin<Box<dyn FileReader<Data = D, Schema = S, Item = Result<D>>>>;
```

`BoxBatchStream<D>` remains available for consumers that need only a stream
of `Result<D>`. On the write side, the typed appender returns
implementation-specific futures and consumes itself on close.
`DynFileAppender` boxes those futures and consumes `self: Box<Self>` on
close. `BoxFileAppender<D, O>` preserves the output type `O`, so a boxed
rolling appender still returns `Vec<DataFileBuilder>`.

`DynFormatModelRef<D, S>` also implements `FileAppenderBuilder`. It calls
`open_writer` and wraps the boxed physical appender in a `ModelAppender<D>`.
This lets a rolling appender use a registered model or a concrete format
builder with the same code. Only the registered model path boxes each
physical appender.

---

## 4. Format Integration Crates

Both Arrow models return `iceberg::arrow::ArrowBatchReader`. At open time,
the reader prepares a `RecordBatchTransformer` from the decoded schema,
including any virtual columns. That plan handles field reordering, type
promotion, missing columns, initial defaults, and constants. The reader then
applies the optional engine projection. The same plan determines the
schema for empty files and splits.

Both writers convert incoming Arrow batches to the requested file schema,
validate position-delete batches, and give delete-specific properties
precedence over the corresponding data-file properties.

### 4.1 `ParquetFormatModel`

`iceberg_format_parquet::ParquetFormatModel` supplies `ParquetReadBuilder`
and `ParquetAppenderBuilder` for `DataFileFormat::Parquet`.

The builders translate supported properties into `ParquetReadOptions` and
`WriterProperties` for each file. For example, an engine can populate
`context.properties` with table properties and then call
`set("write.parquet.compression-codec", "snappy")` on a data file builder.
The Parquet integration ignores unknown keys and can support additional
settings without changing the model or the core traits.

- The reader uses embedded field IDs, a name mapping, or positional fallback.
  It selects row groups by byte range, projects physical columns, and requests
  the virtual row number when needed for `_pos`. With a projection and a
  predicate it can use row-group statistics, Bloom filters and page indexes.
  It intersects the predicate's `RowSelection` with the live rows for the
  selected row groups. The Parquet `RowFilter` probes equality key sets
  during decoding. The initial implementation requires top-level equality
  keys and returns `FeatureUnsupported` for nested Parquet key columns.
- `ParquetFileAppender` delegates to `ParquetWriter`. It uses
  `write.parquet.*` settings and the supported `write.delete.parquet.*`
  overrides, and stores custom entries in the footer. For position deletes
  it preserves exact `file_path` bounds by disabling statistics truncation.

### 4.2 `AvroFormatModel`

`iceberg_format_avro::AvroFormatModel` supplies `AvroReadBuilder` and
`AvroAppenderBuilder` for `DataFileFormat::Avro`. It uses `arrow-avro` for
Object Container Files (OCF).

- The reader loads the file into memory and parses the OCF header. For a
  split it selects blocks whose preceding sync marker starts in the
  requested range. Counting skipped rows keeps `_pos` relative to the file
  without decompressing the skipped blocks.
- The reader restores nested Iceberg field IDs and logical types from
  `avro.schema`, converts array-backed maps with non-string keys to Arrow
  maps, and applies a name mapping or positional fallback when IDs are
  absent. It filters positions using the original block offsets in rows,
  then applies equality deletes after schema evolution and before conversion
  to the engine schema. The scan evaluates residual predicates.
- The writer records the Avro and Iceberg schemas, codec, and custom entries
  in the header. It preserves timestamp semantics with `adjust-to-utc` and
  converts maps with non-string keys to arrays of key-value records.
  `write.delete.avro.compression-codec` overrides
  `write.avro.compression-codec` for deletes. The default is deflate.
- `AvroFileAppender` buffers the OCF bytes until close. It counts the header,
  encoded blocks after compression, and sync markers as the writer emits
  them. It tracks bounds for position-delete paths and omits per-column
  sizes. Both reading and writing require memory proportional to the file
  size.

#### Avro follow-up work

- **Manifest planning.** Revisit sharing Avro decoding with
  [manifest readers](https://github.com/apache/iceberg-rust/pull/3982)
  once both RFCs settle their APIs.
- **Split reads.** Use the async `arrow-avro` reader with `with_range` once
  the [sync marker fix](https://github.com/apache/arrow-rs/pull/11751)
  is available in our dependency. Verify that adjacent splits return each
  row exactly once and preserve file-global `_pos` values before removing
  `slice_ocf_by_byte_range`.
- **OCF headers.** Replace `IcebergAvroOcfFormat` with the upstream writer
  once it preserves the [supplied Avro schema](https://github.com/apache/arrow-rs/pull/12733)
  and accepts [custom header metadata](https://github.com/apache/arrow-rs/issues/12743).
- **Schema recovery.** Simplify `rehydrate.rs` as the reader preserves
  [field IDs](https://github.com/apache/arrow-rs/issues/12744) and the
  [logical map type](https://github.com/apache/arrow-rs/issues/10278).
- **Small files.** Track [upstream decoding work](https://github.com/apache/arrow-rs/issues/12725)
  and measure its effect on per-file setup time in a follow-up.

---

## 5. Catalogs, Scans, and Partitioned Writes

### 5.1 Registry Ownership

The `Catalog` trait exposes
`fn format_model_registry(&self) -> &FormatModelRegistry`, matching
`Table::format_model_registry`. The catalog owns the registry for its
lifetime. Its builder and loader accept no registry argument. The accessor
works on `&dyn Catalog`, so applications can register models after loading a
catalog through `CatalogLoader` without knowing its concrete type.

The memory, REST, Glue, HMS, SQL, and S3 Tables catalogs pass a clone of
their registry to every table they create, register, or load. Registration
through either accessor updates the same entries. A table loaded before a
model was registered can use it on the next lookup without being reloaded.

A standalone `TableBuilder` starts with an empty registry and accepts
`format_model_registry(registry)`. Both `Table::scan()` and
`Table::reader_builder()` inherit the table's registry.
`TableScanBuilder::with_format_model_registry` and
`ArrowReaderBuilder::with_format_model_registry` allow local overrides.
The selected registry is also passed to the delete loader. A standalone
`ArrowReaderBuilder` starts with an empty registry.

#### Distributed scans

Each worker can create its own `FormatModelRegistry` without loading a
catalog. Registrations stay local to the process. For example, a worker
reading Parquet data with Avro deletes needs the Avro model even if the
driver already registered it.

- If the driver sends `FileScanTask` values from `TableScan::plan_files`,
  the worker passes its local registry to
  `ArrowReaderBuilder::with_format_model_registry` and calls
  `ArrowReader::read` with the task stream.
- If the worker reconstructs a table from metadata, it can pass its
  registry to `TableBuilder::format_model_registry`. Scans of that
  table inherit the registry.

### 5.2 Dispatch and Fallback

An Arrow scan resolves each data and delete file independently using its
manifest format and the Arrow data and schema types. The following rules
apply equally to data and delete files.

| Lookup result | Arrow scan | Direct registry read or write |
| --- | --- | --- |
| Matching model | Use the registered model, including for Parquet | Use the registered model |
| No matching data type for Parquet | Use the built-in Parquet reader | `FeatureUnsupported` |
| No matching data type for another tabular format | `FeatureUnsupported` | `FeatureUnsupported` |
| Matching key with a different schema type | `DataInvalid` | `DataInvalid` |

For example, registering only the Avro model lets a table read Avro deletes
alongside data files handled by the built-in Parquet reader. Registering a
Parquet model routes Parquet reads through that model. An error opening a
registered reader propagates to the caller.

### 5.3 Filtering, Deletes, and Row Lineage

`BasicDeleteFileLoader` supplies the canonical schema to a registered reader
for position deletes. For equality deletes it opens the file without an
Iceberg projection, then evolves the columns identified by `equality_ids`
against the table schema. This avoids requiring unrelated table columns in
the delete file.

For each data file, the scan resolves applicable deletes and supplies the
file's deleted positions and equality key sets through `ReaderBuilderContext`.
The positions include V3 deletion vectors. Each distinct combination of
equality field IDs has its own set. The scan expands the projection to
include fields needed for filtering and equality deletes and requests
`_pos` when needed for row ID inheritance.

The reader applies the deletes once (section 3.4). The scan evaluates
residual predicates on the surviving rows, handles stored and inherited
V3 `_row_id` and `_last_updated_sequence_number` values, and returns only
the requested columns. Custom models have the same obligations.

The scan opens registered data readers on the I/O runtime so file opens
can progress while the consumer is processing other batches. The scan's
`InputFile` counts bytes returned by whole-file and range reads, including
delete file reads. A split contributes the bytes fetched for that split.

For Parquet, the scan forwards row-group filtering, page selection, Bloom
filter pruning, the metadata size hint, range coalescing, range fetch
concurrency and column and offset index preloading through
`context.properties`. Page-index loading also depends on the file's
predicate and position deletes.

#### Scans executed by a query engine

The [engine read API proposed in #3902](https://github.com/apache/iceberg-rust/issues/3902)
should build on this File Format API in a separate design. That design
should define how engines can share the column planning used by
`ArrowBatchReader` and the delete loading used by `TableScan::to_arrow`.
This RFC can proceed without exposing `FileColumnPlan` or `DeleteLoader`.

For example, DataFusion could use its own `ParquetSource` to split and
read a Parquet data file. A column plan derived from the `FileScanTask`
and file schema would tell DataFusion which columns to read. A shared
delete loader could use the registered Avro model to read equality delete
rows. DataFusion would apply those deletes and evaluate residual predicates.

An engine that controls the scan can also apply its own dynamic filters.
`ReaderBuilderContext::filter` supplies a predicate when the reader opens.
[Issue #3343](https://github.com/apache/iceberg-rust/issues/3343) tracks
support for predicates that arrive later in an iceberg-rust scan.

### 5.4 Rolling Files Within a Partition

`RollingFileAppender<B, L, N>` owns a `B: FileAppenderBuilder` and opens a
file on the first write. It clones the template context, generates a path
for the partition, and calls `builder.build(context)`. After each complete
record or batch it closes the current file if `current_written_size()`
reaches the target (section 3.5).
The next write opens a fresh file. The row and byte counters return zero
while no file is open.

The built-in content writers default to a 512 MiB target. A batch stays
intact, so a file can exceed the target. Closing before the first write
returns an empty vector. Closing immediately after a roll creates no extra
file. Each completed file retains the partition spec ID and values. Each
delete file records its own equality IDs or referenced data file as
appropriate.

For an unpartitioned write, build a content writer directly.

```rust
use arrow_array::RecordBatch;
use arrow_schema::SchemaRef as ArrowSchemaRef;
use iceberg::Result;
use iceberg::formats::{ContentWriter, ContentWriterBuilder, ContentWriterConfig, DataWriterBuilder};
use iceberg::spec::DataFile;

async fn write_data_files(
    config: ContentWriterConfig<RecordBatch, ArrowSchemaRef>,
    schema: iceberg::spec::SchemaRef,
    batches: &[RecordBatch],
) -> Result<Vec<DataFile>> {
    let builder = DataWriterBuilder::new(config, schema);
    let mut writer = builder.build(None).await?;
    for batch in batches {
        writer.write(batch).await?;
    }
    writer.close().await
}
```

Callers that need physical file metadata can use a concrete builder
directly. `RollingFileAppender::from_builder` uses the generators for
every path, including the first, so it ignores the template's
`output_path`. The caller supplies the target in bytes.

```rust
use arrow_array::RecordBatch;
use arrow_schema::SchemaRef as ArrowSchemaRef;
use iceberg::Result;
use iceberg::formats::{AppenderBuilderContext, FileAppender, FormatModel, RollingFileAppender};
use iceberg::spec::DataFileBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg_format_parquet::ParquetFormatModel;

async fn roll_parquet(
    context: AppenderBuilderContext<ArrowSchemaRef>,
    locations: DefaultLocationGenerator,
    names: DefaultFileNameGenerator,
    target_bytes: usize,
    batches: &[RecordBatch],
) -> Result<Vec<DataFileBuilder>> {
    let mut appender = RollingFileAppender::from_builder(
        ParquetFormatModel::default().appender_builder(),
        context,
        locations,
        names,
        target_bytes,
    );
    for batch in batches {
        appender.write(batch).await?;
    }
    appender.close().await
}
```

### 5.5 Partitioned Writes

A `PartitionedWriter` takes a key with every write. The caller groups
records into batches so each batch belongs to one partition.

```rust
pub trait PartitionedWriter: Send {
    type Data: Send + 'static;

    fn write<'a>(
        &'a mut self,
        partition: &'a PartitionKey,
        data: &'a Self::Data,
    ) -> impl Future<Output = Result<()>> + Send;

    fn close(self) -> impl Future<Output = Result<Vec<DataFile>>> + Send;
}
```

Both implementations take a concrete `B: ContentWriterBuilder`. The
associated type `<B::Writer as ContentWriter>::Data` fixes the input type
at compile time and must implement `Sync`. Each new partition gets a
writer from `build(Some(key))`.
Routing uses both spec ID and partition tuple, so equal tuples from
different specs go to separate writers.

- `FanoutWriter<B>` keeps one writer per active partition and accepts
  interleaved writes such as A, B, A.
- `ClusteredWriter<B>` closes the current writer on a partition change.
  It accepts A, A, B and rejects a later write to A with `DataInvalid`.

Closing either writer returns all completed files, including those from
partitions closed earlier. Fanout output order across partitions is
unspecified.

For example, use a unique prefix for each write attempt.

```rust
use arrow_array::RecordBatch;
use arrow_schema::SchemaRef as ArrowSchemaRef;
use iceberg::Result;
use iceberg::formats::{
    ContentWriterConfig, DataWriterBuilder, FanoutWriter, FileCreationMode, PartitionedWriter,
};
use iceberg::spec::{DataFile, DataFileFormat, PartitionKey};
use iceberg::table::Table;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};

async fn write_partitions(
    table: &Table,
    format: DataFileFormat,
    prefix: String,
    target_bytes: usize,
    engine_schema: ArrowSchemaRef,
    creation_mode: FileCreationMode,
    batches: &[(PartitionKey, RecordBatch)],
) -> Result<Vec<DataFile>> {
    let config = ContentWriterConfig::new(
        table.format_model_registry().model::<RecordBatch, ArrowSchemaRef>(format)?,
        table.file_io().clone(),
        DefaultLocationGenerator::new(table.metadata())?,
        DefaultFileNameGenerator::new(prefix, None, format),
    )
    .engine_schema(engine_schema)
    .creation_mode(creation_mode)
    .target_file_size(target_bytes);
    let builder = DataWriterBuilder::new(config, table.current_schema_ref());
    let mut writer = FanoutWriter::new(builder);
    for (key, batch) in batches {
        writer.write(key, batch).await?;
    }
    writer.close().await
}
```

For grouped input, use `ClusteredWriter::new(builder)`. For deletes,
supply an `EqualityDeleteWriterBuilder` or `PositionDeleteWriterBuilder`
to either strategy. The partitioning code depends only on the two
content traits and never opens a file.

---

## 6. Encryption Across Formats

`AppenderBuilderContext` carries the storage, path, and encryption settings.
Each format decides how to encrypt the bytes. For a single file, the
fluent API accepts
`key_metadata(StandardKeyMetadata)` or `with_file_encryption_key(SecureKey)`
and an optional `with_aad_prefix` for additional authenticated data (AAD).

The integrations use `resolve_encryption_key_metadata` to combine these
settings. An explicit key replaces the key in existing metadata. An explicit
AAD prefix takes precedence over an existing prefix. Supplying a prefix
without either a key or key metadata fails with `ErrorKind::DataInvalid`.

For rolling writes, `ContentWriterConfig::encryption` selects the key
size. When called directly, `RollingFileAppender::from_builder` takes the
key size from the template's explicit key or key metadata. In both cases
the appender generates a fresh key and AAD prefix for every file, including
the first. It never reuses a template key or prefix across files.

| Format | Write | Read |
| --- | --- | --- |
| Parquet Modular Encryption (PME) | Configure native Parquet encryption and store the encoded key metadata with the file entry | Build Parquet decryption properties from the metadata |
| Avro AES-GCM Stream (AGS1) | Write the buffered OCF through `EncryptedOutputFile` and record the final ciphertext length in the key metadata | Use `EncryptedInputFile` to decrypt the stream and check the recorded length |

The scan passes the encoded metadata from each file entry to the reader.
An unencrypted file needs no key metadata. A format that cannot honor an
encryption request should fail with `FeatureUnsupported`.

---

## 7. Compatibility Testing and Rollout Plan

### 7.1 Compatibility Tests

Core tests use a custom row and schema type to exercise reusable typed
builders and the shared model without Arrow. Registry tests should register
a model through a dynamically loaded catalog, verify visibility through
existing and reloaded tables, and check isolation from a second catalog.
With an empty registry, verify that `TableScan::plan_files` can plan a
scan of Avro data files.

For each built-in content writer, exercise rolling with no writes,
a file below the target, a roll on the final write, and multiple files.
Check that every row appears once and that partition values, equality IDs,
position-delete bounds, and encryption metadata are correct for each file.
Test both partitioning strategies with a custom content writer that uses
no file appender. Check spec isolation, builder errors and rejection of
a return to a closed partition.

The shared suite in `crates/integration_tests/tests/file_formats.rs` covers
the following behavior.

- Duplicate registrations, missing models, and mismatched engine schemas.
- Parquet and Avro round trips for primitive and nested data, maps with
  string and non-string keys, decimals, UUIDs, and timestamps.
- Output schema availability before the first batch, including empty files,
  engine projections, type promotion, defaults, reordered fields, and
  constants.
- Split reads with file-relative position deletes and row numbers, name
  mapping, and positional fallback for files without IDs.
- Matching byte counts for built-in and registered Parquet readers in a
  scan with column projection and Bloom filtering enabled.
- Partition validation, equality ID checks, position-delete bounds,
  overwrite policy, compression overrides, and custom metadata.
- Reusing a physical builder with different storage backends, generating
  fresh keys and AAD prefixes for each roll, and preserving completed
  files when the next path already exists.
- Interleaved fanout writes, per-partition file rolls, clustered equality
  and position deletes, and propagation of engine schemas and creation modes
  across partitions and rolls in both formats.
- Avro rolls at the encoded size of compressed and uncompressed batches,
  including slices that share a larger Arrow buffer.
- PME and AGS1 round trips, attempts to read encrypted files without keys,
  and rejection of AAD prefixes supplied without a key.
- Stored and inherited Parquet row lineage.
- Mixed Parquet and Avro scans with both the built-in and a registered
  Parquet reader, including equality and position deletes.

### 7.2 Compatibility and Rollout

The proposal includes catalog-owned registries, the two integration crates,
direct file builders, scan and delete dispatch, and partitioned writes.
Applications using the built-in Parquet reader can continue scanning without
registering a model. In the initial design, direct registry reads and writes
require explicit registration, including for Parquet. Callers can also use
a concrete model's builders directly without a registry.

Custom `Catalog` implementations must own a registry, expose it through
`format_model_registry(&self)`, and share it with their tables. Existing
catalog builders and loaders keep their construction APIs.

Existing users of `iceberg::writer` can keep their current write paths.
`FileWriterBuilder`, `RollingFileWriter`, and `IcebergWriterBuilder` keep
their implementations. This RFC introduces no deprecations. We plan to
deprecate the existing writer framework in a future release once downstream
integrations have a migration path.

Before deprecation, the Parquet integration should support the settings
[Comet][comet-writer] uses to set the footer's `created_by` field, disable
statistics truncation, and limit row groups by bytes alone. These settings
are follow-up work for the Parquet property mapping.

To migrate a partitioned write, select a model and create a
`ContentWriterConfig` with the existing location and file name generators.
Pass the appropriate content builder from section 3.6 to
`formats::FanoutWriter` or `formats::ClusteredWriter` (section 5.5).
The caller supplies a partition key with each record or batch and receives
`Vec<DataFile>` on close. The new partitioning writers depend only on
`ContentWriterBuilder` and `ContentWriter`.

Today `cow_rewrite` rejects non-Parquet write formats. A follow-up should
use the table registry in `cow_rewrite` and table-level writers to honor
`write.format.default` for data files and `write.delete.format.default` for
delete files. If the registry has no matching model for the selected format,
the write should fail with `FeatureUnsupported`, even for Parquet. The
built-in Parquet fallback applies only to scans.

Additional format integrations can ship independently of the core traits.

---

## Appendix A. Format APIs in Java, PyIceberg, and Rust

A Rust application can scan a Parquet table with an empty registry because
the Arrow scan falls back to the built-in Parquet reader. A direct registry
read or write for the same table returns `FeatureUnsupported` until the
application registers a matching model. In PyIceberg, importing
[`pyiceberg.io.pyarrow`][python-registration] registers the Parquet writer
automatically. Its [scan path][python-scan] selects a reader independently.

| Aspect | Iceberg Java | PyIceberg (PyArrow) | Iceberg Rust (proposed) |
| --- | --- | --- | --- |
| Registry | [Static map][java-registry] keyed by format and data class | [Class-level writer registry][python-registry] keyed by format | Registry per catalog or application, keyed by format and data type, with a schema type check |
| Registration | Loads known model providers by reflection | Registers Parquet on module import | Explicit in the initial design, with default registrations planned separately |
| Missing writer | `IllegalArgumentException` | `ValueError` listing available formats | `FeatureUnsupported` listing formats for the requested data type |
| Configuration | Fluent builder interfaces | [Writer factory][python-writer] takes an output file, schema, properties, and key metadata | Fluent builders populate per-file contexts |
| Reader output | [`CloseableIterable<D>`][java-read] | [Iterator of Arrow batches or an Arrow table][python-arrow-scan] | `FileReader` exposes the schema and an async stream of results |
| Projection | Required Iceberg projection and optional engine projection | `ArrowScan` takes a projected Iceberg schema | Both projections are optional so callers can read the file schema |
| Content writers | Shared `FileWriterBuilder` interface | `FileFormatWriter` writes one file and returns statistics | `ContentWriterBuilder` creates one writer per partition |
| Position deletes | Model for `PositionDelete<D>` | [Scan reads positions by data file path][python-deletes] | Uses the data file model with the canonical position-delete schema |
| Encryption | `EncryptedOutputFile` interface | Optional key metadata passed to the writer | `FileIO`, output path, and encryption settings in `AppenderBuilderContext` |

The initial Rust API leaves container reuse to the engine and accepts
format properties through `context.properties` and `set`. A dedicated metrics
configuration is deferred.

[comet-writer]: https://github.com/apache/datafusion-comet/blob/3f670ac1e6827b24e51c2b0cf9bd12b82d05243a/native/core/src/execution/operators/iceberg_write.rs#L2312-L2335
[java-formats]: https://github.com/apache/iceberg/tree/cf57121ac3ee362ed7631660cda793b22c9b2244/core/src/main/java/org/apache/iceberg/formats
[java-registry]: https://github.com/apache/iceberg/blob/cf57121ac3ee362ed7631660cda793b22c9b2244/core/src/main/java/org/apache/iceberg/formats/FormatModelRegistry.java
[java-read]: https://github.com/apache/iceberg/blob/cf57121ac3ee362ed7631660cda793b22c9b2244/core/src/main/java/org/apache/iceberg/formats/ReadBuilder.java#L50-L126
[python-registration]: https://github.com/apache/iceberg-python/blob/45aecb3f6d58c374445875b40be71d983787f125/pyiceberg/io/pyarrow.py#L3344-L3392
[python-registry]: https://github.com/apache/iceberg-python/blob/45aecb3f6d58c374445875b40be71d983787f125/pyiceberg/io/fileformat.py#L175-L197
[python-writer]: https://github.com/apache/iceberg-python/blob/45aecb3f6d58c374445875b40be71d983787f125/pyiceberg/io/fileformat.py#L115-L171
[python-scan]: https://github.com/apache/iceberg-python/blob/45aecb3f6d58c374445875b40be71d983787f125/pyiceberg/io/pyarrow.py#L1869-L1916
[python-arrow-scan]: https://github.com/apache/iceberg-python/blob/45aecb3f6d58c374445875b40be71d983787f125/pyiceberg/io/pyarrow.py#L2068-L2164
[python-deletes]: https://github.com/apache/iceberg-python/blob/45aecb3f6d58c374445875b40be71d983787f125/pyiceberg/io/pyarrow.py#L1267-L1296
