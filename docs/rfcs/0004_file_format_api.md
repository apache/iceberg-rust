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

### 1.2 Scope

- Define the engine-independent traits, per-file options, registry, and content
  writers in `iceberg::formats`.
- Provide Arrow models for Parquet and Avro in separate integration crates.
  Applications choose which models to register.
- Give each catalog its own registry and expose it through the same accessor
  as a table. Tables, scans, and delete loaders share the catalog's models.
- Provide a `RollingFileAppender` for data, equality deletes, and position
  deletes that works with any model's record or batch type.
- Carry encryption settings to the format that implements them.

### 1.3 Non-Goals

- Implementing ORC or adding formats to the Iceberg specification. ORC
  already has a [`file_format` value in manifests][file-formats]. A prototype
  can extend `DataFileFormat` locally to benchmark Vortex or Lance. To use
  a new identifier in interoperable tables, start a proposal on the
  [Iceberg dev list][dev-list] and agree on a specification change.
- Changing the encoding of manifests, Puffin statistics, or V3 deletion
  vectors. The scan still applies deletion vectors to the rows it reads.
- Loading shared libraries at runtime, inferring variant shredding, or
  automatically choosing a write format from table properties.
- Generalizing `TableScan::to_arrow` to arbitrary engine types. Engines with
  their own representations can use the file API directly.

### 1.4 Dependency Boundaries

This RFC lets a scan choose a decoder per file. Core still contains the
built-in Parquet fallback. The companion Parquet model also calls six
`ArrowReader` helpers whose public signatures expose Parquet types. Those
signatures tie callers to the version of `parquet` used by `iceberg`.

Moving the Parquet reader out of core would require moving those helpers
with it and providing the default Parquet reader outside core. The scan
would retain column planning, deletes, residuals, and row lineage. A
separate RFC can address the crate split and fallback compatibility.

Manifest planning remains independent of application registrations.
Core reads [Avro manifests through V3][manifest-formats]. The V4 draft
specifies Parquet for root and leaf manifests and allows roots to reference
older manifests. Metadata readers must therefore remain available even
with an empty registry. They cannot call integration crates that depend
on `iceberg`. Section 4.2 describes a shared upstream fix for Avro field IDs.

[file-formats]: https://github.com/apache/iceberg/blob/1206dce6e7ce2deedeb511b5db12a4e9561ca2a9/format/spec.md?plain=1#L935
[dev-list]: https://iceberg.apache.org/community/
[manifest-formats]: https://github.com/apache/iceberg/blob/1206dce6e7ce2deedeb511b5db12a4e9561ca2a9/format/spec.md?plain=1#L864-L873

---

## 2. High-Level Architecture

A caller that knows the model can use its concrete builders directly. When a
manifest determines the format at runtime, the caller can select a model
through `FormatModelRegistry`. Both paths use the same typed builders.
Each call to `build(&self, context)` borrows the builder and takes ownership
of one file and its options.

```text
FormatModelRegistry
├── read_builder(format, input_file)
│   └── ReadBuilder<D, S>
│       └── model.open_reader(context)
│           └── FileReaderBuilder::build → FileReader → schema and stream
└── write_builder(format, output_file)
    └── ModelWriteBuilder<D, S>
        └── model.open_writer(context)
            └── FormatWriteBuilder::build → FileAppender → DataFileBuilder
```

Here `D` is one record or batch and `S` is its engine schema. Both Arrow
integrations use `arrow_array::RecordBatch` and `arrow_schema::SchemaRef`.
A second engine can register its own data type for the same format.
`iceberg::spec::SchemaRef` always denotes an Iceberg schema.

### 2.1 Registering Models

Each catalog creates an empty `FormatModelRegistry`. After loading the
catalog, an application registers models through
`Catalog::format_model_registry()`. The registry takes each concrete model
by value and infers its data and schema types.

```rust
use iceberg::formats::FormatModelRegistry;
use iceberg::{Catalog, Result};
use iceberg_format_avro::AvroFormatModel;
use iceberg_format_parquet::ParquetFormatModel;

fn register_formats(catalog: &dyn Catalog) -> Result<()> {
    register_models(catalog.format_model_registry())
}

fn register_models(registry: &FormatModelRegistry) -> Result<()> {
    registry.register(ParquetFormatModel)?;
    registry.register(AvroFormatModel)
}
```

### 2.2 Using a Table's Registry

The caller chooses the format for each file. The example writes one batch to
an unpartitioned data file, then opens that file using the format recorded in
its `DataFile`. The reader can report its output schema before the first poll,
including when the file has no rows.

```rust
use arrow_array::RecordBatch;
use arrow_schema::SchemaRef as ArrowSchemaRef;
use iceberg::Result;
use iceberg::formats::{BoxFileReader, FileAppender};
use iceberg::spec::DataFileFormat;
use iceberg::table::Table;

async fn write_and_open(
    table: &Table,
    format: DataFileFormat,
    path: &str,
    batch: &RecordBatch,
) -> Result<BoxFileReader<RecordBatch, ArrowSchemaRef>> {
    let registry = table.format_model_registry();
    let output = table.file_io().new_output(path)?;
    let mut writer = registry
        .data_write_builder::<RecordBatch, ArrowSchemaRef>(format, output)?
        .schema(table.current_schema_ref())
        .build()
        .await?;
    writer.write(batch).await?;
    let file = writer.close().await?;

    let input = table.file_io().new_input(file.file_path())?;
    registry
        .read_builder::<RecordBatch, ArrowSchemaRef>(file.file_format(), input)?
        .project(table.current_schema_ref())
        .build()
        .await
}
```

Closing a content writer returns the metadata needed for a commit. The caller
decides when to add the file to a snapshot. A direct read of the file bypasses
table-level filtering and delete application.

---

## 3. Core Traits and Types (`iceberg::formats`)

### 3.1 Module Layout

The core crate defines the contracts. Each integration crate depends on
`iceberg` and exports its model, reader builder, writer builder, and appender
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
│   │       ├── mod.rs              appenders, write context, and shared builders
│   │       ├── data.rs
│   │       ├── equality_delete.rs
│   │       ├── position_delete.rs
│   │       └── rolling.rs          RollingFileAppender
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
│           ├── mod.rs              writer and appender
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
    type ReaderBuilder: FileReaderBuilder<Data = Self::Data, Schema = Self::Schema>;
    type WriterBuilder: FormatWriteBuilder<Data = Self::Data, Schema = Self::Schema>;

    fn format(&self) -> DataFileFormat;

    fn read_builder(&self) -> Self::ReaderBuilder;

    fn write_builder(&self) -> Self::WriterBuilder;
}
```

The model's `read_builder()` and `write_builder()` take no file argument.
For example, an engine can call `model.read_builder()` once and use that
builder to open several files with independent projections.

### 3.3 Per-File Contexts

`ReaderBuilderContext::new(input_file)` and
`WriterBuilderContext::new(output_file)` initialize the required file and
supply defaults for every option. Both structs are `#[non_exhaustive]`.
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
    let builder = AvroFormatModel.read_builder();
    let mut context = ReaderBuilderContext::new(input);
    context.batch_size = Some(1024);
    builder.build(context).await
}
```

Registry callers configure a file through `ReadBuilder<D, S>` or
`ModelWriteBuilder<D, S>`. Each setter takes ownership of the fluent builder,
updates its context, and returns the builder for chaining. Calling
`build().await` moves the context into the model. Keeping convenience
methods on these structs lets `set_all` accept generic iterators. Format
authors implement a single `build` method on each typed builder.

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
    pub split: Option<(u64, u64)>,
    pub projected_schema: Option<SchemaRef>,
    pub engine_projection: Option<S>,
    pub case_sensitive: bool,
    pub filter: Option<BoundPredicate>,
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

- `project` supplies an Iceberg schema for field selection and evolution.
  Omitting it reads the file schema. The equality-delete loader uses that
  behavior to evolve only the equality columns.
- `engine_projection` optionally selects the engine representation of the
  projected data. For example, an Arrow caller can request a wider integer
  representation. `schema()` reports the resulting engine schema.
- `split(start, length)` selects the format's read units for the byte range
  `[start, start + length)`. Row positions remain relative to the whole file.
- `id_to_constant` supplies values by Iceberg field ID. `with_name_mapping`
  supplies a mapping for files without embedded IDs.
- `filter` is a pushdown hint. A caller that requires exact results must
  apply the residual predicate. `TableScan::to_arrow` handles this for scans.
- `with_key_metadata` stores encoded key metadata in `SensitiveBytes`.

#### V4 column files

Each model opens one physical file. The current `FileScanTask` names one
data file. Supporting [column files in the V4 draft][column-files] would
extend the task with the column files and their field IDs. For each
requested leaf, the scan would first look for a column file listing its
ID, then look for its nearest listed ancestor, and finally fall back to
the base file. Column files require embedded field IDs and the same row
count as the base file. The scan would open each file with its own model
and join the projected columns by original row position.

For example, a Parquet split covering rows `[1000, 2000)` needs those
same rows from an Avro column file. Its byte offsets and batch boundaries
can differ. A future optional row range on `ReaderBuilderContext` would
express this interval in file-global positions. Until a model can seek by
row, it can read and trim to the interval. The scan must preserve alignment
through deleted rows and apply deletes and residuals to the assembled rows.
It cannot independently filter rows from each input before assembly.

[column-files]: https://github.com/apache/iceberg/blob/1206dce6e7ce2deedeb511b5db12a4e9561ca2a9/format/spec.md?plain=1#L1903-L1933

### 3.5 Appenders and Writer Builders

Physical appenders, content writers, and rolling appenders implement
`FileAppender`. The associated `Output` type describes what `close` returns.
The signatures below omit the default implementations of
`FileAppender::rolling` and `FormatWriteBuilder::build_rolling`.

```rust
pub trait FileAppender: Send {
    type Data: Send + 'static;
    type Output: Send;

    fn rolling<F, Fut>(target_bytes: usize, open: F) -> RollingFileAppender<Self, F>
    where
        Self: Sized,
        Self::Data: Sync,
        F: FnMut() -> Fut + Send,
        Fut: Future<Output = Result<Self>> + Send;

    fn write<'a>(&'a mut self, data: &'a Self::Data) -> impl Future<Output = Result<()>> + Send;

    fn current_row_num(&self) -> usize;

    fn current_written_size(&self) -> usize;

    fn close(self) -> impl Future<Output = Result<Self::Output>> + Send;
}

pub struct RollingFileAppender<W: FileAppender, F> {
    target_bytes: usize,
    open: F,
    current: Option<W>,
    files: Vec<W::Output>,
}
```

```rust
pub trait FormatWriteBuilder: Send + Sync + 'static {
    type Data: Send + 'static;
    type Schema: Send + Sync + 'static;
    type Writer: FileAppender<Data = Self::Data, Output = DataFileBuilder> + 'static;

    fn build(
        &self,
        context: WriterBuilderContext<Self::Schema>,
    ) -> impl Future<Output = Result<Self::Writer>> + Send;

    fn build_rolling<F, Fut>(
        &self,
        target_bytes: usize,
        next_context: F,
    ) -> impl FileAppender<Data = Self::Data, Output = Vec<DataFileBuilder>>
    where
        Self::Data: Sync,
        F: FnMut() -> Fut + Send,
        Fut: Future<Output = Result<WriterBuilderContext<Self::Schema>>> + Send;
}
```

`build` opens one physical file. Its appender returns a `DataFileBuilder`
with physical metadata and statistics. The content writer supplies the
remaining Iceberg metadata and returns a `DataFile`. A rolling appender
returns a vector of its inner appender's outputs in creation order.

```rust
#[non_exhaustive]
pub struct WriterBuilderContext<S> {
    pub output_file: OutputFile,
    pub schema: Option<SchemaRef>,
    pub engine_schema: Option<S>,
    pub content: DataContentType,
    pub properties: HashMap<String, String>,
    pub metadata: HashMap<String, String>,
    pub overwrite: bool,
    pub key_metadata: Option<StandardKeyMetadata>,
    pub encryption_key: Option<SecureKey>,
    pub aad_prefix: Option<Box<[u8]>>,
}
```

The default content is `DataContentType::Data`. Overwrite is disabled and all
maps are empty. `schema` describes the file and `engine_schema` describes
incoming values. The Arrow models require an Iceberg schema for data and
equality deletes. Position deletes use a fixed schema.

`ModelWriteBuilder` distinguishes writer properties (`set`, `set_all`) from
entries stored in the file (`meta`, `meta_all`). Both integrations check the
target before writing and return `PreconditionFailed` if it already exists
unless the caller selected `overwrite()`.

### 3.6 Content Writers

A content builder wraps `ModelWriteBuilder<D, S>` and exposes the options
valid for its content type. Each writer implements
`FileAppender<Data = D, Output = DataFile>` and inherits the `rolling`
constructor (section 5.4). The same model registration handles all three.

| Registry method | Builder | Single-file writer |
| --- | --- | --- |
| `data_write_builder` | `DataWriteBuilder<D, S>` | `DataWriter<D>` |
| `equality_delete_write_builder` | `EqualityDeleteWriteBuilder<D, S>` | `EqualityDeleteWriter<D>` |
| `position_delete_write_builder` | `PositionDeleteWriteBuilder<D, S>` | `PositionDeleteWriter<D>` |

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

#### Existing writers and partitioned writes

The `writer` module stays supported. `FileWriterBuilder`, `RollingFileWriter`,
and the three `writer::base_writer` types (`DataFileWriter`,
`EqualityDeleteFileWriter`, and `PositionDeleteFileWriter`) keep their
existing contracts. `FanoutWriter` and `ClusteredWriter` still take an
`IcebergWriterBuilder`. This RFC introduces no deprecations.

With the format API, the caller groups input by partition and opens a
content writer per partition. For example, a fanout write keeps one
rolling appender per active partition. Each factory call passes the same
`spec` and `partition` to a fresh content builder and chooses a new path.
A clustered write can close the appender when the partition changes.
The caller collects the completed files across partitions for the commit.

A future `IcebergWriterBuilder` adapter could translate its `PartitionKey`
into those builder arguments and return the completed files on close.
That would let the existing partitioning writers use the format API
without duplicating their routing logic.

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
`ErrorKind::FeatureUnsupported`. A mismatched schema returns
`ErrorKind::DataInvalid`. The registry clones the shared handle before any
file I/O, so it never holds a registry lock across an await.

The `iceberg::formats::dynamic` module exposes the two object-safe adapters
and the shared model alias. Blanket implementations adapt each `FormatModel`
and its physical `FileAppender<Output = DataFileBuilder>`. Format authors
implement only the typed traits.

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
        context: WriterBuilderContext<Self::Schema>,
    ) -> BoxFuture<'_, Result<Box<dyn DynFileAppender<Data = Self::Data>>>>;
}

pub type DynFormatModelRef<D, S> = Arc<dyn DynFormatModel<Data = D, Schema = S>>;
```

```rust
pub trait DynFileAppender: Send + 'static {
    type Data: Send + 'static;

    fn write<'a>(&'a mut self, data: &'a Self::Data) -> BoxFuture<'a, Result<()>>;
    fn current_row_num(&self) -> usize;
    fn current_written_size(&self) -> usize;
    fn close(self: Box<Self>) -> BoxFuture<'static, Result<DataFileBuilder>>;
}
```

The registry performs one lookup when creating a fluent builder. Each
builder holds a `DynFormatModelRef<D, S>` and calls the corresponding
method on that model. The model uses its concrete builder internally.

| Registry call | Operation on the shared model | Success value of `build().await` |
| --- | --- | --- |
| `read_builder::<D, S>(format, input_file)` | `open_reader` | `BoxFileReader<D, S>` |
| `write_builder::<D, S>(format, output_file)` | `open_writer` | `Box<dyn DynFileAppender<Data = D>>` |

The reader already has an object-safe interface. Its boxed form preserves
both the stream and `schema()`.

```rust
pub type BoxFileReader<D, S> = Pin<Box<dyn FileReader<Data = D, Schema = S, Item = Result<D>>>>;
```

`BoxBatchStream<D>` remains available for consumers that need only a stream
of `Result<D>`. On the write side, the typed appender returns
implementation-specific futures and consumes itself on close.
`DynFileAppender` boxes those futures and accepts `self: Box<Self>` on
close, preserving single ownership after type erasure.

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
and `ParquetWriteBuilder` for `DataFileFormat::Parquet`.

- The reader uses embedded field IDs, a name mapping, or positional fallback.
  It selects row groups by byte range, projects physical columns, and requests
  the virtual row number when needed for `_pos`. With a projection and a
  predicate it can use row-group statistics, page-index selection, and an
  Arrow `RowFilter`.
- `ParquetFileAppender` delegates to `ParquetWriter`. It uses
  `write.parquet.*` settings and the supported `write.delete.parquet.*`
  overrides, and stores custom entries in the footer. For position deletes
  it preserves exact `file_path` bounds by disabling statistics truncation.

### 4.2 `AvroFormatModel`

`iceberg_format_avro::AvroFormatModel` supplies `AvroReadBuilder` and
`AvroWriteBuilder` for `DataFileFormat::Avro`. It uses `arrow-avro` for
Object Container Files (OCF).

- The reader loads the file into memory and parses the OCF header. For a
  split it selects blocks whose preceding sync marker starts in the
  requested range. Counting skipped rows keeps `_pos` relative to the file
  without decompressing the skipped blocks.
- The reader restores nested Iceberg field IDs and logical types from
  `avro.schema`, converts array-backed maps with non-string keys to Arrow
  maps, and applies a name mapping or positional fallback when IDs are
  absent. The scan evaluates residual predicates.
- The writer records the Avro and Iceberg schemas, codec, and custom entries
  in the header. It preserves timestamp semantics with `adjust-to-utc` and
  converts maps with non-string keys to arrays of key-value records.
  `write.delete.avro.compression-codec` overrides
  `write.avro.compression-codec` for deletes. The default is deflate.
- `AvroFileAppender` buffers the OCF bytes until close. It tracks bounds for
  position-delete paths and omits per-column sizes. The current read and
  write paths therefore require memory proportional to the file size.

#### Replacing the Avro workarounds

The target for unencrypted splits is the async
[`with_range` reader][avro-range]. The companion uses `arrow-avro` with
the `async` feature disabled. Before replacing `slice_ocf_by_byte_range`,
enable that feature in the integration crate and verify that adjacent
ranges return every block exactly once, even when the boundary falls
[inside a sync marker][avro-marker]. A byte offset alone does not give
the first row's `_pos`. Retain the count of preceding rows from block
headers until an equivalent offset is available. Encrypted reads also
need authenticated access to the corresponding plaintext range.

- **Writing headers.** Retire the custom OCF writer when the dependency
  preserves the [supplied schema][avro-schema] ([proposed fix][avro-verbatim])
  and accepts [custom metadata][avro-metadata]. Verify the Iceberg schema,
  delete metadata, and user entries survive a round trip.
- **Reading schemas.** Once the decoder preserves [field attributes][avro-ids],
  the data and [manifest readers][manifest-reads] can both drop field-ID
  recovery from `avro.schema`. Keep the conversion for non-string-key maps
  until [logical map support][avro-map] preserves their semantics.
- **Small files.** Use the [manifest benchmarks][avro-bench] to measure
  setup time separately from decoding. [Arrow's performance tracker][avro-setup]
  covers [schema parsing][avro-parse], [buffer sizing][avro-buffers], and
  [decoder reuse][avro-reuse]. Measure those changes before adding local caches.

[avro-range]: https://github.com/apache/arrow-rs/blob/6b68d17890f6ad0d0bb772794f7151643e7afe7e/arrow-avro/src/reader/async_reader/builder.rs#L52
[avro-marker]: https://github.com/apache/arrow-rs/pull/11751
[avro-schema]: https://github.com/apache/arrow-rs/issues/12728
[avro-verbatim]: https://github.com/apache/arrow-rs/pull/12733
[avro-metadata]: https://github.com/apache/arrow-rs/issues/12743
[avro-ids]: https://github.com/apache/arrow-rs/issues/12744
[avro-map]: https://github.com/apache/arrow-rs/issues/10278
[avro-setup]: https://github.com/apache/arrow-rs/issues/12725
[avro-bench]: https://github.com/apache/arrow-rs/issues/12721
[avro-parse]: https://github.com/apache/arrow-rs/issues/12722
[avro-buffers]: https://github.com/apache/arrow-rs/issues/12723
[avro-reuse]: https://github.com/apache/arrow-rs/issues/12724
[manifest-reads]: https://github.com/apache/iceberg-rust/issues/3936

---

## 5. Catalogs, Scans, and Rolling Writers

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

An immutable registry supplied at construction would avoid locking on
lookup and fix the model set for the catalog's lifetime. This proposal
keeps the accessor so an application can configure a loaded `dyn Catalog`
and its existing tables together. The trade-off is a required method on
`Catalog` and a shared lock on lookup (section 3.7). Applications that need
a stable model set should finish registration before sharing the catalog.

#### Workers and standalone readers

A registration refers to code linked into the local process. A serialized
plan carries file formats, never model objects. Each worker must provide
the models needed for both data and deletes. For example, a worker that
can read Parquet through the fallback still needs the Avro model for an
Avro equality delete. Without it the scan fails with `FeatureUnsupported`.

A worker can create an empty `FormatModelRegistry` at startup, run the
same `register_models` function as the coordinator (section 2.1), and
reuse clones in that process. The entry point depends on what it rebuilds.

- **Table from a plan.** Pass the local registry to
  `Table::builder().format_model_registry(registry)` alongside local `FileIO`.
- **Static table.** After `StaticTable::from_metadata_file`, use
  `table.scan().with_format_model_registry(registry)` or set the override
  on `table.reader_builder()`.
- **Reader without a table.** Configure the worker's `ArrowReaderBuilder`
  with `with_format_model_registry(registry)` before opening any tasks.

Standalone table and reader builders start with empty registries.
`Table::scan()` and `Table::reader_builder()` inherit the table's registry.
The delete loader uses the same registry as the reader, including any
local override.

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

For a registered data model, `FileScanTaskReader` expands the requested
projection to include fields needed by scan and equality-delete predicates.
It requests `_pos` when needed for position deletes, deletion vectors, or
row ID inheritance. A model must preserve file-global positions even after
split selection or predicate pushdown.

The scan applies the position mask and evaluates residual predicates over
the returned batches. It handles stored and inherited V3 `_row_id` and
`_last_updated_sequence_number` values, then returns only the columns the
caller requested. These responsibilities stay with the scan even for a
custom Parquet model.

#### Sharing a plan with engine-owned scans

Registering a model changes the file decoder. An engine that owns splitting
and scheduling, such as DataFusion using `ParquetSource`, can instead use
the [proposed file-level read API][file-read-api]. The two paths should
share the following work if that API lands.

1. **Plan columns before decoding.** Given the task and physical schema,
   `FileScanTask::column_plan` would determine field-ID matches, promotions,
   defaults, constants, and required metadata columns. The Arrow path would
   use this `FileColumnPlan` to select physical columns and prepare the
   transformer for `ArrowBatchReader`. An engine can translate the same
   plan into its own projection and expressions.
2. **Share delete decoding.** The scan and the proposed
   `Table::delete_loader()` would use the same `DeleteLoader` for format
   dispatch, position deletes, deletion vectors, and evolution of equality
   columns. Expose equality rows and field IDs before the Arrow path
   compiles them into predicates. An engine can build its own lookup
   from those rows.

For `to_arrow`, the scan applies the plan, deletes, residuals, and row
lineage. An [engine-owned read][datafusion-read] takes responsibility for
those steps, including file-global positions across its splits. The
[Comet discussion][comet-read] describes the same choice.
`ReaderBuilderContext::filter` is fixed at open time. Engines can apply
later predicates in their own execution plans. For Iceberg-managed reads,
[execution-time pruning][runtime-pruning] would need a separate source of
predicate updates.

To check both paths, read the same split with a missing column that has
an initial default, an equality delete, and a position delete. Compare
the surviving rows and their `_pos` values after applying the same filter.

[file-read-api]: https://github.com/apache/iceberg-rust/issues/3902
[datafusion-read]: https://github.com/apache/datafusion-iceberg/issues/175
[comet-read]: https://github.com/apache/datafusion-comet/issues/6737
[runtime-pruning]: https://github.com/apache/iceberg-rust/issues/3343

### 5.4 Rolling File Appenders

`RollingFileAppender<W, F>` implements `FileAppender` with `Data = W::Data`
and `Output = Vec<W::Output>`. It stores the active writer and factory by
value. A concrete Parquet or Avro builder can return it directly through
`build_rolling` given an async factory for the next `WriterBuilderContext`.
This path uses static dispatch and returns a `Vec<DataFileBuilder>` on close.
The registry path erases the physical writer for each file and keeps the
rolling appender concrete.

`DataWriter::rolling`, `EqualityDeleteWriter::rolling`, and
`PositionDeleteWriter::rolling` each return an
`iceberg::formats::RollingFileAppender`. Each constructor takes a target
size in bytes and an async factory that opens a fresh writer of the
corresponding type. Import `FileAppender` to call `rolling`, `write`, and
`close`. Rolling requires `D: Sync` because the appender holds a reference
to the input while it awaits the next writer.

For example, the caller supplies a function that generates a distinct
`OutputFile` for each file in an unpartitioned table.

```rust
use arrow_array::RecordBatch;
use arrow_schema::SchemaRef as ArrowSchemaRef;
use iceberg::Result;
use iceberg::formats::{DataWriter, FileAppender};
use iceberg::io::OutputFile;
use iceberg::spec::{DataFile, DataFileFormat};
use iceberg::table::Table;

async fn write_data_files(
    table: &Table,
    format: DataFileFormat,
    target_bytes: usize,
    next_output: impl Fn() -> Result<OutputFile> + Sync,
    batches: &[RecordBatch],
) -> Result<Vec<DataFile>> {
    let mut appender = DataWriter::rolling(target_bytes, || async {
        table
            .format_model_registry()
            .data_write_builder::<RecordBatch, ArrowSchemaRef>(format, next_output()?)?
            .schema(table.current_schema_ref())
            .build()
            .await
    });
    for batch in batches {
        appender.write(batch).await?;
    }
    appender.close().await
}
```

The appender calls the factory on the first write. After each successful
write, it checks `current_written_size()`. Once the size reaches the target,
the appender closes the current writer and saves its `DataFile`. The next
write opens a new file. The row and byte counters describe the current file
and return zero when no file is open. A record or batch stays intact, so
the target is approximate. Opening, writing, and closing errors propagate
to the caller.

Each factory call reuses the content settings for the partition and
generates a new output path and, when encrypted, fresh key metadata.
Each writer finalizes its own file's statistics and content metadata.
Equality delete files retain their equality IDs. Each position delete file
derives its own `referenced_data_file` from its path bounds.

For a content writer, `close().await` finishes any open file and returns
`Result<Vec<DataFile>>`. Closing before the first write returns an empty
vector. Closing immediately after a roll creates no extra file.

---

## 6. Encryption Across Formats

A writer receives a plain `OutputFile` and separate encryption settings. This
lets the format choose how to encrypt the bytes. The fluent API accepts
`key_metadata(StandardKeyMetadata)` or `with_file_encryption_key(SecureKey)`
and an optional `with_aad_prefix` for additional authenticated data (AAD).

The integrations use `resolve_encryption_key_metadata` to combine these
settings. An explicit key replaces the key in existing metadata. An explicit
AAD prefix takes precedence over an existing prefix. Supplying a prefix
without either a key or key metadata fails with `ErrorKind::DataInvalid`.

| Format | Write | Read |
| --- | --- | --- |
| Parquet Modular Encryption (PME) | Configure native Parquet encryption and store the encoded key metadata with the file entry | Build Parquet decryption properties from the metadata |
| Avro AES-GCM Stream (AGS1) | Write the buffered OCF through `EncryptedOutputFile` and record the final ciphertext length in the key metadata | Use `EncryptedInputFile` to decrypt the stream and check the recorded length |

The scan passes the encoded metadata from each file entry to the reader.
An unencrypted file needs no key metadata. A format that cannot honor an
encryption request should fail with `FeatureUnsupported`.

---

## 7. Differences from Iceberg Java

The [Java registry][java-registry] and [reader interface][java-read] provide
the reference for lookup and projection. Rust keeps the per-file operations
asynchronous and separates concrete implementations from dynamic dispatch.

| Aspect | Iceberg Java | Iceberg Rust |
| --- | --- | --- |
| Registry | Static map keyed by file format and data class | Catalog-owned registry keyed by format and data type, with a checked schema type |
| Builder configuration | Fluent builder interfaces | Fluent structs populate contexts consumed by reusable typed builders |
| Reader output | `CloseableIterable<D>` | `FileReader` exposes an output schema and an async stream of results |
| Projection | Iceberg projection required, engine projection optional | Both optional to support reading the file schema before evolving equality columns |
| Content writers | Shared `FileWriterBuilder` interface | Each content type has a distinct builder and can return a `RollingFileAppender` |
| Position deletes | Model for `PositionDelete<D>` | The same model as data files with the canonical position-delete schema |
| Encryption | `EncryptedOutputFile` interface | `OutputFile` and encryption material in the write context |

The initial Rust API leaves container reuse to the engine and accepts
format properties through `set` and `set_all`. A dedicated metrics
configuration is deferred.

[java-formats]: https://github.com/apache/iceberg/tree/cf57121ac3ee362ed7631660cda793b22c9b2244/core/src/main/java/org/apache/iceberg/formats
[java-registry]: https://github.com/apache/iceberg/blob/cf57121ac3ee362ed7631660cda793b22c9b2244/core/src/main/java/org/apache/iceberg/formats/FormatModelRegistry.java
[java-read]: https://github.com/apache/iceberg/blob/cf57121ac3ee362ed7631660cda793b22c9b2244/core/src/main/java/org/apache/iceberg/formats/ReadBuilder.java#L50-L65

---

## 8. Compatibility Testing and Rollout Plan

### 8.1 Compatibility Tests

Core tests use a custom row and schema type to exercise reusable typed
builders and the shared model without Arrow. Registry tests should register
a model through a dynamically loaded catalog, verify visibility through
existing and reloaded tables, and check isolation from a second catalog.

Rebuild a table on a worker with Parquet data and an Avro equality delete.
Verify that a worker-local registry and a `StaticTable` scan override give
the same rows as the catalog scan. Without the Avro model, the scan must
return `FeatureUnsupported` and wake all tasks waiting for the delete
without a panic.

For all three content types, exercise `RollingFileAppender` with no writes,
a file below the target, a roll on the final write, and multiple files.
Check that every row appears once and that partition values, equality IDs,
position-delete bounds, and encryption metadata are correct for each file.
Include a non-Arrow model and propagate failures from the writer factory.

The shared suite in `crates/integration_tests/tests/file_formats.rs` covers
the following behavior.

- Duplicate registrations, missing models, and mismatched engine schemas.
- Parquet and Avro round trips for primitive and nested data, maps with
  string and non-string keys, decimals, UUIDs, and timestamps.
- Output schema availability before the first batch, including empty files,
  engine projections, type promotion, defaults, reordered fields, and
  constants.
- Split reads with file-global row positions, name mapping, and positional
  fallback for files without IDs.
- Partition validation, equality ID checks, position-delete bounds,
  overwrite policy, compression overrides, and custom metadata.
- PME and AGS1 round trips, attempts to read encrypted files without keys,
  and rejection of AAD prefixes supplied without a key.
- Stored and inherited Parquet row lineage.
- Mixed Parquet and Avro scans with both the built-in and a registered
  Parquet reader, including equality and position deletes.

### 8.2 Compatibility and Rollout

The proposal includes catalog-owned registries, the two integration crates,
direct file builders, scan and delete dispatch, and rolling file appenders.
Applications using the built-in Parquet reader can continue scanning without
registering a model. Direct format API users register every model they use,
including Parquet.

Custom `Catalog` implementations must own a registry, expose it through
`format_model_registry(&self)`, and share it with their tables. Existing
catalog builders and loaders keep their construction APIs.

Follow-up work can use the table registry in `cow_rewrite` and table-level
writer helpers to resolve `write.format.default` and
`write.delete.format.default`. Additional format integrations can ship
independently of the core traits.
