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

//! The module contains the file writer for parquet file format.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, ListArray, MapArray, StructArray};
use arrow_schema::{
    DataType, Field, FieldRef, Fields, Schema as ArrowSchema, SchemaRef as ArrowSchemaRef,
};
use bytes::Bytes;
use futures::future::BoxFuture;
use parquet::arrow::arrow_writer::ArrowWriterOptions;
use parquet::arrow::async_reader::AsyncFileReader;
use parquet::arrow::async_writer::AsyncFileWriter as ArrowAsyncFileWriter;
use parquet::arrow::{ArrowSchemaConverter, AsyncArrowWriter};
use parquet::basic::{BrotliLevel, Compression, GzipLevel, LogicalType, ZstdLevel};
use parquet::encryption::encrypt::FileEncryptionProperties;
use parquet::file::metadata::{ColumnChunkMetaData, ParquetMetaData};
use parquet::file::properties::{CdcOptions, WriterProperties};
use parquet::file::statistics::Statistics;
use parquet::geospatial::bounding_box::BoundingBox;
use parquet::schema::types::{GroupTypeBuilder, SchemaDescriptor, Type as ParquetType, TypePtr};
use parquet_geospatial::interval::{Interval, IntervalTrait, WraparoundInterval};

use super::{FileWriter, FileWriterBuilder};
use crate::arrow::{
    ArrowFileReader, DEFAULT_MAP_FIELD_NAME, FieldMatchMode, NanValueCountVisitor,
    get_parquet_stat_max_as_datum, get_parquet_stat_min_as_datum, is_variant_field,
};
use crate::compression::CompressionCodec;
use crate::encryption::{EncryptionManager, StandardKeyMetadata};
use crate::error::invalid_data;
use crate::io::{FileIO, FileWrite, OutputFile};
use crate::metadata_columns::RESERVED_FIELD_ID_DELETE_FILE_PATH;
use crate::spec::{
    DataContentType, DataFileBuilder, DataFileFormat, Datum, ListType, Literal, MapType,
    MetricsModes, NestedFieldRef, PartitionSpec, PrimitiveLiteral, PrimitiveType, Schema,
    SchemaRef, SchemaVisitor, Struct, StructType, TableMetadata, TableProperties, Type,
    VariantType, visit_schema,
};
use crate::transform::create_transform_function;
use crate::writer::{CurrentFileStatus, DataFile};
use crate::{Error, ErrorKind, Result};

/// ParquetWriterBuilder is used to builder a [`ParquetWriter`]
///
/// If the schema has the position delete `file_path` field, statistics truncation is
/// turned off regardless of `WriterProperties`, so the file keeps exact `file_path` bounds.
#[derive(Clone, Debug)]
pub struct ParquetWriterBuilder {
    props: WriterProperties,
    schema: SchemaRef,
    match_mode: FieldMatchMode,
    encryption_manager: Option<Arc<EncryptionManager>>,
    metrics_modes: MetricsModes,
}

impl ParquetWriterBuilder {
    /// Create a new `ParquetWriterBuilder`
    /// To construct the write result, the schema should contain the `PARQUET_FIELD_ID_META_KEY` metadata for each field.
    ///
    /// When writing into an existing Iceberg table, prefer
    /// [`Self::from_table_properties`], which derives `WriterProperties` from
    /// the table's `write.parquet.*` properties.
    pub fn new(props: WriterProperties, schema: SchemaRef) -> Self {
        Self::new_with_match_mode(props, schema, FieldMatchMode::Id)
    }

    /// Create a new `ParquetWriterBuilder` with custom match mode
    pub fn new_with_match_mode(
        props: WriterProperties,
        schema: SchemaRef,
        match_mode: FieldMatchMode,
    ) -> Self {
        Self {
            props,
            schema,
            match_mode,
            encryption_manager: None,
            metrics_modes: MetricsModes::default(),
        }
    }

    /// Build a `ParquetWriterBuilder` from Iceberg table properties and a
    /// schema, translating `write.parquet.*` settings into `WriterProperties`
    /// instead of using parquet-rs defaults.
    ///
    /// The `write.metadata.metrics.default` and `write.metadata.metrics.column.<name>`
    /// properties choose which column metrics each data file records: `none` records
    /// nothing for the column, `counts` records no bounds, and `full` or `truncate(N)`
    /// record counts and bounds. The writer does not truncate bounds, so `truncate(N)` is
    /// the same as `full`.
    pub fn from_table_properties(
        table_props: &TableProperties<'_>,
        schema: SchemaRef,
    ) -> Result<Self> {
        let cdc = if table_props.cdc_enabled()? {
            Some(CdcOptions {
                min_chunk_size: table_props.cdc_min_chunk_size()?,
                max_chunk_size: table_props.cdc_max_chunk_size()?,
                norm_level: table_props.cdc_norm_level()?,
            })
        } else {
            None
        };
        let compression = parquet_compression(table_props.parquet_compression_codec()?)?;
        let props = WriterProperties::builder()
            .set_content_defined_chunking(cdc)
            .set_compression(compression)
            .set_max_row_group_bytes(Some(table_props.parquet_row_group_size_bytes()?))
            .set_data_page_size_limit(table_props.parquet_page_size_bytes()?)
            .set_data_page_row_count_limit(table_props.parquet_page_row_limit()?)
            .set_dictionary_page_size_limit(table_props.parquet_dict_size_bytes()?)
            .build();
        let metrics_modes = MetricsModes::new(table_props, &schema)?;
        let mut builder = Self::new_with_match_mode(props, schema, FieldMatchMode::Id);
        builder.metrics_modes = metrics_modes;
        Ok(builder)
    }

    /// Set the field match mode used to map Arrow fields to Iceberg fields.
    ///
    /// Defaults to [`FieldMatchMode::Id`]. Use [`FieldMatchMode::Name`] when the
    /// incoming Arrow schema does not carry Iceberg field-id metadata.
    pub fn with_match_mode(mut self, match_mode: FieldMatchMode) -> Self {
        self.match_mode = match_mode;
        self
    }

    /// Set the [`EncryptionManager`] used to encrypt written files.
    pub fn with_encryption_manager(mut self, encryption_manager: Arc<EncryptionManager>) -> Self {
        self.encryption_manager = Some(encryption_manager);
        self
    }
}

fn parquet_compression(codec: CompressionCodec) -> Result<Compression> {
    let compression = match codec {
        CompressionCodec::None => Compression::UNCOMPRESSED,
        CompressionCodec::Snappy => Compression::SNAPPY,
        CompressionCodec::Lzo => Compression::LZO,
        CompressionCodec::Lz4 => Compression::LZ4,
        CompressionCodec::Lz4Raw => Compression::LZ4_RAW,
        CompressionCodec::Zstd(level) => {
            let level =
                ZstdLevel::try_new(level as i32).map_err(|e| invalid_level_error("zstd", e))?;
            Compression::ZSTD(level)
        }
        CompressionCodec::Gzip(level) => {
            let level =
                GzipLevel::try_new(level as u32).map_err(|e| invalid_level_error("gzip", e))?;
            Compression::GZIP(level)
        }
        CompressionCodec::Brotli(level) => {
            let level =
                BrotliLevel::try_new(level as u32).map_err(|e| invalid_level_error("brotli", e))?;
            Compression::BROTLI(level)
        }
    };
    Ok(compression)
}

fn invalid_level_error(codec: &str, source: impl Into<anyhow::Error>) -> Error {
    invalid_data!("Invalid {codec} compression level").with_source(source)
}

impl FileWriterBuilder for ParquetWriterBuilder {
    type R = ParquetWriter;

    async fn build(&self, output_file: OutputFile) -> Result<Self::R> {
        let key_metadata = self
            .encryption_manager
            .as_ref()
            .map(|em| em.generate_key_metadata());
        let mut props = self.props.clone();
        let mut metrics_modes = self.metrics_modes.clone();
        // Like Java's `MetricsConfig.forPositionDelete`, keep full statistics for the `file_path`
        // and `pos` columns of a position delete file and none for the others. A truncated
        // `file_path` has no exact bounds, so the file can no
        // longer be matched to the one data file it references.
        if self
            .schema
            .field_by_id(RESERVED_FIELD_ID_DELETE_FILE_PATH)
            .is_some()
        {
            props = props
                .into_builder()
                .set_statistics_truncate_length(None)
                .build();
            metrics_modes = MetricsModes::for_position_delete();
        }
        let writer_properties = resolve_writer_properties(props, key_metadata.as_ref())?;
        let excluded_field_ids = self
            .schema
            .field_id_to_fields()
            .keys()
            .copied()
            .filter(|field_id| !metrics_modes.mode(*field_id).has_counts())
            .collect();
        let nan_value_count_visitor = NanValueCountVisitor::new_with_match_mode(self.match_mode)
            .with_excluded_field_ids(excluded_field_ids);
        Ok(ParquetWriter {
            schema: self.schema.clone(),
            inner_writer: None,
            variant_schema: None,
            writer_properties,
            current_row_num: 0,
            output_file,
            nan_value_count_visitor,
            key_metadata,
            metrics_modes,
        })
    }
}

/// What the data file metrics take from one Parquet leaf column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ParquetLeaf {
    /// The id of the Iceberg field that the leaf belongs to.
    field_id: i32,
    /// The leaf adds to the column size of its field and to nothing else. This is the `value`
    /// leaf of a variant: the value and null counts of a variant come from its `metadata`
    /// leaf, which is set in every non-null row.
    size_only: bool,
}

/// A mapping from Parquet column paths to the Iceberg field of each leaf.
///
/// A key holds the names of a path one by one, as a Parquet `ColumnPath` does. Names joined
/// with a dot would mix up the `value` leaf of a variant `v` and a column named `v.value`.
struct IndexByParquetPathName {
    leaves: HashMap<Vec<String>, ParquetLeaf>,

    path: Vec<String>,

    field_id: i32,
}

impl IndexByParquetPathName {
    /// Creates a new, empty `IndexByParquetPathName`
    pub fn new() -> Self {
        Self {
            leaves: HashMap::new(),
            path: Vec::new(),
            field_id: 0,
        }
    }

    /// Retrieves the leaf at `path`
    pub fn get(&self, path: &[String]) -> Option<&ParquetLeaf> {
        self.leaves.get(path)
    }

    fn insert_leaf(&mut self, path: Vec<String>, size_only: bool) -> Result<()> {
        let field_id = self.field_id;
        if let Some(existing) = self.leaves.get(&path) {
            return Err(invalid_data!(
                "Invalid schema: multiple fields for name {}: {field_id} and {}",
                path.join("."),
                existing.field_id
            ));
        }
        self.leaves.insert(path, ParquetLeaf {
            field_id,
            size_only,
        });
        Ok(())
    }

    /// The path of the leaf `name` below the current field.
    fn child_path(&self, name: &str) -> Vec<String> {
        let mut path = self.path.clone();
        path.push(name.to_string());
        path
    }
}

impl Default for IndexByParquetPathName {
    fn default() -> Self {
        Self::new()
    }
}

impl SchemaVisitor for IndexByParquetPathName {
    type T = ();

    fn before_struct_field(&mut self, field: &NestedFieldRef) -> Result<()> {
        self.path.push(field.name.to_string());
        self.field_id = field.id;
        Ok(())
    }

    fn after_struct_field(&mut self, _field: &NestedFieldRef) -> Result<()> {
        self.path.pop();
        Ok(())
    }

    fn before_list_element(&mut self, field: &NestedFieldRef) -> Result<()> {
        self.path
            .extend(["list".to_string(), field.name.to_string()]);
        self.field_id = field.id;
        Ok(())
    }

    fn after_list_element(&mut self, _field: &NestedFieldRef) -> Result<()> {
        self.path.truncate(self.path.len() - 2);
        Ok(())
    }

    fn before_map_key(&mut self, field: &NestedFieldRef) -> Result<()> {
        self.path
            .extend([DEFAULT_MAP_FIELD_NAME.to_string(), "key".to_string()]);
        self.field_id = field.id;
        Ok(())
    }

    fn after_map_key(&mut self, _field: &NestedFieldRef) -> Result<()> {
        self.path.truncate(self.path.len() - 2);
        Ok(())
    }

    fn before_map_value(&mut self, field: &NestedFieldRef) -> Result<()> {
        self.path
            .extend([DEFAULT_MAP_FIELD_NAME.to_string(), "value".to_string()]);
        self.field_id = field.id;
        Ok(())
    }

    fn after_map_value(&mut self, _field: &NestedFieldRef) -> Result<()> {
        self.path.truncate(self.path.len() - 2);
        Ok(())
    }

    fn schema(&mut self, _schema: &Schema, _value: Self::T) -> Result<Self::T> {
        Ok(())
    }

    fn field(&mut self, _field: &NestedFieldRef, _value: Self::T) -> Result<Self::T> {
        Ok(())
    }

    fn r#struct(&mut self, _struct: &StructType, _results: Vec<Self::T>) -> Result<Self::T> {
        Ok(())
    }

    fn list(&mut self, _list: &ListType, _value: Self::T) -> Result<Self::T> {
        Ok(())
    }

    fn map(&mut self, _map: &MapType, _key_value: Self::T, _value: Self::T) -> Result<Self::T> {
        Ok(())
    }

    fn primitive(&mut self, _p: &PrimitiveType) -> Result<Self::T> {
        self.insert_leaf(self.path.clone(), false)
    }

    fn variant(&mut self, _v: &VariantType) -> Result<Self::T> {
        // An unshredded variant is a group of a `metadata` and a `value` leaf. The leaves have
        // no field ids of their own, so both map to the id of the variant field.
        //
        // TODO: a file that was written shredded also has `typed_value` leaves. Such a file can
        // be added with `parquet_files_to_data_files`, and the column size of its variant then
        // leaves these leaves out. To be done with shredded writes, see
        // https://github.com/apache/iceberg-rust/issues/3685
        self.insert_leaf(self.child_path("metadata"), false)?;
        self.insert_leaf(self.child_path("value"), true)
    }
}

fn parquet_schema_error(err: parquet::errors::ParquetError) -> Error {
    Error::new(ErrorKind::Unexpected, "Failed to build parquet schema.").with_source(err)
}

fn build_group(builder: GroupTypeBuilder<'_>) -> Result<TypePtr> {
    builder.build().map(Arc::new).map_err(parquet_schema_error)
}

/// Builds the Parquet schema for `arrow_schema` as the Arrow writer would, then annotates
/// every variant group with the `VARIANT` logical type, specification version 1.
///
/// The Arrow writer only adds the annotation itself with the `variant_experimental` feature of
/// `parquet`, which also changes how every `parquet` user in the build reads `VARIANT` groups.
/// Walking the schema here keeps the feature off.
fn variant_parquet_schema(
    arrow_schema: &ArrowSchemaRef,
    props: &WriterProperties,
) -> Result<SchemaDescriptor> {
    let schema = ArrowSchemaConverter::new()
        .with_coerce_types(props.coerce_types())
        .convert(arrow_schema)
        .map_err(parquet_schema_error)?;
    let root = schema.root_schema();
    let fields = arrow_schema
        .fields()
        .iter()
        .zip(root.get_fields())
        .map(|(field, parquet_field)| annotate_variant_groups(field, parquet_field))
        .collect::<Result<Vec<_>>>()?;
    let root = build_group(ParquetType::group_type_builder(root.name()).with_fields(fields))?;
    Ok(SchemaDescriptor::new(root))
}

/// Returns `parquet_type`, the conversion of `field`, with the `VARIANT` logical type on every
/// group that `field` marks as a variant. Other nodes are returned as they are.
fn annotate_variant_groups(field: &Field, parquet_type: &TypePtr) -> Result<TypePtr> {
    // Builds `group` again with `fields` and `logical_type`.
    let rebuild = |group: &TypePtr, logical_type: Option<LogicalType>, fields: Vec<TypePtr>| {
        let info = group.get_basic_info();
        build_group(
            ParquetType::group_type_builder(group.name())
                .with_repetition(info.repetition())
                .with_id(info.has_id().then(|| info.id()))
                .with_logical_type(logical_type)
                .with_fields(fields),
        )
    };
    let with_fields = |group: &TypePtr, fields: Vec<TypePtr>| {
        rebuild(
            group,
            group.get_basic_info().logical_type_ref().cloned(),
            fields,
        )
    };
    if is_variant_field(field) {
        return rebuild(
            parquet_type,
            Some(LogicalType::variant(Some(1))),
            parquet_type.get_fields().to_vec(),
        );
    }
    match field.data_type() {
        DataType::Struct(fields) => {
            let fields = fields
                .iter()
                .zip(parquet_type.get_fields())
                .map(|(field, parquet_field)| annotate_variant_groups(field, parquet_field))
                .collect::<Result<Vec<_>>>()?;
            with_fields(parquet_type, fields)
        }
        DataType::List(element)
        | DataType::LargeList(element)
        | DataType::FixedSizeList(element, _)
        | DataType::ListView(element)
        | DataType::LargeListView(element) => {
            // `group name (LIST) { repeated group list { element } }`
            let list = &parquet_type.get_fields()[0];
            let element = annotate_variant_groups(element, &list.get_fields()[0])?;
            with_fields(parquet_type, vec![with_fields(list, vec![element])?])
        }
        DataType::Map(entries, _) => {
            // `group name (MAP) { repeated group key_value { key; value } }`
            let DataType::Struct(entry_fields) = entries.data_type() else {
                return Ok(Arc::clone(parquet_type));
            };
            let key_value = &parquet_type.get_fields()[0];
            let fields = entry_fields
                .iter()
                .zip(key_value.get_fields())
                .map(|(field, parquet_field)| annotate_variant_groups(field, parquet_field))
                .collect::<Result<Vec<_>>>()?;
            with_fields(parquet_type, vec![with_fields(key_value, fields)?])
        }
        _ => Ok(Arc::clone(parquet_type)),
    }
}

/// Whether `field` is a variant or has a variant below it. The Arrow schema of a table nests
/// with structs, lists and maps only.
fn contains_variant(field: &Field) -> bool {
    is_variant_field(field)
        || match field.data_type() {
            DataType::Struct(children) => children.iter().any(|child| contains_variant(child)),
            DataType::List(child) | DataType::Map(child, _) => contains_variant(child),
            _ => false,
        }
}

/// Returns `schema`, the Arrow schema of the table, with a required `value` in every variant.
///
/// The table type has a nullable `value`, because a shredded variant can leave it out. This
/// writer only writes unshredded variants, and Parquet requires the `value` of those.
fn unshredded_variant_schema(schema: &ArrowSchema) -> ArrowSchemaRef {
    let fields = schema
        .fields()
        .iter()
        .map(with_required_variant_values)
        .collect::<Fields>();
    Arc::new(ArrowSchema::new_with_metadata(
        fields,
        schema.metadata().clone(),
    ))
}

fn with_required_variant_values(field: &FieldRef) -> FieldRef {
    let data_type = match field.data_type() {
        DataType::Struct(children) if is_variant_field(field) => DataType::Struct(
            children
                .iter()
                .map(|child| match child.name().as_str() {
                    "value" => Arc::new(child.as_ref().clone().with_nullable(false)),
                    _ => Arc::clone(child),
                })
                .collect(),
        ),
        DataType::Struct(children) => {
            DataType::Struct(children.iter().map(with_required_variant_values).collect())
        }
        DataType::List(element) => DataType::List(with_required_variant_values(element)),
        DataType::Map(entries, sorted) => {
            DataType::Map(with_required_variant_values(entries), *sorted)
        }
        _ => return Arc::clone(field),
    };
    Arc::new(field.as_ref().clone().with_data_type(data_type))
}

/// Returns `batch` with the children of every variant in the order `metadata`, `value`.
///
/// Arrow lets the two children come in any order, but the Arrow writer matches the children
/// of a struct to the Parquet leaves by position. `schema` is the schema of the inner writer.
fn variants_by_name(
    batch: &arrow_array::RecordBatch,
    schema: &ArrowSchema,
) -> Result<arrow_array::RecordBatch> {
    if batch.num_columns() != schema.fields().len() {
        // The inner writer reports the mismatch.
        return Ok(batch.clone());
    }
    let columns = schema
        .fields()
        .iter()
        .zip(batch.columns())
        .map(|(field, column)| {
            if contains_variant(field) {
                variant_children_by_name(column, field)
            } else {
                Ok(Arc::clone(column))
            }
        })
        .collect::<Result<Vec<_>>>()?;
    let batch_schema = batch.schema();
    let fields = batch_schema
        .fields()
        .iter()
        .zip(&columns)
        .map(|(field, column)| with_type(field, column.data_type()))
        .collect::<Fields>();
    let schema = ArrowSchema::new_with_metadata(fields, batch_schema.metadata().clone());
    Ok(arrow_array::RecordBatch::try_new(
        Arc::new(schema),
        columns,
    )?)
}

/// Returns `array` with the children of every variant in the order `metadata`, `value`.
/// `field` is the field of the inner writer for `array`. An array that does not have the shape
/// of `field` is returned as it is, and the inner writer reports the mismatch.
fn variant_children_by_name(array: &ArrayRef, field: &Field) -> Result<ArrayRef> {
    match (field.data_type(), array.data_type()) {
        (DataType::Struct(_), DataType::Struct(source_fields)) if is_variant_field(field) => {
            let (Some((metadata, _)), Some((value, _)), 2) = (
                source_fields.find("metadata"),
                source_fields.find("value"),
                source_fields.len(),
            ) else {
                if source_fields.find("typed_value").is_some() {
                    return Err(Error::new(
                        ErrorKind::FeatureUnsupported,
                        format!(
                            "Writing shredded variant column `{}` is not supported yet",
                            field.name()
                        ),
                    ));
                }
                return Err(invalid_data!(
                    "Variant column `{}` must have the fields `metadata` and `value` only",
                    field.name()
                ));
            };
            if metadata < value {
                return Ok(Arc::clone(array));
            }
            let (fields, columns, nulls) = array.as_struct().clone().into_parts();
            Ok(Arc::new(StructArray::try_new(
                Fields::from(vec![fields[metadata].clone(), fields[value].clone()]),
                vec![columns[metadata].clone(), columns[value].clone()],
                nulls,
            )?))
        }
        (DataType::Struct(fields), DataType::Struct(_)) => Ok(Arc::new(struct_variants_by_name(
            array.as_struct(),
            fields,
        )?)),
        (DataType::List(element), DataType::List(source_element)) => {
            let source = array.as_list::<i32>();
            let values = variant_children_by_name(source.values(), element)?;
            Ok(Arc::new(ListArray::try_new(
                with_type(source_element, values.data_type()),
                source.offsets().clone(),
                values,
                source.nulls().cloned(),
            )?))
        }
        (DataType::Map(entries, _), DataType::Map(source_entries, sorted)) => {
            let DataType::Struct(entry_fields) = entries.data_type() else {
                return Ok(Arc::clone(array));
            };
            let source = array.as_map();
            let entries = struct_variants_by_name(source.entries(), entry_fields)?;
            Ok(Arc::new(MapArray::try_new(
                with_type(source_entries, entries.data_type()),
                source.offsets().clone(),
                entries,
                source.nulls().cloned(),
                *sorted,
            )?))
        }
        _ => Ok(Arc::clone(array)),
    }
}

fn struct_variants_by_name(source: &StructArray, fields: &Fields) -> Result<StructArray> {
    if source.num_columns() != fields.len() {
        return Ok(source.clone());
    }
    let columns = fields
        .iter()
        .zip(source.columns())
        .map(|(field, column)| variant_children_by_name(column, field))
        .collect::<Result<Vec<_>>>()?;
    let fields = source
        .fields()
        .iter()
        .zip(&columns)
        .map(|(field, column)| with_type(field, column.data_type()))
        .collect::<Fields>();
    Ok(StructArray::try_new(
        fields,
        columns,
        source.nulls().cloned(),
    )?)
}

/// Returns `field` with the type `data_type`.
fn with_type(field: &FieldRef, data_type: &DataType) -> FieldRef {
    if field.data_type() == data_type {
        return Arc::clone(field);
    }
    Arc::new(field.as_ref().clone().with_data_type(data_type.clone()))
}

/// `ParquetWriter`` is used to write arrow data into parquet file on storage.
pub struct ParquetWriter {
    schema: SchemaRef,
    output_file: OutputFile,
    inner_writer: Option<AsyncArrowWriter<AsyncFileWriter>>,
    /// The Arrow schema of `inner_writer`, if the table schema has a variant field. Each batch
    /// is then laid out as this schema before it is written.
    variant_schema: Option<ArrowSchemaRef>,
    writer_properties: WriterProperties,
    current_row_num: usize,
    nan_value_count_visitor: NanValueCountVisitor,
    key_metadata: Option<StandardKeyMetadata>,
    metrics_modes: MetricsModes,
}

/// Used to aggregate min and max value of each column.
struct MinMaxColAggregator {
    lower_bounds: HashMap<i32, Datum>,
    upper_bounds: HashMap<i32, Datum>,
    // None means at least one non-null row group has no bounding box: file bounds are unknown.
    geo_bounds: HashMap<i32, (PrimitiveType, Option<GeospatialBounds>)>,
    schema: SchemaRef,
}

struct GeospatialBounds {
    x: WraparoundInterval,
    y: Interval,
    z: Interval,
    m: Interval,
}

impl From<&BoundingBox> for GeospatialBounds {
    fn from(bbox: &BoundingBox) -> Self {
        Self {
            x: WraparoundInterval::new(bbox.get_xmin(), bbox.get_xmax()),
            y: Interval::new(bbox.get_ymin(), bbox.get_ymax()),
            z: bbox
                .get_zmin()
                .zip(bbox.get_zmax())
                .map(|(lo, hi)| Interval::new(lo, hi))
                .unwrap_or_else(Interval::empty),
            m: bbox
                .get_mmin()
                .zip(bbox.get_mmax())
                .map(|(lo, hi)| Interval::new(lo, hi))
                .unwrap_or_else(Interval::empty),
        }
    }
}

impl GeospatialBounds {
    fn merge(&mut self, bbox: &BoundingBox) {
        let other = Self::from(bbox);
        self.x = self.x.merge_interval(&other.x);
        self.y.update_interval(&other.y);
        self.z.update_interval(&other.z);
        self.m.update_interval(&other.m);
    }

    fn into_datums(self, ty: PrimitiveType) -> (Datum, Datum) {
        let (xmin, xmax) = if matches!(ty, PrimitiveType::Geography(_)) {
            // A full interval union uses infinities; Geography requires canonical longitudes.
            (self.x.lo().max(-180.0), self.x.hi().min(180.0))
        } else if self.x.is_wraparound() {
            // Parquet permits wrapping geometry boxes; Iceberg only permits wrapping geography.
            (f64::NEG_INFINITY, f64::INFINITY)
        } else {
            (self.x.lo(), self.x.hi())
        };
        let dimensions = if !self.m.is_empty() {
            4
        } else if !self.z.is_empty() {
            3
        } else {
            2
        };
        let (zmin, zmax) = if self.z.is_empty() {
            (f64::NAN, f64::NAN)
        } else {
            (self.z.lo(), self.z.hi())
        };
        // Iceberg bound serialization is XY[Z[M]] doubles, not WKB (spec Appendix D).
        let encode = |point: [f64; 4]| {
            PrimitiveLiteral::Binary(
                point[..dimensions]
                    .iter()
                    .flat_map(|v| v.to_le_bytes())
                    .collect(),
            )
        };
        (
            Datum::new(ty.clone(), encode([xmin, self.y.lo(), zmin, self.m.lo()])),
            Datum::new(ty, encode([xmax, self.y.hi(), zmax, self.m.hi()])),
        )
    }
}

impl MinMaxColAggregator {
    /// Creates new and empty `MinMaxColAggregator`
    fn new(schema: SchemaRef) -> Self {
        Self {
            lower_bounds: HashMap::new(),
            upper_bounds: HashMap::new(),
            geo_bounds: HashMap::new(),
            schema,
        }
    }

    fn update_state_min(&mut self, field_id: i32, datum: Datum) {
        self.lower_bounds
            .entry(field_id)
            .and_modify(|e| {
                if *e > datum {
                    *e = datum.clone()
                }
            })
            .or_insert(datum);
    }

    fn update_state_max(&mut self, field_id: i32, datum: Datum) {
        self.upper_bounds
            .entry(field_id)
            .and_modify(|e| {
                if *e < datum {
                    *e = datum.clone()
                }
            })
            .or_insert(datum);
    }

    /// Update bounds from a column chunk.
    fn update(&mut self, field_id: i32, column: &ColumnChunkMetaData) -> Result<()> {
        let Some(ty) = self
            .schema
            .field_by_id(field_id)
            .map(|f| f.field_type.as_ref())
        else {
            // Following java implementation: https://github.com/apache/iceberg/blob/29a2c456353a6120b8c882ed2ab544975b168d7b/parquet/src/main/java/org/apache/iceberg/parquet/ParquetUtil.java#L163
            // Ignore the field if it is not in schema.
            return Ok(());
        };
        if let Type::Variant(_) = ty {
            // An unshredded variant has no bounds: its leaves hold encoded bytes, which the
            // Parquet statistics compare as binary. Bounds of shredded fields are future work.
            return Ok(());
        }
        let Type::Primitive(ty) = ty else {
            return Err(Error::new(
                ErrorKind::Unexpected,
                format!("Composed type {ty} is not supported for min max aggregation."),
            ));
        };

        match ty {
            PrimitiveType::Geometry(_) | PrimitiveType::Geography(_) => {
                // Null-only row groups do not contribute coordinates.
                if column.num_values() == 0
                    || column
                        .statistics()
                        .and_then(Statistics::null_count_opt)
                        .is_some_and(|nulls| nulls == column.num_values() as u64)
                {
                    return Ok(());
                }
                // Parquet bounds already account for the logical type's edge interpolation.
                let bbox = column
                    .geo_statistics()
                    .and_then(|stats| stats.bounding_box());
                self.geo_bounds
                    .entry(field_id)
                    .and_modify(|(_, state)| {
                        if let (Some(bounds), Some(bbox)) = (state.as_mut(), bbox) {
                            bounds.merge(bbox);
                        } else {
                            *state = None;
                        }
                    })
                    .or_insert_with(|| (ty.clone(), bbox.map(GeospatialBounds::from)));
                return Ok(());
            }
            _ => {}
        }
        let Some(value) = column.statistics() else {
            return Ok(());
        };
        let ty = ty.clone();

        if value.min_is_exact() {
            let Some(min_datum) = get_parquet_stat_min_as_datum(&ty, value)? else {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    format!("Statistics {value} is not match with field type {ty}."),
                ));
            };

            // Iceberg bounds must not be NaN.
            if !min_datum.is_nan() {
                self.update_state_min(field_id, min_datum);
            }
        }

        if value.max_is_exact() {
            let Some(max_datum) = get_parquet_stat_max_as_datum(&ty, value)? else {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    format!("Statistics {value} is not match with field type {ty}."),
                ));
            };

            if !max_datum.is_nan() {
                self.update_state_max(field_id, max_datum);
            }
        }

        Ok(())
    }

    /// Returns lower and upper bounds
    fn produce(mut self) -> (HashMap<i32, Datum>, HashMap<i32, Datum>) {
        for (field_id, (ty, bounds)) in self.geo_bounds {
            if let Some(bounds) = bounds {
                let (lower, upper) = bounds.into_datums(ty);
                self.lower_bounds.insert(field_id, lower);
                self.upper_bounds.insert(field_id, upper);
            }
        }
        (self.lower_bounds, self.upper_bounds)
    }
}

impl ParquetWriter {
    /// Converts parquet files to data files
    #[allow(dead_code)]
    pub(crate) async fn parquet_files_to_data_files(
        file_io: &FileIO,
        file_paths: Vec<String>,
        table_metadata: &TableMetadata,
    ) -> Result<Vec<DataFile>> {
        // TODO: support adding to partitioned table
        let mut data_files: Vec<DataFile> = Vec::new();
        let metrics_modes = MetricsModes::new(
            &TableProperties::new(table_metadata.properties()),
            table_metadata.current_schema(),
        )?;

        for file_path in file_paths {
            let input_file = file_io.new_input(&file_path)?;
            let file_metadata = input_file.metadata().await?;
            let file_size_in_bytes = file_metadata.size as usize;
            let reader = input_file.reader().await?;

            let mut parquet_reader = ArrowFileReader::new(file_metadata, reader);
            let parquet_metadata = parquet_reader
                .get_metadata(None)
                .await
                .map_err(|err| invalid_data!("Error reading Parquet metadata: {err}"))?;
            let mut builder = ParquetWriter::parquet_to_data_file_builder(
                table_metadata.current_schema().clone(),
                parquet_metadata,
                file_size_in_bytes,
                file_path,
                // TODO: Implement nan_value_counts here
                HashMap::new(),
                None,
                &metrics_modes,
            )?;
            builder.partition_spec_id(table_metadata.default_partition_spec_id());
            let data_file = builder.build().unwrap();
            data_files.push(data_file);
        }

        Ok(data_files)
    }

    /// `ParquetMetadata` to data file builder
    pub(crate) fn parquet_to_data_file_builder(
        schema: SchemaRef,
        metadata: Arc<ParquetMetaData>,
        written_size: usize,
        file_path: String,
        nan_value_counts: HashMap<i32, u64>,
        key_metadata: Option<StandardKeyMetadata>,
        metrics_modes: &MetricsModes,
    ) -> Result<DataFileBuilder> {
        let index_by_parquet_path = {
            let mut visitor = IndexByParquetPathName::new();
            visit_schema(&schema, &mut visitor)?;
            visitor
        };

        let (column_sizes, value_counts, null_value_counts, (lower_bounds, upper_bounds)) = {
            let mut per_col_size: HashMap<i32, u64> = HashMap::new();
            let mut per_col_val_num: HashMap<i32, u64> = HashMap::new();
            let mut per_col_null_val_num: HashMap<i32, u64> = HashMap::new();
            let mut min_max_agg = MinMaxColAggregator::new(schema);

            for row_group in metadata.row_groups() {
                for column_chunk_metadata in row_group.columns() {
                    let parquet_path = column_chunk_metadata.column_descr().path().parts();

                    let Some(&ParquetLeaf {
                        field_id,
                        size_only,
                    }) = index_by_parquet_path.get(parquet_path)
                    else {
                        continue;
                    };
                    let mode = metrics_modes.mode(field_id);
                    if !mode.has_counts() {
                        continue;
                    }

                    *per_col_size.entry(field_id).or_insert(0) +=
                        column_chunk_metadata.compressed_size() as u64;
                    if size_only {
                        // Both leaves of a variant map to one field id. Only `metadata`
                        // counts the rows, as in iceberg-java; counting `value` too would
                        // double the counts.
                        continue;
                    }
                    *per_col_val_num.entry(field_id).or_insert(0) +=
                        column_chunk_metadata.num_values() as u64;

                    if mode.has_bounds() {
                        min_max_agg.update(field_id, column_chunk_metadata)?;
                    }

                    if let Some(null_count) = column_chunk_metadata
                        .statistics()
                        .and_then(Statistics::null_count_opt)
                    {
                        *per_col_null_val_num.entry(field_id).or_insert(0) += null_count;
                    }
                }
            }
            (
                per_col_size,
                per_col_val_num,
                per_col_null_val_num,
                min_max_agg.produce(),
            )
        };

        let key_metadata = match key_metadata {
            Some(m) => Some(m.encode()?.into_vec()),
            None => None,
        };

        debug_assert!(
            nan_value_counts
                .keys()
                .all(|field_id| metrics_modes.mode(*field_id).has_counts())
        );

        let mut builder = DataFileBuilder::default();
        builder
            .content(DataContentType::Data)
            .file_path(file_path)
            .file_format(DataFileFormat::Parquet)
            .partition(Struct::empty())
            .record_count(metadata.file_metadata().num_rows() as u64)
            .file_size_in_bytes(written_size as u64)
            .column_sizes(column_sizes)
            .value_counts(value_counts)
            .null_value_counts(null_value_counts)
            .nan_value_counts(nan_value_counts)
            // # NOTE:
            // - We can ignore implementing distinct_counts due to this: https://lists.apache.org/thread/j52tsojv0x4bopxyzsp7m7bqt23n5fnd
            .lower_bounds(lower_bounds)
            .upper_bounds(upper_bounds)
            .key_metadata(key_metadata)
            .split_offsets(Some(
                metadata
                    .row_groups()
                    .iter()
                    .filter_map(|group| group.file_offset())
                    .collect(),
            ));

        Ok(builder)
    }

    #[allow(dead_code)]
    fn partition_value_from_bounds(
        table_spec: Arc<PartitionSpec>,
        lower_bounds: &HashMap<i32, Datum>,
        upper_bounds: &HashMap<i32, Datum>,
    ) -> Result<Struct> {
        let mut partition_literals: Vec<Option<Literal>> = Vec::new();

        for field in table_spec.fields() {
            if let (Some(lower), Some(upper)) = (
                lower_bounds.get(&field.source_id),
                upper_bounds.get(&field.source_id),
            ) {
                if !field.transform.preserves_order() {
                    return Err(invalid_data!(
                        "cannot infer partition value for non linear partition field (needs to preserve order): {} with transform {}",
                        field.name,
                        field.transform
                    ));
                }

                if lower != upper {
                    return Err(invalid_data!(
                        "multiple partition values for field {}: lower: {:?}, upper: {:?}",
                        field.name,
                        lower,
                        upper
                    ));
                }

                let transform_fn = create_transform_function(&field.transform)?;
                let transform_literal =
                    Literal::from(transform_fn.transform_literal_result(lower)?);

                partition_literals.push(Some(transform_literal));
            } else {
                partition_literals.push(None);
            }
        }

        let partition_struct = Struct::from_iter(partition_literals);

        Ok(partition_struct)
    }
}

fn resolve_writer_properties(
    writer_properties: WriterProperties,
    key_metadata: Option<&StandardKeyMetadata>,
) -> Result<WriterProperties> {
    let Some(key_metadata) = key_metadata else {
        return Ok(writer_properties);
    };

    if writer_properties.file_encryption_properties().is_some() {
        return Err(Error::new(
            ErrorKind::Unexpected,
            "Parquet writer properties already have file encryption properties set",
        ));
    }

    let mut builder =
        FileEncryptionProperties::builder(key_metadata.encryption_key().as_bytes().to_vec());
    if let Some(aad) = key_metadata.aad_prefix() {
        builder = builder.with_aad_prefix(aad.to_vec());
    }
    let file_encryption_properties = builder.build().map_err(|e| {
        Error::new(
            ErrorKind::Unexpected,
            "Failed to build parquet file encryption properties",
        )
        .with_source(e)
    })?;

    Ok(writer_properties
        .into_builder()
        .with_file_encryption_properties(file_encryption_properties)
        .build())
}

impl FileWriter for ParquetWriter {
    async fn write(&mut self, batch: &arrow_array::RecordBatch) -> Result<()> {
        // Skip empty batch
        if batch.num_rows() == 0 {
            return Ok(());
        }

        self.current_row_num += batch.num_rows();

        let batch_c = batch.clone();
        self.nan_value_count_visitor
            .compute(self.schema.clone(), batch_c)?;

        // Lazy initialize the writer
        let writer = if let Some(writer) = &mut self.inner_writer {
            writer
        } else {
            let arrow_schema: ArrowSchemaRef = Arc::new(self.schema.as_ref().try_into()?);
            // Only a schema with a variant needs the Parquet schema built here. Any other
            // schema goes to the Arrow writer as before.
            let variant_schemas = if arrow_schema
                .fields()
                .iter()
                .any(|field| contains_variant(field))
            {
                let arrow_schema = unshredded_variant_schema(&arrow_schema);
                let parquet_schema =
                    variant_parquet_schema(&arrow_schema, &self.writer_properties)?;
                Some((arrow_schema, parquet_schema))
            } else {
                None
            };
            let inner_writer = self.output_file.writer().await?;
            let async_writer = AsyncFileWriter::new(inner_writer);
            let writer = match variant_schemas {
                Some((arrow_schema, parquet_schema)) => {
                    self.variant_schema = Some(arrow_schema.clone());
                    let options = ArrowWriterOptions::new()
                        .with_properties(self.writer_properties.clone())
                        .with_parquet_schema(parquet_schema);
                    AsyncArrowWriter::try_new_with_options(async_writer, arrow_schema, options)
                }
                None => AsyncArrowWriter::try_new(
                    async_writer,
                    arrow_schema,
                    Some(self.writer_properties.clone()),
                ),
            }
            .map_err(|err| {
                Error::new(ErrorKind::Unexpected, "Failed to build parquet writer.")
                    .with_source(err)
            })?;
            self.inner_writer = Some(writer);
            self.inner_writer.as_mut().unwrap()
        };

        let by_name;
        let batch = match &self.variant_schema {
            Some(schema) => {
                by_name = variants_by_name(batch, schema)?;
                &by_name
            }
            None => batch,
        };

        writer.write(batch).await.map_err(|err| {
            Error::new(
                ErrorKind::Unexpected,
                "Failed to write using parquet writer.",
            )
            .with_source(err)
        })?;

        Ok(())
    }

    async fn close(mut self) -> Result<Vec<DataFileBuilder>> {
        let mut writer = match self.inner_writer.take() {
            Some(writer) => writer,
            None => return Ok(vec![]),
        };

        let metadata = writer.finish().await.map_err(|err| {
            Error::new(ErrorKind::Unexpected, "Failed to finish parquet writer.").with_source(err)
        })?;

        let written_size = writer.bytes_written();

        if self.current_row_num == 0 {
            self.output_file.delete().await.map_err(|err| {
                Error::new(
                    ErrorKind::Unexpected,
                    "Failed to delete empty parquet file.",
                )
                .with_source(err)
            })?;
            Ok(vec![])
        } else {
            let parquet_metadata = Arc::new(metadata);

            Ok(vec![Self::parquet_to_data_file_builder(
                self.schema,
                parquet_metadata,
                written_size,
                self.output_file.location().to_string(),
                self.nan_value_count_visitor.nan_value_counts,
                self.key_metadata,
                &self.metrics_modes,
            )?])
        }
    }
}

impl CurrentFileStatus for ParquetWriter {
    fn current_file_path(&self) -> String {
        self.output_file.location().to_string()
    }

    fn current_row_num(&self) -> usize {
        self.current_row_num
    }

    fn current_written_size(&self) -> usize {
        if let Some(inner) = self.inner_writer.as_ref() {
            // inner/AsyncArrowWriter contains sync and async writers
            // written size = bytes flushed to inner's async writer + bytes buffered in the inner's sync writer
            inner.bytes_written() + inner.in_progress_size()
        } else {
            // inner writer is not initialized yet
            0
        }
    }
}

/// AsyncFileWriter is a wrapper of FileWrite to make it compatible with tokio::io::AsyncWrite.
///
/// # NOTES
///
/// We keep this wrapper been used inside only.
struct AsyncFileWriter(Box<dyn FileWrite>);

impl AsyncFileWriter {
    /// Create a new `AsyncFileWriter` with the given writer.
    pub fn new(writer: Box<dyn FileWrite>) -> Self {
        Self(writer)
    }
}

impl ArrowAsyncFileWriter for AsyncFileWriter {
    fn write(&mut self, bs: Bytes) -> BoxFuture<'_, parquet::errors::Result<()>> {
        Box::pin(async {
            self.0
                .write(bs)
                .await
                .map_err(|err| parquet::errors::ParquetError::External(Box::new(err)))
        })
    }

    fn complete(&mut self) -> BoxFuture<'_, parquet::errors::Result<()>> {
        Box::pin(async {
            // TODO(encryption): retain the stored file size in data-file key metadata.
            self.0
                .close()
                .await
                .map(|_| ())
                .map_err(|err| parquet::errors::ParquetError::External(Box::new(err)))
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use anyhow::Result;
    use arrow_array::builder::{Float32Builder, Int32Builder, MapBuilder};
    use arrow_array::types::{Float32Type, Int64Type};
    use arrow_array::{
        Array, ArrayRef, BooleanArray, Decimal128Array, Float32Array, Float64Array, Int32Array,
        Int64Array, ListArray, MapArray, RecordBatch, StructArray,
    };
    use arrow_schema::{DataType, Field, Fields, SchemaRef as ArrowSchemaRef};
    use arrow_select::concat::concat_batches;
    use futures::TryStreamExt;
    use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::basic::{
        BrotliLevel, Compression, EdgeInterpolationAlgorithm, GzipLevel, LogicalType, ZstdLevel,
    };
    use parquet::file::statistics::ValueStatistics;
    use parquet::schema::types::ColumnPath;
    use parquet_geospatial::testing::wkb_point_xy;
    use tempfile::TempDir;
    use uuid::Uuid;

    use super::*;
    use crate::Runtime;
    use crate::arrow::{ArrowReaderBuilder, schema_to_arrow_schema};
    use crate::io::FileIO;
    use crate::scan::{FileScanTask, FileScanTaskStream};
    use crate::spec::decimal_utils::{decimal_mantissa, decimal_new, decimal_scale};
    use crate::spec::geospatial::EdgeInterpolationAlgorithm as IcebergEdgeInterpolationAlgorithm;
    use crate::spec::{PrimitiveLiteral, Struct, *};
    use crate::test_utils::make_encryption_manager;
    use crate::writer::base_writer::position_delete_writer::position_delete_schema;
    use crate::writer::file_writer::location_generator::{
        DefaultFileNameGenerator, DefaultLocationGenerator, FileNameGenerator, LocationGenerator,
    };
    use crate::writer::tests::check_parquet_data_file;

    fn schema_for_all_type() -> Schema {
        Schema::builder()
            .with_schema_id(1)
            .with_fields(vec![
                NestedField::optional(0, "boolean", Type::Primitive(PrimitiveType::Boolean)).into(),
                NestedField::optional(1, "int", Type::Primitive(PrimitiveType::Int)).into(),
                NestedField::optional(2, "long", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::optional(3, "float", Type::Primitive(PrimitiveType::Float)).into(),
                NestedField::optional(4, "double", Type::Primitive(PrimitiveType::Double)).into(),
                NestedField::optional(5, "string", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::optional(6, "binary", Type::Primitive(PrimitiveType::Binary)).into(),
                NestedField::optional(7, "date", Type::Primitive(PrimitiveType::Date)).into(),
                NestedField::optional(8, "time", Type::Primitive(PrimitiveType::Time)).into(),
                NestedField::optional(9, "timestamp", Type::Primitive(PrimitiveType::Timestamp))
                    .into(),
                NestedField::optional(
                    10,
                    "timestamptz",
                    Type::Primitive(PrimitiveType::Timestamptz),
                )
                .into(),
                NestedField::optional(
                    11,
                    "timestamp_ns",
                    Type::Primitive(PrimitiveType::TimestampNs),
                )
                .into(),
                NestedField::optional(
                    12,
                    "timestamptz_ns",
                    Type::Primitive(PrimitiveType::TimestamptzNs),
                )
                .into(),
                NestedField::optional(
                    13,
                    "decimal",
                    Type::Primitive(PrimitiveType::Decimal {
                        precision: 10,
                        scale: 5,
                    }),
                )
                .into(),
                NestedField::optional(14, "uuid", Type::Primitive(PrimitiveType::Uuid)).into(),
                NestedField::optional(15, "fixed", Type::Primitive(PrimitiveType::Fixed(10)))
                    .into(),
                // Parquet Statistics will use different representation for Decimal with precision 38 and scale 5,
                // so we need to add a new field for it.
                NestedField::optional(
                    16,
                    "decimal_38",
                    Type::Primitive(PrimitiveType::Decimal {
                        precision: 38,
                        scale: 5,
                    }),
                )
                .into(),
            ])
            .build()
            .unwrap()
    }

    fn nested_schema_for_test() -> Schema {
        // Int, Struct(Int,Int), String, List(Int), Struct(Struct(Int)), Map(String, List(Int))
        Schema::builder()
            .with_schema_id(1)
            .with_fields(vec![
                NestedField::required(0, "col0", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::required(
                    1,
                    "col1",
                    Type::Struct(StructType::new(vec![
                        NestedField::required(5, "col_1_5", Type::Primitive(PrimitiveType::Long))
                            .into(),
                        NestedField::required(6, "col_1_6", Type::Primitive(PrimitiveType::Long))
                            .into(),
                    ])),
                )
                .into(),
                NestedField::required(2, "col2", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::required(
                    3,
                    "col3",
                    Type::List(ListType::new(
                        NestedField::required(7, "element", Type::Primitive(PrimitiveType::Long))
                            .into(),
                    )),
                )
                .into(),
                NestedField::required(
                    4,
                    "col4",
                    Type::Struct(StructType::new(vec![
                        NestedField::required(
                            8,
                            "col_4_8",
                            Type::Struct(StructType::new(vec![
                                NestedField::required(
                                    9,
                                    "col_4_8_9",
                                    Type::Primitive(PrimitiveType::Long),
                                )
                                .into(),
                            ])),
                        )
                        .into(),
                    ])),
                )
                .into(),
                NestedField::required(
                    10,
                    "col5",
                    Type::Map(MapType::new(
                        NestedField::required(11, "key", Type::Primitive(PrimitiveType::String))
                            .into(),
                        NestedField::required(
                            12,
                            "value",
                            Type::List(ListType::new(
                                NestedField::required(
                                    13,
                                    "item",
                                    Type::Primitive(PrimitiveType::Long),
                                )
                                .into(),
                            )),
                        )
                        .into(),
                    )),
                )
                .into(),
            ])
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn test_index_by_parquet_path() {
        let expect = HashMap::from([
            leaf(&["col0"], 0, false),
            leaf(&["col1", "col_1_5"], 5, false),
            leaf(&["col1", "col_1_6"], 6, false),
            leaf(&["col2"], 2, false),
            leaf(&["col3", "list", "element"], 7, false),
            leaf(&["col4", "col_4_8", "col_4_8_9"], 9, false),
            leaf(&["col5", "key_value", "key"], 11, false),
            leaf(&["col5", "key_value", "value", "list", "item"], 13, false),
        ]);
        let mut visitor = IndexByParquetPathName::new();
        visit_schema(&nested_schema_for_test(), &mut visitor).unwrap();
        assert_eq!(visitor.leaves, expect);
    }

    /// An entry of [`IndexByParquetPathName`].
    fn leaf(path: &[&str], field_id: i32, size_only: bool) -> (Vec<String>, ParquetLeaf) {
        (
            path.iter().map(|name| name.to_string()).collect(),
            ParquetLeaf {
                field_id,
                size_only,
            },
        )
    }

    #[test]
    fn test_index_by_parquet_path_variant() {
        // Both leaves of a variant group map to the id of the variant field, at the top level
        // and inside a struct, a list and a map.
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "v", Type::Variant(VariantType)).into(),
                NestedField::optional(
                    2,
                    "s",
                    Type::Struct(StructType::new(vec![
                        NestedField::required(3, "sv", Type::Variant(VariantType)).into(),
                    ])),
                )
                .into(),
                NestedField::optional(
                    4,
                    "l",
                    Type::List(ListType::new(
                        NestedField::list_element(5, Type::Variant(VariantType), true).into(),
                    )),
                )
                .into(),
                NestedField::optional(
                    6,
                    "m",
                    Type::Map(MapType::new(
                        NestedField::map_key_element(7, Type::Primitive(PrimitiveType::String))
                            .into(),
                        NestedField::map_value_element(8, Type::Variant(VariantType), true).into(),
                    )),
                )
                .into(),
            ])
            .build()
            .unwrap();
        let mut visitor = IndexByParquetPathName::new();
        visit_schema(&schema, &mut visitor).unwrap();
        let expect = HashMap::from([
            leaf(&["v", "metadata"], 1, false),
            leaf(&["v", "value"], 1, true),
            leaf(&["s", "sv", "metadata"], 3, false),
            leaf(&["s", "sv", "value"], 3, true),
            leaf(&["l", "list", "element", "metadata"], 5, false),
            leaf(&["l", "list", "element", "value"], 5, true),
            leaf(&["m", "key_value", "key"], 7, false),
            leaf(&["m", "key_value", "value", "metadata"], 8, false),
            leaf(&["m", "key_value", "value", "value"], 8, true),
        ]);
        assert_eq!(visitor.leaves, expect);
    }

    /// A column named `v.value` is not the `value` leaf of the variant `v`.
    #[test]
    fn test_index_by_parquet_path_variant_and_dotted_name() {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "v", Type::Variant(VariantType)).into(),
                NestedField::required(2, "v.value", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()
            .unwrap();
        let mut visitor = IndexByParquetPathName::new();
        visit_schema(&schema, &mut visitor).unwrap();
        let expect = HashMap::from([
            leaf(&["v", "metadata"], 1, false),
            leaf(&["v", "value"], 1, true),
            leaf(&["v.value"], 2, false),
        ]);
        assert_eq!(visitor.leaves, expect);
    }

    /// For a schema without variants, the Parquet schema that the writer builds for variants
    /// is the schema of the Arrow writer.
    #[test]
    fn test_variant_parquet_schema_keeps_other_groups() {
        let arrow_schema: ArrowSchemaRef =
            Arc::new(schema_to_arrow_schema(&nested_schema_for_test()).unwrap());
        let props = WriterProperties::builder().build();
        let expect = ArrowSchemaConverter::new()
            .with_coerce_types(props.coerce_types())
            .convert(&arrow_schema)
            .unwrap();
        let schema = variant_parquet_schema(&arrow_schema, &props).unwrap();
        assert_eq!(schema.root_schema(), expect.root_schema());
    }

    /// Makes one variant from each JSON row in the Arrow layout of the Iceberg table type.
    /// `None` makes a null row.
    fn variants_from_json(rows: &[Option<&str>]) -> ArrayRef {
        let json = Arc::new(arrow_array::StringArray::from(rows.to_vec())) as ArrayRef;
        let variants = ArrayRef::from(parquet_variant_compute::json_to_variant(&json).unwrap());
        let table_type = crate::arrow::type_to_arrow_type(&Type::Variant(VariantType)).unwrap();
        arrow_cast::cast(&variants, &table_type).unwrap()
    }

    /// A schema with a variant at the top level (`v`) and inside a struct (`s`), a list (`l`)
    /// and a map (`m`), and a batch of six rows for it.
    fn variant_test_data() -> Result<(SchemaRef, RecordBatch)> {
        use arrow_array::StringArray;
        use arrow_buffer::{NullBuffer, OffsetBuffer};

        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                    NestedField::optional(2, "v", Type::Variant(VariantType)).into(),
                    NestedField::optional(
                        3,
                        "s",
                        Type::Struct(StructType::new(vec![
                            NestedField::required(4, "sv", Type::Variant(VariantType)).into(),
                        ])),
                    )
                    .into(),
                    NestedField::optional(
                        5,
                        "l",
                        Type::List(ListType::new(
                            NestedField::list_element(6, Type::Variant(VariantType), false).into(),
                        )),
                    )
                    .into(),
                    NestedField::optional(
                        7,
                        "m",
                        Type::Map(MapType::new(
                            NestedField::map_key_element(8, Type::Primitive(PrimitiveType::String))
                                .into(),
                            NestedField::map_value_element(9, Type::Variant(VariantType), false)
                                .into(),
                        )),
                    )
                    .into(),
                ])
                .build()?,
        );
        let arrow_schema = Arc::new(schema_to_arrow_schema(&schema)?);
        let rows = [
            Some(r#"{"a":1,"b":"x"}"#),
            Some("[1,2,3]"),
            None,
            Some("null"),
            Some(r#""text""#),
            Some("-123456789012"),
        ];
        let v = variants_from_json(&rows);
        let sv = variants_from_json(&[
            Some("1"),
            Some("2"),
            Some("3"),
            Some("4"),
            Some("5"),
            Some("6"),
        ]);
        let DataType::Struct(s_fields) = arrow_schema.field(2).data_type() else {
            unreachable!()
        };
        let s = Arc::new(StructArray::new(s_fields.clone(), vec![sv], None)) as ArrayRef;
        // `l`: [[10, 11], [], null, [12], [null], ["x"]]; 5 elements, one of them null.
        let DataType::List(l_element) = arrow_schema.field(3).data_type() else {
            unreachable!()
        };
        let l_values =
            variants_from_json(&[Some("10"), Some("11"), Some("12"), None, Some(r#""x""#)]);
        let l = Arc::new(ListArray::new(
            l_element.clone(),
            OffsetBuffer::new(vec![0, 2, 2, 2, 3, 4, 5].into()),
            l_values,
            Some(NullBuffer::from(vec![true, true, false, true, true, true])),
        )) as ArrayRef;
        // `m`: {"k0": 20, "k1": 21}, {}, {"k2": null}, {"k3": "y"}, null, {}; 4 entries.
        let DataType::Map(m_entries, _) = arrow_schema.field(4).data_type() else {
            unreachable!()
        };
        let DataType::Struct(m_entry_fields) = m_entries.data_type() else {
            unreachable!()
        };
        let m_keys = Arc::new(StringArray::from(vec!["k0", "k1", "k2", "k3"])) as ArrayRef;
        let m_values = variants_from_json(&[Some("20"), Some("21"), None, Some(r#""y""#)]);
        let m = Arc::new(MapArray::new(
            m_entries.clone(),
            OffsetBuffer::new(vec![0, 2, 2, 3, 4, 4, 4].into()),
            StructArray::new(m_entry_fields.clone(), vec![m_keys, m_values], None),
            Some(NullBuffer::from(vec![true, true, true, true, false, true])),
            false,
        )) as ArrayRef;
        let batch = RecordBatch::try_new(arrow_schema, vec![
            Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5, 6])),
            v,
            s,
            l,
            m,
        ])?;
        Ok((schema, batch))
    }

    struct VariantTestFile {
        _temp_dir: TempDir,
        file_io: FileIO,
        data_file: DataFile,
    }

    /// Writes `batches` to one Parquet file with row groups of four rows.
    async fn write_variant_test_file(
        schema: SchemaRef,
        batches: &[RecordBatch],
    ) -> crate::Result<VariantTestFile> {
        let temp_dir = TempDir::new().unwrap();
        let file_io = FileIO::new_with_fs();
        let output = file_io.new_output(temp_dir.path().join("v.parquet").to_str().unwrap())?;
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(4))
            .build();
        let mut writer = ParquetWriterBuilder::new(props, schema)
            .build(output)
            .await?;
        for batch in batches {
            writer.write(batch).await?;
        }
        let data_file = writer
            .close()
            .await?
            .into_iter()
            .next()
            .unwrap()
            .content(DataContentType::Data)
            .partition(Struct::empty())
            .partition_spec_id(0)
            .build()
            .unwrap();
        Ok(VariantTestFile {
            _temp_dir: temp_dir,
            file_io,
            data_file,
        })
    }

    /// Reads every column of `file` through the Iceberg reader.
    async fn read_variant_test_file(file: &VariantTestFile, schema: SchemaRef) -> RecordBatch {
        let field_ids = schema.as_struct().fields().iter().map(|f| f.id).collect();
        let task = FileScanTask::builder()
            .with_file_size_in_bytes(file.data_file.file_size_in_bytes())
            .with_start(0)
            .with_length(0)
            .with_data_file_path(file.data_file.file_path.clone())
            .with_data_file_format(DataFileFormat::Parquet)
            .with_schema(schema)
            .with_project_field_ids(field_ids)
            .with_case_sensitive(false)
            .build()
            .unwrap();
        let tasks = Box::pin(futures::stream::iter(vec![Ok(task)])) as FileScanTaskStream;
        let reader = ArrowReaderBuilder::new(file.file_io.clone(), Runtime::current()).build();
        let batches: Vec<RecordBatch> = reader
            .read(tasks)
            .unwrap()
            .stream()
            .try_collect()
            .await
            .unwrap();
        concat_batches(batches[0].schema_ref(), &batches).unwrap()
    }

    /// `data_type` with the children of every variant in the order `value`, `metadata`.
    fn value_first(data_type: &DataType) -> DataType {
        let nested = |f: &FieldRef| {
            Arc::new(
                f.as_ref()
                    .clone()
                    .with_data_type(value_first(f.data_type())),
            )
        };
        match data_type {
            DataType::Struct(fields)
                if fields.len() == 2
                    && fields[0].name() == "metadata"
                    && fields[1].name() == "value" =>
            {
                DataType::Struct(vec![fields[1].clone(), fields[0].clone()].into())
            }
            DataType::Struct(fields) => DataType::Struct(fields.iter().map(nested).collect()),
            DataType::List(element) => DataType::List(nested(element)),
            DataType::Map(entries, sorted) => DataType::Map(nested(entries), *sorted),
            other => other.clone(),
        }
    }

    /// Writes unshredded variant columns at the top level and inside a struct, a list and a
    /// map, checks the Parquet schema and the data file metrics, and reads the rows back
    /// through the Iceberg reader.
    #[tokio::test]
    async fn test_parquet_writer_variant_roundtrip() -> Result<()> {
        use parquet::basic::{Repetition, Type as PhysicalType};

        let (schema, batch) = variant_test_data()?;
        let file = write_variant_test_file(schema.clone(), std::slice::from_ref(&batch)).await?;
        let VariantTestFile {
            file_io, data_file, ..
        } = &file;

        // Metrics: the counts of a variant come from its `metadata` leaf and it has no bounds.
        // Under a list or a map, the counts are those of any Parquet leaf: an empty or null
        // container adds one value and one null, as the `m` keys (id 8) show.
        assert_eq!(data_file.record_count(), 6);
        assert_eq!(
            *data_file.value_counts(),
            HashMap::from([(1, 6), (2, 6), (4, 6), (6, 7), (8, 7), (9, 7)])
        );
        assert_eq!(
            *data_file.null_value_counts(),
            HashMap::from([(1, 0), (2, 1), (4, 0), (6, 3), (8, 3), (9, 4)])
        );
        assert_eq!(
            *data_file.lower_bounds(),
            HashMap::from([(1, Datum::int(1)), (8, Datum::string("k0"))])
        );
        assert_eq!(
            *data_file.upper_bounds(),
            HashMap::from([(1, Datum::int(6)), (8, Datum::string("k3"))])
        );

        // Parquet schema: every variant group carries the `VARIANT` logical type, version 1, and
        // the field id of the Iceberg field; its leaves are binary and have no field id. The
        // column size of a variant is the size of both leaves.
        let input = file_io.new_input(data_file.file_path())?;
        let mut parquet_reader =
            ArrowFileReader::new(input.metadata().await?, input.reader().await?);
        let metadata = parquet_reader.get_metadata(None).await?;
        assert_eq!(metadata.num_row_groups(), 2);
        let root = metadata.file_metadata().schema_descr().root_schema();
        let top = root.get_fields();
        let variant_groups = [
            (top[1].clone(), 2, "v"),
            (top[2].get_fields()[0].clone(), 4, "s.sv"),
            (
                top[3].get_fields()[0].get_fields()[0].clone(),
                6,
                "l.list.element",
            ),
            (
                top[4].get_fields()[0].get_fields()[1].clone(),
                9,
                "m.key_value.value",
            ),
        ];
        for (group, field_id, path) in variant_groups {
            let info = group.get_basic_info();
            assert_eq!(info.id(), field_id, "{path}");
            assert_eq!(
                info.logical_type_ref(),
                Some(&LogicalType::variant(Some(1))),
                "{path}"
            );
            let leaves: HashMap<_, _> = group
                .get_fields()
                .iter()
                .map(|leaf| {
                    let info = leaf.get_basic_info();
                    (
                        leaf.name(),
                        (leaf.get_physical_type(), info.repetition(), info.has_id()),
                    )
                })
                .collect();
            let required_binary = (PhysicalType::BYTE_ARRAY, Repetition::REQUIRED, false);
            assert_eq!(
                leaves,
                HashMap::from([("metadata", required_binary), ("value", required_binary)]),
                "{path}"
            );
            let leaf_sizes: u64 = metadata
                .row_groups()
                .iter()
                .flat_map(|row_group| row_group.columns())
                .filter(|column| {
                    let leaf_path = column.column_descr().path().string();
                    leaf_path == format!("{path}.metadata") || leaf_path == format!("{path}.value")
                })
                .map(|column| column.compressed_size() as u64)
                .sum();
            assert!(leaf_sizes > 0, "{path}");
            assert_eq!(data_file.column_sizes()[&field_id], leaf_sizes, "{path}");
        }

        // Read back through the Iceberg reader.
        assert_eq!(read_variant_test_file(&file, schema).await, batch);
        Ok(())
    }

    /// Arrow lets the children of a variant come in any order. The writer matches them to the
    /// Parquet leaves by name, at every level.
    #[tokio::test]
    async fn test_parquet_writer_variant_children_in_any_order() -> Result<()> {
        let (schema, batch) = variant_test_data()?;
        let columns = batch
            .columns()
            .iter()
            .map(|column| arrow_cast::cast(column, &value_first(column.data_type())))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let fields = batch
            .schema()
            .fields()
            .iter()
            .zip(&columns)
            .map(|(field, column)| with_type(field, column.data_type()))
            .collect::<Fields>();
        let input = RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(fields)), columns)?;
        for column in 1..5 {
            assert_ne!(
                input.column(column).data_type(),
                batch.column(column).data_type()
            );
        }

        // The same file can get batches of both layouts.
        let file = write_variant_test_file(schema.clone(), &[input, batch.clone()]).await?;
        let expect = concat_batches(&batch.schema(), [&batch, &batch])?;
        assert_eq!(read_variant_test_file(&file, schema).await, expect);
        Ok(())
    }

    /// An unshredded variant has a `value` in every non-null row, and no other fields.
    #[tokio::test]
    async fn test_parquet_writer_variant_rejects_other_storage() -> Result<()> {
        use arrow_array::{BinaryArray, Int64Array};

        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::optional(1, "v", Type::Variant(VariantType)).into(),
                ])
                .build()?,
        );
        let metadata = || Arc::new(BinaryArray::from(vec![b"\x01\x00\x00".as_ref()])) as ArrayRef;
        let batch_of = |fields: Vec<Field>, columns: Vec<ArrayRef>| {
            let v = StructArray::new(Fields::from(fields), columns, None);
            let field = Field::new("v", v.data_type().clone(), true).with_metadata(HashMap::from(
                [(PARQUET_FIELD_ID_META_KEY.to_string(), "1".to_string())],
            ));
            RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(vec![field])), vec![
                Arc::new(v) as ArrayRef,
            ])
            .unwrap()
        };

        // A row that is not null and has no `value`.
        let no_value = batch_of(
            vec![
                Field::new("metadata", DataType::Binary, false),
                Field::new("value", DataType::Binary, true),
            ],
            vec![metadata(), Arc::new(BinaryArray::from(vec![None::<&[u8]>]))],
        );
        let err = write_variant_test_file(schema.clone(), &[no_value])
            .await
            .err()
            .unwrap();
        assert!(
            format!("{err:?}").contains("required field 'value'"),
            "{err:?}"
        );

        // A shredded variant.
        let shredded = batch_of(
            vec![
                Field::new("metadata", DataType::Binary, false),
                Field::new("value", DataType::Binary, true),
                Field::new("typed_value", DataType::Int64, true),
            ],
            vec![
                metadata(),
                Arc::new(BinaryArray::from(vec![None::<&[u8]>])),
                Arc::new(Int64Array::from(vec![5])),
            ],
        );
        let err = write_variant_test_file(schema.clone(), &[shredded])
            .await
            .err()
            .unwrap();
        assert_eq!(
            (err.kind(), err.message()),
            (
                ErrorKind::FeatureUnsupported,
                "Writing shredded variant column `v` is not supported yet"
            )
        );

        // A struct that is not a variant.
        let other = batch_of(
            vec![
                Field::new("metadata", DataType::Binary, false),
                Field::new("data", DataType::Binary, true),
            ],
            vec![metadata(), metadata()],
        );
        let err = write_variant_test_file(schema, &[other])
            .await
            .err()
            .unwrap();
        assert_eq!(
            (err.kind(), err.message()),
            (
                ErrorKind::DataInvalid,
                "Variant column `v` must have the fields `metadata` and `value` only"
            )
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_parquet_writer() -> Result<()> {
        let temp_dir = TempDir::new().unwrap();
        let file_io = FileIO::new_with_fs();
        let location_gen = DefaultLocationGenerator::with_data_location(
            temp_dir.path().to_str().unwrap().to_string(),
        );
        let file_name_gen =
            DefaultFileNameGenerator::new("test".to_string(), None, DataFileFormat::Parquet);

        // prepare data
        let schema = {
            let fields =
                vec![
                    Field::new("col", DataType::Int64, true).with_metadata(HashMap::from([(
                        PARQUET_FIELD_ID_META_KEY.to_string(),
                        "0".to_string(),
                    )])),
                ];
            Arc::new(arrow_schema::Schema::new(fields))
        };
        let col = Arc::new(Int64Array::from_iter_values(0..1024)) as ArrayRef;
        let null_col = Arc::new(Int64Array::new_null(1024)) as ArrayRef;
        let to_write = RecordBatch::try_new(schema.clone(), vec![col]).unwrap();
        let to_write_null = RecordBatch::try_new(schema.clone(), vec![null_col]).unwrap();

        let output_file = file_io.new_output(
            location_gen.generate_location(None, &file_name_gen.generate_file_name()),
        )?;

        // write data
        let mut pw = ParquetWriterBuilder::new(
            WriterProperties::builder()
                .set_max_row_group_row_count(Some(128))
                .build(),
            Arc::new(to_write.schema().as_ref().try_into().unwrap()),
        )
        .build(output_file)
        .await?;
        pw.write(&to_write).await?;
        pw.write(&to_write_null).await?;
        let res = pw.close().await?;
        assert_eq!(res.len(), 1);
        let data_file = res
            .into_iter()
            .next()
            .unwrap()
            // Put dummy field for build successfully.
            .content(DataContentType::Data)
            .partition(Struct::empty())
            .partition_spec_id(0)
            .build()
            .unwrap();

        // check data file
        assert_eq!(data_file.record_count(), 2048);
        assert_eq!(*data_file.value_counts(), HashMap::from([(0, 2048)]));
        assert_eq!(
            *data_file.lower_bounds(),
            HashMap::from([(0, Datum::long(0))])
        );
        assert_eq!(
            *data_file.upper_bounds(),
            HashMap::from([(0, Datum::long(1023))])
        );
        assert_eq!(*data_file.null_value_counts(), HashMap::from([(0, 1024)]));

        // check the written file
        let expect_batch = concat_batches(&schema, vec![&to_write, &to_write_null]).unwrap();
        check_parquet_data_file(&file_io, &data_file, &expect_batch).await;

        Ok(())
    }

    #[tokio::test]
    async fn test_parquet_writer_honors_metrics_modes() -> Result<()> {
        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                    NestedField::optional(2, "data", Type::Primitive(PrimitiveType::Float)).into(),
                    NestedField::optional(3, "name", Type::Primitive(PrimitiveType::String)).into(),
                ])
                .build()
                .unwrap(),
        );
        let arrow_schema: ArrowSchemaRef = Arc::new(schema.as_ref().try_into().unwrap());
        let to_write = RecordBatch::try_new(arrow_schema, vec![
            Arc::new(Int64Array::from_iter_values(0..4)) as ArrayRef,
            Arc::new(Float32Array::from(vec![
                Some(1.0),
                Some(f32::NAN),
                None,
                Some(2.0),
            ])) as ArrayRef,
            Arc::new(arrow_array::StringArray::from(vec!["a", "b", "c", "d"])) as ArrayRef,
        ])
        .unwrap();

        // Each case is the table properties and the field ids that keep counts and bounds.
        type Case = (Vec<(&'static str, &'static str)>, Vec<i32>, Vec<i32>);
        let cases: Vec<Case> = vec![
            (vec![], vec![1, 2, 3], vec![1, 2, 3]),
            (
                vec![("write.metadata.metrics.default", "none")],
                vec![],
                vec![],
            ),
            (
                vec![("write.metadata.metrics.default", "counts")],
                vec![1, 2, 3],
                vec![],
            ),
            (
                vec![
                    ("write.metadata.metrics.default", "none"),
                    ("write.metadata.metrics.column.id", "full"),
                    ("write.metadata.metrics.column.data", "counts"),
                ],
                vec![1, 2],
                vec![1],
            ),
            (
                vec![
                    ("write.metadata.metrics.default", "counts"),
                    ("write.metadata.metrics.column.data", "none"),
                ],
                vec![1, 3],
                vec![],
            ),
            (
                vec![
                    ("write.metadata.metrics.default", "truncate(16)"),
                    ("write.metadata.metrics.column.name", "none"),
                ],
                vec![1, 2],
                vec![1, 2],
            ),
            // Invalid modes are ignored like in Java's `MetricsConfig`: an invalid default
            // stays `full` and a column with an invalid mode keeps the default mode.
            (
                vec![("write.metadata.metrics.default", "everything")],
                vec![1, 2, 3],
                vec![1, 2, 3],
            ),
            (
                vec![
                    ("write.metadata.metrics.default", "counts"),
                    ("write.metadata.metrics.column.id", "everything"),
                ],
                vec![1, 2, 3],
                vec![],
            ),
        ];

        for (properties, counted, bounded) in cases {
            let raw_properties: HashMap<String, String> = properties
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect();
            let temp_dir = TempDir::new().unwrap();
            let file_io = FileIO::new_with_fs();
            let location_gen = DefaultLocationGenerator::with_data_location(
                temp_dir.path().to_str().unwrap().to_string(),
            );
            let file_name_gen =
                DefaultFileNameGenerator::new("test".to_string(), None, DataFileFormat::Parquet);
            let output_file = file_io.new_output(
                location_gen.generate_location(None, &file_name_gen.generate_file_name()),
            )?;

            let mut pw = ParquetWriterBuilder::from_table_properties(
                &TableProperties::new(&raw_properties),
                schema.clone(),
            )?
            .build(output_file)
            .await?;
            pw.write(&to_write).await?;
            let expected_nan_counts = if counted.contains(&2) {
                HashMap::from([(2, 1)])
            } else {
                HashMap::new()
            };
            assert_eq!(
                pw.nan_value_count_visitor.nan_value_counts, expected_nan_counts,
                "{properties:?}"
            );
            let data_file = pw
                .close()
                .await?
                .into_iter()
                .next()
                .unwrap()
                .content(DataContentType::Data)
                .partition(Struct::empty())
                .partition_spec_id(0)
                .build()
                .unwrap();

            let keys = |ids: Vec<&i32>| {
                let mut ids: Vec<i32> = ids.into_iter().copied().collect();
                ids.sort_unstable();
                ids
            };
            assert_eq!(data_file.record_count(), 4, "{properties:?}");
            assert_eq!(
                keys(data_file.column_sizes().keys().collect()),
                counted,
                "{properties:?}"
            );
            assert_eq!(
                keys(data_file.value_counts().keys().collect()),
                counted,
                "{properties:?}"
            );
            assert_eq!(
                keys(data_file.null_value_counts().keys().collect()),
                counted,
                "{properties:?}"
            );
            assert_eq!(
                keys(data_file.lower_bounds().keys().collect()),
                bounded,
                "{properties:?}"
            );
            assert_eq!(
                keys(data_file.upper_bounds().keys().collect()),
                bounded,
                "{properties:?}"
            );
            assert_eq!(
                data_file.nan_value_counts(),
                &expected_nan_counts,
                "{properties:?}"
            );
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_parquet_writer_encrypted_roundtrip() -> Result<()> {
        let temp_dir = TempDir::new().unwrap();
        let file_io = FileIO::new_with_fs();
        let location_gen = DefaultLocationGenerator::with_data_location(
            temp_dir.path().to_str().unwrap().to_string(),
        );
        let file_name_gen =
            DefaultFileNameGenerator::new("test".to_string(), None, DataFileFormat::Parquet);

        let arrow_schema = Arc::new(arrow_schema::Schema::new(vec![
            Field::new("id", DataType::Int32, false).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                "1".to_string(),
            )])),
        ]));
        let iceberg_schema: SchemaRef = Arc::new(arrow_schema.as_ref().try_into().unwrap());
        let batch = RecordBatch::try_new(arrow_schema, vec![Arc::new(Int32Array::from(vec![
            10, 20, 30,
        ])) as ArrayRef])
        .unwrap();

        let output_file = file_io.new_output(
            location_gen.generate_location(None, &file_name_gen.generate_file_name()),
        )?;
        let raw_properties = HashMap::from([(
            TableProperties::PROPERTY_ENCRYPTION_KEY_ID.to_string(),
            "test-key".to_string(),
        )]);
        let table_properties = TableProperties::new(&raw_properties);
        let mut parquet_writer =
            ParquetWriterBuilder::from_table_properties(&table_properties, iceberg_schema.clone())?
                .with_encryption_manager(make_encryption_manager("test-key"))
                .build(output_file)
                .await?;
        parquet_writer.write(&batch).await?;
        let data_file = parquet_writer
            .close()
            .await?
            .into_iter()
            .next()
            .unwrap()
            .content(DataContentType::Data)
            .partition(Struct::empty())
            .partition_spec_id(0)
            .build()
            .unwrap();

        let raw = file_io
            .new_input(data_file.file_path.clone())?
            .read()
            .await?;
        assert!(
            ParquetRecordBatchReaderBuilder::try_new(raw).is_err(),
            "an encrypted parquet file must not be readable without decryption"
        );

        let reader = ArrowReaderBuilder::new(file_io, Runtime::current()).build();
        let task = FileScanTask::builder()
            .with_file_size_in_bytes(data_file.file_size_in_bytes())
            .with_start(0)
            .with_length(0)
            .with_data_file_path(data_file.file_path.clone())
            .with_data_file_format(DataFileFormat::Parquet)
            .with_schema(iceberg_schema)
            .with_project_field_ids(vec![1])
            .with_case_sensitive(false)
            .with_key_metadata(data_file.key_metadata().map(Box::from))
            .build()
            .unwrap();
        let tasks = Box::pin(futures::stream::iter(vec![Ok(task)])) as FileScanTaskStream;
        let batches: Vec<RecordBatch> = reader
            .read(tasks)
            .unwrap()
            .stream()
            .try_collect()
            .await
            .unwrap();

        assert_eq!(batches.len(), 1);
        let ids = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(ids.values(), &[10, 20, 30]);

        Ok(())
    }

    #[tokio::test]
    async fn test_parquet_writer_with_complex_schema() -> Result<()> {
        let temp_dir = TempDir::new().unwrap();
        let file_io = FileIO::new_with_fs();
        let location_gen = DefaultLocationGenerator::with_data_location(
            temp_dir.path().to_str().unwrap().to_string(),
        );
        let file_name_gen =
            DefaultFileNameGenerator::new("test".to_string(), None, DataFileFormat::Parquet);

        // prepare data
        let schema = nested_schema_for_test();
        let arrow_schema: ArrowSchemaRef = Arc::new((&schema).try_into().unwrap());
        let col0 = Arc::new(Int64Array::from_iter_values(0..1024)) as ArrayRef;
        let col1 = Arc::new(StructArray::new(
            {
                if let DataType::Struct(fields) = arrow_schema.field(1).data_type() {
                    fields.clone()
                } else {
                    unreachable!()
                }
            },
            vec![
                Arc::new(Int64Array::from_iter_values(0..1024)),
                Arc::new(Int64Array::from_iter_values(0..1024)),
            ],
            None,
        ));
        let col2 = Arc::new(arrow_array::StringArray::from_iter_values(
            (0..1024).map(|n| n.to_string()),
        )) as ArrayRef;
        let col3 = Arc::new({
            let list_parts = ListArray::from_iter_primitive::<Int64Type, _, _>(
                (0..1024).map(|n| Some(vec![Some(n)])),
            )
            .into_parts();
            ListArray::new(
                {
                    if let DataType::List(field) = arrow_schema.field(3).data_type() {
                        field.clone()
                    } else {
                        unreachable!()
                    }
                },
                list_parts.1,
                list_parts.2,
                list_parts.3,
            )
        }) as ArrayRef;
        let col4 = Arc::new(StructArray::new(
            {
                if let DataType::Struct(fields) = arrow_schema.field(4).data_type() {
                    fields.clone()
                } else {
                    unreachable!()
                }
            },
            vec![Arc::new(StructArray::new(
                {
                    if let DataType::Struct(fields) = arrow_schema.field(4).data_type() {
                        if let DataType::Struct(fields) = fields[0].data_type() {
                            fields.clone()
                        } else {
                            unreachable!()
                        }
                    } else {
                        unreachable!()
                    }
                },
                vec![Arc::new(Int64Array::from_iter_values(0..1024))],
                None,
            ))],
            None,
        ));
        let col5 = Arc::new({
            let mut map_array_builder = MapBuilder::new(
                None,
                arrow_array::builder::StringBuilder::new(),
                arrow_array::builder::ListBuilder::new(arrow_array::builder::PrimitiveBuilder::<
                    Int64Type,
                >::new()),
            );
            for i in 0..1024 {
                map_array_builder.keys().append_value(i.to_string());
                map_array_builder
                    .values()
                    .append_value(vec![Some(i as i64); i + 1]);
                map_array_builder.append(true)?;
            }
            let (_, offset_buffer, struct_array, null_buffer, ordered) =
                map_array_builder.finish().into_parts();
            let struct_array = {
                let (_, mut arrays, nulls) = struct_array.into_parts();
                let list_array = {
                    let list_array = arrays[1]
                        .as_any()
                        .downcast_ref::<ListArray>()
                        .unwrap()
                        .clone();
                    let (_, offsets, array, nulls) = list_array.into_parts();
                    let list_field = {
                        if let DataType::Map(map_field, _) = arrow_schema.field(5).data_type() {
                            if let DataType::Struct(fields) = map_field.data_type() {
                                if let DataType::List(list_field) = fields[1].data_type() {
                                    list_field.clone()
                                } else {
                                    unreachable!()
                                }
                            } else {
                                unreachable!()
                            }
                        } else {
                            unreachable!()
                        }
                    };
                    ListArray::new(list_field, offsets, array, nulls)
                };
                arrays[1] = Arc::new(list_array) as ArrayRef;
                StructArray::new(
                    {
                        if let DataType::Map(map_field, _) = arrow_schema.field(5).data_type() {
                            if let DataType::Struct(fields) = map_field.data_type() {
                                fields.clone()
                            } else {
                                unreachable!()
                            }
                        } else {
                            unreachable!()
                        }
                    },
                    arrays,
                    nulls,
                )
            };
            MapArray::new(
                {
                    if let DataType::Map(map_field, _) = arrow_schema.field(5).data_type() {
                        map_field.clone()
                    } else {
                        unreachable!()
                    }
                },
                offset_buffer,
                struct_array,
                null_buffer,
                ordered,
            )
        }) as ArrayRef;
        let to_write = RecordBatch::try_new(arrow_schema.clone(), vec![
            col0, col1, col2, col3, col4, col5,
        ])
        .unwrap();
        let output_file = file_io.new_output(
            location_gen.generate_location(None, &file_name_gen.generate_file_name()),
        )?;

        // write data
        let mut pw =
            ParquetWriterBuilder::new(WriterProperties::builder().build(), Arc::new(schema))
                .build(output_file)
                .await?;
        pw.write(&to_write).await?;
        let res = pw.close().await?;
        assert_eq!(res.len(), 1);
        let data_file = res
            .into_iter()
            .next()
            .unwrap()
            // Put dummy field for build successfully.
            .content(DataContentType::Data)
            .partition(Struct::empty())
            .partition_spec_id(0)
            .build()
            .unwrap();

        // check data file
        assert_eq!(data_file.record_count(), 1024);
        assert_eq!(
            *data_file.value_counts(),
            HashMap::from([
                (0, 1024),
                (5, 1024),
                (6, 1024),
                (2, 1024),
                (7, 1024),
                (9, 1024),
                (11, 1024),
                (13, (1..1025).sum()),
            ])
        );
        assert_eq!(
            *data_file.lower_bounds(),
            HashMap::from([
                (0, Datum::long(0)),
                (5, Datum::long(0)),
                (6, Datum::long(0)),
                (2, Datum::string("0")),
                (7, Datum::long(0)),
                (9, Datum::long(0)),
                (11, Datum::string("0")),
                (13, Datum::long(0))
            ])
        );
        assert_eq!(
            *data_file.upper_bounds(),
            HashMap::from([
                (0, Datum::long(1023)),
                (5, Datum::long(1023)),
                (6, Datum::long(1023)),
                (2, Datum::string("999")),
                (7, Datum::long(1023)),
                (9, Datum::long(1023)),
                (11, Datum::string("999")),
                (13, Datum::long(1023))
            ])
        );

        // check the written file
        check_parquet_data_file(&file_io, &data_file, &to_write).await;

        Ok(())
    }

    #[tokio::test]
    async fn test_all_type_for_write() -> Result<()> {
        let temp_dir = TempDir::new().unwrap();
        let file_io = FileIO::new_with_fs();
        let location_gen = DefaultLocationGenerator::with_data_location(
            temp_dir.path().to_str().unwrap().to_string(),
        );
        let file_name_gen =
            DefaultFileNameGenerator::new("test".to_string(), None, DataFileFormat::Parquet);

        // prepare data
        // generate iceberg schema for all type
        let schema = schema_for_all_type();
        let arrow_schema: ArrowSchemaRef = Arc::new((&schema).try_into().unwrap());
        let col0 = Arc::new(BooleanArray::from(vec![
            Some(true),
            Some(false),
            None,
            Some(true),
        ])) as ArrayRef;
        let col1 = Arc::new(Int32Array::from(vec![Some(1), Some(2), None, Some(4)])) as ArrayRef;
        let col2 = Arc::new(Int64Array::from(vec![Some(1), Some(2), None, Some(4)])) as ArrayRef;
        let col3 = Arc::new(Float32Array::from(vec![
            Some(0.5),
            Some(2.0),
            None,
            Some(3.5),
        ])) as ArrayRef;
        let col4 = Arc::new(Float64Array::from(vec![
            Some(0.5),
            Some(2.0),
            None,
            Some(3.5),
        ])) as ArrayRef;
        let col5 = Arc::new(arrow_array::StringArray::from(vec![
            Some("a"),
            Some("b"),
            None,
            Some("d"),
        ])) as ArrayRef;
        let col6 = Arc::new(arrow_array::BinaryArray::from_opt_vec(vec![
            Some(b"one"),
            None,
            Some(b""),
            Some(b"zzzz"),
        ])) as ArrayRef;
        let col7 = Arc::new(arrow_array::Date32Array::from(vec![
            Some(0),
            Some(1),
            None,
            Some(3),
        ])) as ArrayRef;
        let col8 = Arc::new(arrow_array::Time64MicrosecondArray::from(vec![
            Some(0),
            Some(1),
            None,
            Some(3),
        ])) as ArrayRef;
        let col9 = Arc::new(arrow_array::TimestampMicrosecondArray::from(vec![
            Some(0),
            Some(1),
            None,
            Some(3),
        ])) as ArrayRef;
        let col10 = Arc::new(
            arrow_array::TimestampMicrosecondArray::from(vec![Some(0), Some(1), None, Some(3)])
                .with_timezone_utc(),
        ) as ArrayRef;
        let col11 = Arc::new(arrow_array::TimestampNanosecondArray::from(vec![
            Some(0),
            Some(1),
            None,
            Some(3),
        ])) as ArrayRef;
        let col12 = Arc::new(
            arrow_array::TimestampNanosecondArray::from(vec![Some(0), Some(1), None, Some(3)])
                .with_timezone_utc(),
        ) as ArrayRef;
        let col13 = Arc::new(
            Decimal128Array::from(vec![Some(1), Some(2), None, Some(100)])
                .with_precision_and_scale(10, 5)
                .unwrap(),
        ) as ArrayRef;
        let col14 = Arc::new(
            arrow_array::FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                vec![
                    Some(Uuid::from_u128(0).as_bytes().to_vec()),
                    Some(Uuid::from_u128(1).as_bytes().to_vec()),
                    None,
                    Some(Uuid::from_u128(3).as_bytes().to_vec()),
                ]
                .into_iter(),
                16,
            )
            .unwrap(),
        ) as ArrayRef;
        let col15 = Arc::new(
            arrow_array::FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                vec![
                    Some(vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10]),
                    Some(vec![11, 12, 13, 14, 15, 16, 17, 18, 19, 20]),
                    None,
                    Some(vec![21, 22, 23, 24, 25, 26, 27, 28, 29, 30]),
                ]
                .into_iter(),
                10,
            )
            .unwrap(),
        ) as ArrayRef;
        let col16 = Arc::new(
            Decimal128Array::from(vec![Some(1), Some(2), None, Some(100)])
                .with_precision_and_scale(38, 5)
                .unwrap(),
        ) as ArrayRef;
        let to_write = RecordBatch::try_new(arrow_schema.clone(), vec![
            col0, col1, col2, col3, col4, col5, col6, col7, col8, col9, col10, col11, col12, col13,
            col14, col15, col16,
        ])
        .unwrap();
        let output_file = file_io.new_output(
            location_gen.generate_location(None, &file_name_gen.generate_file_name()),
        )?;

        // write data
        let mut pw =
            ParquetWriterBuilder::new(WriterProperties::builder().build(), Arc::new(schema))
                .build(output_file)
                .await?;
        pw.write(&to_write).await?;
        let res = pw.close().await?;
        assert_eq!(res.len(), 1);
        let data_file = res
            .into_iter()
            .next()
            .unwrap()
            // Put dummy field for build successfully.
            .content(DataContentType::Data)
            .partition(Struct::empty())
            .partition_spec_id(0)
            .build()
            .unwrap();

        // check data file
        assert_eq!(data_file.record_count(), 4);
        assert!(data_file.value_counts().iter().all(|(_, &v)| { v == 4 }));
        assert!(
            data_file
                .null_value_counts()
                .iter()
                .all(|(_, &v)| { v == 1 })
        );
        assert_eq!(
            *data_file.lower_bounds(),
            HashMap::from([
                (0, Datum::bool(false)),
                (1, Datum::int(1)),
                (2, Datum::long(1)),
                (3, Datum::float(0.5_f32)),
                (4, Datum::double(0.5)),
                (5, Datum::string("a")),
                (6, Datum::binary(vec![])),
                (7, Datum::date(0)),
                (8, Datum::time_micros(0).unwrap()),
                (9, Datum::timestamp_micros(0)),
                (10, Datum::timestamptz_micros(0)),
                (11, Datum::timestamp_nanos(0)),
                (12, Datum::timestamptz_nanos(0)),
                (
                    13,
                    Datum::new(
                        PrimitiveType::Decimal {
                            precision: 10,
                            scale: 5
                        },
                        PrimitiveLiteral::Int128(1)
                    )
                ),
                (14, Datum::uuid(Uuid::from_u128(0))),
                (15, Datum::fixed(vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10])),
                (
                    16,
                    Datum::new(
                        PrimitiveType::Decimal {
                            precision: 38,
                            scale: 5
                        },
                        PrimitiveLiteral::Int128(1)
                    )
                ),
            ])
        );
        assert_eq!(
            *data_file.upper_bounds(),
            HashMap::from([
                (0, Datum::bool(true)),
                (1, Datum::int(4)),
                (2, Datum::long(4)),
                (3, Datum::float(3.5_f32)),
                (4, Datum::double(3.5)),
                (5, Datum::string("d")),
                (6, Datum::binary(vec![122, 122, 122, 122])),
                (7, Datum::date(3)),
                (8, Datum::time_micros(3).unwrap()),
                (9, Datum::timestamp_micros(3)),
                (10, Datum::timestamptz_micros(3)),
                (11, Datum::timestamp_nanos(3)),
                (12, Datum::timestamptz_nanos(3)),
                (
                    13,
                    Datum::new(
                        PrimitiveType::Decimal {
                            precision: 10,
                            scale: 5
                        },
                        PrimitiveLiteral::Int128(100)
                    )
                ),
                (14, Datum::uuid(Uuid::from_u128(3))),
                (
                    15,
                    Datum::fixed(vec![21, 22, 23, 24, 25, 26, 27, 28, 29, 30])
                ),
                (
                    16,
                    Datum::new(
                        PrimitiveType::Decimal {
                            precision: 38,
                            scale: 5
                        },
                        PrimitiveLiteral::Int128(100)
                    )
                ),
            ])
        );

        // check the written file
        check_parquet_data_file(&file_io, &data_file, &to_write).await;

        Ok(())
    }

    #[tokio::test]
    async fn test_decimal_bound() -> Result<()> {
        let temp_dir = TempDir::new().unwrap();
        let file_io = FileIO::new_with_fs();
        let location_gen = DefaultLocationGenerator::with_data_location(
            temp_dir.path().to_str().unwrap().to_string(),
        );
        let file_name_gen =
            DefaultFileNameGenerator::new("test".to_string(), None, DataFileFormat::Parquet);

        // test 1.1 and 2.2
        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::optional(
                        0,
                        "decimal",
                        Type::Primitive(PrimitiveType::Decimal {
                            precision: 28,
                            scale: 10,
                        }),
                    )
                    .into(),
                ])
                .build()
                .unwrap(),
        );
        let arrow_schema: ArrowSchemaRef = Arc::new(schema_to_arrow_schema(&schema).unwrap());
        let output_file = file_io.new_output(
            location_gen.generate_location(None, &file_name_gen.generate_file_name()),
        )?;
        let mut pw = ParquetWriterBuilder::new(WriterProperties::builder().build(), schema.clone())
            .build(output_file)
            .await?;
        let col0 = Arc::new(
            Decimal128Array::from(vec![Some(22000000000), Some(11000000000)])
                .with_data_type(DataType::Decimal128(28, 10)),
        ) as ArrayRef;
        let to_write = RecordBatch::try_new(arrow_schema.clone(), vec![col0]).unwrap();
        pw.write(&to_write).await?;
        let res = pw.close().await?;
        assert_eq!(res.len(), 1);
        let data_file = res
            .into_iter()
            .next()
            .unwrap()
            .content(DataContentType::Data)
            .partition(Struct::empty())
            .partition_spec_id(0)
            .build()
            .unwrap();
        assert_eq!(
            data_file.upper_bounds().get(&0),
            Some(Datum::decimal_with_precision(decimal_new(22000000000_i64, 10), 28).unwrap())
                .as_ref()
        );
        assert_eq!(
            data_file.lower_bounds().get(&0),
            Some(Datum::decimal_with_precision(decimal_new(11000000000_i64, 10), 28).unwrap())
                .as_ref()
        );

        // test -1.1 and -2.2
        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::optional(
                        0,
                        "decimal",
                        Type::Primitive(PrimitiveType::Decimal {
                            precision: 28,
                            scale: 10,
                        }),
                    )
                    .into(),
                ])
                .build()
                .unwrap(),
        );
        let arrow_schema: ArrowSchemaRef = Arc::new(schema_to_arrow_schema(&schema).unwrap());
        let output_file = file_io.new_output(
            location_gen.generate_location(None, &file_name_gen.generate_file_name()),
        )?;
        let mut pw = ParquetWriterBuilder::new(WriterProperties::builder().build(), schema.clone())
            .build(output_file)
            .await?;
        let col0 = Arc::new(
            Decimal128Array::from(vec![Some(-22000000000), Some(-11000000000)])
                .with_data_type(DataType::Decimal128(28, 10)),
        ) as ArrayRef;
        let to_write = RecordBatch::try_new(arrow_schema.clone(), vec![col0]).unwrap();
        pw.write(&to_write).await?;
        let res = pw.close().await?;
        assert_eq!(res.len(), 1);
        let data_file = res
            .into_iter()
            .next()
            .unwrap()
            .content(DataContentType::Data)
            .partition(Struct::empty())
            .partition_spec_id(0)
            .build()
            .unwrap();
        assert_eq!(
            data_file.upper_bounds().get(&0),
            Some(Datum::decimal_with_precision(decimal_new(-11000000000_i64, 10), 28).unwrap())
                .as_ref()
        );
        assert_eq!(
            data_file.lower_bounds().get(&0),
            Some(Datum::decimal_with_precision(decimal_new(-22000000000_i64, 10), 28).unwrap())
                .as_ref()
        );

        // test 38-digit precision decimal values (Iceberg spec max)
        // Note: fastnum D128::MAX/MIN have impractical exponents, so we use meaningful values
        use crate::spec::decimal_utils::decimal_from_str_exact;
        let decimal_max = decimal_from_str_exact("99999999999999999999999999999999999999").unwrap();
        let decimal_min =
            decimal_from_str_exact("-99999999999999999999999999999999999999").unwrap();
        assert_eq!(decimal_scale(&decimal_max), decimal_scale(&decimal_min));
        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::optional(
                        0,
                        "decimal",
                        Type::Primitive(PrimitiveType::Decimal {
                            precision: 38,
                            scale: decimal_scale(&decimal_max),
                        }),
                    )
                    .into(),
                ])
                .build()
                .unwrap(),
        );
        let arrow_schema: ArrowSchemaRef = Arc::new(schema_to_arrow_schema(&schema).unwrap());
        let output_file = file_io.new_output(
            location_gen.generate_location(None, &file_name_gen.generate_file_name()),
        )?;
        let mut pw = ParquetWriterBuilder::new(WriterProperties::builder().build(), schema)
            .build(output_file)
            .await?;
        let col0 = Arc::new(
            Decimal128Array::from(vec![
                Some(decimal_mantissa(&decimal_max)),
                Some(decimal_mantissa(&decimal_min)),
            ])
            .with_data_type(DataType::Decimal128(38, 0)),
        ) as ArrayRef;
        let to_write = RecordBatch::try_new(arrow_schema.clone(), vec![col0]).unwrap();
        pw.write(&to_write).await?;
        let res = pw.close().await?;
        assert_eq!(res.len(), 1);
        let data_file = res
            .into_iter()
            .next()
            .unwrap()
            .content(DataContentType::Data)
            .partition(Struct::empty())
            .partition_spec_id(0)
            .build()
            .unwrap();
        assert_eq!(
            data_file.upper_bounds().get(&0),
            Some(Datum::decimal(decimal_max).unwrap()).as_ref()
        );
        assert_eq!(
            data_file.lower_bounds().get(&0),
            Some(Datum::decimal(decimal_min).unwrap()).as_ref()
        );

        // test max and min for scale 38
        // # TODO
        // Readd this case after resolve https://github.com/apache/iceberg-rust/issues/669
        // let schema = Arc::new(
        //     Schema::builder()
        //         .with_fields(vec![NestedField::optional(
        //             0,
        //             "decimal",
        //             Type::Primitive(PrimitiveType::Decimal {
        //                 precision: 38,
        //                 scale: 0,
        //             }),
        //         )
        //         .into()])
        //         .build()
        //         .unwrap(),
        // );
        // let arrow_schema: ArrowSchemaRef = Arc::new(schema_to_arrow_schema(&schema).unwrap());
        // let mut pw = ParquetWriterBuilder::new(
        //     WriterProperties::builder().build(),
        //     schema,
        //     file_io.clone(),
        //     loccation_gen,
        //     file_name_gen,
        // )
        // .build()
        // .await?;
        // let col0 = Arc::new(
        //     Decimal128Array::from(vec![
        //         Some(99999999999999999999999999999999999999_i128),
        //         Some(-99999999999999999999999999999999999999_i128),
        //     ])
        //     .with_data_type(DataType::Decimal128(38, 0)),
        // ) as ArrayRef;
        // let to_write = RecordBatch::try_new(arrow_schema.clone(), vec![col0]).unwrap();
        // pw.write(&to_write).await?;
        // let res = pw.close().await?;
        // assert_eq!(res.len(), 1);
        // let data_file = res
        //     .into_iter()
        //     .next()
        //     .unwrap()
        //     .content(crate::spec::DataContentType::Data)
        //     .partition(Struct::empty())
        //     .build()
        //     .unwrap();
        // assert_eq!(
        //     data_file.upper_bounds().get(&0),
        //     Some(Datum::new(
        //         PrimitiveType::Decimal {
        //             precision: 38,
        //             scale: 0
        //         },
        //         PrimitiveLiteral::Int128(99999999999999999999999999999999999999_i128)
        //     ))
        //     .as_ref()
        // );
        // assert_eq!(
        //     data_file.lower_bounds().get(&0),
        //     Some(Datum::new(
        //         PrimitiveType::Decimal {
        //             precision: 38,
        //             scale: 0
        //         },
        //         PrimitiveLiteral::Int128(-99999999999999999999999999999999999999_i128)
        //     ))
        //     .as_ref()
        // );

        Ok(())
    }

    #[tokio::test]
    async fn test_empty_write() -> Result<()> {
        let temp_dir = TempDir::new().unwrap();
        let file_io = FileIO::new_with_fs();
        let location_gen = DefaultLocationGenerator::with_data_location(
            temp_dir.path().to_str().unwrap().to_string(),
        );
        let file_name_gen =
            DefaultFileNameGenerator::new("test".to_string(), None, DataFileFormat::Parquet);

        // Test that file will create if data to write
        let schema = {
            let fields =
                vec![
                    Field::new("col", DataType::Int64, true).with_metadata(HashMap::from([(
                        PARQUET_FIELD_ID_META_KEY.to_string(),
                        "0".to_string(),
                    )])),
                ];
            Arc::new(arrow_schema::Schema::new(fields))
        };
        let col = Arc::new(Int64Array::from_iter_values(0..1024)) as ArrayRef;
        let to_write = RecordBatch::try_new(schema.clone(), vec![col]).unwrap();
        let file_path = location_gen.generate_location(None, &file_name_gen.generate_file_name());
        let output_file = file_io.new_output(&file_path)?;
        let mut pw = ParquetWriterBuilder::new(
            WriterProperties::builder().build(),
            Arc::new(to_write.schema().as_ref().try_into().unwrap()),
        )
        .build(output_file)
        .await?;
        pw.write(&to_write).await?;
        pw.close().await.unwrap();
        assert!(file_io.exists(&file_path).await.unwrap());

        // Test that file will not create if no data to write
        let file_name_gen =
            DefaultFileNameGenerator::new("test_empty".to_string(), None, DataFileFormat::Parquet);
        let file_path = location_gen.generate_location(None, &file_name_gen.generate_file_name());
        let output_file = file_io.new_output(&file_path)?;
        let pw = ParquetWriterBuilder::new(
            WriterProperties::builder().build(),
            Arc::new(to_write.schema().as_ref().try_into().unwrap()),
        )
        .build(output_file)
        .await?;
        pw.close().await.unwrap();
        assert!(!file_io.exists(&file_path).await.unwrap());

        Ok(())
    }

    #[tokio::test]
    async fn test_nan_val_cnts_primitive_type() -> Result<()> {
        let temp_dir = TempDir::new().unwrap();
        let file_io = FileIO::new_with_fs();
        let location_gen = DefaultLocationGenerator::with_data_location(
            temp_dir.path().to_str().unwrap().to_string(),
        );
        let file_name_gen =
            DefaultFileNameGenerator::new("test".to_string(), None, DataFileFormat::Parquet);

        // prepare data
        let arrow_schema = {
            let fields = vec![
                Field::new("col", DataType::Float32, false).with_metadata(HashMap::from([(
                    PARQUET_FIELD_ID_META_KEY.to_string(),
                    "0".to_string(),
                )])),
                Field::new("col2", DataType::Float64, false).with_metadata(HashMap::from([(
                    PARQUET_FIELD_ID_META_KEY.to_string(),
                    "1".to_string(),
                )])),
            ];
            Arc::new(arrow_schema::Schema::new(fields))
        };

        let float_32_col = Arc::new(Float32Array::from_iter_values_with_nulls(
            [1.0_f32, f32::NAN, 2.0, 2.0].into_iter(),
            None,
        )) as ArrayRef;

        let float_64_col = Arc::new(Float64Array::from_iter_values_with_nulls(
            [1.0_f64, f64::NAN, 2.0, 2.0].into_iter(),
            None,
        )) as ArrayRef;

        let to_write =
            RecordBatch::try_new(arrow_schema.clone(), vec![float_32_col, float_64_col]).unwrap();
        let output_file = file_io.new_output(
            location_gen.generate_location(None, &file_name_gen.generate_file_name()),
        )?;

        // write data
        let mut pw = ParquetWriterBuilder::new(
            WriterProperties::builder().build(),
            Arc::new(to_write.schema().as_ref().try_into().unwrap()),
        )
        .build(output_file)
        .await?;

        pw.write(&to_write).await?;
        let res = pw.close().await?;
        assert_eq!(res.len(), 1);
        let data_file = res
            .into_iter()
            .next()
            .unwrap()
            // Put dummy field for build successfully.
            .content(DataContentType::Data)
            .partition(Struct::empty())
            .partition_spec_id(0)
            .build()
            .unwrap();

        // check data file
        assert_eq!(data_file.record_count(), 4);
        assert_eq!(*data_file.value_counts(), HashMap::from([(0, 4), (1, 4)]));
        assert_eq!(
            *data_file.lower_bounds(),
            HashMap::from([(0, Datum::float(1.0_f32)), (1, Datum::double(1.0)),])
        );
        assert_eq!(
            *data_file.upper_bounds(),
            HashMap::from([(0, Datum::float(2.0_f32)), (1, Datum::double(2.0)),])
        );
        assert_eq!(
            *data_file.null_value_counts(),
            HashMap::from([(0, 0), (1, 0)])
        );
        assert_eq!(
            *data_file.nan_value_counts(),
            HashMap::from([(0, 1), (1, 1)])
        );

        // check the written file
        let expect_batch = concat_batches(&arrow_schema, vec![&to_write]).unwrap();
        check_parquet_data_file(&file_io, &data_file, &expect_batch).await;

        Ok(())
    }

    #[tokio::test]
    async fn test_nan_val_cnts_struct_type() -> Result<()> {
        let temp_dir = TempDir::new().unwrap();
        let file_io = FileIO::new_with_fs();
        let location_gen = DefaultLocationGenerator::with_data_location(
            temp_dir.path().to_str().unwrap().to_string(),
        );
        let file_name_gen =
            DefaultFileNameGenerator::new("test".to_string(), None, DataFileFormat::Parquet);

        let schema_struct_float_fields = Fields::from(vec![
            Field::new("col4", DataType::Float32, false).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                "4".to_string(),
            )])),
        ]);

        let schema_struct_nested_float_fields = Fields::from(vec![
            Field::new("col7", DataType::Float32, false).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                "7".to_string(),
            )])),
        ]);

        let schema_struct_nested_fields = Fields::from(vec![
            Field::new(
                "col6",
                DataType::Struct(schema_struct_nested_float_fields.clone()),
                false,
            )
            .with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                "6".to_string(),
            )])),
        ]);

        // prepare data
        let arrow_schema = {
            let fields = vec![
                Field::new(
                    "col3",
                    DataType::Struct(schema_struct_float_fields.clone()),
                    false,
                )
                .with_metadata(HashMap::from([(
                    PARQUET_FIELD_ID_META_KEY.to_string(),
                    "3".to_string(),
                )])),
                Field::new(
                    "col5",
                    DataType::Struct(schema_struct_nested_fields.clone()),
                    false,
                )
                .with_metadata(HashMap::from([(
                    PARQUET_FIELD_ID_META_KEY.to_string(),
                    "5".to_string(),
                )])),
            ];
            Arc::new(arrow_schema::Schema::new(fields))
        };

        let float_32_col = Arc::new(Float32Array::from_iter_values_with_nulls(
            [1.0_f32, f32::NAN, 2.0, 2.0].into_iter(),
            None,
        )) as ArrayRef;

        let struct_float_field_col = Arc::new(StructArray::new(
            schema_struct_float_fields,
            vec![float_32_col.clone()],
            None,
        )) as ArrayRef;

        let struct_nested_float_field_col = Arc::new(StructArray::new(
            schema_struct_nested_fields,
            vec![Arc::new(StructArray::new(
                schema_struct_nested_float_fields,
                vec![float_32_col.clone()],
                None,
            )) as ArrayRef],
            None,
        )) as ArrayRef;

        let to_write = RecordBatch::try_new(arrow_schema.clone(), vec![
            struct_float_field_col,
            struct_nested_float_field_col,
        ])
        .unwrap();
        let schema = Arc::new(to_write.schema().as_ref().try_into().unwrap());
        let mut filtered_visitor = NanValueCountVisitor::new()
            .with_excluded_field_ids(std::collections::HashSet::from([7]));
        filtered_visitor.compute(schema, to_write.clone())?;
        assert_eq!(filtered_visitor.nan_value_counts, HashMap::from([(4, 1)]));

        let output_file = file_io.new_output(
            location_gen.generate_location(None, &file_name_gen.generate_file_name()),
        )?;

        // write data
        let mut pw = ParquetWriterBuilder::new(
            WriterProperties::builder().build(),
            Arc::new(to_write.schema().as_ref().try_into().unwrap()),
        )
        .build(output_file)
        .await?;

        pw.write(&to_write).await?;
        let res = pw.close().await?;
        assert_eq!(res.len(), 1);
        let data_file = res
            .into_iter()
            .next()
            .unwrap()
            // Put dummy field for build successfully.
            .content(DataContentType::Data)
            .partition(Struct::empty())
            .partition_spec_id(0)
            .build()
            .unwrap();

        // check data file
        assert_eq!(data_file.record_count(), 4);
        assert_eq!(*data_file.value_counts(), HashMap::from([(4, 4), (7, 4)]));
        assert_eq!(
            *data_file.lower_bounds(),
            HashMap::from([(4, Datum::float(1.0_f32)), (7, Datum::float(1.0_f32)),])
        );
        assert_eq!(
            *data_file.upper_bounds(),
            HashMap::from([(4, Datum::float(2.0_f32)), (7, Datum::float(2.0_f32)),])
        );
        assert_eq!(
            *data_file.null_value_counts(),
            HashMap::from([(4, 0), (7, 0)])
        );
        assert_eq!(
            *data_file.nan_value_counts(),
            HashMap::from([(4, 1), (7, 1)])
        );

        // check the written file
        let expect_batch = concat_batches(&arrow_schema, vec![&to_write]).unwrap();
        check_parquet_data_file(&file_io, &data_file, &expect_batch).await;

        Ok(())
    }

    #[tokio::test]
    async fn test_nan_val_cnts_list_type() -> Result<()> {
        let temp_dir = TempDir::new().unwrap();
        let file_io = FileIO::new_with_fs();
        let location_gen = DefaultLocationGenerator::with_data_location(
            temp_dir.path().to_str().unwrap().to_string(),
        );
        let file_name_gen =
            DefaultFileNameGenerator::new("test".to_string(), None, DataFileFormat::Parquet);

        let schema_list_float_field = Field::new("element", DataType::Float32, true).with_metadata(
            HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), "1".to_string())]),
        );

        let schema_struct_list_float_field = Field::new("element", DataType::Float32, true)
            .with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                "4".to_string(),
            )]));

        let schema_struct_list_field = Fields::from(vec![
            Field::new_list("col2", schema_struct_list_float_field.clone(), true).with_metadata(
                HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), "3".to_string())]),
            ),
        ]);

        let arrow_schema = {
            let fields = vec![
                Field::new_list("col0", schema_list_float_field.clone(), true).with_metadata(
                    HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), "0".to_string())]),
                ),
                Field::new_struct("col1", schema_struct_list_field.clone(), true)
                    .with_metadata(HashMap::from([(
                        PARQUET_FIELD_ID_META_KEY.to_string(),
                        "2".to_string(),
                    )]))
                    .clone(),
                // Field::new_large_list("col3", schema_large_list_float_field.clone(), true).with_metadata(
                //     HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), "5".to_string())]),
                // ).clone(),
            ];
            Arc::new(arrow_schema::Schema::new(fields))
        };

        let list_parts = ListArray::from_iter_primitive::<Float32Type, _, _>(vec![Some(vec![
            Some(1.0_f32),
            Some(f32::NAN),
            Some(2.0),
            Some(2.0),
        ])])
        .into_parts();

        let list_float_field_col = Arc::new({
            let list_parts = list_parts.clone();
            ListArray::new(
                {
                    if let DataType::List(field) = arrow_schema.field(0).data_type() {
                        field.clone()
                    } else {
                        unreachable!()
                    }
                },
                list_parts.1,
                list_parts.2,
                list_parts.3,
            )
        }) as ArrayRef;

        let struct_list_fields_schema =
            if let DataType::Struct(fields) = arrow_schema.field(1).data_type() {
                fields.clone()
            } else {
                unreachable!()
            };

        let struct_list_float_field_col = Arc::new({
            ListArray::new(
                {
                    if let DataType::List(field) = struct_list_fields_schema
                        .first()
                        .expect("could not find first list field")
                        .data_type()
                    {
                        field.clone()
                    } else {
                        unreachable!()
                    }
                },
                list_parts.1,
                list_parts.2,
                list_parts.3,
            )
        }) as ArrayRef;

        let struct_list_float_field_col = Arc::new(StructArray::new(
            struct_list_fields_schema,
            vec![struct_list_float_field_col.clone()],
            None,
        )) as ArrayRef;

        let to_write = RecordBatch::try_new(arrow_schema.clone(), vec![
            list_float_field_col,
            struct_list_float_field_col,
            // large_list_float_field_col,
        ])
        .expect("Could not form record batch");
        let output_file = file_io.new_output(
            location_gen.generate_location(None, &file_name_gen.generate_file_name()),
        )?;

        // write data
        let mut pw = ParquetWriterBuilder::new(
            WriterProperties::builder().build(),
            Arc::new(
                to_write
                    .schema()
                    .as_ref()
                    .try_into()
                    .expect("Could not convert iceberg schema"),
            ),
        )
        .build(output_file)
        .await?;

        pw.write(&to_write).await?;
        let res = pw.close().await?;
        assert_eq!(res.len(), 1);
        let data_file = res
            .into_iter()
            .next()
            .unwrap()
            .content(DataContentType::Data)
            .partition(Struct::empty())
            .partition_spec_id(0)
            .build()
            .unwrap();

        // check data file
        assert_eq!(data_file.record_count(), 1);
        assert_eq!(*data_file.value_counts(), HashMap::from([(1, 4), (4, 4)]));
        assert_eq!(
            *data_file.lower_bounds(),
            HashMap::from([(1, Datum::float(1.0_f32)), (4, Datum::float(1.0_f32))])
        );
        assert_eq!(
            *data_file.upper_bounds(),
            HashMap::from([(1, Datum::float(2.0_f32)), (4, Datum::float(2.0_f32))])
        );
        assert_eq!(
            *data_file.null_value_counts(),
            HashMap::from([(1, 0), (4, 0)])
        );
        assert_eq!(
            *data_file.nan_value_counts(),
            HashMap::from([(1, 1), (4, 1)])
        );

        // check the written file
        let expect_batch = concat_batches(&arrow_schema, vec![&to_write]).unwrap();
        check_parquet_data_file(&file_io, &data_file, &expect_batch).await;

        Ok(())
    }

    macro_rules! construct_map_arr {
        ($map_key_field_schema:ident, $map_value_field_schema:ident) => {{
            let int_builder = Int32Builder::new();
            let float_builder = Float32Builder::with_capacity(4);
            let mut builder = MapBuilder::new(None, int_builder, float_builder);
            builder.keys().append_value(1);
            builder.values().append_value(1.0_f32);
            builder.append(true).unwrap();
            builder.keys().append_value(2);
            builder.values().append_value(f32::NAN);
            builder.append(true).unwrap();
            builder.keys().append_value(3);
            builder.values().append_value(2.0);
            builder.append(true).unwrap();
            builder.keys().append_value(4);
            builder.values().append_value(2.0);
            builder.append(true).unwrap();
            let array = builder.finish();

            let (_field, offsets, entries, nulls, ordered) = array.into_parts();
            let new_struct_fields_schema =
                Fields::from(vec![$map_key_field_schema, $map_value_field_schema]);

            let entries = {
                let (_, arrays, nulls) = entries.into_parts();
                StructArray::new(new_struct_fields_schema.clone(), arrays, nulls)
            };

            let field = Arc::new(Field::new(
                DEFAULT_MAP_FIELD_NAME,
                DataType::Struct(new_struct_fields_schema),
                false,
            ));

            Arc::new(MapArray::new(field, offsets, entries, nulls, ordered))
        }};
    }

    #[tokio::test]
    async fn test_nan_val_cnts_map_type() -> Result<()> {
        let temp_dir = TempDir::new().unwrap();
        let file_io = FileIO::new_with_fs();
        let location_gen = DefaultLocationGenerator::with_data_location(
            temp_dir.path().to_str().unwrap().to_string(),
        );
        let file_name_gen =
            DefaultFileNameGenerator::new("test".to_string(), None, DataFileFormat::Parquet);

        let map_key_field_schema =
            Field::new(MAP_KEY_FIELD_NAME, DataType::Int32, false).with_metadata(HashMap::from([
                (PARQUET_FIELD_ID_META_KEY.to_string(), "1".to_string()),
            ]));

        let map_value_field_schema =
            Field::new(MAP_VALUE_FIELD_NAME, DataType::Float32, true).with_metadata(HashMap::from(
                [(PARQUET_FIELD_ID_META_KEY.to_string(), "2".to_string())],
            ));

        let struct_map_key_field_schema =
            Field::new(MAP_KEY_FIELD_NAME, DataType::Int32, false).with_metadata(HashMap::from([
                (PARQUET_FIELD_ID_META_KEY.to_string(), "6".to_string()),
            ]));

        let struct_map_value_field_schema =
            Field::new(MAP_VALUE_FIELD_NAME, DataType::Float32, true).with_metadata(HashMap::from(
                [(PARQUET_FIELD_ID_META_KEY.to_string(), "7".to_string())],
            ));

        let schema_struct_map_field = Fields::from(vec![
            Field::new_map(
                "col3",
                DEFAULT_MAP_FIELD_NAME,
                struct_map_key_field_schema.clone(),
                struct_map_value_field_schema.clone(),
                false,
                false,
            )
            .with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                "5".to_string(),
            )])),
        ]);

        let arrow_schema = {
            let fields = vec![
                Field::new_map(
                    "col0",
                    DEFAULT_MAP_FIELD_NAME,
                    map_key_field_schema.clone(),
                    map_value_field_schema.clone(),
                    false,
                    false,
                )
                .with_metadata(HashMap::from([(
                    PARQUET_FIELD_ID_META_KEY.to_string(),
                    "0".to_string(),
                )])),
                Field::new_struct("col1", schema_struct_map_field.clone(), true)
                    .with_metadata(HashMap::from([(
                        PARQUET_FIELD_ID_META_KEY.to_string(),
                        "3".to_string(),
                    )]))
                    .clone(),
            ];
            Arc::new(arrow_schema::Schema::new(fields))
        };

        let map_array = construct_map_arr!(map_key_field_schema, map_value_field_schema);

        let struct_map_arr =
            construct_map_arr!(struct_map_key_field_schema, struct_map_value_field_schema);

        let struct_list_float_field_col = Arc::new(StructArray::new(
            schema_struct_map_field,
            vec![struct_map_arr],
            None,
        )) as ArrayRef;

        let to_write = RecordBatch::try_new(arrow_schema.clone(), vec![
            map_array,
            struct_list_float_field_col,
        ])
        .expect("Could not form record batch");
        let output_file = file_io.new_output(
            location_gen.generate_location(None, &file_name_gen.generate_file_name()),
        )?;

        // write data
        let mut pw = ParquetWriterBuilder::new(
            WriterProperties::builder().build(),
            Arc::new(
                to_write
                    .schema()
                    .as_ref()
                    .try_into()
                    .expect("Could not convert iceberg schema"),
            ),
        )
        .build(output_file)
        .await?;

        pw.write(&to_write).await?;
        let res = pw.close().await?;
        assert_eq!(res.len(), 1);
        let data_file = res
            .into_iter()
            .next()
            .unwrap()
            .content(DataContentType::Data)
            .partition(Struct::empty())
            .partition_spec_id(0)
            .build()
            .unwrap();

        // check data file
        assert_eq!(data_file.record_count(), 4);
        assert_eq!(
            *data_file.value_counts(),
            HashMap::from([(1, 4), (2, 4), (6, 4), (7, 4)])
        );
        assert_eq!(
            *data_file.lower_bounds(),
            HashMap::from([
                (1, Datum::int(1)),
                (2, Datum::float(1.0_f32)),
                (6, Datum::int(1)),
                (7, Datum::float(1.0_f32))
            ])
        );
        assert_eq!(
            *data_file.upper_bounds(),
            HashMap::from([
                (1, Datum::int(4)),
                (2, Datum::float(2.0_f32)),
                (6, Datum::int(4)),
                (7, Datum::float(2.0_f32))
            ])
        );
        assert_eq!(
            *data_file.null_value_counts(),
            HashMap::from([(1, 0), (2, 0), (6, 0), (7, 0)])
        );
        assert_eq!(
            *data_file.nan_value_counts(),
            HashMap::from([(2, 1), (7, 1)])
        );

        // check the written file
        let expect_batch = concat_batches(&arrow_schema, vec![&to_write]).unwrap();
        check_parquet_data_file(&file_io, &data_file, &expect_batch).await;

        Ok(())
    }

    #[tokio::test]
    async fn test_write_empty_parquet_file() {
        let temp_dir = TempDir::new().unwrap();
        let file_io = FileIO::new_with_fs();
        let location_gen = DefaultLocationGenerator::with_data_location(
            temp_dir.path().to_str().unwrap().to_string(),
        );
        let file_name_gen =
            DefaultFileNameGenerator::new("test".to_string(), None, DataFileFormat::Parquet);
        let output_file = file_io
            .new_output(location_gen.generate_location(None, &file_name_gen.generate_file_name()))
            .unwrap();

        // write data
        let pw = ParquetWriterBuilder::new(
            WriterProperties::builder().build(),
            Arc::new(
                Schema::builder()
                    .with_schema_id(1)
                    .with_fields(vec![
                        NestedField::required(0, "col", Type::Primitive(PrimitiveType::Long))
                            .with_id(0)
                            .into(),
                    ])
                    .build()
                    .expect("Failed to create schema"),
            ),
        )
        .build(output_file)
        .await
        .unwrap();

        let res = pw.close().await.unwrap();
        assert_eq!(res.len(), 0);

        // Check that file should have been deleted.
        assert_eq!(std::fs::read_dir(temp_dir.path()).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn test_parquet_writer_uuid_logical_type() {
        let temp_dir = TempDir::new().unwrap();
        let file_io = FileIO::new_with_fs();
        let location_gen = DefaultLocationGenerator::with_data_location(
            temp_dir.path().to_str().unwrap().to_string(),
        );
        let file_name_gen =
            DefaultFileNameGenerator::new("test".to_string(), None, DataFileFormat::Parquet);
        let output_file = file_io
            .new_output(location_gen.generate_location(None, &file_name_gen.generate_file_name()))
            .unwrap();

        let schema = Arc::new(
            Schema::builder()
                .with_schema_id(1)
                .with_fields(vec![
                    NestedField::required(0, "uuid", Type::Primitive(PrimitiveType::Uuid)).into(),
                ])
                .build()
                .unwrap(),
        );
        let arrow_schema: ArrowSchemaRef = Arc::new(schema_to_arrow_schema(&schema).unwrap());
        let col = Arc::new(
            arrow_array::FixedSizeBinaryArray::try_from_iter(
                [Uuid::from_u128(0), Uuid::from_u128(1)]
                    .into_iter()
                    .map(|uuid| uuid.into_bytes()),
            )
            .unwrap(),
        ) as ArrayRef;
        let to_write = RecordBatch::try_new(arrow_schema, vec![col]).unwrap();

        let mut pw = ParquetWriterBuilder::new(WriterProperties::builder().build(), schema)
            .build(output_file)
            .await
            .unwrap();
        pw.write(&to_write).await.unwrap();
        let data_file = pw
            .close()
            .await
            .unwrap()
            .into_iter()
            .next()
            .unwrap()
            .content(DataContentType::Data)
            .partition(Struct::empty())
            .partition_spec_id(0)
            .build()
            .unwrap();

        let raw = file_io
            .new_input(data_file.file_path.clone())
            .unwrap()
            .read()
            .await
            .unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(raw).unwrap();
        let column = reader.metadata().file_metadata().schema_descr().column(0);
        assert_eq!(
            (
                column.physical_type(),
                column.type_length(),
                column.logical_type_ref()
            ),
            (
                parquet::basic::Type::FIXED_LEN_BYTE_ARRAY,
                16,
                Some(&LogicalType::Uuid)
            )
        );
    }

    struct GeospatialTestFile {
        temp_dir: TempDir,
        file_io: FileIO,
        schema: SchemaRef,
        batch: RecordBatch,
        data_file: DataFile,
    }

    async fn write_geospatial_test_file() -> Result<GeospatialTestFile> {
        let temp_dir = TempDir::new().unwrap();
        let file_io = FileIO::new_with_fs();
        let geom_type = PrimitiveType::Geometry(GeometryType::new(Some("srid:0".to_string()))?);
        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::required(1, "geom", Type::Primitive(geom_type)).into(),
                    NestedField::optional(
                        2,
                        "geog",
                        Type::Primitive(PrimitiveType::Geography(GeographyType::new(
                            None,
                            IcebergEdgeInterpolationAlgorithm::Karney,
                        )?)),
                    )
                    .into(),
                ])
                .build()?,
        );
        let geometry = [
            parquet_geospatial::testing::wkb_point_xyzm(1.0, 20.0, f64::NAN, 40.0),
            parquet_geospatial::testing::wkb_point_xyzm(-3.0, 4.0, f64::NAN, 70.0),
        ];
        let geography = wkb_point_xy(3.0, 4.0);
        let batch = RecordBatch::try_new(Arc::new(schema_to_arrow_schema(&schema)?), vec![
            Arc::new(arrow_array::LargeBinaryArray::from_iter_values(&geometry)),
            Arc::new(arrow_array::LargeBinaryArray::from(vec![
                Some(geography.as_slice()),
                None,
            ])),
        ])?;
        let output = file_io.new_output(temp_dir.path().join("geo.parquet").to_str().unwrap())?;
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(1))
            .build();
        let mut writer = ParquetWriterBuilder::new(props, schema.clone())
            .build(output)
            .await?;
        writer.write(&batch).await?;
        let data_file = writer
            .close()
            .await?
            .into_iter()
            .next()
            .unwrap()
            .content(DataContentType::Data)
            .partition(Struct::empty())
            .partition_spec_id(0)
            .build()
            .unwrap();

        Ok(GeospatialTestFile {
            temp_dir,
            file_io,
            schema,
            batch,
            data_file,
        })
    }

    #[tokio::test]
    async fn test_geospatial_parquet_roundtrip() -> Result<()> {
        let file = write_geospatial_test_file().await?;
        let input = file.file_io.new_input(file.data_file.file_path())?;
        let mut parquet_reader =
            ArrowFileReader::new(input.metadata().await?, input.reader().await?);
        let metadata = parquet_reader.get_metadata(None).await?;
        let schema_descr = metadata.file_metadata().schema_descr();
        assert_eq!(metadata.num_row_groups(), 2);
        let logical_types: Vec<_> = schema_descr
            .columns()
            .iter()
            .map(|column| column.logical_type_ref())
            .collect();
        let expected = [
            LogicalType::geometry(Some("srid:0".to_string())),
            LogicalType::geography(None, Some(EdgeInterpolationAlgorithm::KARNEY)),
        ];
        assert_eq!(logical_types, expected.iter().map(Some).collect::<Vec<_>>());

        let arrow_schema = parquet::arrow::parquet_to_arrow_schema(
            schema_descr,
            metadata.file_metadata().key_value_metadata(),
        )?;
        let unset_metadata: serde_json::Value =
            serde_json::from_str(arrow_schema.field(0).extension_type_metadata().unwrap())?;
        assert!(unset_metadata.get("crs").is_none());

        let task = FileScanTask::builder()
            .with_file_size_in_bytes(file.data_file.file_size_in_bytes())
            .with_start(0)
            .with_length(0)
            .with_data_file_path(file.data_file.file_path.clone())
            .with_data_file_format(DataFileFormat::Parquet)
            .with_schema(file.schema)
            .with_project_field_ids(vec![1, 2])
            .with_case_sensitive(false)
            .build()?;
        let tasks = Box::pin(futures::stream::iter(vec![Ok(task)])) as FileScanTaskStream;
        let reader = ArrowReaderBuilder::new(file.file_io, Runtime::current()).build();
        let batches: Vec<RecordBatch> = reader.read(tasks)?.stream().try_collect().await?;
        let read_back = concat_batches(batches[0].schema_ref(), &batches)?;
        assert_eq!(read_back.columns(), file.batch.columns());
        Ok(())
    }

    fn coordinate_bytes(coordinates: &[f64]) -> Vec<u8> {
        coordinates
            .iter()
            .flat_map(|value| value.to_le_bytes())
            .collect()
    }

    #[tokio::test]
    async fn test_geometry_bounds_manifest_roundtrip() -> Result<()> {
        let file = write_geospatial_test_file().await?;
        let path = file.temp_dir.path().join("manifest.avro");
        let output = file.file_io.new_output(path.to_str().unwrap())?;
        let mut writer = ManifestWriterBuilder::new(
            output,
            Some(1),
            file.schema.clone(),
            PartitionSpec::builder(file.schema).build()?,
        )
        .build_v3_data();
        writer.add_file(file.data_file, 1)?;
        writer.write_manifest_file().await?;
        let manifest = Manifest::parse_avro(&std::fs::read(path).unwrap())?;
        let data_file = manifest.entries()[0].data_file();
        let ty = PrimitiveType::Geometry(GeometryType::new(Some("srid:0".to_string()))?);
        let expected_lower = HashMap::from([(
            1,
            Datum::new(
                ty.clone(),
                PrimitiveLiteral::Binary(coordinate_bytes(&[-3.0, 4.0, f64::NAN, 40.0])),
            ),
        )]);
        let expected_upper = HashMap::from([(
            1,
            Datum::new(
                ty,
                PrimitiveLiteral::Binary(coordinate_bytes(&[1.0, 20.0, f64::NAN, 70.0])),
            ),
        )]);
        assert_eq!(
            (data_file.lower_bounds(), data_file.upper_bounds()),
            (&expected_lower, &expected_upper),
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_geometry_bounds_do_not_drive_scalar_metrics() -> Result<()> {
        use crate::expr::visitors::inclusive_metrics_evaluator::InclusiveMetricsEvaluator;
        use crate::expr::visitors::strict_metrics_evaluator::StrictMetricsEvaluator;
        use crate::expr::{Bind, Reference};

        let file = write_geospatial_test_file().await?;
        let values = file
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::LargeBinaryArray>()
            .unwrap();
        let literal = Datum::try_from_bytes(
            values.value(0),
            file.schema
                .field_by_id(1)
                .unwrap()
                .field_type
                .as_primitive_type()
                .unwrap()
                .clone(),
        )?;
        let inequality = Reference::new("geom")
            .less_than(literal.clone())
            .bind(file.schema.clone(), true)?;
        let exclusion = Reference::new("geom")
            .not_equal_to(literal)
            .bind(file.schema, true)?;
        assert_eq!(
            (
                InclusiveMetricsEvaluator::eval(&inequality, &file.data_file, true)?,
                StrictMetricsEvaluator::eval(&exclusion, &file.data_file)?,
            ),
            (true, false),
        );
        Ok(())
    }

    fn geometry_bound_bytes(bbox: BoundingBox) -> (Vec<u8>, Vec<u8>) {
        let ty = PrimitiveType::Geometry(GeometryType::default());
        let (lower, upper) = GeospatialBounds::from(&bbox).into_datums(ty);
        (
            lower.to_bytes().unwrap().into_vec(),
            upper.to_bytes().unwrap().into_vec(),
        )
    }

    #[test]
    fn test_geometry_xy_bounds() {
        assert_eq!(
            geometry_bound_bytes(BoundingBox::new(-3.0, 1.0, 4.0, 20.0)),
            (
                coordinate_bytes(&[-3.0, 4.0]),
                coordinate_bytes(&[1.0, 20.0])
            ),
        );
    }

    #[test]
    fn test_geometry_xyz_bounds() {
        assert_eq!(
            geometry_bound_bytes(BoundingBox::new(-3.0, 1.0, 4.0, 20.0).with_zrange(2.0, 9.0)),
            (
                coordinate_bytes(&[-3.0, 4.0, 2.0]),
                coordinate_bytes(&[1.0, 20.0, 9.0])
            ),
        );
    }

    #[test]
    fn test_wrapping_geometry_bounds_cover_all_x() {
        assert_eq!(
            geometry_bound_bytes(BoundingBox::new(170.0, -170.0, -10.0, 10.0)),
            (
                coordinate_bytes(&[f64::NEG_INFINITY, -10.0]),
                coordinate_bytes(&[f64::INFINITY, 10.0]),
            ),
        );
    }

    fn geospatial_stats_fixture(ty: PrimitiveType) -> (SchemaRef, ColumnChunkMetaData) {
        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::optional(1, "geo", Type::Primitive(ty)).into(),
                ])
                .build()
                .unwrap(),
        );
        let parquet_schema = ArrowSchemaConverter::new()
            .convert(&schema_to_arrow_schema(&schema).unwrap())
            .unwrap();
        let column = ColumnChunkMetaData::builder(parquet_schema.column(0))
            .set_num_values(1)
            .build()
            .unwrap();
        (schema, column)
    }

    fn with_geo_box(column: &ColumnChunkMetaData, bbox: BoundingBox) -> ColumnChunkMetaData {
        use parquet::geospatial::statistics::GeospatialStatistics;
        column
            .clone()
            .into_builder()
            .set_geo_statistics(Box::new(GeospatialStatistics::new(Some(bbox), None)))
            .build()
            .unwrap()
    }

    #[test]
    fn test_geometry_bounds_merge_across_null_row_group() -> Result<()> {
        let (schema, column) =
            geospatial_stats_fixture(PrimitiveType::Geometry(GeometryType::default()));
        let first = with_geo_box(
            &column,
            BoundingBox::new(-3.0, 1.0, 4.0, 20.0).with_zrange(4.0, 9.0),
        );
        let second = with_geo_box(
            &column,
            BoundingBox::new(0.0, 5.0, -20.0, 5.0).with_mrange(1.0, 3.0),
        );
        let nulls = column
            .into_builder()
            .set_statistics(Statistics::ByteArray(ValueStatistics::new(
                None,
                None,
                None,
                Some(1),
                false,
            )))
            .build()?;
        let mut bounds = MinMaxColAggregator::new(schema);
        for column in [&first, &nulls, &second] {
            bounds.update(1, column)?;
        }
        let (lower, upper) = bounds.produce();
        assert_eq!(
            (
                lower[&1].to_bytes()?.into_vec(),
                upper[&1].to_bytes()?.into_vec()
            ),
            (
                coordinate_bytes(&[-3.0, -20.0, 4.0, 1.0]),
                coordinate_bytes(&[5.0, 20.0, 9.0, 3.0])
            ),
        );
        Ok(())
    }

    #[test]
    fn test_geometry_bounds_require_all_non_null_row_groups() -> Result<()> {
        let (schema, unknown) =
            geospatial_stats_fixture(PrimitiveType::Geometry(GeometryType::default()));
        let known = with_geo_box(&unknown, BoundingBox::new(1.0, 2.0, 3.0, 4.0));
        let mut bounds = MinMaxColAggregator::new(schema);
        for column in [&known, &unknown, &known] {
            bounds.update(1, column)?;
        }
        assert_eq!(bounds.produce(), (HashMap::new(), HashMap::new()));
        Ok(())
    }

    #[test]
    fn test_geography_bounds_merge_from_parquet_statistics() -> Result<()> {
        let (schema, column) =
            geospatial_stats_fixture(PrimitiveType::Geography(GeographyType::default()));
        let first = with_geo_box(&column, BoundingBox::new(170.0, -170.0, -20.0, 20.0));
        let second = with_geo_box(&column, BoundingBox::new(175.0, 178.0, -10.0, 30.0));
        let mut bounds = MinMaxColAggregator::new(schema);
        bounds.update(1, &first)?;
        bounds.update(1, &second)?;
        let (lower, upper) = bounds.produce();
        assert_eq!(
            (
                lower[&1].to_bytes()?.into_vec(),
                upper[&1].to_bytes()?.into_vec()
            ),
            (
                coordinate_bytes(&[170.0, -20.0]),
                coordinate_bytes(&[-170.0, 30.0])
            ),
        );
        Ok(())
    }

    #[test]
    fn test_geography_bounds_full_longitude_range() -> Result<()> {
        let (schema, column) =
            geospatial_stats_fixture(PrimitiveType::Geography(GeographyType::default()));
        let first = with_geo_box(&column, BoundingBox::new(170.0, -170.0, -20.0, 20.0));
        let second = with_geo_box(&column, BoundingBox::new(-175.0, 175.0, -10.0, 30.0));
        let mut bounds = MinMaxColAggregator::new(schema);
        bounds.update(1, &first)?;
        bounds.update(1, &second)?;
        let (lower, upper) = bounds.produce();
        assert_eq!(
            (
                lower[&1].to_bytes()?.into_vec(),
                upper[&1].to_bytes()?.into_vec()
            ),
            (
                coordinate_bytes(&[-180.0, -20.0]),
                coordinate_bytes(&[180.0, 30.0])
            ),
        );
        Ok(())
    }

    #[test]
    fn test_min_max_aggregator() {
        let schema = Arc::new(
            Schema::builder()
                .with_schema_id(1)
                .with_fields(vec![
                    NestedField::required(0, "col", Type::Primitive(PrimitiveType::Int))
                        .with_id(0)
                        .into(),
                ])
                .build()
                .expect("Failed to create schema"),
        );
        let parquet_schema = ArrowSchemaConverter::new()
            .convert(&schema_to_arrow_schema(&schema).unwrap())
            .unwrap();
        let mut min_max_agg = MinMaxColAggregator::new(schema);
        let create_statistics = |min, max| {
            ColumnChunkMetaData::builder(parquet_schema.column(0))
                .set_statistics(Statistics::Int32(ValueStatistics::new(
                    min, max, None, None, false,
                )))
                .build()
                .unwrap()
        };
        min_max_agg
            .update(0, &create_statistics(None, Some(42)))
            .unwrap();
        min_max_agg
            .update(0, &create_statistics(Some(0), Some(i32::MAX)))
            .unwrap();
        min_max_agg
            .update(0, &create_statistics(Some(i32::MIN), None))
            .unwrap();
        min_max_agg
            .update(0, &create_statistics(None, None))
            .unwrap();

        let (lower_bounds, upper_bounds) = min_max_agg.produce();

        assert_eq!(lower_bounds, HashMap::from([(0, Datum::int(i32::MIN))]));
        assert_eq!(upper_bounds, HashMap::from([(0, Datum::int(i32::MAX))]));
    }

    #[test]
    fn test_min_max_aggregator_skips_nan_bounds() {
        let schema = Arc::new(
            Schema::builder()
                .with_schema_id(1)
                .with_fields(vec![
                    NestedField::required(0, "f", Type::Primitive(PrimitiveType::Float)).into(),
                    NestedField::required(1, "d", Type::Primitive(PrimitiveType::Double)).into(),
                ])
                .build()
                .expect("Failed to create schema"),
        );
        let parquet_schema = ArrowSchemaConverter::new()
            .convert(&schema_to_arrow_schema(&schema).unwrap())
            .unwrap();
        let mut min_max_agg = MinMaxColAggregator::new(schema);
        let float_stats = |min, max| {
            ColumnChunkMetaData::builder(parquet_schema.column(0))
                .set_statistics(Statistics::Float(ValueStatistics::new(
                    min, max, None, None, false,
                )))
                .build()
                .unwrap()
        };
        let double_stats = |min, max| {
            ColumnChunkMetaData::builder(parquet_schema.column(1))
                .set_statistics(Statistics::Double(ValueStatistics::new(
                    min, max, None, None, false,
                )))
                .build()
                .unwrap()
        };

        min_max_agg
            .update(0, &float_stats(Some(-f32::NAN), Some(f32::NAN)))
            .unwrap();
        min_max_agg
            .update(0, &float_stats(Some(1.5), Some(2.5)))
            .unwrap();
        min_max_agg
            .update(1, &double_stats(Some(f64::NAN), Some(f64::NAN)))
            .unwrap();

        let (lower_bounds, upper_bounds) = min_max_agg.produce();

        assert_eq!(lower_bounds, HashMap::from([(0, Datum::float(1.5_f32))]));
        assert_eq!(upper_bounds, HashMap::from([(0, Datum::float(2.5_f32))]));
    }

    fn cdc_test_schema() -> SchemaRef {
        Arc::new(
            Schema::builder()
                .with_schema_id(1)
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                    NestedField::required(2, "payload", Type::Primitive(PrimitiveType::String))
                        .into(),
                ])
                .build()
                .unwrap(),
        )
    }

    #[test]
    fn test_from_table_properties_no_cdc_by_default() {
        let raw_properties = HashMap::new();
        let tp = TableProperties::new(&raw_properties);
        let builder = ParquetWriterBuilder::from_table_properties(&tp, cdc_test_schema()).unwrap();
        assert!(builder.props.content_defined_chunking().is_none());
    }

    #[tokio::test]
    async fn test_from_table_properties_without_encryption_writes_plaintext() {
        let raw_properties = HashMap::new();
        let tp = TableProperties::new(&raw_properties);
        let tmp = TempDir::new().unwrap();
        let output = FileIO::new_with_fs()
            .new_output(format!("{}/plain.parquet", tmp.path().to_str().unwrap()))
            .unwrap();
        let writer = ParquetWriterBuilder::from_table_properties(&tp, cdc_test_schema())
            .unwrap()
            .build(output)
            .await
            .unwrap();

        assert!(writer.key_metadata.is_none());
        assert!(
            writer
                .writer_properties
                .file_encryption_properties()
                .is_none()
        );
    }

    #[tokio::test]
    async fn test_from_table_properties_propagate_to_writer() {
        // `build()` must carry the translated `WriterProperties` through to the
        // `ParquetWriter` unchanged — otherwise the `write.parquet.*` settings
        // derived in `from_table_properties` would never reach parquet-rs.
        //
        // Asserting on the writer's `WriterProperties` (rather than re-reading a
        // written file) keeps this a direct propagation check: every future
        // `write.parquet.*` option just adds an assertion on its corresponding
        // `WriterProperties` getter here.
        let raw_properties = HashMap::from([
            (
                TableProperties::PROPERTY_PARQUET_CDC_ENABLED.to_string(),
                "true".to_string(),
            ),
            (
                TableProperties::PROPERTY_PARQUET_CDC_MIN_CHUNK_SIZE.to_string(),
                "4096".to_string(),
            ),
            (
                TableProperties::PROPERTY_PARQUET_CDC_MAX_CHUNK_SIZE.to_string(),
                "8192".to_string(),
            ),
            (
                TableProperties::PROPERTY_PARQUET_CDC_NORM_LEVEL.to_string(),
                "2".to_string(),
            ),
        ]);
        let tp = TableProperties::new(&raw_properties);

        let tmp = TempDir::new().unwrap();
        let output = FileIO::new_with_fs()
            .new_output(format!("{}/cdc.parquet", tmp.path().to_str().unwrap()))
            .unwrap();
        let writer = ParquetWriterBuilder::from_table_properties(&tp, cdc_test_schema())
            .unwrap()
            .build(output)
            .await
            .unwrap();

        let cdc = writer
            .writer_properties
            .content_defined_chunking()
            .copied()
            .expect("CDC should be enabled on the built writer");
        assert_eq!(cdc.min_chunk_size, 4096);
        assert_eq!(cdc.max_chunk_size, 8192);
        assert_eq!(cdc.norm_level, 2);
    }

    #[tokio::test]
    async fn test_statistics_truncation_kept_off_for_position_deletes() {
        let tmp = TempDir::new().unwrap();
        let file_io = FileIO::new_with_fs();
        let props = WriterProperties::builder()
            .set_statistics_truncate_length(Some(16))
            .build();
        for (schema, expected) in [
            (cdc_test_schema(), Some(16)),
            (position_delete_schema(), None),
        ] {
            let output = file_io
                .new_output(format!("{}/t.parquet", tmp.path().to_str().unwrap()))
                .unwrap();
            let writer = ParquetWriterBuilder::new(props.clone(), schema)
                .build(output)
                .await
                .unwrap();
            assert_eq!(
                writer.writer_properties.statistics_truncate_length(),
                expected
            );
        }
    }

    #[tokio::test]
    async fn test_position_delete_metrics_full_for_path_and_pos_none_for_row() -> Result<()> {
        use crate::metadata_columns::{
            RESERVED_FIELD_ID_DELETE_FILE_PATH, RESERVED_FIELD_ID_DELETE_FILE_POS,
            delete_file_path_field, delete_file_pos_field,
        };

        // A position delete schema with the optional `row` struct, written with a table
        // default of `counts` that must not apply to a position delete file.
        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    delete_file_path_field().clone(),
                    delete_file_pos_field().clone(),
                    NestedField::optional(
                        2147483544,
                        "row",
                        Type::Struct(StructType::new(vec![
                            NestedField::required(7, "v", Type::Primitive(PrimitiveType::Long))
                                .into(),
                        ])),
                    )
                    .into(),
                ])
                .build()
                .unwrap(),
        );
        let arrow_schema: ArrowSchemaRef = Arc::new(schema.as_ref().try_into().unwrap());
        let row = StructArray::try_new(
            arrow_schema
                .field_with_name("row")
                .map(|f| match f.data_type() {
                    DataType::Struct(fields) => fields.clone(),
                    _ => unreachable!(),
                })
                .unwrap(),
            vec![Arc::new(Int64Array::from_iter_values(0..2)) as ArrayRef],
            None,
        )
        .unwrap();
        let to_write = RecordBatch::try_new(arrow_schema, vec![
            Arc::new(arrow_array::StringArray::from(vec!["a", "b"])) as ArrayRef,
            Arc::new(Int64Array::from_iter_values(0..2)) as ArrayRef,
            Arc::new(row) as ArrayRef,
        ])
        .unwrap();

        let temp_dir = TempDir::new().unwrap();
        let file_io = FileIO::new_with_fs();
        let location_gen = DefaultLocationGenerator::with_data_location(
            temp_dir.path().to_str().unwrap().to_string(),
        );
        let file_name_gen =
            DefaultFileNameGenerator::new("test".to_string(), None, DataFileFormat::Parquet);
        let output_file = file_io.new_output(
            location_gen.generate_location(None, &file_name_gen.generate_file_name()),
        )?;
        let raw_properties = HashMap::from([(
            "write.metadata.metrics.default".to_string(),
            "counts".to_string(),
        )]);
        let mut pw = ParquetWriterBuilder::from_table_properties(
            &TableProperties::new(&raw_properties),
            schema,
        )?
        .build(output_file)
        .await?;
        pw.write(&to_write).await?;
        let data_file = pw
            .close()
            .await?
            .into_iter()
            .next()
            .unwrap()
            .content(DataContentType::PositionDeletes)
            .partition(Struct::empty())
            .partition_spec_id(0)
            .build()
            .unwrap();

        let mut counted: Vec<i32> = data_file.value_counts().keys().copied().collect();
        counted.sort_unstable();
        let mut bounded: Vec<i32> = data_file.lower_bounds().keys().copied().collect();
        bounded.sort_unstable();
        let mut expected = vec![
            RESERVED_FIELD_ID_DELETE_FILE_PATH,
            RESERVED_FIELD_ID_DELETE_FILE_POS,
        ];
        expected.sort_unstable();
        assert_eq!(counted, expected);
        assert_eq!(bounded, expected);
        Ok(())
    }

    #[test]
    fn test_from_table_properties_sizing_defaults() {
        // With no properties set, the writer must use Iceberg's defaults (which
        // differ from parquet-rs's own defaults), not parquet-rs's.
        let raw_properties = HashMap::new();
        let tp = TableProperties::new(&raw_properties);
        let props = ParquetWriterBuilder::from_table_properties(&tp, cdc_test_schema())
            .unwrap()
            .props;

        assert_eq!(
            props.max_row_group_bytes(),
            Some(TableProperties::PROPERTY_PARQUET_ROW_GROUP_SIZE_BYTES_DEFAULT)
        );
        assert_eq!(
            props.data_page_size_limit(),
            TableProperties::PROPERTY_PARQUET_PAGE_SIZE_BYTES_DEFAULT
        );
        assert_eq!(
            props.data_page_row_count_limit(),
            TableProperties::PROPERTY_PARQUET_PAGE_ROW_LIMIT_DEFAULT
        );
        assert_eq!(
            props.dictionary_page_size_limit(),
            TableProperties::PROPERTY_PARQUET_DICT_SIZE_BYTES_DEFAULT
        );
        // Default codec is zstd at the Java-aligned default level (3).
        assert_eq!(
            props.compression(&ColumnPath::from("id")),
            Compression::ZSTD(ZstdLevel::try_new(3).unwrap())
        );
    }

    #[test]
    fn test_from_table_properties_sizing_and_compression_overrides() {
        let raw_properties = HashMap::from([
            (
                TableProperties::PROPERTY_PARQUET_ROW_GROUP_SIZE_BYTES.to_string(),
                "1048576".to_string(),
            ),
            (
                TableProperties::PROPERTY_PARQUET_PAGE_SIZE_BYTES.to_string(),
                "65536".to_string(),
            ),
            (
                TableProperties::PROPERTY_PARQUET_PAGE_ROW_LIMIT.to_string(),
                "5000".to_string(),
            ),
            (
                TableProperties::PROPERTY_PARQUET_DICT_SIZE_BYTES.to_string(),
                "131072".to_string(),
            ),
            (
                TableProperties::PROPERTY_PARQUET_COMPRESSION_CODEC.to_string(),
                "gzip".to_string(),
            ),
            (
                TableProperties::PROPERTY_PARQUET_COMPRESSION_LEVEL.to_string(),
                "9".to_string(),
            ),
        ]);
        let tp = TableProperties::new(&raw_properties);
        let props = ParquetWriterBuilder::from_table_properties(&tp, cdc_test_schema())
            .unwrap()
            .props;

        assert_eq!(props.max_row_group_bytes(), Some(1048576));
        assert_eq!(props.data_page_size_limit(), 65536);
        assert_eq!(props.data_page_row_count_limit(), 5000);
        assert_eq!(props.dictionary_page_size_limit(), 131072);
        assert_eq!(
            props.compression(&ColumnPath::from("id")),
            Compression::GZIP(GzipLevel::try_new(9).unwrap())
        );
    }

    #[test]
    fn test_from_table_properties_invalid_codec_errors() {
        let entries = HashMap::from([(
            TableProperties::PROPERTY_PARQUET_COMPRESSION_CODEC.to_string(),
            "bogus".to_string(),
        )]);
        let err = ParquetWriterBuilder::from_table_properties(
            &TableProperties::new(&entries),
            cdc_test_schema(),
        )
        .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert!(err.to_string().contains("bogus"));
    }

    #[test]
    fn test_parquet_compression_mapping() {
        // Codecs without a level.
        assert_eq!(
            parquet_compression(CompressionCodec::None).unwrap(),
            Compression::UNCOMPRESSED
        );
        assert_eq!(
            parquet_compression(CompressionCodec::Snappy).unwrap(),
            Compression::SNAPPY
        );
        assert_eq!(
            parquet_compression(CompressionCodec::Lz4).unwrap(),
            Compression::LZ4
        );
        assert_eq!(
            parquet_compression(CompressionCodec::Lz4Raw).unwrap(),
            Compression::LZ4_RAW
        );
        assert_eq!(
            parquet_compression(CompressionCodec::Lzo).unwrap(),
            Compression::LZO
        );

        // Level-carrying codecs at their defaults.
        assert_eq!(
            parquet_compression(CompressionCodec::zstd_default()).unwrap(),
            Compression::ZSTD(ZstdLevel::try_new(3).unwrap())
        );
        assert_eq!(
            parquet_compression(CompressionCodec::gzip_default()).unwrap(),
            Compression::GZIP(GzipLevel::try_new(6).unwrap())
        );
        assert_eq!(
            parquet_compression(CompressionCodec::brotli_default()).unwrap(),
            Compression::BROTLI(BrotliLevel::try_new(1).unwrap())
        );

        // Explicit levels are honored.
        assert_eq!(
            parquet_compression(CompressionCodec::Zstd(10)).unwrap(),
            Compression::ZSTD(ZstdLevel::try_new(10).unwrap())
        );
    }

    #[test]
    fn test_parquet_compression_invalid_level() {
        // zstd valid range is 1..=22; 99 is out of range.
        let err = parquet_compression(CompressionCodec::Zstd(99)).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert!(err.to_string().contains("zstd"));
    }
}
