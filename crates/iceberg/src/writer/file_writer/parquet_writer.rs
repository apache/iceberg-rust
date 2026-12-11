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

use arrow_array::{
    Array, ArrayRef, ListArray, MapArray, RecordBatch, RecordBatchOptions, StructArray,
};
use arrow_schema::{DataType, FieldRef, Fields, SchemaRef as ArrowSchemaRef};
use bytes::Bytes;
use futures::future::BoxFuture;
use itertools::Itertools;
use parquet::arrow::AsyncArrowWriter;
use parquet::arrow::async_reader::AsyncFileReader;
use parquet::arrow::async_writer::AsyncFileWriter as ArrowAsyncFileWriter;
use parquet::basic::{BrotliLevel, Compression, GzipLevel, ZstdLevel};
use parquet::encryption::encrypt::FileEncryptionProperties;
use parquet::file::metadata::{ColumnChunkMetaData, ParquetMetaData};
use parquet::file::properties::{CdcOptions, WriterProperties};
use parquet::file::statistics::Statistics;
use parquet::geospatial::bounding_box::BoundingBox;
use parquet_geospatial::interval::{Interval, IntervalTrait, WraparoundInterval};

use super::{FileWriter, FileWriterBuilder};
use crate::arrow::{
    ArrowFileReader, DEFAULT_MAP_FIELD_NAME, FieldMatchMode, NanValueCountVisitor,
    get_field_id_from_metadata, get_parquet_stat_max_as_datum, get_parquet_stat_min_as_datum,
    schema_to_arrow_schema, schema_to_arrow_schema_for_parquet_write,
};
use crate::compression::CompressionCodec;
use crate::encryption::{EncryptionManager, StandardKeyMetadata};
use crate::error::invalid_data;
use crate::io::{FileIO, FileWrite, OutputFile};
use crate::metadata_columns::RESERVED_FIELD_ID_DELETE_FILE_PATH;
use crate::spec::{
    DataContentType, DataFileBuilder, DataFileFormat, Datum, ListType, Literal, MapType,
    NestedFieldRef, PartitionSpec, PrimitiveLiteral, PrimitiveType, Schema, SchemaRef,
    SchemaVisitor, Struct, StructType, TableMetadata, TableProperties, Type, VariantType,
    visit_schema,
};
use crate::transform::create_transform_function;
use crate::writer::{CurrentFileStatus, DataFile};
use crate::{Error, ErrorKind, Result};

/// Builds a [`ParquetWriter`] for an Iceberg schema.
///
/// Input batches use the logical Iceberg schema. Before writing, [`ParquetWriter`] projects each
/// batch to the physical Parquet schema and omits [`PrimitiveType::Unknown`] fields. Building the
/// writer fails when omission would leave no valid physical representation, such as an all-unknown
/// schema or an unknown list element or map key/value.
///
/// If the schema has the position delete `file_path` field, statistics truncation is
/// turned off regardless of `WriterProperties`, so the file keeps exact `file_path` bounds.
#[derive(Clone, Debug)]
pub struct ParquetWriterBuilder {
    props: WriterProperties,
    schema: SchemaRef,
    match_mode: FieldMatchMode,
    encryption_manager: Option<Arc<EncryptionManager>>,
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
        }
    }

    /// Build a `ParquetWriterBuilder` from Iceberg table properties and a
    /// schema, translating `write.parquet.*` settings into `WriterProperties`
    /// instead of using parquet-rs defaults.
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
        Ok(Self::new_with_match_mode(props, schema, FieldMatchMode::Id))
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
        // Like Java's `MetricsConfig.forPositionDelete`, keep full statistics for a position
        // delete file. A truncated `file_path` has no exact bounds, so the file can no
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
        }
        let writer_properties = resolve_writer_properties(props, key_metadata.as_ref())?;
        Ok(ParquetWriter {
            schema: self.schema.clone(),
            table_arrow_schema: Arc::new(schema_to_arrow_schema(&self.schema)?),
            parquet_arrow_schema: Arc::new(schema_to_arrow_schema_for_parquet_write(&self.schema)?),
            match_mode: self.match_mode,
            cached_projection: None,
            inner_writer: None,
            writer_properties,
            current_row_num: 0,
            output_file,
            nan_value_count_visitor: NanValueCountVisitor::new(),
            key_metadata,
        })
    }
}

fn find_field_index(
    fields: &Fields,
    target: &FieldRef,
    match_mode: FieldMatchMode,
) -> Result<Option<usize>> {
    match match_mode {
        FieldMatchMode::Id => {
            let target_id = get_field_id_from_metadata(target)?;
            for (index, field) in fields.iter().enumerate() {
                if get_field_id_from_metadata(field)? == target_id {
                    return Ok(Some(index));
                }
            }
            Ok(None)
        }
        FieldMatchMode::Name => Ok(fields
            .iter()
            .position(|field| field.name() == target.name())),
    }
}

/// Validate a source field against its full logical Iceberg field before projection.
/// Unknown fields must use Arrow Null. List elements and map keys/values are all checked because
/// removing one would change the shape of its container rather than omit a regular struct field.
fn validate_source_field_for_parquet_write(
    source: &FieldRef,
    target: &FieldRef,
    match_mode: FieldMatchMode,
) -> Result<()> {
    match (source.data_type(), target.data_type()) {
        (DataType::Null, DataType::Null) => Ok(()),
        (source_type, DataType::Null) => Err(Error::new(
            ErrorKind::DataInvalid,
            format!(
                "Expected unknown field {} to use Arrow Null type, got {source_type}",
                source.name()
            ),
        )),
        (DataType::Struct(source_fields), DataType::Struct(target_fields)) => {
            validate_source_fields_for_parquet_write(source_fields, target_fields, match_mode)
        }
        (DataType::List(source_element), DataType::List(target_element)) => {
            // A list has one positional element. Its Arrow name may be `item` or `element`;
            // only ID mode requires an explicit identity check.
            if matches!(match_mode, FieldMatchMode::Id)
                && get_field_id_from_metadata(source_element)?
                    != get_field_id_from_metadata(target_element)?
            {
                return Err(Error::new(
                    ErrorKind::DataInvalid,
                    format!(
                        "List element field {} does not match configured field {} for Parquet write",
                        source_element.name(),
                        target_element.name()
                    ),
                ));
            }
            validate_source_field_for_parquet_write(source_element, target_element, match_mode)
        }
        (DataType::Map(source_entries, _), DataType::Map(target_entries, _)) => {
            match (source_entries.data_type(), target_entries.data_type()) {
                (DataType::Struct(source_fields), DataType::Struct(target_fields)) => {
                    validate_source_fields_for_parquet_write(
                        source_fields,
                        target_fields,
                        match_mode,
                    )
                }
                _ => Ok(()),
            }
        }
        _ => Ok(()),
    }
}

fn validate_source_fields_for_parquet_write(
    source_fields: &Fields,
    target_fields: &Fields,
    match_mode: FieldMatchMode,
) -> Result<()> {
    let mut matched_targets = vec![false; target_fields.len()];
    for source_field in source_fields {
        let Some(target_index) = find_field_index(target_fields, source_field, match_mode)? else {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                format!(
                    "Field {} is not present in the configured Iceberg schema for Parquet write",
                    source_field.name()
                ),
            ));
        };
        if matched_targets[target_index] {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                format!(
                    "Multiple source fields match configured field {} for Parquet write",
                    target_fields[target_index].name()
                ),
            ));
        }
        matched_targets[target_index] = true;
        validate_source_field_for_parquet_write(
            source_field,
            &target_fields[target_index],
            match_mode,
        )?;
    }
    Ok(())
}

// Parquet accepts these physical representations for the same logical leaf.
fn logical_leaf_type(data_type: &DataType) -> &DataType {
    match data_type {
        DataType::Dictionary(_, values) => logical_leaf_type(values),
        DataType::RunEndEncoded(_, values) => logical_leaf_type(values.data_type()),
        _ => data_type,
    }
}

fn compatible_leaf_types(source: &DataType, target: &DataType) -> bool {
    let source = logical_leaf_type(source);
    source == target
        || matches!(
            (source, target),
            (
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            ) | (
                DataType::Binary | DataType::LargeBinary | DataType::BinaryView,
                DataType::Binary | DataType::LargeBinary | DataType::BinaryView
            )
        )
}

/// Array operations chosen once for a particular incoming Arrow schema.
enum ArrayProjection {
    Identity,
    Struct(Vec<(usize, ArrayProjection)>),
    List(Box<ArrayProjection>),
    Map(Box<ArrayProjection>),
}

impl ArrayProjection {
    /// Return the projection and its output field. Keep the target's identity but use the
    /// source's Arrow layout and nullability. The Parquet writer enforces the target's
    /// requiredness only where a value is reachable.
    fn plan(
        source: &FieldRef,
        target: &FieldRef,
        match_mode: FieldMatchMode,
    ) -> Result<(Self, FieldRef)> {
        if source.data_type() == target.data_type() {
            let field = if source.is_nullable() == target.is_nullable() {
                target.clone()
            } else {
                Arc::new(target.as_ref().clone().with_nullable(source.is_nullable()))
            };
            return Ok((Self::Identity, field));
        }

        let (projection, data_type) = match (source.data_type(), target.data_type()) {
            (DataType::Struct(source_fields), DataType::Struct(target_fields)) => {
                let mut columns = Vec::with_capacity(target_fields.len());
                let mut fields = Vec::with_capacity(target_fields.len());
                for target_field in target_fields {
                    let index = find_field_index(source_fields, target_field, match_mode)?
                        .ok_or_else(|| {
                            Error::new(
                                ErrorKind::DataInvalid,
                                format!(
                                    "Field {} is missing from struct array for Parquet write",
                                    target_field.name()
                                ),
                            )
                        })?;
                    let (projection, field) =
                        Self::plan(&source_fields[index], target_field, match_mode)?;
                    columns.push((index, projection));
                    fields.push(field);
                }
                (Self::Struct(columns), DataType::Struct(fields.into()))
            }
            (DataType::List(source_element), DataType::List(target_element)) => {
                let (projection, element) = Self::plan(source_element, target_element, match_mode)?;
                (Self::List(Box::new(projection)), DataType::List(element))
            }
            (DataType::Map(source_entries, _), DataType::Map(target_entries, ordered)) => {
                let (projection, entries) = Self::plan(source_entries, target_entries, match_mode)?;
                (
                    Self::Map(Box::new(projection)),
                    DataType::Map(entries, *ordered),
                )
            }
            (source_type, target_type)
                if !target_type.is_nested() && compatible_leaf_types(source_type, target_type) =>
            {
                (Self::Identity, source_type.clone())
            }
            (source_type, target_type) => {
                return Err(Error::new(
                    ErrorKind::DataInvalid,
                    format!(
                        "Cannot project Arrow type {source_type} to {target_type} for Parquet field {}",
                        target.name()
                    ),
                ));
            }
        };
        Ok((
            projection,
            Arc::new(
                target
                    .as_ref()
                    .clone()
                    .with_data_type(data_type)
                    .with_nullable(source.is_nullable()),
            ),
        ))
    }

    fn project(&self, array: &ArrayRef, target: &FieldRef) -> Result<ArrayRef> {
        match self {
            Self::Identity => Ok(array.clone()),
            Self::Struct(columns) => {
                let source = array
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .ok_or_else(|| {
                        Error::new(
                            ErrorKind::DataInvalid,
                            "Expected struct array for Parquet write",
                        )
                    })?;
                let DataType::Struct(target_fields) = target.data_type() else {
                    unreachable!();
                };
                let projected = columns
                    .iter()
                    .zip(target_fields.iter())
                    .map(|((index, projection), field)| {
                        projection.project(source.column(*index), field)
                    })
                    .collect::<Result<Vec<_>>>()?;
                Ok(Arc::new(StructArray::try_new_with_length(
                    target_fields.clone(),
                    projected,
                    source.nulls().cloned(),
                    source.len(),
                )?))
            }
            Self::List(element_projection) => {
                let source = array.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
                    Error::new(
                        ErrorKind::DataInvalid,
                        "Expected list array for Parquet write",
                    )
                })?;
                let DataType::List(target_element) = target.data_type() else {
                    unreachable!();
                };
                let values = element_projection.project(source.values(), target_element)?;
                Ok(Arc::new(ListArray::try_new(
                    target_element.clone(),
                    source.offsets().clone(),
                    values,
                    source.nulls().cloned(),
                )?))
            }
            Self::Map(entries_projection) => {
                let source = array.as_any().downcast_ref::<MapArray>().ok_or_else(|| {
                    Error::new(
                        ErrorKind::DataInvalid,
                        "Expected map array for Parquet write",
                    )
                })?;
                let DataType::Map(target_entries_field, ordered) = target.data_type() else {
                    unreachable!();
                };
                let source_entries: ArrayRef = Arc::new(source.entries().clone());
                let entries = entries_projection.project(&source_entries, target_entries_field)?;
                let entries = entries
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .ok_or_else(|| {
                        Error::new(
                            ErrorKind::Unexpected,
                            "Projected Parquet map entries are not a struct array",
                        )
                    })?
                    .clone();
                Ok(Arc::new(MapArray::try_new(
                    target_entries_field.clone(),
                    source.offsets().clone(),
                    entries,
                    source.nulls().cloned(),
                    *ordered,
                )?))
            }
        }
    }
}

struct BatchProjection {
    source_schema: ArrowSchemaRef,
    projected_schema: ArrowSchemaRef,
    columns: Vec<(usize, ArrayProjection)>,
}

impl BatchProjection {
    fn new(
        source_schema: ArrowSchemaRef,
        logical_schema: &ArrowSchemaRef,
        target_schema: &ArrowSchemaRef,
        match_mode: FieldMatchMode,
    ) -> Result<Self> {
        validate_source_fields_for_parquet_write(
            source_schema.fields(),
            logical_schema.fields(),
            match_mode,
        )?;
        let mut columns = Vec::with_capacity(target_schema.fields().len());
        let mut fields = Vec::with_capacity(target_schema.fields().len());
        for target_field in target_schema.fields() {
            let index = find_field_index(source_schema.fields(), target_field, match_mode)?
                .ok_or_else(|| {
                    Error::new(
                        ErrorKind::DataInvalid,
                        format!(
                            "Field {} is missing from record batch for Parquet write",
                            target_field.name()
                        ),
                    )
                })?;
            let (projection, field) =
                ArrayProjection::plan(&source_schema.fields()[index], target_field, match_mode)?;
            columns.push((index, projection));
            fields.push(field);
        }
        let projected_schema = Arc::new(arrow_schema::Schema::new_with_metadata(
            fields,
            target_schema.metadata().clone(),
        ));
        Ok(Self {
            source_schema,
            projected_schema,
            columns,
        })
    }

    fn project(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        let columns = self
            .columns
            .iter()
            .zip(self.projected_schema.fields().iter())
            .map(|((index, projection), field)| projection.project(batch.column(*index), field))
            .collect::<Result<Vec<_>>>()?;
        let options = RecordBatchOptions::default().with_row_count(Some(batch.num_rows()));
        RecordBatch::try_new_with_options(self.projected_schema.clone(), columns, &options)
            .map_err(Into::into)
    }
}

#[cfg(test)]
fn project_batch_for_parquet_write(
    batch: &RecordBatch,
    logical_schema: ArrowSchemaRef,
    target_schema: ArrowSchemaRef,
    match_mode: FieldMatchMode,
) -> Result<RecordBatch> {
    if batch.schema_ref() == &target_schema {
        return Ok(batch.clone());
    }
    BatchProjection::new(batch.schema(), &logical_schema, &target_schema, match_mode)?
        .project(batch)
}

/// A mapping from Parquet column path names to internal field id
struct IndexByParquetPathName {
    name_to_id: HashMap<String, i32>,

    field_names: Vec<String>,

    field_id: i32,
}

impl IndexByParquetPathName {
    /// Creates a new, empty `IndexByParquetPathName`
    pub fn new() -> Self {
        Self {
            name_to_id: HashMap::new(),
            field_names: Vec::new(),
            field_id: 0,
        }
    }

    /// Retrieves the internal field ID
    pub fn get(&self, name: &str) -> Option<&i32> {
        self.name_to_id.get(name)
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
        self.field_names.push(field.name.to_string());
        self.field_id = field.id;
        Ok(())
    }

    fn after_struct_field(&mut self, _field: &NestedFieldRef) -> Result<()> {
        self.field_names.pop();
        Ok(())
    }

    fn before_list_element(&mut self, field: &NestedFieldRef) -> Result<()> {
        self.field_names.push(format!("list.{}", field.name));
        self.field_id = field.id;
        Ok(())
    }

    fn after_list_element(&mut self, _field: &NestedFieldRef) -> Result<()> {
        self.field_names.pop();
        Ok(())
    }

    fn before_map_key(&mut self, field: &NestedFieldRef) -> Result<()> {
        self.field_names
            .push(format!("{DEFAULT_MAP_FIELD_NAME}.key"));
        self.field_id = field.id;
        Ok(())
    }

    fn after_map_key(&mut self, _field: &NestedFieldRef) -> Result<()> {
        self.field_names.pop();
        Ok(())
    }

    fn before_map_value(&mut self, field: &NestedFieldRef) -> Result<()> {
        self.field_names
            .push(format!("{DEFAULT_MAP_FIELD_NAME}.value"));
        self.field_id = field.id;
        Ok(())
    }

    fn after_map_value(&mut self, _field: &NestedFieldRef) -> Result<()> {
        self.field_names.pop();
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
        let full_name = self.field_names.iter().map(String::as_str).join(".");
        let field_id = self.field_id;
        if let Some(existing_field_id) = self.name_to_id.get(full_name.as_str()) {
            return Err(invalid_data!(
                "Invalid schema: multiple fields for name {full_name}: {field_id} and {existing_field_id}"
            ));
        } else {
            self.name_to_id.insert(full_name, field_id);
        }

        Ok(())
    }

    fn variant(&mut self, _v: &VariantType) -> Result<Self::T> {
        Err(Error::new(
            ErrorKind::FeatureUnsupported,
            "Writing variant columns to Parquet is not supported yet",
        ))
    }
}

/// Writes logical Iceberg Arrow batches to a Parquet file.
///
/// The input batches are matched to the configured Iceberg schema by field ID by default, or by
/// name when configured through [`ParquetWriterBuilder::with_match_mode`]. In ID mode, every input
/// field must contain valid Iceberg field-ID metadata. Fields with
/// [`PrimitiveType::Unknown`] are accepted in logical input batches and omitted from the physical
/// Parquet file.
pub struct ParquetWriter {
    schema: SchemaRef,
    /// Arrow schema converted from the full Iceberg table schema.
    table_arrow_schema: ArrowSchemaRef,
    /// Arrow schema projected to fields with a Parquet physical representation.
    parquet_arrow_schema: ArrowSchemaRef,
    match_mode: FieldMatchMode,
    cached_projection: Option<BatchProjection>,
    output_file: OutputFile,
    inner_writer: Option<AsyncArrowWriter<AsyncFileWriter>>,
    writer_properties: WriterProperties,
    current_row_num: usize,
    nan_value_count_visitor: NanValueCountVisitor,
    key_metadata: Option<StandardKeyMetadata>,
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
                    let parquet_path = column_chunk_metadata.column_descr().path().string();

                    let Some(&field_id) = index_by_parquet_path.get(&parquet_path) else {
                        continue;
                    };

                    *per_col_size.entry(field_id).or_insert(0) +=
                        column_chunk_metadata.compressed_size() as u64;
                    *per_col_val_num.entry(field_id).or_insert(0) +=
                        column_chunk_metadata.num_values() as u64;

                    min_max_agg.update(field_id, column_chunk_metadata)?;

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
    async fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        // Skip empty batch
        if batch.num_rows() == 0 {
            return Ok(());
        }

        let batch = if batch.schema_ref() == &self.parquet_arrow_schema {
            batch.clone()
        } else {
            let source_schema = batch.schema();
            let same_schema = self.cached_projection.as_ref().is_some_and(|projection| {
                Arc::ptr_eq(&projection.source_schema, &source_schema)
                    || projection.source_schema == source_schema
            });
            if !same_schema {
                self.cached_projection = Some(BatchProjection::new(
                    source_schema,
                    &self.table_arrow_schema,
                    &self.parquet_arrow_schema,
                    self.match_mode,
                )?);
            }
            self.cached_projection
                .as_ref()
                .expect("projection initialized above")
                .project(batch)?
        };
        self.nan_value_count_visitor.compute(&batch)?;

        // Lazy initialize the writer
        let writer = if let Some(writer) = &mut self.inner_writer {
            writer
        } else {
            let inner_writer = self.output_file.writer().await?;
            let async_writer = AsyncFileWriter::new(inner_writer);
            let writer = AsyncArrowWriter::try_new(
                async_writer,
                self.parquet_arrow_schema.clone(),
                Some(self.writer_properties.clone()),
            )
            .map_err(|err| {
                Error::new(ErrorKind::Unexpected, "Failed to build parquet writer.")
                    .with_source(err)
            })?;
            self.inner_writer = Some(writer);
            self.inner_writer.as_mut().unwrap()
        };

        writer.write(&batch).await.map_err(|err| {
            Error::new(
                ErrorKind::Unexpected,
                "Failed to write using parquet writer.",
            )
            .with_source(err)
        })?;

        self.current_row_num += batch.num_rows();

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
    use arrow_array::types::{Float32Type, Int8Type, Int32Type, Int64Type};
    use arrow_array::{
        Array, ArrayRef, BooleanArray, Decimal128Array, DictionaryArray, Float32Array,
        Float64Array, Int8Array, Int32Array, Int64Array, ListArray, MapArray, NullArray,
        RecordBatch, StringArray, StringViewArray, StructArray,
    };
    use arrow_buffer::OffsetBuffer;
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
    use crate::arrow::ArrowReaderBuilder;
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

    #[tokio::test]
    async fn test_parquet_writer_accepts_compatible_arrow_layouts() -> Result<()> {
        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::optional(1, "name", PrimitiveType::String).into(),
                    NestedField::optional(2, "value", PrimitiveType::Int).into(),
                ])
                .build()?,
        );
        let logical_schema = schema_to_arrow_schema(&schema)?;
        let value = DictionaryArray::<Int8Type>::try_new(
            Int8Array::from(vec![0_i8, 0]),
            Arc::new(Int32Array::from(vec![42])),
        )?;
        let batch = RecordBatch::try_new(
            Arc::new(arrow_schema::Schema::new(vec![
                logical_schema
                    .field(0)
                    .clone()
                    .with_data_type(DataType::Utf8View),
                logical_schema
                    .field(1)
                    .clone()
                    .with_data_type(value.data_type().clone()),
            ])),
            vec![
                Arc::new(StringViewArray::from(vec!["first", "second"])),
                Arc::new(value),
            ],
        )?;
        let temp_dir = TempDir::new()?;
        let path = temp_dir.path().join("data.parquet");
        let output_file = FileIO::new_with_fs().new_output(path.to_str().unwrap())?;
        let mut writer = ParquetWriterBuilder::new(WriterProperties::default(), schema)
            .build(output_file)
            .await?;
        writer.write(&batch).await?;
        assert_eq!(writer.close().await?.len(), 1);

        let raw = Bytes::from(std::fs::read(path)?);
        let mut reader = ParquetRecordBatchReaderBuilder::try_new(raw)?.build()?;
        let written = reader.next().expect("expected one batch")?;
        assert_eq!(
            written.column(0).as_any().downcast_ref::<StringArray>(),
            Some(&StringArray::from(vec!["first", "second"])),
        );
        assert_eq!(
            written.column(1).as_any().downcast_ref::<Int32Array>(),
            Some(&Int32Array::from(vec![42, 42])),
        );
        assert!(reader.next().is_none());
        Ok(())
    }

    #[tokio::test]
    async fn test_parquet_writer_ignores_unused_nulls_in_required_list_elements() -> Result<()> {
        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::required(
                        1,
                        "list",
                        Type::List(ListType::new(
                            NestedField::list_element(2, PrimitiveType::Int, true).into(),
                        )),
                    )
                    .into(),
                ])
                .build()?,
        );
        let logical_schema = schema_to_arrow_schema(&schema)?;
        let DataType::List(element) = logical_schema.field(0).data_type() else {
            panic!("expected list field");
        };
        let source_element = Arc::new(element.as_ref().clone().with_nullable(true));
        let array = ListArray::try_new(
            source_element,
            OffsetBuffer::new(vec![1_i32, 2].into()),
            Arc::new(Int32Array::from(vec![None, Some(9), None])),
            None,
        )?;
        let batch = RecordBatch::try_new(
            Arc::new(arrow_schema::Schema::new(vec![
                logical_schema
                    .field(0)
                    .clone()
                    .with_data_type(array.data_type().clone()),
            ])),
            vec![Arc::new(array)],
        )?;
        let temp_dir = TempDir::new()?;
        let path = temp_dir.path().join("data.parquet");
        let output_file = FileIO::new_with_fs().new_output(path.to_str().unwrap())?;
        let mut writer = ParquetWriterBuilder::new(WriterProperties::default(), schema)
            .build(output_file)
            .await?;
        writer.write(&batch).await?;
        assert_eq!(writer.close().await?.len(), 1);

        let raw = Bytes::from(std::fs::read(path)?);
        let reader = ParquetRecordBatchReaderBuilder::try_new(raw)?;
        let DataType::List(written_element) = reader.schema().field(0).data_type() else {
            panic!("expected written list field");
        };
        assert!(!written_element.is_nullable());
        let mut reader = reader.build()?;
        let written = reader.next().expect("expected one batch")?;
        let list = written
            .column(0)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        assert_eq!(list.len(), 1);
        assert_eq!(
            list.value(0).as_any().downcast_ref::<Int32Array>(),
            Some(&Int32Array::from(vec![9])),
        );
        assert!(reader.next().is_none());
        Ok(())
    }

    #[tokio::test]
    async fn test_project_batch_for_parquet_omits_unknown_fields() -> Result<()> {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "unknown", PrimitiveType::Unknown).into(),
                NestedField::optional(
                    2,
                    "struct",
                    Type::Struct(StructType::new(vec![
                        NestedField::optional(3, "unknown", PrimitiveType::Unknown).into(),
                        NestedField::optional(4, "known", PrimitiveType::String).into(),
                    ])),
                )
                .into(),
            ])
            .build()
            .unwrap();
        let logical_schema = Arc::new(schema_to_arrow_schema(&schema)?);
        let DataType::Struct(struct_fields) = logical_schema.field(1).data_type() else {
            panic!("expected struct field");
        };
        let struct_fields = Fields::from(vec![
            struct_fields[0].clone(),
            Arc::new(
                struct_fields[1]
                    .as_ref()
                    .clone()
                    .with_data_type(DataType::Utf8View),
            ),
        ]);
        let source_schema = Arc::new(arrow_schema::Schema::new(vec![
            logical_schema.field(0).clone(),
            logical_schema
                .field(1)
                .clone()
                .with_data_type(DataType::Struct(struct_fields.clone())),
        ]));
        let struct_array = Arc::new(StructArray::new(
            struct_fields.clone(),
            vec![
                Arc::new(NullArray::new(2)),
                Arc::new(StringViewArray::from(vec!["first", "second"])),
            ],
            None,
        ));
        let batch = RecordBatch::try_new(source_schema.clone(), vec![
            Arc::new(NullArray::new(2)),
            struct_array,
        ])
        .unwrap();
        let target_schema = Arc::new(schema_to_arrow_schema_for_parquet_write(&schema).unwrap());

        let projected = project_batch_for_parquet_write(
            &batch,
            logical_schema,
            target_schema,
            FieldMatchMode::Id,
        )
        .unwrap();

        assert_eq!(projected.num_rows(), 2);
        assert_eq!(projected.num_columns(), 1);
        let projected_struct = projected
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert_eq!(projected_struct.num_columns(), 1);
        assert_eq!(projected_struct.fields()[0].name(), "known");
        assert_eq!(
            projected_struct.fields()[0].data_type(),
            &DataType::Utf8View
        );

        let mut nan_visitor = NanValueCountVisitor::new();
        nan_visitor.compute(&projected).unwrap();
        assert!(nan_visitor.nan_value_counts.is_empty());

        let temp_dir = TempDir::new()?;
        let path = temp_dir.path().join("data.parquet");
        let output_file = FileIO::new_with_fs().new_output(path.to_str().unwrap())?;
        let mut writer = ParquetWriterBuilder::new(WriterProperties::default(), Arc::new(schema))
            .build(output_file)
            .await?;
        writer.write(&batch).await?;
        assert_eq!(writer.close().await?.len(), 1);

        let raw = Bytes::from(std::fs::read(path)?);
        let reader = ParquetRecordBatchReaderBuilder::try_new(raw)?;
        let footer = reader.metadata().file_metadata();
        assert_eq!(footer.num_rows(), 2);
        assert_eq!(footer.schema_descr().num_columns(), 1);
        assert_eq!(footer.schema_descr().column(0).path().parts(), &[
            "struct", "known"
        ],);
        Ok(())
    }

    #[test]
    fn test_project_batch_for_parquet_honors_name_match_mode() {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "known", PrimitiveType::Int).into(),
            ])
            .build()
            .unwrap();
        let source_schema = Arc::new(arrow_schema::Schema::new(vec![
            Field::new("known", DataType::Int32, true).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                "2".to_string(),
            )])),
        ]));
        let batch = RecordBatch::try_new(source_schema, vec![Arc::new(Int32Array::from(vec![10]))])
            .unwrap();
        let logical_schema = Arc::new(schema_to_arrow_schema(&schema).unwrap());
        let target_schema = Arc::new(schema_to_arrow_schema_for_parquet_write(&schema).unwrap());

        let projected = project_batch_for_parquet_write(
            &batch,
            logical_schema,
            target_schema,
            FieldMatchMode::Name,
        )
        .unwrap();

        assert_eq!(projected.num_columns(), 1);
        let values = projected
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(values.value(0), 10);
    }

    #[test]
    fn test_project_batch_for_parquet_rejects_unexpected_fields() {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "known", PrimitiveType::Int).into(),
                NestedField::optional(
                    2,
                    "struct",
                    Type::Struct(StructType::new(vec![
                        NestedField::optional(3, "unknown", PrimitiveType::Unknown).into(),
                        NestedField::optional(4, "known", PrimitiveType::Int).into(),
                    ])),
                )
                .into(),
            ])
            .build()
            .unwrap();
        let logical_schema = Arc::new(schema_to_arrow_schema(&schema).unwrap());
        let target_schema = Arc::new(schema_to_arrow_schema_for_parquet_write(&schema).unwrap());
        let DataType::Struct(logical_struct_fields) = logical_schema.field(1).data_type() else {
            panic!("expected struct field");
        };
        let logical_struct = Arc::new(StructArray::new(
            logical_struct_fields.clone(),
            vec![
                Arc::new(NullArray::new(1)),
                Arc::new(Int32Array::from(vec![10])),
            ],
            None,
        ));
        let unexpected_field = Field::new("unexpected", DataType::Int32, true).with_metadata(
            HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), "5".to_string())]),
        );

        let top_level_batch = RecordBatch::try_new(
            Arc::new(arrow_schema::Schema::new(vec![
                logical_schema.field(0).clone(),
                logical_schema.field(1).clone(),
                unexpected_field.clone(),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![1])),
                logical_struct.clone(),
                Arc::new(Int32Array::from(vec![20])),
            ],
        )
        .unwrap();

        let mut source_struct_fields: Vec<FieldRef> =
            logical_struct_fields.iter().cloned().collect();
        source_struct_fields.push(Arc::new(unexpected_field));
        let source_struct_fields: Fields = source_struct_fields.into();
        let source_struct = Arc::new(StructArray::new(
            source_struct_fields.clone(),
            vec![
                Arc::new(NullArray::new(1)),
                Arc::new(Int32Array::from(vec![10])),
                Arc::new(Int32Array::from(vec![20])),
            ],
            None,
        ));
        let source_struct_field = logical_schema
            .field(1)
            .clone()
            .with_data_type(DataType::Struct(source_struct_fields));
        let nested_batch = RecordBatch::try_new(
            Arc::new(arrow_schema::Schema::new(vec![
                logical_schema.field(0).clone(),
                source_struct_field,
            ])),
            vec![Arc::new(Int32Array::from(vec![1])), source_struct],
        )
        .unwrap();

        for match_mode in [FieldMatchMode::Id, FieldMatchMode::Name] {
            for batch in [&top_level_batch, &nested_batch] {
                let error = project_batch_for_parquet_write(
                    batch,
                    logical_schema.clone(),
                    target_schema.clone(),
                    match_mode,
                )
                .unwrap_err();
                assert!(
                    error
                        .to_string()
                        .contains("is not present in the configured Iceberg schema"),
                    "unexpected error: {error}"
                );
            }
        }
    }

    #[test]
    fn test_project_batch_for_parquet_validates_list_element_identity() {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::optional(
                    1,
                    "list",
                    Type::List(ListType::new(
                        NestedField::list_element(2, PrimitiveType::Int, false).into(),
                    )),
                )
                .into(),
            ])
            .build()
            .unwrap();
        let logical_schema = Arc::new(schema_to_arrow_schema(&schema).unwrap());
        let target_schema = Arc::new(schema_to_arrow_schema_for_parquet_write(&schema).unwrap());
        let DataType::List(target_element) = logical_schema.field(0).data_type() else {
            panic!("expected list field");
        };
        let elements = [
            (
                Arc::new(
                    Field::new(
                        target_element.name(),
                        target_element.data_type().clone(),
                        target_element.is_nullable(),
                    )
                    .with_metadata(HashMap::from([(
                        PARQUET_FIELD_ID_META_KEY.to_string(),
                        "3".to_string(),
                    )])),
                ),
                FieldMatchMode::Id,
                true,
            ),
            (
                Arc::new(Field::new("item", DataType::Int32, true)),
                FieldMatchMode::Name,
                false,
            ),
        ];

        for (source_element, match_mode, should_fail) in elements {
            let list_parts =
                ListArray::from_iter_primitive::<Int32Type, _, _>([Some(vec![Some(10)])])
                    .into_parts();
            let list_array = Arc::new(ListArray::new(
                source_element.clone(),
                list_parts.1,
                list_parts.2,
                list_parts.3,
            ));
            let source_field = logical_schema
                .field(0)
                .clone()
                .with_data_type(DataType::List(source_element));
            let batch = RecordBatch::try_new(
                Arc::new(arrow_schema::Schema::new(vec![source_field])),
                vec![list_array],
            )
            .unwrap();

            let result = project_batch_for_parquet_write(
                &batch,
                logical_schema.clone(),
                target_schema.clone(),
                match_mode,
            );
            if should_fail {
                let error = result.expect_err("mismatched list element ID must fail");
                assert_eq!(
                    error.message(),
                    "List element field element does not match configured field element for Parquet write"
                );
            } else {
                let projected = result.expect("name mode accepts the Arrow item name");
                assert_eq!(projected.schema(), target_schema);
            }
        }
    }

    #[test]
    fn test_project_batch_for_parquet_rejects_invalid_field_id_metadata() {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "known", PrimitiveType::Int).into(),
            ])
            .build()
            .unwrap();
        let target_schema = Arc::new(schema_to_arrow_schema_for_parquet_write(&schema).unwrap());
        let logical_schema = Arc::new(schema_to_arrow_schema(&schema).unwrap());

        let cases = [
            (
                Field::new("known", DataType::Int32, true),
                "Field id not found in metadata",
            ),
            (
                Field::new("known", DataType::Int32, true).with_metadata(HashMap::from([(
                    PARQUET_FIELD_ID_META_KEY.to_string(),
                    "invalid".to_string(),
                )])),
                "Failed to parse field id",
            ),
        ];

        for (field, expected_message) in cases {
            let batch =
                RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(vec![field])), vec![
                    Arc::new(Int32Array::from(vec![10])),
                ])
                .unwrap();

            let error = project_batch_for_parquet_write(
                &batch,
                logical_schema.clone(),
                target_schema.clone(),
                FieldMatchMode::Id,
            )
            .unwrap_err();
            assert!(
                error.to_string().contains(expected_message),
                "unexpected error: {error}"
            );
        }
    }

    #[tokio::test]
    async fn test_parquet_writer_reuses_projection_after_rejected_batch() -> Result<()> {
        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::optional(1, "known", PrimitiveType::Int).into(),
                    NestedField::optional(2, "unknown", PrimitiveType::Unknown).into(),
                ])
                .build()?,
        );
        let logical_schema = schema_to_arrow_schema(&schema)?;
        let extra = Field::new("extra", DataType::Int32, true).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            "3".to_string(),
        )]));
        let invalid = RecordBatch::try_new(
            Arc::new(arrow_schema::Schema::new(vec![
                logical_schema.field(0).clone(),
                extra,
            ])),
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(Int32Array::from(vec![2])),
            ],
        )?;
        let valid = RecordBatch::try_new(Arc::new(logical_schema), vec![
            Arc::new(Int32Array::from(vec![3])),
            Arc::new(NullArray::new(1)),
        ])?;
        let temp_dir = TempDir::new()?;
        let path = temp_dir.path().join("data.parquet");
        let output_file = FileIO::new_with_fs().new_output(path.to_str().unwrap())?;
        let mut writer = ParquetWriterBuilder::new(WriterProperties::default(), schema)
            .build(output_file)
            .await?;

        let err = writer
            .write(&invalid)
            .await
            .expect_err("extra field must fail");
        assert!(err.message().contains("Field extra is not present"));
        assert_eq!(writer.current_row_num(), 0);
        writer.write(&valid).await?;
        writer.write(&valid).await?;
        assert_eq!(writer.current_row_num(), 2);
        let files = writer.close().await?;
        assert_eq!(files.len(), 1);
        let data_file = files
            .into_iter()
            .next()
            .unwrap()
            .partition(Struct::empty())
            .partition_spec_id(0)
            .build()?;
        assert_eq!(data_file.record_count(), 2);
        Ok(())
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
            ("col0".to_string(), 0),
            ("col1.col_1_5".to_string(), 5),
            ("col1.col_1_6".to_string(), 6),
            ("col2".to_string(), 2),
            ("col3.list.element".to_string(), 7),
            ("col4.col_4_8.col_4_8_9".to_string(), 9),
            ("col5.key_value.key".to_string(), 11),
            ("col5.key_value.value.list.item".to_string(), 13),
        ]);
        let mut visitor = IndexByParquetPathName::new();
        visit_schema(&nested_schema_for_test(), &mut visitor).unwrap();
        assert_eq!(visitor.name_to_id, expect);
    }

    #[test]
    fn test_index_by_parquet_path_variant_is_unsupported() {
        // Writing variant columns to Parquet is not supported yet; indexing a schema that
        // contains one must error rather than silently miss-map columns.
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "v", Type::Variant(VariantType)).into(),
            ])
            .build()
            .unwrap();
        let mut visitor = IndexByParquetPathName::new();
        let err = visit_schema(&schema, &mut visitor).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::FeatureUnsupported, "{err}");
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
        let parquet_schema = parquet::arrow::ArrowSchemaConverter::new()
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
        let parquet_schema = parquet::arrow::ArrowSchemaConverter::new()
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
        let parquet_schema = parquet::arrow::ArrowSchemaConverter::new()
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
