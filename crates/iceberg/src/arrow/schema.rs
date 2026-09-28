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

//! Conversion between Arrow schema and Iceberg schema.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::types::{Decimal128Type, validate_decimal_precision_and_scale};
use arrow_array::{
    BinaryArray, BooleanArray, Date32Array, Datum as ArrowDatum, Decimal128Array,
    FixedSizeBinaryArray, Float32Array, Float64Array, Int32Array, Int64Array, Scalar, StringArray,
    TimestampMicrosecondArray, TimestampNanosecondArray,
};
use arrow_schema::extension::{ExtensionType, Uuid as UuidExtensionType};
use arrow_schema::{
    ArrowError, DataType, Field, FieldRef, Fields, Schema as ArrowSchema, TimeUnit,
};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use parquet::file::statistics::Statistics;
use parquet_geospatial::{WkbEdges, WkbMetadata, WkbType, WkbTypeHint};
use uuid::Uuid;

use crate::error::{Result, invalid_data};
use crate::spec::decimal_utils::i128_from_be_bytes;
use crate::spec::geospatial::EdgeInterpolationAlgorithm;
use crate::spec::{
    Datum, FIRST_FIELD_ID, GeographyType, GeometryType, LIST_FIELD_NAME, ListType,
    MAP_KEY_FIELD_NAME, MAP_VALUE_FIELD_NAME, MapType, NestedField, NestedFieldRef,
    PrimitiveLiteral, PrimitiveType, Schema, SchemaVisitor, StructType, Type, VariantType,
};
use crate::{Error, ErrorKind};

/// When iceberg map type convert to Arrow map type, the default map field name is "key_value".
pub const DEFAULT_MAP_FIELD_NAME: &str = "key_value";
/// UTC time zone for Arrow timestamp type.
pub const UTC_TIME_ZONE: &str = "+00:00";
const UNSET_GEOSPATIAL_CRS: &str = "srid:0";

/// The canonical Arrow [`arrow.parquet.variant`] extension type.
///
/// Iceberg stores a Variant as a `Struct { metadata: Binary, value: Binary }`. Attaching this
/// extension type to the enclosing field marks that struct as a single logical Variant value,
/// so Arrow consumers treat it as a Variant rather than an anonymous struct. It carries no
/// metadata.
///
/// [`arrow.parquet.variant`]: https://arrow.apache.org/docs/format/CanonicalExtensions.html#parquet-variant
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct VariantExtensionType;

impl ExtensionType for VariantExtensionType {
    const NAME: &'static str = "arrow.parquet.variant";

    type Metadata = ();

    fn metadata(&self) -> &Self::Metadata {
        &()
    }

    fn serialize_metadata(&self) -> Option<String> {
        None
    }

    fn deserialize_metadata(
        metadata: Option<&str>,
    ) -> std::result::Result<Self::Metadata, ArrowError> {
        match metadata {
            None | Some("") => Ok(()),
            Some(other) => Err(ArrowError::InvalidArgumentError(format!(
                "arrow.parquet.variant extension type takes no metadata, got {other:?}"
            ))),
        }
    }

    fn supports_data_type(&self, data_type: &DataType) -> std::result::Result<(), ArrowError> {
        match data_type {
            DataType::Struct(_) => Ok(()),
            other => Err(ArrowError::InvalidArgumentError(format!(
                "arrow.parquet.variant extension type requires a Struct storage type, got {other}"
            ))),
        }
    }

    fn try_new(
        data_type: &DataType,
        _metadata: Self::Metadata,
    ) -> std::result::Result<Self, ArrowError> {
        Self.supports_data_type(data_type)?;
        Ok(Self)
    }
}

/// Whether `field` carries the [`VariantExtensionType`].
pub(crate) fn is_variant_field(field: &Field) -> bool {
    field.extension_type_name() == Some(VariantExtensionType::NAME)
}

/// Whether `data_type` can hold a variant's `metadata` or `value` bytes.
fn is_variant_binary(data_type: &DataType) -> bool {
    match data_type {
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => true,
        DataType::Dictionary(_, value_type) => is_variant_binary(value_type),
        _ => false,
    }
}

/// Makes sure that `field` stores a variant as a group with a required `metadata` and a
/// `value`. A shredded group also has a `typed_value`, and can omit `value`. The function
/// finds the fields by name.
///
/// # Errors
///
/// Returns `DataInvalid` if the group has a different layout. The function does not examine
/// the contents of `typed_value`. The reader examines them when it unshreds the rows.
pub(crate) fn validate_variant_storage(field: &Field, variant_field_id: i32) -> Result<()> {
    let invalid = |problem: String| {
        invalid_data!(
            "Variant column `{}` (field id {variant_field_id}) {problem}",
            field.name()
        )
    };
    let DataType::Struct(subfields) = field.data_type() else {
        return Err(invalid(format!(
            "must be stored as a group, found {}",
            field.data_type()
        )));
    };
    let shredded = subfields.find("typed_value").is_some();
    for name in ["metadata", "value"] {
        match subfields.find(name) {
            Some((_, subfield)) if !is_variant_binary(subfield.data_type()) => {
                return Err(invalid(format!(
                    "has a non-binary `{name}` field: {}",
                    subfield.data_type()
                )));
            }
            // The Parquet and Arrow variant specs require `metadata`, and the table type reads
            // it as non-nullable.
            Some((_, subfield)) if name == "metadata" && subfield.is_nullable() => {
                return Err(invalid(
                    "has an optional `metadata` field, which must be required".to_string(),
                ));
            }
            Some(_) => {}
            // The shredding spec lets a writer omit `value` if `typed_value` holds all values.
            None if shredded && name == "value" => {}
            None => return Err(invalid(format!("is missing the `{name}` field"))),
        }
    }
    let known = ["metadata", "value", "typed_value"]
        .into_iter()
        .filter(|name| subfields.find(name).is_some())
        .count();
    if subfields.len() != known {
        let names = if shredded {
            "`metadata`, `value` and `typed_value`"
        } else {
            "`metadata` and `value`"
        };
        return Err(invalid(format!("has fields other than {names}")));
    }
    Ok(())
}

fn to_arrow_wkb_edges(algorithm: EdgeInterpolationAlgorithm) -> WkbEdges {
    match algorithm {
        EdgeInterpolationAlgorithm::Spherical => WkbEdges::Spherical,
        EdgeInterpolationAlgorithm::Vincenty => WkbEdges::Vincenty,
        EdgeInterpolationAlgorithm::Thomas => WkbEdges::Thomas,
        EdgeInterpolationAlgorithm::Andoyer => WkbEdges::Andoyer,
        EdgeInterpolationAlgorithm::Karney => WkbEdges::Karney,
    }
}

impl From<WkbEdges> for EdgeInterpolationAlgorithm {
    fn from(edges: WkbEdges) -> Self {
        match edges {
            WkbEdges::Spherical => Self::Spherical,
            WkbEdges::Vincenty => Self::Vincenty,
            WkbEdges::Thomas => Self::Thomas,
            WkbEdges::Andoyer => Self::Andoyer,
            WkbEdges::Karney => Self::Karney,
        }
    }
}

fn iceberg_crs_from_wkb_metadata(metadata: &WkbMetadata) -> Result<String> {
    match metadata.crs.as_ref() {
        None => Ok(UNSET_GEOSPATIAL_CRS.to_string()),
        Some(serde_json::Value::String(crs)) => Ok(crs.clone()),
        Some(serde_json::Value::Object(crs)) => {
            let id = crs.get("id");
            let authority = id
                .and_then(|id| id.get("authority"))
                .and_then(serde_json::Value::as_str)
                .filter(|authority| !authority.is_empty());
            let code = match id.and_then(|id| id.get("code")) {
                Some(serde_json::Value::String(code)) => Some(code.clone()),
                Some(serde_json::Value::Number(code)) => Some(code.to_string()),
                _ => None,
            };

            match (authority, code) {
                (Some(authority), Some(code)) => Ok(format!("{authority}:{code}")),
                _ => Err(Error::new(
                    ErrorKind::DataInvalid,
                    "Cannot determine Iceberg geospatial type from PROJJSON CRS without an embedded authority/code",
                )),
            }
        }
        Some(_) => Err(Error::new(
            ErrorKind::DataInvalid,
            "Geospatial CRS metadata must be a string or PROJJSON object",
        )),
    }
}

fn arrow_crs_from_iceberg(crs: &str) -> Option<&str> {
    (!crs.eq_ignore_ascii_case(UNSET_GEOSPATIAL_CRS)).then_some(crs)
}

/// A post order arrow schema visitor.
///
/// For order of methods called, please refer to the internal `visit_schema` function.
pub trait ArrowSchemaVisitor {
    /// Return type of this visitor on arrow field.
    type T;

    /// Return type of this visitor on arrow schema.
    type U;

    /// Called before each field of the schema or of a struct, whatever its type.
    /// List elements and map keys and values use [`Self::before_list_element`],
    /// [`Self::before_map_key`] and [`Self::before_map_value`] instead.
    fn before_field(&mut self, _field: &FieldRef) -> Result<()> {
        Ok(())
    }

    /// Called after each field of the schema or of a struct, whatever its type.
    /// List elements and map keys and values use [`Self::after_list_element`],
    /// [`Self::after_map_key`] and [`Self::after_map_value`] instead.
    fn after_field(&mut self, _field: &FieldRef) -> Result<()> {
        Ok(())
    }

    /// Called before list element.
    fn before_list_element(&mut self, _field: &FieldRef) -> Result<()> {
        Ok(())
    }

    /// Called after list element.
    fn after_list_element(&mut self, _field: &FieldRef) -> Result<()> {
        Ok(())
    }

    /// Called before map key.
    fn before_map_key(&mut self, _field: &FieldRef) -> Result<()> {
        Ok(())
    }

    /// Called after map key.
    fn after_map_key(&mut self, _field: &FieldRef) -> Result<()> {
        Ok(())
    }

    /// Called before map value.
    fn before_map_value(&mut self, _field: &FieldRef) -> Result<()> {
        Ok(())
    }

    /// Called after map value.
    fn after_map_value(&mut self, _field: &FieldRef) -> Result<()> {
        Ok(())
    }

    /// Called after schema's type visited.
    fn schema(&mut self, schema: &ArrowSchema, values: Vec<Self::T>) -> Result<Self::U>;

    /// Called after struct's fields visited.
    fn r#struct(&mut self, fields: &Fields, results: Vec<Self::T>) -> Result<Self::T>;

    /// Called after list fields visited.
    fn list(&mut self, list: &DataType, value: Self::T) -> Result<Self::T>;

    /// Called after map's key and value fields visited.
    fn map(&mut self, map: &DataType, key_value: Self::T, value: Self::T) -> Result<Self::T>;

    /// Called when see a primitive type.
    fn primitive(&mut self, p: &DataType) -> Result<Self::T>;

    /// Called when a field carries the `arrow.parquet.variant` extension type.
    ///
    /// The default treats the variant as its underlying Arrow struct storage: it
    /// re-enters normal traversal, preserving the behavior of visitors that don't
    /// special-case variants. A visitor that produces Iceberg types (or otherwise
    /// needs variant identity) should override this to fold the struct into a
    /// single logical variant.
    ///
    /// Takes the `&FieldRef` rather than a `&DataType` because the variant signal
    /// lives on the field's metadata, not on its data type.
    fn variant(&mut self, field: &FieldRef) -> Result<Self::T>
    where Self: Sized {
        visit_type(field.data_type(), self)
    }

    /// Called when a field carries the `arrow.uuid` extension type.
    ///
    /// The default treats the field as its underlying Arrow storage, preserving
    /// the behavior of visitors that don't special-case UUIDs. A visitor that
    /// produces Iceberg types should override this to fold the storage into a
    /// single logical UUID.
    ///
    /// Takes the `&FieldRef` rather than a `&DataType` because the UUID signal
    /// lives on the field's metadata, not on its data type.
    fn uuid(&mut self, field: &FieldRef) -> Result<Self::T>
    where Self: Sized {
        visit_type(field.data_type(), self)
    }
}

/// Visiting a type in post order.
fn visit_type<V: ArrowSchemaVisitor>(r#type: &DataType, visitor: &mut V) -> Result<V::T> {
    match r#type {
        p if p.is_primitive()
            || matches!(
                p,
                DataType::Boolean
                    | DataType::Utf8
                    | DataType::LargeUtf8
                    | DataType::Utf8View
                    | DataType::Null
                    | DataType::Binary
                    | DataType::LargeBinary
                    | DataType::BinaryView
                    | DataType::FixedSizeBinary(_)
            ) =>
        {
            visitor.primitive(p)
        }
        DataType::List(element_field) => visit_list(r#type, element_field, visitor),
        DataType::LargeList(element_field) => visit_list(r#type, element_field, visitor),
        DataType::ListView(element_field) | DataType::LargeListView(element_field) => {
            visit_list(r#type, element_field, visitor)
        }
        DataType::FixedSizeList(element_field, _) => visit_list(r#type, element_field, visitor),
        DataType::Map(field, _) => match field.data_type() {
            DataType::Struct(fields) => {
                if fields.len() != 2 {
                    return Err(invalid_data!("Map field must have exactly 2 fields"));
                }

                let key_field = &fields[0];
                let value_field = &fields[1];

                let key_result = {
                    visitor.before_map_key(key_field)?;
                    let ret = visit_field(key_field, visitor)?;
                    visitor.after_map_key(key_field)?;
                    ret
                };

                let value_result = {
                    visitor.before_map_value(value_field)?;
                    let ret = visit_field(value_field, visitor)?;
                    visitor.after_map_value(value_field)?;
                    ret
                };

                visitor.map(r#type, key_result, value_result)
            }
            _ => Err(invalid_data!("Map field must have struct type")),
        },
        DataType::Struct(fields) => visit_struct(fields, visitor),
        DataType::Dictionary(_key_type, value_type) => visit_type(value_type, visitor),
        other => Err(invalid_data!("Cannot visit Arrow data type: {other}")),
    }
}

/// Dispatch a field, and fold it into following extension types when carried:
///  - `arrow.parquet.variant` -- fold into a variant,
///  - `arrow.uuid` -- fold it into a UUID type,
///  - and in all other cases we visit it's data.
fn visit_field<V: ArrowSchemaVisitor>(field: &FieldRef, visitor: &mut V) -> Result<V::T> {
    if field.extension_type_name() == Some(VariantExtensionType::NAME) {
        visitor.variant(field)
    } else if field.extension_type_name() == Some(UuidExtensionType::NAME) {
        visitor.uuid(field)
    } else {
        visit_type(field.data_type(), visitor)
    }
}

/// Visit list types in post order.
fn visit_list<V: ArrowSchemaVisitor>(
    data_type: &DataType,
    element_field: &FieldRef,
    visitor: &mut V,
) -> Result<V::T> {
    visitor.before_list_element(element_field)?;
    let value = visit_field(element_field, visitor)?;
    visitor.after_list_element(element_field)?;
    visitor.list(data_type, value)
}

/// Visit struct type in post order.
fn visit_struct<V: ArrowSchemaVisitor>(fields: &Fields, visitor: &mut V) -> Result<V::T> {
    let mut results = Vec::with_capacity(fields.len());
    for field in fields {
        visitor.before_field(field)?;
        let result = visit_field(field, visitor)?;
        visitor.after_field(field)?;
        results.push(result);
    }

    visitor.r#struct(fields, results)
}

/// Visit schema in post order.
pub(crate) fn visit_schema<V: ArrowSchemaVisitor>(
    schema: &ArrowSchema,
    visitor: &mut V,
) -> Result<V::U> {
    let mut results = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        visitor.before_field(field)?;
        let result = visit_field(field, visitor)?;
        visitor.after_field(field)?;
        results.push(result);
    }
    visitor.schema(schema, results)
}

/// Convert Arrow schema to Iceberg schema.
///
/// Iceberg schema fields require a unique field id, and this function assumes that each field
/// in the provided Arrow schema contains a field id in its metadata. If the metadata is missing
/// or the field id is not set, the conversion will fail
pub fn arrow_schema_to_schema(schema: &ArrowSchema) -> Result<Schema> {
    let mut visitor = ArrowSchemaConverter::new();
    visit_schema(schema, &mut visitor)
}

/// Convert Arrow schema to Iceberg schema with automatically assigned field IDs.
///
/// Unlike [`arrow_schema_to_schema`], this function does not require field IDs in the Arrow
/// schema metadata. Instead, it automatically assigns unique field IDs starting from 1,
/// following Iceberg's field ID assignment rules.
///
/// This is useful when converting Arrow schemas that don't originate from Iceberg tables,
/// such as schemas from DataFusion or other Arrow-based systems.
pub fn arrow_schema_to_schema_auto_assign_ids(schema: &ArrowSchema) -> Result<Schema> {
    let mut visitor = ArrowSchemaConverter::new_with_field_ids_from(FIRST_FIELD_ID);
    visit_schema(schema, &mut visitor)
}

/// Convert Arrow type to iceberg type.
pub fn arrow_type_to_type(ty: &DataType) -> Result<Type> {
    let mut visitor = ArrowSchemaConverter::new();
    visit_type(ty, &mut visitor)
}

const ARROW_FIELD_DOC_KEY: &str = "doc";

pub(super) fn try_get_field_id_from_metadata(field: &Field) -> Result<Option<i32>> {
    field
        .metadata()
        .get(PARQUET_FIELD_ID_META_KEY)
        .map(|value| {
            value.parse::<i32>().map_err(|e| {
                invalid_data!("Failed to parse field id")
                    .with_context("value", value)
                    .with_source(e)
            })
        })
        .transpose()
}

pub(crate) fn get_field_id_from_metadata(field: &Field) -> Result<i32> {
    try_get_field_id_from_metadata(field)?
        .ok_or_else(|| invalid_data!("Field id not found in metadata"))
}

fn get_field_doc(field: &FieldRef) -> Option<String> {
    if let Some(value) = field.metadata().get(ARROW_FIELD_DOC_KEY) {
        return Some(value.clone());
    }
    None
}

struct ArrowSchemaConverter {
    /// When set, the schema builder will reassign field IDs starting from this value
    /// using level-order traversal (breadth-first).
    reassign_field_ids_from: Option<i32>,
    /// Generates unique placeholder IDs for fields before reassignment.
    /// Required because `ReassignFieldIds` builds an old-to-new ID mapping
    /// that expects unique input IDs.
    next_field_id: i32,
}

impl ArrowSchemaConverter {
    fn new() -> Self {
        Self {
            reassign_field_ids_from: None,
            next_field_id: 0,
        }
    }

    fn new_with_field_ids_from(start_from: i32) -> Self {
        Self {
            reassign_field_ids_from: Some(start_from),
            next_field_id: 0,
        }
    }

    fn get_field_id(&mut self, field: &FieldRef) -> Result<i32> {
        if self.reassign_field_ids_from.is_some() {
            // Field IDs will be reassigned by the schema builder.
            // We need unique temporary IDs because ReassignFieldIds builds an
            // old->new ID mapping that requires unique input IDs.
            let temp_id = self.next_field_id;
            self.next_field_id += 1;
            Ok(temp_id)
        } else {
            // Get field ID from arrow field metadata
            get_field_id_from_metadata(field)
        }
    }

    fn convert_fields(
        &mut self,
        fields: &Fields,
        field_results: &[Type],
    ) -> Result<Vec<NestedFieldRef>> {
        let mut results = Vec::with_capacity(fields.len());
        for i in 0..fields.len() {
            let field = &fields[i];
            let field_type = self.apply_arrow_extension(field, field_results[i].clone())?;
            let id = self.get_field_id(field)?;
            let doc = get_field_doc(field);
            let nested_field = NestedField {
                id,
                doc,
                name: field.name().clone(),
                required: !field.is_nullable(),
                field_type: Box::new(field_type),
                initial_default: None,
                write_default: None,
            };
            results.push(Arc::new(nested_field));
        }
        Ok(results)
    }

    fn apply_arrow_extension(&self, arrow_field: &FieldRef, iceberg_type: Type) -> Result<Type> {
        if arrow_field.extension_type_name() != Some(WkbType::NAME) {
            return Ok(iceberg_type);
        }

        if !matches!(&iceberg_type, Type::Primitive(PrimitiveType::Binary)) {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                format!(
                    "WKB extension type on field {} requires binary storage, got {iceberg_type}",
                    arrow_field.name()
                ),
            ));
        }

        let wkb_type = arrow_field.try_extension_type::<WkbType>().map_err(|err| {
            Error::new(
                ErrorKind::DataInvalid,
                format!(
                    "Invalid geospatial Arrow extension metadata for field {}",
                    arrow_field.name()
                ),
            )
            .with_source(err)
        })?;

        let crs = iceberg_crs_from_wkb_metadata(wkb_type.metadata())?;

        match wkb_type.metadata().type_hint() {
            WkbTypeHint::Geometry => Ok(Type::Primitive(PrimitiveType::Geometry(
                GeometryType::new(Some(crs))?,
            ))),
            WkbTypeHint::Geography => Ok(Type::Primitive(PrimitiveType::Geography(
                GeographyType::new(
                    Some(crs),
                    wkb_type
                        .metadata()
                        .algorithm
                        .unwrap_or(WkbEdges::Spherical)
                        .into(),
                )?,
            ))),
        }
    }
}

impl ArrowSchemaVisitor for ArrowSchemaConverter {
    type T = Type;
    type U = Schema;

    fn schema(&mut self, schema: &ArrowSchema, values: Vec<Self::T>) -> Result<Self::U> {
        let fields = self.convert_fields(schema.fields(), &values)?;
        let mut builder = Schema::builder().with_fields(fields);
        if let Some(start_from) = self.reassign_field_ids_from {
            builder = builder.with_reassigned_field_ids(start_from)
        }
        builder.build()
    }

    fn r#struct(&mut self, fields: &Fields, results: Vec<Self::T>) -> Result<Self::T> {
        let fields = self.convert_fields(fields, &results)?;
        Ok(Type::Struct(StructType::new(fields)))
    }

    fn list(&mut self, list: &DataType, value: Self::T) -> Result<Self::T> {
        let element_field = match list {
            DataType::List(element_field)
            | DataType::LargeList(element_field)
            | DataType::ListView(element_field)
            | DataType::LargeListView(element_field) => element_field,
            DataType::FixedSizeList(element_field, _) => element_field,
            _ => {
                return Err(invalid_data!("List type must have list data type"));
            }
        };

        let value = self.apply_arrow_extension(element_field, value)?;
        let id = self.get_field_id(element_field)?;
        let doc = get_field_doc(element_field);
        let mut element_field =
            NestedField::list_element(id, value.clone(), !element_field.is_nullable());
        if let Some(doc) = doc {
            element_field = element_field.with_doc(doc);
        }
        let element_field = Arc::new(element_field);
        Ok(Type::List(ListType { element_field }))
    }

    fn map(&mut self, map: &DataType, key_value: Self::T, value: Self::T) -> Result<Self::T> {
        match map {
            DataType::Map(field, _) => match field.data_type() {
                DataType::Struct(fields) => {
                    if fields.len() != 2 {
                        return Err(invalid_data!("Map field must have exactly 2 fields"));
                    }

                    let key_field = &fields[0];
                    let value_field = &fields[1];
                    let key_value = self.apply_arrow_extension(key_field, key_value)?;
                    let value = self.apply_arrow_extension(value_field, value)?;

                    let key_id = self.get_field_id(key_field)?;
                    let key_doc = get_field_doc(key_field);
                    let mut key_field = NestedField::map_key_element(key_id, key_value.clone());
                    if let Some(doc) = key_doc {
                        key_field = key_field.with_doc(doc);
                    }
                    let key_field = Arc::new(key_field);

                    let value_id = self.get_field_id(value_field)?;
                    let value_doc = get_field_doc(value_field);
                    let mut value_field = NestedField::map_value_element(
                        value_id,
                        value.clone(),
                        !value_field.is_nullable(),
                    );
                    if let Some(doc) = value_doc {
                        value_field = value_field.with_doc(doc);
                    }
                    let value_field = Arc::new(value_field);

                    Ok(Type::Map(MapType {
                        key_field,
                        value_field,
                    }))
                }
                _ => Err(invalid_data!("Map field must have struct type")),
            },
            _ => Err(invalid_data!("Map type must have map data type")),
        }
    }

    fn primitive(&mut self, p: &DataType) -> Result<Self::T> {
        match p {
            DataType::Null => Ok(Type::Primitive(PrimitiveType::Unknown)),
            DataType::Boolean => Ok(Type::Primitive(PrimitiveType::Boolean)),
            DataType::Int8 | DataType::Int16 | DataType::Int32 => {
                Ok(Type::Primitive(PrimitiveType::Int))
            }
            DataType::UInt8 | DataType::UInt16 => Ok(Type::Primitive(PrimitiveType::Int)),
            DataType::UInt32 => Ok(Type::Primitive(PrimitiveType::Long)),
            DataType::Int64 => Ok(Type::Primitive(PrimitiveType::Long)),
            DataType::UInt64 => {
                // Block uint64 - no safe casting option
                Err(invalid_data!(
                    "UInt64 is not supported. Use Int64 for values ≤ 9,223,372,036,854,775,807 or Decimal(20,0) for full uint64 range."
                ))
            }
            DataType::Float32 => Ok(Type::Primitive(PrimitiveType::Float)),
            DataType::Float64 => Ok(Type::Primitive(PrimitiveType::Double)),
            DataType::Decimal128(p, s) => Type::decimal(*p as u32, *s as u32)
                .map_err(|e| invalid_data!("Failed to create decimal type").with_source(e)),
            DataType::Date32 => Ok(Type::Primitive(PrimitiveType::Date)),
            DataType::Time64(unit) if unit == &TimeUnit::Microsecond => {
                Ok(Type::Primitive(PrimitiveType::Time))
            }
            DataType::Timestamp(unit, None) if unit == &TimeUnit::Microsecond => {
                Ok(Type::Primitive(PrimitiveType::Timestamp))
            }
            DataType::Timestamp(unit, None) if unit == &TimeUnit::Nanosecond => {
                Ok(Type::Primitive(PrimitiveType::TimestampNs))
            }
            DataType::Timestamp(unit, Some(zone))
                if unit == &TimeUnit::Microsecond
                    && (zone.as_ref() == "UTC" || zone.as_ref() == "+00:00") =>
            {
                Ok(Type::Primitive(PrimitiveType::Timestamptz))
            }
            DataType::Timestamp(unit, Some(zone))
                if unit == &TimeUnit::Nanosecond
                    && (zone.as_ref() == "UTC" || zone.as_ref() == "+00:00") =>
            {
                Ok(Type::Primitive(PrimitiveType::TimestamptzNs))
            }
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
                Ok(Type::Primitive(PrimitiveType::Binary))
            }
            DataType::FixedSizeBinary(width) => {
                Ok(Type::Primitive(PrimitiveType::Fixed(*width as u64)))
            }
            DataType::Utf8View | DataType::Utf8 | DataType::LargeUtf8 => {
                Ok(Type::Primitive(PrimitiveType::String))
            }
            _ => Err(invalid_data!("Unsupported Arrow data type: {p}")),
        }
    }

    fn variant(&mut self, field: &FieldRef) -> Result<Self::T> {
        // The extension may only sit on struct storage (mirrors
        // `VariantExtensionType::supports_data_type`).
        if !matches!(field.data_type(), DataType::Struct(_)) {
            return Err(invalid_data!(
                "arrow.parquet.variant extension requires Struct storage"
            ));
        }
        // Fold the whole struct into a single logical variant without descending:
        // the storage sub-fields carry no Iceberg field id, so visiting them would
        // fail. The enclosing field's own id is read by the caller.
        Ok(Type::Variant(VariantType))
    }

    fn uuid(&mut self, field: &FieldRef) -> Result<Self::T> {
        // The extension expects a fixed size binary.
        // See: Apache Arrow spec https://arrow.apache.org/docs/format/CanonicalExtensions.html#uuid
        let field_data_type = field.data_type();
        let expected_data_type = DataType::FixedSizeBinary(16);
        if *field_data_type != expected_data_type {
            let error_message = format!(
                "{} extension requires {expected_data_type} storage, found {field_data_type}",
                UuidExtensionType::NAME,
            );

            return Err(Error::new(ErrorKind::DataInvalid, error_message));
        }

        Ok(Type::Primitive(PrimitiveType::Uuid))
    }
}

struct ToArrowSchemaConverter;

enum ArrowSchemaOrFieldOrType {
    Schema(ArrowSchema),
    Field(Field),
    Type(DataType),
}

impl SchemaVisitor for ToArrowSchemaConverter {
    type T = ArrowSchemaOrFieldOrType;

    fn schema(
        &mut self,
        _schema: &Schema,
        value: ArrowSchemaOrFieldOrType,
    ) -> Result<ArrowSchemaOrFieldOrType> {
        let struct_type = match value {
            ArrowSchemaOrFieldOrType::Type(DataType::Struct(fields)) => fields,
            _ => unreachable!(),
        };
        Ok(ArrowSchemaOrFieldOrType::Schema(ArrowSchema::new(
            struct_type,
        )))
    }

    fn field(
        &mut self,
        field: &NestedFieldRef,
        value: ArrowSchemaOrFieldOrType,
    ) -> Result<ArrowSchemaOrFieldOrType> {
        let ty = match value {
            ArrowSchemaOrFieldOrType::Type(ty) => ty,
            _ => unreachable!(),
        };
        let metadata = if let Some(doc) = &field.doc {
            HashMap::from([
                (PARQUET_FIELD_ID_META_KEY.to_string(), field.id.to_string()),
                (ARROW_FIELD_DOC_KEY.to_string(), doc.clone()),
            ])
        } else {
            HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), field.id.to_string())])
        };
        let mut arrow_field =
            Field::new(field.name.clone(), ty, !field.required).with_metadata(metadata);

        match field.field_type.as_ref() {
            Type::Variant(_) => {
                // A variant column's storage is a struct; tag the field with the canonical
                // `arrow.parquet.variant` extension type so consumers read it as a Variant, not a struct.
                arrow_field.try_with_extension_type(VariantExtensionType)?;
            }
            Type::Primitive(PrimitiveType::Uuid) => {
                // Preserve the canonical UUID extension on its FixedSizeBinary(16) storage.
                arrow_field.try_with_extension_type(UuidExtensionType)?;
            }
            Type::Primitive(PrimitiveType::Geometry(geometry)) => {
                let metadata = WkbMetadata::new(arrow_crs_from_iceberg(geometry.crs()), None);
                arrow_field.try_with_extension_type(WkbType::new(Some(metadata)))?;
            }
            Type::Primitive(PrimitiveType::Geography(geography)) => {
                let metadata = WkbMetadata::new(
                    arrow_crs_from_iceberg(geography.crs()),
                    Some(to_arrow_wkb_edges(geography.algorithm())),
                );
                arrow_field.try_with_extension_type(WkbType::new(Some(metadata)))?;
            }
            _ => {}
        }

        Ok(ArrowSchemaOrFieldOrType::Field(arrow_field))
    }

    fn r#struct(
        &mut self,
        _: &StructType,
        results: Vec<ArrowSchemaOrFieldOrType>,
    ) -> Result<ArrowSchemaOrFieldOrType> {
        let fields = results
            .into_iter()
            .map(|result| match result {
                ArrowSchemaOrFieldOrType::Field(field) => field,
                _ => unreachable!(),
            })
            .collect();
        Ok(ArrowSchemaOrFieldOrType::Type(DataType::Struct(fields)))
    }

    fn list(&mut self, list: &ListType, value: ArrowSchemaOrFieldOrType) -> Result<Self::T> {
        // `field` already carries the element's field id, doc, and — for a variant element —
        // the arrow.parquet.variant extension type. Don't overwrite its metadata here (doing so
        // would drop the extension type for `list<variant>`).
        let field = match self.field(&list.element_field, value)? {
            ArrowSchemaOrFieldOrType::Field(field) => field,
            _ => unreachable!(),
        };
        Ok(ArrowSchemaOrFieldOrType::Type(DataType::List(Arc::new(
            field,
        ))))
    }

    fn map(
        &mut self,
        map: &MapType,
        key_value: ArrowSchemaOrFieldOrType,
        value: ArrowSchemaOrFieldOrType,
    ) -> Result<ArrowSchemaOrFieldOrType> {
        let key_field = match self.field(&map.key_field, key_value)? {
            ArrowSchemaOrFieldOrType::Field(field) => field,
            _ => unreachable!(),
        };
        let value_field = match self.field(&map.value_field, value)? {
            ArrowSchemaOrFieldOrType::Field(field) => field,
            _ => unreachable!(),
        };
        let field = Field::new(
            DEFAULT_MAP_FIELD_NAME,
            DataType::Struct(vec![key_field, value_field].into()),
            // Map field is always not nullable
            false,
        );

        Ok(ArrowSchemaOrFieldOrType::Type(DataType::Map(
            field.into(),
            false,
        )))
    }

    fn primitive(&mut self, p: &PrimitiveType) -> Result<ArrowSchemaOrFieldOrType> {
        match p {
            PrimitiveType::Unknown => Ok(ArrowSchemaOrFieldOrType::Type(DataType::Null)),
            PrimitiveType::Boolean => Ok(ArrowSchemaOrFieldOrType::Type(DataType::Boolean)),
            PrimitiveType::Int => Ok(ArrowSchemaOrFieldOrType::Type(DataType::Int32)),
            PrimitiveType::Long => Ok(ArrowSchemaOrFieldOrType::Type(DataType::Int64)),
            PrimitiveType::Float => Ok(ArrowSchemaOrFieldOrType::Type(DataType::Float32)),
            PrimitiveType::Double => Ok(ArrowSchemaOrFieldOrType::Type(DataType::Float64)),
            PrimitiveType::Decimal { precision, scale } => {
                let (precision, scale) = {
                    let precision: u8 = precision.to_owned().try_into().map_err(|err| {
                        invalid_data!("incompatible precision for decimal type convert")
                            .with_source(err)
                    })?;
                    let scale = scale.to_owned().try_into().map_err(|err| {
                        invalid_data!("incompatible scale for decimal type convert")
                            .with_source(err)
                    })?;
                    (precision, scale)
                };
                validate_decimal_precision_and_scale::<Decimal128Type>(precision, scale).map_err(
                    |err| {
                        invalid_data!("incompatible precision and scale for decimal type convert")
                            .with_source(err)
                    },
                )?;
                Ok(ArrowSchemaOrFieldOrType::Type(DataType::Decimal128(
                    precision, scale,
                )))
            }
            PrimitiveType::Date => Ok(ArrowSchemaOrFieldOrType::Type(DataType::Date32)),
            PrimitiveType::Time => Ok(ArrowSchemaOrFieldOrType::Type(DataType::Time64(
                TimeUnit::Microsecond,
            ))),
            PrimitiveType::Timestamp => Ok(ArrowSchemaOrFieldOrType::Type(DataType::Timestamp(
                TimeUnit::Microsecond,
                None,
            ))),
            PrimitiveType::Timestamptz => Ok(ArrowSchemaOrFieldOrType::Type(
                // Timestampz always stored as UTC
                DataType::Timestamp(TimeUnit::Microsecond, Some(UTC_TIME_ZONE.into())),
            )),
            PrimitiveType::TimestampNs => Ok(ArrowSchemaOrFieldOrType::Type(DataType::Timestamp(
                TimeUnit::Nanosecond,
                None,
            ))),
            PrimitiveType::TimestamptzNs => Ok(ArrowSchemaOrFieldOrType::Type(
                // Store timestamptz_ns as UTC
                DataType::Timestamp(TimeUnit::Nanosecond, Some(UTC_TIME_ZONE.into())),
            )),
            PrimitiveType::String => Ok(ArrowSchemaOrFieldOrType::Type(DataType::Utf8)),
            PrimitiveType::Uuid => Ok(ArrowSchemaOrFieldOrType::Type(DataType::FixedSizeBinary(
                16,
            ))),
            PrimitiveType::Fixed(len) => Ok(ArrowSchemaOrFieldOrType::Type(
                i32::try_from(*len)
                    .ok()
                    .map(DataType::FixedSizeBinary)
                    .unwrap_or(DataType::LargeBinary),
            )),
            PrimitiveType::Binary => Ok(ArrowSchemaOrFieldOrType::Type(DataType::Binary)),
            PrimitiveType::Geometry(_) | PrimitiveType::Geography(_) => {
                Ok(ArrowSchemaOrFieldOrType::Type(DataType::LargeBinary))
            }
        }
    }

    fn variant(&mut self, _v: &VariantType) -> Result<ArrowSchemaOrFieldOrType> {
        // Variant is stored as a struct of two binary sub-fields (no field IDs on sub-fields).
        // Uses Binary (not LargeBinary) matching the Parquet BINARY primitive directly.
        // `metadata` is always present; `value` is nullable, since in a shredded variant the
        // value may be absent. The enclosing field carries the `arrow.parquet.variant` extension type
        // (attached in `field`).
        let metadata_field = Field::new("metadata", DataType::Binary, false);
        let value_field = Field::new("value", DataType::Binary, true);
        Ok(ArrowSchemaOrFieldOrType::Type(DataType::Struct(
            vec![metadata_field, value_field].into(),
        )))
    }
}

/// Convert iceberg schema to an arrow schema.
pub fn schema_to_arrow_schema(schema: &Schema) -> Result<ArrowSchema> {
    let mut converter = ToArrowSchemaConverter;
    match crate::spec::visit_schema(schema, &mut converter)? {
        ArrowSchemaOrFieldOrType::Schema(schema) => Ok(schema),
        _ => unreachable!(),
    }
}

fn parquet_write_arrow_field(
    field: &NestedFieldRef,
    arrow_field: &FieldRef,
) -> Result<Option<FieldRef>> {
    let data_type = match field.field_type.as_ref() {
        Type::Primitive(PrimitiveType::Unknown) => return Ok(None),
        Type::Primitive(_) => arrow_field.data_type().clone(),
        Type::Variant(_) => {
            return Err(Error::new(
                ErrorKind::FeatureUnsupported,
                format!(
                    "Field {} has variant type, which is not yet implemented",
                    field.id
                ),
            ));
        }
        Type::Struct(struct_type) => {
            let DataType::Struct(arrow_fields) = arrow_field.data_type() else {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    format!(
                        "Expected Arrow struct for Iceberg field {}, got {}",
                        field.id,
                        arrow_field.data_type()
                    ),
                ));
            };
            if struct_type.fields().len() != arrow_fields.len() {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    format!(
                        "Arrow and Iceberg struct field counts differ for field {}",
                        field.id
                    ),
                ));
            }

            let fields = struct_type
                .fields()
                .iter()
                .zip(arrow_fields.iter())
                .filter_map(|(field, arrow_field)| {
                    parquet_write_arrow_field(field, arrow_field).transpose()
                })
                .collect::<Result<Vec<_>>>()?;
            if fields.is_empty() {
                return Err(Error::new(
                    ErrorKind::FeatureUnsupported,
                    format!(
                        "Cannot write struct field {} with no Parquet physical fields",
                        field.id
                    ),
                ));
            }
            DataType::Struct(fields.into())
        }
        Type::List(list_type) => {
            let DataType::List(element_field) = arrow_field.data_type() else {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    format!(
                        "Expected Arrow list for Iceberg field {}, got {}",
                        field.id,
                        arrow_field.data_type()
                    ),
                ));
            };
            let element_field = parquet_write_arrow_field(&list_type.element_field, element_field)?
                .ok_or_else(|| {
                    Error::new(
                        ErrorKind::FeatureUnsupported,
                        format!(
                            "Cannot write list element {} with no Parquet physical fields",
                            list_type.element_field.id
                        ),
                    )
                })?;
            DataType::List(element_field)
        }
        Type::Map(map_type) => {
            let DataType::Map(entries_field, ordered) = arrow_field.data_type() else {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    format!(
                        "Expected Arrow map for Iceberg field {}, got {}",
                        field.id,
                        arrow_field.data_type()
                    ),
                ));
            };
            let DataType::Struct(entry_fields) = entries_field.data_type() else {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    format!(
                        "Expected Arrow map entries struct for Iceberg field {}",
                        field.id
                    ),
                ));
            };
            if entry_fields.len() != 2 {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    format!(
                        "Expected two Arrow map entry fields for Iceberg field {}",
                        field.id
                    ),
                ));
            }

            let key_field = parquet_write_arrow_field(&map_type.key_field, &entry_fields[0])?
                .ok_or_else(|| {
                    Error::new(
                        ErrorKind::FeatureUnsupported,
                        format!(
                            "Cannot write map key {} with no Parquet physical fields",
                            map_type.key_field.id
                        ),
                    )
                })?;
            let value_field = parquet_write_arrow_field(&map_type.value_field, &entry_fields[1])?
                .ok_or_else(|| {
                Error::new(
                    ErrorKind::FeatureUnsupported,
                    format!(
                        "Cannot write map value {} with no Parquet physical fields",
                        map_type.value_field.id
                    ),
                )
            })?;
            let entries_field = Arc::new(
                entries_field
                    .as_ref()
                    .clone()
                    .with_data_type(DataType::Struct(vec![key_field, value_field].into())),
            );
            DataType::Map(entries_field, *ordered)
        }
    };

    Ok(Some(Arc::new(
        arrow_field.as_ref().clone().with_data_type(data_type),
    )))
}

/// Convert an Iceberg schema to the Arrow schema used for Parquet writes.
///
/// Unknown fields are omitted because Iceberg has no Parquet physical mapping for them. Structs,
/// list elements, and map keys/values left with no physical fields cannot be omitted without
/// losing container semantics, so those schemas are rejected.
pub(crate) fn schema_to_arrow_schema_for_parquet_write(schema: &Schema) -> Result<ArrowSchema> {
    let arrow_schema = schema_to_arrow_schema(schema)?;
    let fields = schema
        .as_struct()
        .fields()
        .iter()
        .zip(arrow_schema.fields().iter())
        .filter_map(|(field, arrow_field)| {
            parquet_write_arrow_field(field, arrow_field).transpose()
        })
        .collect::<Result<Vec<_>>>()?;
    if fields.is_empty() {
        return Err(Error::new(
            ErrorKind::FeatureUnsupported,
            "Cannot write a schema with no Parquet physical fields",
        ));
    }
    Ok(ArrowSchema::new_with_metadata(
        fields,
        arrow_schema.metadata().clone(),
    ))
}

/// Convert iceberg type to an arrow type.
pub fn type_to_arrow_type(ty: &Type) -> Result<DataType> {
    let mut converter = ToArrowSchemaConverter;
    match crate::spec::visit_type(ty, &mut converter)? {
        ArrowSchemaOrFieldOrType::Type(ty) => Ok(ty),
        _ => unreachable!(),
    }
}

/// Convert Iceberg Datum to Arrow Datum.
pub(crate) fn get_arrow_datum(datum: &Datum) -> Result<Arc<dyn ArrowDatum + Send + Sync>> {
    match (datum.data_type(), datum.literal()) {
        (PrimitiveType::Boolean, PrimitiveLiteral::Boolean(value)) => {
            Ok(Arc::new(BooleanArray::new_scalar(*value)))
        }
        (PrimitiveType::Int, PrimitiveLiteral::Int(value)) => {
            Ok(Arc::new(Int32Array::new_scalar(*value)))
        }
        (PrimitiveType::Long, PrimitiveLiteral::Long(value)) => {
            Ok(Arc::new(Int64Array::new_scalar(*value)))
        }
        (PrimitiveType::Float, PrimitiveLiteral::Float(value)) => {
            Ok(Arc::new(Float32Array::new_scalar(value.into_inner())))
        }
        (PrimitiveType::Double, PrimitiveLiteral::Double(value)) => {
            Ok(Arc::new(Float64Array::new_scalar(value.into_inner())))
        }
        (PrimitiveType::String, PrimitiveLiteral::String(value)) => {
            Ok(Arc::new(StringArray::new_scalar(value.as_str())))
        }
        (PrimitiveType::Binary, PrimitiveLiteral::Binary(value)) => {
            Ok(Arc::new(BinaryArray::new_scalar(value.as_slice())))
        }
        (PrimitiveType::Date, PrimitiveLiteral::Int(value)) => {
            Ok(Arc::new(Date32Array::new_scalar(*value)))
        }
        (PrimitiveType::Timestamp, PrimitiveLiteral::Long(value)) => {
            Ok(Arc::new(TimestampMicrosecondArray::new_scalar(*value)))
        }
        (PrimitiveType::Timestamptz, PrimitiveLiteral::Long(value)) => Ok(Arc::new(Scalar::new(
            TimestampMicrosecondArray::new(vec![*value; 1].into(), None).with_timezone_utc(),
        ))),
        (PrimitiveType::TimestampNs, PrimitiveLiteral::Long(value)) => {
            Ok(Arc::new(TimestampNanosecondArray::new_scalar(*value)))
        }
        (PrimitiveType::TimestamptzNs, PrimitiveLiteral::Long(value)) => Ok(Arc::new(Scalar::new(
            TimestampNanosecondArray::new(vec![*value; 1].into(), None).with_timezone_utc(),
        ))),
        (PrimitiveType::Decimal { precision, scale }, PrimitiveLiteral::Int128(value)) => {
            let array = Decimal128Array::from_value(*value, 1)
                .with_precision_and_scale(*precision as _, *scale as _)
                .unwrap();
            Ok(Arc::new(Scalar::new(array)))
        }
        (PrimitiveType::Uuid, PrimitiveLiteral::UInt128(value)) => {
            let bytes = Uuid::from_u128(*value).into_bytes();
            let array = FixedSizeBinaryArray::try_from_iter(vec![bytes].into_iter()).unwrap();
            Ok(Arc::new(Scalar::new(array)))
        }
        (PrimitiveType::Fixed(_), PrimitiveLiteral::Binary(value)) => {
            let array = FixedSizeBinaryArray::try_from_iter(std::iter::once(value.as_slice()))
                .map_err(|e| invalid_data!("FixedSizeBinary conversion failed").with_source(e))?;
            Ok(Arc::new(Scalar::new(array)))
        }

        (primitive_type, _) => Err(Error::new(
            ErrorKind::FeatureUnsupported,
            format!("Converting datum from type {primitive_type:?} to arrow not supported yet."),
        )),
    }
}

/// Deprecated `min`/`max` statistics, written by parquet-mr before 1.10, use signed byte order,
/// which is wrong for types Parquet compares as unsigned bytes. Like parquet-java, only trust
/// them when `min` equals `max`.
fn has_unreliable_deprecated_bounds(primitive_type: &PrimitiveType, stats: &Statistics) -> bool {
    matches!(
        primitive_type,
        PrimitiveType::String
            | PrimitiveType::Binary
            | PrimitiveType::Fixed(_)
            | PrimitiveType::Uuid
    ) && stats.is_min_max_deprecated()
        && stats.min_bytes_opt() != stats.max_bytes_opt()
}

pub(crate) fn get_parquet_stat_min_as_datum(
    primitive_type: &PrimitiveType,
    stats: &Statistics,
) -> Result<Option<Datum>> {
    if has_unreliable_deprecated_bounds(primitive_type, stats) {
        return Ok(None);
    }
    Ok(match (primitive_type, stats) {
        (PrimitiveType::Boolean, Statistics::Boolean(stats)) => {
            stats.min_opt().map(|val| Datum::bool(*val))
        }
        (PrimitiveType::Int, Statistics::Int32(stats)) => {
            stats.min_opt().map(|val| Datum::int(*val))
        }
        (PrimitiveType::Date, Statistics::Int32(stats)) => {
            stats.min_opt().map(|val| Datum::date(*val))
        }
        (PrimitiveType::Long, Statistics::Int64(stats)) => {
            stats.min_opt().map(|val| Datum::long(*val))
        }
        (PrimitiveType::Time, Statistics::Int64(stats)) => {
            let Some(val) = stats.min_opt() else {
                return Ok(None);
            };

            Some(Datum::time_micros(*val)?)
        }
        (PrimitiveType::Timestamp, Statistics::Int64(stats)) => {
            stats.min_opt().map(|val| Datum::timestamp_micros(*val))
        }
        (PrimitiveType::Timestamptz, Statistics::Int64(stats)) => {
            stats.min_opt().map(|val| Datum::timestamptz_micros(*val))
        }
        (PrimitiveType::TimestampNs, Statistics::Int64(stats)) => {
            stats.min_opt().map(|val| Datum::timestamp_nanos(*val))
        }
        (PrimitiveType::TimestamptzNs, Statistics::Int64(stats)) => {
            stats.min_opt().map(|val| Datum::timestamptz_nanos(*val))
        }
        (PrimitiveType::Float, Statistics::Float(stats)) => {
            stats.min_opt().map(|val| Datum::float(*val))
        }
        (PrimitiveType::Double, Statistics::Double(stats)) => {
            stats.min_opt().map(|val| Datum::double(*val))
        }
        (PrimitiveType::String, Statistics::ByteArray(stats)) => {
            let Some(val) = stats.min_opt() else {
                return Ok(None);
            };

            Some(Datum::string(val.as_utf8()?))
        }
        (
            PrimitiveType::Decimal {
                precision: _,
                scale: _,
            },
            Statistics::ByteArray(stats),
        ) => {
            let Some(bytes) = stats.min_bytes_opt() else {
                return Ok(None);
            };
            Some(Datum::new(
                primitive_type.clone(),
                PrimitiveLiteral::Int128(
                    // An empty bound carries no value; reject it rather than
                    // decode it as zero, which could prune matching row groups.
                    i128_from_be_bytes(bytes)
                        .filter(|_| !bytes.is_empty())
                        .ok_or_else(|| invalid_data!("Can't convert bytes to i128: {bytes:?}"))?,
                ),
            ))
        }
        (
            PrimitiveType::Decimal {
                precision: _,
                scale: _,
            },
            Statistics::FixedLenByteArray(stats),
        ) => {
            let Some(bytes) = stats.min_bytes_opt() else {
                return Ok(None);
            };
            Some(Datum::new(
                primitive_type.clone(),
                PrimitiveLiteral::Int128(
                    i128_from_be_bytes(bytes)
                        .ok_or_else(|| invalid_data!("Can't convert bytes to i128: {bytes:?}"))?,
                ),
            ))
        }
        (
            PrimitiveType::Decimal {
                precision: _,
                scale: _,
            },
            Statistics::Int32(stats),
        ) => stats.min_opt().map(|val| {
            Datum::new(
                primitive_type.clone(),
                PrimitiveLiteral::Int128(i128::from(*val)),
            )
        }),

        (
            PrimitiveType::Decimal {
                precision: _,
                scale: _,
            },
            Statistics::Int64(stats),
        ) => stats.min_opt().map(|val| {
            Datum::new(
                primitive_type.clone(),
                PrimitiveLiteral::Int128(i128::from(*val)),
            )
        }),
        (PrimitiveType::Uuid, Statistics::FixedLenByteArray(stats)) => {
            let Some(bytes) = stats.min_bytes_opt() else {
                return Ok(None);
            };
            if bytes.len() != 16 {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "Invalid length of uuid bytes.",
                ));
            }
            Some(Datum::uuid(Uuid::from_bytes(
                bytes[..16].try_into().unwrap(),
            )))
        }
        (PrimitiveType::Fixed(len), Statistics::FixedLenByteArray(stat)) => {
            let Some(bytes) = stat.min_bytes_opt() else {
                return Ok(None);
            };
            if bytes.len() != *len as usize {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "Invalid length of fixed bytes.",
                ));
            }
            Some(Datum::fixed(bytes.to_vec()))
        }
        (PrimitiveType::Binary, Statistics::ByteArray(stat)) => {
            return Ok(stat
                .min_bytes_opt()
                .map(|bytes| Datum::binary(bytes.to_vec())));
        }
        _ => {
            return Ok(None);
        }
    })
}

pub(crate) fn get_parquet_stat_max_as_datum(
    primitive_type: &PrimitiveType,
    stats: &Statistics,
) -> Result<Option<Datum>> {
    if has_unreliable_deprecated_bounds(primitive_type, stats) {
        return Ok(None);
    }
    Ok(match (primitive_type, stats) {
        (PrimitiveType::Boolean, Statistics::Boolean(stats)) => {
            stats.max_opt().map(|val| Datum::bool(*val))
        }
        (PrimitiveType::Int, Statistics::Int32(stats)) => {
            stats.max_opt().map(|val| Datum::int(*val))
        }
        (PrimitiveType::Date, Statistics::Int32(stats)) => {
            stats.max_opt().map(|val| Datum::date(*val))
        }
        (PrimitiveType::Long, Statistics::Int64(stats)) => {
            stats.max_opt().map(|val| Datum::long(*val))
        }
        (PrimitiveType::Time, Statistics::Int64(stats)) => {
            let Some(val) = stats.max_opt() else {
                return Ok(None);
            };

            Some(Datum::time_micros(*val)?)
        }
        (PrimitiveType::Timestamp, Statistics::Int64(stats)) => {
            stats.max_opt().map(|val| Datum::timestamp_micros(*val))
        }
        (PrimitiveType::Timestamptz, Statistics::Int64(stats)) => {
            stats.max_opt().map(|val| Datum::timestamptz_micros(*val))
        }
        (PrimitiveType::TimestampNs, Statistics::Int64(stats)) => {
            stats.max_opt().map(|val| Datum::timestamp_nanos(*val))
        }
        (PrimitiveType::TimestamptzNs, Statistics::Int64(stats)) => {
            stats.max_opt().map(|val| Datum::timestamptz_nanos(*val))
        }
        (PrimitiveType::Float, Statistics::Float(stats)) => {
            stats.max_opt().map(|val| Datum::float(*val))
        }
        (PrimitiveType::Double, Statistics::Double(stats)) => {
            stats.max_opt().map(|val| Datum::double(*val))
        }
        (PrimitiveType::String, Statistics::ByteArray(stats)) => {
            let Some(val) = stats.max_opt() else {
                return Ok(None);
            };

            Some(Datum::string(val.as_utf8()?))
        }
        (
            PrimitiveType::Decimal {
                precision: _,
                scale: _,
            },
            Statistics::ByteArray(stats),
        ) => {
            let Some(bytes) = stats.max_bytes_opt() else {
                return Ok(None);
            };
            Some(Datum::new(
                primitive_type.clone(),
                PrimitiveLiteral::Int128(
                    // An empty bound carries no value; reject it rather than
                    // decode it as zero, which could prune matching row groups.
                    i128_from_be_bytes(bytes)
                        .filter(|_| !bytes.is_empty())
                        .ok_or_else(|| invalid_data!("Can't convert bytes to i128: {bytes:?}"))?,
                ),
            ))
        }
        (
            PrimitiveType::Decimal {
                precision: _,
                scale: _,
            },
            Statistics::FixedLenByteArray(stats),
        ) => {
            let Some(bytes) = stats.max_bytes_opt() else {
                return Ok(None);
            };
            Some(Datum::new(
                primitive_type.clone(),
                PrimitiveLiteral::Int128(
                    i128_from_be_bytes(bytes)
                        .ok_or_else(|| invalid_data!("Can't convert bytes to i128: {bytes:?}"))?,
                ),
            ))
        }
        (
            PrimitiveType::Decimal {
                precision: _,
                scale: _,
            },
            Statistics::Int32(stats),
        ) => stats.max_opt().map(|val| {
            Datum::new(
                primitive_type.clone(),
                PrimitiveLiteral::Int128(i128::from(*val)),
            )
        }),

        (
            PrimitiveType::Decimal {
                precision: _,
                scale: _,
            },
            Statistics::Int64(stats),
        ) => stats.max_opt().map(|val| {
            Datum::new(
                primitive_type.clone(),
                PrimitiveLiteral::Int128(i128::from(*val)),
            )
        }),
        (PrimitiveType::Uuid, Statistics::FixedLenByteArray(stats)) => {
            let Some(bytes) = stats.max_bytes_opt() else {
                return Ok(None);
            };
            if bytes.len() != 16 {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "Invalid length of uuid bytes.",
                ));
            }
            Some(Datum::uuid(Uuid::from_bytes(
                bytes[..16].try_into().unwrap(),
            )))
        }
        (PrimitiveType::Fixed(len), Statistics::FixedLenByteArray(stat)) => {
            let Some(bytes) = stat.max_bytes_opt() else {
                return Ok(None);
            };
            if bytes.len() != *len as usize {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "Invalid length of fixed bytes.",
                ));
            }
            Some(Datum::fixed(bytes.to_vec()))
        }
        (PrimitiveType::Binary, Statistics::ByteArray(stat)) => {
            return Ok(stat
                .max_bytes_opt()
                .map(|bytes| Datum::binary(bytes.to_vec())));
        }
        _ => {
            return Ok(None);
        }
    })
}

impl TryFrom<&ArrowSchema> for Schema {
    type Error = Error;

    fn try_from(schema: &ArrowSchema) -> Result<Self> {
        arrow_schema_to_schema(schema)
    }
}

impl TryFrom<&Schema> for ArrowSchema {
    type Error = Error;

    fn try_from(schema: &Schema) -> Result<Self> {
        schema_to_arrow_schema(schema)
    }
}

/// Converts a Datum (Iceberg type + primitive literal) to its corresponding Arrow DataType
/// with Run-End Encoding (REE).
///
/// This function is used for constant fields in record batches, where all values are the same.
/// Run-End Encoding provides efficient storage for such constant columns.
///
/// # Arguments
/// * `datum` - The Datum to convert, which contains both type and value information
///
/// # Returns
/// Arrow DataType with Run-End Encoding applied
///
/// # Example
/// ```
/// use iceberg::arrow::datum_to_arrow_type_with_ree;
/// use iceberg::spec::Datum;
///
/// let datum = Datum::string("test_file.parquet");
/// let ree_type = datum_to_arrow_type_with_ree(&datum);
/// // Returns: RunEndEncoded(Int32, Utf8)
/// ```
pub fn datum_to_arrow_type_with_ree(datum: &Datum) -> DataType {
    primitive_type_to_arrow_type_with_ree(datum.data_type())
}

/// Returns the run-end-encoded Arrow type used to materialize a per-file constant
/// column of the given Iceberg primitive type. Shared by both the value and the
/// all-null constant paths so a column keeps one Arrow type across files.
pub(crate) fn primitive_type_to_arrow_type_with_ree(primitive_type: &PrimitiveType) -> DataType {
    // Helper to create REE type with the given values type.
    // Note: values field is nullable as Arrow expects this when building the
    // final Arrow schema with `RunArray::try_new`.
    let make_ree = |values_type: DataType| -> DataType {
        let run_ends_field = Arc::new(Field::new("run_ends", DataType::Int32, false));
        let values_field = Arc::new(Field::new("values", values_type, true));
        DataType::RunEndEncoded(run_ends_field, values_field)
    };

    match primitive_type {
        PrimitiveType::Unknown => make_ree(DataType::Null),
        PrimitiveType::Boolean => make_ree(DataType::Boolean),
        PrimitiveType::Int => make_ree(DataType::Int32),
        PrimitiveType::Long => make_ree(DataType::Int64),
        PrimitiveType::Float => make_ree(DataType::Float32),
        PrimitiveType::Double => make_ree(DataType::Float64),
        PrimitiveType::Date => make_ree(DataType::Date32),
        PrimitiveType::Time => make_ree(DataType::Int64),
        PrimitiveType::Timestamp => make_ree(DataType::Int64),
        PrimitiveType::Timestamptz => make_ree(DataType::Int64),
        PrimitiveType::TimestampNs => make_ree(DataType::Int64),
        PrimitiveType::TimestamptzNs => make_ree(DataType::Int64),
        PrimitiveType::String => make_ree(DataType::Utf8),
        PrimitiveType::Uuid => make_ree(DataType::Binary),
        PrimitiveType::Fixed(_) => make_ree(DataType::Binary),
        PrimitiveType::Binary => make_ree(DataType::Binary),
        // Match the LargeBinary storage used by schema_to_arrow_schema in the read layer.
        // Its 64-bit offsets cover the array's total WKB bytes, not only one geometry's size.
        PrimitiveType::Geometry(_) | PrimitiveType::Geography(_) => make_ree(DataType::LargeBinary),
        PrimitiveType::Decimal { precision, scale } => {
            make_ree(DataType::Decimal128(*precision as u8, *scale as i8))
        }
    }
}

/// A visitor that strips metadata from an Arrow schema.
///
/// This visitor recursively removes all metadata from fields at every level of the schema,
/// including nested struct, list, and map fields. This is useful for schema comparison
/// where metadata differences should be ignored.
struct MetadataStripVisitor {
    /// Fields whose types are still being visited, innermost last
    pending_fields: Vec<PendingField>,
}

/// What `MetadataStripVisitor` keeps of a field until its type is visited
struct PendingField {
    name: String,
    nullable: bool,
}

impl MetadataStripVisitor {
    fn new() -> Self {
        Self {
            pending_fields: Vec::new(),
        }
    }

    /// Records a field whose type is about to be visited.
    fn start_field(&mut self, name: &str, nullable: bool) -> Result<()> {
        self.pending_fields.push(PendingField {
            name: name.to_string(),
            nullable,
        });
        Ok(())
    }

    /// Builds the innermost pending field with `data_type` and no metadata.
    /// `kind` names the type in the error for an unbalanced stack.
    fn finish_field(&mut self, data_type: DataType, kind: &str) -> Result<Field> {
        let PendingField { name, nullable } = self.pending_fields.pop().ok_or_else(|| {
            Error::new(
                ErrorKind::Unexpected,
                format!("Field stack underflow in {kind}"),
            )
        })?;
        Ok(Field::new(name, data_type, nullable))
    }
}

impl ArrowSchemaVisitor for MetadataStripVisitor {
    type T = Field;
    type U = ArrowSchema;

    fn before_field(&mut self, field: &FieldRef) -> Result<()> {
        self.start_field(field.name(), field.is_nullable())
    }

    fn before_list_element(&mut self, field: &FieldRef) -> Result<()> {
        self.start_field(LIST_FIELD_NAME, field.is_nullable())
    }

    fn before_map_key(&mut self, _field: &FieldRef) -> Result<()> {
        // Map keys are always required, as `schema_to_arrow_schema` builds them.
        self.start_field(MAP_KEY_FIELD_NAME, false)
    }

    fn before_map_value(&mut self, field: &FieldRef) -> Result<()> {
        self.start_field(MAP_VALUE_FIELD_NAME, field.is_nullable())
    }

    fn schema(&mut self, _schema: &ArrowSchema, values: Vec<Self::T>) -> Result<Self::U> {
        if !self.pending_fields.is_empty() {
            return Err(Error::new(
                ErrorKind::Unexpected,
                format!(
                    "{} fields left on the field stack after traversal",
                    self.pending_fields.len()
                ),
            ));
        }
        Ok(ArrowSchema::new(values))
    }

    fn r#struct(&mut self, _fields: &Fields, results: Vec<Self::T>) -> Result<Self::T> {
        self.finish_field(DataType::Struct(Fields::from(results)), "struct")
    }

    fn list(&mut self, list: &DataType, value: Self::T) -> Result<Self::T> {
        let list_type = match list {
            DataType::List(_) => DataType::List(Arc::new(value)),
            DataType::LargeList(_) => DataType::LargeList(Arc::new(value)),
            DataType::ListView(_) => DataType::ListView(Arc::new(value)),
            DataType::LargeListView(_) => DataType::LargeListView(Arc::new(value)),
            DataType::FixedSizeList(_, size) => DataType::FixedSizeList(Arc::new(value), *size),
            _ => {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    format!("Expected list type, got {list}"),
                ));
            }
        };

        self.finish_field(list_type, "list")
    }

    fn map(&mut self, map: &DataType, key_value: Self::T, value: Self::T) -> Result<Self::T> {
        // Reconstruct the map's struct field (contains key and value)
        let struct_field = Field::new(
            DEFAULT_MAP_FIELD_NAME,
            DataType::Struct(Fields::from(vec![key_value, value])),
            false,
        );

        // Get the sorted flag from the original map type
        let sorted = match map {
            DataType::Map(_, sorted) => *sorted,
            _ => {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    format!("Expected map type, got {map}"),
                ));
            }
        };

        self.finish_field(DataType::Map(Arc::new(struct_field), sorted), "map")
    }

    fn primitive(&mut self, p: &DataType) -> Result<Self::T> {
        self.finish_field(p.clone(), "primitive")
    }
}

/// Strips all metadata from an Arrow schema and its nested fields.
///
/// This function recursively removes metadata from all fields at every level of the schema,
/// including nested struct, list, and map fields. This is useful for schema comparison
/// where metadata differences should be ignored.
///
/// Some other differences are normalized away too, so that schemas that differ only in
/// them compare equal once stripped. The fields inside lists and maps are renamed as
/// [`schema_to_arrow_schema`] names them, and dictionaries are unwrapped:
/// - A list's element field is renamed to [`LIST_FIELD_NAME`], so `item` (the arrow-rs
///   default) becomes `element`.
/// - A map's entries field is renamed to [`DEFAULT_MAP_FIELD_NAME`] and made non-nullable.
/// - A map's key and value fields are renamed to [`MAP_KEY_FIELD_NAME`] and
///   [`MAP_VALUE_FIELD_NAME`], so `keys` and `values` (the arrow-rs `MapBuilder` default)
///   become `key` and `value`, and the key is made non-nullable.
/// - A dictionary-encoded field becomes a field of the dictionary's value type.
///
/// The names of the schema's fields and of struct fields are kept. Extension type
/// metadata (`ARROW:extension:*`) is dropped with the rest, so a variant field becomes a
/// plain struct of its `metadata` and `value` fields.
///
/// # Arguments
/// * `schema` - The Arrow schema to strip metadata from
///
/// # Returns
/// A new Arrow schema with all metadata removed, or an error if the schema structure
/// is invalid.
///
/// # Example
/// ```
/// use std::collections::HashMap;
///
/// use arrow_schema::{DataType, Field, Schema as ArrowSchema};
/// use iceberg::arrow::strip_metadata_from_schema;
///
/// let mut metadata = HashMap::new();
/// metadata.insert("key".to_string(), "value".to_string());
///
/// let field = Field::new("col1", DataType::Int32, false).with_metadata(metadata);
/// let schema = ArrowSchema::new(vec![field]);
///
/// let stripped = strip_metadata_from_schema(&schema).unwrap();
/// assert!(stripped.field(0).metadata().is_empty());
/// ```
pub fn strip_metadata_from_schema(schema: &ArrowSchema) -> Result<ArrowSchema> {
    let mut visitor = MetadataStripVisitor::new();
    visit_schema(schema, &mut visitor)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow_schema::extension::ExtensionType;
    use arrow_schema::{DataType, Field, Schema as ArrowSchema, TimeUnit};
    use parquet_geospatial::WkbEdges;

    use super::*;
    use crate::spec::decimal_utils::decimal_new;
    use crate::spec::geospatial::{
        DEFAULT_GEOSPATIAL_CRS, EdgeInterpolationAlgorithm as IcebergEdgeInterpolationAlgorithm,
    };
    use crate::spec::{Literal, Schema};

    /// Create a simple field with metadata.
    fn simple_field(name: &str, ty: DataType, nullable: bool, value: &str) -> Field {
        Field::new(name, ty, nullable).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            value.to_string(),
        )]))
    }

    fn arrow_schema_for_arrow_schema_to_schema_test() -> ArrowSchema {
        let fields = Fields::from(vec![
            simple_field("key", DataType::Int32, false, "28"),
            simple_field("value", DataType::Utf8, true, "29"),
        ]);

        let r#struct = DataType::Struct(fields);
        let map = DataType::Map(
            Arc::new(simple_field(DEFAULT_MAP_FIELD_NAME, r#struct, false, "17")),
            false,
        );
        let dictionary = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));

        let fields = Fields::from(vec![
            simple_field("aa", DataType::Int32, false, "18"),
            simple_field("bb", DataType::Utf8, true, "19"),
            simple_field(
                "cc",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                false,
                "20",
            ),
        ]);

        let r#struct = DataType::Struct(fields);

        ArrowSchema::new(vec![
            simple_field("a", DataType::Int32, false, "2"),
            simple_field("b", DataType::Int64, false, "1"),
            simple_field("c", DataType::Utf8, false, "3"),
            simple_field("n", DataType::Utf8, false, "21"),
            simple_field(
                "d",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                true,
                "4",
            ),
            simple_field("e", DataType::Boolean, true, "6"),
            simple_field("f", DataType::Float32, false, "5"),
            simple_field("g", DataType::Float64, false, "7"),
            simple_field("p", DataType::Decimal128(10, 2), false, "27"),
            simple_field("h", DataType::Date32, false, "8"),
            simple_field("i", DataType::Time64(TimeUnit::Microsecond), false, "9"),
            simple_field(
                "j",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                false,
                "10",
            ),
            simple_field(
                "k",
                DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into())),
                false,
                "12",
            ),
            simple_field("l", DataType::Binary, false, "13"),
            simple_field("o", DataType::LargeBinary, false, "22"),
            simple_field("m", DataType::FixedSizeBinary(10), false, "11"),
            simple_field(
                "list",
                DataType::List(Arc::new(simple_field(
                    "element",
                    DataType::Int32,
                    false,
                    "15",
                ))),
                true,
                "14",
            ),
            simple_field(
                "large_list",
                DataType::LargeList(Arc::new(simple_field(
                    "element",
                    DataType::Utf8,
                    false,
                    "23",
                ))),
                true,
                "24",
            ),
            simple_field(
                "fixed_list",
                DataType::FixedSizeList(
                    Arc::new(simple_field("element", DataType::Binary, false, "26")),
                    10,
                ),
                true,
                "25",
            ),
            simple_field("map", map, false, "16"),
            simple_field("struct", r#struct, false, "17"),
            simple_field("dictionary", dictionary, false, "30"),
        ])
    }

    fn iceberg_schema_for_arrow_schema_to_schema_test() -> Schema {
        let schema_json = r#"{
            "type":"struct",
            "schema-id":0,
            "fields":[
                {
                    "id":2,
                    "name":"a",
                    "required":true,
                    "type":"int"
                },
                {
                    "id":1,
                    "name":"b",
                    "required":true,
                    "type":"long"
                },
                {
                    "id":3,
                    "name":"c",
                    "required":true,
                    "type":"string"
                },
                {
                    "id":21,
                    "name":"n",
                    "required":true,
                    "type":"string"
                },
                {
                    "id":4,
                    "name":"d",
                    "required":false,
                    "type":"timestamp"
                },
                {
                    "id":6,
                    "name":"e",
                    "required":false,
                    "type":"boolean"
                },
                {
                    "id":5,
                    "name":"f",
                    "required":true,
                    "type":"float"
                },
                {
                    "id":7,
                    "name":"g",
                    "required":true,
                    "type":"double"
                },
                {
                    "id":27,
                    "name":"p",
                    "required":true,
                    "type":"decimal(10,2)"
                },
                {
                    "id":8,
                    "name":"h",
                    "required":true,
                    "type":"date"
                },
                {
                    "id":9,
                    "name":"i",
                    "required":true,
                    "type":"time"
                },
                {
                    "id":10,
                    "name":"j",
                    "required":true,
                    "type":"timestamptz"
                },
                {
                    "id":12,
                    "name":"k",
                    "required":true,
                    "type":"timestamptz"
                },
                {
                    "id":13,
                    "name":"l",
                    "required":true,
                    "type":"binary"
                },
                {
                    "id":22,
                    "name":"o",
                    "required":true,
                    "type":"binary"
                },
                {
                    "id":11,
                    "name":"m",
                    "required":true,
                    "type":"fixed[10]"
                },
                {
                    "id":14,
                    "name":"list",
                    "required": false,
                    "type": {
                        "type": "list",
                        "element-id": 15,
                        "element-required": true,
                        "element": "int"
                    }
                },
                {
                    "id":24,
                    "name":"large_list",
                    "required": false,
                    "type": {
                        "type": "list",
                        "element-id": 23,
                        "element-required": true,
                        "element": "string"
                    }
                },
                {
                    "id":25,
                    "name":"fixed_list",
                    "required": false,
                    "type": {
                        "type": "list",
                        "element-id": 26,
                        "element-required": true,
                        "element": "binary"
                    }
                },
                {
                    "id":16,
                    "name":"map",
                    "required": true,
                    "type": {
                        "type": "map",
                        "key-id": 28,
                        "key": "int",
                        "value-id": 29,
                        "value-required": false,
                        "value": "string"
                    }
                },
                {
                    "id":17,
                    "name":"struct",
                    "required": true,
                    "type": {
                        "type": "struct",
                        "fields": [
                            {
                                "id":18,
                                "name":"aa",
                                "required":true,
                                "type":"int"
                            },
                            {
                                "id":19,
                                "name":"bb",
                                "required":false,
                                "type":"string"
                            },
                            {
                                "id":20,
                                "name":"cc",
                                "required":true,
                                "type":"timestamp"
                            }
                        ]
                    }
                },
                {
                    "id":30,
                    "name":"dictionary",
                    "required":true,
                    "type":"string"
                }
            ],
            "identifier-field-ids":[]
        }"#;

        let schema: Schema = serde_json::from_str(schema_json).unwrap();
        schema
    }

    #[test]
    fn test_arrow_schema_to_schema() {
        let arrow_schema = arrow_schema_for_arrow_schema_to_schema_test();
        let schema = iceberg_schema_for_arrow_schema_to_schema_test();
        let converted_schema = arrow_schema_to_schema(&arrow_schema).unwrap();
        pretty_assertions::assert_eq!(converted_schema, schema);
    }

    #[test]
    fn test_arrow_schema_to_schema_reads_list_views_as_lists() {
        let element = |id: &str| Arc::new(simple_field("item", DataType::Int32, false, id));
        let arrow_schema = ArrowSchema::new(vec![
            simple_field("list_view", DataType::ListView(element("2")), true, "1"),
            simple_field(
                "large_list_view",
                DataType::LargeListView(element("4")),
                true,
                "3",
            ),
        ]);

        let int_list = |element_id| {
            Type::List(ListType::new(
                NestedField::list_element(element_id, Type::Primitive(PrimitiveType::Int), true)
                    .into(),
            ))
        };
        let expected = Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "list_view", int_list(2)).into(),
                NestedField::optional(3, "large_list_view", int_list(4)).into(),
            ])
            .build()
            .unwrap();

        pretty_assertions::assert_eq!(arrow_schema_to_schema(&arrow_schema).unwrap(), expected);
    }

    #[test]
    fn test_converting_uuid_from_arrow_to_iceberg_to_arrow_should_give_uuid() {
        let arrow_schema = ArrowSchema::new(vec![
            simple_field("uuid_field", DataType::FixedSizeBinary(16), false, "1")
                .with_extension_type(UuidExtensionType),
        ]);
        let output =
            schema_to_arrow_schema(&arrow_schema_to_schema(&arrow_schema).unwrap()).unwrap();

        assert_eq!(arrow_schema, output);
    }

    #[test]
    fn test_converting_uuid_from_iceberg_to_arrow_to_iceberg_should_give_uuid() {
        let iceberg_schema = Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "uuid_field", Type::Primitive(PrimitiveType::Uuid)).into(),
            ])
            .build()
            .unwrap();
        let output =
            arrow_schema_to_schema(&schema_to_arrow_schema(&iceberg_schema).unwrap()).unwrap();

        assert_eq!(iceberg_schema, output);
    }

    #[test]
    fn test_arrow_schema_to_schema_should_convert_uuid_when_fixed_size_binary() {
        let converted_schema = arrow_schema_to_schema(&ArrowSchema::new(vec![
            simple_field("uuid_field", DataType::FixedSizeBinary(16), false, "1")
                .with_extension_type(UuidExtensionType),
        ]))
        .unwrap();

        let expected = Schema::builder()
            .with_fields([NestedField::required(
                1,
                "uuid_field",
                Type::Primitive(PrimitiveType::Uuid),
            )
            .into()])
            .build()
            .unwrap();

        pretty_assertions::assert_eq!(expected, converted_schema);
    }

    #[test]
    fn test_arrow_schema_to_schema_should_reject_uuid_when_not_a_fixed_size_binary() {
        // The field must be built correctly, and then changed to the wrong type,
        // to avoid Arrow's own validation and panic.
        let field = simple_field_with_uuid_ext(DataType::Utf8);

        let error = arrow_schema_to_schema(&ArrowSchema::new(vec![field])).unwrap_err();

        pretty_assertions::assert_eq!(
            "arrow.uuid extension requires FixedSizeBinary(16) storage, found Utf8",
            error.message()
        );
    }

    #[test]
    fn test_arrow_schema_to_schema_should_reject_uuid_when_fixed_size_binary_that_is_less_than_16()
    {
        let field = simple_field_with_uuid_ext(DataType::FixedSizeBinary(8));
        let error = arrow_schema_to_schema(&ArrowSchema::new(vec![field])).unwrap_err();

        pretty_assertions::assert_eq!(
            "arrow.uuid extension requires FixedSizeBinary(16) storage, found FixedSizeBinary(8)",
            error.message()
        );
    }

    #[test]
    fn test_arrow_schema_to_schema_should_reject_uuid_when_fixed_size_binary_that_is_more_than_16()
    {
        let field = simple_field_with_uuid_ext(DataType::FixedSizeBinary(17));
        let error = arrow_schema_to_schema(&ArrowSchema::new(vec![field])).unwrap_err();

        pretty_assertions::assert_eq!(
            "arrow.uuid extension requires FixedSizeBinary(16) storage, found FixedSizeBinary(17)",
            error.message()
        );
    }

    fn simple_field_with_uuid_ext(field_data_type: DataType) -> Field {
        let mut field = simple_field("uuid_field", DataType::FixedSizeBinary(16), false, "1")
            .with_extension_type(UuidExtensionType);

        // We want to allow setting a UUID extension to the wrong data type.
        // This is to test our logic against bad schemas.
        //
        // To avoid Arrow's own internal validation and panic, we need to build
        // the field correctly above, and then manually override the type here.
        field = field.with_data_type(field_data_type);

        field
    }

    fn arrow_schema_for_schema_to_arrow_schema_test() -> ArrowSchema {
        let fields = Fields::from(vec![
            simple_field("key", DataType::Int32, false, "28"),
            simple_field("value", DataType::Utf8, true, "29"),
        ]);

        let r#struct = DataType::Struct(fields);
        let map = DataType::Map(
            Arc::new(Field::new(DEFAULT_MAP_FIELD_NAME, r#struct, false)),
            false,
        );

        let fields = Fields::from(vec![
            simple_field("aa", DataType::Int32, false, "18"),
            simple_field("bb", DataType::Utf8, true, "19"),
            simple_field(
                "cc",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                false,
                "20",
            ),
        ]);

        let r#struct = DataType::Struct(fields);

        ArrowSchema::new(vec![
            simple_field("a", DataType::Int32, false, "2"),
            simple_field("b", DataType::Int64, false, "1"),
            simple_field("c", DataType::Utf8, false, "3"),
            simple_field("n", DataType::Utf8, false, "21"),
            simple_field(
                "d",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                true,
                "4",
            ),
            simple_field("e", DataType::Boolean, true, "6"),
            simple_field("f", DataType::Float32, false, "5"),
            simple_field("g", DataType::Float64, false, "7"),
            simple_field("p", DataType::Decimal128(10, 2), false, "27"),
            simple_field("h", DataType::Date32, false, "8"),
            simple_field("i", DataType::Time64(TimeUnit::Microsecond), false, "9"),
            simple_field(
                "j",
                DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into())),
                false,
                "10",
            ),
            simple_field(
                "k",
                DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into())),
                false,
                "12",
            ),
            simple_field("l", DataType::Binary, false, "13"),
            simple_field("o", DataType::Binary, false, "22"),
            simple_field("m", DataType::FixedSizeBinary(10), false, "11"),
            simple_field(
                "list",
                DataType::List(Arc::new(simple_field(
                    "element",
                    DataType::Int32,
                    false,
                    "15",
                ))),
                true,
                "14",
            ),
            simple_field(
                "large_list",
                DataType::List(Arc::new(simple_field(
                    "element",
                    DataType::Utf8,
                    false,
                    "23",
                ))),
                true,
                "24",
            ),
            simple_field(
                "fixed_list",
                DataType::List(Arc::new(simple_field(
                    "element",
                    DataType::Binary,
                    false,
                    "26",
                ))),
                true,
                "25",
            ),
            simple_field("map", map, false, "16"),
            simple_field("struct", r#struct, false, "17"),
            simple_field("uuid", DataType::FixedSizeBinary(16), false, "30")
                .with_extension_type(UuidExtensionType),
            Field::new(
                "v",
                DataType::Struct(Fields::from(vec![
                    Field::new("metadata", DataType::Binary, false),
                    Field::new("value", DataType::Binary, true),
                ])),
                true,
            )
            .with_metadata(HashMap::from([
                (PARQUET_FIELD_ID_META_KEY.to_string(), "31".to_string()),
                (
                    arrow_schema::extension::EXTENSION_TYPE_NAME_KEY.to_string(),
                    "arrow.parquet.variant".to_string(),
                ),
            ])),
        ])
    }

    fn iceberg_schema_for_schema_to_arrow_schema() -> Schema {
        let schema_json = r#"{
            "type":"struct",
            "schema-id":0,
            "fields":[
                {
                    "id":2,
                    "name":"a",
                    "required":true,
                    "type":"int"
                },
                {
                    "id":1,
                    "name":"b",
                    "required":true,
                    "type":"long"
                },
                {
                    "id":3,
                    "name":"c",
                    "required":true,
                    "type":"string"
                },
                {
                    "id":21,
                    "name":"n",
                    "required":true,
                    "type":"string"
                },
                {
                    "id":4,
                    "name":"d",
                    "required":false,
                    "type":"timestamp"
                },
                {
                    "id":6,
                    "name":"e",
                    "required":false,
                    "type":"boolean"
                },
                {
                    "id":5,
                    "name":"f",
                    "required":true,
                    "type":"float"
                },
                {
                    "id":7,
                    "name":"g",
                    "required":true,
                    "type":"double"
                },
                {
                    "id":27,
                    "name":"p",
                    "required":true,
                    "type":"decimal(10,2)"
                },
                {
                    "id":8,
                    "name":"h",
                    "required":true,
                    "type":"date"
                },
                {
                    "id":9,
                    "name":"i",
                    "required":true,
                    "type":"time"
                },
                {
                    "id":10,
                    "name":"j",
                    "required":true,
                    "type":"timestamptz"
                },
                {
                    "id":12,
                    "name":"k",
                    "required":true,
                    "type":"timestamptz"
                },
                {
                    "id":13,
                    "name":"l",
                    "required":true,
                    "type":"binary"
                },
                {
                    "id":22,
                    "name":"o",
                    "required":true,
                    "type":"binary"
                },
                {
                    "id":11,
                    "name":"m",
                    "required":true,
                    "type":"fixed[10]"
                },
                {
                    "id":14,
                    "name":"list",
                    "required": false,
                    "type": {
                        "type": "list",
                        "element-id": 15,
                        "element-required": true,
                        "element": "int"
                    }
                },
                {
                    "id":24,
                    "name":"large_list",
                    "required": false,
                    "type": {
                        "type": "list",
                        "element-id": 23,
                        "element-required": true,
                        "element": "string"
                    }
                },
                {
                    "id":25,
                    "name":"fixed_list",
                    "required": false,
                    "type": {
                        "type": "list",
                        "element-id": 26,
                        "element-required": true,
                        "element": "binary"
                    }
                },
                {
                    "id":16,
                    "name":"map",
                    "required": true,
                    "type": {
                        "type": "map",
                        "key-id": 28,
                        "key": "int",
                        "value-id": 29,
                        "value-required": false,
                        "value": "string"
                    }
                },
                {
                    "id":17,
                    "name":"struct",
                    "required": true,
                    "type": {
                        "type": "struct",
                        "fields": [
                            {
                                "id":18,
                                "name":"aa",
                                "required":true,
                                "type":"int"
                            },
                            {
                                "id":19,
                                "name":"bb",
                                "required":false,
                                "type":"string"
                            },
                            {
                                "id":20,
                                "name":"cc",
                                "required":true,
                                "type":"timestamp"
                            }
                        ]
                    }
                },
                {
                    "id":30,
                    "name":"uuid",
                    "required":true,
                    "type":"uuid"
                },
                {
                    "id":31,
                    "name":"v",
                    "required":false,
                    "type":"variant"
                }
            ],
            "identifier-field-ids":[]
        }"#;

        let schema: Schema = serde_json::from_str(schema_json).unwrap();
        schema
    }

    #[test]
    fn test_schema_to_arrow_schema() {
        let expected_arrow_schema = arrow_schema_for_schema_to_arrow_schema_test();
        let schema = iceberg_schema_for_schema_to_arrow_schema();
        let converted_arrow_schema = schema_to_arrow_schema(&schema).unwrap();
        assert_eq!(converted_arrow_schema, expected_arrow_schema);
    }

    #[test]
    fn test_variant_type_to_arrow_type() {
        // Variant maps to a struct with a required `metadata` and a nullable `value` binary
        // field, with no field ids on the sub-fields, matching the Parquet BINARY layout.
        let arrow_type = type_to_arrow_type(&Type::Variant(VariantType)).unwrap();
        assert_eq!(
            arrow_type,
            DataType::Struct(Fields::from(vec![
                Field::new("metadata", DataType::Binary, false),
                Field::new("value", DataType::Binary, true),
            ]))
        );
    }

    #[test]
    fn test_variant_field_carries_arrow_extension_type() {
        // Converting a schema with a variant column tags the column's field with the
        // canonical `arrow.parquet.variant` extension type (the struct storage stays as-is).
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "v", Type::Variant(VariantType)).into(),
            ])
            .build()
            .unwrap();

        let arrow_schema = schema_to_arrow_schema(&schema).unwrap();
        let field = arrow_schema.field_with_name("v").unwrap();

        assert_eq!(field.extension_type_name(), Some("arrow.parquet.variant"));
        // Attaching the extension type must not clobber the Iceberg field id.
        assert_eq!(
            field.metadata().get(PARQUET_FIELD_ID_META_KEY),
            Some(&"1".to_string())
        );
        assert_eq!(
            field.data_type(),
            &DataType::Struct(Fields::from(vec![
                Field::new("metadata", DataType::Binary, false),
                Field::new("value", DataType::Binary, true),
            ]))
        );
    }

    #[test]
    fn test_schema_to_arrow_schema_should_convert_uuid_to_arrow_uuid() {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "uuid_field", Type::Primitive(PrimitiveType::Uuid)).into(),
            ])
            .build()
            .unwrap();

        let arrow_schema = schema_to_arrow_schema(&schema).unwrap();
        let field = arrow_schema.field_with_name("uuid_field").unwrap();

        assert_eq!(field.extension_type_name(), Some(UuidExtensionType::NAME));
        // Attaching the extension type must not clobber the Iceberg field id.
        assert_eq!(
            field.metadata().get(PARQUET_FIELD_ID_META_KEY),
            Some(&"1".to_string())
        );
        assert_eq!(*field.data_type(), DataType::FixedSizeBinary(16));
    }

    #[test]
    fn test_variant_nested_in_list_and_map_carries_arrow_extension_type() {
        // A variant nested in a list element or map value keeps the arrow.parquet.variant
        // extension type. Regression guard: the list converter must not overwrite the
        // element field's metadata (which would drop the extension type).
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::optional(
                    1,
                    "l",
                    Type::List(ListType::new(
                        NestedField::optional(2, "element", Type::Variant(VariantType)).into(),
                    )),
                )
                .into(),
                NestedField::optional(
                    3,
                    "m",
                    Type::Map(MapType::new(
                        NestedField::map_key_element(4, Type::Primitive(PrimitiveType::String))
                            .into(),
                        NestedField::map_value_element(5, Type::Variant(VariantType), false).into(),
                    )),
                )
                .into(),
            ])
            .build()
            .unwrap();

        let arrow_schema = schema_to_arrow_schema(&schema).unwrap();

        let DataType::List(element) = arrow_schema.field_with_name("l").unwrap().data_type() else {
            panic!("expected a list");
        };
        assert_eq!(element.extension_type_name(), Some("arrow.parquet.variant"));

        let DataType::Map(entries, _) = arrow_schema.field_with_name("m").unwrap().data_type()
        else {
            panic!("expected a map");
        };
        let DataType::Struct(kv) = entries.data_type() else {
            panic!("expected a key_value struct");
        };
        let value = kv.iter().find(|f| f.name() == "value").unwrap();
        assert_eq!(value.extension_type_name(), Some("arrow.parquet.variant"));
    }

    /// The unshredded Arrow storage of a variant: `metadata` (required) + `value`
    /// (nullable) binary, with no field ids on the sub-fields.
    fn variant_storage() -> DataType {
        DataType::Struct(Fields::from(vec![
            Field::new("metadata", DataType::Binary, false),
            Field::new("value", DataType::Binary, true),
        ]))
    }

    #[test]
    fn test_variant_arrow_field_folds_to_iceberg_variant() {
        // A field tagged with the arrow.parquet.variant extension is folded into an
        // atomic Type::Variant; its storage sub-fields (which carry no field id) are
        // never descended into.
        let field = simple_field("v", variant_storage(), true, "1")
            .with_extension_type(VariantExtensionType);
        let arrow_schema = ArrowSchema::new(vec![field]);

        let converted = arrow_schema_to_schema(&arrow_schema).unwrap();
        let expected = Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "v", Type::Variant(VariantType)).into(),
            ])
            .build()
            .unwrap();
        pretty_assertions::assert_eq!(converted, expected);
    }

    #[test]
    fn test_variant_schema_round_trips() {
        // Iceberg -> Arrow -> Iceberg is the identity for variants at every position:
        // top-level, nested in a struct, as a list element, and as a map value.
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "v", Type::Variant(VariantType)).into(),
                NestedField::optional(
                    2,
                    "s",
                    Type::Struct(StructType::new(vec![
                        NestedField::optional(3, "sv", Type::Variant(VariantType)).into(),
                    ])),
                )
                .into(),
                NestedField::optional(
                    4,
                    "l",
                    Type::List(ListType::new(
                        NestedField::optional(5, "element", Type::Variant(VariantType)).into(),
                    )),
                )
                .into(),
                NestedField::optional(
                    6,
                    "m",
                    Type::Map(MapType::new(
                        NestedField::map_key_element(7, Type::Primitive(PrimitiveType::String))
                            .into(),
                        NestedField::map_value_element(8, Type::Variant(VariantType), false).into(),
                    )),
                )
                .into(),
            ])
            .build()
            .unwrap();

        let arrow_schema = schema_to_arrow_schema(&schema).unwrap();
        let round_tripped = arrow_schema_to_schema(&arrow_schema).unwrap();
        pretty_assertions::assert_eq!(round_tripped, schema);
    }

    #[test]
    fn test_variant_recognized_with_auto_assigned_ids() {
        // Recognition also works when the Arrow schema has no field ids: the variant
        // field gets an auto-assigned id and its storage is still not descended into.
        let field =
            Field::new("v", variant_storage(), true).with_extension_type(VariantExtensionType);
        let arrow_schema = ArrowSchema::new(vec![field]);

        let converted = arrow_schema_to_schema_auto_assign_ids(&arrow_schema).unwrap();
        let expected = Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "v", Type::Variant(VariantType)).into(),
            ])
            .build()
            .unwrap();
        pretty_assertions::assert_eq!(converted, expected);
    }

    #[test]
    fn test_variant_extension_on_non_struct_storage_is_rejected() {
        // The extension may only sit on struct storage. A hand-injected tag on a
        // non-struct field is rejected rather than silently reinterpreted as a variant.
        let field = Field::new("v", DataType::Int32, true).with_metadata(HashMap::from([
            (PARQUET_FIELD_ID_META_KEY.to_string(), "1".to_string()),
            (
                arrow_schema::extension::EXTENSION_TYPE_NAME_KEY.to_string(),
                VariantExtensionType::NAME.to_string(),
            ),
        ]));
        let arrow_schema = ArrowSchema::new(vec![field]);

        let err = arrow_schema_to_schema(&arrow_schema).unwrap_err();
        assert!(
            err.to_string().contains("requires Struct storage"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_geospatial_arrow_schema_roundtrip() {
        let schema = Schema::builder()
            .with_schema_id(1)
            .with_fields(vec![
                NestedField::required(
                    1,
                    "geom",
                    Type::Primitive(PrimitiveType::Geometry(
                        GeometryType::new(Some("EPSG:3857".to_string())).unwrap(),
                    )),
                )
                .into(),
                NestedField::optional(
                    2,
                    "geog",
                    Type::Primitive(PrimitiveType::Geography(
                        GeographyType::new(
                            Some("OGC:CRS27".to_string()),
                            IcebergEdgeInterpolationAlgorithm::Karney,
                        )
                        .unwrap(),
                    )),
                )
                .into(),
                NestedField::optional(
                    3,
                    "geom_list",
                    Type::List(ListType::new(
                        NestedField::list_element(
                            4,
                            Type::Primitive(PrimitiveType::Geometry(GeometryType::default())),
                            true,
                        )
                        .into(),
                    )),
                )
                .into(),
            ])
            .build()
            .unwrap();

        let arrow_schema = schema_to_arrow_schema(&schema).unwrap();
        let geom = arrow_schema.field(0);
        assert_eq!(geom.data_type(), &DataType::LargeBinary);

        let geog = arrow_schema.field(1);
        let geog_wkb = geog.try_extension_type::<WkbType>().unwrap();
        assert_eq!(geog_wkb.metadata().algorithm, Some(WkbEdges::Karney));
        let geog_metadata: serde_json::Value =
            serde_json::from_str(&geog_wkb.serialize_metadata().unwrap()).unwrap();
        assert_eq!(geog_metadata.get("edges").unwrap(), "karney");
        assert!(geog_metadata.get("algorithm").is_none());

        let list = arrow_schema.field(2);
        let DataType::List(element) = list.data_type() else {
            panic!("Expected list field");
        };
        assert!(
            matches!(
                element
                    .try_extension_type::<WkbType>()
                    .unwrap()
                    .metadata()
                    .type_hint(),
                WkbTypeHint::Geometry
            ),
            "Expected list element to retain WKB extension metadata"
        );
        assert_eq!(
            element
                .try_extension_type::<WkbType>()
                .unwrap()
                .metadata()
                .crs
                .as_ref()
                .and_then(serde_json::Value::as_str),
            Some(DEFAULT_GEOSPATIAL_CRS)
        );

        let converted = arrow_schema_to_schema(&arrow_schema).unwrap();
        assert_eq!(converted.as_struct().fields(), schema.as_struct().fields());
    }

    #[test]
    fn test_geospatial_arrow_crs_import() {
        let mut geom = simple_field("geom", DataType::LargeBinary, true, "1");
        geom.try_with_extension_type(WkbType::new(Some(WkbMetadata::new(
            Some(r#"{"id":{"authority":"EPSG","code":3857}}"#),
            None,
        ))))
        .unwrap();
        let mut unset_geom = simple_field("unset_geom", DataType::LargeBinary, true, "2");
        unset_geom
            .try_with_extension_type(WkbType::new(Some(WkbMetadata::new(None, None))))
            .unwrap();

        let arrow_schema = ArrowSchema::new(vec![geom, unset_geom]);
        let schema = arrow_schema_to_schema(&arrow_schema).unwrap();

        assert_eq!(
            schema.field_by_id(1).unwrap().field_type.as_ref(),
            &Type::Primitive(PrimitiveType::Geometry(
                GeometryType::new(Some("EPSG:3857".to_string())).unwrap()
            ))
        );
        assert_eq!(
            schema.field_by_id(2).unwrap().field_type.as_ref(),
            &Type::Primitive(PrimitiveType::Geometry(
                GeometryType::new(Some(UNSET_GEOSPATIAL_CRS.to_string())).unwrap()
            ))
        );
    }

    #[test]
    fn test_geospatial_arrow_unset_crs_export() {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::optional(
                    1,
                    "geom",
                    Type::Primitive(PrimitiveType::Geometry(
                        GeometryType::new(Some(UNSET_GEOSPATIAL_CRS.to_string())).unwrap(),
                    )),
                )
                .into(),
                NestedField::optional(
                    2,
                    "geog",
                    Type::Primitive(PrimitiveType::Geography(
                        GeographyType::new(
                            Some(UNSET_GEOSPATIAL_CRS.to_string()),
                            IcebergEdgeInterpolationAlgorithm::Spherical,
                        )
                        .unwrap(),
                    )),
                )
                .into(),
            ])
            .build()
            .unwrap();
        let arrow_schema = schema_to_arrow_schema(&schema).unwrap();
        for field in arrow_schema.fields() {
            assert!(
                field
                    .try_extension_type::<WkbType>()
                    .unwrap()
                    .metadata()
                    .crs
                    .is_none()
            );
        }
        assert_eq!(arrow_schema_to_schema(&arrow_schema).unwrap(), schema);
    }

    #[test]
    fn test_geospatial_arrow_invalid_crs_is_rejected() {
        for crs in [r#"{}"#, "42"] {
            let mut field = simple_field("geom", DataType::LargeBinary, true, "1");
            field
                .try_with_extension_type(WkbType::new(Some(WkbMetadata::new(Some(crs), None))))
                .unwrap();

            let err = arrow_schema_to_schema(&ArrowSchema::new(vec![field])).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::DataInvalid, "{err}");
        }
    }

    #[test]
    fn test_geospatial_arrow_extension_requires_binary_storage() {
        use arrow_schema::extension::{EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY};

        let metadata = WkbType::new(Some(WkbMetadata::new(None, None)))
            .serialize_metadata()
            .unwrap();
        let field =
            simple_field("geom", DataType::Int32, true, "1").with_metadata(HashMap::from([
                (PARQUET_FIELD_ID_META_KEY.to_string(), "1".to_string()),
                (
                    EXTENSION_TYPE_NAME_KEY.to_string(),
                    WkbType::NAME.to_string(),
                ),
                (EXTENSION_TYPE_METADATA_KEY.to_string(), metadata),
            ]));

        let err = arrow_schema_to_schema(&ArrowSchema::new(vec![field])).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::DataInvalid, "{err}");
        assert!(
            err.message().contains("requires binary storage"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_geospatial_parquet_statistics_are_ignored() {
        use parquet::data_type::ByteArray;
        use parquet::file::statistics::ValueStatistics;

        let stats = Statistics::ByteArray(ValueStatistics::new(
            Some(ByteArray::from(vec![1, 2, 3])),
            Some(ByteArray::from(vec![4, 5, 6])),
            None,
            None,
            false,
        ));

        for primitive_type in [
            PrimitiveType::Geometry(GeometryType::default()),
            PrimitiveType::Geography(GeographyType::default()),
        ] {
            assert_eq!(
                get_parquet_stat_min_as_datum(&primitive_type, &stats).unwrap(),
                None
            );
            assert_eq!(
                get_parquet_stat_max_as_datum(&primitive_type, &stats).unwrap(),
                None
            );
        }
    }

    #[test]
    fn test_deprecated_unsigned_parquet_statistics() {
        use parquet::data_type::ByteArray;
        use parquet::file::statistics::ValueStatistics;

        let byte_array_stats = |min: &str, max: &str, deprecated: bool| {
            Statistics::ByteArray(ValueStatistics::new(
                Some(ByteArray::from(min)),
                Some(ByteArray::from(max)),
                None,
                None,
                deprecated,
            ))
        };
        let string_bounds = |stats: &Statistics| {
            (
                get_parquet_stat_min_as_datum(&PrimitiveType::String, stats).unwrap(),
                get_parquet_stat_max_as_datum(&PrimitiveType::String, stats).unwrap(),
            )
        };

        assert_eq!(
            string_bounds(&byte_array_stats("é", "a", true)),
            (None, None)
        );
        assert_eq!(
            string_bounds(&byte_array_stats("a", "a", true)),
            (Some(Datum::string("a")), Some(Datum::string("a")))
        );
        assert_eq!(
            string_bounds(&byte_array_stats("a", "é", false)),
            (Some(Datum::string("a")), Some(Datum::string("é")))
        );
    }

    #[test]
    fn test_parquet_arrow_schema_omits_unknown_struct_fields() {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "unknown", PrimitiveType::Unknown).into(),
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

        let arrow_schema = schema_to_arrow_schema_for_parquet_write(&schema).unwrap();
        assert_eq!(arrow_schema.fields().len(), 1);
        assert_eq!(arrow_schema.field(0).name(), "struct");
        let DataType::Struct(fields) = arrow_schema.field(0).data_type() else {
            panic!("expected struct field");
        };
        assert_eq!(fields.len(), 1);
        assert_eq!(fields[0].name(), "known");
    }

    #[test]
    fn test_parquet_arrow_schema_rejects_empty_struct() {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "known", PrimitiveType::Int).into(),
                NestedField::optional(
                    2,
                    "empty_struct",
                    Type::Struct(StructType::new(vec![
                        NestedField::optional(3, "unknown", PrimitiveType::Unknown).into(),
                    ])),
                )
                .into(),
            ])
            .build()
            .unwrap();

        let err = schema_to_arrow_schema_for_parquet_write(&schema)
            .expect_err("conversion must fail when a struct has no physical fields");
        assert_eq!(
            err.message(),
            "Cannot write struct field 2 with no Parquet physical fields"
        );
    }

    #[test]
    fn test_parquet_arrow_schema_rejects_empty_schema() {
        let schema = Schema::builder().build().unwrap();
        let err = schema_to_arrow_schema_for_parquet_write(&schema)
            .expect_err("conversion must fail when a schema has no fields");
        assert_eq!(
            err.message(),
            "Cannot write a schema with no Parquet physical fields"
        );
    }

    #[test]
    fn test_parquet_arrow_schema_rejects_variant() {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "variant", Type::Variant(VariantType)).into(),
            ])
            .build()
            .unwrap();
        let err = schema_to_arrow_schema_for_parquet_write(&schema)
            .expect_err("variant Parquet writes are not supported");
        assert_eq!(
            err.message(),
            "Field 1 has variant type, which is not yet implemented"
        );
    }

    #[test]
    fn test_parquet_arrow_schema_rejects_all_unknown_fields() {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "unknown", PrimitiveType::Unknown).into(),
            ])
            .build()
            .unwrap();

        let err = schema_to_arrow_schema_for_parquet_write(&schema)
            .expect_err("conversion must fail when every field is unknown");
        assert_eq!(
            err.message(),
            "Cannot write a schema with no Parquet physical fields"
        );
    }

    #[test]
    fn test_parquet_arrow_schema_rejects_unknown_container_values() {
        let list_schema = Schema::builder()
            .with_fields(vec![
                NestedField::optional(
                    1,
                    "list",
                    Type::List(ListType::new(
                        NestedField::list_element(2, PrimitiveType::Unknown, false).into(),
                    )),
                )
                .into(),
            ])
            .build()
            .unwrap();
        let err = schema_to_arrow_schema_for_parquet_write(&list_schema)
            .expect_err("conversion must fail for an unknown list element");
        assert_eq!(
            err.message(),
            "Cannot write list element 2 with no Parquet physical fields"
        );

        let list_of_empty_struct_schema = Schema::builder()
            .with_fields(vec![
                NestedField::optional(
                    1,
                    "list",
                    Type::List(ListType::new(
                        NestedField::list_element(
                            2,
                            Type::Struct(StructType::new(vec![
                                NestedField::optional(3, "unknown", PrimitiveType::Unknown).into(),
                            ])),
                            false,
                        )
                        .into(),
                    )),
                )
                .into(),
            ])
            .build()
            .unwrap();
        let err = schema_to_arrow_schema_for_parquet_write(&list_of_empty_struct_schema)
            .expect_err("conversion must fail for a list of empty structs");
        assert_eq!(
            err.message(),
            "Cannot write struct field 2 with no Parquet physical fields"
        );

        let map_schema = Schema::builder()
            .with_fields(vec![
                NestedField::optional(
                    1,
                    "map",
                    Type::Map(MapType::new(
                        NestedField::map_key_element(2, PrimitiveType::String).into(),
                        NestedField::map_value_element(3, PrimitiveType::Unknown, false).into(),
                    )),
                )
                .into(),
            ])
            .build()
            .unwrap();
        let err = schema_to_arrow_schema_for_parquet_write(&map_schema)
            .expect_err("conversion must fail for an unknown map value");
        assert_eq!(
            err.message(),
            "Cannot write map value 3 with no Parquet physical fields"
        );
    }

    #[test]
    fn test_type_conversion() {
        // test primitive type
        {
            let arrow_type = DataType::Int32;
            let iceberg_type = Type::Primitive(PrimitiveType::Int);
            assert_eq!(arrow_type, type_to_arrow_type(&iceberg_type).unwrap());
            assert_eq!(iceberg_type, arrow_type_to_type(&arrow_type).unwrap());
        }

        {
            let arrow_type = DataType::Null;
            let iceberg_type = Type::Primitive(PrimitiveType::Unknown);
            assert_eq!(arrow_type, type_to_arrow_type(&iceberg_type).unwrap());
            assert_eq!(iceberg_type, arrow_type_to_type(&arrow_type).unwrap());
        }

        // test struct type
        {
            // no metadata will cause error
            let arrow_type = DataType::Struct(Fields::from(vec![
                Field::new("a", DataType::Int64, false),
                Field::new("b", DataType::Utf8, true),
            ]));
            assert_eq!(
                &arrow_type_to_type(&arrow_type).unwrap_err().to_string(),
                "DataInvalid => Field id not found in metadata"
            );

            let arrow_type = DataType::Struct(Fields::from(vec![
                Field::new("a", DataType::Int64, false).with_metadata(HashMap::from_iter([(
                    PARQUET_FIELD_ID_META_KEY.to_string(),
                    1.to_string(),
                )])),
                Field::new("b", DataType::Utf8, true).with_metadata(HashMap::from_iter([(
                    PARQUET_FIELD_ID_META_KEY.to_string(),
                    2.to_string(),
                )])),
            ]));
            let iceberg_type = Type::Struct(StructType::new(vec![
                NestedField {
                    id: 1,
                    doc: None,
                    name: "a".to_string(),
                    required: true,
                    field_type: Box::new(Type::Primitive(PrimitiveType::Long)),
                    initial_default: None,
                    write_default: None,
                }
                .into(),
                NestedField {
                    id: 2,
                    doc: None,
                    name: "b".to_string(),
                    required: false,
                    field_type: Box::new(Type::Primitive(PrimitiveType::String)),
                    initial_default: None,
                    write_default: None,
                }
                .into(),
            ]));
            assert_eq!(iceberg_type, arrow_type_to_type(&arrow_type).unwrap());
            assert_eq!(arrow_type, type_to_arrow_type(&iceberg_type).unwrap());

            // initial_default and write_default is ignored
            let iceberg_type = Type::Struct(StructType::new(vec![
                NestedField {
                    id: 1,
                    doc: None,
                    name: "a".to_string(),
                    required: true,
                    field_type: Box::new(Type::Primitive(PrimitiveType::Long)),
                    initial_default: Some(Literal::Primitive(PrimitiveLiteral::Int(114514))),
                    write_default: None,
                }
                .into(),
                NestedField {
                    id: 2,
                    doc: None,
                    name: "b".to_string(),
                    required: false,
                    field_type: Box::new(Type::Primitive(PrimitiveType::String)),
                    initial_default: None,
                    write_default: Some(Literal::Primitive(PrimitiveLiteral::String(
                        "514".to_string(),
                    ))),
                }
                .into(),
            ]));
            assert_eq!(arrow_type, type_to_arrow_type(&iceberg_type).unwrap());
        }

        // test dictionary type
        {
            let arrow_type =
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Int8));
            let iceberg_type = Type::Primitive(PrimitiveType::Int);
            assert_eq!(
                iceberg_type,
                arrow_type_to_type(&arrow_type).unwrap(),
                "Expected dictionary conversion to use the contained value"
            );

            let arrow_type =
                DataType::Dictionary(Box::new(DataType::Utf8), Box::new(DataType::Boolean));
            let iceberg_type = Type::Primitive(PrimitiveType::Boolean);
            assert_eq!(iceberg_type, arrow_type_to_type(&arrow_type).unwrap());
        }
    }

    #[test]
    fn test_unsigned_integer_type_conversion() {
        let test_cases = vec![
            (DataType::UInt8, PrimitiveType::Int),
            (DataType::UInt16, PrimitiveType::Int),
            (DataType::UInt32, PrimitiveType::Long),
        ];

        for (arrow_type, expected_iceberg_type) in test_cases {
            let arrow_field = Field::new("test", arrow_type.clone(), false).with_metadata(
                HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), "1".to_string())]),
            );
            let arrow_schema = ArrowSchema::new(vec![arrow_field]);

            let iceberg_schema = arrow_schema_to_schema(&arrow_schema).unwrap();
            let iceberg_field = iceberg_schema.as_struct().fields().first().unwrap();

            assert!(
                matches!(iceberg_field.field_type.as_ref(), Type::Primitive(t) if *t == expected_iceberg_type),
                "Expected {arrow_type:?} to map to {expected_iceberg_type:?}"
            );
        }

        // Test UInt64 blocking
        {
            let arrow_field = Field::new("test", DataType::UInt64, false).with_metadata(
                HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), "1".to_string())]),
            );
            let arrow_schema = ArrowSchema::new(vec![arrow_field]);

            let result = arrow_schema_to_schema(&arrow_schema);
            assert!(result.is_err());
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("UInt64 is not supported")
            );
        }
    }

    #[test]
    fn test_datum_conversion() {
        {
            let datum = Datum::bool(true);
            let arrow_datum = get_arrow_datum(&datum).unwrap();
            let (array, is_scalar) = arrow_datum.get();
            let array = array.as_any().downcast_ref::<BooleanArray>().unwrap();
            assert!(is_scalar);
            assert!(array.value(0));
        }
        {
            let datum = Datum::int(42);
            let arrow_datum = get_arrow_datum(&datum).unwrap();
            let (array, is_scalar) = arrow_datum.get();
            let array = array.as_any().downcast_ref::<Int32Array>().unwrap();
            assert!(is_scalar);
            assert_eq!(array.value(0), 42);
        }
        {
            let datum = Datum::long(42);
            let arrow_datum = get_arrow_datum(&datum).unwrap();
            let (array, is_scalar) = arrow_datum.get();
            let array = array.as_any().downcast_ref::<Int64Array>().unwrap();
            assert!(is_scalar);
            assert_eq!(array.value(0), 42);
        }
        {
            let datum = Datum::float(42.42_f32);
            let arrow_datum = get_arrow_datum(&datum).unwrap();
            let (array, is_scalar) = arrow_datum.get();
            let array = array.as_any().downcast_ref::<Float32Array>().unwrap();
            assert!(is_scalar);
            assert_eq!(array.value(0), 42.42);
        }
        {
            let datum = Datum::double(42.42);
            let arrow_datum = get_arrow_datum(&datum).unwrap();
            let (array, is_scalar) = arrow_datum.get();
            let array = array.as_any().downcast_ref::<Float64Array>().unwrap();
            assert!(is_scalar);
            assert_eq!(array.value(0), 42.42);
        }
        {
            let datum = Datum::string("abc");
            let arrow_datum = get_arrow_datum(&datum).unwrap();
            let (array, is_scalar) = arrow_datum.get();
            let array = array.as_any().downcast_ref::<StringArray>().unwrap();
            assert!(is_scalar);
            assert_eq!(array.value(0), "abc");
        }
        {
            let datum = Datum::binary(vec![1, 2, 3, 4]);
            let arrow_datum = get_arrow_datum(&datum).unwrap();
            let (array, is_scalar) = arrow_datum.get();
            let array = array.as_any().downcast_ref::<BinaryArray>().unwrap();
            assert!(is_scalar);
            assert_eq!(array.value(0), &[1, 2, 3, 4]);
        }
        {
            let datum = Datum::date(42);
            let arrow_datum = get_arrow_datum(&datum).unwrap();
            let (array, is_scalar) = arrow_datum.get();
            let array = array.as_any().downcast_ref::<Date32Array>().unwrap();
            assert!(is_scalar);
            assert_eq!(array.value(0), 42);
        }
        {
            let datum = Datum::timestamp_micros(42);
            let arrow_datum = get_arrow_datum(&datum).unwrap();
            let (array, is_scalar) = arrow_datum.get();
            let array = array
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .unwrap();
            assert!(is_scalar);
            assert_eq!(array.value(0), 42);
        }
        {
            let datum = Datum::timestamptz_micros(42);
            let arrow_datum = get_arrow_datum(&datum).unwrap();
            let (array, is_scalar) = arrow_datum.get();
            let array = array
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .unwrap();
            assert!(is_scalar);
            assert_eq!(array.timezone(), Some("+00:00"));
            assert_eq!(array.value(0), 42);
        }
        {
            let datum = Datum::decimal_with_precision(decimal_new(123, 2), 30).unwrap();
            let arrow_datum = get_arrow_datum(&datum).unwrap();
            let (array, is_scalar) = arrow_datum.get();
            let array = array.as_any().downcast_ref::<Decimal128Array>().unwrap();
            assert!(is_scalar);
            assert_eq!(array.precision(), 30);
            assert_eq!(array.scale(), 2);
            assert_eq!(array.value(0), 123);
        }
        {
            let datum = Datum::uuid_from_str("42424242-4242-4242-4242-424242424242").unwrap();
            let arrow_datum = get_arrow_datum(&datum).unwrap();
            let (array, is_scalar) = arrow_datum.get();
            let array = array
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .unwrap();
            assert!(is_scalar);
            assert_eq!(array.value(0), [66u8; 16]);
        }
        {
            let datum = Datum::fixed(vec![1u8, 2, 3, 4, 5, 6, 7, 8]);
            let arrow_datum = get_arrow_datum(&datum).unwrap();
            let (array, is_scalar) = arrow_datum.get();
            let array = array
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .unwrap();
            assert!(is_scalar);
            assert_eq!(array.value_length(), 8);
            assert_eq!(array.value(0), &[1u8, 2, 3, 4, 5, 6, 7, 8]);
        }
    }

    #[test]
    fn test_arrow_schema_to_schema_with_field_id() {
        // Create a complex Arrow schema without field ID metadata
        // Including: primitives, list, nested struct, map, and nested list of structs
        let arrow_schema = ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("price", DataType::Decimal128(10, 2), false),
            Field::new("uuid", DataType::FixedSizeBinary(16), false)
                .with_extension_type(UuidExtensionType),
            Field::new(
                "created_at",
                DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into())),
                true,
            ),
            Field::new(
                "tags",
                DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                true,
            ),
            Field::new(
                "address",
                DataType::Struct(Fields::from(vec![
                    Field::new("street", DataType::Utf8, true),
                    Field::new("city", DataType::Utf8, false),
                    Field::new("zip", DataType::Int32, true),
                ])),
                true,
            ),
            Field::new(
                "attributes",
                DataType::Map(
                    Arc::new(Field::new(
                        DEFAULT_MAP_FIELD_NAME,
                        DataType::Struct(Fields::from(vec![
                            Field::new("key", DataType::Utf8, false),
                            Field::new("value", DataType::Utf8, true),
                        ])),
                        false,
                    )),
                    false,
                ),
                true,
            ),
            Field::new(
                "orders",
                DataType::List(Arc::new(Field::new(
                    "element",
                    DataType::Struct(Fields::from(vec![
                        Field::new("order_id", DataType::Int64, false),
                        Field::new("amount", DataType::Float64, false),
                    ])),
                    true,
                ))),
                true,
            ),
        ]);

        let schema = arrow_schema_to_schema_auto_assign_ids(&arrow_schema).unwrap();

        // Build expected schema with exact field IDs following level-order assignment:
        // Level 0: id=1, name=2, price=3, uuid=4, created_at=5, tags=6, address=7, attributes=8, orders=9
        // Level 1: tags.element=10, address.{street=11,city=12,zip=13}, attributes.{key=14,value=15}, orders.element=16
        // Level 2: orders.element.{order_id=17,amount=18}
        let expected = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::optional(2, "name", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::required(
                    3,
                    "price",
                    Type::Primitive(PrimitiveType::Decimal {
                        precision: 10,
                        scale: 2,
                    }),
                )
                .into(),
                NestedField::required(4, "uuid", Type::Primitive(PrimitiveType::Uuid)).into(),
                NestedField::optional(5, "created_at", Type::Primitive(PrimitiveType::Timestamptz))
                    .into(),
                NestedField::optional(
                    6,
                    "tags",
                    Type::List(ListType {
                        element_field: NestedField::list_element(
                            10,
                            Type::Primitive(PrimitiveType::String),
                            false,
                        )
                        .into(),
                    }),
                )
                .into(),
                NestedField::optional(
                    7,
                    "address",
                    Type::Struct(StructType::new(vec![
                        NestedField::optional(11, "street", Type::Primitive(PrimitiveType::String))
                            .into(),
                        NestedField::required(12, "city", Type::Primitive(PrimitiveType::String))
                            .into(),
                        NestedField::optional(13, "zip", Type::Primitive(PrimitiveType::Int))
                            .into(),
                    ])),
                )
                .into(),
                NestedField::optional(
                    8,
                    "attributes",
                    Type::Map(MapType {
                        key_field: NestedField::map_key_element(
                            14,
                            Type::Primitive(PrimitiveType::String),
                        )
                        .into(),
                        value_field: NestedField::map_value_element(
                            15,
                            Type::Primitive(PrimitiveType::String),
                            false,
                        )
                        .into(),
                    }),
                )
                .into(),
                NestedField::optional(
                    9,
                    "orders",
                    Type::List(ListType {
                        element_field: NestedField::list_element(
                            16,
                            Type::Struct(StructType::new(vec![
                                NestedField::required(
                                    17,
                                    "order_id",
                                    Type::Primitive(PrimitiveType::Long),
                                )
                                .into(),
                                NestedField::required(
                                    18,
                                    "amount",
                                    Type::Primitive(PrimitiveType::Double),
                                )
                                .into(),
                            ])),
                            false,
                        )
                        .into(),
                    }),
                )
                .into(),
            ])
            .build()
            .unwrap();

        pretty_assertions::assert_eq!(schema, expected);
        assert_eq!(schema.highest_field_id(), 18);
    }

    fn decimal_byte_array_stats(min: Vec<u8>, max: Vec<u8>) -> Statistics {
        Statistics::byte_array(
            Some(parquet::data_type::ByteArray::from(min)),
            Some(parquet::data_type::ByteArray::from(max)),
            None,
            Some(0),
            false,
        )
    }

    fn decimal_bounds(stats: &Statistics) -> Result<(Option<Datum>, Option<Datum>)> {
        let ty = PrimitiveType::Decimal {
            precision: 38,
            scale: 2,
        };
        Ok((
            get_parquet_stat_min_as_datum(&ty, stats)?,
            get_parquet_stat_max_as_datum(&ty, stats)?,
        ))
    }

    fn decimal_datum(value: i128) -> Datum {
        Datum::new(
            PrimitiveType::Decimal {
                precision: 38,
                scale: 2,
            },
            PrimitiveLiteral::Int128(value),
        )
    }

    #[test]
    fn test_byte_array_decimal_stats_short_bounds() {
        // Minimal-length big-endian two's-complement: -1234 and 1234.
        let stats = decimal_byte_array_stats(vec![0xFB, 0x2E], vec![0x04, 0xD2]);
        let (min, max) = decimal_bounds(&stats).unwrap();
        assert_eq!(min, Some(decimal_datum(-1234)));
        assert_eq!(max, Some(decimal_datum(1234)));

        // Single-byte bounds: sign bit set must sign-extend, not zero-extend.
        let stats = decimal_byte_array_stats(vec![0x80], vec![0x7F]);
        let (min, max) = decimal_bounds(&stats).unwrap();
        assert_eq!(min, Some(decimal_datum(-128)));
        assert_eq!(max, Some(decimal_datum(127)));
    }

    #[test]
    fn test_byte_array_decimal_stats_full_width_bounds() {
        let stats = decimal_byte_array_stats(
            i128::MIN.to_be_bytes().to_vec(),
            i128::MAX.to_be_bytes().to_vec(),
        );
        let (min, max) = decimal_bounds(&stats).unwrap();
        assert_eq!(min, Some(decimal_datum(i128::MIN)));
        assert_eq!(max, Some(decimal_datum(i128::MAX)));
    }

    #[test]
    fn test_byte_array_decimal_stats_empty_bound_errors() {
        let stats = decimal_byte_array_stats(vec![], vec![0x01]);
        let err = decimal_bounds(&stats).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::DataInvalid);

        let stats = decimal_byte_array_stats(vec![0x01], vec![]);
        let err = decimal_bounds(&stats).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::DataInvalid);
    }

    #[test]
    fn test_byte_array_decimal_stats_oversized_bound_errors() {
        let stats = decimal_byte_array_stats(vec![0; 17], vec![0x01]);
        let err = decimal_bounds(&stats).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::DataInvalid);

        let stats = decimal_byte_array_stats(vec![0x01], vec![0; 17]);
        let err = decimal_bounds(&stats).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::DataInvalid);
    }

    /// Every field is rebuilt without metadata, at any depth and inside any
    /// container. Fields are rebuilt in nesting order rather than looked up by
    /// name, so a path that repeats names (`a.b.a.b`) keeps each level's name
    /// and nullability.
    #[test]
    fn test_strip_metadata_from_nested_schema() {
        // The same schema, built with and without metadata on the schema and every field.
        let schema = |with_metadata: bool| {
            let metadata = |value: &str| {
                if with_metadata {
                    HashMap::from([("k".to_string(), value.to_string())])
                } else {
                    HashMap::new()
                }
            };
            let field = |name: &str, ty: DataType, nullable: bool| {
                Field::new(name, ty, nullable).with_metadata(metadata(name))
            };
            let element = |ty: DataType| Arc::new(field(LIST_FIELD_NAME, ty, false));
            let ints = || DataType::List(element(DataType::Int32));
            let map = |value: DataType, sorted: bool| {
                let entries = Fields::from(vec![
                    field(MAP_KEY_FIELD_NAME, DataType::Utf8, false),
                    field(MAP_VALUE_FIELD_NAME, value, true),
                ]);
                let entries = field(DEFAULT_MAP_FIELD_NAME, DataType::Struct(entries), false);
                DataType::Map(Arc::new(entries), sorted)
            };
            let struct_of = |fields: Vec<Field>| DataType::Struct(Fields::from(fields));

            let a_b_a_b = struct_of(vec![field(
                "b",
                struct_of(vec![field(
                    "a",
                    struct_of(vec![field("b", DataType::Int32, true)]),
                    false,
                )]),
                false,
            )]);
            ArrowSchema::new(vec![
                field("list", ints(), true),
                field(
                    "large_list",
                    DataType::LargeList(element(DataType::Int32)),
                    false,
                ),
                field(
                    "fixed_list",
                    DataType::FixedSizeList(element(DataType::Int32), 2),
                    true,
                ),
                field("list_of_list", DataType::List(element(ints())), false),
                field("sorted_map", map(ints(), true), false),
                field(
                    "map_of_struct",
                    map(
                        struct_of(vec![
                            field("a", DataType::Int32, true),
                            field("b", ints(), false),
                        ]),
                        false,
                    ),
                    true,
                ),
                field(
                    "list_of_struct",
                    DataType::List(element(struct_of(vec![field(
                        "m",
                        map(ints(), false),
                        true,
                    )]))),
                    true,
                ),
                field("a", a_b_a_b, true),
            ])
            .with_metadata(metadata("schema"))
        };

        let (input, expected) = (schema(true), schema(false));
        // Otherwise a builder that stopped adding metadata would pass trivially.
        assert_ne!(input, expected);
        pretty_assertions::assert_eq!(strip_metadata_from_schema(&input).unwrap(), expected);
    }

    /// arrow-rs names a list's element `item`, and an arrow-rs `MapBuilder` names
    /// a map's fields `entries`, `keys` and `values`. Once stripped, a schema
    /// using those names, with a nullable map key, compares equal to the same
    /// schema from `schema_to_arrow_schema`.
    #[test]
    fn test_strip_metadata_normalizes_container_field_names() {
        // A list of ints and a map from string to a list of ints, with the given
        // names for the list elements and the map's entries, key and value.
        let schema = |[element, entries, key, value]: [&str; 4], key_nullable: bool| {
            let ints =
                |nullable| DataType::List(Arc::new(Field::new(element, DataType::Int32, nullable)));
            let key_value = Fields::from(vec![
                Field::new(key, DataType::Utf8, key_nullable),
                Field::new(value, ints(false), true),
            ]);
            let entries = Field::new(entries, DataType::Struct(key_value), false);
            ArrowSchema::new(vec![
                Field::new("l", ints(true), true),
                Field::new("m", DataType::Map(Arc::new(entries), false), true),
            ])
        };
        let arrow_rs = schema(["item", "entries", "keys", "values"], true);
        let expected = schema(
            [
                LIST_FIELD_NAME,
                DEFAULT_MAP_FIELD_NAME,
                MAP_KEY_FIELD_NAME,
                MAP_VALUE_FIELD_NAME,
            ],
            false,
        );

        // The same schema as an Iceberg table's.
        let int_list = |id, required| {
            let int = Type::Primitive(PrimitiveType::Int);
            Type::List(ListType::new(
                NestedField::list_element(id, int, required).into(),
            ))
        };
        let string_to_int_list = MapType::new(
            NestedField::map_key_element(4, Type::Primitive(PrimitiveType::String)).into(),
            NestedField::map_value_element(5, int_list(6, true), false).into(),
        );
        let iceberg = Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "l", int_list(2, false)).into(),
                NestedField::optional(3, "m", Type::Map(string_to_int_list)).into(),
            ])
            .build()
            .unwrap();

        pretty_assertions::assert_eq!(strip_metadata_from_schema(&arrow_rs).unwrap(), expected);
        pretty_assertions::assert_eq!(
            strip_metadata_from_schema(&schema_to_arrow_schema(&iceberg).unwrap()).unwrap(),
            expected
        );
    }

    /// Names and nullability that `schema_to_arrow_schema` doesn't fix, such as a
    /// struct field's name or a list element's nullability, still tell schemas apart.
    #[test]
    fn test_strip_metadata_keeps_other_differences() {
        let schema = |child: &str, element_nullable: bool| {
            let child = Field::new(child, DataType::Int32, true);
            let element = Field::new("item", DataType::Int32, element_nullable);
            ArrowSchema::new(vec![
                Field::new("s", DataType::Struct(Fields::from(vec![child])), true),
                Field::new("l", DataType::List(Arc::new(element)), true),
            ])
        };
        let strip = |schema: ArrowSchema| strip_metadata_from_schema(&schema).unwrap();

        assert_ne!(strip(schema("a", true)), strip(schema("b", true)));
        assert_ne!(strip(schema("a", true)), strip(schema("a", false)));
    }

    /// Stripping drops the `arrow.parquet.variant` extension type with the rest of
    /// the metadata, so a variant becomes a plain struct, in a list or map too.
    #[test]
    fn test_strip_metadata_turns_variants_into_structs() {
        let variant = || Type::Variant(VariantType);
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "v", variant()).into(),
                NestedField::optional(
                    2,
                    "l",
                    Type::List(ListType::new(
                        NestedField::list_element(3, variant(), false).into(),
                    )),
                )
                .into(),
                NestedField::optional(
                    4,
                    "m",
                    Type::Map(MapType::new(
                        NestedField::map_key_element(5, Type::Primitive(PrimitiveType::String))
                            .into(),
                        NestedField::map_value_element(6, variant(), false).into(),
                    )),
                )
                .into(),
            ])
            .build()
            .unwrap();

        let storage = || {
            DataType::Struct(Fields::from(vec![
                Field::new("metadata", DataType::Binary, false),
                Field::new("value", DataType::Binary, true),
            ]))
        };
        let entries = Fields::from(vec![
            Field::new(MAP_KEY_FIELD_NAME, DataType::Utf8, false),
            Field::new(MAP_VALUE_FIELD_NAME, storage(), true),
        ]);
        let entries = Field::new(DEFAULT_MAP_FIELD_NAME, DataType::Struct(entries), false);
        let expected = ArrowSchema::new(vec![
            Field::new("v", storage(), true),
            Field::new(
                "l",
                DataType::List(Arc::new(Field::new(LIST_FIELD_NAME, storage(), true))),
                true,
            ),
            Field::new("m", DataType::Map(Arc::new(entries), false), true),
        ]);

        pretty_assertions::assert_eq!(
            strip_metadata_from_schema(&schema_to_arrow_schema(&schema).unwrap()).unwrap(),
            expected
        );
    }

    /// A dictionary-encoded field compares equal to a plain field of its value
    /// type once stripped, at any depth.
    #[test]
    fn test_strip_metadata_unwraps_dictionaries() {
        let schema = |dictionary_encoded: bool| {
            let maybe_dictionary = |key: DataType, value: DataType| {
                if dictionary_encoded {
                    DataType::Dictionary(Box::new(key), Box::new(value))
                } else {
                    value
                }
            };
            let element = Field::new(
                LIST_FIELD_NAME,
                maybe_dictionary(DataType::Int8, DataType::LargeUtf8),
                false,
            );
            ArrowSchema::new(vec![
                Field::new("d", maybe_dictionary(DataType::Int32, DataType::Utf8), true),
                Field::new("l", DataType::List(Arc::new(element)), true),
            ])
        };

        pretty_assertions::assert_eq!(
            strip_metadata_from_schema(&schema(true)).unwrap(),
            schema(false)
        );
    }

    #[test]
    fn test_strip_metadata_keeps_list_view_types() {
        let element = |name: &str| {
            Arc::new(
                Field::new(name, DataType::Int32, false)
                    .with_metadata(HashMap::from([("k".to_string(), name.to_string())])),
            )
        };
        let input = ArrowSchema::new(vec![
            Field::new("list_view", DataType::ListView(element("item")), true)
                .with_metadata(HashMap::from([("k".to_string(), "list_view".to_string())])),
            Field::new(
                "large_list_view",
                DataType::LargeListView(element("values")),
                false,
            ),
        ])
        .with_metadata(HashMap::from([("k".to_string(), "schema".to_string())]));

        let element = Arc::new(Field::new(LIST_FIELD_NAME, DataType::Int32, false));
        let expected = ArrowSchema::new(vec![
            Field::new("list_view", DataType::ListView(Arc::clone(&element)), true),
            Field::new("large_list_view", DataType::LargeListView(element), false),
        ]);

        pretty_assertions::assert_eq!(strip_metadata_from_schema(&input).unwrap(), expected);
    }
}
