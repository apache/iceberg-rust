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

/*!
 * Data Types
 */
use std::collections::HashMap;
use std::fmt;
use std::ops::Index;
use std::sync::{Arc, OnceLock};

use ::serde::de::{MapAccess, Visitor};
use serde::de::{Error, IntoDeserializer};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value as JsonValue;

use super::geospatial::{GeographyType, GeometryType, parse_geography, parse_geometry};
use super::values::Literal;
use crate::ensure_data_valid;
use crate::error::{Result, invalid_data};
use crate::spec::datatypes::_decimal::{MAX_PRECISION, REQUIRED_LENGTH};
use crate::spec::{FormatVersion, PrimitiveLiteral};

/// Field name for list type.
pub const LIST_FIELD_NAME: &str = "element";
/// Field name for map type's key.
pub const MAP_KEY_FIELD_NAME: &str = "key";
/// Field name for map type's value.
pub const MAP_VALUE_FIELD_NAME: &str = "value";

pub(crate) const MAX_DECIMAL_BYTES: u32 = 24;
pub(crate) const MAX_DECIMAL_PRECISION: u32 = 38;

mod _decimal {
    use once_cell::sync::Lazy;

    use crate::spec::{MAX_DECIMAL_BYTES, MAX_DECIMAL_PRECISION};

    // Max precision of bytes, starts from 1
    pub(super) static MAX_PRECISION: Lazy<[u32; MAX_DECIMAL_BYTES as usize]> = Lazy::new(|| {
        let mut ret: [u32; 24] = [0; 24];
        for (i, prec) in ret.iter_mut().enumerate() {
            *prec = 2f64.powi((8 * (i + 1) - 1) as i32).log10().floor() as u32;
        }

        ret
    });

    //  Required bytes of precision, starts from 1
    pub(super) static REQUIRED_LENGTH: Lazy<[u32; MAX_DECIMAL_PRECISION as usize]> =
        Lazy::new(|| {
            let mut ret: [u32; MAX_DECIMAL_PRECISION as usize] =
                [0; MAX_DECIMAL_PRECISION as usize];

            for (i, required_len) in ret.iter_mut().enumerate() {
                for j in 0..MAX_PRECISION.len() {
                    if MAX_PRECISION[j] >= ((i + 1) as u32) {
                        *required_len = (j + 1) as u32;
                        break;
                    }
                }
            }

            ret
        });
}

#[derive(Debug, PartialEq, Eq, Clone)]
/// All data types are either primitives or nested types, which are maps, lists, or structs.
pub enum Type {
    /// Primitive types
    Primitive(PrimitiveType),
    /// Struct type
    Struct(StructType),
    /// List type.
    List(ListType),
    /// Map type
    Map(MapType),
    /// Variant Type
    Variant(VariantType),
}

impl fmt::Display for Type {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Type::Primitive(primitive) => write!(f, "{primitive}"),
            Type::Struct(s) => write!(f, "{s}"),
            Type::List(_) => write!(f, "list"),
            Type::Map(_) => write!(f, "map"),
            Type::Variant(_) => write!(f, "variant"),
        }
    }
}

impl Type {
    /// Whether the type is primitive type.
    #[inline(always)]
    pub fn is_primitive(&self) -> bool {
        matches!(self, Type::Primitive(_))
    }

    /// Whether the type is struct type.
    #[inline(always)]
    pub fn is_struct(&self) -> bool {
        matches!(self, Type::Struct(_))
    }

    /// Whether the type is nested type.
    #[inline(always)]
    pub fn is_nested(&self) -> bool {
        matches!(self, Type::Struct(_) | Type::List(_) | Type::Map(_))
    }

    /// Whether the type is variant type.
    #[inline(always)]
    pub fn is_variant(&self) -> bool {
        matches!(self, Type::Variant(_))
    }

    /// Minimum [`FormatVersion`] required to support this type, **without** taking
    /// nested field types into account.
    ///
    /// `Unknown` / `TimestampNs` / `TimestamptzNs` / `Geometry` / `Geography` / `Variant` require
    /// [`FormatVersion::V3`]; every other type is valid from [`FormatVersion::V1`]. `Vector`
    /// requires v4, which [`FormatVersion`] lacks, so it reports V3 here and
    /// [`Schema::check_format_compatibility`] rejects it at every version. Mirrors Java's
    /// `Schema.MIN_FORMAT_VERSIONS` (a shallow lookup keyed by type id), so it
    /// intentionally does not recurse: callers needing the floor for a whole schema
    /// iterate its flattened fields (see [`Schema::calc_min_compatible_format`]).
    ///
    /// [`Schema::calc_min_compatible_format`]: crate::spec::Schema::calc_min_compatible_format
    /// [`Schema::check_format_compatibility`]: crate::spec::Schema::check_format_compatibility
    pub(crate) fn min_format_version(&self) -> FormatVersion {
        match self {
            Type::Primitive(
                PrimitiveType::Unknown
                | PrimitiveType::TimestampNs
                | PrimitiveType::TimestamptzNs
                | PrimitiveType::Geometry(_)
                | PrimitiveType::Geography(_)
                | PrimitiveType::Vector(_),
            )
            | Type::Variant(_) => FormatVersion::V3,
            _ => FormatVersion::V1,
        }
    }

    /// Convert Type to reference of PrimitiveType
    pub fn as_primitive_type(&self) -> Option<&PrimitiveType> {
        if let Type::Primitive(primitive_type) = self {
            Some(primitive_type)
        } else {
            None
        }
    }

    /// Convert Type to StructType
    pub fn to_struct_type(self) -> Option<StructType> {
        if let Type::Struct(struct_type) = self {
            Some(struct_type)
        } else {
            None
        }
    }

    /// Return max precision for decimal given `num_bytes` bytes.
    #[inline(always)]
    pub fn decimal_max_precision(num_bytes: u32) -> Result<u32> {
        ensure_data_valid!(
            num_bytes > 0 && num_bytes <= MAX_DECIMAL_BYTES,
            "Decimal length larger than {MAX_DECIMAL_BYTES} is not supported: {num_bytes}",
        );
        Ok(MAX_PRECISION[num_bytes as usize - 1])
    }

    /// Returns minimum bytes required for decimal with `precision`.
    #[inline(always)]
    pub fn decimal_required_bytes(precision: u32) -> Result<u32> {
        ensure_data_valid!(
            precision > 0 && precision <= MAX_DECIMAL_PRECISION,
            "Decimals with precision larger than {MAX_DECIMAL_PRECISION} are not supported: {precision}",
        );
        Ok(REQUIRED_LENGTH[precision as usize - 1])
    }

    /// Creates  decimal type.
    #[inline(always)]
    pub fn decimal(precision: u32, scale: u32) -> Result<Self> {
        validate_decimal_precision(precision)?;
        Ok(Type::Primitive(PrimitiveType::Decimal { precision, scale }))
    }

    /// Check if it's float or double type.
    #[inline(always)]
    pub fn is_floating_type(&self) -> bool {
        matches!(
            self,
            Type::Primitive(PrimitiveType::Float) | Type::Primitive(PrimitiveType::Double)
        )
    }
}

impl From<PrimitiveType> for Type {
    fn from(value: PrimitiveType) -> Self {
        Self::Primitive(value)
    }
}

impl From<StructType> for Type {
    fn from(value: StructType) -> Self {
        Type::Struct(value)
    }
}

impl From<ListType> for Type {
    fn from(value: ListType) -> Self {
        Type::List(value)
    }
}

impl From<MapType> for Type {
    fn from(value: MapType) -> Self {
        Type::Map(value)
    }
}

/// Primitive data types
#[derive(Debug, Serialize, Deserialize, PartialEq, Eq, Clone, Hash)]
#[serde(rename_all = "lowercase", remote = "Self")]
pub enum PrimitiveType {
    /// True or False
    Boolean,
    /// 32-bit signed integer
    Int,
    /// 64-bit signed integer
    Long,
    /// 32-bit IEEE 754 floating point.
    Float,
    /// 64-bit IEEE 754 floating point.
    Double,
    /// Fixed point decimal
    Decimal {
        /// Precision, must be 38 or less
        precision: u32,
        /// Scale
        scale: u32,
    },
    /// Calendar date without timezone or time.
    Date,
    /// Time of day in microsecond precision, without date or timezone.
    Time,
    /// Timestamp in microsecond precision, without timezone
    Timestamp,
    /// Timestamp in microsecond precision, with timezone
    Timestamptz,
    /// Timestamp in nanosecond precision, without timezone
    #[serde(rename = "timestamp_ns")]
    TimestampNs,
    /// Timestamp in nanosecond precision with timezone
    #[serde(rename = "timestamptz_ns")]
    TimestamptzNs,
    /// Arbitrary-length character sequences encoded in utf-8
    String,
    /// Universally Unique Identifiers, should use 16-byte fixed
    Uuid,
    /// Fixed length byte array
    Fixed(u64),
    /// Arbitrary-length byte array.
    Binary,
    /// Default / null column type used when a more specific type is not known.
    Unknown,
    /// Geometry values encoded as well-known binary.
    Geometry(GeometryType),
    /// Geography values encoded as well-known binary.
    Geography(GeographyType),
    /// Fixed-dimension vector of numeric elements.
    #[serde(skip)]
    Vector(VectorType),
}

/// Iceberg vector type.
#[derive(Debug, PartialEq, Eq, Clone, Hash)]
pub struct VectorType {
    element_type: VectorElementType,
    dimension: u32,
}

impl VectorType {
    /// Creates a vector type.
    ///
    /// # Errors
    ///
    /// Returns an error if `dimension` is zero or greater than `i32::MAX`.
    pub fn new(element_type: VectorElementType, dimension: u32) -> Result<Self> {
        ensure_data_valid!(dimension > 0, "Vector dimension must be greater than zero",);
        ensure_data_valid!(
            i32::try_from(dimension).is_ok(),
            "Vector dimension must not be greater than {}",
            i32::MAX
        );
        Ok(Self {
            element_type,
            dimension,
        })
    }

    /// Returns the element type.
    pub fn element_type(&self) -> VectorElementType {
        self.element_type
    }

    /// Returns the number of elements in each vector.
    pub fn dimension(&self) -> u32 {
        self.dimension
    }
}

/// Element type of a [`VectorType`].
#[derive(Debug, PartialEq, Eq, Clone, Copy, Hash)]
pub enum VectorElementType {
    /// 8-bit signed integer.
    Int8,
    /// 16-bit signed integer.
    Int16,
    /// 32-bit signed integer.
    Int32,
    /// 64-bit signed integer.
    Int64,
    /// 16-bit IEEE 754 floating point.
    Float16,
    /// 32-bit IEEE 754 floating point.
    Float32,
    /// 64-bit IEEE 754 floating point.
    Float64,
}

impl VectorElementType {
    fn parse(value: &str) -> Result<Self> {
        match value {
            "int8" => Ok(Self::Int8),
            "int16" => Ok(Self::Int16),
            "int32" => Ok(Self::Int32),
            "int64" => Ok(Self::Int64),
            "float16" => Ok(Self::Float16),
            "float32" => Ok(Self::Float32),
            "float64" => Ok(Self::Float64),
            _ => Err(invalid_data!("Unknown vector element type: {value}")),
        }
    }
}

impl fmt::Display for VectorElementType {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Int8 => "int8",
            Self::Int16 => "int16",
            Self::Int32 => "int32",
            Self::Int64 => "int64",
            Self::Float16 => "float16",
            Self::Float32 => "float32",
            Self::Float64 => "float64",
        })
    }
}

impl PrimitiveType {
    /// Check whether literal is compatible with the type.
    pub fn compatible(&self, literal: &PrimitiveLiteral) -> bool {
        matches!(
            (self, literal),
            (PrimitiveType::Boolean, PrimitiveLiteral::Boolean(_))
                | (PrimitiveType::Int, PrimitiveLiteral::Int(_))
                | (PrimitiveType::Long, PrimitiveLiteral::Long(_))
                | (PrimitiveType::Float, PrimitiveLiteral::Float(_))
                | (PrimitiveType::Double, PrimitiveLiteral::Double(_))
                | (PrimitiveType::Decimal { .. }, PrimitiveLiteral::Int128(_))
                | (PrimitiveType::Date, PrimitiveLiteral::Int(_))
                | (PrimitiveType::Time, PrimitiveLiteral::Long(_))
                | (PrimitiveType::Timestamp, PrimitiveLiteral::Long(_))
                | (PrimitiveType::Timestamptz, PrimitiveLiteral::Long(_))
                | (PrimitiveType::TimestampNs, PrimitiveLiteral::Long(_))
                | (PrimitiveType::TimestamptzNs, PrimitiveLiteral::Long(_))
                | (PrimitiveType::String, PrimitiveLiteral::String(_))
                | (PrimitiveType::Uuid, PrimitiveLiteral::UInt128(_))
                | (PrimitiveType::Fixed(_), PrimitiveLiteral::Binary(_))
                | (PrimitiveType::Binary, PrimitiveLiteral::Binary(_))
                | (PrimitiveType::Geometry(_), PrimitiveLiteral::Binary(_))
                | (PrimitiveType::Geography(_), PrimitiveLiteral::Binary(_))
        )
    }
}

impl Serialize for Type {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where S: Serializer {
        let type_serde = _serde::SerdeType::from(self);
        type_serde.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for Type {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where D: Deserializer<'de> {
        let type_serde = _serde::SerdeType::deserialize(deserializer)?;
        let r#type = Type::from(type_serde);
        match &r#type {
            Type::List(list) => list.element_field.check_unknown_is_optional(),
            Type::Map(map) => map
                .key_field
                .check_unknown_is_optional()
                .and_then(|_| map.value_field.check_unknown_is_optional()),
            _ => Ok(()),
        }
        .map_err(D::Error::custom)?;
        Ok(r#type)
    }
}

impl<'de> Deserialize<'de> for PrimitiveType {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where D: Deserializer<'de> {
        let s = String::deserialize(deserializer)?;
        if s.starts_with("decimal") {
            deserialize_decimal(s.into_deserializer())
        } else if s.starts_with("fixed") {
            deserialize_fixed(s.into_deserializer())
        } else if s.starts_with("vector") {
            deserialize_vector(s.into_deserializer())
        } else if s
            .get(..8)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("geometry"))
        {
            parse_geometry(&s).map_err(D::Error::custom)
        } else if s
            .get(..9)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("geography"))
        {
            parse_geography(&s).map_err(D::Error::custom)
        } else {
            PrimitiveType::deserialize(s.into_deserializer())
        }
    }
}

impl Serialize for PrimitiveType {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where S: Serializer {
        match self {
            PrimitiveType::Decimal { precision, scale } => {
                serialize_decimal(precision, scale, serializer)
            }
            PrimitiveType::Fixed(l) => serialize_fixed(l, serializer),
            PrimitiveType::Geometry(_) | PrimitiveType::Geography(_) | PrimitiveType::Vector(_) => {
                serializer.serialize_str(&self.to_string())
            }
            _ => PrimitiveType::serialize(self, serializer),
        }
    }
}

fn validate_decimal_precision(precision: u32) -> Result<()> {
    // Leave scale unconstrained for Java parity; the spec leaves scale > precision open.
    ensure_data_valid!(precision > 0, "Decimal precision must be greater than zero",);
    ensure_data_valid!(
        precision <= MAX_DECIMAL_PRECISION,
        "Decimals with precision larger than {MAX_DECIMAL_PRECISION} are not supported: {precision}",
    );
    Ok(())
}

fn deserialize_decimal<'de, D>(deserializer: D) -> std::result::Result<PrimitiveType, D::Error>
where D: Deserializer<'de> {
    let s = String::deserialize(deserializer)?;
    let malformed = || D::Error::custom(format!("Invalid decimal type: {s}"));

    let (precision, scale) = s
        .strip_prefix("decimal(")
        .and_then(|inner| inner.strip_suffix(')'))
        .ok_or_else(malformed)?
        .split_once(',')
        .ok_or_else(|| D::Error::custom(format!("Decimal requires precision and scale: {s}")))?;

    let (precision, scale) = (precision.trim(), scale.trim());
    if [precision, scale]
        .iter()
        .any(|token| token.is_empty() || !token.bytes().all(|byte| byte.is_ascii_digit()))
    {
        return Err(malformed());
    }
    let precision: u32 = precision.parse().map_err(D::Error::custom)?;
    let scale: u32 = scale.parse().map_err(D::Error::custom)?;
    validate_decimal_precision(precision).map_err(D::Error::custom)?;

    Ok(PrimitiveType::Decimal { precision, scale })
}

fn serialize_decimal<S>(
    precision: &u32,
    scale: &u32,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error>
where
    S: Serializer,
{
    serializer.serialize_str(&format!("decimal({precision}, {scale})"))
}

fn deserialize_fixed<'de, D>(deserializer: D) -> std::result::Result<PrimitiveType, D::Error>
where D: Deserializer<'de> {
    let s = String::deserialize(deserializer)?;

    let length = s
        .strip_prefix("fixed[")
        .and_then(|inner| inner.strip_suffix(']'))
        .map(str::trim)
        .filter(|length| !length.is_empty() && length.bytes().all(|byte| byte.is_ascii_digit()))
        .ok_or_else(|| D::Error::custom(format!("Invalid fixed type: {s}")))?;

    length
        .parse()
        .map(PrimitiveType::Fixed)
        .map_err(D::Error::custom)
}

fn serialize_fixed<S>(value: &u64, serializer: S) -> std::result::Result<S::Ok, S::Error>
where S: Serializer {
    serializer.serialize_str(&format!("fixed[{value}]"))
}

fn deserialize_vector<'de, D>(deserializer: D) -> std::result::Result<PrimitiveType, D::Error>
where D: Deserializer<'de> {
    let s = String::deserialize(deserializer)?;
    let malformed = || D::Error::custom(format!("Invalid vector type: {s}"));

    let (element_type, dimension) = s
        .strip_prefix("vector(")
        .and_then(|inner| inner.strip_suffix(')'))
        .and_then(|params| params.split_once(','))
        .ok_or_else(malformed)?;

    let element_type = VectorElementType::parse(element_type.trim()).map_err(D::Error::custom)?;
    let dimension = dimension.trim();
    if !dimension.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(malformed());
    }
    let dimension = dimension.parse().map_err(D::Error::custom)?;

    VectorType::new(element_type, dimension)
        .map(PrimitiveType::Vector)
        .map_err(D::Error::custom)
}

impl fmt::Display for PrimitiveType {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            PrimitiveType::Unknown => write!(f, "unknown"),
            PrimitiveType::Boolean => write!(f, "boolean"),
            PrimitiveType::Int => write!(f, "int"),
            PrimitiveType::Long => write!(f, "long"),
            PrimitiveType::Float => write!(f, "float"),
            PrimitiveType::Double => write!(f, "double"),
            PrimitiveType::Decimal { precision, scale } => {
                write!(f, "decimal({precision}, {scale})")
            }
            PrimitiveType::Date => write!(f, "date"),
            PrimitiveType::Time => write!(f, "time"),
            PrimitiveType::Timestamp => write!(f, "timestamp"),
            PrimitiveType::Timestamptz => write!(f, "timestamptz"),
            PrimitiveType::TimestampNs => write!(f, "timestamp_ns"),
            PrimitiveType::TimestamptzNs => write!(f, "timestamptz_ns"),
            PrimitiveType::String => write!(f, "string"),
            PrimitiveType::Uuid => write!(f, "uuid"),
            PrimitiveType::Fixed(size) => write!(f, "fixed({size})"),
            PrimitiveType::Binary => write!(f, "binary"),
            PrimitiveType::Geometry(geometry) => write!(f, "geometry({})", geometry.crs()),
            PrimitiveType::Geography(geography) => write!(
                f,
                "geography({}, {})",
                geography.crs(),
                geography.algorithm().as_str()
            ),
            PrimitiveType::Vector(vector) => write!(
                f,
                "vector({}, {})",
                vector.element_type(),
                vector.dimension()
            ),
        }
    }
}

/// DataType for a specific struct
#[derive(Debug, Serialize, Clone, Default)]
#[serde(rename = "struct", tag = "type")]
pub struct StructType {
    /// Struct fields
    fields: Vec<NestedFieldRef>,
    /// Lookup for index by field id
    #[serde(skip_serializing)]
    id_lookup: OnceLock<HashMap<i32, usize>>,
    #[serde(skip_serializing)]
    name_lookup: OnceLock<HashMap<String, usize>>,
}

impl<'de> Deserialize<'de> for StructType {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where D: Deserializer<'de> {
        #[derive(Deserialize)]
        #[serde(field_identifier, rename_all = "lowercase")]
        enum Field {
            Type,
            Fields,
        }

        struct StructTypeVisitor;

        impl<'de> Visitor<'de> for StructTypeVisitor {
            type Value = StructType;

            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                formatter.write_str("struct")
            }

            fn visit_map<V>(self, mut map: V) -> std::result::Result<StructType, V::Error>
            where V: MapAccess<'de> {
                let mut fields = None;
                while let Some(key) = map.next_key()? {
                    match key {
                        Field::Type => {
                            let type_val: String = map.next_value()?;
                            if type_val != "struct" {
                                return Err(Error::custom(format!(
                                    "expected type 'struct', got '{type_val}'"
                                )));
                            }
                        }
                        Field::Fields => {
                            if fields.is_some() {
                                return Err(Error::duplicate_field("fields"));
                            }
                            fields = Some(map.next_value()?);
                        }
                    }
                }
                let fields: Vec<NestedFieldRef> =
                    fields.ok_or_else(|| Error::missing_field("fields"))?;

                Ok(StructType::new(fields))
            }
        }

        const FIELDS: &[&str] = &["type", "fields"];
        deserializer.deserialize_struct("struct", FIELDS, StructTypeVisitor)
    }
}

impl StructType {
    /// Creates a struct type with the given fields.
    pub fn new(fields: Vec<NestedFieldRef>) -> Self {
        Self {
            fields,
            id_lookup: OnceLock::new(),
            name_lookup: OnceLock::new(),
        }
    }

    /// Get struct field with certain id
    pub fn field_by_id(&self, id: i32) -> Option<&NestedFieldRef> {
        self.field_id_to_index(id).map(|idx| &self.fields[idx])
    }

    fn field_id_to_index(&self, field_id: i32) -> Option<usize> {
        self.id_lookup
            .get_or_init(|| {
                HashMap::from_iter(self.fields.iter().enumerate().map(|(i, x)| (x.id, i)))
            })
            .get(&field_id)
            .copied()
    }

    /// Get struct field with certain field name
    pub fn field_by_name(&self, name: &str) -> Option<&NestedFieldRef> {
        self.field_name_to_index(name).map(|idx| &self.fields[idx])
    }

    fn field_name_to_index(&self, name: &str) -> Option<usize> {
        self.name_lookup
            .get_or_init(|| {
                HashMap::from_iter(
                    self.fields
                        .iter()
                        .enumerate()
                        .map(|(i, x)| (x.name.clone(), i)),
                )
            })
            .get(name)
            .copied()
    }

    /// Get fields.
    pub fn fields(&self) -> &[NestedFieldRef] {
        &self.fields
    }
}

impl PartialEq for StructType {
    fn eq(&self, other: &Self) -> bool {
        self.fields == other.fields
    }
}

impl Eq for StructType {}

impl Index<usize> for StructType {
    type Output = NestedField;

    fn index(&self, index: usize) -> &Self::Output {
        &self.fields[index]
    }
}

impl fmt::Display for StructType {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "struct<")?;
        for field in &self.fields {
            write!(f, "{}", field.field_type)?;
        }
        write!(f, ">")
    }
}

#[derive(Debug, PartialEq, Deserialize, Eq, Clone)]
#[serde(try_from = "SerdeNestedField")]
/// A struct is a tuple of typed values. Each field in the tuple is named and has an integer id that is unique in the table schema.
/// Each field can be either optional or required, meaning that values can (or cannot) be null. Fields may be any type.
/// Fields may have an optional comment or doc string. Fields can have default values.
pub struct NestedField {
    /// Id unique in table schema
    pub id: i32,
    /// Field Name
    pub name: String,
    /// Optional or required
    pub required: bool,
    /// Datatype
    pub field_type: Box<Type>,
    /// Fields may have an optional comment or doc string.
    pub doc: Option<String>,
    /// Used to populate the field’s value for all records that were written before the field was added to the schema
    pub initial_default: Option<Literal>,
    /// Used to populate the field’s value for any records written after the field was added to the schema, if the writer does not supply the field’s value
    pub write_default: Option<Literal>,
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq, Clone)]
#[serde(rename_all = "kebab-case")]
struct SerdeNestedField {
    pub id: i32,
    pub name: String,
    pub required: bool,
    #[serde(rename = "type")]
    pub field_type: Box<Type>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub doc: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub initial_default: Option<JsonValue>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub write_default: Option<JsonValue>,
}

impl TryFrom<SerdeNestedField> for NestedField {
    type Error = crate::Error;

    fn try_from(value: SerdeNestedField) -> Result<Self> {
        let initial_default = value
            .initial_default
            .map(|default| Literal::try_from_json(default, &value.field_type))
            .transpose()?
            .flatten();
        let write_default = value
            .write_default
            .map(|default| Literal::try_from_json(default, &value.field_type))
            .transpose()?
            .flatten();

        let field = NestedField {
            id: value.id,
            name: value.name,
            required: value.required,
            initial_default,
            write_default,
            field_type: value.field_type,
            doc: value.doc,
        };
        field.check_unknown_is_optional()?;
        Ok(field)
    }
}

impl TryFrom<NestedField> for SerdeNestedField {
    type Error = crate::Error;

    fn try_from(value: NestedField) -> Result<Self> {
        let NestedField {
            id,
            name,
            required,
            field_type,
            doc,
            initial_default,
            write_default,
        } = value;
        let to_json = |default: Option<Literal>, kind: &'static str| {
            default
                .map(|default| {
                    default.try_into_json(&field_type).map_err(|err| {
                        err.with_context("field_id", id.to_string())
                            .with_context("field_name", &name)
                            .with_context("default", kind)
                    })
                })
                .transpose()
        };
        let initial_default = to_json(initial_default, "initial-default")?;
        let write_default = to_json(write_default, "write-default")?;
        Ok(SerdeNestedField {
            id,
            name,
            required,
            field_type,
            doc,
            initial_default,
            write_default,
        })
    }
}

impl Serialize for NestedField {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where S: Serializer {
        SerdeNestedField::try_from(self.clone())
            .map_err(serde::ser::Error::custom)?
            .serialize(serializer)
    }
}

/// Reference to nested field.
pub type NestedFieldRef = Arc<NestedField>;

impl NestedField {
    /// Construct a new field.
    pub fn new(id: i32, name: impl ToString, field_type: impl Into<Type>, required: bool) -> Self {
        Self {
            id,
            name: name.to_string(),
            required,
            field_type: Box::new(field_type.into()),
            doc: None,
            initial_default: None,
            write_default: None,
        }
    }

    /// Construct a required field.
    pub fn required(id: i32, name: impl ToString, field_type: impl Into<Type>) -> Self {
        Self::new(id, name, field_type, true)
    }

    /// Construct an optional field.
    pub fn optional(id: i32, name: impl ToString, field_type: impl Into<Type>) -> Self {
        Self::new(id, name, field_type, false)
    }

    /// Construct list type's element field.
    pub fn list_element(id: i32, field_type: impl Into<Type>, required: bool) -> Self {
        Self::new(id, LIST_FIELD_NAME, field_type, required)
    }

    /// Construct map type's key field.
    pub fn map_key_element(id: i32, field_type: impl Into<Type>) -> Self {
        Self::required(id, MAP_KEY_FIELD_NAME, field_type)
    }

    /// Construct map type's value field.
    pub fn map_value_element(id: i32, field_type: impl Into<Type>, required: bool) -> Self {
        Self::new(id, MAP_VALUE_FIELD_NAME, field_type, required)
    }

    /// The spec requires a field of type `unknown` to be optional.
    fn check_unknown_is_optional(&self) -> Result<()> {
        ensure_data_valid!(
            !self.required || *self.field_type != Type::Primitive(PrimitiveType::Unknown),
            "Cannot create required field with unknown type: {}",
            self.name
        );
        Ok(())
    }

    /// Set the field's doc.
    pub fn with_doc(mut self, doc: impl ToString) -> Self {
        self.doc = Some(doc.to_string());
        self
    }

    /// Set the field's initial default value.
    pub fn with_initial_default(mut self, value: Literal) -> Self {
        self.initial_default = Some(value);
        self
    }

    /// Set the field's initial default value.
    pub fn with_write_default(mut self, value: Literal) -> Self {
        self.write_default = Some(value);
        self
    }

    /// Set the id of the field.
    pub(crate) fn with_id(mut self, id: i32) -> Self {
        self.id = id;
        self
    }
}

impl fmt::Display for NestedField {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}: ", self.id)?;
        write!(f, "{}: ", self.name)?;
        if self.required {
            write!(f, "required ")?;
        } else {
            write!(f, "optional ")?;
        }
        write!(f, "{} ", self.field_type)?;
        if let Some(doc) = &self.doc {
            write!(f, "{doc}")?;
        }
        Ok(())
    }
}

#[derive(Debug, PartialEq, Eq, Clone)]
/// A list is a collection of values with some element type. The element field has an integer id that is unique in the table schema.
/// Elements can be either optional or required. Element types may be any type.
pub struct ListType {
    /// Element field of list type.
    pub element_field: NestedFieldRef,
}

impl ListType {
    /// Construct a list type with the given element field.
    pub fn new(element_field: NestedFieldRef) -> Self {
        Self { element_field }
    }
}

/// Module for type serialization/deserialization.
pub(super) mod _serde {
    use std::borrow::Cow;

    use serde_derive::{Deserialize, Serialize};

    use crate::spec::datatypes::Type::Map;
    use crate::spec::datatypes::{
        ListType, MapType, NestedField, NestedFieldRef, PrimitiveType, StructType, Type,
        VariantType,
    };

    /// List type for serialization and deserialization
    #[derive(Serialize, Deserialize)]
    #[serde(untagged)]
    pub(super) enum SerdeType<'a> {
        #[serde(rename_all = "kebab-case")]
        List {
            r#type: String,
            element_id: i32,
            element_required: bool,
            element: Cow<'a, Type>,
        },
        Struct {
            r#type: String,
            fields: Cow<'a, [NestedFieldRef]>,
        },
        #[serde(rename_all = "kebab-case")]
        Map {
            r#type: String,
            key_id: i32,
            key: Cow<'a, Type>,
            value_id: i32,
            value_required: bool,
            value: Cow<'a, Type>,
        },
        Primitive(PrimitiveType),
        Variant(VariantType),
    }

    impl From<SerdeType<'_>> for Type {
        fn from(value: SerdeType) -> Self {
            match value {
                SerdeType::List {
                    r#type: _,
                    element_id,
                    element_required,
                    element,
                } => Self::List(ListType {
                    element_field: NestedField::list_element(
                        element_id,
                        element.into_owned(),
                        element_required,
                    )
                    .into(),
                }),
                SerdeType::Map {
                    r#type: _,
                    key_id,
                    key,
                    value_id,
                    value_required,
                    value,
                } => Map(MapType {
                    key_field: NestedField::map_key_element(key_id, key.into_owned()).into(),
                    value_field: NestedField::map_value_element(
                        value_id,
                        value.into_owned(),
                        value_required,
                    )
                    .into(),
                }),
                SerdeType::Struct { r#type: _, fields } => {
                    Self::Struct(StructType::new(fields.into_owned()))
                }
                SerdeType::Primitive(p) => Self::Primitive(p),
                SerdeType::Variant(v) => Self::Variant(v),
            }
        }
    }

    impl<'a> From<&'a Type> for SerdeType<'a> {
        fn from(value: &'a Type) -> Self {
            match value {
                Type::List(list) => SerdeType::List {
                    r#type: "list".to_string(),
                    element_id: list.element_field.id,
                    element_required: list.element_field.required,
                    element: Cow::Borrowed(&list.element_field.field_type),
                },
                Map(map) => SerdeType::Map {
                    r#type: "map".to_string(),
                    key_id: map.key_field.id,
                    key: Cow::Borrowed(&map.key_field.field_type),
                    value_id: map.value_field.id,
                    value_required: map.value_field.required,
                    value: Cow::Borrowed(&map.value_field.field_type),
                },
                Type::Struct(s) => SerdeType::Struct {
                    r#type: "struct".to_string(),
                    fields: Cow::Borrowed(&s.fields),
                },
                Type::Primitive(p) => SerdeType::Primitive(p.clone()),
                Type::Variant(v) => SerdeType::Variant(*v),
            }
        }
    }
}

#[derive(Debug, PartialEq, Eq, Clone)]
/// A map is a collection of key-value pairs with a key type and a value type.
/// Both the key field and value field each have an integer id that is unique in the table schema.
/// Map keys are required and map values can be either optional or required.
/// Both map keys and map values may be any type, including nested types.
pub struct MapType {
    /// Field for key.
    pub key_field: NestedFieldRef,
    /// Field for value.
    pub value_field: NestedFieldRef,
}

impl MapType {
    /// Construct a map type with the given key and value fields.
    pub fn new(key_field: NestedFieldRef, value_field: NestedFieldRef) -> Self {
        Self {
            key_field,
            value_field,
        }
    }

    /// Construct an optional map type with the given key and value fields.
    pub fn optional(
        key_id: i32,
        key_type: impl Into<Type>,
        value_id: i32,
        value_type: impl Into<Type>,
    ) -> Self {
        Self {
            key_field: NestedField::map_key_element(key_id, key_type).into(),
            value_field: NestedField::map_value_element(value_id, value_type, false).into(),
        }
    }

    /// Construct a required map type with the given key and value fields.
    pub fn required(
        key_id: i32,
        key_type: impl Into<Type>,
        value_id: i32,
        value_type: impl Into<Type>,
    ) -> Self {
        Self {
            key_field: NestedField::map_key_element(key_id, key_type).into(),
            value_field: NestedField::map_value_element(value_id, value_type, true).into(),
        }
    }
}

/// Variant type - can hold semi-structured data of any type.
/// This is an Iceberg V3 feature.
#[derive(Debug, PartialEq, Eq, Clone, Copy, Hash)]
pub struct VariantType;

impl fmt::Display for VariantType {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "variant")
    }
}

impl From<VariantType> for Type {
    fn from(_: VariantType) -> Self {
        Type::Variant(VariantType)
    }
}

impl Serialize for VariantType {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where S: Serializer {
        serializer.serialize_str("variant")
    }
}

impl<'de> Deserialize<'de> for VariantType {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where D: Deserializer<'de> {
        let s = String::deserialize(deserializer)?;
        if s == "variant" {
            Ok(VariantType)
        } else {
            Err(D::Error::custom(format!("expected 'variant', got '{s}'")))
        }
    }
}

#[cfg(test)]
mod tests {
    use std::hash::{Hash, Hasher};

    use pretty_assertions::assert_eq;
    use uuid::Uuid;

    use super::*;
    use crate::ErrorKind;
    use crate::spec::geospatial::{DEFAULT_GEOSPATIAL_CRS, EdgeInterpolationAlgorithm};
    use crate::spec::values::PrimitiveLiteral;

    fn check_type_serde(json: &str, expected_type: Type) {
        let desered_type: Type = serde_json::from_str(json).unwrap();
        assert_eq!(desered_type, expected_type);

        let sered_json = serde_json::to_string(&expected_type).unwrap();
        let parsed_json_value = serde_json::from_str::<serde_json::Value>(&sered_json).unwrap();
        let raw_json_value = serde_json::from_str::<serde_json::Value>(json).unwrap();

        assert_eq!(parsed_json_value, raw_json_value);
    }

    #[test]
    fn primitive_type_serde() {
        let record = r#"
    {
        "type": "struct",
        "fields": [
            {"id": 17, "name": "unknown_field", "required": false, "type": "unknown"},
            {"id": 1, "name": "bool_field", "required": true, "type": "boolean"},
            {"id": 2, "name": "int_field", "required": true, "type": "int"},
            {"id": 3, "name": "long_field", "required": true, "type": "long"},
            {"id": 4, "name": "float_field", "required": true, "type": "float"},
            {"id": 5, "name": "double_field", "required": true, "type": "double"},
            {"id": 6, "name": "decimal_field", "required": true, "type": "decimal(9, 2)"},
            {"id": 7, "name": "date_field", "required": true, "type": "date"},
            {"id": 8, "name": "time_field", "required": true, "type": "time"},
            {"id": 9, "name": "timestamp_field", "required": true, "type": "timestamp"},
            {"id": 10, "name": "timestamptz_field", "required": true, "type": "timestamptz"},
            {"id": 11, "name": "timestamp_ns_field", "required": true, "type": "timestamp_ns"},
            {"id": 12, "name": "timestamptz_ns_field", "required": true, "type": "timestamptz_ns"},
            {"id": 13, "name": "uuid_field", "required": true, "type": "uuid"},
            {"id": 14, "name": "fixed_field", "required": true, "type": "fixed[10]"},
            {"id": 15, "name": "binary_field", "required": true, "type": "binary"},
            {"id": 16, "name": "string_field", "required": true, "type": "string"}
        ]
    }
    "#;

        check_type_serde(
            record,
            Type::Struct(StructType {
                fields: vec![
                    NestedField::optional(
                        17,
                        "unknown_field",
                        Type::Primitive(PrimitiveType::Unknown),
                    )
                    .into(),
                    NestedField::required(1, "bool_field", Type::Primitive(PrimitiveType::Boolean))
                        .into(),
                    NestedField::required(2, "int_field", Type::Primitive(PrimitiveType::Int))
                        .into(),
                    NestedField::required(3, "long_field", Type::Primitive(PrimitiveType::Long))
                        .into(),
                    NestedField::required(4, "float_field", Type::Primitive(PrimitiveType::Float))
                        .into(),
                    NestedField::required(
                        5,
                        "double_field",
                        Type::Primitive(PrimitiveType::Double),
                    )
                    .into(),
                    NestedField::required(
                        6,
                        "decimal_field",
                        Type::Primitive(PrimitiveType::Decimal {
                            precision: 9,
                            scale: 2,
                        }),
                    )
                    .into(),
                    NestedField::required(7, "date_field", Type::Primitive(PrimitiveType::Date))
                        .into(),
                    NestedField::required(8, "time_field", Type::Primitive(PrimitiveType::Time))
                        .into(),
                    NestedField::required(
                        9,
                        "timestamp_field",
                        Type::Primitive(PrimitiveType::Timestamp),
                    )
                    .into(),
                    NestedField::required(
                        10,
                        "timestamptz_field",
                        Type::Primitive(PrimitiveType::Timestamptz),
                    )
                    .into(),
                    NestedField::required(
                        11,
                        "timestamp_ns_field",
                        Type::Primitive(PrimitiveType::TimestampNs),
                    )
                    .into(),
                    NestedField::required(
                        12,
                        "timestamptz_ns_field",
                        Type::Primitive(PrimitiveType::TimestamptzNs),
                    )
                    .into(),
                    NestedField::required(13, "uuid_field", Type::Primitive(PrimitiveType::Uuid))
                        .into(),
                    NestedField::required(
                        14,
                        "fixed_field",
                        Type::Primitive(PrimitiveType::Fixed(10)),
                    )
                    .into(),
                    NestedField::required(
                        15,
                        "binary_field",
                        Type::Primitive(PrimitiveType::Binary),
                    )
                    .into(),
                    NestedField::required(
                        16,
                        "string_field",
                        Type::Primitive(PrimitiveType::String),
                    )
                    .into(),
                ],
                id_lookup: OnceLock::default(),
                name_lookup: OnceLock::default(),
            }),
        )
    }

    #[test]
    fn primitive_type_geospatial() {
        let cases = vec![
            (
                r#""geometry""#,
                PrimitiveType::Geometry(GeometryType::default()),
                "geometry(OGC:CRS84)",
            ),
            (
                r#""GeOmEtRy ( EPSG:3857 )""#,
                PrimitiveType::Geometry(GeometryType::new(Some("EPSG:3857".to_string())).unwrap()),
                "geometry(EPSG:3857)",
            ),
            (
                r#""GEOGRAPHY""#,
                PrimitiveType::Geography(GeographyType::default()),
                "geography(OGC:CRS84, spherical)",
            ),
            (
                r#""GeOgRaPhY ( OGC:CRS27 , KARNEY )""#,
                PrimitiveType::Geography(
                    GeographyType::new(
                        Some("OGC:CRS27".to_string()),
                        EdgeInterpolationAlgorithm::Karney,
                    )
                    .unwrap(),
                ),
                "geography(OGC:CRS27, karney)",
            ),
        ];

        for (json, expected, display) in cases {
            let actual: PrimitiveType = serde_json::from_str(json).unwrap();
            assert_eq!(
                actual, expected,
                "parsed primitive type did not match expectation"
            );
            assert_eq!(actual.to_string(), display, "display impl did not match");
            assert_eq!(
                serde_json::to_string(&actual).unwrap(),
                format!(r#""{display}""#),
                "JSON serialization did not match expectation"
            );
        }

        let equivalent_default = GeometryType::new(Some("EPSG:4326".to_string())).unwrap();
        assert_eq!(equivalent_default.crs(), "EPSG:4326");
        assert_ne!(equivalent_default, GeometryType::default());
        let lowercase_default =
            GeometryType::new(Some(DEFAULT_GEOSPATIAL_CRS.to_ascii_lowercase())).unwrap();
        assert_eq!(lowercase_default, GeometryType::default());
        let mut lowercase_hash = std::collections::hash_map::DefaultHasher::new();
        lowercase_default.hash(&mut lowercase_hash);
        let mut default_hash = std::collections::hash_map::DefaultHasher::new();
        GeometryType::default().hash(&mut default_hash);
        assert_eq!(lowercase_hash.finish(), default_hash.finish());
        assert!(
            serde_json::from_str::<PrimitiveType>(r#""geography(OGC:CRS27,unknown)""#).is_err()
        );
    }

    #[test]
    fn struct_type() {
        let record = r#"
        {
            "type": "struct",
            "fields": [
                {
                    "id": 1,
                    "name": "id",
                    "required": true,
                    "type": "uuid",
                    "initial-default": "0db3e2a8-9d1d-42b9-aa7b-74ebe558dceb",
                    "write-default": "ec5911be-b0a7-458c-8438-c9a3e53cffae"
                }, {
                    "id": 2,
                    "name": "data",
                    "required": false,
                    "type": "int"
                }
            ]
        }
        "#;

        check_type_serde(
            record,
            Type::Struct(StructType {
                fields: vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Uuid))
                        .with_initial_default(Literal::Primitive(PrimitiveLiteral::UInt128(
                            Uuid::parse_str("0db3e2a8-9d1d-42b9-aa7b-74ebe558dceb")
                                .unwrap()
                                .as_u128(),
                        )))
                        .with_write_default(Literal::Primitive(PrimitiveLiteral::UInt128(
                            Uuid::parse_str("ec5911be-b0a7-458c-8438-c9a3e53cffae")
                                .unwrap()
                                .as_u128(),
                        )))
                        .into(),
                    NestedField::optional(2, "data", Type::Primitive(PrimitiveType::Int)).into(),
                ],
                id_lookup: HashMap::from([(1, 0), (2, 1)]).into(),
                name_lookup: HashMap::from([("id".to_string(), 0), ("data".to_string(), 1)]).into(),
            }),
        )
    }

    #[test]
    fn test_deeply_nested_struct() {
        let record = r#"
{
  "type": "struct",
  "fields": [
    {
      "id": 1,
      "name": "id",
      "required": true,
      "type": "uuid",
      "initial-default": "0db3e2a8-9d1d-42b9-aa7b-74ebe558dceb",
      "write-default": "ec5911be-b0a7-458c-8438-c9a3e53cffae"
    },
    {
      "id": 2,
      "name": "data",
      "required": false,
      "type": "int"
    },
    {
      "id": 3,
      "name": "address",
      "required": true,
      "type": {
        "type": "struct",
        "fields": [
          {
            "id": 4,
            "name": "street",
            "required": true,
            "type": "string"
          },
          {
            "id": 5,
            "name": "province",
            "required": false,
            "type": "string"
          },
          {
            "id": 6,
            "name": "zip",
            "required": true,
            "type": "int"
          }
        ]
      }
    }
  ]
}
"#;

        let struct_type = Type::Struct(StructType::new(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Uuid))
                .with_initial_default(Literal::Primitive(PrimitiveLiteral::UInt128(
                    Uuid::parse_str("0db3e2a8-9d1d-42b9-aa7b-74ebe558dceb")
                        .unwrap()
                        .as_u128(),
                )))
                .with_write_default(Literal::Primitive(PrimitiveLiteral::UInt128(
                    Uuid::parse_str("ec5911be-b0a7-458c-8438-c9a3e53cffae")
                        .unwrap()
                        .as_u128(),
                )))
                .into(),
            NestedField::optional(2, "data", Type::Primitive(PrimitiveType::Int)).into(),
            NestedField::required(
                3,
                "address",
                Type::Struct(StructType::new(vec![
                    NestedField::required(4, "street", Type::Primitive(PrimitiveType::String))
                        .into(),
                    NestedField::optional(5, "province", Type::Primitive(PrimitiveType::String))
                        .into(),
                    NestedField::required(6, "zip", Type::Primitive(PrimitiveType::Int)).into(),
                ])),
            )
            .into(),
        ]));

        check_type_serde(record, struct_type)
    }

    #[test]
    fn list() {
        let record = r#"
        {
            "type": "list",
            "element-id": 3,
            "element-required": true,
            "element": "string"
        }
        "#;

        check_type_serde(
            record,
            Type::List(ListType {
                element_field: NestedField::list_element(
                    3,
                    Type::Primitive(PrimitiveType::String),
                    true,
                )
                .into(),
            }),
        );
    }

    #[test]
    fn map() {
        let record = r#"
        {
            "type": "map",
            "key-id": 4,
            "key": "string",
            "value-id": 5,
            "value-required": false,
            "value": "double"
        }
        "#;

        check_type_serde(
            record,
            Type::Map(MapType {
                key_field: NestedField::map_key_element(4, Type::Primitive(PrimitiveType::String))
                    .into(),
                value_field: NestedField::map_value_element(
                    5,
                    Type::Primitive(PrimitiveType::Double),
                    false,
                )
                .into(),
            }),
        );

        check_type_serde(
            record,
            Type::Map(MapType::optional(
                4,
                Type::Primitive(PrimitiveType::String),
                5,
                Type::Primitive(PrimitiveType::Double),
            )),
        );
    }

    #[test]
    fn map_int() {
        let record = r#"
        {
            "type": "map",
            "key-id": 4,
            "key": "int",
            "value-id": 5,
            "value-required": false,
            "value": "string"
        }
        "#;

        check_type_serde(
            record,
            Type::Map(MapType {
                key_field: NestedField::map_key_element(4, Type::Primitive(PrimitiveType::Int))
                    .into(),
                value_field: NestedField::map_value_element(
                    5,
                    Type::Primitive(PrimitiveType::String),
                    false,
                )
                .into(),
            }),
        );

        check_type_serde(
            record,
            Type::Map(MapType::optional(
                4,
                Type::Primitive(PrimitiveType::Int),
                5,
                Type::Primitive(PrimitiveType::String),
            )),
        );
    }

    #[test]
    fn map_required_int() {
        let record = r#"
        {
            "type": "map",
            "key-id": 4,
            "key": "int",
            "value-id": 5,
            "value-required": true,
            "value": "string"
        }
        "#;

        check_type_serde(
            record,
            Type::Map(MapType::required(
                4,
                Type::Primitive(PrimitiveType::Int),
                5,
                Type::Primitive(PrimitiveType::String),
            )),
        );
    }

    #[test]
    fn test_decimal_precision() {
        let expected_max_precision = [
            2, 4, 6, 9, 11, 14, 16, 18, 21, 23, 26, 28, 31, 33, 35, 38, 40, 43, 45, 47, 50, 52, 55,
            57,
        ];
        for (i, max_precision) in expected_max_precision.iter().enumerate() {
            assert_eq!(
                *max_precision,
                Type::decimal_max_precision(i as u32 + 1).unwrap(),
                "Failed calculate max precision for {i}"
            );
        }

        assert_eq!(5, Type::decimal_required_bytes(10).unwrap());
        assert_eq!(16, Type::decimal_required_bytes(38).unwrap());
    }

    #[test]
    fn test_reject_malformed_decimal_and_fixed_type_strings() {
        for invalid in [
            r#""decimal(50, 2)""#,
            r#""decimal(0, 0)""#,
            r#""decimal(decimal(5, 2)))""#,
            r#""decimal(decimal(5, 2)""#,
            r#""decimal(5, 2""#,
            r#""decimal(5, 2)))))""#,
            r#""decimal(5, 2, 3)""#,
            r#""decimal(-5, 2)""#,
            r#""decimal(5, -2)""#,
            r#""decimal(-5, -2)""#,
            r#""decimal(-2, -5)""#,
            r#""decimal((5, 2))""#,
            r#""decimal[5, 2]""#,
            r#""decimal()""#,
            r#""fixed[fixed[16]]]""#,
            r#""fixed[16""#,
            r#""fixed[16]]]""#,
            r#""fixed[[16]]""#,
            r#""fixed[[16]""#,
            r#""fixed(16)""#,
            r#""fixed[]""#,
        ] {
            assert!(
                serde_json::from_str::<Type>(invalid).is_err(),
                "expected {invalid} to be rejected"
            );
        }
    }

    #[test]
    fn test_reject_leading_plus_in_type_strings() {
        for invalid in [
            r#""decimal(+5, 2)""#,
            r#""decimal(5, +2)""#,
            r#""decimal(+5, +2)""#,
            r#""fixed[+16]""#,
        ] {
            assert!(serde_json::from_str::<Type>(invalid).is_err(), "{invalid}");
            assert!(
                serde_json::from_str::<PrimitiveType>(invalid).is_err(),
                "{invalid}"
            );
        }
    }

    #[test]
    fn test_decimal_constructor_json_roundtrip() {
        for (precision, scale) in [(1, 0), (5, 5), (5, 8), (38, 38)] {
            let decimal = Type::decimal(precision, scale).unwrap();
            let serialized = serde_json::to_string(&decimal).unwrap();
            let reparsed: Type = serde_json::from_str(&serialized).unwrap();
            assert_eq!(reparsed, decimal);
            let primitive: PrimitiveType = serde_json::from_str(&serialized).unwrap();
            assert_eq!(Type::Primitive(primitive), decimal);
        }
        for precision in [0, 39] {
            assert!(Type::decimal(precision, 0).is_err());
            let json = format!(r#""decimal({precision}, 0)""#);
            assert!(serde_json::from_str::<Type>(&json).is_err());
            assert!(serde_json::from_str::<PrimitiveType>(&json).is_err());
        }
    }

    #[test]
    fn test_empty_decimal_and_fixed_tokens() {
        for invalid in [
            r#""decimal(, 2)""#,
            r#""decimal(5,)""#,
            r#""decimal( , )""#,
            r#""fixed[]""#,
            r#""fixed[ ]""#,
        ] {
            assert!(serde_json::from_str::<Type>(invalid).is_err(), "{invalid}");
            assert!(
                serde_json::from_str::<PrimitiveType>(invalid).is_err(),
                "{invalid}"
            );
        }
    }

    #[test]
    fn test_decimal_and_fixed_overflow_errors() {
        for invalid in [
            r#""decimal(9999999999, 2)""#,
            r#""decimal(5, 9999999999)""#,
            r#""fixed[18446744073709551616]""#,
        ] {
            assert!(serde_json::from_str::<Type>(invalid).is_err(), "{invalid}");
            let error = serde_json::from_str::<PrimitiveType>(invalid).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("number too large to fit in target type"),
                "unexpected error for {invalid}: {error}"
            );
        }
    }

    #[test]
    fn test_decimal_zero_precision_error() {
        let error = serde_json::from_str::<PrimitiveType>(r#""decimal(0, 0)""#).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("Decimal precision must be greater than zero"),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn test_accept_valid_decimal_and_fixed_type_strings() {
        for (json, canonical, expected) in [
            (
                r#""decimal(9, 2)""#,
                r#""decimal(9, 2)""#,
                Type::Primitive(PrimitiveType::Decimal {
                    precision: 9,
                    scale: 2,
                }),
            ),
            (
                r#""decimal(38, 10)""#,
                r#""decimal(38, 10)""#,
                Type::Primitive(PrimitiveType::Decimal {
                    precision: 38,
                    scale: 10,
                }),
            ),
            (
                r#""decimal(5,2)""#,
                r#""decimal(5, 2)""#,
                Type::Primitive(PrimitiveType::Decimal {
                    precision: 5,
                    scale: 2,
                }),
            ),
            (
                r#""decimal(5, 0)""#,
                r#""decimal(5, 0)""#,
                Type::Primitive(PrimitiveType::Decimal {
                    precision: 5,
                    scale: 0,
                }),
            ),
            (
                r#""decimal(5, 5)""#,
                r#""decimal(5, 5)""#,
                Type::Primitive(PrimitiveType::Decimal {
                    precision: 5,
                    scale: 5,
                }),
            ),
            (
                r#""fixed[16]""#,
                r#""fixed[16]""#,
                Type::Primitive(PrimitiveType::Fixed(16)),
            ),
        ] {
            check_type_serde_roundtrip_value(json, canonical, expected);
        }
    }

    fn check_type_serde_roundtrip_value(json: &str, canonical: &str, expected_type: Type) {
        let parsed: Type = serde_json::from_str(json).unwrap();
        assert_eq!(parsed, expected_type);
        let serialized = serde_json::to_string(&parsed).unwrap();
        assert_eq!(serialized, canonical);
        let primitive: PrimitiveType = serde_json::from_str(json).unwrap();
        assert_eq!(serde_json::to_string(&primitive).unwrap(), canonical);
        let reparsed: Type = serde_json::from_str(&serialized).unwrap();
        assert_eq!(reparsed, expected_type);
    }

    #[test]
    fn test_primitive_type_compatible() {
        let pairs = vec![
            (PrimitiveType::Boolean, PrimitiveLiteral::Boolean(true)),
            (PrimitiveType::Int, PrimitiveLiteral::Int(1)),
            (PrimitiveType::Long, PrimitiveLiteral::Long(1)),
            (PrimitiveType::Float, PrimitiveLiteral::Float(1.0.into())),
            (PrimitiveType::Double, PrimitiveLiteral::Double(1.0.into())),
            (
                PrimitiveType::Decimal {
                    precision: 9,
                    scale: 2,
                },
                PrimitiveLiteral::Int128(1),
            ),
            (PrimitiveType::Date, PrimitiveLiteral::Int(1)),
            (PrimitiveType::Time, PrimitiveLiteral::Long(1)),
            (PrimitiveType::Timestamptz, PrimitiveLiteral::Long(1)),
            (PrimitiveType::Timestamp, PrimitiveLiteral::Long(1)),
            (PrimitiveType::TimestamptzNs, PrimitiveLiteral::Long(1)),
            (PrimitiveType::TimestampNs, PrimitiveLiteral::Long(1)),
            (
                PrimitiveType::Uuid,
                PrimitiveLiteral::UInt128(Uuid::new_v4().as_u128()),
            ),
            (PrimitiveType::Fixed(8), PrimitiveLiteral::Binary(vec![1])),
            (PrimitiveType::Binary, PrimitiveLiteral::Binary(vec![1])),
            (
                PrimitiveType::Geometry(GeometryType::default()),
                PrimitiveLiteral::Binary(vec![1]),
            ),
            (
                PrimitiveType::Geography(GeographyType::default()),
                PrimitiveLiteral::Binary(vec![1]),
            ),
        ];
        for (ty, literal) in pairs {
            assert!(ty.compatible(&literal));
        }

        assert!(!PrimitiveType::Unknown.compatible(&PrimitiveLiteral::Int(1)));
    }

    #[test]
    fn test_vector_type_serde() {
        for (name, element_type) in [
            ("int8", VectorElementType::Int8),
            ("int16", VectorElementType::Int16),
            ("int32", VectorElementType::Int32),
            ("int64", VectorElementType::Int64),
            ("float16", VectorElementType::Float16),
            ("float32", VectorElementType::Float32),
            ("float64", VectorElementType::Float64),
        ] {
            let expected = Type::Primitive(PrimitiveType::Vector(
                VectorType::new(element_type, 768).unwrap(),
            ));
            let canonical = format!(r#""vector({name}, 768)""#);

            check_type_serde(&canonical, expected.clone());
            check_type_serde_roundtrip_value(
                &format!(r#""vector( {name} ,768 )""#),
                &canonical,
                expected,
            );
        }
    }

    #[test]
    fn test_vector_type_display() {
        let vector = VectorType::new(VectorElementType::Float32, 768).unwrap();

        assert_eq!(
            PrimitiveType::Vector(vector).to_string(),
            "vector(float32, 768)"
        );
    }

    #[test]
    fn test_reject_invalid_vector_type_strings() {
        for invalid in [
            r#""vector""#,
            r#""vector()""#,
            r#""vector(float32)""#,
            r#""vector(float32,)""#,
            r#""vector(, 768)""#,
            r#""vector(float32, 768, 1)""#,
            r#""vector(float32, 768""#,
            r#""vector(float32, 768))""#,
            r#""vector(float32, 768) x""#,
            r#""vector[float32, 768]""#,
            r#""vector(float, 768)""#,
            r#""vector(Float32, 768)""#,
            r#""vector(float32, 0)""#,
            r#""vector(float32, -1)""#,
            r#""vector(float32, +1)""#,
            r#""vector(float32, 2147483648)""#,
            r#""vector(float32, 4294967296)""#,
        ] {
            assert!(serde_json::from_str::<Type>(invalid).is_err(), "{invalid}");
            assert!(
                serde_json::from_str::<PrimitiveType>(invalid).is_err(),
                "{invalid}"
            );
        }
    }

    #[test]
    fn test_vector_type_max_dimension() {
        let max = i32::MAX as u32;
        let vector: PrimitiveType =
            serde_json::from_str(r#""vector(float32, 2147483647)""#).unwrap();

        assert_eq!(
            vector,
            PrimitiveType::Vector(VectorType::new(VectorElementType::Float32, max).unwrap())
        );

        let error = VectorType::new(VectorElementType::Float32, max + 1).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::DataInvalid);
        assert_eq!(
            error.message(),
            "Vector dimension must not be greater than 2147483647"
        );
    }

    #[test]
    fn test_vector_type_rejects_zero_dimension() {
        let error = VectorType::new(VectorElementType::Int8, 0).unwrap_err();

        assert_eq!(error.kind(), ErrorKind::DataInvalid);
        assert_eq!(
            error.message(),
            "Vector dimension must be greater than zero"
        );
    }

    #[test]
    fn variant_type_serde() {
        let json = r#"{"id": 1, "name": "v", "required": true, "type": "variant"}"#;
        let field: NestedField = serde_json::from_str(json).unwrap();
        assert_eq!(*field.field_type, Type::Variant(VariantType));

        let serialized = serde_json::to_string(&field).unwrap();
        let roundtrip: NestedField = serde_json::from_str(&serialized).unwrap();
        assert_eq!(field, roundtrip);
    }

    #[test]
    fn nested_field_rejects_invalid_map_defaults() {
        for default_name in ["initial-default", "write-default"] {
            let json = format!(
                r#"{{
                    "id": 1,
                    "name": "properties",
                    "required": false,
                    "type": {{
                        "type": "map",
                        "key-id": 2,
                        "key": "string",
                        "value-id": 3,
                        "value-required": false,
                        "value": "int"
                    }},
                    "{default_name}": {{"keys": ["a", "b"], "values": [1]}}
                }}"#
            );

            let error = serde_json::from_str::<NestedField>(&json).unwrap_err();
            assert!(error.to_string().contains("must have the same length"));
        }
    }

    #[rstest::rstest]
    #[case::initial_default(
        NestedField::optional(1, "i", PrimitiveType::Int).with_initial_default(Literal::string("a"))
    )]
    #[case::write_default(
        NestedField::optional(1, "i", PrimitiveType::Int).with_write_default(Literal::string("a"))
    )]
    fn nested_field_with_default_of_wrong_type_has_no_json_form(#[case] field: NestedField) {
        let error = SerdeNestedField::try_from(field).unwrap_err();

        assert_eq!(error.kind(), ErrorKind::DataInvalid);
        assert_eq!(
            error.message(),
            "The iceberg value doesn't fit to the iceberg type."
        );
    }

    #[test]
    fn nested_field_serialization_fails_for_default_without_json_form() {
        let field = NestedField::optional(
            1,
            "s",
            StructType::new(vec![
                NestedField::optional(2, "i", PrimitiveType::Int)
                    .with_initial_default(Literal::string("a"))
                    .into(),
            ]),
        );

        let error = serde_json::to_string(&field).unwrap_err();

        // serde keeps the iceberg error only as text, so the category is all there is to check.
        assert!(error.is_data());
    }

    #[test]
    fn struct_type_with_type_field() {
        // Test that StructType properly deserializes JSON with "type":"struct" field
        // This was previously broken because the deserializer wasn't consuming the type field value
        let json = r#"
        {
            "type": "struct",
            "fields": [
                {"id": 1, "name": "field1", "required": true, "type": "string"}
            ]
        }
        "#;

        let struct_type: StructType = serde_json::from_str(json)
            .expect("Should successfully deserialize StructType with type field");

        assert_eq!(struct_type.fields().len(), 1);
        assert_eq!(struct_type.fields()[0].name, "field1");
    }

    #[test]
    fn struct_type_rejects_wrong_type() {
        // Test that StructType validation rejects incorrect type field values
        let json = r#"
        {
            "type": "list",
            "fields": [
                {"id": 1, "name": "field1", "required": true, "type": "string"}
            ]
        }
        "#;

        let result = serde_json::from_str::<StructType>(json);
        assert!(
            result.is_err(),
            "Should reject StructType with wrong type field"
        );
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("expected type 'struct'")
        );
    }
}
