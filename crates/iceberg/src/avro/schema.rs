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

//! Conversion between iceberg and avro schema.
use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::Write as _;
use std::sync::Arc;

use apache_avro::Schema as AvroSchema;
use apache_avro::schema::{
    ArraySchema, DecimalSchema, FixedSchema, InnerDecimalSchema, MapSchema, Name,
    RecordField as AvroRecordField, RecordSchema, UnionSchema, UuidSchema,
};
use itertools::{Either, Itertools};
use serde_json::{Number, Value};

use crate::error::invalid_data;
use crate::spec::{
    ListType, MapType, NestedField, NestedFieldRef, PrimitiveType, Schema, SchemaVisitor,
    StructType, Type, VariantType, visit_schema,
};
use crate::{Error, ErrorKind, Result, ensure_data_valid};

const ELEMENT_ID: &str = "element-id";
pub(crate) const FIELD_ID_PROP: &str = "field-id";
/// The Iceberg name of a field whose Avro name differs from it, as Java writes
/// it (`AvroSchemaUtil.ICEBERG_FIELD_NAME_PROP`).
const ICEBERG_FIELD_NAME_PROP: &str = "iceberg-field-name";
const KEY_ID: &str = "key-id";
const VALUE_ID: &str = "value-id";
const MAP_LOGICAL_TYPE: &str = "map";
// This const may better to maintain in avro-rs.
const LOGICAL_TYPE: &str = "logicalType";

struct SchemaToAvroSchema {
    schema: String,
    /// Names of the `fixed` types defined so far. Avro allows one definition per
    /// name, and the visitor reaches fields in the order they're serialized.
    defined_names: HashSet<Name>,
}

impl SchemaToAvroSchema {
    /// Returns a reference to `schema` by name if a type with its name was
    /// already defined, and `schema` itself otherwise.
    fn define_once(&mut self, schema: AvroSchema) -> AvroSchema {
        let name = match &schema {
            AvroSchema::Fixed(FixedSchema { name, .. })
            | AvroSchema::Uuid(UuidSchema::Fixed(FixedSchema { name, .. }))
            | AvroSchema::Decimal(DecimalSchema {
                inner: InnerDecimalSchema::Fixed(FixedSchema { name, .. }),
                ..
            }) => name.clone(),
            _ => return schema,
        };
        if self.defined_names.insert(name.clone()) {
            schema
        } else {
            AvroSchema::Ref { name }
        }
    }
}

type AvroSchemaOrField = Either<AvroSchema, AvroRecordField>;

impl SchemaVisitor for SchemaToAvroSchema {
    type T = AvroSchemaOrField;

    fn schema(&mut self, _schema: &Schema, value: AvroSchemaOrField) -> Result<AvroSchemaOrField> {
        let mut avro_schema = value.unwrap_left();

        if let AvroSchema::Record(record) = &mut avro_schema {
            record.name = Name::new(self.schema.as_str())?;
        } else {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "Schema result must be avro record!",
            ));
        }

        Ok(Either::Left(avro_schema))
    }

    fn field(
        &mut self,
        field: &NestedFieldRef,
        avro_schema: AvroSchemaOrField,
    ) -> Result<AvroSchemaOrField> {
        let mut field_schema = avro_schema.unwrap_left();
        if let AvroSchema::Record(record) = &mut field_schema {
            record.name = Name::new(format!("r{}", field.id))?;
        }

        if !field.required {
            if is_avro_null(&field_schema) {
                // Unknown maps directly to Avro null. Wrapping it as optional would create
                // an invalid union with duplicate null variants.
                field_schema = AvroSchema::Null;
            } else {
                field_schema = avro_optional(field_schema)?;
            }
        }

        let default = if let Some(literal) = &field.initial_default {
            Some(literal.clone().try_into_json(&field.field_type)?)
        } else if !field.required {
            Some(Value::Null)
        } else {
            None
        };

        ensure_data_valid!(
            !field.name.is_empty(),
            "Field {} has an empty name, which Avro does not allow",
            field.id
        );
        let name = avro_field_name(&field.name);
        let renamed = matches!(name, Cow::Owned(_));
        let mut avro_record_field = AvroRecordField {
            name: name.into_owned(),
            schema: field_schema,
            doc: field.doc.clone(),
            aliases: Vec::new(),
            default,
            custom_attributes: Default::default(),
        };

        // Keep the name of a renamed field, as Java's `TypeToSchema` does.
        if renamed {
            avro_record_field.custom_attributes.insert(
                ICEBERG_FIELD_NAME_PROP.to_string(),
                Value::String(field.name.clone()),
            );
        }
        avro_record_field.custom_attributes.insert(
            FIELD_ID_PROP.to_string(),
            Value::Number(Number::from(field.id)),
        );

        Ok(Either::Right(avro_record_field))
    }

    fn r#struct(
        &mut self,
        struct_type: &StructType,
        results: Vec<AvroSchemaOrField>,
    ) -> Result<AvroSchemaOrField> {
        let avro_fields = results.into_iter().map(|r| r.unwrap_right()).collect_vec();

        // Sanitizing can give two fields the same Avro name, such as `a-b` and
        // `a_x2Db`, which no Avro reader accepts.
        let mut names = HashMap::with_capacity(avro_fields.len());
        for (avro_field, field) in avro_fields.iter().zip(struct_type.fields()) {
            if let Some(other) = names.insert(avro_field.name.as_str(), field.name.as_str()) {
                return Err(invalid_data!(
                    "Fields `{other}` and `{}` have the same Avro name `{}`",
                    field.name,
                    avro_field.name
                ));
            }
        }

        Ok(Either::Left(
            // The name of this record schema should be determined later, by schema name or field
            // name, here we use a temporary placeholder to do it.
            avro_record_schema("null", avro_fields)?,
        ))
    }

    fn list(&mut self, list: &ListType, value: AvroSchemaOrField) -> Result<AvroSchemaOrField> {
        let mut field_schema = value.unwrap_left();

        if let AvroSchema::Record(record) = &mut field_schema {
            record.name = Name::new(format!("r{}", list.element_field.id))?;
        }

        if !list.element_field.required {
            if is_avro_null(&field_schema) {
                // Unknown maps directly to Avro null. Wrapping it as optional would create
                // an invalid union with duplicate null variants.
                field_schema = AvroSchema::Null;
            } else {
                field_schema = avro_optional(field_schema)?;
            }
        }

        Ok(Either::Left(AvroSchema::Array(ArraySchema {
            items: Box::new(field_schema),
            attributes: BTreeMap::from([(
                ELEMENT_ID.to_string(),
                Value::Number(Number::from(list.element_field.id)),
            )]),
        })))
    }

    fn map(
        &mut self,
        map: &MapType,
        key_value: AvroSchemaOrField,
        value: AvroSchemaOrField,
    ) -> Result<AvroSchemaOrField> {
        let key_field_schema = key_value.unwrap_left();
        let mut value_field_schema = value.unwrap_left();
        if !map.value_field.required {
            if is_avro_null(&value_field_schema) {
                // Unknown maps directly to Avro null. Wrapping it as optional would create
                // an invalid union with duplicate null variants.
                value_field_schema = AvroSchema::Null;
            } else {
                value_field_schema = avro_optional(value_field_schema)?;
            }
        }

        if matches!(key_field_schema, AvroSchema::String) {
            Ok(Either::Left(AvroSchema::Map(MapSchema {
                types: Box::new(value_field_schema),
                attributes: BTreeMap::from([
                    (
                        KEY_ID.to_string(),
                        Value::Number(Number::from(map.key_field.id)),
                    ),
                    (
                        VALUE_ID.to_string(),
                        Value::Number(Number::from(map.value_field.id)),
                    ),
                ]),
            })))
        } else {
            // Avro map requires that key must be string type. Here we convert it to array if key is
            // not string type.
            let key_field = {
                let mut field = AvroRecordField {
                    name: map.key_field.name.clone(),
                    doc: None,
                    aliases: Vec::new(),
                    default: None,
                    schema: key_field_schema,
                    custom_attributes: Default::default(),
                };
                field.custom_attributes.insert(
                    FIELD_ID_PROP.to_string(),
                    Value::Number(Number::from(map.key_field.id)),
                );
                field
            };

            let value_field = {
                let mut field = AvroRecordField {
                    name: map.value_field.name.clone(),
                    doc: None,
                    aliases: Vec::new(),
                    default: None,
                    schema: value_field_schema,
                    custom_attributes: Default::default(),
                };
                field.custom_attributes.insert(
                    FIELD_ID_PROP.to_string(),
                    Value::Number(Number::from(map.value_field.id)),
                );
                field
            };

            let fields = vec![key_field, value_field];
            let item_avro_schema = avro_record_schema(
                format!("k{}_v{}", map.key_field.id, map.value_field.id).as_str(),
                fields,
            )?;

            Ok(Either::Left(AvroSchema::Array(ArraySchema {
                items: Box::new(item_avro_schema),
                attributes: BTreeMap::from([(
                    LOGICAL_TYPE.to_string(),
                    Value::String(MAP_LOGICAL_TYPE.to_string()),
                )]),
            })))
        }
    }

    fn primitive(&mut self, p: &PrimitiveType) -> Result<AvroSchemaOrField> {
        let avro_schema = match p {
            PrimitiveType::Unknown => AvroSchema::Null,
            PrimitiveType::Boolean => AvroSchema::Boolean,
            PrimitiveType::Int => AvroSchema::Int,
            PrimitiveType::Long => AvroSchema::Long,
            PrimitiveType::Float => AvroSchema::Float,
            PrimitiveType::Double => AvroSchema::Double,
            PrimitiveType::Date => AvroSchema::Date,
            PrimitiveType::Time => AvroSchema::TimeMicros,
            PrimitiveType::Timestamp => AvroSchema::TimestampMicros,
            PrimitiveType::Timestamptz => AvroSchema::TimestampMicros,
            PrimitiveType::TimestampNs => AvroSchema::TimestampNanos,
            PrimitiveType::TimestamptzNs => AvroSchema::TimestampNanos,
            PrimitiveType::String => AvroSchema::String,
            PrimitiveType::Uuid => self.define_once(avro_uuid_schema()),
            PrimitiveType::Fixed(len) => self.define_once(avro_fixed_schema((*len) as usize)?),
            PrimitiveType::Binary | PrimitiveType::Geometry(_) | PrimitiveType::Geography(_) => {
                AvroSchema::Bytes
            }
            PrimitiveType::Decimal { precision, scale } => {
                self.define_once(avro_decimal_schema(*precision as usize, *scale as usize)?)
            }
        };
        Ok(Either::Left(avro_schema))
    }

    fn variant(&mut self, _v: &VariantType) -> Result<AvroSchemaOrField> {
        Err(Error::new(
            ErrorKind::FeatureUnsupported,
            "Converting a variant type to an Avro schema is not supported yet",
        ))
    }
}

/// The name of the field `name` in an Avro schema: `name` itself if it is a valid
/// Avro name, `[A-Za-z_][A-Za-z0-9_]*`, and otherwise `name` sanitized the way
/// Java's `AvroSchemaUtil.sanitize` does it. A leading digit `d` becomes `_d`, and
/// any other character that is not valid becomes `_x` and the upper-case hex of
/// its UTF-16 code units: `9col` becomes `_9col`, and `event-date` becomes
/// `event_x2Ddate`.
///
/// Java's `AvroSchemaUtil.validAvroName` also takes letters and digits outside
/// ASCII, which apache-avro refuses when it parses a schema, so they are sanitized
/// too: `列` becomes `_x5217`. Java's reader finds the field by its ID.
fn avro_field_name(name: &str) -> Cow<'_, str> {
    fn valid(c: char) -> bool {
        c == '_' || c.is_ascii_alphanumeric()
    }

    if !name.starts_with(|c: char| c.is_ascii_digit()) && name.chars().all(valid) {
        return Cow::Borrowed(name);
    }

    let mut sanitized = String::with_capacity(name.len() + 8);
    for (i, c) in name.chars().enumerate() {
        if i == 0 && c.is_ascii_digit() {
            sanitized.push('_');
            sanitized.push(c);
        } else if valid(c) {
            sanitized.push(c);
        } else {
            for unit in c.encode_utf16(&mut [0; 2]) {
                // Writing to a `String` cannot fail.
                let _ = write!(sanitized, "_x{unit:X}");
            }
        }
    }
    Cow::Owned(sanitized)
}

/// `partition_type` with each field renamed to its Avro name, which differs where
/// the field's own name is not a valid Avro name. Partition values are written
/// and read as records with these names.
pub(crate) fn with_avro_field_names(partition_type: &StructType) -> StructType {
    StructType::new(
        partition_type
            .fields()
            .iter()
            .map(|field| match avro_field_name(&field.name) {
                Cow::Borrowed(_) => field.clone(),
                Cow::Owned(name) => Arc::new(NestedField {
                    name,
                    ..field.as_ref().clone()
                }),
            })
            .collect(),
    )
}

/// Converting iceberg schema to avro schema.
pub(crate) fn schema_to_avro_schema(name: impl ToString, schema: &Schema) -> Result<AvroSchema> {
    let mut converter = SchemaToAvroSchema {
        schema: name.to_string(),
        defined_names: HashSet::new(),
    };

    visit_schema(schema, &mut converter).map(Either::unwrap_left)
}

fn avro_record_schema(name: &str, fields: Vec<AvroRecordField>) -> Result<AvroSchema> {
    let lookup = fields
        .iter()
        .enumerate()
        .map(|f| (f.1.name.clone(), f.0))
        .collect();

    Ok(AvroSchema::Record(RecordSchema {
        name: Name::new(name)?,
        aliases: None,
        doc: None,
        fields,
        lookup,
        attributes: Default::default(),
    }))
}

pub(crate) fn avro_fixed_schema(len: usize) -> Result<AvroSchema> {
    Ok(AvroSchema::Fixed(FixedSchema {
        name: Name::new(format!("fixed_{len}").as_str())?,
        aliases: None,
        doc: None,
        size: len,
        attributes: Default::default(),
    }))
}

/// Build the Avro schema for the Iceberg `uuid` primitive type.
///
/// The Iceberg spec maps `uuid` to `{"type": "fixed", "size": 16, "logicalType": "uuid"}`,
/// i.e. 16 raw bytes, which is what iceberg-java writes.
fn avro_uuid_schema() -> AvroSchema {
    AvroSchema::Uuid(UuidSchema::Fixed(FixedSchema {
        name: Name::new("uuid_fixed").expect("The name 'uuid_fixed' should always be valid"),
        aliases: None,
        doc: None,
        size: 16,
        attributes: Default::default(),
    }))
}

pub(crate) fn avro_decimal_schema(precision: usize, scale: usize) -> Result<AvroSchema> {
    // Avro decimal logical type annotates Avro bytes _or_ fixed types.
    // https://avro.apache.org/docs/1.11.1/specification/_print/#decimal
    // Iceberg spec: Stored as _fixed_ using the minimum number of bytes for the given precision.
    // https://iceberg.apache.org/spec/#avro
    Ok(AvroSchema::Decimal(DecimalSchema {
        precision,
        scale,
        inner: InnerDecimalSchema::Fixed(FixedSchema {
            // Name is not restricted by the spec.
            // Refer to iceberg-python https://github.com/apache/iceberg-python/blob/d8bc1ca9af7957ce4d4db99a52c701ac75db7688/pyiceberg/utils/schema_conversion.py#L574-L582
            name: Name::new(format!("decimal_{precision}_{scale}")).unwrap(),
            aliases: None,
            doc: None,
            size: Type::decimal_required_bytes(precision as u32)? as usize,
            attributes: Default::default(),
        }),
    }))
}

fn avro_optional(avro_schema: AvroSchema) -> Result<AvroSchema> {
    Ok(AvroSchema::Union(UnionSchema::new(vec![
        AvroSchema::Null,
        avro_schema,
    ])?))
}

fn is_avro_optional(avro_schema: &AvroSchema) -> bool {
    match avro_schema {
        AvroSchema::Union(union) => union.is_nullable(),
        _ => false,
    }
}

fn is_avro_null(avro_schema: &AvroSchema) -> bool {
    matches!(avro_schema, AvroSchema::Null)
}

fn unwrap_or_unknown(field_type: Option<Type>) -> Type {
    field_type.unwrap_or(Type::Primitive(PrimitiveType::Unknown))
}

/// Post order avro schema visitor.
pub(crate) trait AvroSchemaVisitor {
    type T;

    fn record(&mut self, record: &RecordSchema, fields: Vec<Self::T>) -> Result<Self::T>;

    fn union(&mut self, union: &UnionSchema, options: Vec<Self::T>) -> Result<Self::T>;

    fn array(&mut self, array: &ArraySchema, item: Self::T) -> Result<Self::T>;
    fn map(&mut self, map: &MapSchema, value: Self::T) -> Result<Self::T>;
    // There are two representation for iceberg map in avro: array of key-value records, or map when keys are strings (optional),
    // ref: https://iceberg.apache.org/spec/#avro
    fn map_array(&mut self, array: &RecordSchema, key: Self::T, value: Self::T) -> Result<Self::T>;

    fn primitive(&mut self, schema: &AvroSchema) -> Result<Self::T>;
}

/// Visit avro schema in post order visitor.
pub(crate) fn visit<V: AvroSchemaVisitor>(schema: &AvroSchema, visitor: &mut V) -> Result<V::T> {
    match schema {
        AvroSchema::Record(record) => {
            let field_results = record
                .fields
                .iter()
                .map(|f| visit(&f.schema, visitor))
                .collect::<Result<Vec<V::T>>>()?;

            visitor.record(record, field_results)
        }
        AvroSchema::Union(union) => {
            let option_results = union
                .variants()
                .iter()
                .map(|f| visit(f, visitor))
                .collect::<Result<Vec<V::T>>>()?;

            visitor.union(union, option_results)
        }
        AvroSchema::Array(item) => {
            if let Some(logical_type) = item
                .attributes
                .get(LOGICAL_TYPE)
                .and_then(|v| Value::as_str(v))
            {
                if logical_type == MAP_LOGICAL_TYPE {
                    if let AvroSchema::Record(record_schema) = &*item.items {
                        let key = visit(&record_schema.fields[0].schema, visitor)?;
                        let value = visit(&record_schema.fields[1].schema, visitor)?;
                        return visitor.map_array(record_schema, key, value);
                    } else {
                        return Err(invalid_data!(
                            "Can't convert avro map schema, item is not a record."
                        ));
                    }
                } else {
                    return Err(Error::new(
                        ErrorKind::FeatureUnsupported,
                        format!(
                            "Logical type {logical_type} is not support in iceberg array type.",
                        ),
                    ));
                }
            }
            let item_result = visit(&item.items, visitor)?;
            visitor.array(item, item_result)
        }
        AvroSchema::Map(inner) => {
            let item_result = visit(&inner.types, visitor)?;
            visitor.map(inner, item_result)
        }
        schema => visitor.primitive(schema),
    }
}

struct AvroSchemaToSchema;

impl AvroSchemaToSchema {
    /// A convenient way to get element id(i32) from attributes.
    #[inline]
    fn get_element_id_from_attributes(
        attributes: &BTreeMap<String, Value>,
        name: &str,
    ) -> Result<i32> {
        attributes
            .get(name)
            .ok_or_else(|| invalid_data!("Can't convert avro array schema, missing element id."))?
            .as_i64()
            .ok_or_else(|| {
                invalid_data!(
                    "Can't convert avro array schema, element id is not a valid i64 number."
                )
            })?
            .try_into()
            .map_err(|_| {
                invalid_data!("Can't convert avro array schema, element id is not a valid i32.")
            })
    }
}

impl AvroSchemaVisitor for AvroSchemaToSchema {
    // Only `AvroSchema::Null` will return `None`
    type T = Option<Type>;

    fn record(
        &mut self,
        record: &RecordSchema,
        field_types: Vec<Option<Type>>,
    ) -> Result<Option<Type>> {
        let mut fields = Vec::with_capacity(field_types.len());
        for (avro_field, field_type) in record.fields.iter().zip_eq(field_types) {
            let field_id =
                Self::get_element_id_from_attributes(&avro_field.custom_attributes, FIELD_ID_PROP)?;

            let optional = is_avro_optional(&avro_field.schema) || is_avro_null(&avro_field.schema);

            let field_type = unwrap_or_unknown(field_type);
            let mut field = NestedField::new(field_id, &avro_field.name, field_type, !optional);

            if let Some(doc) = &avro_field.doc {
                field = field.with_doc(doc);
            }

            fields.push(field.into());
        }

        Ok(Some(Type::Struct(StructType::new(fields))))
    }

    fn union(
        &mut self,
        union: &UnionSchema,
        mut options: Vec<Option<Type>>,
    ) -> Result<Option<Type>> {
        ensure_data_valid!(
            options.len() <= 2 && !options.is_empty(),
            "Can't convert avro union type {:?} to iceberg.",
            union
        );

        if options.len() > 1 {
            ensure_data_valid!(
                options[0].is_none(),
                "Can't convert avro union type {:?} to iceberg.",
                union
            );
        }

        if options.len() == 1 {
            Ok(Some(unwrap_or_unknown(options.remove(0))))
        } else {
            Ok(Some(options.remove(1).unwrap()))
        }
    }

    fn array(&mut self, array: &ArraySchema, item: Option<Type>) -> Result<Self::T> {
        let element_field_id = Self::get_element_id_from_attributes(&array.attributes, ELEMENT_ID)?;
        let item = unwrap_or_unknown(item);
        let element_field = NestedField::list_element(
            element_field_id,
            item,
            !is_avro_optional(&array.items) && !is_avro_null(&array.items),
        )
        .into();
        Ok(Some(Type::List(ListType { element_field })))
    }

    fn map(&mut self, map: &MapSchema, value: Option<Type>) -> Result<Option<Type>> {
        let key_field_id = Self::get_element_id_from_attributes(&map.attributes, KEY_ID)?;
        let key_field =
            NestedField::map_key_element(key_field_id, Type::Primitive(PrimitiveType::String));
        let value_field_id = Self::get_element_id_from_attributes(&map.attributes, VALUE_ID)?;
        let value = unwrap_or_unknown(value);
        let value_field = NestedField::map_value_element(
            value_field_id,
            value,
            !is_avro_optional(&map.types) && !is_avro_null(&map.types),
        );
        Ok(Some(Type::Map(MapType {
            key_field: key_field.into(),
            value_field: value_field.into(),
        })))
    }

    fn primitive(&mut self, schema: &AvroSchema) -> Result<Option<Type>> {
        let schema_type = match schema {
            AvroSchema::Decimal(decimal) => {
                Type::decimal(decimal.precision as u32, decimal.scale as u32)?
            }
            AvroSchema::Date => Type::Primitive(PrimitiveType::Date),
            AvroSchema::TimeMicros => Type::Primitive(PrimitiveType::Time),
            AvroSchema::TimestampMicros => Type::Primitive(PrimitiveType::Timestamp),
            AvroSchema::TimestampNanos => Type::Primitive(PrimitiveType::TimestampNs),
            AvroSchema::Boolean => Type::Primitive(PrimitiveType::Boolean),
            AvroSchema::Int => Type::Primitive(PrimitiveType::Int),
            AvroSchema::Long => Type::Primitive(PrimitiveType::Long),
            AvroSchema::Float => Type::Primitive(PrimitiveType::Float),
            AvroSchema::Double => Type::Primitive(PrimitiveType::Double),
            AvroSchema::Uuid(_) => Type::Primitive(PrimitiveType::Uuid),
            AvroSchema::String | AvroSchema::Enum(_) => Type::Primitive(PrimitiveType::String),
            AvroSchema::Fixed(fixed) => Type::Primitive(PrimitiveType::Fixed(fixed.size as u64)),
            AvroSchema::Bytes => Type::Primitive(PrimitiveType::Binary),
            AvroSchema::Null => return Ok(None),
            _ => {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "Unable to convert avro {schema} to iceberg primitive type.",
                ));
            }
        };

        Ok(Some(schema_type))
    }

    fn map_array(
        &mut self,
        array: &RecordSchema,
        key: Option<Type>,
        value: Option<Type>,
    ) -> Result<Self::T> {
        let key =
            key.ok_or_else(|| invalid_data!("Can't convert avro map schema, missing key schema."))?;
        let value = unwrap_or_unknown(value);
        let key_id = Self::get_element_id_from_attributes(
            &array.fields[0].custom_attributes,
            FIELD_ID_PROP,
        )?;
        let value_id = Self::get_element_id_from_attributes(
            &array.fields[1].custom_attributes,
            FIELD_ID_PROP,
        )?;
        let key_field = NestedField::map_key_element(key_id, key);
        let value_field = NestedField::map_value_element(
            value_id,
            value,
            !is_avro_optional(&array.fields[1].schema) && !is_avro_null(&array.fields[1].schema),
        );
        Ok(Some(Type::Map(MapType {
            key_field: key_field.into(),
            value_field: value_field.into(),
        })))
    }
}

// # TODO
// Fix this when we have used `avro_schema_to_schema` inner.
#[allow(unused)]
/// Converts avro schema to iceberg schema.
pub(crate) fn avro_schema_to_schema(avro_schema: &AvroSchema) -> Result<Schema> {
    if let AvroSchema::Record(_) = avro_schema {
        let mut converter = AvroSchemaToSchema;
        let schema_type =
            visit(avro_schema, &mut converter)?.expect("Iceberg schema should not be none.");
        if let Type::Struct(s) = schema_type {
            Schema::builder()
                .with_fields(s.fields().iter().cloned())
                .build()
        } else {
            Err(Error::new(
                ErrorKind::Unexpected,
                format!("Expected to convert avro record schema to struct type, but {schema_type}"),
            ))
        }
    } else {
        Err(invalid_data!(
            "Can't convert non record avro schema to iceberg schema: {avro_schema}"
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::fs::read_to_string;
    use std::sync::Arc;

    use apache_avro::Schema as AvroSchema;
    use apache_avro::schema::UnionSchema;

    use super::*;
    use crate::avro::schema::AvroSchemaToSchema;
    use crate::spec::{
        ListType, MapType, NestedField, PrimitiveType, Schema, StructType, Type, VariantType,
    };

    fn read_test_data_file_to_avro_schema(filename: &str) -> AvroSchema {
        let input = read_to_string(format!(
            "{}/testdata/{}",
            env!("CARGO_MANIFEST_DIR"),
            filename
        ))
        .unwrap();

        AvroSchema::parse_str(input.as_str()).unwrap()
    }

    /// Help function to check schema conversion between avro and iceberg:
    /// 1. avro to iceberg
    /// 2. iceberg to avro
    /// 3. iceberg to avro to iceberg back
    fn check_schema_conversion(avro_schema: AvroSchema, iceberg_schema: Schema) {
        // 1. avro to iceberg
        let converted_iceberg_schema = avro_schema_to_schema(&avro_schema).unwrap();
        assert_eq!(iceberg_schema, converted_iceberg_schema);

        // 2. iceberg to avro
        let converted_avro_schema =
            schema_to_avro_schema(avro_schema.name().unwrap().fullname(None), &iceberg_schema)
                .unwrap();
        assert_eq!(avro_schema, converted_avro_schema);

        // 3.iceberg to avro to iceberg back
        let converted_avro_converted_iceberg_schema =
            avro_schema_to_schema(&converted_avro_schema).unwrap();
        assert_eq!(iceberg_schema, converted_avro_converted_iceberg_schema);
    }

    #[test]
    fn test_unknown_type_schema_conversion() {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "empty", PrimitiveType::Unknown).into(),
                NestedField::required(
                    2,
                    "unknowns",
                    Type::List(ListType::new(
                        NestedField::list_element(3, PrimitiveType::Unknown, false).into(),
                    )),
                )
                .into(),
                NestedField::required(
                    4,
                    "unknown_values",
                    Type::Map(MapType::optional(
                        5,
                        PrimitiveType::String,
                        6,
                        PrimitiveType::Unknown,
                    )),
                )
                .into(),
            ])
            .build()
            .unwrap();

        let avro_schema = schema_to_avro_schema("table", &schema).unwrap();
        let AvroSchema::Record(record) = &avro_schema else {
            panic!("expected avro record schema");
        };
        assert!(is_avro_null(&record.fields[0].schema));
        assert_eq!(record.fields[0].default, Some(Value::Null));
        let AvroSchema::Array(array) = &record.fields[1].schema else {
            panic!("expected Avro array schema");
        };
        assert!(is_avro_null(&array.items));
        let AvroSchema::Map(map) = &record.fields[2].schema else {
            panic!("expected Avro map schema");
        };
        assert!(is_avro_null(&map.types));

        assert_eq!(schema, avro_schema_to_schema(&avro_schema).unwrap());
    }

    #[test]
    fn test_manifest_file_v1_schema() {
        let fields = vec![
            NestedField::required(500, "manifest_path", PrimitiveType::String)
                .with_doc("Location URI with FS scheme")
                .into(),
            NestedField::required(501, "manifest_length", PrimitiveType::Long)
                .with_doc("Total file size in bytes")
                .into(),
            NestedField::required(502, "partition_spec_id", PrimitiveType::Int)
                .with_doc("Spec ID used to write")
                .into(),
            NestedField::optional(503, "added_snapshot_id", PrimitiveType::Long)
                .with_doc("Snapshot ID that added the manifest")
                .into(),
            NestedField::optional(504, "added_data_files_count", PrimitiveType::Int)
                .with_doc("Added entry count")
                .into(),
            NestedField::optional(505, "existing_data_files_count", PrimitiveType::Int)
                .with_doc("Existing entry count")
                .into(),
            NestedField::optional(506, "deleted_data_files_count", PrimitiveType::Int)
                .with_doc("Deleted entry count")
                .into(),
            NestedField::optional(507, "partitions", ListType {
                element_field: NestedField::list_element(
                    508,
                    StructType::new(vec![
                        NestedField::required(509, "contains_null", PrimitiveType::Boolean)
                            .with_doc("True if any file has a null partition value")
                            .into(),
                        NestedField::optional(518, "contains_nan", PrimitiveType::Boolean)
                            .with_doc("True if any file has a nan partition value")
                            .into(),
                        NestedField::optional(510, "lower_bound", PrimitiveType::Binary)
                            .with_doc("Partition lower bound for all files")
                            .into(),
                        NestedField::optional(511, "upper_bound", PrimitiveType::Binary)
                            .with_doc("Partition upper bound for all files")
                            .into(),
                    ]),
                    true,
                )
                .into(),
            })
            .with_doc("Summary for each partition")
            .into(),
            NestedField::optional(512, "added_rows_count", PrimitiveType::Long)
                .with_doc("Added rows count")
                .into(),
            NestedField::optional(513, "existing_rows_count", PrimitiveType::Long)
                .with_doc("Existing rows count")
                .into(),
            NestedField::optional(514, "deleted_rows_count", PrimitiveType::Long)
                .with_doc("Deleted rows count")
                .into(),
        ];

        let iceberg_schema = Schema::builder().with_fields(fields).build().unwrap();
        check_schema_conversion(
            read_test_data_file_to_avro_schema("avro_schema_manifest_file_v1.json"),
            iceberg_schema,
        );
    }

    #[test]
    fn test_avro_list_required_primitive() {
        let avro_schema = {
            AvroSchema::parse_str(
                r#"
{
    "type": "record",
    "name": "avro_schema",
    "fields": [
        {
            "name": "array_with_string",
            "type": {
                "type": "array",
                "items": "string",
                "default": [],
                "element-id": 101
            },
            "field-id": 100
        }
    ]
}"#,
            )
            .unwrap()
        };

        let iceberg_schema = {
            Schema::builder()
                .with_fields(vec![
                    NestedField::required(100, "array_with_string", ListType {
                        element_field: NestedField::list_element(101, PrimitiveType::String, true)
                            .into(),
                    })
                    .into(),
                ])
                .build()
                .unwrap()
        };

        check_schema_conversion(avro_schema, iceberg_schema);
    }

    #[test]
    fn test_avro_list_wrapped_primitive() {
        let avro_schema = {
            AvroSchema::parse_str(
                r#"
{
    "type": "record",
    "name": "avro_schema",
    "fields": [
        {
            "name": "array_with_string",
            "type": {
                "type": "array",
                "items": {"type": "string"},
                "default": [],
                "element-id": 101
            },
            "field-id": 100
        }
    ]
}
"#,
            )
            .unwrap()
        };

        let iceberg_schema = {
            Schema::builder()
                .with_fields(vec![
                    NestedField::required(100, "array_with_string", ListType {
                        element_field: NestedField::list_element(101, PrimitiveType::String, true)
                            .into(),
                    })
                    .into(),
                ])
                .build()
                .unwrap()
        };

        check_schema_conversion(avro_schema, iceberg_schema);
    }

    #[test]
    fn test_avro_list_required_record() {
        let avro_schema = {
            AvroSchema::parse_str(
                r#"
{
    "type": "record",
    "name": "avro_schema",
    "fields": [
        {
            "name": "array_with_record",
            "type": {
                "type": "array",
                "items": {
                    "type": "record",
                    "name": "r101",
                    "fields": [
                        {
                            "name": "contains_null",
                            "type": "boolean",
                            "field-id": 102
                        },
                        {
                            "name": "contains_nan",
                            "type": ["null", "boolean"],
                            "field-id": 103
                        }
                    ]
                },
                "element-id": 101
            },
            "field-id": 100
        }
    ]
}
"#,
            )
            .unwrap()
        };

        let iceberg_schema = {
            Schema::builder()
                .with_fields(vec![
                    NestedField::required(100, "array_with_record", ListType {
                        element_field: NestedField::list_element(
                            101,
                            StructType::new(vec![
                                NestedField::required(102, "contains_null", PrimitiveType::Boolean)
                                    .into(),
                                NestedField::optional(103, "contains_nan", PrimitiveType::Boolean)
                                    .into(),
                            ]),
                            true,
                        )
                        .into(),
                    })
                    .into(),
                ])
                .build()
                .unwrap()
        };

        check_schema_conversion(avro_schema, iceberg_schema);
    }

    #[test]
    fn test_schema_to_avro_schema_defines_named_types_before_references() {
        let decimal = Type::Primitive(PrimitiveType::Decimal {
            precision: 10,
            scale: 2,
        });
        let iceberg_schema = Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "a", decimal.clone()).into(),
                NestedField::required(
                    2,
                    "list",
                    Type::List(ListType::new(
                        NestedField::list_element(3, decimal.clone(), false).into(),
                    )),
                )
                .into(),
                NestedField::required(
                    4,
                    "map",
                    Type::Map(MapType {
                        key_field: NestedField::map_key_element(5, PrimitiveType::Int).into(),
                        value_field: NestedField::map_value_element(6, decimal, false).into(),
                    }),
                )
                .into(),
            ])
            .build()
            .unwrap();

        let json = schema_to_avro_schema("r", &iceberg_schema)
            .unwrap()
            .canonical_form();

        // Parsing fails on a reference that precedes its definition.
        AvroSchema::parse_str(&json).unwrap();
        assert_eq!(json.matches(r#""name":"decimal_10_2""#).count(), 1);
    }

    #[test]
    fn test_schema_with_array_map_without_parsing() {
        // Unlike `test_schema_with_array_map`, this converts an Avro schema built
        // in code, which keeps `logicalType: map` in apache-avro 0.22.
        let map = |key_id, value_id, value_required| {
            Type::Map(MapType {
                key_field: NestedField::map_key_element(key_id, PrimitiveType::Boolean).into(),
                value_field: NestedField::map_value_element(
                    value_id,
                    PrimitiveType::Boolean,
                    value_required,
                )
                .into(),
            })
        };
        let iceberg_schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(100, "optional_values", map(102, 103, false)).into(),
                NestedField::optional(104, "required_values", map(105, 106, true)).into(),
            ])
            .build()
            .unwrap();

        let avro_schema = schema_to_avro_schema("avro_schema", &iceberg_schema).unwrap();

        assert_eq!(avro_schema_to_schema(&avro_schema).unwrap(), iceberg_schema);
    }

    #[test]
    #[ignore = "apache-avro 0.22 drops `logicalType: map` when parsing schema JSON \
                (https://github.com/apache/avro-rs/issues/654), so avro_schema_to_schema \
                reads a parsed map array as a list. Fixed by \
                https://github.com/apache/avro-rs/pull/656, which is not yet released."]
    fn test_schema_with_array_map() {
        let avro_schema = {
            AvroSchema::parse_str(
                r#"
{
    "type": "record",
    "name": "avro_schema",
    "fields": [
        {
            "name": "optional",
            "type": {
                "type": "array",
                "items": {
                    "type": "record",
                    "name": "k102_v103",
                    "fields": [
                        {
                            "name": "key",
                            "type": "boolean",
                            "field-id": 102
                        },
                        {
                            "name": "value",
                            "type": ["null", "boolean"],
                            "field-id": 103
                        }
                    ]
                },
                "default": [],
                "element-id": 101,
                "logicalType": "map"
            },
            "field-id": 100
        },{
            "name": "required",
            "type": {
                "type": "array",
                "items": {
                    "type": "record",
                    "name": "k105_v106",
                    "fields": [
                        {
                            "name": "key",
                            "type": "boolean",
                            "field-id": 105
                        },
                        {
                            "name": "value",
                            "type": "boolean",
                            "field-id": 106
                        }
                    ]
                },
                "default": [],
                "logicalType": "map"
            },
            "field-id": 104
        }, {
            "name": "string_map",
            "type": {
                "type": "map",
                "values": ["null", "long"],
                "key-id": 108,
                "value-id": 109
            },
            "field-id": 107
        }
    ]
}
"#,
            )
            .unwrap()
        };

        let iceberg_schema = {
            Schema::builder()
                .with_fields(vec![
                    Arc::new(NestedField::required(
                        100,
                        "optional",
                        Type::Map(MapType {
                            key_field: NestedField::map_key_element(102, PrimitiveType::Boolean)
                                .into(),
                            value_field: NestedField::map_value_element(
                                103,
                                PrimitiveType::Boolean,
                                false,
                            )
                            .into(),
                        }),
                    )),
                    Arc::new(NestedField::required(
                        104,
                        "required",
                        Type::Map(MapType {
                            key_field: NestedField::map_key_element(105, PrimitiveType::Boolean)
                                .into(),
                            value_field: NestedField::map_value_element(
                                106,
                                PrimitiveType::Boolean,
                                true,
                            )
                            .into(),
                        }),
                    )),
                    Arc::new(NestedField::required(
                        107,
                        "string_map",
                        Type::Map(MapType {
                            key_field: NestedField::map_key_element(108, PrimitiveType::String)
                                .into(),
                            value_field: NestedField::map_value_element(
                                109,
                                PrimitiveType::Long,
                                false,
                            )
                            .into(),
                        }),
                    )),
                ])
                .build()
                .unwrap()
        };

        check_schema_conversion(avro_schema, iceberg_schema);
    }

    #[test]
    fn test_resolve_union() {
        let avro_schema = UnionSchema::new(vec![
            AvroSchema::Null,
            AvroSchema::String,
            AvroSchema::Boolean,
        ])
        .unwrap();

        let mut converter = AvroSchemaToSchema;

        let options = avro_schema
            .variants()
            .iter()
            .map(|v| converter.primitive(v).unwrap())
            .collect();
        assert!(converter.union(&avro_schema, options).is_err());
    }

    #[test]
    fn test_string_type() {
        let mut converter = AvroSchemaToSchema;
        let avro_schema = AvroSchema::String;

        assert_eq!(
            Some(PrimitiveType::String.into()),
            converter.primitive(&avro_schema).unwrap()
        );
    }

    #[test]
    fn test_map_type() {
        let avro_schema = {
            AvroSchema::parse_str(
                r#"
{
    "type": "map",
    "values": ["null", "long"],
    "key-id": 101,
    "value-id": 102
}
"#,
            )
            .unwrap()
        };

        let AvroSchema::Map(avro_schema) = avro_schema else {
            unreachable!()
        };

        let mut converter = AvroSchemaToSchema;
        let iceberg_type = Type::Map(MapType {
            key_field: NestedField::map_key_element(101, PrimitiveType::String).into(),
            value_field: NestedField::map_value_element(102, PrimitiveType::Long, false).into(),
        });

        assert_eq!(
            iceberg_type,
            converter
                .map(&avro_schema, Some(PrimitiveType::Long.into()))
                .unwrap()
                .unwrap()
        );
    }

    #[test]
    fn test_fixed_type() {
        let avro_schema = {
            AvroSchema::parse_str(
                r#"
            {"name": "test", "type": "fixed", "size": 22}
            "#,
            )
            .unwrap()
        };

        let mut converter = AvroSchemaToSchema;

        let iceberg_type = Type::from(PrimitiveType::Fixed(22));

        assert_eq!(
            iceberg_type,
            converter.primitive(&avro_schema).unwrap().unwrap()
        );
    }

    #[test]
    fn test_unknown_primitive() {
        let mut converter = AvroSchemaToSchema;

        let duration = AvroSchema::Duration(FixedSchema {
            name: Name::new("duration").unwrap(),
            aliases: None,
            doc: None,
            size: 12,
            attributes: Default::default(),
        });
        assert!(converter.primitive(&duration).is_err());
    }

    #[test]
    fn test_no_field_id() {
        let avro_schema = {
            AvroSchema::parse_str(
                r#"
{
    "type": "record",
    "name": "avro_schema",
    "fields": [
        {
            "name": "array_with_string",
            "type": "string"
        }
    ]
}
"#,
            )
            .unwrap()
        };

        assert!(avro_schema_to_schema(&avro_schema).is_err());
    }

    #[test]
    fn test_non_record_schema_error_interpolates_schema() {
        let err = avro_schema_to_schema(&AvroSchema::String).unwrap_err();

        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert!(
            !err.message().contains("{avro_schema}"),
            "message should interpolate the schema, got: {}",
            err.message()
        );
        assert!(
            err.message().ends_with(&AvroSchema::String.to_string()),
            "message should end with the rendered schema, got: {}",
            err.message()
        );
    }

    #[test]
    fn test_decimal_type() {
        let avro_schema = {
            AvroSchema::parse_str(
                r#"
      {"type": "bytes", "logicalType": "decimal", "precision": 25, "scale": 19}
            "#,
            )
            .unwrap()
        };

        let mut converter = AvroSchemaToSchema;

        assert_eq!(
            Type::decimal(25, 19).unwrap(),
            converter.primitive(&avro_schema).unwrap().unwrap()
        );
    }

    #[test]
    fn test_date_type() {
        let mut converter = AvroSchemaToSchema;

        assert_eq!(
            Type::from(PrimitiveType::Date),
            converter.primitive(&AvroSchema::Date).unwrap().unwrap()
        );
    }

    #[test]
    fn test_uuid_type() {
        let avro_schema = {
            AvroSchema::parse_str(
                r#"
            {"name": "test", "type": "fixed", "size": 16, "logicalType": "uuid"}
            "#,
            )
            .unwrap()
        };

        let mut converter = AvroSchemaToSchema;

        let iceberg_type = Type::from(PrimitiveType::Uuid);

        assert_eq!(
            iceberg_type,
            converter.primitive(&avro_schema).unwrap().unwrap()
        );
    }

    #[test]
    fn test_variant_to_avro_schema_is_unsupported() {
        // Converting a variant to an Avro schema is not supported yet; it must error rather
        // than emit an incorrect schema.
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "v", Type::Variant(VariantType)).into(),
            ])
            .build()
            .unwrap();
        let err = schema_to_avro_schema("t", &schema).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::FeatureUnsupported, "{err}");
    }

    #[test]
    fn test_geospatial_to_avro_bytes_schema() {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(
                    1,
                    "geom",
                    Type::Primitive(PrimitiveType::Geometry(Default::default())),
                )
                .into(),
            ])
            .build()
            .unwrap();

        let AvroSchema::Record(record) = schema_to_avro_schema("t", &schema).unwrap() else {
            panic!("expected Avro record schema");
        };
        assert_eq!(record.fields[0].schema, AvroSchema::Bytes);
    }

    #[test]
    fn test_uuid_to_avro_fixed_uuid_schema() {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Uuid)).into(),
            ])
            .build()
            .unwrap();

        let AvroSchema::Record(record) = schema_to_avro_schema("t", &schema).unwrap() else {
            panic!("expected Avro record schema");
        };
        let output = serde_json::to_value(&record.fields[0].schema).unwrap();

        let expected = serde_json::json!({
            "type": "fixed",
            "name": "uuid_fixed",
            "size": 16,
            "logicalType": "uuid",
        });
        assert_eq!(output, expected);
    }

    #[test]
    fn test_avro_field_name() {
        for (name, expected) in [
            ("id", "id"),
            ("_id_1", "_id_1"),
            ("9col", "_9col"),
            ("event-date", "event_x2Ddate"),
            ("a.b", "a_x2Eb"),
            ("a b", "a_x20b"),
            ("a\tb", "a_x9b"),
            ("-a", "_x2Da"),
            ("1-2", "_1_x2D2"),
            ("列", "_x5217"),
            ("a😀", "a_xD83D_xDE00"),
        ] {
            assert_eq!(avro_field_name(name), expected, "{name}");
        }
    }

    #[test]
    fn test_fields_with_the_same_avro_name_to_avro_schema() {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "a-b", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::optional(2, "a_x2Db", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .unwrap();

        let err = schema_to_avro_schema("t", &schema).unwrap_err();

        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert_eq!(
            err.message(),
            "Fields `a-b` and `a_x2Db` have the same Avro name `a_x2Db`"
        );
    }

    #[test]
    fn test_field_with_empty_name_to_avro_schema() {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::optional(1, "", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .unwrap();

        let err = schema_to_avro_schema("t", &schema).unwrap_err();

        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert_eq!(
            err.message(),
            "Field 1 has an empty name, which Avro does not allow"
        );
    }
}
