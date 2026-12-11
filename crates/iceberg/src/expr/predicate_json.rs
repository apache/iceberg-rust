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

//! Expression JSON from [Appendix B of the expressions spec](https://github.com/apache/iceberg/blob/13135ae08148b010276fc9c5eb1cfbf2e6e8289c/format/expressions-spec.md?plain=1#L231-L297).

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value as JsonValue, json};

use crate::error::invalid_data;
use crate::expr::{
    BinaryExpression, Predicate, PredicateOperator, Reference, SetExpression, UnaryExpression,
};
use crate::spec::{Datum, Literal, Schema, Type};
use crate::{Error, Result};

type JsonMap = Map<String, JsonValue>;

const TYPE: &str = "type";
const CHILD: &str = "child";
const LEFT: &str = "left";
const RIGHT: &str = "right";
const VALUE: &str = "value";
const VALUES: &str = "values";
const TERM: &str = "term";
const DATA_TYPE: &str = "data-type";
const ID: &str = "id";
const NAME: &str = "name";
const FUNCTION: &str = "function";
const ARGUMENTS: &str = "arguments";
const CATALOG: &str = "catalog";
const IDENTIFIER: &str = "identifier";
const TRANSFORM: &str = "transform";
const NOT: &str = "not";
const AND: &str = "and";
const OR: &str = "or";
const LITERAL: &str = "literal";
const LITERALS: &str = "literals";
const REFERENCE: &str = "reference";
const APPLY: &str = "apply";

/// Catalog of the functions that the expressions spec defines.
const ICEBERG_FUNCTIONS: &str = "iceberg_functions";
/// Partition transforms that the expressions spec defines as functions in `iceberg_functions`.
const ICEBERG_TRANSFORMS: [&str; 7] = [
    "identity", "year", "month", "day", "hour", "bucket", "truncate",
];

/// A predicate (`PREDICATE`). Reads the spec and deprecated forms and writes the spec form.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "JsonValue", into = "JsonValue")]
pub(crate) enum PredicateJson {
    True,
    False,
    Not(Box<PredicateJson>),
    And(Box<PredicateJson>, Box<PredicateJson>),
    Or(Box<PredicateJson>, Box<PredicateJson>),
    Unary {
        op: PredicateOperator,
        child: ExpressionJson,
    },
    Comparison {
        op: PredicateOperator,
        left: ExpressionJson,
        right: ExpressionJson,
    },
    Set {
        op: PredicateOperator,
        child: ExpressionJson,
        values: LiteralsJson,
    },
}

/// A value expression (`EXPR`).
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum ExpressionJson {
    Literal(LiteralJson),
    Reference(ReferenceJson),
    Apply(ApplyJson),
}

/// A literal (`LITERAL`). The value stays JSON because its type isn't known without a schema.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum LiteralJson {
    /// A bare `VALUE`.
    Bare(JsonValue),
    /// `{"type": "literal", "value": VALUE}`, with an optional `data-type`.
    Object {
        value: JsonValue,
        data_type: Option<Type>,
    },
}

/// The values of a set predicate (`LITERALS`).
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum LiteralsJson {
    List(Vec<LiteralJson>),
    Typed {
        values: Vec<JsonValue>,
        data_type: Type,
    },
}

/// A field reference (`REFERENCE`).
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum ReferenceJson {
    Id(i32),
    Name(String),
}

/// A function application (`APPLY`).
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ApplyJson {
    function: FunctionReference,
    arguments: Vec<FunctionArgument>,
}

/// A function reference (`FUNC_REF`).
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum FunctionReference {
    /// A one-part identifier with no catalog.
    Name(String),
    /// A multi-part identifier with no catalog.
    Identifier(Vec<String>),
    /// `{"catalog": NAME, "identifier": [NAME*]}`, where `catalog` is optional.
    Object {
        catalog: Option<String>,
        identifier: Vec<String>,
    },
}

/// A function argument (`FUNC_ARG`).
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum FunctionArgument {
    Expression(ExpressionJson),
    Predicate(PredicateJson),
}

impl TryFrom<JsonValue> for PredicateJson {
    type Error = Error;

    fn try_from(value: JsonValue) -> Result<Self> {
        let mut object = match value {
            JsonValue::Bool(true) => return Ok(PredicateJson::True),
            JsonValue::Bool(false) => return Ok(PredicateJson::False),
            JsonValue::Object(object) => object,
            other => return Err(invalid_data!("Cannot parse a predicate from {other}")),
        };
        let predicate_type = take_string(&mut object, TYPE)?;
        let predicate = match predicate_type.as_str() {
            // The OpenAPI spec's deprecated `TrueExpression` and `FalseExpression`.
            "true" => PredicateJson::True,
            "false" => PredicateJson::False,
            NOT => PredicateJson::Not(Box::new(take_predicate(&mut object, CHILD)?)),
            AND => PredicateJson::And(
                Box::new(take_predicate(&mut object, LEFT)?),
                Box::new(take_predicate(&mut object, RIGHT)?),
            ),
            OR => PredicateJson::Or(
                Box::new(take_predicate(&mut object, LEFT)?),
                Box::new(take_predicate(&mut object, RIGHT)?),
            ),
            other => {
                let op = operator(other)?;
                if let Some(term) = object.remove(TERM) {
                    deprecated_predicate(op, term_expression(term)?, object)?
                } else if op.is_unary() {
                    PredicateJson::Unary {
                        op,
                        child: take_expression(&mut object, CHILD)?,
                    }
                } else if op.is_binary() {
                    PredicateJson::Comparison {
                        op,
                        left: take_expression(&mut object, LEFT)?,
                        right: take_expression(&mut object, RIGHT)?,
                    }
                } else {
                    PredicateJson::Set {
                        op,
                        child: take_expression(&mut object, CHILD)?,
                        values: LiteralsJson::try_from(take(&mut object, VALUES)?)?,
                    }
                }
            }
        };
        Ok(predicate)
    }
}

impl From<PredicateJson> for JsonValue {
    fn from(predicate: PredicateJson) -> Self {
        match predicate {
            PredicateJson::True => JsonValue::Bool(true),
            PredicateJson::False => JsonValue::Bool(false),
            PredicateJson::Not(child) => json!({TYPE: NOT, CHILD: JsonValue::from(*child)}),
            PredicateJson::And(left, right) => {
                json!({TYPE: AND, LEFT: JsonValue::from(*left), RIGHT: JsonValue::from(*right)})
            }
            PredicateJson::Or(left, right) => {
                json!({TYPE: OR, LEFT: JsonValue::from(*left), RIGHT: JsonValue::from(*right)})
            }
            PredicateJson::Unary { op, child } => {
                json!({TYPE: operator_type(op), CHILD: JsonValue::from(child)})
            }
            PredicateJson::Comparison { op, left, right } => json!({
                TYPE: operator_type(op),
                LEFT: JsonValue::from(left),
                RIGHT: JsonValue::from(right),
            }),
            PredicateJson::Set { op, child, values } => json!({
                TYPE: operator_type(op),
                CHILD: JsonValue::from(child),
                VALUES: JsonValue::from(values),
            }),
        }
    }
}

impl TryFrom<JsonValue> for ExpressionJson {
    type Error = Error;

    fn try_from(value: JsonValue) -> Result<Self> {
        match value {
            JsonValue::Object(mut object) if object.contains_key(TYPE) => {
                match take_string(&mut object, TYPE)?.as_str() {
                    LITERAL => Ok(ExpressionJson::Literal(literal_object(object)?)),
                    REFERENCE => Ok(ExpressionJson::Reference(reference_object(object)?)),
                    APPLY => Ok(ExpressionJson::Apply(ApplyJson {
                        function: FunctionReference::try_from(take(&mut object, FUNCTION)?)?,
                        arguments: take_array(&mut object, ARGUMENTS)?
                            .into_iter()
                            .map(FunctionArgument::try_from)
                            .collect::<Result<_>>()?,
                    })),
                    other => Err(invalid_data!("Unknown value expression type: {other}")),
                }
            }
            value => Ok(ExpressionJson::Literal(LiteralJson::Bare(value))),
        }
    }
}

impl From<ExpressionJson> for JsonValue {
    fn from(expression: ExpressionJson) -> Self {
        match expression {
            ExpressionJson::Literal(literal) => literal.into(),
            ExpressionJson::Reference(ReferenceJson::Id(id)) => json!({TYPE: REFERENCE, ID: id}),
            ExpressionJson::Reference(ReferenceJson::Name(name)) => {
                json!({TYPE: REFERENCE, NAME: name})
            }
            ExpressionJson::Apply(ApplyJson {
                function,
                arguments,
            }) => json!({
                TYPE: APPLY,
                FUNCTION: JsonValue::from(function),
                ARGUMENTS: arguments.into_iter().map(JsonValue::from).collect::<Vec<_>>(),
            }),
        }
    }
}

impl TryFrom<JsonValue> for LiteralJson {
    type Error = Error;

    fn try_from(value: JsonValue) -> Result<Self> {
        match value {
            JsonValue::Object(mut object) if object.contains_key(TYPE) => {
                match take_string(&mut object, TYPE)?.as_str() {
                    LITERAL => literal_object(object),
                    other => Err(invalid_data!("Expected a literal, found type {other}")),
                }
            }
            value => Ok(LiteralJson::Bare(value)),
        }
    }
}

impl From<LiteralJson> for JsonValue {
    fn from(literal: LiteralJson) -> Self {
        match literal {
            LiteralJson::Bare(value) => value,
            LiteralJson::Object {
                value,
                data_type: None,
            } => json!({TYPE: LITERAL, VALUE: value}),
            LiteralJson::Object {
                value,
                data_type: Some(data_type),
            } => json!({TYPE: LITERAL, VALUE: value, DATA_TYPE: data_type}),
        }
    }
}

impl TryFrom<JsonValue> for LiteralsJson {
    type Error = Error;

    fn try_from(value: JsonValue) -> Result<Self> {
        match value {
            JsonValue::Array(literals) => Ok(LiteralsJson::List(
                literals
                    .into_iter()
                    .map(LiteralJson::try_from)
                    .collect::<Result<_>>()?,
            )),
            JsonValue::Object(mut object)
                if object.get(TYPE).and_then(JsonValue::as_str) == Some(LITERALS) =>
            {
                Ok(LiteralsJson::Typed {
                    values: take_array(&mut object, VALUES)?,
                    data_type: data_type(take(&mut object, DATA_TYPE)?)?,
                })
            }
            other => Err(invalid_data!("Cannot parse literals from {other}")),
        }
    }
}

impl From<LiteralsJson> for JsonValue {
    fn from(literals: LiteralsJson) -> Self {
        match literals {
            LiteralsJson::List(literals) => {
                JsonValue::Array(literals.into_iter().map(JsonValue::from).collect())
            }
            LiteralsJson::Typed { values, data_type } => {
                json!({TYPE: LITERALS, VALUES: values, DATA_TYPE: data_type})
            }
        }
    }
}

impl TryFrom<JsonValue> for FunctionReference {
    type Error = Error;

    fn try_from(value: JsonValue) -> Result<Self> {
        match value {
            JsonValue::String(name) => Ok(FunctionReference::Name(name)),
            JsonValue::Array(identifier) => Ok(FunctionReference::Identifier(function_identifier(
                identifier,
            )?)),
            JsonValue::Object(mut object) => Ok(FunctionReference::Object {
                catalog: match object.remove(CATALOG) {
                    None | Some(JsonValue::Null) => None,
                    Some(catalog) => Some(string(catalog)?),
                },
                identifier: function_identifier(take_array(&mut object, IDENTIFIER)?)?,
            }),
            other => Err(invalid_data!(
                "Cannot parse a function reference from {other}"
            )),
        }
    }
}

impl From<FunctionReference> for JsonValue {
    fn from(function: FunctionReference) -> Self {
        match function {
            FunctionReference::Name(name) => JsonValue::String(name),
            FunctionReference::Identifier(identifier) => json!(identifier),
            FunctionReference::Object {
                catalog: None,
                identifier,
            } => json!({IDENTIFIER: identifier}),
            FunctionReference::Object {
                catalog: Some(catalog),
                identifier,
            } => json!({CATALOG: catalog, IDENTIFIER: identifier}),
        }
    }
}

impl TryFrom<JsonValue> for FunctionArgument {
    type Error = Error;

    /// A bare boolean is a predicate, as in apache/iceberg#17343, because the grammar allows
    /// either a literal or a predicate there.
    fn try_from(value: JsonValue) -> Result<Self> {
        let is_predicate = match &value {
            JsonValue::Bool(_) => true,
            JsonValue::Object(object) => object
                .get(TYPE)
                .and_then(JsonValue::as_str)
                .is_some_and(|t| ![LITERAL, REFERENCE, APPLY].contains(&t)),
            _ => false,
        };
        if is_predicate {
            Ok(FunctionArgument::Predicate(PredicateJson::try_from(value)?))
        } else {
            Ok(FunctionArgument::Expression(ExpressionJson::try_from(
                value,
            )?))
        }
    }
}

impl From<FunctionArgument> for JsonValue {
    fn from(argument: FunctionArgument) -> Self {
        match argument {
            FunctionArgument::Expression(expression) => expression.into(),
            FunctionArgument::Predicate(predicate) => predicate.into(),
        }
    }
}

/// Converts a deprecated `{"type": OP, "term": TERM, ...}` predicate to the spec form.
fn deprecated_predicate(
    op: PredicateOperator,
    term: ExpressionJson,
    mut object: JsonMap,
) -> Result<PredicateJson> {
    Ok(if op.is_unary() {
        PredicateJson::Unary { op, child: term }
    } else if op.is_binary() {
        PredicateJson::Comparison {
            op,
            left: term,
            right: ExpressionJson::Literal(LiteralJson::try_from(take(&mut object, VALUE)?)?),
        }
    } else {
        PredicateJson::Set {
            op,
            child: term,
            values: LiteralsJson::try_from(take(&mut object, VALUES)?)?,
        }
    })
}

/// Converts a deprecated `TERM` to a value expression.
fn term_expression(term: JsonValue) -> Result<ExpressionJson> {
    let mut object = match term {
        JsonValue::String(name) => return Ok(ExpressionJson::Reference(ReferenceJson::Name(name))),
        JsonValue::Object(object) => object,
        other => return Err(invalid_data!("Cannot parse a term from {other}")),
    };
    match take_string(&mut object, TYPE)?.as_str() {
        REFERENCE => Ok(ExpressionJson::Reference(reference_object(object)?)),
        TRANSFORM => {
            let transform = take_string(&mut object, TRANSFORM)?;
            let term = term_expression(take(&mut object, TERM)?)?;
            Ok(ExpressionJson::Apply(transform_apply(transform, term)))
        }
        other => Err(invalid_data!("Unknown term type: {other}")),
    }
}

/// Converts a deprecated transform term to `apply`, the way apache/iceberg#17343 does:
/// `bucket[16]` becomes `iceberg_functions.bucket(16, term)`.
fn transform_apply(transform: String, term: ExpressionJson) -> ApplyJson {
    let parameterized = transform
        .strip_suffix(']')
        .and_then(|t| t.split_once('['))
        .and_then(|(name, width)| Some((name, width.parse::<i32>().ok()?)));
    let (name, mut arguments) = match parameterized {
        Some((name, width)) => (name.to_string(), vec![FunctionArgument::Expression(
            ExpressionJson::Literal(LiteralJson::Bare(width.into())),
        )]),
        None => (transform, vec![]),
    };
    arguments.push(FunctionArgument::Expression(term));
    let function = if ICEBERG_TRANSFORMS.contains(&name.as_str()) {
        FunctionReference::Object {
            catalog: Some(ICEBERG_FUNCTIONS.to_string()),
            identifier: vec![name],
        }
    } else {
        FunctionReference::Name(name)
    };
    ApplyJson {
        function,
        arguments,
    }
}

/// Reads the fields of `{"type": "literal", ...}` after `type`.
fn literal_object(mut object: JsonMap) -> Result<LiteralJson> {
    Ok(LiteralJson::Object {
        value: take(&mut object, VALUE)?,
        data_type: object.remove(DATA_TYPE).map(data_type).transpose()?,
    })
}

/// Reads the fields of `{"type": "reference", ...}` after `type`, including the deprecated
/// `term` field, as apache/iceberg#17343 does.
fn reference_object(mut object: JsonMap) -> Result<ReferenceJson> {
    if let Some(id) = object.remove(ID) {
        return id
            .as_i64()
            .and_then(|id| i32::try_from(id).ok())
            .map(ReferenceJson::Id)
            .ok_or_else(|| invalid_data!("Invalid reference ID: {id}"));
    }
    match object.remove(NAME).or_else(|| object.remove(TERM)) {
        Some(name) => Ok(ReferenceJson::Name(string(name)?)),
        None => Err(invalid_data!("Reference has no id or name")),
    }
}

fn data_type(value: JsonValue) -> Result<Type> {
    Type::deserialize(&value).map_err(|e| invalid_data!("Invalid data type {value}: {e}"))
}

fn operator(name: &str) -> Result<PredicateOperator> {
    Ok(match name {
        "is-null" => PredicateOperator::IsNull,
        "not-null" => PredicateOperator::NotNull,
        "is-nan" => PredicateOperator::IsNan,
        "not-nan" => PredicateOperator::NotNan,
        "lt" => PredicateOperator::LessThan,
        "lt-eq" => PredicateOperator::LessThanOrEq,
        "gt" => PredicateOperator::GreaterThan,
        "gt-eq" => PredicateOperator::GreaterThanOrEq,
        "eq" => PredicateOperator::Eq,
        "not-eq" => PredicateOperator::NotEq,
        "starts-with" => PredicateOperator::StartsWith,
        "not-starts-with" => PredicateOperator::NotStartsWith,
        "in" => PredicateOperator::In,
        "not-in" => PredicateOperator::NotIn,
        other => return Err(invalid_data!("Unknown predicate type: {other}")),
    })
}

fn operator_type(op: PredicateOperator) -> &'static str {
    match op {
        PredicateOperator::IsNull => "is-null",
        PredicateOperator::NotNull => "not-null",
        PredicateOperator::IsNan => "is-nan",
        PredicateOperator::NotNan => "not-nan",
        PredicateOperator::LessThan => "lt",
        PredicateOperator::LessThanOrEq => "lt-eq",
        PredicateOperator::GreaterThan => "gt",
        PredicateOperator::GreaterThanOrEq => "gt-eq",
        PredicateOperator::Eq => "eq",
        PredicateOperator::NotEq => "not-eq",
        PredicateOperator::StartsWith => "starts-with",
        PredicateOperator::NotStartsWith => "not-starts-with",
        PredicateOperator::In => "in",
        PredicateOperator::NotIn => "not-in",
    }
}

fn take(object: &mut JsonMap, key: &str) -> Result<JsonValue> {
    object
        .remove(key)
        .ok_or_else(|| invalid_data!("Missing field {key} in expression JSON"))
}

fn take_predicate(object: &mut JsonMap, key: &str) -> Result<PredicateJson> {
    PredicateJson::try_from(take(object, key)?)
}

fn take_expression(object: &mut JsonMap, key: &str) -> Result<ExpressionJson> {
    ExpressionJson::try_from(take(object, key)?)
}

fn take_string(object: &mut JsonMap, key: &str) -> Result<String> {
    string(take(object, key)?)
}

fn take_array(object: &mut JsonMap, key: &str) -> Result<Vec<JsonValue>> {
    match take(object, key)? {
        JsonValue::Array(values) => Ok(values),
        other => Err(invalid_data!("Expected an array for {key}, found {other}")),
    }
}

fn string(value: JsonValue) -> Result<String> {
    match value {
        JsonValue::String(s) => Ok(s),
        other => Err(invalid_data!("Expected a string, found {other}")),
    }
}

/// Reads a function identifier, which needs at least the function name.
fn function_identifier(parts: Vec<JsonValue>) -> Result<Vec<String>> {
    if parts.is_empty() {
        return Err(invalid_data!("Function identifier is empty"));
    }
    parts.into_iter().map(string).collect()
}

impl Predicate {
    /// Parses a predicate from [expression JSON](https://github.com/apache/iceberg/blob/13135ae08148b010276fc9c5eb1cfbf2e6e8289c/format/expressions-spec.md?plain=1#L231-L297),
    /// in the spec form or the deprecated term-based form.
    ///
    /// Literals are typed from the field in `schema` they're compared with, or from their
    /// `data-type`. ID references stay [field ID references](Reference::from_field_id), so the
    /// predicate can be bound to a schema in which the field has another name. `case_sensitive`
    /// applies to name lookups as in [`Bind::bind`](crate::expr::Bind::bind).
    ///
    /// # Errors
    ///
    /// Returns an error for JSON that isn't a predicate, for unknown fields, and for literals
    /// that don't parse as their type. Also returns an error for what a `Predicate` can't hold:
    /// `apply` and transform terms, null literals, literals of a nested type, and comparisons that
    /// don't have a reference on the left and a literal on the right.
    ///
    /// # Example
    ///
    /// ```rust
    /// use iceberg::expr::{Predicate, Reference};
    /// use iceberg::spec::{Datum, NestedField, PrimitiveType, Schema, Type};
    /// use serde_json::json;
    ///
    /// let schema = Schema::builder()
    ///     .with_fields(vec![
    ///         NestedField::optional(1, "date", Type::Primitive(PrimitiveType::Date)).into(),
    ///     ])
    ///     .build()
    ///     .unwrap();
    /// let json = json!({
    ///     "type": "gt-eq",
    ///     "left": {"type": "reference", "name": "date"},
    ///     "right": "2007-12-03",
    /// });
    ///
    /// let predicate = Predicate::try_from_json(json, &schema, true).unwrap();
    ///
    /// assert_eq!(
    ///     predicate,
    ///     Reference::new("date").greater_than_or_equal_to(Datum::date(13850))
    /// );
    /// ```
    pub fn try_from_json(value: JsonValue, schema: &Schema, case_sensitive: bool) -> Result<Self> {
        PredicateJson::try_from(value)?.into_predicate(schema, case_sensitive)
    }
}

impl PredicateJson {
    fn into_predicate(self, schema: &Schema, case_sensitive: bool) -> Result<Predicate> {
        Ok(match self {
            PredicateJson::True => Predicate::AlwaysTrue,
            PredicateJson::False => Predicate::AlwaysFalse,
            PredicateJson::Not(child) => !child.into_predicate(schema, case_sensitive)?,
            PredicateJson::And(left, right) => left
                .into_predicate(schema, case_sensitive)?
                .and(right.into_predicate(schema, case_sensitive)?),
            PredicateJson::Or(left, right) => left
                .into_predicate(schema, case_sensitive)?
                .or(right.into_predicate(schema, case_sensitive)?),
            PredicateJson::Unary { op, child } => {
                let (reference, _) = resolve(child, schema, case_sensitive)?;
                Predicate::Unary(UnaryExpression::new(op, reference))
            }
            PredicateJson::Comparison { op, left, right } => {
                let (reference, field_type) = resolve(left, schema, case_sensitive)?;
                let literal = match right {
                    ExpressionJson::Literal(literal) => literal_datum(literal, field_type)?,
                    other => {
                        return Err(invalid_data!(
                            "Cannot convert {} to a predicate literal",
                            JsonValue::from(other)
                        ));
                    }
                };
                Predicate::Binary(BinaryExpression::new(op, reference, literal))
            }
            PredicateJson::Set { op, child, values } => {
                let (reference, field_type) = resolve(child, schema, case_sensitive)?;
                let literals = match values {
                    LiteralsJson::List(literals) => {
                        let mut literal_type = None;
                        literals
                            .into_iter()
                            .map(|literal| {
                                let datum = literal_datum(literal, field_type)?;
                                match &literal_type {
                                    None => literal_type = Some(datum.data_type().clone()),
                                    Some(t) if t != datum.data_type() => {
                                        return Err(invalid_data!(
                                            "Set literals must have the same type, found {t} and {}",
                                            datum.data_type()
                                        ));
                                    }
                                    Some(_) => {}
                                }
                                Ok(datum)
                            })
                            .collect::<Result<_>>()?
                    }
                    LiteralsJson::Typed { values, data_type } => values
                        .into_iter()
                        .map(|value| datum(value, &data_type))
                        .collect::<Result<_>>()?,
                };
                Predicate::Set(SetExpression::new(op, reference, literals))
            }
        })
    }
}

/// Resolves a value expression to a reference and the type of the field it names.
fn resolve(
    expression: ExpressionJson,
    schema: &Schema,
    case_sensitive: bool,
) -> Result<(Reference, &Type)> {
    let (reference, field) = match expression {
        ExpressionJson::Reference(ReferenceJson::Id(id)) => {
            let field = schema
                .field_by_id(id)
                .ok_or_else(|| invalid_data!("Field ID {id} not found in schema"))?;
            (Reference::from_field_id(id), field)
        }
        ExpressionJson::Reference(ReferenceJson::Name(name)) => {
            let field = if case_sensitive {
                schema.field_by_name(&name)
            } else {
                schema.field_by_name_case_insensitive_checked(&name)?
            };
            let field = field.ok_or_else(|| invalid_data!("Field {name} not found in schema"))?;
            (Reference::new(name), field)
        }
        other => {
            return Err(invalid_data!(
                "Cannot convert {} to a predicate term: expected a reference",
                JsonValue::from(other)
            ));
        }
    };
    Ok((reference, &field.field_type))
}

/// Types a literal from its `data-type`, or from `field_type` if it has none.
fn literal_datum(literal: LiteralJson, field_type: &Type) -> Result<Datum> {
    match literal {
        LiteralJson::Bare(value)
        | LiteralJson::Object {
            value,
            data_type: None,
        } => datum(value, field_type),
        LiteralJson::Object {
            value,
            data_type: Some(data_type),
        } => datum(value, &data_type),
    }
}

fn datum(value: JsonValue, data_type: &Type) -> Result<Datum> {
    let Type::Primitive(primitive_type) = data_type else {
        return Err(invalid_data!(
            "Predicate literals must have a primitive type, found {data_type}"
        ));
    };
    match Literal::try_from_json(value, data_type)? {
        Some(Literal::Primitive(literal)) => Ok(Datum::new(primitive_type.clone(), literal)),
        None => Err(invalid_data!("Predicate literals cannot be null")),
        Some(other) => Err(invalid_data!(
            "Expected a primitive literal of type {data_type}, found {other:?}"
        )),
    }
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;
    use std::sync::Arc;

    use serde_json::json;
    use uuid::Uuid;

    use super::*;
    use crate::ErrorKind;
    use crate::expr::Bind;
    use crate::spec::{NestedField, PrimitiveLiteral, PrimitiveType, StructType};

    /// Reads `json` and checks that it writes back unchanged.
    fn assert_writes_back(json: JsonValue) {
        let predicate = PredicateJson::try_from(json.clone()).unwrap();
        assert_eq!(JsonValue::from(predicate), json);
    }

    /// Reads `deprecated` and checks that it writes `spec`.
    fn assert_writes_spec_form(deprecated: JsonValue, spec: JsonValue) {
        let predicate = PredicateJson::try_from(deprecated).unwrap();
        assert_eq!(JsonValue::from(predicate), spec);
    }

    fn assert_read_error(json: JsonValue) {
        let err = PredicateJson::try_from(json.clone()).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::DataInvalid, "{json}: {err}");
    }

    #[test]
    fn test_constant_predicates_write_back() {
        assert_writes_back(json!(true));
        assert_writes_back(json!(false));
    }

    #[test]
    fn test_logical_predicates_write_back() {
        let a = json!({"type": "is-null", "child": {"type": "reference", "name": "a"}});
        let b = json!({"type": "eq", "left": {"type": "reference", "name": "b"}, "right": 1});
        assert_writes_back(json!({"type": "not", "child": a}));
        assert_writes_back(json!({"type": "and", "left": a, "right": b}));
        assert_writes_back(json!({"type": "or", "left": a, "right": b}));
        assert_writes_back(
            json!({"type": "and", "left": true, "right": {"type": "not", "child": false}}),
        );
    }

    #[test]
    fn test_unary_predicates_write_back() {
        for op in ["is-null", "not-null", "is-nan", "not-nan"] {
            assert_writes_back(json!({"type": op, "child": {"type": "reference", "name": "a"}}));
        }
    }

    #[test]
    fn test_comparison_predicates_write_back() {
        for op in [
            "lt",
            "lt-eq",
            "gt",
            "gt-eq",
            "eq",
            "not-eq",
            "starts-with",
            "not-starts-with",
        ] {
            assert_writes_back(
                json!({"type": op, "left": {"type": "reference", "name": "a"}, "right": "x"}),
            );
        }
    }

    #[test]
    fn test_set_predicates_write_back() {
        for op in ["in", "not-in"] {
            assert_writes_back(
                json!({"type": op, "child": {"type": "reference", "name": "a"}, "values": [1, 2]}),
            );
            assert_writes_back(
                json!({"type": op, "child": {"type": "reference", "name": "a"}, "values": []}),
            );
            assert_writes_back(json!({
                "type": op,
                "child": {"type": "reference", "name": "a"},
                "values": [1, {"type": "literal", "value": 2}, {"type": "literal", "value": 3, "data-type": "long"}],
            }));
            assert_writes_back(json!({
                "type": op,
                "child": {"type": "reference", "name": "a"},
                "values": {"type": "literals", "values": ["2007-12-03"], "data-type": "date"},
            }));
        }
    }

    #[test]
    fn test_literal_forms_write_back() {
        let a = json!({"type": "reference", "name": "a"});
        for right in [
            json!(1),
            json!(1.5),
            json!("x"),
            json!(true),
            json!(null),
            json!({"1": 2}),
            json!({"type": "literal", "value": 1}),
            json!({"type": "literal", "value": null}),
            json!({"type": "literal", "value": "14.20", "data-type": "decimal(9, 2)"}),
            json!({"type": "literal", "value": "00ff", "data-type": "fixed[2]"}),
        ] {
            assert_writes_back(json!({"type": "eq", "left": a, "right": right}));
        }
    }

    #[test]
    fn test_references_write_back() {
        assert_writes_back(json!({"type": "is-null", "child": {"type": "reference", "id": 3}}));
        assert_writes_back(
            json!({"type": "is-null", "child": {"type": "reference", "name": "s.a"}}),
        );
        assert_writes_back(
            json!({"type": "eq", "left": 1, "right": {"type": "reference", "id": 3}}),
        );
    }

    #[test]
    fn test_apply_writes_back() {
        let a = json!({"type": "reference", "name": "a"});
        for function in [
            json!("lower"),
            json!(["system", "lower"]),
            json!({"identifier": ["lower"]}),
            json!({"catalog": "iceberg_functions", "identifier": ["bucket"]}),
        ] {
            let apply = json!({"type": "apply", "function": function, "arguments": [16, a]});
            assert_writes_back(json!({"type": "eq", "left": apply, "right": 3}));
            assert_writes_back(json!({"type": "eq", "left": 3, "right": apply}));
            assert_writes_back(json!({"type": "not-null", "child": apply}));
            assert_writes_back(json!({"type": "in", "child": apply, "values": [3]}));
        }
    }

    #[test]
    fn test_bare_boolean_argument_is_predicate() {
        let apply = json!({"type": "apply", "function": "f", "arguments": [true, false]});
        let ExpressionJson::Apply(apply) = ExpressionJson::try_from(apply).unwrap() else {
            panic!("expected apply");
        };
        assert_eq!(apply.arguments, vec![
            FunctionArgument::Predicate(PredicateJson::True),
            FunctionArgument::Predicate(PredicateJson::False),
        ]);
    }

    #[test]
    fn test_apply_arguments_write_back() {
        let a = json!({"type": "reference", "name": "a"});
        let apply = json!({
            "type": "apply",
            "function": "if_else",
            "arguments": [
                {"type": "gt", "left": a, "right": 0},
                true,
                {"type": "apply", "function": "abs", "arguments": [a]},
                {"type": "reference", "id": 1},
                "x",
                {"type": "literal", "value": true},
                {"type": "literal", "value": 1, "data-type": "int"},
                null,
            ],
        });
        assert_writes_back(json!({"type": "eq", "left": apply, "right": 1}));
        assert_writes_back(json!({
            "type": "eq",
            "left": {"type": "apply", "function": "now", "arguments": []},
            "right": 1,
        }));
    }

    #[test]
    fn test_nested_type_literals_write_back() {
        let list =
            json!({"type": "list", "element-id": 1, "element": "int", "element-required": true});
        let map = json!({
            "type": "map",
            "key-id": 1,
            "key": "string",
            "value-id": 2,
            "value": "int",
            "value-required": true,
        });
        let r#struct = json!({
            "type": "struct",
            "fields": [{"id": 1, "name": "count", "type": "int", "required": true}],
        });
        for (value, data_type) in [
            (json!([1, 2]), list.clone()),
            (json!({"keys": ["a"], "values": [1]}), map),
            (json!({"1": 7}), r#struct),
        ] {
            let literal = json!({"type": "literal", "value": value, "data-type": data_type});
            assert_writes_back(json!({"type": "is-null", "child": literal}));
            assert_writes_back(json!({
                "type": "is-null",
                "child": {"type": "apply", "function": "first_or_null", "arguments": [literal]},
            }));
        }
        assert_writes_back(json!({
            "type": "in",
            "child": {"type": "reference", "name": "a"},
            "values": {"type": "literals", "values": [[1, 2]], "data-type": list},
        }));
    }

    #[test]
    fn test_null_catalog_writes_as_missing() {
        let apply =
            |function: JsonValue| json!({"type": "apply", "function": function, "arguments": []});
        assert_writes_spec_form(
            json!({"type": "eq", "left": apply(json!({"catalog": null, "identifier": ["f"]})), "right": 1}),
            json!({"type": "eq", "left": apply(json!({"identifier": ["f"]})), "right": 1}),
        );
    }

    #[test]
    fn test_deprecated_predicates_write_spec_form() {
        assert_writes_spec_form(json!({"type": "true"}), json!(true));
        assert_writes_spec_form(json!({"type": "false"}), json!(false));
        assert_writes_spec_form(
            json!({"type": "is-nan", "term": "a"}),
            json!({"type": "is-nan", "child": {"type": "reference", "name": "a"}}),
        );
        assert_writes_spec_form(
            json!({"type": "lt", "term": "a", "value": 5}),
            json!({"type": "lt", "left": {"type": "reference", "name": "a"}, "right": 5}),
        );
        assert_writes_spec_form(
            json!({"type": "lt", "term": "a", "value": {"type": "literal", "value": 5}}),
            json!({"type": "lt", "left": {"type": "reference", "name": "a"}, "right": {"type": "literal", "value": 5}}),
        );
        assert_writes_spec_form(
            json!({"type": "not-in", "term": "a", "values": [1, 2]}),
            json!({"type": "not-in", "child": {"type": "reference", "name": "a"}, "values": [1, 2]}),
        );
        assert_writes_spec_form(
            json!({"type": "not", "child": {"type": "not-null", "term": {"type": "reference", "term": "a"}}}),
            json!({"type": "not", "child": {"type": "not-null", "child": {"type": "reference", "name": "a"}}}),
        );
    }

    #[test]
    fn test_deprecated_transforms_write_spec_form() {
        let a = json!({"type": "reference", "name": "a"});
        let iceberg = |name: &str| json!({"catalog": "iceberg_functions", "identifier": [name]});
        for (transform, function, arguments) in [
            ("bucket[16]", iceberg("bucket"), json!([16, a])),
            ("truncate[4]", iceberg("truncate"), json!([4, a])),
            ("identity", iceberg("identity"), json!([a])),
            ("year", iceberg("year"), json!([a])),
            ("month", iceberg("month"), json!([a])),
            ("day", iceberg("day"), json!([a])),
            ("hour", iceberg("hour"), json!([a])),
            ("void", json!("void"), json!([a])),
        ] {
            assert_writes_spec_form(
                json!({"type": "eq", "term": {"type": "transform", "transform": transform, "term": "a"}, "value": 1}),
                json!({
                    "type": "eq",
                    "left": {"type": "apply", "function": function, "arguments": arguments},
                    "right": 1,
                }),
            );
        }
        assert_writes_spec_form(
            json!({
                "type": "is-null",
                "term": {
                    "type": "transform",
                    "transform": "day",
                    "term": {"type": "transform", "transform": "identity", "term": {"type": "reference", "term": "a"}},
                },
            }),
            json!({
                "type": "is-null",
                "child": {
                    "type": "apply",
                    "function": iceberg("day"),
                    "arguments": [{"type": "apply", "function": iceberg("identity"), "arguments": [a]}],
                },
            }),
        );
    }

    /// JSON that PyIceberg's `model_dump_json` writes.
    #[test]
    fn test_pyiceberg_json_writes_spec_form() {
        let a = json!({"type": "reference", "name": "a"});
        assert_writes_spec_form(
            json!({"type": "and", "left": {"term": "a", "type": "eq", "value": 1}, "right": {"term": "a", "type": "is-null"}}),
            json!({
                "type": "and",
                "left": {"type": "eq", "left": a, "right": 1},
                "right": {"type": "is-null", "child": a},
            }),
        );
        assert_writes_spec_form(
            json!({"term": "a", "type": "not-in", "values": ["x", "y"]}),
            json!({"type": "not-in", "child": a, "values": ["x", "y"]}),
        );
    }

    #[test]
    fn test_read_errors() {
        let a = json!({"type": "reference", "name": "a"});
        for json in [
            json!(1),
            json!("a"),
            json!(null),
            json!([]),
            json!({}),
            json!({"type": "unknown"}),
            json!({"type": 1}),
            json!({"type": "not"}),
            json!({"type": "and", "left": true}),
            json!({"type": "and", "left": true, "right": 1}),
            json!({"type": "is-null"}),
            json!({"type": "eq", "left": a}),
            json!({"type": "eq", "right": 1}),
            json!({"type": "in", "child": a}),
            json!({"type": "in", "child": a, "values": 1}),
            json!({"type": "in", "child": a, "values": [{"type": "reference", "name": "b"}]}),
            json!({"type": "in", "child": a, "values": {"type": "literals", "values": [1]}}),
            json!({"type": "in", "child": a, "values": {"type": "literals", "values": 1, "data-type": "int"}}),
            json!({"type": "in", "child": a, "values": {"type": "literal", "value": 1}}),
            json!({"type": "eq", "left": {"type": "unknown"}, "right": 1}),
            json!({"type": "eq", "left": {"type": "reference"}, "right": 1}),
            json!({"type": "eq", "left": {"type": "reference", "id": "a"}, "right": 1}),
            json!({"type": "eq", "left": {"type": "reference", "id": 2147483648_i64}, "right": 1}),
            json!({"type": "eq", "left": {"type": "reference", "name": 1}, "right": 1}),
            json!({"type": "eq", "left": {"type": "literal"}, "right": 1}),
            json!({"type": "eq", "left": a, "right": {"type": "literal", "value": 1, "data-type": "not-a-type"}}),
            json!({"type": "eq", "left": a, "right": {"type": "literal", "value": 1, "data-type": {"type": "list"}}}),
            json!({"type": "eq", "left": {"type": "apply", "arguments": []}, "right": 1}),
            json!({"type": "eq", "left": {"type": "apply", "function": "f"}, "right": 1}),
            json!({"type": "eq", "left": {"type": "apply", "function": 1, "arguments": []}, "right": 1}),
            json!({"type": "eq", "left": {"type": "apply", "function": [1], "arguments": []}, "right": 1}),
            json!({"type": "eq", "left": {"type": "apply", "function": {"catalog": "c"}, "arguments": []}, "right": 1}),
            json!({"type": "eq", "left": {"type": "apply", "function": [], "arguments": []}, "right": 1}),
            json!({"type": "eq", "left": {"type": "apply", "function": {"identifier": []}, "arguments": []}, "right": 1}),
            json!({"type": "eq", "left": {"type": "apply", "function": "f", "arguments": 1}, "right": 1}),
            json!({"type": "eq", "term": 1, "value": 1}),
            json!({"type": "eq", "term": "a"}),
            json!({"type": "eq", "term": {"type": "reference"}, "value": 1}),
            json!({"type": "eq", "term": {"type": "transform", "term": "a"}, "value": 1}),
            json!({"type": "eq", "term": {"type": "transform", "transform": "day"}, "value": 1}),
            json!({"type": "eq", "term": {"type": "apply", "function": "f", "arguments": []}, "value": 1}),
            json!({"type": "eq", "term": "a", "value": {"type": "reference", "name": "b"}}),
            json!({"type": "in", "term": "a"}),
        ] {
            assert_read_error(json);
        }
    }

    #[test]
    fn test_predicate_json_serde() {
        let json = json!({"type": "eq", "left": {"type": "reference", "id": 1}, "right": 1});
        let predicate: PredicateJson = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(serde_json::to_value(predicate).unwrap(), json);
        assert!(serde_json::from_value::<PredicateJson>(json!({"type": "unknown"})).is_err());
    }

    fn primitive(id: i32, name: &str, primitive_type: PrimitiveType) -> NestedField {
        NestedField::optional(id, name, Type::Primitive(primitive_type))
    }

    fn test_schema() -> Schema {
        Schema::builder()
            .with_fields(vec![
                primitive(1, "boolean", PrimitiveType::Boolean).into(),
                primitive(2, "int", PrimitiveType::Int).into(),
                primitive(3, "long", PrimitiveType::Long).into(),
                primitive(4, "float", PrimitiveType::Float).into(),
                primitive(5, "double", PrimitiveType::Double).into(),
                primitive(6, "decimal", PrimitiveType::Decimal {
                    precision: 9,
                    scale: 2,
                })
                .into(),
                primitive(7, "date", PrimitiveType::Date).into(),
                primitive(8, "time", PrimitiveType::Time).into(),
                primitive(9, "timestamp", PrimitiveType::Timestamp).into(),
                primitive(10, "timestamptz", PrimitiveType::Timestamptz).into(),
                primitive(11, "timestamp_ns", PrimitiveType::TimestampNs).into(),
                primitive(12, "timestamptz_ns", PrimitiveType::TimestamptzNs).into(),
                primitive(13, "string", PrimitiveType::String).into(),
                primitive(14, "uuid", PrimitiveType::Uuid).into(),
                primitive(15, "fixed", PrimitiveType::Fixed(2)).into(),
                primitive(16, "binary", PrimitiveType::Binary).into(),
                NestedField::optional(
                    17,
                    "s",
                    Type::Struct(StructType::new(vec![
                        primitive(18, "a", PrimitiveType::Int).into(),
                    ])),
                )
                .into(),
                primitive(19, "MixedCase", PrimitiveType::Int).into(),
            ])
            .build()
            .unwrap()
    }

    fn parse(json: JsonValue) -> Result<Predicate> {
        Predicate::try_from_json(json, &test_schema(), true)
    }

    fn reference(name: &str) -> JsonValue {
        json!({"type": "reference", "name": name})
    }

    fn eq(name: &str, right: JsonValue) -> JsonValue {
        json!({"type": "eq", "left": reference(name), "right": right})
    }

    fn assert_parse_error(json: JsonValue) {
        let err = parse(json.clone()).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::DataInvalid, "{json}: {err}");
    }

    #[test]
    fn test_try_from_json_constants() {
        assert_eq!(parse(json!(true)).unwrap(), Predicate::AlwaysTrue);
        assert_eq!(parse(json!(false)).unwrap(), Predicate::AlwaysFalse);
        assert_eq!(
            parse(json!({"type": "true"})).unwrap(),
            Predicate::AlwaysTrue
        );
    }

    #[test]
    fn test_try_from_json_logical() {
        let a = Reference::new("int").is_null();
        let b = Reference::new("long").is_not_null();
        let a_json = json!({"type": "is-null", "child": reference("int")});
        let b_json = json!({"type": "not-null", "child": reference("long")});
        assert_eq!(
            parse(json!({"type": "not", "child": a_json})).unwrap(),
            !a.clone()
        );
        assert_eq!(
            parse(json!({"type": "and", "left": a_json, "right": b_json})).unwrap(),
            a.clone().and(b.clone())
        );
        assert_eq!(
            parse(json!({"type": "or", "left": a_json, "right": b_json})).unwrap(),
            a.or(b)
        );
    }

    #[test]
    fn test_try_from_json_operators() {
        let int = || Reference::new("int");
        let string = || Reference::new("string");
        let double = || Reference::new("double");
        let one = Datum::int(1);
        let x = Datum::string("x");
        for (json, expected) in [
            (
                json!({"type": "is-null", "child": reference("int")}),
                int().is_null(),
            ),
            (
                json!({"type": "not-null", "child": reference("int")}),
                int().is_not_null(),
            ),
            (
                json!({"type": "is-nan", "child": reference("double")}),
                double().is_nan(),
            ),
            (
                json!({"type": "not-nan", "child": reference("double")}),
                double().is_not_nan(),
            ),
            (
                json!({"type": "lt", "left": reference("int"), "right": 1}),
                int().less_than(one.clone()),
            ),
            (
                json!({"type": "lt-eq", "left": reference("int"), "right": 1}),
                int().less_than_or_equal_to(one.clone()),
            ),
            (
                json!({"type": "gt", "left": reference("int"), "right": 1}),
                int().greater_than(one.clone()),
            ),
            (
                json!({"type": "gt-eq", "left": reference("int"), "right": 1}),
                int().greater_than_or_equal_to(one.clone()),
            ),
            (
                json!({"type": "eq", "left": reference("int"), "right": 1}),
                int().equal_to(one.clone()),
            ),
            (
                json!({"type": "not-eq", "left": reference("int"), "right": 1}),
                int().not_equal_to(one.clone()),
            ),
            (
                json!({"type": "starts-with", "left": reference("string"), "right": "x"}),
                string().starts_with(x.clone()),
            ),
            (
                json!({"type": "not-starts-with", "left": reference("string"), "right": "x"}),
                string().not_starts_with(x.clone()),
            ),
            (
                json!({"type": "in", "child": reference("int"), "values": [1, 2]}),
                int().is_in([Datum::int(1), Datum::int(2)]),
            ),
            (
                json!({"type": "not-in", "child": reference("int"), "values": [1, 2]}),
                int().is_not_in([Datum::int(1), Datum::int(2)]),
            ),
            (
                json!({"type": "in", "child": reference("int"), "values": []}),
                int().is_in([]),
            ),
        ] {
            assert_eq!(parse(json.clone()).unwrap(), expected, "{json}");
        }
    }

    #[test]
    fn test_try_from_json_literal_of_every_primitive_type() {
        let datum = |primitive_type, literal| Datum::new(primitive_type, literal);
        for (name, value, expected) in [
            ("boolean", json!(true), Datum::bool(true)),
            ("int", json!(-7), Datum::int(-7)),
            (
                "long",
                json!(9_007_199_254_740_993_i64),
                Datum::long(9_007_199_254_740_993_i64),
            ),
            ("float", json!(1.5), Datum::float(1.5_f32)),
            ("float", json!(2), Datum::float(2.0_f32)),
            ("double", json!(-0.25), Datum::double(-0.25)),
            (
                "decimal",
                json!("14.20"),
                datum(
                    PrimitiveType::Decimal {
                        precision: 9,
                        scale: 2,
                    },
                    PrimitiveLiteral::Int128(1420),
                ),
            ),
            ("date", json!("2007-12-03"), Datum::date(13850)),
            (
                "time",
                json!("10:15:30.123456"),
                Datum::time_micros(36_930_123_456).unwrap(),
            ),
            (
                "timestamp",
                json!("2007-12-03T10:15:30.123456"),
                Datum::timestamp_micros(1_196_676_930_123_456),
            ),
            (
                "timestamptz",
                json!("2007-12-03T10:15:30.123456+00:00"),
                Datum::timestamptz_micros(1_196_676_930_123_456),
            ),
            (
                "timestamp_ns",
                json!("2007-12-03T10:15:30.123456789"),
                Datum::timestamp_nanos(1_196_676_930_123_456_789),
            ),
            (
                "timestamptz_ns",
                json!("2007-12-03T10:15:30.123456789+00:00"),
                Datum::timestamptz_nanos(1_196_676_930_123_456_789),
            ),
            ("string", json!("iceberg"), Datum::string("iceberg")),
            (
                "uuid",
                json!("f79c3e09-677c-4bbd-a479-3f349cb785e7"),
                Datum::uuid(Uuid::from_str("f79c3e09-677c-4bbd-a479-3f349cb785e7").unwrap()),
            ),
            (
                "fixed",
                json!("00ff"),
                datum(
                    PrimitiveType::Fixed(2),
                    PrimitiveLiteral::Binary(vec![0, 255]),
                ),
            ),
            ("binary", json!("0102ff"), Datum::binary(vec![1, 2, 255])),
        ] {
            let expected_predicate = Reference::new(name).equal_to(expected.clone());
            assert_eq!(
                parse(eq(name, value.clone())).unwrap(),
                expected_predicate,
                "{name}"
            );
            assert_eq!(
                parse(json!({"type": "eq", "left": reference(name), "right": {"type": "literal", "value": value}})).unwrap(),
                expected_predicate,
                "{name}"
            );
            assert_eq!(
                parse(json!({"type": "in", "child": reference(name), "values": [value]})).unwrap(),
                Reference::new(name).is_in([expected]),
                "{name}"
            );
        }
    }

    #[test]
    fn test_try_from_json_literal_with_data_type() {
        assert_eq!(
            parse(eq(
                "long",
                json!({"type": "literal", "value": 5, "data-type": "int"})
            ))
            .unwrap(),
            Reference::new("long").equal_to(Datum::int(5))
        );
        assert_eq!(
            parse(json!({
                "type": "in",
                "child": reference("long"),
                "values": {"type": "literals", "values": [5, 6], "data-type": "int"},
            }))
            .unwrap(),
            Reference::new("long").is_in([Datum::int(5), Datum::int(6)])
        );
        assert_eq!(
            parse(json!({
                "type": "in",
                "child": reference("long"),
                "values": [{"type": "literal", "value": 5, "data-type": "long"}, 6],
            }))
            .unwrap(),
            Reference::new("long").is_in([Datum::long(5), Datum::long(6)])
        );
    }

    #[test]
    fn test_try_from_json_references() {
        assert_eq!(
            parse(eq("s.a", json!(1))).unwrap(),
            Reference::new("s.a").equal_to(Datum::int(1))
        );
        assert_eq!(
            parse(json!({"type": "eq", "left": {"type": "reference", "id": 18}, "right": 1}))
                .unwrap(),
            Reference::from_field_id(18).equal_to(Datum::int(1))
        );
        assert_eq!(
            parse(json!({"type": "is-null", "child": {"type": "reference", "id": 2}})).unwrap(),
            Reference::from_field_id(2).is_null()
        );
        assert_eq!(
            parse(json!({"type": "eq", "term": {"type": "reference", "term": "int"}, "value": 1}))
                .unwrap(),
            Reference::new("int").equal_to(Datum::int(1))
        );
    }

    #[test]
    fn test_try_from_json_id_reference_binds_by_id() {
        let int = |id, name| NestedField::optional(id, name, PrimitiveType::Int).into();
        let parse_schema = Schema::builder()
            .with_fields(vec![int(1, "a"), int(2, "b")])
            .build()
            .unwrap();
        // An older schema in which `a` and `b` have swapped names.
        let bind_schema = Schema::builder()
            .with_fields(vec![int(1, "b"), int(2, "a")])
            .build()
            .unwrap();
        let json = json!({"type": "eq", "left": {"type": "reference", "id": 1}, "right": 5});

        let bind_schema = Arc::new(bind_schema);

        let predicate = Predicate::try_from_json(json, &parse_schema, true).unwrap();

        assert_eq!(
            predicate.bind(bind_schema.clone(), true).unwrap(),
            Reference::new("b")
                .equal_to(Datum::int(5))
                .bind(bind_schema, true)
                .unwrap()
        );
    }

    #[test]
    fn test_try_from_json_case_sensitivity() {
        let schema = test_schema();
        assert_eq!(
            Predicate::try_from_json(eq("mixedcase", json!(1)), &schema, false).unwrap(),
            Reference::new("mixedcase").equal_to(Datum::int(1))
        );
        assert_eq!(
            Predicate::try_from_json(eq("MixedCase", json!(1)), &schema, true).unwrap(),
            Reference::new("MixedCase").equal_to(Datum::int(1))
        );
        for json in [
            eq("mixedcase", json!(1)),
            json!({"type": "is-null", "child": reference("mixedcase")}),
            json!({"type": "in", "child": reference("mixedcase"), "values": [1]}),
        ] {
            let err = Predicate::try_from_json(json, &schema, true).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::DataInvalid);
        }
    }

    /// Filters as PyIceberg's `model_dump_json` writes them.
    #[test]
    fn test_try_from_json_pyiceberg() {
        assert_eq!(
            parse(json!({
                "type": "and",
                "left": {"term": "date", "type": "gt-eq", "value": "2007-12-03"},
                "right": {"term": "string", "type": "not-in", "values": ["a", "b"]},
            }))
            .unwrap(),
            Reference::new("date")
                .greater_than_or_equal_to(Datum::date(13850))
                .and(Reference::new("string").is_not_in([Datum::string("a"), Datum::string("b")]))
        );
    }

    #[test]
    fn test_try_from_json_errors() {
        let apply = json!({"type": "apply", "function": "abs", "arguments": [reference("int")]});
        for json in [
            // Not expression JSON.
            json!(1),
            // Unknown field name and ID.
            eq("missing", json!(1)),
            json!({"type": "is-null", "child": reference("missing")}),
            json!({"type": "in", "child": reference("missing"), "values": [1]}),
            json!({"type": "eq", "left": {"type": "reference", "id": 100}, "right": 1}),
            // Expressions a `Predicate` can't hold.
            eq(
                "int",
                json!({"type": "literal", "value": [1], "data-type": {"type": "list", "element-id": 1, "element": "int", "element-required": true}}),
            ),
            json!({"type": "in", "child": reference("int"), "values": {"type": "literals", "values": [[1]], "data-type": {"type": "list", "element-id": 1, "element": "int", "element-required": true}}}),
            json!({"type": "eq", "left": apply, "right": 1}),
            json!({"type": "eq", "left": reference("int"), "right": apply}),
            json!({"type": "is-null", "child": apply}),
            json!({"type": "in", "child": apply, "values": [1]}),
            json!({"type": "eq", "term": {"type": "transform", "transform": "bucket[4]", "term": "int"}, "value": 1}),
            json!({"type": "eq", "left": 1, "right": reference("int")}),
            json!({"type": "eq", "left": reference("int"), "right": reference("long")}),
            json!({"type": "is-null", "child": 1}),
            json!({"type": "in", "child": 1, "values": [1]}),
            // Null literals.
            eq("int", json!(null)),
            eq("int", json!({"type": "literal", "value": null})),
            eq(
                "int",
                json!({"type": "literal", "value": null, "data-type": "int"}),
            ),
            json!({"type": "in", "child": reference("int"), "values": [1, null]}),
            json!({"type": "in", "child": reference("int"), "values": {"type": "literals", "values": [null], "data-type": "int"}}),
            // Literals that don't match the field's type, including NaN, which JSON numbers
            // can't represent.
            eq("double", json!("NaN")),
            eq("int", json!("1")),
            eq("int", json!(2147483648_i64)),
            eq("date", json!("2007-13-03")),
            eq("fixed", json!("00")),
            eq("uuid", json!("not-a-uuid")),
            eq(
                "int",
                json!({"type": "literal", "value": "x", "data-type": "int"}),
            ),
            // Set literals of different types.
            json!({"type": "in", "child": reference("long"), "values": [{"type": "literal", "value": 5, "data-type": "int"}, 6]}),
            // Comparison with a field that isn't primitive.
            eq("s", json!({"18": 1})),
        ] {
            assert_parse_error(json);
        }
    }
}
