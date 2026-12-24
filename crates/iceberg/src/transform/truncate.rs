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

use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_schema::DataType;

use super::TransformFunction;
use crate::Error;
use crate::error::invalid_data;
use crate::spec::{Datum, PrimitiveLiteral, PrimitiveType};

#[derive(Debug)]
pub struct Truncate {
    width: u32,
}

impl Truncate {
    pub fn new(width: u32) -> Self {
        Self { width }
    }

    #[inline]
    fn truncate_str(s: &str, width: usize) -> &str {
        match s.char_indices().nth(width) {
            None => s,
            Some((idx, _)) => &s[..idx],
        }
    }

    #[inline]
    fn truncate_binary(s: &[u8], width: usize) -> &[u8] {
        if s.len() > width { &s[0..width] } else { s }
    }

    #[inline]
    fn truncate_i32(v: i32, width: i32) -> i32 {
        // The spec requires a non-negative remainder, which `rem_euclid` computes without
        // overflow. Only the subtraction can overflow, when the result is below `i32::MIN`.
        // The spec doesn't cover that case, so wrap as Java's `TruncateUtil` does.
        // The wrapped result isn't order-preserving, so `Transform::project` and
        // `Transform::strict_project` treat its partition separately.
        v.wrapping_sub(v.rem_euclid(width))
    }

    #[inline]
    fn truncate_i64(v: i64, width: i64) -> i64 {
        // See `truncate_i32`.
        v.wrapping_sub(v.rem_euclid(width))
    }

    #[inline]
    fn truncate_decimal_i128(v: i128, width: i128) -> i128 {
        // Only mantissas outside the 38-digit decimal range can wrap. Java's `truncateDecimal`
        // uses `BigInteger`, so there is no Java result to match and the wrap only avoids a panic.
        v.wrapping_sub(v.rem_euclid(width))
    }
}

impl TransformFunction for Truncate {
    fn transform(&self, input: ArrayRef) -> crate::Result<ArrayRef> {
        match input.data_type() {
            DataType::Int32 => {
                let width: i32 = self.width.try_into().map_err(|_| {
                    invalid_data!("width is failed to convert to i32 when truncate Int32Array")
                })?;
                let res: arrow_array::Int32Array = input
                    .as_any()
                    .downcast_ref::<arrow_array::Int32Array>()
                    .unwrap()
                    .unary(|v| Self::truncate_i32(v, width));
                Ok(Arc::new(res))
            }
            DataType::Int64 => {
                let width = self.width as i64;
                let res: arrow_array::Int64Array = input
                    .as_any()
                    .downcast_ref::<arrow_array::Int64Array>()
                    .unwrap()
                    .unary(|v| Self::truncate_i64(v, width));
                Ok(Arc::new(res))
            }
            DataType::Decimal128(precision, scale) => {
                let width = self.width as i128;
                let res: arrow_array::Decimal128Array = input
                    .as_any()
                    .downcast_ref::<arrow_array::Decimal128Array>()
                    .unwrap()
                    .unary(|v| Self::truncate_decimal_i128(v, width))
                    .with_precision_and_scale(*precision, *scale)
                    .map_err(|err| Error::new(crate::ErrorKind::Unexpected, format!("{err}")))?;
                Ok(Arc::new(res))
            }
            DataType::Utf8 => {
                let len = self.width as usize;
                let res: arrow_array::StringArray = arrow_array::StringArray::from_iter(
                    input
                        .as_any()
                        .downcast_ref::<arrow_array::StringArray>()
                        .unwrap()
                        .iter()
                        .map(|v| v.map(|v| Self::truncate_str(v, len))),
                );
                Ok(Arc::new(res))
            }
            DataType::LargeUtf8 => {
                let len = self.width as usize;
                let res: arrow_array::LargeStringArray = arrow_array::LargeStringArray::from_iter(
                    input
                        .as_any()
                        .downcast_ref::<arrow_array::LargeStringArray>()
                        .unwrap()
                        .iter()
                        .map(|v| v.map(|v| Self::truncate_str(v, len))),
                );
                Ok(Arc::new(res))
            }
            DataType::Binary => {
                let len = self.width as usize;
                let res: arrow_array::BinaryArray = arrow_array::BinaryArray::from_iter(
                    input
                        .as_any()
                        .downcast_ref::<arrow_array::BinaryArray>()
                        .unwrap()
                        .iter()
                        .map(|v| v.map(|v| Self::truncate_binary(v, len))),
                );
                Ok(Arc::new(res))
            }
            _ => Err(Error::new(
                crate::ErrorKind::FeatureUnsupported,
                format!(
                    "Unsupported data type for truncate transform: {:?}",
                    input.data_type()
                ),
            )),
        }
    }

    fn transform_literal(&self, input: &Datum) -> crate::Result<Option<Datum>> {
        match input.literal() {
            PrimitiveLiteral::Int(v) => Ok(Some({
                let width: i32 = self.width.try_into().map_err(|_| {
                    invalid_data!("width is failed to convert to i32 when truncate Int32Array")
                })?;
                Datum::int(Self::truncate_i32(*v, width))
            })),
            PrimitiveLiteral::Long(v) => Ok(Some({
                let width = self.width as i64;
                Datum::long(Self::truncate_i64(*v, width))
            })),
            PrimitiveLiteral::Int128(v) => Ok(Some({
                let width = self.width as i128;
                input.with_decimal_mantissa(Self::truncate_decimal_i128(*v, width))?
            })),
            PrimitiveLiteral::String(v) => Ok(Some({
                let len = self.width as usize;
                Datum::string(Self::truncate_str(v, len).to_string())
            })),
            // Fixed shares this literal variant with Binary but does not support truncate.
            PrimitiveLiteral::Binary(v) if matches!(input.data_type(), PrimitiveType::Binary) => {
                Ok(Some(Datum::binary(
                    Self::truncate_binary(v, self.width as usize)
                        .iter()
                        .copied(),
                )))
            }
            _ => Err(Error::new(
                crate::ErrorKind::FeatureUnsupported,
                format!(
                    "Unsupported data type for truncate transform: {:?}",
                    input.data_type()
                ),
            )),
        }
    }
}

#[cfg(test)]
mod test {
    use std::sync::Arc;

    use arrow_array::builder::PrimitiveBuilder;
    use arrow_array::types::Decimal128Type;
    use arrow_array::{Decimal128Array, Int32Array, Int64Array};

    use crate::Result;
    use crate::expr::{Predicate, PredicateOperator};
    use crate::spec::PrimitiveType::{
        Binary, Date, Decimal, Fixed, Geometry, Int, Long, String as StringType, Time, Timestamp,
        TimestampNs, Timestamptz, TimestamptzNs, Uuid,
    };
    use crate::spec::Type::{Primitive, Struct};
    use crate::spec::{
        Datum, GeometryType, NestedField, PrimitiveLiteral, PrimitiveType, StructType, Transform,
    };
    use crate::transform::test::{TestProjectionFixture, TestTransformFixture};
    use crate::transform::{TransformFunction, create_transform_function};

    #[test]
    fn test_truncate_transform() {
        let trans = Transform::Truncate(4);

        let fixture = TestTransformFixture {
            display: "truncate[4]".to_string(),
            json: r#""truncate[4]""#.to_string(),
            dedup_name: "truncate[4]".to_string(),
            preserves_order: true,
            satisfies_order_of: vec![
                (Transform::Truncate(4), true),
                (Transform::Truncate(2), false),
                (Transform::Bucket(4), false),
                (Transform::Void, false),
                (Transform::Day, false),
            ],
            trans_types: vec![
                (Primitive(Binary), Some(Primitive(Binary))),
                (Primitive(Date), None),
                (
                    Primitive(Decimal {
                        precision: 8,
                        scale: 5,
                    }),
                    Some(Primitive(Decimal {
                        precision: 8,
                        scale: 5,
                    })),
                ),
                (Primitive(Fixed(8)), None),
                (Primitive(Int), Some(Primitive(Int))),
                (Primitive(Long), Some(Primitive(Long))),
                (Primitive(StringType), Some(Primitive(StringType))),
                (Primitive(Uuid), None),
                (Primitive(Time), None),
                (Primitive(Timestamp), None),
                (Primitive(Timestamptz), None),
                (Primitive(TimestampNs), None),
                (Primitive(TimestamptzNs), None),
                (Primitive(Geometry(GeometryType::default())), None),
                (
                    Struct(StructType::new(vec![
                        NestedField::optional(1, "a", Primitive(Timestamp)).into(),
                    ])),
                    None,
                ),
            ],
        };

        fixture.assert_transform(trans);
    }

    #[test]
    fn test_projection_truncate_binary() -> Result<()> {
        let fixture = TestProjectionFixture::new(
            Transform::Truncate(3),
            "name",
            NestedField::required(1, "value", Primitive(Binary)),
        );

        for (value, prefix) in [
            (vec![0x00, 0xff, 0x80, 0x01], "00FF80"),
            (vec![0x00, 0xff, 0x80], "00FF80"),
            (vec![0x00, 0xff], "00FF"),
        ] {
            for (op, projected_op) in [
                (PredicateOperator::Eq, "="),
                (PredicateOperator::LessThanOrEq, "<="),
            ] {
                fixture.assert_projection(
                    &fixture.binary_predicate(op, Datum::binary(value.iter().copied())),
                    Some(&format!("name {projected_op} {prefix}")),
                )?;
            }
        }

        // Both source values share one truncated prefix, so the projected set has one value.
        fixture.assert_projection(
            &fixture.set_predicate(PredicateOperator::In, vec![
                Datum::binary([0x00, 0xff, 0x80, 0x01]),
                Datum::binary([0x00, 0xff, 0x80, 0x02]),
            ]),
            Some("name IN (00FF80)"),
        )?;

        Ok(())
    }

    #[test]
    fn test_strict_projection_truncate_binary() -> Result<()> {
        let transform = Transform::Truncate(3);
        let fixture = TestProjectionFixture::new(
            transform,
            "name",
            NestedField::required(1, "value", Primitive(Binary)),
        );

        for (op, expected) in [
            (PredicateOperator::LessThanOrEq, Some("name < 00FF80")),
            (PredicateOperator::NotEq, Some("name != 00FF80")),
            (PredicateOperator::Eq, None),
        ] {
            let predicate = fixture.binary_predicate(op, Datum::binary([0x00, 0xff, 0x80, 0x01]));
            let result = transform.strict_project("name", &predicate)?;
            assert_eq!(result.map(|p| p.to_string()).as_deref(), expected);
        }

        for (op, expected) in [
            (PredicateOperator::NotIn, Some("name NOT IN (00FF80)")),
            (PredicateOperator::In, None),
        ] {
            let predicate = fixture.set_predicate(op, vec![
                Datum::binary([0x00, 0xff, 0x80, 0x01]),
                Datum::binary([0x00, 0xff, 0x80, 0x02]),
            ]);
            let result = transform.strict_project("name", &predicate)?;
            assert_eq!(result.map(|p| p.to_string()).as_deref(), expected);
        }

        Ok(())
    }

    #[test]
    fn test_projection_truncate_decimal_outside_precision() -> Result<()> {
        let transform = Transform::Truncate(10);
        let fixture = TestProjectionFixture::new(
            transform,
            "name",
            NestedField::required(
                1,
                "value",
                Primitive(Decimal {
                    precision: 2,
                    scale: 1,
                }),
            ),
        );

        for (value, inclusive_op, inclusive_expected, strict_op, strict_expected) in [
            (
                99,
                PredicateOperator::GreaterThan,
                "name >= 10.0",
                PredicateOperator::LessThanOrEq,
                "name < 10.0",
            ),
            (
                -99,
                PredicateOperator::LessThan,
                "name <= -10.0",
                PredicateOperator::GreaterThanOrEq,
                "name > -10.0",
            ),
        ] {
            let datum = Datum::new(
                Decimal {
                    precision: 2,
                    scale: 1,
                },
                PrimitiveLiteral::Int128(value),
            );
            fixture.assert_projection(
                &fixture.binary_predicate(inclusive_op, datum.clone()),
                Some(inclusive_expected),
            )?;
            let result = transform
                .strict_project("name", &fixture.binary_predicate(strict_op, datum))?
                .unwrap();
            assert_eq!(result.to_string(), strict_expected);
        }

        Ok(())
    }

    #[test]
    fn test_projection_truncate_string_rewrite_op() -> Result<()> {
        let value = "abcde";

        let fixture = TestProjectionFixture::new(
            Transform::Truncate(5),
            "name",
            NestedField::required(1, "value", Primitive(PrimitiveType::String)),
        );

        fixture.assert_projection(
            &fixture.binary_predicate(PredicateOperator::StartsWith, Datum::string(value)),
            Some(r#"name = "abcde""#),
        )?;

        fixture.assert_projection(
            &fixture.binary_predicate(PredicateOperator::NotStartsWith, Datum::string(value)),
            Some(r#"name != "abcde""#),
        )?;

        let value = "abcdefg";
        fixture.assert_projection(
            &fixture.binary_predicate(PredicateOperator::StartsWith, Datum::string(value)),
            Some(r#"name STARTS WITH "abcde""#),
        )?;

        fixture.assert_projection(
            &fixture.binary_predicate(PredicateOperator::NotStartsWith, Datum::string(value)),
            None,
        )?;

        Ok(())
    }

    #[test]
    fn test_projection_truncate_string() -> Result<()> {
        let value = "abcdefg";

        let fixture = TestProjectionFixture::new(
            Transform::Truncate(5),
            "name",
            NestedField::required(1, "value", Primitive(PrimitiveType::String)),
        );

        fixture.assert_projection(
            &fixture.binary_predicate(PredicateOperator::LessThan, Datum::string(value)),
            Some(r#"name <= "abcde""#),
        )?;

        fixture.assert_projection(
            &fixture.binary_predicate(PredicateOperator::LessThanOrEq, Datum::string(value)),
            Some(r#"name <= "abcde""#),
        )?;

        fixture.assert_projection(
            &fixture.binary_predicate(PredicateOperator::GreaterThan, Datum::string(value)),
            Some(r#"name >= "abcde""#),
        )?;

        fixture.assert_projection(
            &fixture.binary_predicate(PredicateOperator::GreaterThanOrEq, Datum::string(value)),
            Some(r#"name >= "abcde""#),
        )?;

        fixture.assert_projection(
            &fixture.binary_predicate(PredicateOperator::Eq, Datum::string(value)),
            Some(r#"name = "abcde""#),
        )?;

        fixture.assert_projection(
            &fixture.set_predicate(PredicateOperator::In, vec![
                Datum::string(value),
                Datum::string(format!("{value}abc")),
            ]),
            Some(r#"name IN ("abcde")"#),
        )?;

        fixture.assert_projection(
            &fixture.set_predicate(PredicateOperator::NotIn, vec![
                Datum::string(value),
                Datum::string(format!("{value}abc")),
            ]),
            None,
        )?;

        Ok(())
    }

    #[test]
    fn test_projection_truncate_upper_bound_decimal() -> Result<()> {
        let prev = "98.99";
        let curr = "99.99";
        let next = "100.99";

        let fixture = TestProjectionFixture::new(
            Transform::Truncate(10),
            "name",
            NestedField::required(
                1,
                "value",
                Primitive(Decimal {
                    precision: 9,
                    scale: 2,
                }),
            ),
        );

        fixture.assert_projection(
            &fixture.binary_predicate(PredicateOperator::LessThan, Datum::decimal_from_str(curr)?),
            Some("name <= 99.90"),
        )?;

        fixture.assert_projection(
            &fixture.binary_predicate(
                PredicateOperator::LessThanOrEq,
                Datum::decimal_from_str(curr)?,
            ),
            Some("name <= 99.90"),
        )?;

        fixture.assert_projection(
            &fixture.binary_predicate(
                PredicateOperator::GreaterThanOrEq,
                Datum::decimal_from_str(curr)?,
            ),
            Some("name >= 99.90"),
        )?;

        fixture.assert_projection(
            &fixture.binary_predicate(PredicateOperator::Eq, Datum::decimal_from_str(curr)?),
            Some("name = 99.90"),
        )?;

        fixture.assert_projection(
            &fixture.binary_predicate(PredicateOperator::NotEq, Datum::decimal_from_str(curr)?),
            None,
        )?;

        fixture.assert_projection(
            &fixture.set_predicate(PredicateOperator::In, vec![
                Datum::decimal_from_str(prev)?,
                Datum::decimal_from_str(curr)?,
                Datum::decimal_from_str(next)?,
            ]),
            Some("name IN (99.90, 100.90, 98.90)"),
        )?;

        fixture.assert_projection(
            &fixture.set_predicate(PredicateOperator::NotIn, vec![
                Datum::decimal_from_str(curr)?,
                Datum::decimal_from_str(next)?,
            ]),
            None,
        )?;

        Ok(())
    }

    #[test]
    fn test_projection_truncate_lower_bound_decimal() -> Result<()> {
        let prev = "99.00";
        let curr = "100.00";
        let next = "101.00";

        let fixture = TestProjectionFixture::new(
            Transform::Truncate(10),
            "name",
            NestedField::required(
                1,
                "value",
                Primitive(Decimal {
                    precision: 9,
                    scale: 2,
                }),
            ),
        );

        fixture.assert_projection(
            &fixture.binary_predicate(PredicateOperator::LessThan, Datum::decimal_from_str(curr)?),
            Some("name <= 99.90"),
        )?;

        fixture.assert_projection(
            &fixture.binary_predicate(
                PredicateOperator::LessThanOrEq,
                Datum::decimal_from_str(curr)?,
            ),
            Some("name <= 100.00"),
        )?;

        fixture.assert_projection(
            &fixture.binary_predicate(
                PredicateOperator::GreaterThanOrEq,
                Datum::decimal_from_str(curr)?,
            ),
            Some("name >= 100.00"),
        )?;

        fixture.assert_projection(
            &fixture.binary_predicate(PredicateOperator::Eq, Datum::decimal_from_str(curr)?),
            Some("name = 100.00"),
        )?;

        fixture.assert_projection(
            &fixture.binary_predicate(PredicateOperator::NotEq, Datum::decimal_from_str(curr)?),
            None,
        )?;

        fixture.assert_projection(
            &fixture.set_predicate(PredicateOperator::In, vec![
                Datum::decimal_from_str(prev)?,
                Datum::decimal_from_str(curr)?,
                Datum::decimal_from_str(next)?,
            ]),
            Some("name IN (99.00, 100.00, 101.00)"),
        )?;

        fixture.assert_projection(
            &fixture.set_predicate(PredicateOperator::NotIn, vec![
                Datum::decimal_from_str(curr)?,
                Datum::decimal_from_str(next)?,
            ]),
            None,
        )?;

        Ok(())
    }

    #[test]
    fn test_projection_truncate_upper_bound_long() -> Result<()> {
        let value = 99i64;

        let fixture = TestProjectionFixture::new(
            Transform::Truncate(10),
            "name",
            NestedField::required(1, "value", Primitive(Long)),
        );

        fixture.assert_projection(
            &fixture.binary_predicate(PredicateOperator::LessThan, Datum::long(value)),
            Some("(name <= 90) OR (name = 9223372036854775806)"),
        )?;

        fixture.assert_projection(
            &fixture.binary_predicate(PredicateOperator::LessThanOrEq, Datum::long(value)),
            Some("(name <= 90) OR (name = 9223372036854775806)"),
        )?;

        fixture.assert_projection(
            &fixture.binary_predicate(PredicateOperator::GreaterThanOrEq, Datum::long(value)),
            Some("name >= 90"),
        )?;

        fixture.assert_projection(
            &fixture.binary_predicate(PredicateOperator::Eq, Datum::long(value)),
            Some("name = 90"),
        )?;

        fixture.assert_projection(
            &fixture.binary_predicate(PredicateOperator::NotEq, Datum::long(value)),
            None,
        )?;

        fixture.assert_projection(
            &fixture.set_predicate(PredicateOperator::In, vec![
                Datum::long(value - 1),
                Datum::long(value),
                Datum::long(value + 1),
            ]),
            Some("name IN (100, 90)"),
        )?;

        fixture.assert_projection(
            &fixture.set_predicate(PredicateOperator::NotIn, vec![
                Datum::long(value),
                Datum::long(value + 1),
            ]),
            None,
        )?;

        Ok(())
    }

    #[test]
    fn test_projection_truncate_lower_bound_long() -> Result<()> {
        let value = 100i64;

        let fixture = TestProjectionFixture::new(
            Transform::Truncate(10),
            "name",
            NestedField::required(1, "value", Primitive(Long)),
        );

        fixture.assert_projection(
            &fixture.binary_predicate(PredicateOperator::LessThan, Datum::long(value)),
            Some("(name <= 90) OR (name = 9223372036854775806)"),
        )?;

        fixture.assert_projection(
            &fixture.binary_predicate(PredicateOperator::LessThanOrEq, Datum::long(value)),
            Some("(name <= 100) OR (name = 9223372036854775806)"),
        )?;

        fixture.assert_projection(
            &fixture.binary_predicate(PredicateOperator::GreaterThanOrEq, Datum::long(value)),
            Some("name >= 100"),
        )?;

        fixture.assert_projection(
            &fixture.binary_predicate(PredicateOperator::Eq, Datum::long(value)),
            Some("name = 100"),
        )?;

        fixture.assert_projection(
            &fixture.binary_predicate(PredicateOperator::NotEq, Datum::long(value)),
            None,
        )?;

        fixture.assert_projection(
            &fixture.set_predicate(PredicateOperator::In, vec![
                Datum::long(value - 1),
                Datum::long(value),
                Datum::long(value + 1),
            ]),
            Some("name IN (100, 90)"),
        )?;

        fixture.assert_projection(
            &fixture.set_predicate(PredicateOperator::NotIn, vec![
                Datum::long(value),
                Datum::long(value + 1),
            ]),
            None,
        )?;

        Ok(())
    }

    #[test]
    fn test_projection_truncate_upper_bound_integer() -> Result<()> {
        let value = 99;

        let fixture = TestProjectionFixture::new(
            Transform::Truncate(10),
            "name",
            NestedField::required(1, "value", Primitive(Int)),
        );

        fixture.assert_projection(
            &fixture.binary_predicate(PredicateOperator::LessThan, Datum::int(value)),
            Some("(name <= 90) OR (name = 2147483646)"),
        )?;

        fixture.assert_projection(
            &fixture.binary_predicate(PredicateOperator::LessThanOrEq, Datum::int(value)),
            Some("(name <= 90) OR (name = 2147483646)"),
        )?;

        fixture.assert_projection(
            &fixture.binary_predicate(PredicateOperator::GreaterThanOrEq, Datum::int(value)),
            Some("name >= 90"),
        )?;

        fixture.assert_projection(
            &fixture.binary_predicate(PredicateOperator::Eq, Datum::int(value)),
            Some("name = 90"),
        )?;

        fixture.assert_projection(
            &fixture.binary_predicate(PredicateOperator::NotEq, Datum::int(value)),
            None,
        )?;

        fixture.assert_projection(
            &fixture.set_predicate(PredicateOperator::In, vec![
                Datum::int(value - 1),
                Datum::int(value),
                Datum::int(value + 1),
            ]),
            Some("name IN (100, 90)"),
        )?;

        fixture.assert_projection(
            &fixture.set_predicate(PredicateOperator::NotIn, vec![
                Datum::int(value),
                Datum::int(value + 1),
            ]),
            None,
        )?;

        Ok(())
    }

    #[test]
    fn test_projection_truncate_lower_bound_integer() -> Result<()> {
        let value = 100;

        let fixture = TestProjectionFixture::new(
            Transform::Truncate(10),
            "name",
            NestedField::required(1, "value", Primitive(Int)),
        );

        fixture.assert_projection(
            &fixture.binary_predicate(PredicateOperator::LessThan, Datum::int(value)),
            Some("(name <= 90) OR (name = 2147483646)"),
        )?;

        fixture.assert_projection(
            &fixture.binary_predicate(PredicateOperator::LessThanOrEq, Datum::int(value)),
            Some("(name <= 100) OR (name = 2147483646)"),
        )?;

        fixture.assert_projection(
            &fixture.binary_predicate(PredicateOperator::GreaterThanOrEq, Datum::int(value)),
            Some("name >= 100"),
        )?;

        fixture.assert_projection(
            &fixture.binary_predicate(PredicateOperator::Eq, Datum::int(value)),
            Some("name = 100"),
        )?;

        fixture.assert_projection(
            &fixture.binary_predicate(PredicateOperator::NotEq, Datum::int(value)),
            None,
        )?;

        fixture.assert_projection(
            &fixture.set_predicate(PredicateOperator::In, vec![
                Datum::int(value - 1),
                Datum::int(value),
                Datum::int(value + 1),
            ]),
            Some("name IN (100, 90)"),
        )?;

        fixture.assert_projection(
            &fixture.set_predicate(PredicateOperator::NotIn, vec![
                Datum::int(value),
                Datum::int(value + 1),
            ]),
            None,
        )?;

        Ok(())
    }

    #[test]
    fn test_projection_truncate_integer_large_width() -> Result<()> {
        let fixture = TestProjectionFixture::new(
            Transform::Truncate(2_000_000_000),
            "name",
            NestedField::required(1, "value", Primitive(Int)),
        );

        fixture.assert_projection(
            &fixture.binary_predicate(PredicateOperator::Eq, Datum::int(1_500_000_000)),
            Some("name = 0"),
        )?;

        Ok(())
    }

    /// Evaluates a projection against one partition value.
    fn matches_partition(predicate: &Predicate, partition: &Datum) -> bool {
        match predicate {
            Predicate::And(expr) => {
                let [left, right] = expr.inputs();
                matches_partition(left, partition) && matches_partition(right, partition)
            }
            Predicate::Or(expr) => {
                let [left, right] = expr.inputs();
                matches_partition(left, partition) || matches_partition(right, partition)
            }
            Predicate::Binary(expr) => matches_value(expr.op(), partition, expr.literal()),
            _ => unreachable!("unexpected projection {predicate}"),
        }
    }

    fn matches_value(op: PredicateOperator, value: &Datum, literal: &Datum) -> bool {
        match op {
            PredicateOperator::LessThan => value < literal,
            PredicateOperator::LessThanOrEq => value <= literal,
            PredicateOperator::GreaterThan => value > literal,
            PredicateOperator::GreaterThanOrEq => value >= literal,
            PredicateOperator::Eq => value == literal,
            PredicateOperator::NotEq => value != literal,
            _ => unreachable!("unexpected operator {op}"),
        }
    }

    fn assert_projections_near_type_bounds(
        primitive_type: PrimitiveType,
        values: &[Datum],
        literals: &[Datum],
    ) -> Result<()> {
        // 2^31 and 2^63 are multiples of 8, so nothing wraps for that width.
        for width in [7, 8, 10] {
            let transform = Transform::Truncate(width);
            let func = create_transform_function(&transform)?;
            let fixture = TestProjectionFixture::new(
                transform,
                "name",
                NestedField::required(1, "value", Primitive(primitive_type.clone())),
            );
            for op in [
                PredicateOperator::LessThan,
                PredicateOperator::LessThanOrEq,
                PredicateOperator::GreaterThan,
                PredicateOperator::GreaterThanOrEq,
                PredicateOperator::Eq,
                PredicateOperator::NotEq,
            ] {
                for literal in literals {
                    let predicate = fixture.binary_predicate(op, literal.clone());
                    let inclusive = transform.project("name", &predicate)?;
                    let strict = transform.strict_project("name", &predicate)?;
                    for value in values {
                        let partition = func.transform_literal_result(value)?;
                        let row_matches = matches_value(op, value, literal);
                        assert!(
                            !row_matches
                                || inclusive
                                    .as_ref()
                                    .is_none_or(|p| matches_partition(p, &partition)),
                            "{transform}: {value} {op} {literal}, but {inclusive:?} prunes it"
                        );
                        assert!(
                            row_matches
                                || !strict
                                    .as_ref()
                                    .is_some_and(|p| matches_partition(p, &partition)),
                            "{transform}: not {value} {op} {literal}, but {strict:?} accepts it"
                        );
                    }
                }
            }
        }
        Ok(())
    }

    #[test]
    fn test_projection_truncate_integer_near_type_bounds() -> Result<()> {
        let values = (0..25)
            .flat_map(|i| [i32::MIN + i, i - 12, i32::MAX - i])
            .map(Datum::int)
            .collect::<Vec<_>>();
        // The projections shift the literal by one, which the type's bounds don't allow.
        let literals = (1..25)
            .flat_map(|i| [i32::MIN + i, i - 12, i32::MAX - i])
            .map(Datum::int)
            .collect::<Vec<_>>();
        assert_projections_near_type_bounds(Int, &values, &literals)
    }

    #[test]
    fn test_projection_truncate_long_near_type_bounds() -> Result<()> {
        let values = (0..25)
            .flat_map(|i| [i64::MIN + i, i - 12, i64::MAX - i])
            .map(Datum::long)
            .collect::<Vec<_>>();
        let literals = (1..25)
            .flat_map(|i| [i64::MIN + i, i - 12, i64::MAX - i])
            .map(Datum::long)
            .collect::<Vec<_>>();
        assert_projections_near_type_bounds(Long, &values, &literals)
    }

    #[test]
    fn test_projection_truncate_integer_wrapped_literal() -> Result<()> {
        let fixture = TestProjectionFixture::new(
            Transform::Truncate(10),
            "name",
            NestedField::required(1, "value", Primitive(Int)),
        );
        let literal = Datum::int(i32::MIN + 1);

        fixture.assert_projection(
            &fixture.binary_predicate(PredicateOperator::GreaterThanOrEq, literal.clone()),
            None,
        )?;

        fixture.assert_projection(
            &fixture.binary_predicate(PredicateOperator::LessThanOrEq, literal),
            Some("name = 2147483646"),
        )?;

        Ok(())
    }

    // Test case ref from: https://iceberg.apache.org/spec/#truncate-transform-details
    #[test]
    fn test_truncate_simple() {
        // test truncate int
        let input = Arc::new(Int32Array::from(vec![1, -1]));
        let res = super::Truncate::new(10).transform(input).unwrap();
        assert_eq!(
            res.as_any().downcast_ref::<Int32Array>().unwrap().value(0),
            0
        );
        assert_eq!(
            res.as_any().downcast_ref::<Int32Array>().unwrap().value(1),
            -10
        );

        // test truncate long
        let input = Arc::new(Int64Array::from(vec![1, -1]));
        let res = super::Truncate::new(10).transform(input).unwrap();
        assert_eq!(
            res.as_any().downcast_ref::<Int64Array>().unwrap().value(0),
            0
        );
        assert_eq!(
            res.as_any().downcast_ref::<Int64Array>().unwrap().value(1),
            -10
        );

        // test decimal
        let mut builder = PrimitiveBuilder::<Decimal128Type>::new()
            .with_precision_and_scale(20, 2)
            .unwrap();
        builder.append_value(1065);
        let input = Arc::new(builder.finish());
        let res = super::Truncate::new(50).transform(input).unwrap();
        assert_eq!(
            res.as_any()
                .downcast_ref::<Decimal128Array>()
                .unwrap()
                .value(0),
            1050
        );

        // test string
        let input = Arc::new(arrow_array::StringArray::from(vec!["iceberg"]));
        let res = super::Truncate::new(3).transform(input).unwrap();
        assert_eq!(
            res.as_any()
                .downcast_ref::<arrow_array::StringArray>()
                .unwrap()
                .value(0),
            "ice"
        );

        // test large string
        let input = Arc::new(arrow_array::LargeStringArray::from(vec!["iceberg"]));
        let res = super::Truncate::new(3).transform(input).unwrap();
        assert_eq!(
            res.as_any()
                .downcast_ref::<arrow_array::LargeStringArray>()
                .unwrap()
                .value(0),
            "ice"
        );

        // test binary
        let input = Arc::new(arrow_array::BinaryArray::from_vec(vec![b"iceberg"]));
        let res = super::Truncate::new(3).transform(input).unwrap();
        assert_eq!(
            res.as_any()
                .downcast_ref::<arrow_array::BinaryArray>()
                .unwrap()
                .value(0),
            b"ice"
        );
    }

    #[test]
    fn test_truncate_long_min_matches_java() {
        // Expected values computed with Iceberg Java's `TruncateUtil.truncateLong`
        // (iceberg 1.11.0, JDK 17).
        for (width, value, expected) in [
            (1000, i64::MIN, 9_223_372_036_854_775_616), // i64::MAX - 191: rem_euclid is 192
            // i64::MAX - 2_147_483_644: rem_euclid is 2_147_483_645
            (i32::MAX as u32, i64::MIN, 9_223_372_034_707_292_163),
        ] {
            let truncate = super::Truncate::new(width);
            let input = Arc::new(Int64Array::from(vec![Some(value), None]));
            let result = truncate.transform(input).unwrap();
            let expected_array = Int64Array::from(vec![Some(expected), None]);
            assert_eq!(
                result.as_any().downcast_ref::<Int64Array>(),
                Some(&expected_array),
                "width: {width}, value: {value}"
            );
            assert_eq!(
                truncate.transform_literal(&Datum::long(value)).unwrap(),
                Some(Datum::long(expected)),
                "width: {width}, value: {value}"
            );
        }
    }

    #[test]
    fn test_string_truncate() {
        let test1 = "イロハニホヘト";
        let test1_2_expected = "イロ";
        assert_eq!(super::Truncate::truncate_str(test1, 2), test1_2_expected);

        let test1_3_expected = "イロハ";
        assert_eq!(super::Truncate::truncate_str(test1, 3), test1_3_expected);

        let test2 = "щщаεはчωいにπάほхεろへσκζ";
        let test2_7_expected = "щщаεはчω";
        assert_eq!(super::Truncate::truncate_str(test2, 7), test2_7_expected);

        let test3 = "\u{FFFF}\u{FFFF}";
        assert_eq!(super::Truncate::truncate_str(test3, 2), test3);

        let test4 = "\u{10000}\u{10000}";
        let test4_1_expected = "\u{10000}";
        assert_eq!(super::Truncate::truncate_str(test4, 1), test4_1_expected);
    }

    #[test]
    fn test_literal_spec_examples() -> Result<()> {
        // https://iceberg.apache.org/spec/#truncate-transform-details
        let cases = [
            (10, Datum::int(1), Datum::int(0)),
            (10, Datum::int(-1), Datum::int(-10)),
            (10, Datum::long(1), Datum::long(0)),
            (10, Datum::long(-1), Datum::long(-10)),
            (
                50,
                Datum::decimal_from_str("10.65")?,
                Datum::decimal_from_str("10.50")?,
            ),
            (3, Datum::string("iceberg"), Datum::string("ice")),
            (
                3,
                Datum::binary(vec![0x01, 0x02, 0x03, 0x04, 0x05]),
                Datum::binary(vec![0x01, 0x02, 0x03]),
            ),
        ];

        for (width, input, expected) in cases {
            let result = super::Truncate::new(width).transform_literal(&input)?;
            assert_eq!(result, Some(expected), "width: {width}, input: {input:?}");
        }
        Ok(())
    }

    #[test]
    fn test_literal_int() {
        let input = Datum::int(1);
        let res = super::Truncate::new(10)
            .transform_literal(&input)
            .unwrap()
            .unwrap();
        assert_eq!(res, Datum::int(0),);

        let input = Datum::int(-1);
        let res = super::Truncate::new(10)
            .transform_literal(&input)
            .unwrap()
            .unwrap();
        assert_eq!(res, Datum::int(-10),);
    }

    #[test]
    fn test_truncate_int_large_width() {
        // Expected values follow the spec: `v - (v % W)` with a non-negative remainder.
        // Below `i32::MIN` the spec is silent, and the result wraps as Java's `TruncateUtil` does.
        for (width, value, expected) in [
            (2_000_000_000, 1_500_000_000, 0),
            (i32::MAX as u32, i32::MAX - 1, 0),
            (1000, i32::MIN, 2_147_483_296), // i32::MAX - 351: rem_euclid is 352
            // Smallest width where `(v % w) + w` can overflow i32.
            (1_073_741_825, 1_073_741_824, 0),
            (i32::MAX as u32, 1, 0),
        ] {
            let truncate = super::Truncate::new(width);
            let input = Arc::new(Int32Array::from(vec![Some(value), None]));
            let result = truncate.transform(input).unwrap();
            let expected_array = Int32Array::from(vec![Some(expected), None]);
            assert_eq!(
                result.as_any().downcast_ref::<Int32Array>(),
                Some(&expected_array),
                "width: {width}, value: {value}"
            );
            assert_eq!(
                truncate.transform_literal(&Datum::int(value)).unwrap(),
                Some(Datum::int(expected)),
                "width: {width}, value: {value}"
            );
        }
    }

    #[test]
    fn test_literal_long() {
        let input = Datum::long(1);
        let res = super::Truncate::new(10)
            .transform_literal(&input)
            .unwrap()
            .unwrap();
        assert_eq!(res, Datum::long(0),);

        let input = Datum::long(-1);
        let res = super::Truncate::new(10)
            .transform_literal(&input)
            .unwrap()
            .unwrap();
        assert_eq!(res, Datum::long(-10),);
    }

    #[test]
    fn test_decimal_literal() {
        for (precision, scale, value, expected) in [
            (9, 0, 1065, 1050),
            (9, 2, 1065, 1050),
            (9, 2, -1065, -1100),
            (9, 2, 1050, 1050),
            (9, 2, 0, 0),
            (9, 5, 1065, 1050),
            (38, 2, 1065, 1050),
        ] {
            let data_type = Decimal { precision, scale };
            let input = Datum::new(data_type.clone(), PrimitiveLiteral::Int128(value));
            let res = super::Truncate::new(50)
                .transform_literal(&input)
                .unwrap()
                .unwrap();
            assert_eq!(
                res,
                Datum::new(data_type, PrimitiveLiteral::Int128(expected)),
                "input: {input:?}"
            );
        }
    }

    #[test]
    fn test_truncate_decimal_i128_min_does_not_panic() {
        // `i128::MIN` is outside the range of a 38-digit Iceberg decimal, and Java's
        // `TruncateUtil.truncateDecimal` works on `BigInteger`, so there is no wrapping
        // result to match.
        assert_eq!(
            super::Truncate::truncate_decimal_i128(i128::MIN, 1000),
            170_141_183_460_469_231_731_687_303_715_884_105_456, // i128::MAX - 271
        );
    }

    #[test]
    fn test_binary_literal() {
        for (value, width, expected) in [
            (vec![0x00, 0xff, 0x80, 0x01], 2, vec![0x00, 0xff]),
            (vec![0x00, 0xff], 2, vec![0x00, 0xff]),
            (vec![0x00, 0xff], 4, vec![0x00, 0xff]),
            (vec![], 2, vec![]),
        ] {
            let input = Datum::binary(value);
            let res = super::Truncate::new(width)
                .transform_literal(&input)
                .unwrap()
                .unwrap();
            assert_eq!(res, Datum::binary(expected));
        }
    }

    #[test]
    fn test_fixed_literal_is_unsupported() {
        let error = super::Truncate::new(2)
            .transform_literal(&Datum::fixed(vec![0x00, 0xff, 0x80]))
            .unwrap_err();
        assert_eq!(error.kind(), crate::ErrorKind::FeatureUnsupported);
    }

    #[test]
    fn test_string_literal() {
        let input = Datum::string("iceberg".to_string());
        let res = super::Truncate::new(3)
            .transform_literal(&input)
            .unwrap()
            .unwrap();
        assert_eq!(res, Datum::string("ice".to_string()),);
    }
}
