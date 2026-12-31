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

//! Tests for Iceberg value types

use std::collections::HashSet;

use apache_avro::to_value;
use apache_avro::types::Value;
use ordered_float::OrderedFloat;
use serde_bytes::ByteBuf;
use serde_json::Value as JsonValue;
use uuid::Uuid;

use super::decimal_utils::{decimal_from_i128_with_scale, decimal_new};
use crate::ErrorKind;
use crate::avro::schema_to_avro_schema;
use crate::spec::Schema;
use crate::spec::Type::Primitive;
use crate::spec::datatypes::{
    ListType, MapType, NestedField, PrimitiveType, StructType, Type, VariantType,
};
use crate::spec::values::datum::{INT_MAX, INT_MIN, LONG_MAX, LONG_MIN};
use crate::spec::values::{Datum, Decimal, Literal, Map, PrimitiveLiteral, RawLiteral, Struct};

fn check_json_serde(json: &str, expected_literal: Literal, expected_type: &Type) {
    let raw_json_value = serde_json::from_str::<JsonValue>(json).unwrap();
    let desered_literal = Literal::try_from_json(raw_json_value.clone(), expected_type).unwrap();
    assert_eq!(desered_literal, Some(expected_literal.clone()));

    let expected_json_value: JsonValue = expected_literal.try_into_json(expected_type).unwrap();
    let sered_json = serde_json::to_string(&expected_json_value).unwrap();
    let parsed_json_value = serde_json::from_str::<JsonValue>(&sered_json).unwrap();

    assert_eq!(parsed_json_value, raw_json_value);
}

fn check_raw_literal_json_serde(expected_literal: Literal, expected_type: &Type) {
    let raw_literal = RawLiteral::try_from(expected_literal.clone(), expected_type).unwrap();
    let serialized = serde_json::to_string(&raw_literal).unwrap();
    let deserialized: RawLiteral = serde_json::from_str(&serialized).unwrap();

    assert_eq!(
        deserialized.try_into(expected_type).unwrap(),
        Some(expected_literal)
    );
}

fn check_avro_bytes_serde(input: Vec<u8>, expected_datum: Datum, expected_type: &PrimitiveType) {
    let raw_schema = r#""bytes""#;
    let schema = apache_avro::Schema::parse_str(raw_schema).unwrap();

    let bytes = ByteBuf::from(input);
    let datum = Datum::try_from_bytes(&bytes, expected_type.clone()).unwrap();
    assert_eq!(datum, expected_datum);

    let mut writer = apache_avro::Writer::new(&schema, Vec::new()).unwrap();
    writer.append_ser(datum.to_bytes().unwrap()).unwrap();
    let encoded = writer.into_inner().unwrap();
    let reader = apache_avro::Reader::builder(&*encoded)
        .reader_schema(&schema)
        .build()
        .unwrap();

    for record in reader {
        let result = apache_avro::from_value::<ByteBuf>(&record.unwrap()).unwrap();
        let desered_datum = Datum::try_from_bytes(&result, expected_type.clone()).unwrap();
        assert_eq!(desered_datum, expected_datum);
    }
}

fn check_convert_with_avro(expected_literal: Literal, expected_type: &Type) {
    let fields = vec![NestedField::required(1, "col", expected_type.clone()).into()];
    let schema = Schema::builder()
        .with_fields(fields.clone())
        .build()
        .unwrap();
    let avro_schema = schema_to_avro_schema("test", &schema).unwrap();
    let struct_type = Type::Struct(StructType::new(fields));
    let struct_literal = Literal::Struct(Struct::from_iter(vec![Some(expected_literal.clone())]));

    let mut writer = apache_avro::Writer::new(&avro_schema, Vec::new()).unwrap();
    let raw_literal = RawLiteral::try_from(struct_literal.clone(), &struct_type).unwrap();
    writer.append_ser(raw_literal).unwrap();
    let encoded = writer.into_inner().unwrap();

    let reader = apache_avro::Reader::new(&*encoded).unwrap();
    for maybe_record in reader {
        let record = maybe_record.unwrap();
        let result = apache_avro::from_value::<RawLiteral>(&record).unwrap();
        let desered_literal = result.try_into(&struct_type).unwrap().unwrap();
        assert_eq!(desered_literal, struct_literal);
    }
}

fn check_serialize_avro(literal: Literal, ty: &Type, expect_value: Value) {
    let expect_value = Value::Record(vec![("col".to_string(), expect_value)]);

    let fields = vec![NestedField::required(1, "col", ty.clone()).into()];
    let schema = Schema::builder()
        .with_fields(fields.clone())
        .build()
        .unwrap();
    let avro_schema = schema_to_avro_schema("test", &schema).unwrap();
    let struct_type = Type::Struct(StructType::new(fields));
    let struct_literal = Literal::Struct(Struct::from_iter(vec![Some(literal.clone())]));
    let mut writer = apache_avro::Writer::new(&avro_schema, Vec::new()).unwrap();
    let raw_literal = RawLiteral::try_from(struct_literal.clone(), &struct_type).unwrap();
    let value = to_value(raw_literal)
        .unwrap()
        .resolve(&avro_schema)
        .unwrap();
    writer.append_value_ref(&value).unwrap();
    let encoded = writer.into_inner().unwrap();

    let reader = apache_avro::Reader::new(&*encoded).unwrap();
    for record in reader {
        assert_eq!(record.unwrap(), expect_value);
    }
}

#[test]
fn json_boolean() {
    let record = r#"true"#;

    check_json_serde(
        record,
        Literal::Primitive(PrimitiveLiteral::Boolean(true)),
        &Primitive(PrimitiveType::Boolean),
    );
}

#[test]
fn json_int() {
    let record = r#"32"#;

    check_json_serde(
        record,
        Literal::Primitive(PrimitiveLiteral::Int(32)),
        &Primitive(PrimitiveType::Int),
    );
}

#[test]
fn json_long() {
    let record = r#"32"#;

    check_json_serde(
        record,
        Literal::Primitive(PrimitiveLiteral::Long(32)),
        &Primitive(PrimitiveType::Long),
    );
}

#[test]
fn json_float() {
    let record = r#"1.0"#;

    check_json_serde(
        record,
        Literal::Primitive(PrimitiveLiteral::Float(OrderedFloat(1.0))),
        &Primitive(PrimitiveType::Float),
    );
}

#[test]
fn json_double() {
    let record = r#"1.0"#;

    check_json_serde(
        record,
        Literal::Primitive(PrimitiveLiteral::Double(OrderedFloat(1.0))),
        &Primitive(PrimitiveType::Double),
    );
}

const FLOAT_VALUES: [f32; 6] = [
    100.1,
    123.456,
    -123.456,
    f32::MAX,
    f32::MIN,
    f32::from_bits(1),
];

#[test]
fn raw_literal_json_number_to_float() {
    for value in FLOAT_VALUES {
        let raw: RawLiteral = serde_json::from_str(&format!("{value:e}")).unwrap();

        assert_eq!(
            raw.try_into(&Primitive(PrimitiveType::Float)).unwrap(),
            Some(Literal::float(value))
        );
    }
}

#[test]
fn raw_literal_avro_double_to_float() {
    for value in FLOAT_VALUES {
        for double in [f64::from(value), format!("{value:e}").parse().unwrap()] {
            let raw: RawLiteral = apache_avro::from_value(&Value::Double(double)).unwrap();

            assert_eq!(
                raw.try_into(&Primitive(PrimitiveType::Float)).unwrap(),
                Some(Literal::float(value))
            );
        }
    }
}

#[test]
fn raw_literal_double_without_exact_float_narrows_to_nearest() {
    for (double, expected) in [(16777217.0_f64, 16777216.0_f32), (1.0000000001, 1.0)] {
        let raw: RawLiteral = serde_json::from_str(&format!("{double:?}")).unwrap();

        assert_eq!(
            raw.try_into(&Primitive(PrimitiveType::Float)).unwrap(),
            Some(Literal::float(expected))
        );
    }
}

#[test]
fn raw_literal_avro_non_finite_and_negative_zero_double_to_float() {
    for (double, expected) in [
        (f64::NAN, f32::NAN),
        (f64::INFINITY, f32::INFINITY),
        (f64::NEG_INFINITY, f32::NEG_INFINITY),
        (-0.0, -0.0_f32),
    ] {
        let raw: RawLiteral = apache_avro::from_value(&Value::Double(double)).unwrap();
        let value = match raw.try_into(&Primitive(PrimitiveType::Float)).unwrap() {
            Some(Literal::Primitive(PrimitiveLiteral::Float(value))) => value.0,
            _ => panic!("unexpected literal type"),
        };

        if expected.is_nan() {
            assert!(value.is_nan());
        } else {
            assert_eq!(value.to_bits(), expected.to_bits());
        }
    }
}

#[test]
fn json_date() {
    let record = r#""2017-11-16""#;

    check_json_serde(
        record,
        Literal::Primitive(PrimitiveLiteral::Int(17486)),
        &Primitive(PrimitiveType::Date),
    );
}

#[test]
fn json_time() {
    let record = r#""22:31:08.123456""#;

    check_json_serde(
        record,
        Literal::Primitive(PrimitiveLiteral::Long(81068123456)),
        &Primitive(PrimitiveType::Time),
    );
}

#[test]
fn json_timestamp() {
    let record = r#""2017-11-16T22:31:08.123456""#;

    check_json_serde(
        record,
        Literal::Primitive(PrimitiveLiteral::Long(1510871468123456)),
        &Primitive(PrimitiveType::Timestamp),
    );
}

#[test]
fn json_timestamptz() {
    let record = r#""2017-11-16T22:31:08.123456+00:00""#;

    check_json_serde(
        record,
        Literal::Primitive(PrimitiveLiteral::Long(1510871468123456)),
        &Primitive(PrimitiveType::Timestamptz),
    );
}

/// Expected strings are what iceberg-java 1.10.0 `SingleValueParser` writes for
/// the same values.
#[test]
fn json_date_outside_chrono_range() {
    for (days, json) in [
        // The first and last days chrono can represent, and one past each.
        (95_026_236, r#""+262142-12-31""#),
        (95_026_237, r#""+262143-01-01""#),
        (-96_465_292, r#""-262143-01-01""#),
        (-96_465_293, r#""-262144-12-31""#),
        (106_751_991, r#""+294247-01-10""#),
        (i32::MAX, r#""+5881580-07-11""#),
        (i32::MIN, r#""-5877641-06-23""#),
    ] {
        check_json_serde(json, Literal::date(days), &Primitive(PrimitiveType::Date));
    }
}

/// Expected strings are what iceberg-java 1.10.0 `SingleValueParser` writes for
/// the same values, plus `+00:00` for `timestamptz`.
#[test]
fn json_timestamp_outside_chrono_range() {
    for (micros, json) in [
        // The first and last microseconds chrono can represent, and one past each.
        (8_210_266_876_799_999_999, "+262142-12-31T23:59:59.999999"),
        (8_210_266_876_800_000_000, "+262143-01-01T00:00:00"),
        (-8_334_601_228_800_000_000, "-262143-01-01T00:00:00"),
        (-8_334_601_228_800_000_001, "-262144-12-31T23:59:59.999999"),
        (i64::MAX, "+294247-01-10T04:00:54.775807"),
        (i64::MIN, "-290308-12-21T19:59:05.224192"),
    ] {
        check_json_serde(
            &format!(r#""{json}""#),
            Literal::timestamp(micros),
            &Primitive(PrimitiveType::Timestamp),
        );
        check_json_serde(
            &format!(r#""{json}+00:00""#),
            Literal::timestamptz(micros),
            &Primitive(PrimitiveType::Timestamptz),
        );
    }
}

#[test]
fn json_temporal_outside_value_range_is_an_error() {
    for (json, primitive) in [
        // One day past `i32::MAX`, and one before `i32::MIN`.
        ("+5881580-07-12", PrimitiveType::Date),
        ("-5877641-06-22", PrimitiveType::Date),
        ("+294247-02-30", PrimitiveType::Date),
        ("+294247-1-10", PrimitiveType::Date),
        ("+294247-01-+1", PrimitiveType::Date),
        ("+9223372036854775807-01-01", PrimitiveType::Date),
        // One microsecond past `i64::MAX`, and one before `i64::MIN`.
        ("+294247-01-10T04:00:54.775808", PrimitiveType::Timestamp),
        ("-290308-12-21T19:59:05.224191", PrimitiveType::Timestamp),
        ("+294247-01-10 04:00:54", PrimitiveType::Timestamp),
        (
            "+294247-01-10T04:00:54.775808+00:00",
            PrimitiveType::Timestamptz,
        ),
        ("+294247-01-10T04:00:54.775807", PrimitiveType::Timestamptz),
        (
            "+294247-01-10T04:00:54.775807+01:00",
            PrimitiveType::Timestamptz,
        ),
    ] {
        let err =
            Literal::try_from_json(JsonValue::String(json.to_string()), &Primitive(primitive))
                .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::DataInvalid, "{json}");
    }
}

#[test]
fn json_temporal_parse_error_names_type_and_range() {
    for (json, primitive, expected) in [
        ("+5881580-07-12", PrimitiveType::Date, "i32 days"),
        (
            "+294247-01-10T04:00:54.775808",
            PrimitiveType::Timestamp,
            "i64 microseconds",
        ),
        (
            "+294247-01-10T04:00:54.775808+00:00",
            PrimitiveType::Timestamptz,
            "i64 microseconds",
        ),
        (
            "2017-11-16T22:31:08+00:00",
            PrimitiveType::Timestamp,
            "without a zone offset",
        ),
    ] {
        let err = Literal::try_from_json(
            JsonValue::String(json.to_string()),
            &Primitive(primitive.clone()),
        )
        .unwrap_err();
        let message = err.message();
        assert!(message.contains(json), "{message}");
        assert!(message.contains(&format!("as {primitive}:")), "{message}");
        assert!(message.contains(expected), "{message}");
    }
}

/// Like iceberg-java 1.10.0, a year past 9999 needs a sign.
#[test]
fn json_temporal_unsigned_five_digit_year_is_an_error() {
    for (json, primitive) in [
        ("12345-01-01", PrimitiveType::Date),
        ("12345-01-01T00:00:00", PrimitiveType::Timestamp),
        ("12345-01-01T00:00:00+00:00", PrimitiveType::Timestamptz),
        ("294248-01-01", PrimitiveType::Date),
        ("294248-01-01T00:00:00", PrimitiveType::Timestamp),
        ("294248-01-01T00:00:00+00:00", PrimitiveType::Timestamptz),
    ] {
        let err =
            Literal::try_from_json(JsonValue::String(json.to_string()), &Primitive(primitive))
                .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::DataInvalid, "{json}");
    }
}

/// The fallback parsers read back every string the formatters write.
#[test]
fn iso_strings_round_trip() {
    use super::temporal::{date, timestamp};

    for days in (i32::MIN..=i32::MAX)
        .step_by(100_003)
        .chain([i32::MIN, -1, 0, i32::MAX])
    {
        let s = date::days_to_iso_string(days);
        assert_eq!(date::iso_string_to_days(&s), Some(days), "{s}");
    }
    for micros in
        (i64::MIN..=i64::MAX)
            .step_by(1_000_000_000_000_037)
            .chain([i64::MIN, -1, 0, i64::MAX])
    {
        let s = timestamp::microseconds_to_iso_string(micros);
        assert_eq!(
            timestamp::iso_string_to_microseconds(&s),
            Some(micros),
            "{s}"
        );
    }

    // Leap days far outside chrono's range; 400100 is a century but not a leap year.
    for s in ["+400000-02-29", "-400000-02-29"] {
        let days = date::iso_string_to_days(s).unwrap();
        assert_eq!(date::days_to_iso_string(days), s);
    }
    assert_eq!(date::iso_string_to_days("+400100-02-29"), None);
    // chrono reads short years before the fallback runs, so only a direct call
    // reaches the four-digit minimum.
    assert_eq!(date::iso_string_to_days("+123-01-01"), None);
}

/// The formatters that cover every value agree with chrono wherever chrono has
/// an answer, so JSON for values in its range is unchanged.
#[test]
fn iso_strings_match_chrono_inside_its_range() {
    use chrono::DateTime;

    use super::temporal::{date, timestamp};

    // Odd steps, to land on varied months, days and times of day.
    for days in (-96_465_292..=95_026_236)
        .step_by(10_007)
        // The last day of year -1, the first of 0, the last of 9999 and the first of 10000.
        .chain([-719_529, -719_528, 2_932_896, 2_932_897])
    {
        assert_eq!(
            date::days_to_iso_string(days),
            date::days_to_date(days).to_string()
        );
    }
    for micros in
        (-8_334_601_228_800_000_000..=8_210_266_876_799_999_999i64).step_by(1_000_000_000_000_037)
    {
        assert_eq!(
            timestamp::microseconds_to_iso_string(micros),
            DateTime::from_timestamp_micros(micros)
                .unwrap()
                .format("%Y-%m-%dT%H:%M:%S%.f")
                .to_string()
        );
    }
}

#[test]
fn json_timestamp_ns() {
    let record = r#""2017-11-16T22:31:08.123456789""#;

    check_json_serde(
        record,
        Literal::Primitive(PrimitiveLiteral::Long(1510871468123456789)),
        &Primitive(PrimitiveType::TimestampNs),
    );
}

#[test]
fn json_timestamptz_ns() {
    let record = r#""2017-11-16T22:31:08.123456789+00:00""#;

    check_json_serde(
        record,
        Literal::Primitive(PrimitiveLiteral::Long(1510871468123456789)),
        &Primitive(PrimitiveType::TimestamptzNs),
    );
}

#[test]
fn raw_literal_json_serde_nanosecond_timestamps() {
    check_raw_literal_json_serde(
        Literal::timestamp_nano(1510871468123456789),
        &Primitive(PrimitiveType::TimestampNs),
    );
    check_raw_literal_json_serde(
        Literal::timestamptz_nano(1510871468123456789),
        &Primitive(PrimitiveType::TimestamptzNs),
    );
}

#[test]
fn json_timestamptz_ns_rejects_non_utc_offset() {
    // Per the spec, timestamptz_ns single-value serialization must use offset "+00:00"; Java's
    // SingleValueParser enforces the same (DateTimeUtil.isUTCTimestamptz). A non-UTC offset is not a
    // valid encoding and must be rejected, not silently re-based to UTC.
    let record = serde_json::Value::String("2017-11-16T22:31:08.123456789+05:00".to_string());
    let result = Literal::try_from_json(record, &Primitive(PrimitiveType::TimestamptzNs));
    assert!(
        result.is_err(),
        "non-UTC offset must be rejected for timestamptz_ns, got {result:?}"
    );
}

#[test]
fn json_timestamptz_rejects_non_utc_offset() {
    // Micros-precision counterpart, mirroring Java's TestSingleValueParser.testInvalidTimestamptz:
    // the offset must be "+00:00", so a non-UTC offset is rejected.
    let record = serde_json::Value::String("2017-11-16T22:31:08.123456+05:00".to_string());
    let result = Literal::try_from_json(record, &Primitive(PrimitiveType::Timestamptz));
    assert!(
        result.is_err(),
        "non-UTC offset must be rejected for timestamptz, got {result:?}"
    );
}

#[test]
fn json_string() {
    let record = r#""iceberg""#;

    check_json_serde(
        record,
        Literal::Primitive(PrimitiveLiteral::String("iceberg".to_string())),
        &Primitive(PrimitiveType::String),
    );
}

#[test]
fn json_uuid() {
    let record = r#""f79c3e09-677c-4bbd-a479-3f349cb785e7""#;

    check_json_serde(
        record,
        Literal::Primitive(PrimitiveLiteral::UInt128(
            Uuid::parse_str("f79c3e09-677c-4bbd-a479-3f349cb785e7")
                .unwrap()
                .as_u128(),
        )),
        &Primitive(PrimitiveType::Uuid),
    );
}

#[test]
fn json_decimal() {
    let record = r#""14.20""#;

    check_json_serde(
        record,
        Literal::Primitive(PrimitiveLiteral::Int128(1420)),
        &Type::decimal(28, 2).unwrap(),
    );
}

#[test]
fn json_binary() {
    let record = r#""00010fff""#;

    check_json_serde(
        record,
        Literal::Primitive(PrimitiveLiteral::Binary(vec![0, 1, 15, 255])),
        &Primitive(PrimitiveType::Binary),
    );
}

#[test]
fn json_fixed() {
    let record = r#""00010fff""#;

    check_json_serde(
        record,
        Literal::Primitive(PrimitiveLiteral::Binary(vec![0, 1, 15, 255])),
        &Primitive(PrimitiveType::Fixed(4)),
    );
}

#[test]
fn json_unknown_only_accepts_null() {
    let unknown = Primitive(PrimitiveType::Unknown);

    assert_eq!(
        Literal::try_from_json(JsonValue::Null, &unknown).unwrap(),
        None
    );
    let error = Literal::try_from_json(serde_json::json!(1), &unknown).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::DataInvalid);
    assert!(
        error
            .message()
            .contains("Unknown type only supports null default values")
    );
}

#[test]
fn test_should_parse_json_binary_if_hex_uses_uppercase_digits() {
    let result = Literal::try_from_json(
        serde_json::json!("00010FFF"),
        &Primitive(PrimitiveType::Binary),
    )
    .unwrap();

    assert_eq!(
        result,
        Some(Literal::Primitive(PrimitiveLiteral::Binary(vec![
            0, 1, 15, 255
        ])))
    );
}

#[test]
fn test_should_reject_json_binary_if_hex_is_invalid() {
    assert!(
        Literal::try_from_json(serde_json::json!("f"), &Primitive(PrimitiveType::Binary),).is_err()
    );
    assert!(
        Literal::try_from_json(serde_json::json!("fg"), &Primitive(PrimitiveType::Binary),)
            .is_err()
    );
}

#[test]
fn test_should_reject_json_fixed_if_length_does_not_match() {
    assert!(
        Literal::try_from_json(serde_json::json!("ff"), &Primitive(PrimitiveType::Fixed(2)),)
            .is_err()
    );
    assert!(
        Literal::Primitive(PrimitiveLiteral::Binary(vec![255]))
            .try_into_json(&Primitive(PrimitiveType::Fixed(2)))
            .is_err()
    );
}

#[test]
fn json_struct() {
    let record = r#"{"1": 1, "2": "bar", "3": null}"#;

    check_json_serde(
        record,
        Literal::Struct(Struct::from_iter(vec![
            Some(Literal::Primitive(PrimitiveLiteral::Int(1))),
            Some(Literal::Primitive(PrimitiveLiteral::String(
                "bar".to_string(),
            ))),
            None,
        ])),
        &Type::Struct(StructType::new(vec![
            NestedField::required(1, "id", Primitive(PrimitiveType::Int)).into(),
            NestedField::optional(2, "name", Primitive(PrimitiveType::String)).into(),
            NestedField::optional(3, "address", Primitive(PrimitiveType::String)).into(),
        ])),
    );
}

#[test]
fn json_list() {
    let record = r#"[1, 2, 3, null]"#;

    check_json_serde(
        record,
        Literal::List(vec![
            Some(Literal::Primitive(PrimitiveLiteral::Int(1))),
            Some(Literal::Primitive(PrimitiveLiteral::Int(2))),
            Some(Literal::Primitive(PrimitiveLiteral::Int(3))),
            None,
        ]),
        &Type::List(ListType {
            element_field: NestedField::list_element(0, Primitive(PrimitiveType::Int), true).into(),
        }),
    );
}

#[test]
fn json_map() {
    let record = r#"{ "keys": ["a", "b", "c"], "values": [1, 2, null] }"#;

    check_json_serde(
        record,
        Literal::Map(Map::from([
            (
                Literal::Primitive(PrimitiveLiteral::String("a".to_string())),
                Some(Literal::Primitive(PrimitiveLiteral::Int(1))),
            ),
            (
                Literal::Primitive(PrimitiveLiteral::String("b".to_string())),
                Some(Literal::Primitive(PrimitiveLiteral::Int(2))),
            ),
            (
                Literal::Primitive(PrimitiveLiteral::String("c".to_string())),
                None,
            ),
        ])),
        &Type::Map(MapType {
            key_field: NestedField::map_key_element(0, Primitive(PrimitiveType::String)).into(),
            value_field: NestedField::map_value_element(1, Primitive(PrimitiveType::Int), true)
                .into(),
        }),
    );
}

#[test]
fn json_map_rejects_mismatched_key_value_lengths() {
    let map_type = Type::Map(MapType {
        key_field: NestedField::map_key_element(0, Primitive(PrimitiveType::String)).into(),
        value_field: NestedField::map_value_element(1, Primitive(PrimitiveType::Int), true).into(),
    });

    for record in [
        r#"{"keys":["a","b"],"values":[1]}"#,
        r#"{"keys":["a"],"values":[1,2]}"#,
    ] {
        let value = serde_json::from_str::<JsonValue>(record).unwrap();
        let error = Literal::try_from_json(value, &map_type).unwrap_err();

        assert_eq!(error.kind(), ErrorKind::DataInvalid);
        assert!(error.to_string().contains("must have the same length"));
    }
}

#[test]
fn avro_bytes_boolean() {
    let bytes = vec![1u8];

    check_avro_bytes_serde(bytes, Datum::bool(true), &PrimitiveType::Boolean);
}

#[test]
fn avro_bytes_int() {
    let bytes = vec![32u8, 0u8, 0u8, 0u8];

    check_avro_bytes_serde(bytes, Datum::int(32), &PrimitiveType::Int);
}

#[test]
fn avro_bytes_long() {
    let bytes = vec![32u8, 0u8, 0u8, 0u8, 0u8, 0u8, 0u8, 0u8];

    check_avro_bytes_serde(bytes, Datum::long(32), &PrimitiveType::Long);
}

#[test]
fn avro_bytes_long_from_int() {
    let bytes = vec![32u8, 0u8, 0u8, 0u8];

    check_avro_bytes_serde(bytes, Datum::long(32), &PrimitiveType::Long);
}

#[test]
fn avro_bytes_float() {
    let bytes = vec![0u8, 0u8, 128u8, 63u8];

    check_avro_bytes_serde(bytes, Datum::float(1.0_f32), &PrimitiveType::Float);
}

#[test]
fn avro_bytes_double() {
    let bytes = vec![0u8, 0u8, 0u8, 0u8, 0u8, 0u8, 240u8, 63u8];

    check_avro_bytes_serde(bytes, Datum::double(1.0), &PrimitiveType::Double);
}

#[test]
fn avro_bytes_double_from_float() {
    let bytes = vec![0u8, 0u8, 128u8, 63u8];

    check_avro_bytes_serde(bytes, Datum::double(1.0), &PrimitiveType::Double);
}

#[test]
fn avro_bytes_string() {
    let bytes = vec![105u8, 99u8, 101u8, 98u8, 101u8, 114u8, 103u8];

    check_avro_bytes_serde(bytes, Datum::string("iceberg"), &PrimitiveType::String);
}

#[test]
fn avro_bytes_geometry() {
    let bytes = vec![1u8, 2u8, 3u8, 4u8];
    let ty = PrimitiveType::Geometry(Default::default());
    check_avro_bytes_serde(
        bytes.clone(),
        Datum::new(ty.clone(), PrimitiveLiteral::Binary(bytes)),
        &ty,
    );
}

#[test]
fn geospatial_wkt_json_is_not_yet_supported() {
    for primitive_type in [
        PrimitiveType::Geometry(Default::default()),
        PrimitiveType::Geography(Default::default()),
    ] {
        let err = Literal::try_from_json(
            serde_json::json!("POINT (1 2)"),
            &Primitive(primitive_type.clone()),
        )
        .unwrap_err();

        assert_eq!(err.kind(), ErrorKind::FeatureUnsupported, "{err}");
        assert_eq!(
            err.message(),
            "WKT deserialization for geospatial types is not yet supported"
        );

        let err = Literal::Primitive(PrimitiveLiteral::Binary(vec![1, 2, 3]))
            .try_into_json(&Primitive(primitive_type))
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::FeatureUnsupported, "{err}");
        assert_eq!(
            err.message(),
            "WKT serialization for geospatial types is not yet supported"
        );
    }
}

#[test]
fn geospatial_datums_are_not_orderable() {
    let geometry_type = PrimitiveType::Geometry(Default::default());
    let geography_type = PrimitiveType::Geography(Default::default());
    let geometry = Datum::new(
        geometry_type.clone(),
        PrimitiveLiteral::Binary(vec![1, 2, 3]),
    );
    let other_geometry = Datum::new(geometry_type, PrimitiveLiteral::Binary(vec![4, 5, 6]));
    let geography = Datum::new(
        geography_type.clone(),
        PrimitiveLiteral::Binary(vec![1, 2, 3]),
    );
    let other_geography = Datum::new(geography_type, PrimitiveLiteral::Binary(vec![4, 5, 6]));

    assert_eq!(geometry.partial_cmp(&other_geometry), None);
    assert_eq!(geography.partial_cmp(&other_geography), None);
}

#[test]
fn avro_bytes_decimal() {
    // (input_bytes, decimal_num, expect_scale, expect_precision)
    let cases = vec![
        (vec![4u8, 210u8], 1234, 2, 38),
        (vec![251u8, 46u8], -1234, 2, 38),
        (vec![4u8, 210u8], 1234, 3, 38),
        (vec![251u8, 46u8], -1234, 3, 38),
        (vec![42u8], 42, 2, 2),
        (vec![214u8], -42, 2, 2),
    ];

    for (input_bytes, decimal_num, expect_scale, expect_precision) in cases {
        check_avro_bytes_serde(
            input_bytes,
            Datum::decimal_with_precision(decimal_new(decimal_num, expect_scale), expect_precision)
                .unwrap(),
            &PrimitiveType::Decimal {
                precision: expect_precision,
                scale: expect_scale,
            },
        );
    }
}

#[test]
fn avro_bytes_decimal_expect_error() {
    // (decimal_num, expect_scale, expect_precision)
    let cases = vec![(1234, 2, 1)];

    for (decimal_num, expect_scale, expect_precision) in cases {
        let result =
            Datum::decimal_with_precision(decimal_new(decimal_num, expect_scale), expect_precision);
        assert!(result.is_err(), "expect error but got {result:?}");
        assert_eq!(
            result.unwrap_err().kind(),
            ErrorKind::DataInvalid,
            "expect error DataInvalid",
        );
    }
}

fn check_raw_literal_bytes_serde_via_avro(
    input_bytes: Vec<u8>,
    expected_literal: Literal,
    expected_type: &Type,
) {
    // Create an Avro bytes value and deserialize it through the RawLiteral path
    let avro_value = Value::Bytes(input_bytes);
    check_raw_literal_serde_via_avro(avro_value, expected_literal, expected_type);
}

fn check_raw_literal_bytes_error_via_avro(input_bytes: Vec<u8>, expected_type: &Type) {
    let avro_value = Value::Bytes(input_bytes);
    check_raw_literal_error_via_avro(avro_value, expected_type);
}

fn check_raw_literal_string_serde_via_avro(
    input: &str,
    expected_literal: Literal,
    expected_type: &Type,
) {
    let avro_value = Value::String(input.to_string());
    check_raw_literal_serde_via_avro(avro_value, expected_literal, expected_type);
}

fn check_raw_literal_string_error_via_avro(input: &str, expected_type: &Type) {
    let avro_value = Value::String(input.to_string());
    check_raw_literal_error_via_avro(avro_value, expected_type);
}

fn check_raw_literal_serde_via_avro(input: Value, expected_literal: Literal, expected_type: &Type) {
    let raw_literal: RawLiteral = apache_avro::from_value(&input).unwrap();
    let result = raw_literal.try_into(expected_type).unwrap();
    assert_eq!(result, Some(expected_literal));
}

fn check_raw_literal_error_via_avro(input: Value, expected_type: &Type) {
    let raw_literal: RawLiteral = apache_avro::from_value(&input).unwrap();
    let result = raw_literal.try_into(expected_type);
    assert!(result.is_err(), "Expected error but got: {result:?}");
}

fn check_raw_literal_serde_via_json(
    input: JsonValue,
    expected_literal: Literal,
    expected_type: &Type,
) {
    let raw_literal: RawLiteral = serde_json::from_value(input).unwrap();
    let result = raw_literal.try_into(expected_type).unwrap();
    assert_eq!(result, Some(expected_literal));
}

fn check_raw_literal_error_via_json(input: JsonValue, expected_type: &Type) {
    let raw_literal: RawLiteral = serde_json::from_value(input).unwrap();
    let result = raw_literal.try_into(expected_type);
    assert!(result.is_err(), "Expected error but got: {result:?}");
}

#[test]
fn test_raw_literal_bytes_binary() {
    let bytes = vec![1u8, 2u8, 3u8, 4u8, 5u8];
    check_raw_literal_bytes_serde_via_avro(
        bytes.clone(),
        Literal::binary(bytes),
        &Primitive(PrimitiveType::Binary),
    );
}

#[test]
fn test_raw_literal_bytes_binary_empty() {
    let bytes = vec![];
    check_raw_literal_bytes_serde_via_avro(
        bytes.clone(),
        Literal::binary(bytes),
        &Primitive(PrimitiveType::Binary),
    );
}

#[test]
fn test_raw_literal_bytes_fixed_correct_length() {
    let bytes = vec![1u8, 2u8, 3u8, 4u8];
    check_raw_literal_bytes_serde_via_avro(
        bytes.clone(),
        Literal::fixed(bytes),
        &Primitive(PrimitiveType::Fixed(4)),
    );
}

#[test]
fn test_raw_literal_bytes_fixed_wrong_length() {
    let bytes = vec![1u8, 2u8, 3u8]; // 3 bytes, but expecting 4
    check_raw_literal_bytes_error_via_avro(bytes, &Primitive(PrimitiveType::Fixed(4)));
}

#[test]
fn test_raw_literal_bytes_fixed_empty_correct_length() {
    let bytes = vec![];
    check_raw_literal_bytes_serde_via_avro(
        bytes.clone(),
        Literal::fixed(bytes),
        &Primitive(PrimitiveType::Fixed(0)),
    );
}

#[test]
fn test_raw_literal_bytes_uuid_correct_length() {
    let uuid_bytes = vec![
        0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd,
        0xef,
    ];
    let expected_uuid = u128::from_be_bytes([
        0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd,
        0xef,
    ]);
    check_raw_literal_bytes_serde_via_avro(
        uuid_bytes,
        Literal::Primitive(PrimitiveLiteral::UInt128(expected_uuid)),
        &Primitive(PrimitiveType::Uuid),
    );
}

#[test]
fn test_raw_literal_bytes_uuid_wrong_length() {
    let bytes = vec![1u8, 2u8, 3u8]; // 3 bytes, but UUID needs 16
    check_raw_literal_bytes_error_via_avro(bytes, &Primitive(PrimitiveType::Uuid));
}

#[test]
fn test_raw_literal_string_should_accept_hyphenated_uuid_as_value() {
    let s = "a1a2a3a4-b1b2-c1c2-d1d2-d3d4d5d6d7d8";
    check_raw_literal_string_serde_via_avro(
        s,
        Literal::uuid(Uuid::parse_str(s).unwrap()),
        &Primitive(PrimitiveType::Uuid),
    );
}

#[test]
fn test_raw_literal_string_should_reject_a_uuid_with_an_invalid_string() {
    check_raw_literal_string_error_via_avro("not-a-uuid", &Primitive(PrimitiveType::Uuid));
}

#[test]
fn test_raw_literal_string_should_reject_non_hyphenated_uuids() {
    check_raw_literal_string_error_via_avro(
        "a1a2a3a4b1b2c1c2d1d2d3d4d5d6d7d8",
        &Primitive(PrimitiveType::Uuid),
    );

    check_raw_literal_string_error_via_avro(
        "urn:uuid:A1A2A3A4-B1B2-C1C2-D1D2-D3D4D5D6D7D8",
        &Primitive(PrimitiveType::Uuid),
    );

    check_raw_literal_string_error_via_avro(
        "{a1a2a3a4-b1b2-c1c2-d1d2-d3d4d5d6d7d8}",
        &Primitive(PrimitiveType::Uuid),
    );
}

#[test]
fn test_raw_literal_json_string_should_accept_hyphenated_uuid_as_value() {
    let s = "a1a2a3a4-b1b2-c1c2-d1d2-d3d4d5d6d7d8";
    check_raw_literal_serde_via_json(
        serde_json::json!(s),
        Literal::uuid(Uuid::parse_str(s).unwrap()),
        &Primitive(PrimitiveType::Uuid),
    );
}

#[test]
fn test_raw_literal_json_string_should_reject_a_uuid_with_an_invalid_string() {
    check_raw_literal_error_via_json(
        serde_json::json!("not-a-uuid"),
        &Primitive(PrimitiveType::Uuid),
    );
}

#[test]
fn test_raw_literal_json_string_should_reject_non_hyphenated_uuids() {
    check_raw_literal_error_via_json(
        serde_json::json!("a1a2a3a4b1b2c1c2d1d2d3d4d5d6d7d8"),
        &Primitive(PrimitiveType::Uuid),
    );

    check_raw_literal_error_via_json(
        serde_json::json!("urn:uuid:A1A2A3A4-B1B2-C1C2-D1D2-D3D4D5D6D7D8"),
        &Primitive(PrimitiveType::Uuid),
    );

    check_raw_literal_error_via_json(
        serde_json::json!("{a1a2a3a4-b1b2-c1c2-d1d2-d3d4d5d6d7d8}"),
        &Primitive(PrimitiveType::Uuid),
    );
}

#[test]
fn test_raw_literal_bytes_decimal_precision_4_scale_2() {
    // Precision 4 requires 2 bytes
    let decimal_bytes = vec![0x04, 0xd2]; // 1234 in 2 bytes
    let expected_decimal = 1234i128;
    check_raw_literal_bytes_serde_via_avro(
        decimal_bytes,
        Literal::Primitive(PrimitiveLiteral::Int128(expected_decimal)),
        &Primitive(PrimitiveType::Decimal {
            precision: 4,
            scale: 2,
        }),
    );
}

#[test]
fn test_raw_literal_bytes_decimal_precision_4_negative() {
    // Precision 4 requires 2 bytes, negative number
    let decimal_bytes = vec![0xfb, 0x2e]; // -1234 in 2 bytes
    let expected_decimal = -1234i128;
    check_raw_literal_bytes_serde_via_avro(
        decimal_bytes,
        Literal::Primitive(PrimitiveLiteral::Int128(expected_decimal)),
        &Primitive(PrimitiveType::Decimal {
            precision: 4,
            scale: 2,
        }),
    );
}

#[test]
fn test_raw_literal_bytes_decimal_precision_9_scale_2() {
    // Precision 9 requires 4 bytes
    let decimal_bytes = vec![0x00, 0x12, 0xd6, 0x87]; // 1234567 in 4 bytes
    let expected_decimal = 1234567i128;
    check_raw_literal_bytes_serde_via_avro(
        decimal_bytes,
        Literal::Primitive(PrimitiveLiteral::Int128(expected_decimal)),
        &Primitive(PrimitiveType::Decimal {
            precision: 9,
            scale: 2,
        }),
    );
}

#[test]
fn test_raw_literal_bytes_decimal_precision_18_scale_2() {
    // Precision 18 requires 8 bytes
    let decimal_bytes = vec![0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x04, 0xd2]; // 1234 in 8 bytes
    let expected_decimal = 1234i128;
    check_raw_literal_bytes_serde_via_avro(
        decimal_bytes,
        Literal::Primitive(PrimitiveLiteral::Int128(expected_decimal)),
        &Primitive(PrimitiveType::Decimal {
            precision: 18,
            scale: 2,
        }),
    );
}

#[test]
fn test_raw_literal_bytes_decimal_precision_38_scale_2() {
    // Precision 38 requires 16 bytes (maximum precision)
    let decimal_bytes = vec![
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x04,
        0xd2, // 1234 in 16 bytes
    ];
    let expected_decimal = 1234i128;
    check_raw_literal_bytes_serde_via_avro(
        decimal_bytes,
        Literal::Primitive(PrimitiveLiteral::Int128(expected_decimal)),
        &Primitive(PrimitiveType::Decimal {
            precision: 38,
            scale: 2,
        }),
    );
}

#[test]
fn test_raw_literal_bytes_decimal_precision_1_scale_0() {
    // Precision 1 requires 1 byte
    let decimal_bytes = vec![0x07]; // 7 in 1 byte
    let expected_decimal = 7i128;
    check_raw_literal_bytes_serde_via_avro(
        decimal_bytes,
        Literal::Primitive(PrimitiveLiteral::Int128(expected_decimal)),
        &Primitive(PrimitiveType::Decimal {
            precision: 1,
            scale: 0,
        }),
    );
}

#[test]
fn test_raw_literal_bytes_decimal_precision_1_negative() {
    // Precision 1 requires 1 byte, negative number
    let decimal_bytes = vec![0xf9]; // -7 in 1 byte (two's complement)
    let expected_decimal = -7i128;
    check_raw_literal_bytes_serde_via_avro(
        decimal_bytes,
        Literal::Primitive(PrimitiveLiteral::Int128(expected_decimal)),
        &Primitive(PrimitiveType::Decimal {
            precision: 1,
            scale: 0,
        }),
    );
}

#[test]
fn test_raw_literal_bytes_decimal_wrong_length() {
    // 3 bytes provided, but precision 4 requires 2 bytes
    let bytes = vec![1u8, 2u8, 3u8];
    check_raw_literal_bytes_error_via_avro(
        bytes,
        &Primitive(PrimitiveType::Decimal {
            precision: 4,
            scale: 2,
        }),
    );
}

#[test]
fn test_raw_literal_bytes_decimal_wrong_length_too_few() {
    // 1 byte provided, but precision 9 requires 4 bytes
    let bytes = vec![0x42];
    check_raw_literal_bytes_error_via_avro(
        bytes,
        &Primitive(PrimitiveType::Decimal {
            precision: 9,
            scale: 2,
        }),
    );
}

#[test]
fn test_raw_literal_bytes_unsupported_type() {
    let bytes = vec![1u8, 2u8, 3u8, 4u8];
    check_raw_literal_bytes_error_via_avro(bytes, &Primitive(PrimitiveType::Int));
}

#[test]
fn test_raw_literal_boolean_round_trip() {
    for value in [false, true] {
        let ty = Primitive(PrimitiveType::Boolean);
        check_raw_literal_json_serde(Literal::bool(value), &ty);
        check_convert_with_avro(Literal::bool(value), &ty);

        for json in [
            serde_json::json!({"type": "boolean", "literal": value}),
            serde_json::json!(["boolean", value]),
        ] {
            assert_eq!(
                serde_json::from_value::<Datum>(json).unwrap(),
                Datum::bool(value)
            );
        }
    }
}

#[test]
fn test_datum_json_boolean_rejects_type_mismatch() {
    for ty in ["int", "long", "string", "unknown"] {
        for value in [false, true] {
            for json in [
                serde_json::json!({"type": ty, "literal": value}),
                serde_json::json!([ty, value]),
            ] {
                let error = serde_json::from_value::<Datum>(json).unwrap_err();
                assert!(error.to_string().contains("raw literal (boolean)"));
                assert!(error.to_string().contains("type mismatch"));
            }
        }
    }
}

#[test]
fn test_raw_literal_null_for_boolean_type() {
    let ty = Primitive(PrimitiveType::Boolean);
    let avro_literal: RawLiteral = apache_avro::from_value(&Value::Null).unwrap();
    let json_literal: RawLiteral = serde_json::from_str("null").unwrap();

    for literal in [avro_literal, json_literal] {
        assert_eq!(literal.try_into(&ty).unwrap(), None);
    }
}

#[test]
fn test_raw_literal_boolean_rejects_type_mismatch() {
    let types = [
        Primitive(PrimitiveType::Int),
        Primitive(PrimitiveType::Long),
        Primitive(PrimitiveType::Float),
        Primitive(PrimitiveType::Double),
        Primitive(PrimitiveType::Decimal {
            precision: 9,
            scale: 2,
        }),
        Primitive(PrimitiveType::Date),
        Primitive(PrimitiveType::Time),
        Primitive(PrimitiveType::Timestamp),
        Primitive(PrimitiveType::Timestamptz),
        Primitive(PrimitiveType::TimestampNs),
        Primitive(PrimitiveType::TimestamptzNs),
        Primitive(PrimitiveType::String),
        Primitive(PrimitiveType::Uuid),
        Primitive(PrimitiveType::Fixed(1)),
        Primitive(PrimitiveType::Binary),
        Primitive(PrimitiveType::Unknown),
        Type::Struct(StructType::new(vec![])),
        Type::List(ListType::new(
            NestedField::list_element(1, Primitive(PrimitiveType::Boolean), false).into(),
        )),
        Type::Map(MapType::new(
            NestedField::map_key_element(1, Primitive(PrimitiveType::String)).into(),
            NestedField::map_value_element(2, Primitive(PrimitiveType::Boolean), false).into(),
        )),
        Type::Variant(VariantType),
    ];

    for value in [false, true] {
        for ty in &types {
            let avro_literal: RawLiteral = apache_avro::from_value(&Value::Boolean(value)).unwrap();
            let json_literal: RawLiteral =
                serde_json::from_value(serde_json::json!(value)).unwrap();

            for literal in [avro_literal, json_literal] {
                let error = literal.try_into(ty).unwrap_err();
                assert_eq!(error.kind(), ErrorKind::DataInvalid);
                assert!(error.to_string().contains("raw literal (boolean)"));
                assert!(error.to_string().contains("type mismatch"));
            }
        }
    }
}

#[test]
fn test_raw_literal_boolean_rejects_nested_type_mismatch() {
    let cases = [
        (
            serde_json::json!({"col": true}),
            Value::Record(vec![("col".to_string(), Value::Boolean(true))]),
            Type::Struct(StructType::new(vec![
                NestedField::required(1, "col", Primitive(PrimitiveType::Int)).into(),
            ])),
        ),
        (
            serde_json::json!([false]),
            Value::Array(vec![Value::Boolean(false)]),
            Type::List(ListType::new(
                NestedField::list_element(1, Primitive(PrimitiveType::Int), false).into(),
            )),
        ),
        (
            serde_json::json!({"key": true}),
            Value::Map([("key".to_string(), Value::Boolean(true))].into()),
            Type::Map(MapType::new(
                NestedField::map_key_element(1, Primitive(PrimitiveType::String)).into(),
                NestedField::map_value_element(2, Primitive(PrimitiveType::Int), false).into(),
            )),
        ),
        (
            serde_json::json!([{"key": false, "value": 1}]),
            Value::Array(vec![Value::Record(vec![
                ("key".to_string(), Value::Boolean(false)),
                ("value".to_string(), Value::Int(1)),
            ])]),
            Type::Map(MapType::new(
                NestedField::map_key_element(1, Primitive(PrimitiveType::Int)).into(),
                NestedField::map_value_element(2, Primitive(PrimitiveType::Int), false).into(),
            )),
        ),
    ];

    for (json_value, avro_value, ty) in cases {
        let avro_literal: RawLiteral = apache_avro::from_value(&avro_value).unwrap();
        let json_literal: RawLiteral = serde_json::from_value(json_value).unwrap();

        for literal in [avro_literal, json_literal] {
            let error = literal.try_into(&ty).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::DataInvalid);
            assert!(error.to_string().contains("raw literal (boolean)"));
            assert!(error.to_string().contains("type mismatch"));
        }
    }
}

#[test]
fn avro_convert_test_int() {
    check_convert_with_avro(
        Literal::Primitive(PrimitiveLiteral::Int(32)),
        &Primitive(PrimitiveType::Int),
    );
}

#[test]
fn avro_convert_test_long() {
    check_convert_with_avro(
        Literal::Primitive(PrimitiveLiteral::Long(32)),
        &Primitive(PrimitiveType::Long),
    );
}

#[test]
fn avro_convert_test_float() {
    check_convert_with_avro(
        Literal::Primitive(PrimitiveLiteral::Float(OrderedFloat(1.0))),
        &Primitive(PrimitiveType::Float),
    );
}

#[test]
fn avro_convert_test_double() {
    check_convert_with_avro(
        Literal::Primitive(PrimitiveLiteral::Double(OrderedFloat(1.0))),
        &Primitive(PrimitiveType::Double),
    );
}

#[test]
fn avro_convert_test_string() {
    check_convert_with_avro(
        Literal::Primitive(PrimitiveLiteral::String("iceberg".to_string())),
        &Primitive(PrimitiveType::String),
    );
}

#[test]
fn test_avro_should_convert_uuid_as_uuid() {
    check_convert_with_avro(
        Literal::uuid(Uuid::parse_str("f79c3e09-677c-4bbd-a479-3f349cb785e7").unwrap()),
        &Primitive(PrimitiveType::Uuid),
    );
}

#[test]
fn test_avro_should_serialize_uuid_as_original_uuid() {
    let uuid = Uuid::parse_str("f79c3e09-677c-4bbd-a479-3f349cb785e7").unwrap();

    check_serialize_avro(
        Literal::uuid(uuid),
        &Primitive(PrimitiveType::Uuid),
        Value::Uuid(uuid),
    );
}

#[test]
fn avro_convert_test_date() {
    check_convert_with_avro(
        Literal::Primitive(PrimitiveLiteral::Int(17486)),
        &Primitive(PrimitiveType::Date),
    );
}

#[test]
fn avro_convert_test_time() {
    check_convert_with_avro(
        Literal::Primitive(PrimitiveLiteral::Long(81068123456)),
        &Primitive(PrimitiveType::Time),
    );
}

#[test]
fn avro_convert_test_timestamp() {
    check_convert_with_avro(
        Literal::Primitive(PrimitiveLiteral::Long(1510871468123456)),
        &Primitive(PrimitiveType::Timestamp),
    );
}

#[test]
fn avro_convert_test_timestamptz() {
    check_convert_with_avro(
        Literal::Primitive(PrimitiveLiteral::Long(1510871468123456)),
        &Primitive(PrimitiveType::Timestamptz),
    );
}

#[test]
fn avro_convert_test_list() {
    check_convert_with_avro(
        Literal::List(vec![
            Some(Literal::Primitive(PrimitiveLiteral::Int(1))),
            Some(Literal::Primitive(PrimitiveLiteral::Int(2))),
            Some(Literal::Primitive(PrimitiveLiteral::Int(3))),
            None,
        ]),
        &Type::List(ListType {
            element_field: NestedField::list_element(0, Primitive(PrimitiveType::Int), false)
                .into(),
        }),
    );

    check_convert_with_avro(
        Literal::List(vec![
            Some(Literal::Primitive(PrimitiveLiteral::Int(1))),
            Some(Literal::Primitive(PrimitiveLiteral::Int(2))),
            Some(Literal::Primitive(PrimitiveLiteral::Int(3))),
        ]),
        &Type::List(ListType {
            element_field: NestedField::list_element(0, Primitive(PrimitiveType::Int), true).into(),
        }),
    );
}

fn check_convert_with_avro_map(expected_literal: Literal, expected_type: &Type) {
    let fields = vec![NestedField::required(1, "col", expected_type.clone()).into()];
    let schema = Schema::builder()
        .with_fields(fields.clone())
        .build()
        .unwrap();
    let avro_schema = schema_to_avro_schema("test", &schema).unwrap();
    let struct_type = Type::Struct(StructType::new(fields));
    let struct_literal = Literal::Struct(Struct::from_iter(vec![Some(expected_literal.clone())]));

    let mut writer = apache_avro::Writer::new(&avro_schema, Vec::new()).unwrap();
    let raw_literal = RawLiteral::try_from(struct_literal.clone(), &struct_type).unwrap();
    writer.append_ser(raw_literal).unwrap();
    let encoded = writer.into_inner().unwrap();

    let reader = apache_avro::Reader::new(&*encoded).unwrap();
    for record in reader {
        let result = apache_avro::from_value::<RawLiteral>(&record.unwrap()).unwrap();
        let desered_literal = result.try_into(&struct_type).unwrap().unwrap();
        match (&desered_literal, &struct_literal) {
            (Literal::Struct(desered), Literal::Struct(expected)) => {
                match (&desered.fields()[0], &expected.fields()[0]) {
                    (Some(Literal::Map(desered)), Some(Literal::Map(expected))) => {
                        assert!(desered.has_same_content(expected))
                    }
                    _ => {
                        unreachable!()
                    }
                }
            }
            _ => {
                panic!("unexpected literal type");
            }
        }
    }
}

#[test]
fn avro_convert_test_map() {
    check_convert_with_avro_map(
        Literal::Map(Map::from([
            (
                Literal::Primitive(PrimitiveLiteral::Int(1)),
                Some(Literal::Primitive(PrimitiveLiteral::Long(1))),
            ),
            (
                Literal::Primitive(PrimitiveLiteral::Int(2)),
                Some(Literal::Primitive(PrimitiveLiteral::Long(2))),
            ),
            (Literal::Primitive(PrimitiveLiteral::Int(3)), None),
        ])),
        &Type::Map(MapType {
            key_field: NestedField::map_key_element(2, Primitive(PrimitiveType::Int)).into(),
            value_field: NestedField::map_value_element(3, Primitive(PrimitiveType::Long), false)
                .into(),
        }),
    );

    check_convert_with_avro_map(
        Literal::Map(Map::from([
            (
                Literal::Primitive(PrimitiveLiteral::Int(1)),
                Some(Literal::Primitive(PrimitiveLiteral::Long(1))),
            ),
            (
                Literal::Primitive(PrimitiveLiteral::Int(2)),
                Some(Literal::Primitive(PrimitiveLiteral::Long(2))),
            ),
            (
                Literal::Primitive(PrimitiveLiteral::Int(3)),
                Some(Literal::Primitive(PrimitiveLiteral::Long(3))),
            ),
        ])),
        &Type::Map(MapType {
            key_field: NestedField::map_key_element(2, Primitive(PrimitiveType::Int)).into(),
            value_field: NestedField::map_value_element(3, Primitive(PrimitiveType::Long), true)
                .into(),
        }),
    );
}

#[test]
fn avro_convert_test_string_map() {
    check_convert_with_avro_map(
        Literal::Map(Map::from([
            (
                Literal::Primitive(PrimitiveLiteral::String("a".to_string())),
                Some(Literal::Primitive(PrimitiveLiteral::Int(1))),
            ),
            (
                Literal::Primitive(PrimitiveLiteral::String("b".to_string())),
                Some(Literal::Primitive(PrimitiveLiteral::Int(2))),
            ),
            (
                Literal::Primitive(PrimitiveLiteral::String("c".to_string())),
                None,
            ),
        ])),
        &Type::Map(MapType {
            key_field: NestedField::map_key_element(2, Primitive(PrimitiveType::String)).into(),
            value_field: NestedField::map_value_element(3, Primitive(PrimitiveType::Int), false)
                .into(),
        }),
    );

    check_convert_with_avro_map(
        Literal::Map(Map::from([
            (
                Literal::Primitive(PrimitiveLiteral::String("a".to_string())),
                Some(Literal::Primitive(PrimitiveLiteral::Int(1))),
            ),
            (
                Literal::Primitive(PrimitiveLiteral::String("b".to_string())),
                Some(Literal::Primitive(PrimitiveLiteral::Int(2))),
            ),
            (
                Literal::Primitive(PrimitiveLiteral::String("c".to_string())),
                Some(Literal::Primitive(PrimitiveLiteral::Int(3))),
            ),
        ])),
        &Type::Map(MapType {
            key_field: NestedField::map_key_element(2, Primitive(PrimitiveType::String)).into(),
            value_field: NestedField::map_value_element(3, Primitive(PrimitiveType::Int), true)
                .into(),
        }),
    );
}

#[test]
fn avro_convert_test_record() {
    check_convert_with_avro(
        Literal::Struct(Struct::from_iter(vec![
            Some(Literal::Primitive(PrimitiveLiteral::Int(1))),
            Some(Literal::Primitive(PrimitiveLiteral::String(
                "bar".to_string(),
            ))),
            None,
        ])),
        &Type::Struct(StructType::new(vec![
            NestedField::required(2, "id", Primitive(PrimitiveType::Int)).into(),
            NestedField::optional(3, "name", Primitive(PrimitiveType::String)).into(),
            NestedField::optional(4, "address", Primitive(PrimitiveType::String)).into(),
        ])),
    );
}

// # TODO:https://github.com/apache/iceberg-rust/issues/86
// rust avro don't support deserialize any bytes representation now:
// - binary
// - decimal
#[test]
fn avro_convert_test_binary_ser() {
    let literal = Literal::Primitive(PrimitiveLiteral::Binary(vec![1, 2, 3, 4, 5]));
    let ty = Primitive(PrimitiveType::Binary);
    let expect_value = Value::Bytes(vec![1, 2, 3, 4, 5]);
    check_serialize_avro(literal, &ty, expect_value);
}

#[test]
fn avro_convert_test_decimal_ser() {
    let literal = Literal::decimal(12345);
    let ty = Primitive(PrimitiveType::Decimal {
        precision: 9,
        scale: 8,
    });
    let expect_value = Value::Decimal(apache_avro::Decimal::from(12345_i128.to_be_bytes()));
    check_serialize_avro(literal, &ty, expect_value);
}

// # TODO:https://github.com/apache/iceberg-rust/issues/86
// rust avro can't support to convert any byte-like type to fixed in avro now.
// - uuid ser/de
// - fixed ser/de

#[test]
fn test_parse_timestamp() {
    let value = Datum::timestamp_from_str("2021-08-01T01:09:00.0899").unwrap();
    assert_eq!(&format!("{value}"), "2021-08-01 01:09:00.089900");

    let value = Datum::timestamp_from_str("2023-01-06T00:00:00").unwrap();
    assert_eq!(&format!("{value}"), "2023-01-06 00:00:00");

    let value = Datum::timestamp_from_str("2021-08-01T01:09:00.0899+0800");
    assert!(value.is_err(), "Parse timestamp with timezone should fail!");

    let value = Datum::timestamp_from_str("dfa");
    assert!(
        value.is_err(),
        "Parse timestamp with invalid input should fail!"
    );
}

#[test]
fn test_parse_timestamptz() {
    let value = Datum::timestamptz_from_str("2021-08-01T09:09:00.0899+0800").unwrap();
    assert_eq!(&format!("{value}"), "2021-08-01 01:09:00.089900 UTC");

    let value = Datum::timestamptz_from_str("2021-08-01T01:09:00.0899");
    assert!(
        value.is_err(),
        "Parse timestamptz without timezone should fail!"
    );

    let value = Datum::timestamptz_from_str("dfa");
    assert!(
        value.is_err(),
        "Parse timestamptz with invalid input should fail!"
    );
}

#[test]
fn test_pre_epoch_timestamptz_formatting() {
    assert_eq!(
        Datum::timestamptz_micros(-1).to_string(),
        "1969-12-31 23:59:59.999999 UTC"
    );
    assert_eq!(
        Datum::timestamptz_nanos(-1).to_string(),
        "1969-12-31 23:59:59.999999999 UTC"
    );
    assert_eq!(
        Datum::timestamptz_micros(-1_500_000).to_string(),
        "1969-12-31 23:59:58.500 UTC"
    );

    check_json_serde(
        r#""1969-12-31T23:59:59.999999+00:00""#,
        Literal::long(-1),
        &Primitive(PrimitiveType::Timestamptz),
    );
    check_json_serde(
        r#""1969-12-31T23:59:58.500+00:00""#,
        Literal::long(-1_500_000),
        &Primitive(PrimitiveType::Timestamptz),
    );
    check_json_serde(
        r#""1969-12-31T23:59:59.999999999+00:00""#,
        Literal::long(-1),
        &Primitive(PrimitiveType::TimestamptzNs),
    );
}

#[test]
fn test_datum_ser_deser() {
    let test_fn = |datum: Datum| {
        let json = serde_json::to_value(&datum).unwrap();
        let desered_datum: Datum = serde_json::from_value(json).unwrap();
        assert_eq!(datum, desered_datum);
    };
    let datum = Datum::int(1);
    test_fn(datum);
    let datum = Datum::long(1);
    test_fn(datum);

    let datum = Datum::float(1.0_f32);
    test_fn(datum);
    let datum = Datum::float(0_f32);
    test_fn(datum);
    let datum = Datum::float(-0_f32);
    test_fn(datum);
    let datum = Datum::float(f32::MAX);
    test_fn(datum);
    let datum = Datum::float(f32::MIN);
    test_fn(datum);

    // serde_json can't serialize f32::INFINITY, f32::NEG_INFINITY, f32::NAN
    let datum = Datum::float(f32::INFINITY);
    let json = serde_json::to_string(&datum).unwrap();
    assert!(serde_json::from_str::<Datum>(&json).is_err());
    let datum = Datum::float(f32::NEG_INFINITY);
    let json = serde_json::to_string(&datum).unwrap();
    assert!(serde_json::from_str::<Datum>(&json).is_err());
    let datum = Datum::float(f32::NAN);
    let json = serde_json::to_string(&datum).unwrap();
    assert!(serde_json::from_str::<Datum>(&json).is_err());

    let datum = Datum::double(1.0);
    test_fn(datum);
    let datum = Datum::double(f64::MAX);
    test_fn(datum);
    let datum = Datum::double(f64::MIN);
    test_fn(datum);

    // serde_json can't serialize f32::INFINITY, f32::NEG_INFINITY, f32::NAN
    let datum = Datum::double(f64::INFINITY);
    let json = serde_json::to_string(&datum).unwrap();
    assert!(serde_json::from_str::<Datum>(&json).is_err());
    let datum = Datum::double(f64::NEG_INFINITY);
    let json = serde_json::to_string(&datum).unwrap();
    assert!(serde_json::from_str::<Datum>(&json).is_err());
    let datum = Datum::double(f64::NAN);
    let json = serde_json::to_string(&datum).unwrap();
    assert!(serde_json::from_str::<Datum>(&json).is_err());

    let datum = Datum::string("iceberg");
    test_fn(datum);
    let datum = Datum::bool(true);
    test_fn(datum);
    let datum = Datum::date(17486);
    test_fn(datum);
    let datum = Datum::time_from_hms_micro(22, 15, 33, 111).unwrap();
    test_fn(datum);
    let datum = Datum::timestamp_micros(1510871468123456);
    test_fn(datum);
    let datum = Datum::timestamptz_micros(1510871468123456);
    test_fn(datum);
    let datum = Datum::uuid(Uuid::parse_str("f79c3e09-677c-4bbd-a479-3f349cb785e7").unwrap());
    test_fn(datum);
    let datum = Datum::decimal(decimal_new(1420, 0)).unwrap();
    test_fn(datum);
    let datum = Datum::binary(vec![1, 2, 3, 4, 5]);
    test_fn(datum);
    let datum = Datum::fixed(vec![1, 2, 3, 4, 5]);
    test_fn(datum);
}

#[test]
fn test_datum_uuid_converts_to_avro_fixed_value() {
    let uuid_value = Uuid::from_u128(0xaaaaaaaa_bbbb_cccc_dddd_eeeeeeeeeeee);
    let output = to_value(Datum::uuid(uuid_value)).unwrap();

    let expected = Value::Record(vec![
        ("type".to_string(), Value::String("uuid".to_string())),
        (
            "literal".to_string(),
            Value::Fixed(16, uuid_value.as_bytes().to_vec()),
        ),
    ]);
    assert_eq!(output, expected);
}

#[test]
fn test_avro_uuid_value_converts_to_datum_uuid() {
    let uuid_value = Uuid::from_u128(0xaaaaaaaa_bbbb_cccc_dddd_eeeeeeeeeeee);
    let avro_value = Value::Record(vec![
        ("type".to_string(), Value::String("uuid".to_string())),
        ("literal".to_string(), Value::Uuid(uuid_value)),
    ]);

    let output = apache_avro::from_value::<Datum>(&avro_value).unwrap();

    assert_eq!(output, Datum::uuid(uuid_value));
}

#[test]
fn test_avro_fixed_16_bytes_value_converts_to_datum_uuid() {
    let uuid_value = Uuid::from_u128(0xaaaaaaaa_bbbb_cccc_dddd_eeeeeeeeeeee);
    let avro_value = Value::Record(vec![
        ("type".to_string(), Value::String("uuid".to_string())),
        (
            "literal".to_string(),
            Value::Fixed(16, uuid_value.as_bytes().to_vec()),
        ),
    ]);

    let output = apache_avro::from_value::<Datum>(&avro_value).unwrap();

    assert_eq!(output, Datum::uuid(uuid_value));
}

#[test]
fn test_datum_16_fixed_converts_to_avro_fixed_16_bytes_value() {
    let bytes = 0xaaaaaaaa_bbbb_cccc_dddd_eeeeeeeeeeee_u128.to_be_bytes();
    let output = to_value(Datum::fixed(bytes)).unwrap();

    let expected = Value::Record(vec![
        ("type".to_string(), Value::String("fixed[16]".to_string())),
        ("literal".to_string(), Value::Fixed(16, bytes.to_vec())),
    ]);
    assert_eq!(output, expected);
}

#[test]
fn test_avro_fixed_value_converts_to_datum_16_fixed() {
    let bytes = 0xaaaaaaaa_bbbb_cccc_dddd_eeeeeeeeeeee_u128.to_be_bytes();
    let avro_value = Value::Record(vec![
        ("type".to_string(), Value::String("fixed[16]".to_string())),
        ("literal".to_string(), Value::Fixed(16, bytes.to_vec())),
    ]);

    let output = apache_avro::from_value::<Datum>(&avro_value).unwrap();

    assert_eq!(output, Datum::fixed(bytes));
}

#[test]
fn test_datum_16_binary_converts_to_avro_bytes_value() {
    let bytes = 0xaaaaaaaa_bbbb_cccc_dddd_eeeeeeeeeeee_u128.to_be_bytes();

    let output = to_value(Datum::binary(bytes)).unwrap();

    let expected = Value::Record(vec![
        ("type".to_string(), Value::String("binary".to_string())),
        ("literal".to_string(), Value::Bytes(bytes.to_vec())),
    ]);
    assert_eq!(output, expected);
}

#[test]
fn test_avro_bytes_value_converts_to_datum_16_binary() {
    let bytes = 0xaaaaaaaa_bbbb_cccc_dddd_eeeeeeeeeeee_u128.to_be_bytes();
    let avro_value = Value::Record(vec![
        ("type".to_string(), Value::String("binary".to_string())),
        ("literal".to_string(), Value::Bytes(bytes.to_vec())),
    ]);

    let output = apache_avro::from_value::<Datum>(&avro_value).unwrap();

    assert_eq!(output, Datum::binary(bytes));
}

#[test]
fn test_datum_uuid_converts_to_json_byte_array() {
    let uuid_value = Uuid::from_u128(0xaaaaaaaa_bbbb_cccc_dddd_eeeeeeeeeeee);

    let output = serde_json::to_value(Datum::uuid(uuid_value)).unwrap();

    let expected = serde_json::json!({
        "type": "uuid",
        "literal": uuid_value.as_bytes().to_vec(),
    });
    assert_eq!(output, expected);
}

#[test]
fn test_json_hyphenated_uuid_string_converts_to_datum_uuid() {
    let uuid_value = Uuid::from_u128(0xaaaaaaaa_bbbb_cccc_dddd_eeeeeeeeeeee);
    let json_value = serde_json::json!({
        "type": "uuid",
        "literal": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
    });

    let output = serde_json::from_value::<Datum>(json_value).unwrap();

    assert_eq!(output, Datum::uuid(uuid_value));
}

#[test]
fn test_json_16_byte_array_converts_to_datum_uuid() {
    let uuid_value = Uuid::from_u128(0xaaaaaaaa_bbbb_cccc_dddd_eeeeeeeeeeee);
    let json_value = serde_json::json!({
        "type": "uuid",
        "literal": uuid_value.as_bytes().to_vec(),
    });

    let output = serde_json::from_value::<Datum>(json_value).unwrap();

    assert_eq!(output, Datum::uuid(uuid_value));
}

#[test]
fn test_datum_16_fixed_converts_to_json_byte_array() {
    let bytes = 0xaaaaaaaa_bbbb_cccc_dddd_eeeeeeeeeeee_u128.to_be_bytes();

    let output = serde_json::to_value(Datum::fixed(bytes)).unwrap();

    let expected = serde_json::json!({
        "type": "fixed[16]",
        "literal": bytes.to_vec(),
    });
    assert_eq!(output, expected);
}

#[test]
fn test_json_16_byte_array_converts_to_datum_16_fixed() {
    let bytes = 0xaaaaaaaa_bbbb_cccc_dddd_eeeeeeeeeeee_u128.to_be_bytes();
    let json_value = serde_json::json!({
        "type": "fixed[16]",
        "literal": bytes.to_vec(),
    });

    let output = serde_json::from_value::<Datum>(json_value).unwrap();

    assert_eq!(output, Datum::fixed(bytes));
}

#[test]
fn test_datum_16_binary_converts_to_json_byte_array() {
    let bytes = 0xaaaaaaaa_bbbb_cccc_dddd_eeeeeeeeeeee_u128.to_be_bytes();

    let output = serde_json::to_value(Datum::binary(bytes)).unwrap();

    let expected = serde_json::json!({
        "type": "binary",
        "literal": bytes.to_vec(),
    });
    assert_eq!(output, expected);
}

#[test]
fn test_json_16_byte_array_converts_to_datum_16_binary() {
    let bytes = 0xaaaaaaaa_bbbb_cccc_dddd_eeeeeeeeeeee_u128.to_be_bytes();
    let json_value = serde_json::json!({
        "type": "binary",
        "literal": bytes.to_vec(),
    });

    let output = serde_json::from_value::<Datum>(json_value).unwrap();

    assert_eq!(output, Datum::binary(bytes));
}

macro_rules! datum_convert_tests {
    ($($name:ident: ($source:expr => $target_type:ident, $expected:expr),)*) => {
        $(
            #[test]
            fn $name() {
                let source = $source;
                let target_type = PrimitiveType::$target_type;
                let expected = $expected;

                let result = source.to(&Primitive(target_type)).unwrap();
                assert_eq!(result, expected);
            }
        )*
    };
}

macro_rules! datum_convert_error_tests {
    ($($name:ident: ($source:expr => $target_type:ident, $expected_message:expr),)*) => {
        $(
            #[test]
            fn $name() {
                let source = $source;
                let target_type = PrimitiveType::$target_type;

                let err = source.to(&Primitive(target_type)).unwrap_err();
                assert_eq!(err.kind(), ErrorKind::DataInvalid);
                assert!(err.message().contains($expected_message), "{err}");
            }
        )*
    };
}

datum_convert_tests! {
    // Int conversions
    convert_int_to_long: (
        Datum::int(12345) => Long,
        Datum::long(12345)
    ),
    // Date conversions
    convert_date_to_date: (
        Datum::date(12345) => Date,
        Datum::date(12345)
    ),
    convert_date_to_timestamp: (
        Datum::date(1) => Timestamp,
        Datum::timestamp_micros(86_400_000_000)
    ),
    convert_date_to_timestamp_nanos: (
        Datum::date(1) => TimestampNs,
        Datum::timestamp_nanos(86_400_000_000_000)
    ),
    convert_date_negative_to_timestamp: (
        Datum::date(-1) => Timestamp,
        Datum::timestamp_micros(-86_400_000_000)
    ),
    convert_date_to_timestamp_year_9999: (
        Datum::date(2932896) => Timestamp,
        Datum::timestamp_micros(253_402_214_400_000_000)
    ),
    convert_date_to_timestamp_max: (
        Datum::date(106_751_991) => Timestamp,
        Datum::timestamp_micros(9_223_372_022_400_000_000)
    ),
    convert_date_to_timestamp_min: (
        Datum::date(-106_751_991) => Timestamp,
        Datum::timestamp_micros(-9_223_372_022_400_000_000)
    ),
    convert_date_to_timestamp_nanos_max: (
        Datum::date(106_751) => TimestampNs,
        Datum::timestamp_nanos(9_223_286_400_000_000_000)
    ),
    convert_date_to_timestamp_nanos_min: (
        Datum::date(-106_751) => TimestampNs,
        Datum::timestamp_nanos(-9_223_286_400_000_000_000)
    ),
    // Long conversions
    convert_long_to_int: (
        Datum::long(12345) => Int,
        Datum::int(12345)
    ),
    convert_long_to_int_above_max: (
        Datum::long(INT_MAX as i64 + 1) => Int,
        Datum::new(PrimitiveType::Int, PrimitiveLiteral::AboveMax)
    ),
    convert_long_to_int_below_min: (
        Datum::long(INT_MIN as i64 - 1) => Int,
        Datum::new(PrimitiveType::Int, PrimitiveLiteral::BelowMin)
    ),
    // Float conversions
    convert_double_to_float: (
        Datum::double(2.5) => Float,
        Datum::float(2.5_f32)
    ),
    convert_double_to_float_above_max: (
        Datum::double(1e39) => Float,
        Datum::new(PrimitiveType::Float, PrimitiveLiteral::AboveMax)
    ),
    convert_double_to_float_below_min: (
        Datum::double(-1e39) => Float,
        Datum::new(PrimitiveType::Float, PrimitiveLiteral::BelowMin)
    ),
    convert_float_to_double: (
        Datum::float(2.5_f32) => Double,
        Datum::double(2.5)
    ),
    // String conversions
    convert_string_to_boolean: (
        Datum::string("true") => Boolean,
        Datum::bool(true)
    ),
    convert_string_to_int: (
        Datum::string("12345") => Int,
        Datum::int(12345)
    ),
    convert_string_to_long: (
        Datum::string("12345") => Long,
        Datum::long(12345)
    ),
    convert_string_to_timestamp: (
        Datum::string("1925-05-20T19:25:00.000") => Timestamp,
        Datum::timestamp_micros(-1407990900000000)
    ),
    convert_string_to_timestamptz: (
        Datum::string("1925-05-20T19:25:00.000 UTC") => Timestamptz,
        Datum::timestamptz_micros(-1407990900000000)
    ),
    // Timestamp conversions (micros to nanos)
    convert_timestamp_micros_to_timestamp_nanos: (
        Datum::timestamp_micros(12345) => TimestampNs,
        Datum::timestamp_nanos(12345000)
    ),
    convert_timestamptz_micros_to_timestamptz_nanos: (
        Datum::timestamptz_micros(12345) => TimestamptzNs,
        Datum::timestamptz_nanos(12345000)
    ),
    convert_timestamp_micros_to_timestamp_nanos_max: (
        Datum::timestamp_micros(9_223_372_036_854_775) => TimestampNs,
        Datum::timestamp_nanos(9_223_372_036_854_775_000)
    ),
    convert_timestamp_micros_to_timestamp_nanos_min: (
        Datum::timestamp_micros(-9_223_372_036_854_775) => TimestampNs,
        Datum::timestamp_nanos(-9_223_372_036_854_775_000)
    ),
    convert_timestamptz_micros_to_timestamptz_nanos_max: (
        Datum::timestamptz_micros(9_223_372_036_854_775) => TimestamptzNs,
        Datum::timestamptz_nanos(9_223_372_036_854_775_000)
    ),
    convert_timestamptz_micros_to_timestamptz_nanos_min: (
        Datum::timestamptz_micros(-9_223_372_036_854_775) => TimestamptzNs,
        Datum::timestamptz_nanos(-9_223_372_036_854_775_000)
    ),
    // Same-type conversions
    convert_timestamp_nanos_to_timestamp_nanos: (
        Datum::timestamp_nanos(12345) => TimestampNs,
        Datum::timestamp_nanos(12345)
    ),
    convert_timestamptz_nanos_to_timestamptz_nanos: (
        Datum::timestamptz_nanos(12345) => TimestamptzNs,
        Datum::timestamptz_nanos(12345)
    ),
    convert_time_to_time: (
        Datum::time_micros(1_000_000).unwrap() => Time,
        Datum::time_micros(1_000_000).unwrap()
    ),
}

datum_convert_error_tests! {
    // Unsupported conversions
    convert_date_to_int: (
        Datum::date(5) => Int,
        "Can't convert"
    ),
    convert_date_to_long: (
        Datum::date(5) => Long,
        "Can't convert"
    ),
    convert_int_to_date: (
        Datum::int(5) => Date,
        "Can't convert"
    ),
    convert_time_to_int: (
        Datum::time_micros(5).unwrap() => Int,
        "Can't convert"
    ),
    convert_timestamp_to_int: (
        Datum::timestamp_micros(5) => Int,
        "Can't convert"
    ),
    convert_timestamptz_to_int: (
        Datum::timestamptz_micros(5) => Int,
        "Can't convert"
    ),
    convert_timestamp_nanos_to_int: (
        Datum::timestamp_nanos(5) => Int,
        "Can't convert"
    ),
    convert_timestamptz_nanos_to_int: (
        Datum::timestamptz_nanos(5) => Int,
        "Can't convert"
    ),
    convert_decimal_to_long: (
        Datum::decimal(decimal_new(12345, 0)).unwrap() => Long,
        "Can't convert"
    ),
    convert_decimal_with_scale_to_long: (
        Datum::decimal(decimal_new(150, 2)).unwrap() => Long,
        "Can't convert"
    ),
    convert_decimal_to_long_above_max: (
        Datum::decimal(decimal_from_i128_with_scale(LONG_MAX as i128 + 1, 0)).unwrap() => Long,
        "Can't convert"
    ),
    convert_decimal_to_long_below_min: (
        Datum::decimal(decimal_from_i128_with_scale(LONG_MIN as i128 - 1, 0)).unwrap() => Long,
        "Can't convert"
    ),
    convert_long_to_timestamp: (
        Datum::long(12345) => Timestamp,
        "Can't convert"
    ),
    convert_long_to_timestamptz: (
        Datum::long(12345) => Timestamptz,
        "Can't convert"
    ),
    convert_long_to_timestamp_nanos: (
        Datum::long(12345) => TimestampNs,
        "Can't convert"
    ),
    convert_timestamp_to_long: (
        Datum::timestamp_micros(12345) => Long,
        "Can't convert"
    ),
    convert_timestamp_nanos_to_long: (
        Datum::timestamp_nanos(12345) => Long,
        "Can't convert"
    ),
    convert_timestamp_nanos_to_timestamp: (
        Datum::timestamp_nanos(1500) => Timestamp,
        "Can't convert"
    ),
    convert_timestamptz_nanos_to_timestamptz: (
        Datum::timestamptz_nanos(1500) => Timestamptz,
        "Can't convert"
    ),
    convert_timestamp_to_date: (
        Datum::timestamp_micros(1_672_920_000_000_000) => Date,
        "Can't convert"
    ),
    convert_date_to_timestamptz: (
        Datum::date(1) => Timestamptz,
        "Can't convert"
    ),
    convert_date_to_timestamptz_nanos: (
        Datum::date(1) => TimestamptzNs,
        "Can't convert"
    ),
    convert_timestamp_to_timestamptz: (
        Datum::timestamp_micros(12345) => Timestamptz,
        "Can't convert"
    ),
    convert_timestamptz_to_timestamp: (
        Datum::timestamptz_micros(12345) => Timestamp,
        "Can't convert"
    ),
    convert_timestamp_micros_to_timestamptz_nanos: (
        Datum::timestamp_micros(12345) => TimestamptzNs,
        "Can't convert"
    ),
    convert_timestamptz_micros_to_timestamp_nanos: (
        Datum::timestamptz_micros(12345) => TimestampNs,
        "Can't convert"
    ),
    convert_timestamp_nanos_to_timestamptz_nanos: (
        Datum::timestamp_nanos(12345) => TimestamptzNs,
        "Can't convert"
    ),
    convert_timestamptz_nanos_to_timestamp_nanos: (
        Datum::timestamptz_nanos(12345) => TimestampNs,
        "Can't convert"
    ),
    // Out of range
    convert_date_to_timestamp_above_max: (
        Datum::date(106_751_992) => Timestamp,
        "out of range"
    ),
    convert_date_to_timestamp_below_min: (
        Datum::date(-106_751_992) => Timestamp,
        "out of range"
    ),
    convert_date_to_timestamp_nanos_above_max: (
        Datum::date(106_752) => TimestampNs,
        "out of range"
    ),
    convert_date_to_timestamp_nanos_below_min: (
        Datum::date(-106_752) => TimestampNs,
        "out of range"
    ),
    convert_timestamp_micros_to_timestamp_nanos_above_max: (
        Datum::timestamp_micros(9_223_372_036_854_776) => TimestampNs,
        "out of range"
    ),
    convert_timestamp_micros_to_timestamp_nanos_below_min: (
        Datum::timestamp_micros(-9_223_372_036_854_776) => TimestampNs,
        "out of range"
    ),
    convert_timestamptz_micros_to_timestamptz_nanos_above_max: (
        Datum::timestamptz_micros(9_223_372_036_854_776) => TimestamptzNs,
        "out of range"
    ),
    convert_timestamptz_micros_to_timestamptz_nanos_below_min: (
        Datum::timestamptz_micros(-9_223_372_036_854_776) => TimestamptzNs,
        "out of range"
    ),
}

#[test]
fn test_iceberg_float_order() {
    // Test float ordering
    let float_values = vec![
        Datum::float(f32::NAN),
        Datum::float(-f32::NAN),
        Datum::float(f32::MAX),
        Datum::float(f32::MIN),
        Datum::float(f32::INFINITY),
        Datum::float(-f32::INFINITY),
        Datum::float(1.0_f32),
        Datum::float(-1.0_f32),
        Datum::float(0.0_f32),
        Datum::float(-0.0_f32),
    ];

    let mut float_sorted = float_values.clone();
    float_sorted.sort_by(|a, b| a.partial_cmp(b).unwrap());

    let float_expected = vec![
        Datum::float(-f32::NAN),
        Datum::float(-f32::INFINITY),
        Datum::float(f32::MIN),
        Datum::float(-1.0_f32),
        Datum::float(-0.0_f32),
        Datum::float(0.0_f32),
        Datum::float(1.0_f32),
        Datum::float(f32::MAX),
        Datum::float(f32::INFINITY),
        Datum::float(f32::NAN),
    ];

    assert_eq!(float_sorted, float_expected);

    // Test double ordering
    let double_values = vec![
        Datum::double(f64::NAN),
        Datum::double(-f64::NAN),
        Datum::double(f64::INFINITY),
        Datum::double(-f64::INFINITY),
        Datum::double(f64::MAX),
        Datum::double(f64::MIN),
        Datum::double(1.0),
        Datum::double(-1.0),
        Datum::double(0.0),
        Datum::double(-0.0),
    ];

    let mut double_sorted = double_values.clone();
    double_sorted.sort_by(|a, b| a.partial_cmp(b).unwrap());

    let double_expected = vec![
        Datum::double(-f64::NAN),
        Datum::double(-f64::INFINITY),
        Datum::double(f64::MIN),
        Datum::double(-1.0),
        Datum::double(-0.0),
        Datum::double(0.0),
        Datum::double(1.0),
        Datum::double(f64::MAX),
        Datum::double(f64::INFINITY),
        Datum::double(f64::NAN),
    ];

    assert_eq!(double_sorted, double_expected);
}

#[test]
fn test_negative_zero_less_than_positive_zero() {
    {
        let neg_zero = Datum::float(-0.0_f32);
        let pos_zero = Datum::float(0.0_f32);

        assert_eq!(
            neg_zero.partial_cmp(&pos_zero),
            Some(std::cmp::Ordering::Less),
            "IEEE 754 totalOrder requires -0.0 < +0.0 on F32"
        );
    }

    {
        let neg_zero = Datum::double(-0.0);
        let pos_zero = Datum::double(0.0);

        assert_eq!(
            neg_zero.partial_cmp(&pos_zero),
            Some(std::cmp::Ordering::Less),
            "IEEE 754 totalOrder requires -0.0 < +0.0 on F64"
        );
    }
}

#[test]
fn test_signed_zero_literals_are_distinct() {
    for (neg_zero, pos_zero) in [
        (
            PrimitiveLiteral::Float(OrderedFloat(-0.0)),
            PrimitiveLiteral::Float(OrderedFloat(0.0)),
        ),
        (
            PrimitiveLiteral::Double(OrderedFloat(-0.0)),
            PrimitiveLiteral::Double(OrderedFloat(0.0)),
        ),
    ] {
        assert_ne!(neg_zero, pos_zero);
        assert_eq!(
            neg_zero.partial_cmp(&pos_zero),
            Some(std::cmp::Ordering::Less)
        );
        assert_eq!(HashSet::from([neg_zero, pos_zero]).len(), 2);
    }

    assert_ne!(Datum::float(-0.0_f32), Datum::float(0.0_f32));
    assert_ne!(Datum::double(-0.0), Datum::double(0.0));

    // A partition tuple is a `Struct`, which the partitioned writers use as a map key.
    let partitions = HashSet::from([
        Struct::from_iter([Some(Literal::double(-0.0))]),
        Struct::from_iter([Some(Literal::double(0.0))]),
    ]);
    assert_eq!(partitions.len(), 2);
}

#[test]
fn test_nan_literals_are_equal() {
    for (nan, other_nan) in [
        (
            PrimitiveLiteral::Float(OrderedFloat(f32::NAN)),
            PrimitiveLiteral::Float(OrderedFloat(-f32::NAN)),
        ),
        (
            PrimitiveLiteral::Double(OrderedFloat(f64::NAN)),
            PrimitiveLiteral::Double(OrderedFloat(-f64::NAN)),
        ),
    ] {
        assert_eq!(nan, other_nan);
        assert_eq!(nan.partial_cmp(&other_nan), Some(std::cmp::Ordering::Equal));
        assert_eq!(HashSet::from([nan, other_nan]).len(), 1);
    }
}

#[test]
fn test_primitive_literal_eq_across_variants() {
    assert_eq!(PrimitiveLiteral::AboveMax, PrimitiveLiteral::AboveMax);
    assert_eq!(PrimitiveLiteral::BelowMin, PrimitiveLiteral::BelowMin);
    assert_ne!(PrimitiveLiteral::AboveMax, PrimitiveLiteral::BelowMin);
    assert_ne!(PrimitiveLiteral::Int(1), PrimitiveLiteral::Long(1));
}

/// Test Date deserialization from JSON as number (days since epoch).
///
/// This reproduces the scenario from Iceberg Java's TestAddFilesProcedure where:
/// - Date partition columns have initial_default values in manifests
/// - These values are serialized as days since epoch (e.g., 18628 for 2021-01-01)
/// - The JSON schema includes: {"type":"date","initial-default":18628}
///
/// Prior to this fix, Date values in JSON were only parsed from String format ("2021-01-01"),
/// causing initial_default values to be lost during schema deserialization.
///
/// This test ensures both formats are supported:
/// - String format: "2021-01-01" (used in table metadata)
/// - Number format: 18628 (used in initial-default values from add_files)
///
/// See: Iceberg Java TestAddFilesProcedure.addDataPartitionedByDateToPartitioned()
#[test]
fn test_date_from_json_as_number() {
    use serde_json::json;

    // Test Date as number (days since epoch) - used in initial-default from add_files
    let date_number = json!(18628); // 2021-01-01 is 18628 days since 1970-01-01
    let result = Literal::try_from_json(date_number, &Primitive(PrimitiveType::Date)).unwrap();
    assert_eq!(
        result,
        Some(Literal::Primitive(PrimitiveLiteral::Int(18628)))
    );

    // Test Date as string - traditional format
    let date_string = json!("2021-01-01");
    let result = Literal::try_from_json(date_string, &Primitive(PrimitiveType::Date)).unwrap();
    assert_eq!(
        result,
        Some(Literal::Primitive(PrimitiveLiteral::Int(18628)))
    );

    // Both formats should produce the same Literal value
}

#[test]
fn test_decimal_from_str_rejects_non_finite_values() {
    for input in [
        "NaN",
        "nan",
        "NAN",
        "Inf",
        "inf",
        "+Inf",
        "-Inf",
        "Infinity",
        "+Infinity",
        "-Infinity",
        "infinity",
        "INFINITY",
    ] {
        assert_eq!(
            Datum::decimal_from_str(input).unwrap_err().kind(),
            ErrorKind::DataInvalid,
            "{input}"
        );
        assert_eq!(
            Literal::decimal_from_str(input).unwrap_err().kind(),
            ErrorKind::DataInvalid,
            "{input}"
        );
    }
}

#[test]
fn test_decimal_constructors_reject_non_finite_values() {
    for value in [Decimal::NAN, Decimal::INFINITY, Decimal::NEG_INFINITY] {
        assert_eq!(
            Datum::decimal(value).unwrap_err().kind(),
            ErrorKind::DataInvalid
        );
        assert_eq!(
            Datum::decimal_with_precision(value, 9).unwrap_err().kind(),
            ErrorKind::DataInvalid
        );
    }
}

#[test]
fn test_decimal_from_json_rejects_non_finite_values() {
    let decimal_type = Type::decimal(9, 2).unwrap();
    for input in ["NaN", "Infinity", "-Infinity"] {
        assert_eq!(
            Literal::try_from_json(JsonValue::String(input.to_string()), &decimal_type)
                .unwrap_err()
                .kind(),
            ErrorKind::DataInvalid,
            "{input}"
        );
    }
}

#[test]
fn test_decimal_from_json_rejects_values_that_round_to_scale() {
    for (input, decimal_type) in [
        ("14.205", Type::decimal(9, 2).unwrap()),
        ("-14.205", Type::decimal(9, 2).unwrap()),
        ("14.2051", Type::decimal(9, 2).unwrap()),
        ("0.001", Type::decimal(9, 2).unwrap()),
        ("-0.001", Type::decimal(9, 2).unwrap()),
        ("14.5", Type::decimal(9, 0).unwrap()),
        ("1.4205E1", Type::decimal(9, 2).unwrap()),
        ("1E-3", Type::decimal(9, 2).unwrap()),
        (
            "1234567890123456789012345678.12345678901",
            Type::decimal(38, 10).unwrap(),
        ),
    ] {
        assert_eq!(
            Literal::try_from_json(JsonValue::String(input.to_string()), &decimal_type)
                .unwrap_err()
                .kind(),
            ErrorKind::DataInvalid,
            "{input}"
        );
    }
}

#[test]
fn test_decimal_from_json_rescales_without_changing_value() {
    for (input, decimal_type, mantissa) in [
        ("14.20", Type::decimal(9, 2).unwrap(), 1420),
        ("14.2", Type::decimal(9, 2).unwrap(), 1420),
        ("14", Type::decimal(9, 2).unwrap(), 1400),
        ("14.2000", Type::decimal(9, 2).unwrap(), 1420),
        ("-14.200", Type::decimal(9, 2).unwrap(), -1420),
        ("-0", Type::decimal(9, 2).unwrap(), 0),
        ("0.000", Type::decimal(9, 2).unwrap(), 0),
        ("14.0", Type::decimal(9, 0).unwrap(), 14),
        ("1.42E1", Type::decimal(9, 2).unwrap(), 1420),
        ("2E+2", Type::decimal(9, 2).unwrap(), 20000),
        (
            "1234567890123456789012345678.1234567890",
            Type::decimal(38, 10).unwrap(),
            12345678901234567890123456781234567890,
        ),
    ] {
        assert_eq!(
            Literal::try_from_json(JsonValue::String(input.to_string()), &decimal_type).unwrap(),
            Some(Literal::Primitive(PrimitiveLiteral::Int128(mantissa))),
            "{input}"
        );
    }
}

#[test]
fn test_decimal_constructors_accept_finite_values() {
    for (input, mantissa, scale) in [
        ("0", 0, 0),
        ("-0", 0, 0),
        ("0.00", 0, 2),
        ("-0.00", 0, 2),
        ("123.45", 12345, 2),
        ("-123.45", -12345, 2),
    ] {
        let datum = Datum::decimal_from_str(input).unwrap();
        assert_eq!(datum.literal(), &PrimitiveLiteral::Int128(mantissa));
        assert_eq!(datum.data_type(), &PrimitiveType::Decimal {
            precision: 38,
            scale,
        });
        assert_eq!(
            Literal::decimal_from_str(input).unwrap(),
            Literal::decimal(mantissa)
        );
        let value = Decimal::from_str(input, fastnum::decimal::Context::default()).unwrap();
        assert_eq!(Datum::decimal(value).unwrap(), datum);
        let datum = Datum::decimal_with_precision(value, 9).unwrap();
        assert_eq!(datum.literal(), &PrimitiveLiteral::Int128(mantissa));
        assert_eq!(datum.data_type(), &PrimitiveType::Decimal {
            precision: 9,
            scale,
        });
    }
}

#[test]
fn test_datum_to_decimal_narrows_precision_when_scale_matches() {
    let target_type = Primitive(PrimitiveType::Decimal {
        precision: 9,
        scale: 2,
    });
    let datum = Datum::decimal_from_str("123.45").unwrap();

    let converted = datum.to(&target_type).unwrap();

    assert_eq!(converted.data_type(), &PrimitiveType::Decimal {
        precision: 9,
        scale: 2,
    });
    assert_eq!(converted.literal(), &PrimitiveLiteral::Int128(12345));
}

#[test]
fn test_datum_to_decimal_widens_precision_when_scale_matches() {
    let target_type = Primitive(PrimitiveType::Decimal {
        precision: 38,
        scale: 2,
    });
    let datum = Datum::decimal_with_precision(decimal_from_i128_with_scale(12345, 2), 9).unwrap();

    let converted = datum.to(&target_type).unwrap();

    assert_eq!(converted.data_type(), &PrimitiveType::Decimal {
        precision: 38,
        scale: 2,
    });
    assert_eq!(converted.literal(), &PrimitiveLiteral::Int128(12345));
}

#[test]
fn test_datum_to_decimal_accepts_zero_mantissa() {
    let target_type = Primitive(PrimitiveType::Decimal {
        precision: 1,
        scale: 0,
    });
    let datum = Datum::decimal_with_precision(decimal_from_i128_with_scale(0, 0), 9).unwrap();

    let converted = datum.to(&target_type).unwrap();

    assert_eq!(converted.data_type(), &PrimitiveType::Decimal {
        precision: 1,
        scale: 0,
    });
    assert_eq!(converted.literal(), &PrimitiveLiteral::Int128(0));
}

#[test]
fn test_datum_to_decimal_accepts_negative_mantissa() {
    let target_type = Primitive(PrimitiveType::Decimal {
        precision: 2,
        scale: 1,
    });
    let datum = Datum::decimal_from_str("-1.5").unwrap();

    let converted = datum.to(&target_type).unwrap();

    assert_eq!(converted.data_type(), &PrimitiveType::Decimal {
        precision: 2,
        scale: 1,
    });
    assert_eq!(converted.literal(), &PrimitiveLiteral::Int128(-15));
}

#[test]
fn test_datum_to_decimal_rejects_precision_too_narrow() {
    let target_type = Primitive(PrimitiveType::Decimal {
        precision: 1,
        scale: 1,
    });
    let datum = Datum::decimal_from_str("1.5").unwrap();

    let result = datum.to(&target_type);

    assert!(result.is_err(), "expect error but got {result:?}");
    assert_eq!(result.unwrap_err().kind(), ErrorKind::DataInvalid);
}

#[test]
fn test_datum_to_decimal_rejects_value_that_fits_storage_bytes_but_not_precision() {
    let target_type = Primitive(PrimitiveType::Decimal {
        precision: 1,
        scale: 1,
    });
    let datum = Datum::decimal_from_str("4.2").unwrap();

    let result = datum.to(&target_type);

    assert!(result.is_err(), "expect error but got {result:?}");
    assert_eq!(result.unwrap_err().kind(), ErrorKind::DataInvalid);
}

#[test]
fn test_datum_to_decimal_accepts_single_digit_mantissa_for_precision_one() {
    let target_type = Primitive(PrimitiveType::Decimal {
        precision: 1,
        scale: 1,
    });
    let datum = Datum::decimal_from_str("0.5").unwrap();

    let converted = datum.to(&target_type).unwrap();

    assert_eq!(converted.data_type(), &PrimitiveType::Decimal {
        precision: 1,
        scale: 1,
    });
    assert_eq!(converted.literal(), &PrimitiveLiteral::Int128(5));
}

#[test]
fn test_datum_decimal_with_precision_rejects_value_that_exceeds_digit_precision() {
    let result = Datum::decimal_with_precision(decimal_from_i128_with_scale(42, 2), 1);

    assert!(result.is_err(), "expect error but got {result:?}");
    assert_eq!(result.unwrap_err().kind(), ErrorKind::DataInvalid);
}

#[test]
fn test_datum_decimal_with_precision_accepts_value_that_fits_digit_precision() {
    let datum = Datum::decimal_with_precision(decimal_from_i128_with_scale(5, 1), 1).unwrap();

    assert_eq!(datum.data_type(), &PrimitiveType::Decimal {
        precision: 1,
        scale: 1,
    });
    assert_eq!(datum.literal(), &PrimitiveLiteral::Int128(5));
}

#[test]
fn test_datum_decimal_from_mantissa_accepts_values_that_fit_the_precision() {
    let max_38 = 10i128.pow(38) - 1;
    for (mantissa, precision) in [(99_999, 5), (-99_999, 5), (max_38, 38), (-max_38, 38)] {
        assert_eq!(
            Datum::decimal_from_mantissa(mantissa, precision, 2).unwrap(),
            Datum::new(
                PrimitiveType::Decimal {
                    precision,
                    scale: 2
                },
                PrimitiveLiteral::Int128(mantissa),
            )
        );
    }
}

#[test]
fn test_datum_decimal_from_mantissa_rejects_values_too_large_for_the_precision() {
    let errors = [100_000, -100_000].map(|mantissa| {
        Datum::decimal_from_mantissa(mantissa, 5, 2)
            .unwrap_err()
            .to_string()
    });

    assert_eq!(errors, [
        "DataInvalid => Decimal value 1000.00 is too large for precision 5",
        "DataInvalid => Decimal value -1000.00 is too large for precision 5",
    ]);
}

#[test]
fn test_datum_decimal_from_mantissa_rejects_invalid_precisions() {
    let errors = [0, 39].map(|precision| {
        Datum::decimal_from_mantissa(1, precision, 2)
            .unwrap_err()
            .to_string()
    });

    assert_eq!(errors, [
        "DataInvalid => Decimal precision must be greater than zero",
        "DataInvalid => Decimals with precision larger than 38 are not supported: 39",
    ]);
}

#[test]
fn test_datum_to_decimal_rejects_scale_change() {
    let target_type = Primitive(PrimitiveType::Decimal {
        precision: 9,
        scale: 3,
    });
    let datum = Datum::decimal_from_str("123.45").unwrap();

    let result = datum.to(&target_type);
    assert!(result.is_err(), "expect error but got {result:?}");

    let err = result.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::DataInvalid);
    assert!(
        err.to_string()
            .contains("Decimal scale conversion is not supported")
    );
}

#[test]
fn test_raw_literal_project_by_name_reorders_and_fills_fields() {
    let written = StructType::new(vec![
        NestedField::required(1, "a", Primitive(PrimitiveType::Int)).into(),
        NestedField::optional(2, "b", Primitive(PrimitiveType::Int)).into(),
        NestedField::optional(3, "extra", Primitive(PrimitiveType::Int)).into(),
    ]);
    let raw = RawLiteral::try_from(
        Literal::Struct(Struct::from_iter([
            Some(Literal::int(1)),
            Some(Literal::int(2)),
            Some(Literal::int(3)),
        ])),
        &Type::Struct(written),
    )
    .unwrap();
    let expected = StructType::new(vec![
        NestedField::optional(4, "c", Primitive(PrimitiveType::Int)).into(),
        NestedField::optional(2, "b", Primitive(PrimitiveType::Int)).into(),
        NestedField::required(1, "a", Primitive(PrimitiveType::Int)).into(),
    ]);

    let projected = raw
        .project_by_name(&expected)
        .unwrap()
        .try_into(&Type::Struct(expected))
        .unwrap();

    assert_eq!(
        projected,
        Some(Literal::Struct(Struct::from_iter([
            None,
            Some(Literal::int(2)),
            Some(Literal::int(1)),
        ])))
    );
}

#[test]
fn test_raw_literal_project_by_name_rejects_missing_required_field() {
    let written = StructType::new(vec![
        NestedField::optional(1, "a", Primitive(PrimitiveType::Int)).into(),
    ]);
    let raw = RawLiteral::try_from(
        Literal::Struct(Struct::from_iter([Some(Literal::int(1))])),
        &Type::Struct(written),
    )
    .unwrap();
    let expected = StructType::new(vec![
        NestedField::optional(1, "a", Primitive(PrimitiveType::Int)).into(),
        NestedField::required(2, "b", Primitive(PrimitiveType::Int)).into(),
    ]);

    let err = raw.project_by_name(&expected).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::DataInvalid);
}

/// Expected values are the output of Java's `Double.toString` / `Float.toString` (JDK 21).
#[test]
fn test_datum_to_human_string_float_matches_java() {
    let double = |value: f64| Datum::double(value).to_human_string();
    assert_eq!(double(1.0), "1.0");
    assert_eq!(double(100.0), "100.0");
    assert_eq!(double(0.0), "0.0");
    assert_eq!(double(-0.0), "-0.0");
    assert_eq!(double(1.5), "1.5");
    assert_eq!(double(0.001), "0.001");
    assert_eq!(double(9999999.0), "9999999.0");
    assert_eq!(double(1.0e7), "1.0E7");
    assert_eq!(double(1.0e-5), "1.0E-5");
    assert_eq!(double(1.23456789e20), "1.23456789E20");
    assert_eq!(double(1.0e23), "1.0E23");
    assert_eq!(double(f64::INFINITY), "Infinity");
    assert_eq!(double(f64::NEG_INFINITY), "-Infinity");
    assert_eq!(double(f64::NAN), "NaN");
    assert_eq!(double(f64::MAX), "1.7976931348623157E308");
    // Java uses at least two significant digits.
    assert_eq!(double(f64::from_bits(1)), "4.9E-324");
    // Halfway between two 17-digit decimals: Java picks the even one.
    assert_eq!(double(2f64.powi(-25)), "2.9802322387695312E-8");

    let float = |value: f32| Datum::float(value).to_human_string();
    assert_eq!(float(1.0), "1.0");
    assert_eq!(float(-0.0), "-0.0");
    assert_eq!(float(0.1), "0.1");
    assert_eq!(float(1.0e7), "1.0E7");
    assert_eq!(float(f32::NEG_INFINITY), "-Infinity");
    assert_eq!(float(f32::from_bits(1)), "1.4E-45");
    // 2097152.25, halfway between 2097152.2 and 2097152.3.
    assert_eq!(float(f32::from_bits(0x4a00_0001)), "2097152.2");
}

#[test]
fn test_datum_promote_date() {
    // 2024-01-02 is 19_724 days after the epoch. Day 106_751 fits in timestamp_ns;
    // 106_752 overflows (~292 years from the epoch).
    let ok_cases = [
        (
            19_724,
            PrimitiveType::Timestamp,
            Some(Datum::timestamp_micros(19_724 * 86_400_000_000)),
        ),
        (
            19_724,
            PrimitiveType::TimestampNs,
            Some(Datum::timestamp_nanos(19_724 * 86_400_000_000_000)),
        ),
        (
            -1,
            PrimitiveType::Timestamp,
            Some(Datum::timestamp_micros(-86_400_000_000)),
        ),
        // Timestamps with a zone are not a valid promotion target for a date.
        (19_724, PrimitiveType::Timestamptz, None),
        (
            106_751,
            PrimitiveType::TimestampNs,
            Some(Datum::timestamp_nanos(106_751 * 86_400_000_000_000)),
        ),
        (
            376_200,
            PrimitiveType::Timestamp,
            Some(Datum::timestamp_micros(376_200 * 86_400_000_000)),
        ),
    ];
    for (days, target, want) in ok_cases {
        assert_eq!(
            Datum::date(days).promote_to(&target).unwrap(),
            want,
            "date({days}) -> {target:?}"
        );
    }

    for (days, target) in [
        (106_752, PrimitiveType::TimestampNs),
        (376_200, PrimitiveType::TimestampNs),
        (i32::MAX, PrimitiveType::Timestamp),
    ] {
        assert_eq!(
            Datum::date(days).promote_to(&target).unwrap_err().kind(),
            ErrorKind::DataInvalid,
            "date({days}) -> {target:?}"
        );
    }

    assert_eq!(
        Datum::int(5).promote_to(&PrimitiveType::Timestamp).unwrap(),
        None,
        "int must not promote as a date"
    );
}

#[test]
fn avro_bytes_timestamp_from_date() {
    // Under a timestamp / timestamp_ns schema, a 4-byte bound is a date (days from
    // the epoch) and must decode to midnight of that day.
    let days = 19_723_i32;
    let bytes = days.to_le_bytes().to_vec();
    check_avro_bytes_serde(
        bytes.clone(),
        Datum::timestamp_micros(i64::from(days) * 86_400_000_000),
        &PrimitiveType::Timestamp,
    );
    check_avro_bytes_serde(
        bytes,
        Datum::timestamp_nanos(i64::from(days) * 86_400_000_000_000),
        &PrimitiveType::TimestampNs,
    );
}
