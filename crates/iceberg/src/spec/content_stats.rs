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

//! Field IDs and types of the v4 `content_stats` struct in manifests.
//!
//! See the "Content Stats" section of the Iceberg table spec.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use crate::metadata_columns::{
    RESERVED_FIELD_ID_LAST_UPDATED_SEQUENCE_NUMBER, RESERVED_FIELD_ID_ROW_ID,
};
use crate::spec::{NestedField, PrimitiveType, Schema, StructType, Type};
use crate::{Error, ErrorKind, Result};

const NUM_RESERVED_FIELD_STATS_IDS: i32 = 200;
const METADATA_STATS_RANGE_START: i32 = 9_000;
const CONTENT_STATS_RANGE_START: i32 = 10_000;
const CONTENT_STATS_RANGE_END: i32 = 200_000_000;
/// Exclusive end of the table field IDs whose stats IDs fit in the content stats range.
const DATA_FIELD_ID_END: i32 =
    (CONTENT_STATS_RANGE_END - CONTENT_STATS_RANGE_START) / NUM_RESERVED_FIELD_STATS_IDS;

// TODO(#3513 task 10.1): use the `_last_updated_timestamp` metadata column once it exists.
const RESERVED_FIELD_ID_LAST_UPDATED_TIMESTAMP: i32 = i32::MAX - 109;

/// Reserved metadata field IDs and the base IDs of their stats structs.
const METADATA_BASE_IDS: [(i32, i32); 3] = [
    (RESERVED_FIELD_ID_LAST_UPDATED_SEQUENCE_NUMBER, 9_000),
    (RESERVED_FIELD_ID_ROW_ID, 9_200),
    (RESERVED_FIELD_ID_LAST_UPDATED_TIMESTAMP, 9_400),
];

pub(crate) const LOWER_BOUND_OFFSET: i32 = 1;
pub(crate) const UPPER_BOUND_OFFSET: i32 = 2;
pub(crate) const VALUE_COUNT_OFFSET: i32 = 3;
pub(crate) const NULL_VALUE_COUNT_OFFSET: i32 = 4;
pub(crate) const NAN_VALUE_COUNT_OFFSET: i32 = 5;
pub(crate) const TOTAL_BYTES_OFFSET: i32 = 6;

/// Offsets of `x`, `y`, `z` and `m` in the `geo_lower` struct.
pub(crate) const GEO_LOWER_OFFSETS: [i32; 4] = [10, 11, 12, 13];
/// Offsets of `x`, `y`, `z` and `m` in the `geo_upper` struct.
pub(crate) const GEO_UPPER_OFFSETS: [i32; 4] = [14, 15, 16, 17];

/// Returns the base ID of the stats struct for a table field ID, or `None` if the
/// field's stats cannot be stored in `content_stats`.
pub(crate) fn to_base_id(field_id: i32) -> Option<i32> {
    if (0..DATA_FIELD_ID_END).contains(&field_id) {
        return Some(CONTENT_STATS_RANGE_START + field_id * NUM_RESERVED_FIELD_STATS_IDS);
    }

    METADATA_BASE_IDS
        .iter()
        .find(|(id, _)| *id == field_id)
        .map(|(_, base_id)| *base_id)
}

/// Returns the table field ID that a stats struct ID or a stats field ID belongs to.
///
/// # Errors
///
/// `DataInvalid` if the ID is outside the stats ID ranges, and `FeatureUnsupported`
/// if it is in the metadata stats range but not assigned to a metadata field.
pub(crate) fn to_field_id(stats_id: i32) -> Result<i32> {
    check_stats_id(stats_id)?;

    if stats_id < CONTENT_STATS_RANGE_START {
        return METADATA_BASE_IDS
            .iter()
            .find(|(_, base_id)| {
                (*base_id..*base_id + NUM_RESERVED_FIELD_STATS_IDS).contains(&stats_id)
            })
            .map(|(id, _)| *id)
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::FeatureUnsupported,
                    format!("Unsupported metadata stats field ID: {stats_id}"),
                )
            });
    }

    Ok((stats_id - CONTENT_STATS_RANGE_START) / NUM_RESERVED_FIELD_STATS_IDS)
}

/// Returns the offset of a stats field within its stats struct, or 0 for the struct
/// itself.
///
/// # Errors
///
/// `DataInvalid` if the ID is outside the stats ID ranges.
pub(crate) fn stat_offset(stats_id: i32) -> Result<i32> {
    check_stats_id(stats_id)?;
    Ok(stats_id % NUM_RESERVED_FIELD_STATS_IDS)
}

fn check_stats_id(stats_id: i32) -> Result<()> {
    if (METADATA_STATS_RANGE_START..CONTENT_STATS_RANGE_END).contains(&stats_id) {
        Ok(())
    } else {
        Err(Error::new(
            ErrorKind::DataInvalid,
            format!("Invalid stats field ID: {stats_id}"),
        ))
    }
}

/// Returns the `content_stats` field that holds every stat for a table field, or
/// `None` if the field has no stats struct (structs, lists, maps, and field IDs
/// outside the stats ranges).
///
/// `null_value_count` is included for required fields too: the spec writes it for
/// optional fields only, but Java writes it for every field.
fn field_stats(field_id: i32, name: &str, field_type: &Type) -> Option<NestedField> {
    let base_id = to_base_id(field_id)?;
    let (is_floating_point, is_variable_length, is_geo) = match field_type {
        Type::Primitive(primitive) => (
            matches!(primitive, PrimitiveType::Float | PrimitiveType::Double),
            matches!(
                primitive,
                PrimitiveType::String
                    | PrimitiveType::Binary
                    | PrimitiveType::Geometry(_)
                    | PrimitiveType::Geography(_)
            ),
            matches!(
                primitive,
                PrimitiveType::Geometry(_) | PrimitiveType::Geography(_)
            ),
        ),
        Type::Variant(_) => (false, true, false),
        Type::Struct(_) | Type::List(_) | Type::Map(_) => return None,
    };

    let long = || Type::Primitive(PrimitiveType::Long);
    let (lower_type, upper_type) = if is_geo {
        (
            geo_bound(base_id, GEO_LOWER_OFFSETS),
            geo_bound(base_id, GEO_UPPER_OFFSETS),
        )
    } else {
        (field_type.clone(), field_type.clone())
    };

    // TODO(#3513 task 7.2): `vector` gets no bounds. TODO(#3513 task 7.1): `file` is
    // nested and gets no stats struct.
    let mut fields = vec![
        NestedField::optional(base_id + LOWER_BOUND_OFFSET, "lower_bound", lower_type),
        NestedField::optional(base_id + UPPER_BOUND_OFFSET, "upper_bound", upper_type),
        NestedField::optional(base_id + VALUE_COUNT_OFFSET, "value_count", long()),
        NestedField::optional(
            base_id + NULL_VALUE_COUNT_OFFSET,
            "null_value_count",
            long(),
        ),
    ];
    if is_floating_point {
        fields.push(NestedField::optional(
            base_id + NAN_VALUE_COUNT_OFFSET,
            "nan_value_count",
            long(),
        ));
    }
    if is_variable_length {
        fields.push(NestedField::optional(
            base_id + TOTAL_BYTES_OFFSET,
            "total_bytes",
            long(),
        ));
    }

    Some(NestedField::optional(
        base_id,
        name,
        StructType::new(fields.into_iter().map(Arc::new).collect()),
    ))
}

fn geo_bound(base_id: i32, [x, y, z, m]: [i32; 4]) -> Type {
    let double = || Type::Primitive(PrimitiveType::Double);
    Type::Struct(StructType::new(vec![
        Arc::new(NestedField::required(base_id + x, "x", double())),
        Arc::new(NestedField::required(base_id + y, "y", double())),
        Arc::new(NestedField::optional(base_id + z, "z", double())),
        Arc::new(NestedField::optional(base_id + m, "m", double())),
    ]))
}

/// Returns the `content_stats` type that reads every stat of the given table fields.
///
/// Stats structs follow the order of `field_ids`. IDs that are not in the schema,
/// that repeat, or whose field has no stats struct are skipped; so are fields inside
/// a list or a map. A field is named by its path joined with `_`, with each `.` in a
/// name replaced by `_`. Names that collide ignoring case get `_<field-id>` appended
/// until none collide, as iceberg-cpp does, so the type can be part of a schema.
pub(crate) fn stats_read_type(
    schema: &Schema,
    field_ids: impl IntoIterator<Item = i32>,
) -> StructType {
    let mut scalar_fields = HashMap::new();
    index_scalar_fields(schema.as_struct(), "", &mut scalar_fields);

    let mut seen = HashSet::new();
    let mut fields: Vec<(i32, NestedField)> = field_ids
        .into_iter()
        .filter(|id| seen.insert(*id))
        .filter_map(|id| {
            let (name, field_type) = scalar_fields.get(&id)?;
            field_stats(id, name, field_type).map(|stats| (id, stats))
        })
        .collect();
    make_names_unique(&mut fields);

    StructType::new(fields.into_iter().map(|(_, f)| Arc::new(f)).collect())
}

/// Appends `_<field-id>` to every name that collides with another ignoring case,
/// until no names collide.
fn make_names_unique(fields: &mut [(i32, NestedField)]) {
    loop {
        let mut counts: HashMap<String, usize> = HashMap::new();
        for (_, field) in fields.iter() {
            *counts.entry(field.name.to_lowercase()).or_default() += 1;
        }

        let mut renamed = false;
        for (field_id, field) in fields.iter_mut() {
            if counts[&field.name.to_lowercase()] > 1 {
                field.name = format!("{}_{field_id}", field.name);
                renamed = true;
            }
        }
        if !renamed {
            return;
        }
    }
}

/// Indexes the stats name and type of every field that is not a struct and not in a
/// list or a map.
fn index_scalar_fields<'a>(
    struct_type: &'a StructType,
    prefix: &str,
    index: &mut HashMap<i32, (String, &'a Type)>,
) {
    for field in struct_type.fields() {
        let name = format!("{prefix}{}", field.name.replace('.', "_"));
        match field.field_type.as_ref() {
            Type::Struct(inner) => index_scalar_fields(inner, &format!("{name}_"), index),
            Type::List(_) | Type::Map(_) => {}
            field_type => {
                index.insert(field.id, (name, field_type));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::geospatial::EdgeInterpolationAlgorithm;
    use crate::spec::{
        GeographyType, GeometryType, ListType, MapType, NestedFieldRef, VariantType,
    };

    fn opt(id: i32, name: &str, field_type: impl Into<Type>) -> NestedFieldRef {
        Arc::new(NestedField::optional(id, name, field_type))
    }

    fn req(id: i32, name: &str, field_type: impl Into<Type>) -> NestedFieldRef {
        Arc::new(NestedField::required(id, name, field_type))
    }

    fn long() -> Type {
        PrimitiveType::Long.into()
    }

    fn stats(base_id: i32, name: &str, fields: Vec<NestedFieldRef>) -> NestedFieldRef {
        opt(base_id, name, StructType::new(fields))
    }

    fn schema(fields: Vec<NestedFieldRef>) -> Schema {
        Schema::builder().with_fields(fields).build().unwrap()
    }

    #[test]
    fn test_to_base_id_for_data_fields() {
        assert_eq!(to_base_id(0), Some(10_000));
        assert_eq!(to_base_id(1), Some(10_200));
        assert_eq!(to_base_id(2), Some(10_400));
        assert_eq!(to_base_id(100), Some(30_000));
        assert_eq!(to_base_id(999_949), Some(199_999_800));
    }

    #[test]
    fn test_to_base_id_for_metadata_fields() {
        assert_eq!(
            to_base_id(RESERVED_FIELD_ID_LAST_UPDATED_SEQUENCE_NUMBER),
            Some(9_000)
        );
        assert_eq!(to_base_id(RESERVED_FIELD_ID_ROW_ID), Some(9_200));
        assert_eq!(to_base_id(2_147_483_538), Some(9_400));
    }

    #[test]
    fn test_to_base_id_without_stats_range() {
        for field_id in [
            999_950,
            -1,
            i32::MIN,
            i32::MAX,
            crate::metadata_columns::RESERVED_FIELD_ID_FILE,
        ] {
            assert_eq!(to_base_id(field_id), None, "field ID {field_id}");
        }
    }

    #[test]
    fn test_to_field_id_for_data_stats() {
        assert_eq!(to_field_id(10_000).unwrap(), 0);
        assert_eq!(to_field_id(10_200).unwrap(), 1);
        assert_eq!(to_field_id(10_401).unwrap(), 2);
        assert_eq!(to_field_id(30_000).unwrap(), 100);
        assert_eq!(to_field_id(199_999_800).unwrap(), 999_949);
        assert_eq!(to_field_id(199_999_999).unwrap(), 999_949);
    }

    #[test]
    fn test_to_field_id_for_metadata_stats() {
        let seq = RESERVED_FIELD_ID_LAST_UPDATED_SEQUENCE_NUMBER;
        let row_id = RESERVED_FIELD_ID_ROW_ID;
        let timestamp = 2_147_483_538;
        for (stats_id, field_id) in [
            (9_000, seq),
            (9_199, seq),
            (9_200, row_id),
            (9_399, row_id),
            (9_400, timestamp),
            (9_599, timestamp),
        ] {
            assert_eq!(
                to_field_id(stats_id).unwrap(),
                field_id,
                "stats ID {stats_id}"
            );
        }
    }

    #[test]
    fn test_to_field_id_unassigned_metadata_stats() {
        for stats_id in [9_600, 9_999] {
            let err = to_field_id(stats_id).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::FeatureUnsupported);
            assert_eq!(
                err.message(),
                format!("Unsupported metadata stats field ID: {stats_id}")
            );
            assert_eq!(stat_offset(stats_id).unwrap(), stats_id % 200);
        }
    }

    #[test]
    fn test_stats_id_outside_range_is_invalid() {
        for stats_id in [200_000_000, 200_000_001, 8_999, 0, -1, i32::MIN, i32::MAX] {
            for result in [to_field_id(stats_id), stat_offset(stats_id)] {
                let err = result.unwrap_err();
                assert_eq!(err.kind(), ErrorKind::DataInvalid);
                assert_eq!(err.message(), format!("Invalid stats field ID: {stats_id}"));
            }
        }
    }

    #[test]
    fn test_stat_offset() {
        assert_eq!(stat_offset(9_000).unwrap(), 0);
        assert_eq!(stat_offset(9_417).unwrap(), 17);
        assert_eq!(stat_offset(10_000).unwrap(), 0);
        assert_eq!(stat_offset(10_201).unwrap(), 1);
        assert_eq!(stat_offset(10_211).unwrap(), 11);
        assert_eq!(stat_offset(10_399).unwrap(), 199);
        assert_eq!(stat_offset(10_400).unwrap(), 0);
        assert_eq!(stat_offset(199_999_999).unwrap(), 199);
    }

    #[test]
    fn test_field_stats_for_each_primitive_type() {
        let geometry = PrimitiveType::Geometry(GeometryType::new(None).unwrap());
        let geography = PrimitiveType::Geography(
            GeographyType::new(
                Some("srid:4269".to_string()),
                EdgeInterpolationAlgorithm::default(),
            )
            .unwrap(),
        );
        let fixed_width = [
            PrimitiveType::Boolean,
            PrimitiveType::Int,
            PrimitiveType::Long,
            PrimitiveType::Decimal {
                precision: 9,
                scale: 2,
            },
            PrimitiveType::Date,
            PrimitiveType::Time,
            PrimitiveType::Timestamp,
            PrimitiveType::Timestamptz,
            PrimitiveType::TimestampNs,
            PrimitiveType::TimestamptzNs,
            PrimitiveType::Uuid,
            PrimitiveType::Fixed(16),
            PrimitiveType::Unknown,
        ];

        let counts = || {
            vec![
                opt(30_003, "value_count", long()),
                opt(30_004, "null_value_count", long()),
            ]
        };
        let with_bounds = |bound_type: Type, extra: Vec<NestedFieldRef>| {
            let mut fields = vec![
                opt(30_001, "lower_bound", bound_type.clone()),
                opt(30_002, "upper_bound", bound_type),
            ];
            fields.extend(counts());
            fields.extend(extra);
            fields
        };
        let nan_count = || vec![opt(30_005, "nan_value_count", long())];
        let total_bytes = || vec![opt(30_006, "total_bytes", long())];

        let mut cases: Vec<(Type, Vec<NestedFieldRef>)> = fixed_width
            .into_iter()
            .map(|t| {
                let t = Type::Primitive(t);
                (t.clone(), with_bounds(t, vec![]))
            })
            .collect();
        for t in [PrimitiveType::Float, PrimitiveType::Double] {
            cases.push((t.clone().into(), with_bounds(t.into(), nan_count())));
        }
        for t in [PrimitiveType::String, PrimitiveType::Binary] {
            cases.push((t.clone().into(), with_bounds(t.into(), total_bytes())));
        }
        let variant = Type::Variant(VariantType);
        cases.push((variant.clone(), with_bounds(variant, total_bytes())));

        let double = || Type::Primitive(PrimitiveType::Double);
        let geo_lower = StructType::new(vec![
            req(30_010, "x", double()),
            req(30_011, "y", double()),
            opt(30_012, "z", double()),
            opt(30_013, "m", double()),
        ]);
        let geo_upper = StructType::new(vec![
            req(30_014, "x", double()),
            req(30_015, "y", double()),
            opt(30_016, "z", double()),
            opt(30_017, "m", double()),
        ]);
        for t in [geometry, geography] {
            let mut fields = vec![
                opt(30_001, "lower_bound", geo_lower.clone()),
                opt(30_002, "upper_bound", geo_upper.clone()),
            ];
            fields.extend(counts());
            fields.extend(total_bytes());
            cases.push((t.into(), fields));
        }

        for (field_type, fields) in cases {
            assert_eq!(
                field_stats(100, "col", &field_type).map(Arc::new),
                Some(stats(30_000, "col", fields)),
                "type {field_type}"
            );
        }
    }

    #[test]
    fn test_field_stats_none_for_nested_types_and_unassigned_ids() {
        let int = || Type::Primitive(PrimitiveType::Int);
        let nested = [
            Type::List(ListType::new(req(1, "element", int()))),
            Type::Map(MapType::new(req(1, "key", int()), opt(2, "value", int()))),
            Type::Struct(StructType::new(vec![req(1, "x", int())])),
        ];
        for field_type in nested {
            assert_eq!(field_stats(100, "col", &field_type), None);
        }
        for field_id in [999_950, -1, i32::MAX] {
            assert_eq!(field_stats(field_id, "col", &int()), None);
        }
    }

    #[test]
    fn test_field_stats_at_range_bounds() {
        let int = Type::Primitive(PrimitiveType::Int);
        let fields_for = |base_id: i32| {
            vec![
                opt(base_id + 1, "lower_bound", int.clone()),
                opt(base_id + 2, "upper_bound", int.clone()),
                opt(base_id + 3, "value_count", long()),
                opt(base_id + 4, "null_value_count", long()),
            ]
        };
        assert_eq!(
            field_stats(0, "first", &int).map(Arc::new),
            Some(stats(10_000, "first", fields_for(10_000)))
        );
        assert_eq!(
            field_stats(999_949, "last", &int).map(Arc::new),
            Some(stats(199_999_800, "last", fields_for(199_999_800)))
        );
    }

    #[test]
    fn test_stats_read_type_spec_example() {
        // The spec example, plus null_value_count for the required field, which Java
        // writes.
        let schema = schema(vec![
            req(2, "id", PrimitiveType::Int),
            opt(3, "data", PrimitiveType::String),
        ]);
        let expected = StructType::new(vec![
            stats(10_400, "id", vec![
                opt(10_401, "lower_bound", PrimitiveType::Int),
                opt(10_402, "upper_bound", PrimitiveType::Int),
                opt(10_403, "value_count", long()),
                opt(10_404, "null_value_count", long()),
            ]),
            stats(10_600, "data", vec![
                opt(10_601, "lower_bound", PrimitiveType::String),
                opt(10_602, "upper_bound", PrimitiveType::String),
                opt(10_603, "value_count", long()),
                opt(10_604, "null_value_count", long()),
                opt(10_606, "total_bytes", long()),
            ]),
        ]);

        assert_eq!(stats_read_type(&schema, [2, 3]), expected);
    }

    #[test]
    fn test_stats_read_type_subset_in_requested_order() {
        let schema = schema(vec![
            req(1, "id", PrimitiveType::Long),
            opt(2, "data", PrimitiveType::String),
            opt(3, "flag", PrimitiveType::Boolean),
        ]);
        let expected = StructType::new(vec![
            stats(10_600, "flag", vec![
                opt(10_601, "lower_bound", PrimitiveType::Boolean),
                opt(10_602, "upper_bound", PrimitiveType::Boolean),
                opt(10_603, "value_count", long()),
                opt(10_604, "null_value_count", long()),
            ]),
            stats(10_200, "id", vec![
                opt(10_201, "lower_bound", PrimitiveType::Long),
                opt(10_202, "upper_bound", PrimitiveType::Long),
                opt(10_203, "value_count", long()),
                opt(10_204, "null_value_count", long()),
            ]),
        ]);

        assert_eq!(stats_read_type(&schema, [3, 1, 3, 42]), expected);
    }

    #[test]
    fn test_stats_read_type_names_nested_struct_fields_by_path() {
        let schema = schema(vec![opt(
            1,
            "a",
            StructType::new(vec![
                req(
                    2,
                    "b",
                    StructType::new(vec![opt(3, "c", PrimitiveType::Date)]),
                ),
                opt(4, "d.e", PrimitiveType::Int),
            ]),
        )]);
        let bounded = |base_id: i32, name: &str, t: PrimitiveType| {
            stats(base_id, name, vec![
                opt(base_id + 1, "lower_bound", t.clone()),
                opt(base_id + 2, "upper_bound", t),
                opt(base_id + 3, "value_count", long()),
                opt(base_id + 4, "null_value_count", long()),
            ])
        };
        let expected = StructType::new(vec![
            bounded(10_600, "a_b_c", PrimitiveType::Date),
            bounded(10_800, "a_d_e", PrimitiveType::Int),
        ]);

        assert_eq!(stats_read_type(&schema, [1, 2, 3, 4]), expected);
    }

    #[test]
    fn test_stats_read_type_renames_colliding_names() {
        // iceberg-cpp's CollidingNames test, except that a top-level `c.d` stands
        // in for the nested `c.d`, which a Rust schema rejects next to it.
        let schema = schema(vec![
            opt(1, "a_b", PrimitiveType::Int),
            opt(
                2,
                "a",
                StructType::new(vec![opt(3, "b", PrimitiveType::Long)]),
            ),
            opt(4, "A_B", PrimitiveType::String),
            opt(5, "c.d", PrimitiveType::Int),
            opt(7, "c_d", PrimitiveType::Long),
            opt(8, "e", PrimitiveType::Int),
            opt(9, "c_d_5", PrimitiveType::Int),
        ]);
        let bounded = |field_id: i32, name: &str, t: PrimitiveType| {
            let base_id = to_base_id(field_id).unwrap();
            let mut fields = vec![
                opt(base_id + 1, "lower_bound", t.clone()),
                opt(base_id + 2, "upper_bound", t.clone()),
                opt(base_id + 3, "value_count", long()),
                opt(base_id + 4, "null_value_count", long()),
            ];
            if t == PrimitiveType::String {
                fields.push(opt(base_id + 6, "total_bytes", long()));
            }
            stats(base_id, name, fields)
        };
        let expected = StructType::new(vec![
            bounded(1, "a_b_1", PrimitiveType::Int),
            bounded(3, "a_b_3", PrimitiveType::Long),
            bounded(4, "A_B_4", PrimitiveType::String),
            bounded(5, "c_d_5_5", PrimitiveType::Int),
            bounded(7, "c_d_7", PrimitiveType::Long),
            bounded(8, "e", PrimitiveType::Int),
            bounded(9, "c_d_5_9", PrimitiveType::Int),
        ]);

        let read_type = stats_read_type(&schema, [1, 3, 4, 5, 7, 8, 9]);

        assert_eq!(read_type, expected);
        Schema::builder()
            .with_fields(vec![opt(146, "content_stats", read_type)])
            .build()
            .unwrap();
    }

    #[test]
    fn test_stats_read_type_skips_lists_maps_and_their_fields() {
        let point = || {
            StructType::new(vec![
                req(4, "x", PrimitiveType::Float),
                req(5, "y", PrimitiveType::Float),
            ])
        };
        let schema = schema(vec![
            opt(
                1,
                "tags",
                ListType::new(req(2, "element", PrimitiveType::String)),
            ),
            opt(3, "points", ListType::new(opt(6, "element", point()))),
            opt(
                7,
                "props",
                MapType::new(
                    req(8, "key", PrimitiveType::String),
                    opt(9, "value", PrimitiveType::String),
                ),
            ),
        ]);

        assert_eq!(stats_read_type(&schema, 1..=9), StructType::new(vec![]));
    }

    #[test]
    fn test_stats_read_type_empty_inputs() {
        let empty = StructType::new(vec![]);
        assert_eq!(stats_read_type(&schema(vec![]), [1, 2]), empty);
        assert_eq!(
            stats_read_type(&schema(vec![req(1, "id", PrimitiveType::Int)]), []),
            empty
        );
    }

    #[test]
    fn test_stats_read_type_skips_fields_outside_stats_range() {
        let schema = schema(vec![
            req(0, "zero", PrimitiveType::Int),
            req(999_950, "too_high", PrimitiveType::Int),
            opt(RESERVED_FIELD_ID_ROW_ID, "_row_id", PrimitiveType::Long),
        ]);
        let expected = StructType::new(vec![
            stats(10_000, "zero", vec![
                opt(10_001, "lower_bound", PrimitiveType::Int),
                opt(10_002, "upper_bound", PrimitiveType::Int),
                opt(10_003, "value_count", long()),
                opt(10_004, "null_value_count", long()),
            ]),
            stats(9_200, "_row_id", vec![
                opt(9_201, "lower_bound", PrimitiveType::Long),
                opt(9_202, "upper_bound", PrimitiveType::Long),
                opt(9_203, "value_count", long()),
                opt(9_204, "null_value_count", long()),
            ]),
        ]);

        assert_eq!(
            stats_read_type(&schema, [0, 999_950, RESERVED_FIELD_ID_ROW_ID]),
            expected
        );
    }
}
