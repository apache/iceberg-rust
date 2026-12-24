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

//! Strictly evaluates a bound predicate against Parquet Row Group metrics to prove
//! whether every row in the row group satisfies the predicate under Arrow `RowFilter`
//! (SQL three-valued null-dropping) semantics.

use std::collections::HashMap;

use fnv::FnvHashSet;
use parquet::basic::{
    ColumnOrder, ConvertedType, LogicalType, SortOrder, TimeUnit, Type as PhysicalType,
};
use parquet::file::metadata::{ColumnChunkMetaData, RowGroupMetaData};
use parquet::file::statistics::Statistics;
use parquet::schema::types::ColumnDescriptor;

use crate::arrow::{get_parquet_stat_max_as_datum, get_parquet_stat_min_as_datum};
use crate::expr::visitors::bound_predicate_visitor::{BoundPredicateVisitor, visit};
use crate::expr::{BoundPredicate, BoundReference};
use crate::spec::{Datum, PrimitiveLiteral, PrimitiveType, Schema};
use crate::{Error, ErrorKind, Result};

const IN_PREDICATE_LIMIT: usize = 200;
const ROWS_MUST_MATCH: Result<bool> = Ok(true);
const ROWS_MIGHT_NOT_MATCH: Result<bool> = Ok(false);

/// Strictly evaluates a NOT-rewritten [`BoundPredicate`] against a single Parquet row group's
/// column statistics.
///
/// Returns `Ok(true)` **only** when the statistics mathematically guarantee that every row in
/// the row group evaluates to `true` (kept) under [`crate::arrow::ArrowReader`]'s Arrow
/// `RowFilter`. Whenever statistics are missing, inexact (e.g., truncated or deprecated),
/// nullable, floating-point, or incompatible with the snapshot type, this evaluator
/// conservatively returns `Ok(false)` so the per-row filter remains active.
///
/// Note that skipping the scan predicate's `RowFilter` is independent of delete handling:
/// equality deletes are appended as separate `RowFilter` predicates after this check, and
/// positional deletes are applied via a separate `RowSelection`.
///
/// Unlike Iceberg's `StrictMetricsEvaluator` (which treats `NULL` as matching `!=` / `NOT IN`
/// for partition/manifest strictness), SQL/Parquet `RowFilter` drops rows where a comparison
/// evaluates to `NULL`. Therefore, all value comparisons—including `!=` and `NOT IN`—require
/// provably zero nulls (`max_def_level == 0` or `null_count == Some(0)`).
pub(crate) struct RowGroupStrictMetricsEvaluator<'a> {
    row_group_metadata: &'a RowGroupMetaData,
    column_orders: Option<&'a [ColumnOrder]>,
    iceberg_field_id_to_parquet_column_index: &'a HashMap<i32, usize>,
    snapshot_schema: &'a Schema,
}

impl<'a> RowGroupStrictMetricsEvaluator<'a> {
    fn new(
        row_group_metadata: &'a RowGroupMetaData,
        column_orders: Option<&'a [ColumnOrder]>,
        field_id_map: &'a HashMap<i32, usize>,
        snapshot_schema: &'a Schema,
    ) -> Self {
        Self {
            row_group_metadata,
            column_orders,
            iceberg_field_id_to_parquet_column_index: field_id_map,
            snapshot_schema,
        }
    }

    /// Returns `Ok(true)` if every row in `row_group_metadata` is proven to satisfy `filter`.
    pub(crate) fn eval(
        filter: &'a BoundPredicate,
        row_group_metadata: &'a RowGroupMetaData,
        column_orders: Option<&'a [ColumnOrder]>,
        field_id_map: &'a HashMap<i32, usize>,
        snapshot_schema: &'a Schema,
    ) -> Result<bool> {
        if row_group_metadata.num_rows() == 0 {
            return ROWS_MUST_MATCH;
        }
        if row_group_metadata.num_rows() < 0 {
            return ROWS_MIGHT_NOT_MATCH;
        }

        let mut evaluator = Self::new(
            row_group_metadata,
            column_orders,
            field_id_map,
            snapshot_schema,
        );
        visit(&mut evaluator, filter)
    }

    /// Returns `(parquet_column_index, column_chunk)` if `field_id` maps to a top-level,
    /// non-repeated Parquet column with one value per row in this row group.
    fn top_level_column(&self, field_id: i32) -> Option<(usize, &ColumnChunkMetaData)> {
        let parquet_column_index = *self
            .iceberg_field_id_to_parquet_column_index
            .get(&field_id)?;
        let column = self
            .row_group_metadata
            .columns()
            .get(parquet_column_index)?;
        let descr = column.column_descr();
        if descr.path().parts().len() != 1
            || descr.max_rep_level() != 0
            || column.num_values() != self.row_group_metadata.num_rows()
        {
            return None;
        }
        Some((parquet_column_index, column))
    }

    fn stats_for_field_id(&self, field_id: i32) -> Option<&Statistics> {
        self.top_level_column(field_id)?.1.statistics()
    }

    fn has_no_nulls(&self, field_id: i32) -> bool {
        let Some((_, column)) = self.top_level_column(field_id) else {
            return false;
        };
        let null_count = column.statistics().and_then(Statistics::null_count_opt);
        if column.column_descr().max_def_level() == 0 {
            return matches!(null_count, None | Some(0));
        }
        null_count == Some(0)
    }

    fn contains_nulls_only(&self, field_id: i32) -> bool {
        let Some((_, column)) = self.top_level_column(field_id) else {
            return false;
        };
        if column.column_descr().max_def_level() == 0 {
            return false;
        }
        column.statistics().and_then(Statistics::null_count_opt)
            == Some(self.row_group_metadata.num_rows() as u64)
    }

    /// Returns `(stats, primitive_type)` when `field_id` has non-null, non-deprecated,
    /// type-defined-ordered, compatible Parquet statistics suitable for exact bound comparisons.
    ///
    /// Conservatives:
    /// - Returns `None` for floating-point types because Parquet min/max excludes `NaN`, and
    ///   Arrow's `total_cmp` distinguishes `-0.0` from `+0.0` whereas Iceberg `Datum` does not.
    /// - Returns `None` for geospatial types (bounding boxes, not ordered values).
    /// - Returns `None` when Parquet `column_orders` is absent, `UNDEFINED`, or has an
    ///   unexpected sort order, when bounds use deprecated `min`/`max` fields, or when
    ///   physical/logical types are not allowlisted.
    fn comparable_non_null_stats(&self, field_id: i32) -> Option<(&Statistics, PrimitiveType)> {
        if !self.has_no_nulls(field_id) {
            return None;
        }
        let (col_idx, column) = self.top_level_column(field_id)?;
        let stats = column.statistics()?;
        if stats.is_min_max_deprecated() {
            return None;
        }

        let primitive_type = self
            .snapshot_schema
            .field_by_id(field_id)?
            .field_type
            .as_primitive_type()?;

        if !is_compatible_parquet_type(primitive_type, column.column_descr()) {
            return None;
        }

        let expected_order = expected_sort_order(primitive_type)?;
        if !matches!(
            self.column_orders.and_then(|orders| orders.get(col_idx)),
            Some(ColumnOrder::TYPE_DEFINED_ORDER(order)) if *order == expected_order
        ) {
            return None;
        }

        Some((stats, primitive_type.clone()))
    }

    /// Returns the exact lower bound for `field_id` if provably non-null and exact.
    /// In `parquet-rs`, absent `is_min_value_exact` flags default to `false` for byte arrays.
    fn exact_non_null_min(&self, field_id: i32) -> Option<Datum> {
        let (stats, primitive_type) = self.comparable_non_null_stats(field_id)?;
        if !stats.min_is_exact() {
            return None;
        }
        get_parquet_stat_min_as_datum(&primitive_type, stats)
            .ok()
            .flatten()
    }

    /// Returns the exact upper bound for `field_id` if provably non-null and exact.
    /// In `parquet-rs`, absent `is_max_value_exact` flags default to `false` for byte arrays.
    fn exact_non_null_max(&self, field_id: i32) -> Option<Datum> {
        let (stats, primitive_type) = self.comparable_non_null_stats(field_id)?;
        if !stats.max_is_exact() {
            return None;
        }
        get_parquet_stat_max_as_datum(&primitive_type, stats)
            .ok()
            .flatten()
    }

    fn exact_non_null_bounds(&self, field_id: i32) -> Option<(Option<Datum>, Option<Datum>)> {
        let (stats, primitive_type) = self.comparable_non_null_stats(field_id)?;
        let min = stats
            .min_is_exact()
            .then(|| {
                get_parquet_stat_min_as_datum(&primitive_type, stats)
                    .ok()
                    .flatten()
            })
            .flatten();
        let max = stats
            .max_is_exact()
            .then(|| {
                get_parquet_stat_max_as_datum(&primitive_type, stats)
                    .ok()
                    .flatten()
            })
            .flatten();
        Some((min, max))
    }

    fn visit_inequality(
        &mut self,
        reference: &BoundReference,
        datum: &Datum,
        cmp_fn: fn(&Datum, &Datum) -> bool,
        use_lower_bound: bool,
    ) -> Result<bool> {
        let field_id = reference.field().id;
        let bound = if use_lower_bound {
            self.exact_non_null_min(field_id)
        } else {
            self.exact_non_null_max(field_id)
        };

        if let Some(bound) = bound
            && cmp_fn(&bound, datum)
        {
            return ROWS_MUST_MATCH;
        }

        ROWS_MIGHT_NOT_MATCH
    }
}

/// Allowlist of Parquet physical/logical/converted type combinations whose raw statistics
/// match the Iceberg primitive type's ordering and representation.
fn is_compatible_parquet_type(primitive_type: &PrimitiveType, descr: &ColumnDescriptor) -> bool {
    let physical = descr.physical_type();
    let logical = descr.logical_type_ref();
    let converted = descr.converted_type();

    match primitive_type {
        PrimitiveType::Boolean => {
            physical == PhysicalType::BOOLEAN
                && logical.is_none()
                && converted == ConvertedType::NONE
        }
        PrimitiveType::Int => {
            physical == PhysicalType::INT32
                && match logical {
                    Some(LogicalType::Integer(int)) => int.is_signed,
                    None => matches!(
                        converted,
                        ConvertedType::NONE
                            | ConvertedType::INT_8
                            | ConvertedType::INT_16
                            | ConvertedType::INT_32
                    ),
                    _ => false,
                }
        }
        PrimitiveType::Long => {
            physical == PhysicalType::INT64
                && match logical {
                    Some(LogicalType::Integer(int)) => int.is_signed,
                    None => matches!(converted, ConvertedType::NONE | ConvertedType::INT_64),
                    _ => false,
                }
        }
        PrimitiveType::Date => {
            physical == PhysicalType::INT32
                && (matches!(logical, Some(LogicalType::Date))
                    || (logical.is_none() && converted == ConvertedType::DATE))
        }
        PrimitiveType::Time => {
            physical == PhysicalType::INT64
                && (matches!(logical, Some(LogicalType::Time(t)) if t.unit == TimeUnit::MICROS)
                    || (logical.is_none() && converted == ConvertedType::TIME_MICROS))
        }
        PrimitiveType::Timestamp | PrimitiveType::Timestamptz => {
            physical == PhysicalType::INT64
                && (matches!(
                    logical,
                    Some(LogicalType::Timestamp(ts)) if ts.unit == TimeUnit::MICROS
                ) || (logical.is_none() && converted == ConvertedType::TIMESTAMP_MICROS))
        }
        PrimitiveType::TimestampNs | PrimitiveType::TimestamptzNs => {
            physical == PhysicalType::INT64
                && matches!(logical, Some(LogicalType::Timestamp(ts)) if ts.unit == TimeUnit::NANOS)
        }
        PrimitiveType::String => {
            physical == PhysicalType::BYTE_ARRAY
                && (matches!(logical, Some(LogicalType::String))
                    || (logical.is_none() && converted == ConvertedType::UTF8))
        }
        PrimitiveType::Binary => {
            physical == PhysicalType::BYTE_ARRAY
                && logical.is_none()
                && converted == ConvertedType::NONE
        }
        PrimitiveType::Fixed(len) => {
            physical == PhysicalType::FIXED_LEN_BYTE_ARRAY
                && descr.type_length() == *len as i32
                && logical.is_none()
                && converted == ConvertedType::NONE
        }
        PrimitiveType::Uuid => {
            physical == PhysicalType::FIXED_LEN_BYTE_ARRAY
                && descr.type_length() == 16
                && (matches!(logical, Some(LogicalType::Uuid))
                    || (logical.is_none() && converted == ConvertedType::NONE))
        }
        PrimitiveType::Decimal { precision, scale } => {
            matches!(
                physical,
                PhysicalType::INT32
                    | PhysicalType::INT64
                    | PhysicalType::BYTE_ARRAY
                    | PhysicalType::FIXED_LEN_BYTE_ARRAY
            ) && match logical {
                Some(LogicalType::Decimal(dec)) => {
                    dec.scale == *scale as i32 && dec.precision <= *precision as i32
                }
                None if converted == ConvertedType::DECIMAL => {
                    descr.type_scale() == *scale as i32
                        && descr.type_precision() <= *precision as i32
                }
                _ => false,
            }
        }
        // Floating-point (NaN / signed-zero), geospatial, and any unknown types stay conservative.
        _ => false,
    }
}

fn expected_sort_order(primitive_type: &PrimitiveType) -> Option<SortOrder> {
    match primitive_type {
        PrimitiveType::Boolean
        | PrimitiveType::String
        | PrimitiveType::Binary
        | PrimitiveType::Fixed(_)
        | PrimitiveType::Uuid => Some(SortOrder::UNSIGNED),
        PrimitiveType::Int
        | PrimitiveType::Long
        | PrimitiveType::Date
        | PrimitiveType::Time
        | PrimitiveType::Timestamp
        | PrimitiveType::Timestamptz
        | PrimitiveType::TimestampNs
        | PrimitiveType::TimestamptzNs
        | PrimitiveType::Decimal { .. } => Some(SortOrder::SIGNED),
        _ => None,
    }
}

impl BoundPredicateVisitor for RowGroupStrictMetricsEvaluator<'_> {
    type T = bool;

    fn always_true(&mut self) -> Result<bool> {
        ROWS_MUST_MATCH
    }

    fn always_false(&mut self) -> Result<bool> {
        ROWS_MIGHT_NOT_MATCH
    }

    fn and(&mut self, lhs: bool, rhs: bool) -> Result<bool> {
        Ok(lhs && rhs)
    }

    fn or(&mut self, lhs: bool, rhs: bool) -> Result<bool> {
        // Sound because `PredicateConverter::or` uses `arrow_arith::boolean::or_kleene`,
        // where `true OR NULL == true` and `true OR false == true`.
        Ok(lhs || rhs)
    }

    fn not(&mut self, _: bool) -> Result<bool> {
        Err(Error::new(
            ErrorKind::Unexpected,
            "NOT unsupported at this point. NOT-rewrite should be performed first",
        ))
    }

    fn is_null(&mut self, reference: &BoundReference, _predicate: &BoundPredicate) -> Result<bool> {
        if self.contains_nulls_only(reference.field().id) {
            ROWS_MUST_MATCH
        } else {
            ROWS_MIGHT_NOT_MATCH
        }
    }

    fn not_null(
        &mut self,
        reference: &BoundReference,
        _predicate: &BoundPredicate,
    ) -> Result<bool> {
        if self.has_no_nulls(reference.field().id) {
            ROWS_MUST_MATCH
        } else {
            ROWS_MIGHT_NOT_MATCH
        }
    }

    fn is_nan(&mut self, _reference: &BoundReference, _predicate: &BoundPredicate) -> Result<bool> {
        ROWS_MIGHT_NOT_MATCH
    }

    fn not_nan(&mut self, reference: &BoundReference, _predicate: &BoundPredicate) -> Result<bool> {
        let field_id = reference.field().id;
        if self.has_no_nulls(field_id)
            && self
                .stats_for_field_id(field_id)
                .and_then(Statistics::nan_count_opt)
                == Some(0)
        {
            ROWS_MUST_MATCH
        } else {
            ROWS_MIGHT_NOT_MATCH
        }
    }

    fn less_than(
        &mut self,
        reference: &BoundReference,
        datum: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<bool> {
        self.visit_inequality(reference, datum, PartialOrd::lt, false)
    }

    fn less_than_or_eq(
        &mut self,
        reference: &BoundReference,
        datum: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<bool> {
        self.visit_inequality(reference, datum, PartialOrd::le, false)
    }

    fn greater_than(
        &mut self,
        reference: &BoundReference,
        datum: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<bool> {
        self.visit_inequality(reference, datum, PartialOrd::gt, true)
    }

    fn greater_than_or_eq(
        &mut self,
        reference: &BoundReference,
        datum: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<bool> {
        self.visit_inequality(reference, datum, PartialOrd::ge, true)
    }

    fn eq(
        &mut self,
        reference: &BoundReference,
        datum: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<bool> {
        let Some((Some(min), Some(max))) = self.exact_non_null_bounds(reference.field().id) else {
            return ROWS_MIGHT_NOT_MATCH;
        };

        if min == *datum && max == *datum {
            ROWS_MUST_MATCH
        } else {
            ROWS_MIGHT_NOT_MATCH
        }
    }

    fn not_eq(
        &mut self,
        reference: &BoundReference,
        datum: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<bool> {
        let Some((min, max)) = self.exact_non_null_bounds(reference.field().id) else {
            return ROWS_MIGHT_NOT_MATCH;
        };

        if min.as_ref().is_some_and(|lower| lower > datum)
            || max.as_ref().is_some_and(|upper| upper < datum)
        {
            ROWS_MUST_MATCH
        } else {
            ROWS_MIGHT_NOT_MATCH
        }
    }

    fn starts_with(
        &mut self,
        reference: &BoundReference,
        datum: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<bool> {
        let PrimitiveLiteral::String(prefix) = datum.literal() else {
            return ROWS_MIGHT_NOT_MATCH;
        };

        let Some((Some(min), Some(max))) = self.exact_non_null_bounds(reference.field().id) else {
            return ROWS_MIGHT_NOT_MATCH;
        };

        if let (PrimitiveLiteral::String(min_str), PrimitiveLiteral::String(max_str)) =
            (min.literal(), max.literal())
            && min_str.starts_with(prefix)
            && max_str.starts_with(prefix)
        {
            ROWS_MUST_MATCH
        } else {
            ROWS_MIGHT_NOT_MATCH
        }
    }

    fn not_starts_with(
        &mut self,
        _reference: &BoundReference,
        _datum: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<bool> {
        ROWS_MIGHT_NOT_MATCH
    }

    fn r#in(
        &mut self,
        reference: &BoundReference,
        literals: &FnvHashSet<Datum>,
        _predicate: &BoundPredicate,
    ) -> Result<bool> {
        let Some((Some(min), Some(max))) = self.exact_non_null_bounds(reference.field().id) else {
            return ROWS_MIGHT_NOT_MATCH;
        };

        if min == max && literals.contains(&min) {
            ROWS_MUST_MATCH
        } else {
            ROWS_MIGHT_NOT_MATCH
        }
    }

    fn not_in(
        &mut self,
        reference: &BoundReference,
        literals: &FnvHashSet<Datum>,
        _predicate: &BoundPredicate,
    ) -> Result<bool> {
        if literals.len() > IN_PREDICATE_LIMIT {
            return ROWS_MIGHT_NOT_MATCH;
        }

        let Some((min, max)) = self.exact_non_null_bounds(reference.field().id) else {
            return ROWS_MIGHT_NOT_MATCH;
        };

        if super::all_literals_outside_bounds(min.as_ref(), max.as_ref(), literals) {
            ROWS_MUST_MATCH
        } else {
            ROWS_MIGHT_NOT_MATCH
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use parquet::basic::{
        ColumnOrder, LogicalType, SortOrder, TimeUnit, Type as ParquetPhysicalType,
    };
    use parquet::data_type::ByteArray;
    use parquet::file::metadata::{ColumnChunkMetaData, RowGroupMetaData};
    use parquet::file::statistics::{Statistics, ValueStatistics};
    use parquet::schema::types::{ColumnDescriptor, ColumnPath, SchemaDescriptor, Type as PqType};

    use super::RowGroupStrictMetricsEvaluator;
    use crate::expr::{Bind, Predicate, Reference};
    use crate::spec::{Datum, NestedField, PrimitiveType, Schema, Type};
    use crate::{ErrorKind, Result};

    fn test_schema_and_map() -> (Arc<Schema>, HashMap<i32, usize>) {
        let schema = Arc::new(
            Schema::builder()
                .with_schema_id(1)
                .with_fields(vec![
                    NestedField::optional(1, "col_long", Type::Primitive(PrimitiveType::Long))
                        .into(),
                    NestedField::optional(2, "col_str", Type::Primitive(PrimitiveType::String))
                        .into(),
                    NestedField::optional(3, "col_float", Type::Primitive(PrimitiveType::Float))
                        .into(),
                ])
                .build()
                .unwrap(),
        );
        let map = HashMap::from([(1, 0), (2, 1), (3, 2)]);
        (schema, map)
    }

    fn build_rg(
        num_rows: i64,
        long_stats: Option<Statistics>,
        str_stats: Option<Statistics>,
        float_stats: Option<Statistics>,
    ) -> RowGroupMetaData {
        let col_long = Arc::new(
            PqType::primitive_type_builder("col_long", ParquetPhysicalType::INT64)
                .build()
                .unwrap(),
        );
        let col_str = Arc::new(
            PqType::primitive_type_builder("col_str", ParquetPhysicalType::BYTE_ARRAY)
                .with_logical_type(Some(LogicalType::String))
                .build()
                .unwrap(),
        );
        let col_float = Arc::new(
            PqType::primitive_type_builder("col_float", ParquetPhysicalType::FLOAT)
                .build()
                .unwrap(),
        );

        let schema_descr = Arc::new(SchemaDescriptor::new(Arc::new(
            PqType::group_type_builder("schema")
                .with_fields(vec![col_long.clone(), col_str.clone(), col_float.clone()])
                .build()
                .unwrap(),
        )));

        let make_chunk = |ty, name: &str, stats: Option<Statistics>| {
            let descr = Arc::new(ColumnDescriptor::new(
                ty,
                1,
                0,
                ColumnPath::from(name.to_string()),
            ));
            let mut builder = ColumnChunkMetaData::builder(descr).set_num_values(num_rows);
            if let Some(s) = stats {
                builder = builder.set_statistics(s);
            }
            builder.build().unwrap()
        };

        RowGroupMetaData::builder(schema_descr)
            .set_num_rows(num_rows)
            .set_column_metadata(vec![
                make_chunk(col_long, "col_long", long_stats),
                make_chunk(col_str, "col_str", str_stats),
                make_chunk(col_float, "col_float", float_stats),
            ])
            .build()
            .unwrap()
    }

    fn exact_str_stats(min: &str, max: &str, null_count: Option<u64>) -> Statistics {
        Statistics::ByteArray(
            ValueStatistics::new(
                Some(ByteArray::from(min)),
                Some(ByteArray::from(max)),
                None,
                null_count,
                false,
            )
            .with_min_is_exact(true)
            .with_max_is_exact(true),
        )
    }

    fn eval(rg: &RowGroupMetaData, pred: Predicate) -> Result<bool> {
        let (schema, map) = test_schema_and_map();
        let bound = pred.rewrite_not().bind(schema.clone(), false)?;
        let orders = vec![
            ColumnOrder::TYPE_DEFINED_ORDER(SortOrder::SIGNED),
            ColumnOrder::TYPE_DEFINED_ORDER(SortOrder::UNSIGNED),
            ColumnOrder::TYPE_DEFINED_ORDER(SortOrder::SIGNED),
        ];
        RowGroupStrictMetricsEvaluator::eval(&bound, rg, Some(&orders), &map, schema.as_ref())
    }

    #[test]
    fn empty_row_group_vacuously_matches() -> Result<()> {
        let rg = build_rg(0, None, None, None);
        assert!(eval(
            &rg,
            Reference::new("col_long").greater_than(Datum::long(10))
        )?);
        assert!(eval(&rg, Predicate::AlwaysFalse)?);
        Ok(())
    }

    #[test]
    fn comparisons_prove_when_exact_and_no_nulls() -> Result<()> {
        let rg = build_rg(
            100,
            Some(Statistics::int64(Some(10), Some(20), None, Some(0), false)),
            None,
            None,
        );

        assert!(eval(
            &rg,
            Reference::new("col_long").greater_than(Datum::long(9))
        )?);
        assert!(!eval(
            &rg,
            Reference::new("col_long").greater_than(Datum::long(10))
        )?);
        assert!(eval(
            &rg,
            Reference::new("col_long").greater_than_or_equal_to(Datum::long(10))
        )?);
        assert!(eval(
            &rg,
            Reference::new("col_long").less_than(Datum::long(21))
        )?);
        assert!(!eval(
            &rg,
            Reference::new("col_long").less_than(Datum::long(20))
        )?);
        assert!(eval(
            &rg,
            Reference::new("col_long").less_than_or_equal_to(Datum::long(20))
        )?);
        assert!(eval(
            &rg,
            Reference::new("col_long").not_equal_to(Datum::long(5))
        )?);
        assert!(eval(
            &rg,
            Reference::new("col_long").not_equal_to(Datum::long(25))
        )?);
        assert!(!eval(
            &rg,
            Reference::new("col_long").not_equal_to(Datum::long(15))
        )?);
        assert!(eval(
            &rg,
            Reference::new("col_long").is_not_in([Datum::long(5), Datum::long(25)])
        )?);
        assert!(!eval(
            &rg,
            Reference::new("col_long").is_not_in([Datum::long(5), Datum::long(15)])
        )?);
        assert!(eval(&rg, Reference::new("col_long").is_not_null())?);
        assert!(!eval(&rg, Reference::new("col_long").is_null())?);
        Ok(())
    }

    #[test]
    fn eq_and_in_prove_only_for_constant_non_null_column() -> Result<()> {
        let rg = build_rg(
            50,
            Some(Statistics::int64(Some(42), Some(42), None, Some(0), false)),
            None,
            None,
        );
        assert!(eval(
            &rg,
            Reference::new("col_long").equal_to(Datum::long(42))
        )?);
        assert!(!eval(
            &rg,
            Reference::new("col_long").equal_to(Datum::long(43))
        )?);
        assert!(eval(
            &rg,
            Reference::new("col_long").is_in([Datum::long(1), Datum::long(42)])
        )?);
        assert!(!eval(
            &rg,
            Reference::new("col_long").is_in([Datum::long(1), Datum::long(2)])
        )?);
        Ok(())
    }

    #[test]
    fn nulls_or_missing_null_count_block_all_value_predicates_including_not_eq_and_not_in()
    -> Result<()> {
        for null_count in [Some(1), None] {
            let rg = build_rg(
                100,
                Some(Statistics::int64(
                    Some(10),
                    Some(20),
                    None,
                    null_count,
                    false,
                )),
                None,
                None,
            );
            assert!(!eval(
                &rg,
                Reference::new("col_long").greater_than(Datum::long(0))
            )?);
            assert!(!eval(
                &rg,
                Reference::new("col_long").not_equal_to(Datum::long(0))
            )?);
            assert!(!eval(
                &rg,
                Reference::new("col_long").is_not_in([Datum::long(0), Datum::long(100)])
            )?);
            assert!(!eval(&rg, Reference::new("col_long").is_not_null())?);
        }

        // All-null row group proves `IS NULL`, not `!=` or `NOT IN`.
        let all_null_rg = build_rg(
            100,
            Some(Statistics::int64(None, None, None, Some(100), false)),
            None,
            None,
        );
        assert!(eval(&all_null_rg, Reference::new("col_long").is_null())?);
        assert!(!eval(
            &all_null_rg,
            Reference::new("col_long").not_equal_to(Datum::long(5))
        )?);
        assert!(!eval(
            &all_null_rg,
            Reference::new("col_long").is_not_in([Datum::long(5)])
        )?);
        Ok(())
    }

    #[test]
    fn truncated_or_deprecated_bounds_cannot_prove() -> Result<()> {
        let truncated_rg = build_rg(
            10,
            None,
            Some(Statistics::ByteArray(
                ValueStatistics::new(
                    Some(ByteArray::from("bbb")),
                    Some(ByteArray::from("ccc")),
                    None,
                    Some(0),
                    false,
                )
                .with_min_is_exact(false)
                .with_max_is_exact(false),
            )),
            None,
        );
        assert!(!eval(
            &truncated_rg,
            Reference::new("col_str").greater_than(Datum::string("aaa"))
        )?);
        assert!(!eval(
            &truncated_rg,
            Reference::new("col_str").less_than(Datum::string("ddd"))
        )?);
        assert!(!eval(
            &truncated_rg,
            Reference::new("col_str").starts_with(Datum::string("b"))
        )?);

        let deprecated_rg = build_rg(
            10,
            Some(Statistics::int64(Some(10), Some(20), None, Some(0), true)),
            None,
            None,
        );
        assert!(!eval(
            &deprecated_rg,
            Reference::new("col_long").greater_than(Datum::long(0))
        )?);

        let exact_rg = build_rg(
            10,
            None,
            Some(exact_str_stats("foo_a", "foo_z", Some(0))),
            None,
        );
        assert!(eval(
            &exact_rg,
            Reference::new("col_str").starts_with(Datum::string("foo_"))
        )?);
        assert!(!eval(
            &exact_rg,
            Reference::new("col_str").starts_with(Datum::string("foo_a"))
        )?);
        assert!(eval(
            &exact_rg,
            Reference::new("col_str").greater_than(Datum::string("a"))
        )?);
        Ok(())
    }

    #[test]
    fn floats_never_prove_value_comparisons_including_signed_zero() -> Result<()> {
        // Even with nan_count == Some(0), floating-point value comparisons stay conservative
        // because Arrow's total_cmp distinguishes -0.0 from +0.0 while Iceberg Datum does not.
        let signed_zero_rg = build_rg(
            10,
            None,
            None,
            Some(Statistics::Float(
                ValueStatistics::new(Some(-0.0_f32), Some(-0.0_f32), None, Some(0), false)
                    .with_nan_count(Some(0))
                    .with_min_is_exact(true)
                    .with_max_is_exact(true),
            )),
        );
        assert!(!eval(
            &signed_zero_rg,
            Reference::new("col_float").equal_to(Datum::float(0.0_f32))
        )?);
        assert!(!eval(
            &signed_zero_rg,
            Reference::new("col_float").greater_than_or_equal_to(Datum::float(0.0_f32))
        )?);
        assert!(!eval(
            &signed_zero_rg,
            Reference::new("col_float").is_in([Datum::float(0.0_f32)])
        )?);
        // Null/NaN predicates that do not compare values remain provable.
        assert!(eval(
            &signed_zero_rg,
            Reference::new("col_float").is_not_null()
        )?);
        assert!(eval(
            &signed_zero_rg,
            Reference::new("col_float").is_not_nan()
        )?);
        Ok(())
    }

    #[test]
    fn required_column_nested_promoted_and_incompatible_types() -> Result<()> {
        // 1. Required top-level column (max_def_level == 0) proves even without null_count.
        let col_req = Arc::new(
            PqType::primitive_type_builder("req", ParquetPhysicalType::INT64)
                .build()
                .unwrap(),
        );
        // 2. Promoted INT32 -> Iceberg Long cannot prove.
        let col_promoted = Arc::new(
            PqType::primitive_type_builder("promoted", ParquetPhysicalType::INT32)
                .build()
                .unwrap(),
        );
        // 3. Unsigned UINT64 -> Iceberg Long cannot prove.
        let col_uint = Arc::new(
            PqType::primitive_type_builder("uint", ParquetPhysicalType::INT64)
                .with_logical_type(Some(LogicalType::integer(64, false)))
                .build()
                .unwrap(),
        );
        // 4. TIMESTAMP(MILLIS) -> Iceberg Timestamp(MICROS) cannot prove.
        let col_ts_millis = Arc::new(
            PqType::primitive_type_builder("ts", ParquetPhysicalType::INT64)
                .with_logical_type(Some(LogicalType::timestamp(false, TimeUnit::MILLIS)))
                .build()
                .unwrap(),
        );
        // 5. Nested/repeated column cannot prove.
        let col_nested = Arc::new(
            PqType::primitive_type_builder("nested", ParquetPhysicalType::INT64)
                .build()
                .unwrap(),
        );

        let schema_descr = Arc::new(SchemaDescriptor::new(Arc::new(
            PqType::group_type_builder("schema")
                .with_fields(vec![
                    col_req.clone(),
                    col_promoted.clone(),
                    col_uint.clone(),
                    col_ts_millis.clone(),
                    col_nested.clone(),
                ])
                .build()
                .unwrap(),
        )));

        let rg = RowGroupMetaData::builder(schema_descr)
            .set_num_rows(10)
            .set_column_metadata(vec![
                ColumnChunkMetaData::builder(Arc::new(ColumnDescriptor::new(
                    col_req,
                    0,
                    0,
                    ColumnPath::from("req"),
                )))
                .set_num_values(10)
                .set_statistics(Statistics::int64(Some(10), Some(20), None, None, false))
                .build()
                .unwrap(),
                ColumnChunkMetaData::builder(Arc::new(ColumnDescriptor::new(
                    col_promoted,
                    1,
                    0,
                    ColumnPath::from("promoted"),
                )))
                .set_num_values(10)
                .set_statistics(Statistics::int32(Some(10), Some(20), None, Some(0), false))
                .build()
                .unwrap(),
                ColumnChunkMetaData::builder(Arc::new(ColumnDescriptor::new(
                    col_uint,
                    1,
                    0,
                    ColumnPath::from("uint"),
                )))
                .set_num_values(10)
                .set_statistics(Statistics::int64(Some(10), Some(20), None, Some(0), false))
                .build()
                .unwrap(),
                ColumnChunkMetaData::builder(Arc::new(ColumnDescriptor::new(
                    col_ts_millis,
                    1,
                    0,
                    ColumnPath::from("ts"),
                )))
                .set_num_values(10)
                .set_statistics(Statistics::int64(Some(10), Some(20), None, Some(0), false))
                .build()
                .unwrap(),
                ColumnChunkMetaData::builder(Arc::new(ColumnDescriptor::new(
                    col_nested,
                    2,
                    1,
                    ColumnPath::from(vec!["s".to_string(), "nested".to_string()]),
                )))
                .set_num_values(10)
                .set_statistics(Statistics::int64(Some(10), Some(20), None, Some(0), false))
                .build()
                .unwrap(),
            ])
            .build()
            .unwrap();

        let schema = Arc::new(
            Schema::builder()
                .with_schema_id(1)
                .with_fields(vec![
                    NestedField::required(1, "req", Type::Primitive(PrimitiveType::Long)).into(),
                    NestedField::optional(2, "promoted", Type::Primitive(PrimitiveType::Long))
                        .into(),
                    NestedField::optional(3, "uint", Type::Primitive(PrimitiveType::Long)).into(),
                    NestedField::optional(4, "ts", Type::Primitive(PrimitiveType::Timestamp))
                        .into(),
                    NestedField::optional(5, "nested", Type::Primitive(PrimitiveType::Long)).into(),
                ])
                .build()
                .unwrap(),
        );
        let map = HashMap::from([(1, 0), (2, 1), (3, 2), (4, 3), (5, 4)]);

        let check = |pred: Predicate| -> Result<bool> {
            let bound = pred.rewrite_not().bind(schema.clone(), false)?;
            let orders = vec![ColumnOrder::TYPE_DEFINED_ORDER(SortOrder::SIGNED); rg.num_columns()];
            RowGroupStrictMetricsEvaluator::eval(&bound, &rg, Some(&orders), &map, schema.as_ref())
        };

        assert!(check(Reference::new("req").greater_than(Datum::long(5)))?);
        assert!(!check(
            Reference::new("promoted").greater_than(Datum::long(5))
        )?);
        assert!(!check(Reference::new("uint").greater_than(Datum::long(5)))?);
        assert!(!check(
            Reference::new("ts").greater_than(Datum::timestamp_micros(5))
        )?);
        assert!(!check(
            Reference::new("nested").greater_than(Datum::long(5))
        )?);

        // Missing or UNDEFINED column_orders must block value proofs (null proofs stay valid).
        let bound_gt = Reference::new("req")
            .greater_than(Datum::long(5))
            .bind(schema.clone(), false)?;
        assert!(!RowGroupStrictMetricsEvaluator::eval(
            &bound_gt,
            &rg,
            None,
            &map,
            schema.as_ref(),
        )?);
        let undef = vec![ColumnOrder::UNDEFINED; rg.num_columns()];
        assert!(!RowGroupStrictMetricsEvaluator::eval(
            &bound_gt,
            &rg,
            Some(&undef),
            &map,
            schema.as_ref(),
        )?);
        let bound_not_null = Reference::new("req")
            .is_not_null()
            .bind(schema.clone(), false)?;
        assert!(RowGroupStrictMetricsEvaluator::eval(
            &bound_not_null,
            &rg,
            None,
            &map,
            schema.as_ref(),
        )?);
        Ok(())
    }

    #[test]
    fn compound_and_or_and_not_error() -> Result<()> {
        let rg = build_rg(
            10,
            Some(Statistics::int64(Some(10), Some(20), None, Some(0), false)),
            None,
            None,
        );
        let p_true = Reference::new("col_long").greater_than(Datum::long(5));
        let p_partial = Reference::new("col_long").greater_than(Datum::long(15));

        assert!(eval(
            &rg,
            p_true
                .clone()
                .and(Reference::new("col_long").less_than(Datum::long(30)))
        )?);
        assert!(!eval(&rg, p_true.clone().and(p_partial.clone()))?);
        assert!(eval(&rg, p_true.or(p_partial))?);

        let (schema, map) = test_schema_and_map();
        let unrewritten = (!Reference::new("col_long").greater_than(Datum::long(5)))
            .bind(schema.clone(), false)?;
        let orders = vec![
            ColumnOrder::TYPE_DEFINED_ORDER(SortOrder::SIGNED),
            ColumnOrder::TYPE_DEFINED_ORDER(SortOrder::UNSIGNED),
            ColumnOrder::TYPE_DEFINED_ORDER(SortOrder::SIGNED),
        ];
        let err = RowGroupStrictMetricsEvaluator::eval(
            &unrewritten,
            &rg,
            Some(&orders),
            &map,
            schema.as_ref(),
        )
        .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        Ok(())
    }
}
