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

//! Visitors that translate Iceberg bound predicates into the pieces needed for
//! Arrow-level evaluation: collecting referenced field IDs and producing
//! per-record-batch predicate closures.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_arith::boolean::{and, and_kleene, is_not_null, is_null, not, or, or_kleene};
use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal128Type, Float32Type, Float64Type, Int32Type, Int64Type,
    Time64MicrosecondType, TimestampMicrosecondType, TimestampNanosecondType,
};
use arrow_array::{Array, ArrayRef, BooleanArray, Datum as ArrowDatum, RecordBatch, Scalar};
use arrow_buffer::BooleanBuffer;
use arrow_cast::cast::{CastOptions, cast_with_options};
use arrow_ord::cmp::{eq, gt, gt_eq, lt, lt_eq, neq};
use arrow_schema::{ArrowError, DataType, TimeUnit};
use arrow_select::concat::concat;
use arrow_string::like::starts_with;
use fnv::FnvHashSet;
use parquet::schema::types::SchemaDescriptor;

use super::row_filter::missing_field_values;
use crate::arrow::get_arrow_datum;
use crate::error::{Result, invalid_data};
use crate::expr::visitors::bound_predicate_visitor::{BoundPredicateVisitor, visit};
use crate::expr::visitors::expression_evaluator::ExpressionEvaluatorVisitor;
use crate::expr::{BoundPredicate, BoundReference};
use crate::spec::{Datum, Literal, PartitionSpec, Schema, Struct};

/// A visitor to collect field ids from bound predicates.
pub(super) struct CollectFieldIdVisitor {
    pub(super) field_ids: HashSet<i32>,
}

impl CollectFieldIdVisitor {
    pub(super) fn field_ids(self) -> HashSet<i32> {
        self.field_ids
    }
}

impl BoundPredicateVisitor for CollectFieldIdVisitor {
    type T = ();

    fn always_true(&mut self) -> Result<()> {
        Ok(())
    }

    fn always_false(&mut self) -> Result<()> {
        Ok(())
    }

    fn and(&mut self, _lhs: (), _rhs: ()) -> Result<()> {
        Ok(())
    }

    fn or(&mut self, _lhs: (), _rhs: ()) -> Result<()> {
        Ok(())
    }

    fn not(&mut self, _inner: ()) -> Result<()> {
        Ok(())
    }

    fn is_null(&mut self, reference: &BoundReference, _predicate: &BoundPredicate) -> Result<()> {
        self.field_ids.insert(reference.field().id);
        Ok(())
    }

    fn not_null(&mut self, reference: &BoundReference, _predicate: &BoundPredicate) -> Result<()> {
        self.field_ids.insert(reference.field().id);
        Ok(())
    }

    fn is_nan(&mut self, reference: &BoundReference, _predicate: &BoundPredicate) -> Result<()> {
        self.field_ids.insert(reference.field().id);
        Ok(())
    }

    fn not_nan(&mut self, reference: &BoundReference, _predicate: &BoundPredicate) -> Result<()> {
        self.field_ids.insert(reference.field().id);
        Ok(())
    }

    fn less_than(
        &mut self,
        reference: &BoundReference,
        _literal: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<()> {
        self.field_ids.insert(reference.field().id);
        Ok(())
    }

    fn less_than_or_eq(
        &mut self,
        reference: &BoundReference,
        _literal: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<()> {
        self.field_ids.insert(reference.field().id);
        Ok(())
    }

    fn greater_than(
        &mut self,
        reference: &BoundReference,
        _literal: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<()> {
        self.field_ids.insert(reference.field().id);
        Ok(())
    }

    fn greater_than_or_eq(
        &mut self,
        reference: &BoundReference,
        _literal: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<()> {
        self.field_ids.insert(reference.field().id);
        Ok(())
    }

    fn eq(
        &mut self,
        reference: &BoundReference,
        _literal: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<()> {
        self.field_ids.insert(reference.field().id);
        Ok(())
    }

    fn not_eq(
        &mut self,
        reference: &BoundReference,
        _literal: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<()> {
        self.field_ids.insert(reference.field().id);
        Ok(())
    }

    fn starts_with(
        &mut self,
        reference: &BoundReference,
        _literal: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<()> {
        self.field_ids.insert(reference.field().id);
        Ok(())
    }

    fn not_starts_with(
        &mut self,
        reference: &BoundReference,
        _literal: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<()> {
        self.field_ids.insert(reference.field().id);
        Ok(())
    }

    fn r#in(
        &mut self,
        reference: &BoundReference,
        _literals: &FnvHashSet<Datum>,
        _predicate: &BoundPredicate,
    ) -> Result<()> {
        self.field_ids.insert(reference.field().id);
        Ok(())
    }

    fn not_in(
        &mut self,
        reference: &BoundReference,
        _literals: &FnvHashSet<Datum>,
        _predicate: &BoundPredicate,
    ) -> Result<()> {
        self.field_ids.insert(reference.field().id);
        Ok(())
    }
}

/// Returns the residual of `predicate` for one data file: each leaf on a top-level field that is
/// missing from the file becomes `AlwaysTrue` or `AlwaysFalse`, based on the value projection
/// returns for that field. That value is the identity partition value, otherwise the field's
/// `initial-default`, and every row of the file holds it. Leaves on missing fields with neither
/// keep the null handling of the row filter and the page index evaluator. The resulting constants
/// are folded out of `AND` and `OR`.
///
/// Leaves on nested fields are kept, because a nested field also reads as null in any row where
/// an ancestor struct is null.
pub(super) fn residual_for_missing_fields(
    predicate: BoundPredicate,
    predicate_field_ids: &HashSet<i32>,
    field_id_map: &HashMap<i32, usize>,
    schema: &Schema,
    partition_spec: Option<&PartitionSpec>,
    partition: Option<&Struct>,
) -> Result<BoundPredicate> {
    let missing_field_ids: HashSet<i32> = predicate_field_ids
        .iter()
        .filter(|id| !field_id_map.contains_key(id))
        .copied()
        .collect();
    let values = missing_field_values(&missing_field_ids, schema, partition_spec, partition)?;
    if values.is_empty() {
        return Ok(predicate);
    }

    let constant_field_ids: HashSet<i32> = values.keys().copied().collect();
    let row: Struct = schema
        .as_struct()
        .fields()
        .iter()
        .map(|field| {
            values
                .get(&field.id)
                .map(|datum| Literal::Primitive(datum.literal().clone()))
        })
        .collect();
    visit(
        &mut MissingFieldResidualVisitor {
            row: &row,
            constant_field_ids: &constant_field_ids,
        },
        &predicate,
    )
}

/// Replaces leaves on the fields in `constant_field_ids` with their result on `row`, which holds each
/// top-level field's value at its position in the schema.
struct MissingFieldResidualVisitor<'a> {
    row: &'a Struct,
    constant_field_ids: &'a HashSet<i32>,
}

impl MissingFieldResidualVisitor<'_> {
    fn residual(
        &self,
        reference: &BoundReference,
        predicate: &BoundPredicate,
    ) -> Result<BoundPredicate> {
        if !self.constant_field_ids.contains(&reference.field().id) {
            return Ok(predicate.clone());
        }
        if visit(&mut ExpressionEvaluatorVisitor::new(self.row), predicate)? {
            Ok(BoundPredicate::AlwaysTrue)
        } else {
            Ok(BoundPredicate::AlwaysFalse)
        }
    }
}

impl BoundPredicateVisitor for MissingFieldResidualVisitor<'_> {
    type T = BoundPredicate;

    fn always_true(&mut self) -> Result<BoundPredicate> {
        Ok(BoundPredicate::AlwaysTrue)
    }

    fn always_false(&mut self) -> Result<BoundPredicate> {
        Ok(BoundPredicate::AlwaysFalse)
    }

    // Fold constants so the row filter doesn't evaluate them per batch. The keep predicate of an
    // equality delete file has one `OR` per deleted row, and each can fold to a constant.
    fn and(&mut self, lhs: BoundPredicate, rhs: BoundPredicate) -> Result<BoundPredicate> {
        Ok(match (lhs, rhs) {
            (BoundPredicate::AlwaysFalse, _) | (_, BoundPredicate::AlwaysFalse) => {
                BoundPredicate::AlwaysFalse
            }
            (BoundPredicate::AlwaysTrue, other) | (other, BoundPredicate::AlwaysTrue) => other,
            (lhs, rhs) => lhs.and(rhs),
        })
    }

    fn or(&mut self, lhs: BoundPredicate, rhs: BoundPredicate) -> Result<BoundPredicate> {
        Ok(match (lhs, rhs) {
            (BoundPredicate::AlwaysTrue, _) | (_, BoundPredicate::AlwaysTrue) => {
                BoundPredicate::AlwaysTrue
            }
            (BoundPredicate::AlwaysFalse, other) | (other, BoundPredicate::AlwaysFalse) => other,
            (lhs, rhs) => lhs.or(rhs),
        })
    }

    fn not(&mut self, inner: BoundPredicate) -> Result<BoundPredicate> {
        Ok(inner.negate())
    }

    fn is_null(
        &mut self,
        reference: &BoundReference,
        predicate: &BoundPredicate,
    ) -> Result<BoundPredicate> {
        self.residual(reference, predicate)
    }

    fn not_null(
        &mut self,
        reference: &BoundReference,
        predicate: &BoundPredicate,
    ) -> Result<BoundPredicate> {
        self.residual(reference, predicate)
    }

    fn is_nan(
        &mut self,
        reference: &BoundReference,
        predicate: &BoundPredicate,
    ) -> Result<BoundPredicate> {
        self.residual(reference, predicate)
    }

    fn not_nan(
        &mut self,
        reference: &BoundReference,
        predicate: &BoundPredicate,
    ) -> Result<BoundPredicate> {
        self.residual(reference, predicate)
    }

    fn less_than(
        &mut self,
        reference: &BoundReference,
        _literal: &Datum,
        predicate: &BoundPredicate,
    ) -> Result<BoundPredicate> {
        self.residual(reference, predicate)
    }

    fn less_than_or_eq(
        &mut self,
        reference: &BoundReference,
        _literal: &Datum,
        predicate: &BoundPredicate,
    ) -> Result<BoundPredicate> {
        self.residual(reference, predicate)
    }

    fn greater_than(
        &mut self,
        reference: &BoundReference,
        _literal: &Datum,
        predicate: &BoundPredicate,
    ) -> Result<BoundPredicate> {
        self.residual(reference, predicate)
    }

    fn greater_than_or_eq(
        &mut self,
        reference: &BoundReference,
        _literal: &Datum,
        predicate: &BoundPredicate,
    ) -> Result<BoundPredicate> {
        self.residual(reference, predicate)
    }

    fn eq(
        &mut self,
        reference: &BoundReference,
        _literal: &Datum,
        predicate: &BoundPredicate,
    ) -> Result<BoundPredicate> {
        self.residual(reference, predicate)
    }

    fn not_eq(
        &mut self,
        reference: &BoundReference,
        _literal: &Datum,
        predicate: &BoundPredicate,
    ) -> Result<BoundPredicate> {
        self.residual(reference, predicate)
    }

    fn starts_with(
        &mut self,
        reference: &BoundReference,
        _literal: &Datum,
        predicate: &BoundPredicate,
    ) -> Result<BoundPredicate> {
        self.residual(reference, predicate)
    }

    fn not_starts_with(
        &mut self,
        reference: &BoundReference,
        _literal: &Datum,
        predicate: &BoundPredicate,
    ) -> Result<BoundPredicate> {
        self.residual(reference, predicate)
    }

    fn r#in(
        &mut self,
        reference: &BoundReference,
        _literals: &FnvHashSet<Datum>,
        predicate: &BoundPredicate,
    ) -> Result<BoundPredicate> {
        self.residual(reference, predicate)
    }

    fn not_in(
        &mut self,
        reference: &BoundReference,
        _literals: &FnvHashSet<Datum>,
        predicate: &BoundPredicate,
    ) -> Result<BoundPredicate> {
        self.residual(reference, predicate)
    }
}

/// A visitor to convert Iceberg bound predicates to Arrow predicates.
pub(super) struct PredicateConverter<'a> {
    /// The Parquet schema descriptor.
    pub(super) parquet_schema: &'a SchemaDescriptor,
    /// The map between field id and leaf column index in Parquet schema.
    pub(super) column_map: &'a HashMap<i32, usize>,
    /// The required column indices in Parquet schema for the predicates.
    pub(super) column_indices: &'a Vec<usize>,
}

impl PredicateConverter<'_> {
    /// When visiting a bound reference, we return index of the leaf column in the
    /// required column indices which is used to project the column in the record batch.
    /// Return None if the field id is not found in the column map, which is possible
    /// due to schema evolution.
    fn bound_reference(&mut self, reference: &BoundReference) -> Result<Option<usize>> {
        // The leaf column's index in Parquet schema.
        if let Some(column_idx) = self.column_map.get(&reference.field().id) {
            if self.parquet_schema.get_column_root(*column_idx).is_group() {
                return Err(invalid_data!(
                    "Leaf column `{}` in predicates isn't a root column in Parquet schema.",
                    reference.field().name
                ));
            }

            // The leaf column's index in the required column indices.
            let index = self
                .column_indices
                .iter()
                .position(|&idx| idx == *column_idx)
                .ok_or(invalid_data!(
                "Leaf column `{}` in predicates cannot be found in the required column indices.",
                reference.field().name
            ))?;

            Ok(Some(index))
        } else {
            Ok(None)
        }
    }

    /// Build an Arrow predicate that always returns true.
    fn build_always_true(&self) -> Result<Box<PredicateResult>> {
        Ok(Box::new(|batch| {
            Ok(constant_bool_array(true, batch.num_rows()))
        }))
    }

    /// Build an Arrow predicate that always returns false.
    fn build_always_false(&self) -> Result<Box<PredicateResult>> {
        Ok(Box::new(|batch| {
            Ok(constant_bool_array(false, batch.num_rows()))
        }))
    }
}

/// Builds a non-null `BooleanArray` of `len` elements all set to `value`.
fn constant_bool_array(value: bool, len: usize) -> BooleanArray {
    let buffer = if value {
        BooleanBuffer::new_set(len)
    } else {
        BooleanBuffer::new_unset(len)
    };

    BooleanArray::new(buffer, None)
}

/// Gets the leaf column from the record batch for the required column index. Only
/// supports top-level columns for now.
fn project_column(
    batch: &RecordBatch,
    column_idx: usize,
) -> std::result::Result<ArrayRef, ArrowError> {
    let column = batch.column(column_idx);

    match column.data_type() {
        DataType::Struct(_) => Err(ArrowError::SchemaError(
            "Does not support struct column yet.".to_string(),
        )),
        _ => Ok(column.clone()),
    }
}

fn compute_is_nan(array: &ArrayRef) -> std::result::Result<BooleanArray, ArrowError> {
    // Compute NaN over the contiguous values slice, then fold the null bitmap
    // in with a single bitwise AND so that null slots become false.
    let (is_nan, nulls) = match array.data_type() {
        DataType::Float32 => {
            let arr = array.as_primitive::<Float32Type>();
            (
                BooleanBuffer::from_iter(arr.values().iter().map(|v| v.is_nan())),
                arr.nulls(),
            )
        }
        DataType::Float64 => {
            let arr = array.as_primitive::<Float64Type>();
            (
                BooleanBuffer::from_iter(arr.values().iter().map(|v| v.is_nan())),
                arr.nulls(),
            )
        }
        _ => unreachable!("is_nan is only valid for float types"),
    };

    let values = match nulls {
        Some(nulls) => &is_nan & nulls.inner(),
        None => is_nan,
    };

    Ok(BooleanArray::new(values, None))
}

pub(super) type PredicateResult =
    dyn FnMut(RecordBatch) -> std::result::Result<BooleanArray, ArrowError> + Send + 'static;

impl BoundPredicateVisitor for PredicateConverter<'_> {
    type T = Box<PredicateResult>;

    fn always_true(&mut self) -> Result<Box<PredicateResult>> {
        self.build_always_true()
    }

    fn always_false(&mut self) -> Result<Box<PredicateResult>> {
        self.build_always_false()
    }

    fn and(
        &mut self,
        mut lhs: Box<PredicateResult>,
        mut rhs: Box<PredicateResult>,
    ) -> Result<Box<PredicateResult>> {
        Ok(Box::new(move |batch| {
            let left = lhs(batch.clone())?;
            let right = rhs(batch)?;
            and_kleene(&left, &right)
        }))
    }

    fn or(
        &mut self,
        mut lhs: Box<PredicateResult>,
        mut rhs: Box<PredicateResult>,
    ) -> Result<Box<PredicateResult>> {
        Ok(Box::new(move |batch| {
            let left = lhs(batch.clone())?;
            let right = rhs(batch)?;
            or_kleene(&left, &right)
        }))
    }

    fn not(&mut self, mut inner: Box<PredicateResult>) -> Result<Box<PredicateResult>> {
        Ok(Box::new(move |batch| {
            let pred_ret = inner(batch)?;
            not(&pred_ret)
        }))
    }

    fn is_null(
        &mut self,
        reference: &BoundReference,
        _predicate: &BoundPredicate,
    ) -> Result<Box<PredicateResult>> {
        if let Some(idx) = self.bound_reference(reference)? {
            Ok(Box::new(move |batch| {
                let column = project_column(&batch, idx)?;
                is_null(&column)
            }))
        } else {
            // A missing column, treating it as null.
            self.build_always_true()
        }
    }

    fn not_null(
        &mut self,
        reference: &BoundReference,
        _predicate: &BoundPredicate,
    ) -> Result<Box<PredicateResult>> {
        if let Some(idx) = self.bound_reference(reference)? {
            Ok(Box::new(move |batch| {
                let column = project_column(&batch, idx)?;
                is_not_null(&column)
            }))
        } else {
            // A missing column, treating it as null.
            self.build_always_false()
        }
    }

    fn is_nan(
        &mut self,
        reference: &BoundReference,
        _predicate: &BoundPredicate,
    ) -> Result<Box<PredicateResult>> {
        if let Some(idx) = self.bound_reference(reference)? {
            Ok(Box::new(move |batch| {
                let column = project_column(&batch, idx)?;
                compute_is_nan(&column)
            }))
        } else {
            // A missing column, treating it as null.
            self.build_always_false()
        }
    }

    fn not_nan(
        &mut self,
        reference: &BoundReference,
        _predicate: &BoundPredicate,
    ) -> Result<Box<PredicateResult>> {
        if let Some(idx) = self.bound_reference(reference)? {
            Ok(Box::new(move |batch| {
                let column = project_column(&batch, idx)?;
                let is_nan = compute_is_nan(&column)?;
                not(&is_nan)
            }))
        } else {
            // A missing column, treating it as null.
            self.build_always_true()
        }
    }

    fn less_than(
        &mut self,
        reference: &BoundReference,
        literal: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<Box<PredicateResult>> {
        if let Some(idx) = self.bound_reference(reference)? {
            let literal = get_arrow_datum(literal)?;

            Ok(Box::new(move |batch| {
                let left = project_column(&batch, idx)?;
                let literal = try_cast_literal(&literal, left.data_type())?;
                lt(&left, literal.as_ref())
            }))
        } else {
            // A missing column, treating it as null.
            self.build_always_true()
        }
    }

    fn less_than_or_eq(
        &mut self,
        reference: &BoundReference,
        literal: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<Box<PredicateResult>> {
        if let Some(idx) = self.bound_reference(reference)? {
            let literal = get_arrow_datum(literal)?;

            Ok(Box::new(move |batch| {
                let left = project_column(&batch, idx)?;
                let literal = try_cast_literal(&literal, left.data_type())?;
                lt_eq(&left, literal.as_ref())
            }))
        } else {
            // A missing column, treating it as null.
            self.build_always_true()
        }
    }

    fn greater_than(
        &mut self,
        reference: &BoundReference,
        literal: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<Box<PredicateResult>> {
        if let Some(idx) = self.bound_reference(reference)? {
            let literal = get_arrow_datum(literal)?;

            Ok(Box::new(move |batch| {
                let left = project_column(&batch, idx)?;
                let literal = try_cast_literal(&literal, left.data_type())?;
                gt(&left, literal.as_ref())
            }))
        } else {
            // A missing column, treating it as null.
            self.build_always_false()
        }
    }

    fn greater_than_or_eq(
        &mut self,
        reference: &BoundReference,
        literal: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<Box<PredicateResult>> {
        if let Some(idx) = self.bound_reference(reference)? {
            let literal = get_arrow_datum(literal)?;

            Ok(Box::new(move |batch| {
                let left = project_column(&batch, idx)?;
                let literal = try_cast_literal(&literal, left.data_type())?;
                gt_eq(&left, literal.as_ref())
            }))
        } else {
            // A missing column, treating it as null.
            self.build_always_false()
        }
    }

    fn eq(
        &mut self,
        reference: &BoundReference,
        literal: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<Box<PredicateResult>> {
        if let Some(idx) = self.bound_reference(reference)? {
            let literal = get_arrow_datum(literal)?;

            Ok(Box::new(move |batch| {
                let left = project_column(&batch, idx)?;
                let literal = try_cast_literal(&literal, left.data_type())?;
                eq(&left, literal.as_ref())
            }))
        } else {
            // A missing column, treating it as null.
            self.build_always_false()
        }
    }

    fn not_eq(
        &mut self,
        reference: &BoundReference,
        literal: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<Box<PredicateResult>> {
        if let Some(idx) = self.bound_reference(reference)? {
            let literal = get_arrow_datum(literal)?;

            Ok(Box::new(move |batch| {
                let left = project_column(&batch, idx)?;
                let literal = try_cast_literal(&literal, left.data_type())?;
                neq(&left, literal.as_ref())
            }))
        } else {
            // A missing column, treating it as null.
            self.build_always_false()
        }
    }

    fn starts_with(
        &mut self,
        reference: &BoundReference,
        literal: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<Box<PredicateResult>> {
        if let Some(idx) = self.bound_reference(reference)? {
            let literal = get_arrow_datum(literal)?;

            Ok(Box::new(move |batch| {
                let left = project_column(&batch, idx)?;
                let literal = try_cast_literal(&literal, left.data_type())?;
                starts_with(&left, literal.as_ref())
            }))
        } else {
            // A missing column, treating it as null.
            self.build_always_false()
        }
    }

    fn not_starts_with(
        &mut self,
        reference: &BoundReference,
        literal: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<Box<PredicateResult>> {
        if let Some(idx) = self.bound_reference(reference)? {
            let literal = get_arrow_datum(literal)?;

            Ok(Box::new(move |batch| {
                let left = project_column(&batch, idx)?;
                let literal = try_cast_literal(&literal, left.data_type())?;
                // update here if arrow ever adds a native not_starts_with
                not(&starts_with(&left, literal.as_ref())?)
            }))
        } else {
            // A missing column, treating it as null.
            self.build_always_true()
        }
    }

    fn r#in(
        &mut self,
        reference: &BoundReference,
        literals: &FnvHashSet<Datum>,
        predicate: &BoundPredicate,
    ) -> Result<Box<PredicateResult>> {
        self.build_set_predicate(reference, literals, predicate, false)
    }

    fn not_in(
        &mut self,
        reference: &BoundReference,
        literals: &FnvHashSet<Datum>,
        predicate: &BoundPredicate,
    ) -> Result<Box<PredicateResult>> {
        self.build_set_predicate(reference, literals, predicate, true)
    }
}

impl PredicateConverter<'_> {
    fn build_set_predicate(
        &mut self,
        reference: &BoundReference,
        literals: &FnvHashSet<Datum>,
        predicate: &BoundPredicate,
        negate: bool,
    ) -> Result<Box<PredicateResult>> {
        let Some(idx) = self.bound_reference(reference)? else {
            return if negate {
                self.build_always_true()
            } else {
                self.build_always_false()
            };
        };

        if literals.is_empty() {
            return if negate {
                self.build_always_true()
            } else {
                self.build_always_false()
            };
        }

        if literals.len() == 1 {
            let literal = literals.iter().next().expect("checked non-empty");
            return if negate {
                self.not_eq(reference, literal, predicate)
            } else {
                self.eq(reference, literal, predicate)
            };
        }

        let arrow_datums = literals
            .iter()
            .map(get_arrow_datum)
            .collect::<Result<Vec<_>>>()?;
        let array_refs: Vec<&dyn Array> = arrow_datums.iter().map(|d| d.get().0).collect();
        let literals_array = concat(&array_refs)?;
        let mut cached: Option<(DataType, InSet)> = None;

        Ok(Box::new(move |batch| {
            let left = project_column(&batch, idx)?;
            let column_type = left.data_type();
            if cached
                .as_ref()
                .is_none_or(|(cached_type, _)| cached_type != column_type)
            {
                let cast_array = try_cast_array(literals_array.as_ref(), column_type)?;
                let in_set = InSet::from_array(&cast_array);
                cached = Some((column_type.clone(), in_set));
            }
            let (_, in_set) = cached.as_ref().expect("populated above");
            in_set.eval(&left, negate)
        }))
    }
}

enum InSet {
    Int32(FnvHashSet<i32>),
    Int64(FnvHashSet<i64>),
    Int128(FnvHashSet<i128>),
    Float32(FnvHashSet<u32>),
    Float64(FnvHashSet<u64>),
    Utf8(FnvHashSet<Box<str>>),
    Binary(FnvHashSet<Box<[u8]>>),
    Boolean { has_true: bool, has_false: bool },
    Fallback(Vec<Arc<dyn ArrowDatum + Send + Sync>>),
}

impl InSet {
    fn from_array(array: &ArrayRef) -> Self {
        match array.data_type() {
            DataType::Int32 => Self::Int32(
                array
                    .as_primitive::<Int32Type>()
                    .values()
                    .iter()
                    .copied()
                    .collect(),
            ),
            DataType::Date32 => Self::Int32(
                array
                    .as_primitive::<Date32Type>()
                    .values()
                    .iter()
                    .copied()
                    .collect(),
            ),
            DataType::Int64 => Self::Int64(
                array
                    .as_primitive::<Int64Type>()
                    .values()
                    .iter()
                    .copied()
                    .collect(),
            ),
            DataType::Time64(TimeUnit::Microsecond) => Self::Int64(
                array
                    .as_primitive::<Time64MicrosecondType>()
                    .values()
                    .iter()
                    .copied()
                    .collect(),
            ),
            DataType::Timestamp(TimeUnit::Microsecond, _) => Self::Int64(
                array
                    .as_primitive::<TimestampMicrosecondType>()
                    .values()
                    .iter()
                    .copied()
                    .collect(),
            ),
            DataType::Timestamp(TimeUnit::Nanosecond, _) => Self::Int64(
                array
                    .as_primitive::<TimestampNanosecondType>()
                    .values()
                    .iter()
                    .copied()
                    .collect(),
            ),
            DataType::Decimal128(_, _) => Self::Int128(
                array
                    .as_primitive::<Decimal128Type>()
                    .values()
                    .iter()
                    .copied()
                    .collect(),
            ),
            DataType::Float32 => Self::Float32(
                array
                    .as_primitive::<Float32Type>()
                    .values()
                    .iter()
                    .copied()
                    .map(f32::to_bits)
                    .collect(),
            ),
            DataType::Float64 => Self::Float64(
                array
                    .as_primitive::<Float64Type>()
                    .values()
                    .iter()
                    .copied()
                    .map(f64::to_bits)
                    .collect(),
            ),
            DataType::Utf8 => Self::Utf8(
                array
                    .as_string::<i32>()
                    .iter()
                    .flatten()
                    .map(Box::from)
                    .collect(),
            ),
            DataType::LargeUtf8 => Self::Utf8(
                array
                    .as_string::<i64>()
                    .iter()
                    .flatten()
                    .map(Box::from)
                    .collect(),
            ),
            DataType::Utf8View => Self::Utf8(
                array
                    .as_string_view()
                    .iter()
                    .flatten()
                    .map(Box::from)
                    .collect(),
            ),
            DataType::Binary => Self::Binary(
                array
                    .as_binary::<i32>()
                    .iter()
                    .flatten()
                    .map(Box::from)
                    .collect(),
            ),
            DataType::LargeBinary => Self::Binary(
                array
                    .as_binary::<i64>()
                    .iter()
                    .flatten()
                    .map(Box::from)
                    .collect(),
            ),
            DataType::BinaryView => Self::Binary(
                array
                    .as_binary_view()
                    .iter()
                    .flatten()
                    .map(Box::from)
                    .collect(),
            ),
            DataType::FixedSizeBinary(_) => Self::Binary(
                array
                    .as_fixed_size_binary()
                    .iter()
                    .flatten()
                    .map(Box::from)
                    .collect(),
            ),
            DataType::Boolean => {
                let arr = array.as_boolean();
                let mut has_true = false;
                let mut has_false = false;
                for v in arr.values() {
                    if v {
                        has_true = true;
                    } else {
                        has_false = true;
                    }
                    if has_true && has_false {
                        break;
                    }
                }
                Self::Boolean {
                    has_true,
                    has_false,
                }
            }
            _ => {
                let scalars = (0..array.len())
                    .map(|i| {
                        Arc::new(Scalar::new(array.slice(i, 1)))
                            as Arc<dyn ArrowDatum + Send + Sync>
                    })
                    .collect();
                Self::Fallback(scalars)
            }
        }
    }

    fn eval(
        &self,
        column: &ArrayRef,
        negate: bool,
    ) -> std::result::Result<BooleanArray, ArrowError> {
        let len = column.len();
        let values = match self {
            Self::Int32(set) => match column.data_type() {
                DataType::Int32 => {
                    let arr = column.as_primitive::<Int32Type>();
                    BooleanBuffer::from_iter(arr.values().iter().map(|v| set.contains(v)))
                }
                DataType::Date32 => {
                    let arr = column.as_primitive::<Date32Type>();
                    BooleanBuffer::from_iter(arr.values().iter().map(|v| set.contains(v)))
                }
                other => {
                    return Err(ArrowError::InvalidArgumentError(format!(
                        "Unexpected column type {other} for Int32 InSet"
                    )));
                }
            },
            Self::Int64(set) => match column.data_type() {
                DataType::Int64 => {
                    let arr = column.as_primitive::<Int64Type>();
                    BooleanBuffer::from_iter(arr.values().iter().map(|v| set.contains(v)))
                }
                DataType::Time64(TimeUnit::Microsecond) => {
                    let arr = column.as_primitive::<Time64MicrosecondType>();
                    BooleanBuffer::from_iter(arr.values().iter().map(|v| set.contains(v)))
                }
                DataType::Timestamp(TimeUnit::Microsecond, _) => {
                    let arr = column.as_primitive::<TimestampMicrosecondType>();
                    BooleanBuffer::from_iter(arr.values().iter().map(|v| set.contains(v)))
                }
                DataType::Timestamp(TimeUnit::Nanosecond, _) => {
                    let arr = column.as_primitive::<TimestampNanosecondType>();
                    BooleanBuffer::from_iter(arr.values().iter().map(|v| set.contains(v)))
                }
                other => {
                    return Err(ArrowError::InvalidArgumentError(format!(
                        "Unexpected column type {other} for Int64 InSet"
                    )));
                }
            },
            Self::Int128(set) => {
                let arr = column.as_primitive::<Decimal128Type>();
                BooleanBuffer::from_iter(arr.values().iter().map(|v| set.contains(v)))
            }
            Self::Float32(set) => {
                let arr = column.as_primitive::<Float32Type>();
                BooleanBuffer::from_iter(arr.values().iter().map(|v| set.contains(&v.to_bits())))
            }
            Self::Float64(set) => {
                let arr = column.as_primitive::<Float64Type>();
                BooleanBuffer::from_iter(arr.values().iter().map(|v| set.contains(&v.to_bits())))
            }
            Self::Utf8(set) => match column.data_type() {
                DataType::Utf8 => {
                    let arr = column.as_string::<i32>();
                    BooleanBuffer::from_iter(
                        arr.iter().map(|opt| opt.is_some_and(|v| set.contains(v))),
                    )
                }
                DataType::LargeUtf8 => {
                    let arr = column.as_string::<i64>();
                    BooleanBuffer::from_iter(
                        arr.iter().map(|opt| opt.is_some_and(|v| set.contains(v))),
                    )
                }
                DataType::Utf8View => {
                    let arr = column.as_string_view();
                    BooleanBuffer::from_iter(
                        arr.iter().map(|opt| opt.is_some_and(|v| set.contains(v))),
                    )
                }
                other => {
                    return Err(ArrowError::InvalidArgumentError(format!(
                        "Unexpected column type {other} for Utf8 InSet"
                    )));
                }
            },
            Self::Binary(set) => match column.data_type() {
                DataType::Binary => {
                    let arr = column.as_binary::<i32>();
                    BooleanBuffer::from_iter(
                        arr.iter().map(|opt| opt.is_some_and(|v| set.contains(v))),
                    )
                }
                DataType::LargeBinary => {
                    let arr = column.as_binary::<i64>();
                    BooleanBuffer::from_iter(
                        arr.iter().map(|opt| opt.is_some_and(|v| set.contains(v))),
                    )
                }
                DataType::BinaryView => {
                    let arr = column.as_binary_view();
                    BooleanBuffer::from_iter(
                        arr.iter().map(|opt| opt.is_some_and(|v| set.contains(v))),
                    )
                }
                DataType::FixedSizeBinary(_) => {
                    let arr = column.as_fixed_size_binary();
                    BooleanBuffer::from_iter(
                        arr.iter().map(|opt| opt.is_some_and(|v| set.contains(v))),
                    )
                }
                other => {
                    return Err(ArrowError::InvalidArgumentError(format!(
                        "Unexpected column type {other} for Binary InSet"
                    )));
                }
            },
            Self::Boolean {
                has_true,
                has_false,
            } => match (*has_true, *has_false) {
                (true, true) => BooleanBuffer::new_set(len),
                (false, false) => BooleanBuffer::new_unset(len),
                (true, false) => column.as_boolean().values().clone(),
                (false, true) => !column.as_boolean().values(),
            },
            Self::Fallback(scalars) => {
                return if negate {
                    let mut acc = constant_bool_array(true, len);
                    for literal in scalars {
                        acc = and(&acc, &neq(column, literal.as_ref())?)?;
                    }
                    Ok(acc)
                } else {
                    let mut acc = constant_bool_array(false, len);
                    for literal in scalars {
                        acc = or(&acc, &eq(column, literal.as_ref())?)?;
                    }
                    Ok(acc)
                };
            }
        };

        let values = if negate { !&values } else { values };
        Ok(BooleanArray::new(values, column.nulls().cloned()))
    }
}

/// The row filter converts its batches to the table schema, so a literal already has the
/// column's Arrow type unless the two differ in representation only. Cast it in that case,
/// failing rather than letting a lossy cast turn it into null.
fn try_cast_array(
    array: &dyn Array,
    column_type: &DataType,
) -> std::result::Result<ArrayRef, ArrowError> {
    if array.data_type() == column_type {
        return Ok(array.slice(0, array.len()));
    }

    // `safe: false` makes arrow return an error where the default would produce null.
    let options = CastOptions {
        safe: false,
        ..Default::default()
    };
    cast_with_options(array, column_type, &options)
}

fn try_cast_literal(
    literal: &Arc<dyn ArrowDatum + Send + Sync>,
    column_type: &DataType,
) -> std::result::Result<Arc<dyn ArrowDatum + Send + Sync>, ArrowError> {
    let literal_array = literal.get().0;

    // No cast required
    if literal_array.data_type() == column_type {
        return Ok(Arc::clone(literal));
    }

    let literal_array = try_cast_array(literal_array, column_type)?;
    Ok(Arc::new(Scalar::new(literal_array)))
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};
    use std::sync::Arc;

    use arrow_array::{Array, ArrayRef, BooleanArray, Int32Array, RecordBatch};
    use arrow_schema::{ArrowError, DataType, Field, Schema as ArrowSchema};
    use parquet::schema::parser::parse_message_type;
    use parquet::schema::types::SchemaDescriptor;

    use super::{
        CollectFieldIdVisitor, PredicateConverter, constant_bool_array, residual_for_missing_fields,
    };
    use crate::arrow::reader::projection::build_field_id_map;
    use crate::expr::visitors::bound_predicate_visitor::visit;
    use crate::expr::{Bind, BoundPredicate, Predicate, Reference};
    use crate::spec::{
        Datum, Literal, NestedField, PartitionSpec, PrimitiveType, Schema, SchemaRef, Struct,
        StructType, Transform, Type,
    };

    fn table_schema_simple() -> SchemaRef {
        Arc::new(
            Schema::builder()
                .with_schema_id(1)
                .with_identifier_field_ids(vec![2])
                .with_fields(vec![
                    NestedField::optional(1, "foo", Type::Primitive(PrimitiveType::String)).into(),
                    NestedField::required(2, "bar", Type::Primitive(PrimitiveType::Int)).into(),
                    NestedField::optional(3, "baz", Type::Primitive(PrimitiveType::Boolean)).into(),
                    NestedField::optional(4, "qux", Type::Primitive(PrimitiveType::Float)).into(),
                ])
                .build()
                .unwrap(),
        )
    }

    #[test]
    fn test_collect_field_id() {
        let schema = table_schema_simple();
        let expr = Reference::new("qux").is_null();
        let bound_expr = expr.bind(schema, true).unwrap();

        let mut visitor = CollectFieldIdVisitor {
            field_ids: HashSet::default(),
        };
        visit(&mut visitor, &bound_expr).unwrap();

        let mut expected = HashSet::default();
        expected.insert(4_i32);

        assert_eq!(visitor.field_ids, expected);
    }

    #[test]
    fn test_collect_field_id_with_and() {
        let schema = table_schema_simple();
        let expr = Reference::new("qux")
            .is_null()
            .and(Reference::new("baz").is_null());
        let bound_expr = expr.bind(schema, true).unwrap();

        let mut visitor = CollectFieldIdVisitor {
            field_ids: HashSet::default(),
        };
        visit(&mut visitor, &bound_expr).unwrap();

        let mut expected = HashSet::default();
        expected.insert(4_i32);
        expected.insert(3);

        assert_eq!(visitor.field_ids, expected);
    }

    #[test]
    fn test_collect_field_id_with_or() {
        let schema = table_schema_simple();
        let expr = Reference::new("qux")
            .is_null()
            .or(Reference::new("baz").is_null());
        let bound_expr = expr.bind(schema, true).unwrap();

        let mut visitor = CollectFieldIdVisitor {
            field_ids: HashSet::default(),
        };
        visit(&mut visitor, &bound_expr).unwrap();

        let mut expected = HashSet::default();
        expected.insert(4_i32);
        expected.insert(3);

        assert_eq!(visitor.field_ids, expected);
    }

    #[test]
    fn test_constant_bool_array() {
        for len in [0, 8192] {
            let all_true = constant_bool_array(true, len);
            assert_eq!(all_true.len(), len);
            assert_eq!(all_true.null_count(), 0);
            assert!(all_true.iter().all(|v| v == Some(true)));

            let all_false = constant_bool_array(false, len);
            assert_eq!(all_false.len(), len);
            assert_eq!(all_false.null_count(), 0);
            assert!(all_false.iter().all(|v| v == Some(false)));
        }
    }

    /// Evaluates `predicate`, bound to `schema`, on `batch` read from a Parquet file of
    /// `message_type`.
    fn apply_predicate_to_batch(
        predicate: Predicate,
        schema: SchemaRef,
        message_type: &str,
        batch: RecordBatch,
    ) -> Result<BooleanArray, ArrowError> {
        let bound = predicate.bind(schema, true).unwrap();
        let parquet_type = parse_message_type(message_type).expect("parse schema");
        let parquet_schema = SchemaDescriptor::new(Arc::new(parquet_type));
        let column_map = build_field_id_map(&parquet_schema).unwrap().unwrap();
        let column_indices: Vec<usize> = (0..parquet_schema.num_columns()).collect();

        let mut converter = PredicateConverter {
            parquet_schema: &parquet_schema,
            column_map: &column_map,
            column_indices: &column_indices,
        };

        let mut predicate_fn = visit(&mut converter, &bound).unwrap();
        predicate_fn(batch)
    }

    #[test]
    fn test_predicate_converter_nan() {
        use arrow_array::Float32Array;

        const QUX: &str = "message schema { optional float qux = 4; }";
        let schema = table_schema_simple();
        let arrow_schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "qux",
            DataType::Float32,
            true,
        )]));
        let values = vec![Some(1.0f32), Some(f32::NAN), None, Some(0.0f32)];

        // is_nan: non-null-propagating per Java's implementation - NULL → false
        let batch = RecordBatch::try_new(
            arrow_schema.clone(),
            vec![Arc::new(Float32Array::from(values.clone()))],
        )
        .unwrap();
        let result =
            apply_predicate_to_batch(Reference::new("qux").is_nan(), schema.clone(), QUX, batch)
                .unwrap();
        assert_eq!(
            [
                result.value(0),
                result.value(1),
                result.value(2),
                result.value(3)
            ],
            [false, true, false, false]
        );
        assert!(!result.is_null(2));

        // not_nan: non-null-propagating per Java's implementation - NULL → true
        let batch =
            RecordBatch::try_new(arrow_schema, vec![Arc::new(Float32Array::from(values))]).unwrap();
        let result =
            apply_predicate_to_batch(Reference::new("qux").is_not_nan(), schema, QUX, batch)
                .unwrap();
        assert_eq!(
            [
                result.value(0),
                result.value(1),
                result.value(2),
                result.value(3)
            ],
            [true, false, true, true]
        );
        assert!(!result.is_null(2));
    }

    /// Returns the residual of `predicate` for a data file that stores only field 1.
    fn residual_for_file_with_field_1(
        schema: &SchemaRef,
        predicate: Predicate,
        partition: Option<(&PartitionSpec, &Struct)>,
    ) -> BoundPredicate {
        let predicate = predicate.bind(schema.clone(), true).unwrap();
        let mut collector = CollectFieldIdVisitor {
            field_ids: HashSet::default(),
        };
        visit(&mut collector, &predicate).unwrap();
        residual_for_missing_fields(
            predicate,
            &collector.field_ids(),
            &HashMap::from([(1, 0)]),
            schema,
            partition.map(|(spec, _)| spec),
            partition.map(|(_, data)| data),
        )
        .unwrap()
    }

    /// Asserts that each predicate in `always_true` has the residual `AlwaysTrue` and each in
    /// `always_false` has `AlwaysFalse`, for a file that doesn't store the field `field`.
    fn assert_residuals_for_missing_field_with_initial_default(
        field: NestedField,
        always_true: Vec<Predicate>,
        always_false: Vec<Predicate>,
    ) {
        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                    field.into(),
                ])
                .build()
                .unwrap(),
        );

        let cases = always_true
            .into_iter()
            .map(|predicate| (predicate, BoundPredicate::AlwaysTrue))
            .chain(
                always_false
                    .into_iter()
                    .map(|predicate| (predicate, BoundPredicate::AlwaysFalse)),
            );
        for (predicate, expected) in cases {
            let message = predicate.to_string();
            let residual = residual_for_file_with_field_1(&schema, predicate, None);
            assert_eq!(residual, expected, "{message}");
        }
    }

    /// Mirrors Java's `TestMetricsRowGroupFilter.testColumnNotInFileWithInitialDefault`.
    #[test]
    fn test_residual_for_missing_string_field_with_initial_default() {
        let country = || Reference::new("country");
        let string = Datum::string;
        assert_residuals_for_missing_field_with_initial_default(
            NestedField::optional(99, "country", Type::Primitive(PrimitiveType::String))
                .with_initial_default(Literal::string("US")),
            vec![
                country().equal_to(string("US")),
                country().is_not_null(),
                country().not_equal_to(string("CA")),
                country().is_in([string("US"), string("MX")]),
                country().is_not_in([string("CA"), string("MX")]),
                country().greater_than_or_equal_to(string("US")),
                country().less_than(string("ZW")),
                country().starts_with(string("U")),
                country().not_starts_with(string("X")),
            ],
            vec![
                country().equal_to(string("CA")),
                country().is_null(),
                country().not_equal_to(string("US")),
                country().is_in([string("CA"), string("MX")]),
                country().is_not_in([string("US"), string("MX")]),
                country().less_than(string("AD")),
                country().greater_than(string("US")),
                country().starts_with(string("X")),
                country().not_starts_with(string("U")),
            ],
        );
    }

    /// Mirrors Java's `TestMetricsRowGroupFilter.testDoubleColumnNotInFileWithInitialDefault`.
    #[test]
    fn test_residual_for_missing_double_field_with_initial_default() {
        assert_residuals_for_missing_field_with_initial_default(
            NestedField::optional(101, "measurement", Type::Primitive(PrimitiveType::Double))
                .with_initial_default(Literal::double(12.5)),
            vec![Reference::new("measurement").is_not_nan()],
            vec![Reference::new("measurement").is_nan()],
        );
    }

    /// Covers which value a leaf is evaluated against, and which leaves are kept.
    #[test]
    fn test_residual_for_missing_fields() {
        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::required(1, "a", Type::Primitive(PrimitiveType::Long))
                        .with_initial_default(Literal::long(5))
                        .into(),
                    NestedField::optional(2, "b", Type::Primitive(PrimitiveType::Long))
                        .with_initial_default(Literal::long(7))
                        .into(),
                    NestedField::optional(4, "d", Type::Primitive(PrimitiveType::Long)).into(),
                    NestedField::optional(5, "p", Type::Primitive(PrimitiveType::Long))
                        .with_initial_default(Literal::long(7))
                        .into(),
                    NestedField::optional(6, "q", Type::Primitive(PrimitiveType::Long))
                        .with_initial_default(Literal::long(7))
                        .into(),
                    NestedField::optional(
                        7,
                        "s",
                        Type::Struct(StructType::new(vec![
                            NestedField::optional(8, "x", Type::Primitive(PrimitiveType::Long))
                                .with_initial_default(Literal::long(7))
                                .into(),
                        ])),
                    )
                    .into(),
                ])
                .build()
                .unwrap(),
        );
        let partition_spec = PartitionSpec::builder(schema.clone())
            .add_partition_field("a", "a", Transform::Identity)
            .unwrap()
            .add_partition_field("p", "p", Transform::Identity)
            .unwrap()
            .add_partition_field("q", "q_bucket", Transform::Bucket(4))
            .unwrap()
            .build()
            .unwrap();
        let partition = Struct::from_iter([
            Some(Literal::long(100)),
            Some(Literal::long(9)),
            Some(Literal::int(2)),
        ]);

        let bind = |predicate: Predicate| predicate.bind(schema.clone(), true).unwrap();
        let cases = [
            (
                "p = 9 uses the identity partition value over the initial-default",
                Reference::new("p").equal_to(Datum::long(9)),
                BoundPredicate::AlwaysTrue,
            ),
            (
                "p = 7",
                Reference::new("p").equal_to(Datum::long(7)),
                BoundPredicate::AlwaysFalse,
            ),
            (
                "q = 7 ignores the bucket partition value",
                Reference::new("q").equal_to(Datum::long(7)),
                BoundPredicate::AlwaysTrue,
            ),
            (
                "a = 3 reads the file despite a partition value and initial-default",
                Reference::new("a").equal_to(Datum::long(3)),
                bind(Reference::new("a").equal_to(Datum::long(3))),
            ),
            (
                "d IS NULL has no value to apply",
                Reference::new("d").is_null(),
                bind(Reference::new("d").is_null()),
            ),
            (
                "s.x = 7 is nested",
                Reference::new("s.x").equal_to(Datum::long(7)),
                bind(Reference::new("s.x").equal_to(Datum::long(7))),
            ),
            (
                "NOT (b = 7)",
                !Reference::new("b").equal_to(Datum::long(7)),
                BoundPredicate::AlwaysFalse,
            ),
            (
                "a > 0 AND b = 8",
                Reference::new("a")
                    .greater_than(Datum::long(0))
                    .and(Reference::new("b").equal_to(Datum::long(8))),
                BoundPredicate::AlwaysFalse,
            ),
            (
                "b = 7 AND a > 0",
                Reference::new("b")
                    .equal_to(Datum::long(7))
                    .and(Reference::new("a").greater_than(Datum::long(0))),
                bind(Reference::new("a").greater_than(Datum::long(0))),
            ),
            (
                "b = 7 OR d = 1",
                Reference::new("b")
                    .equal_to(Datum::long(7))
                    .or(Reference::new("d").equal_to(Datum::long(1))),
                BoundPredicate::AlwaysTrue,
            ),
            (
                "d = 1 OR b = 8",
                Reference::new("d")
                    .equal_to(Datum::long(1))
                    .or(Reference::new("b").equal_to(Datum::long(8))),
                bind(Reference::new("d").equal_to(Datum::long(1))),
            ),
            (
                "(a > 0 AND d IS NULL) OR b = 8 keeps the AND",
                Reference::new("a")
                    .greater_than(Datum::long(0))
                    .and(Reference::new("d").is_null())
                    .or(Reference::new("b").equal_to(Datum::long(8))),
                bind(
                    Reference::new("a")
                        .greater_than(Datum::long(0))
                        .and(Reference::new("d").is_null()),
                ),
            ),
            (
                "the keep predicate of an equality delete on b = 7 drops every row",
                Reference::new("b")
                    .is_null()
                    .or(Reference::new("b").not_equal_to(Datum::long(7))),
                BoundPredicate::AlwaysFalse,
            ),
            (
                "the keep predicate of an equality delete on b = 5 keeps every row",
                Reference::new("b")
                    .is_null()
                    .or(Reference::new("b").not_equal_to(Datum::long(5))),
                BoundPredicate::AlwaysTrue,
            ),
        ];

        for (name, predicate, expected) in cases {
            let residual = residual_for_file_with_field_1(
                &schema,
                predicate,
                Some((&partition_spec, &partition)),
            );
            assert_eq!(residual, expected, "{name}");
        }
    }

    /// A literal that does not fit the column type fails the predicate instead of becoming null.
    #[test]
    fn test_predicate_converter_rejects_lossy_literal_cast() {
        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::required(1, "x", Type::Primitive(PrimitiveType::Long)).into(),
                ])
                .build()
                .unwrap(),
        );
        // An `int` batch that was not converted to the table's `long`.
        let column = Arc::new(Int32Array::from(vec![1])) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("x", column)]).unwrap();
        let result = apply_predicate_to_batch(
            Reference::new("x").less_than(Datum::long(i64::from(i32::MAX) + 1)),
            schema,
            "message schema { required int32 x = 1; }",
            batch,
        );
        assert!(matches!(result, Err(ArrowError::CastError(_))));
    }

    #[test]
    fn test_predicate_converter_in_and_not_in_nulls() {
        use arrow_array::{LargeStringArray, StringArray, StringViewArray};

        let int_schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::optional(1, "x", Type::Primitive(PrimitiveType::Int)).into(),
                ])
                .build()
                .unwrap(),
        );
        let int_batch = RecordBatch::try_from_iter([(
            "x",
            Arc::new(Int32Array::from(vec![Some(1), Some(2), None, Some(3)])) as ArrayRef,
        )])
        .unwrap();

        let in_res = apply_predicate_to_batch(
            Reference::new("x").is_in([Datum::int(1), Datum::int(3)]),
            int_schema.clone(),
            "message schema { optional int32 x = 1; }",
            int_batch.clone(),
        )
        .unwrap();
        assert_eq!(
            in_res,
            BooleanArray::from(vec![Some(true), Some(false), None, Some(true)])
        );

        let not_in_res = apply_predicate_to_batch(
            Reference::new("x").is_not_in([Datum::int(1), Datum::int(3)]),
            int_schema,
            "message schema { optional int32 x = 1; }",
            int_batch,
        )
        .unwrap();
        assert_eq!(
            not_in_res,
            BooleanArray::from(vec![Some(false), Some(true), None, Some(false)])
        );

        let str_schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::optional(1, "s", Type::Primitive(PrimitiveType::String)).into(),
                ])
                .build()
                .unwrap(),
        );
        let str_arrays: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(vec![Some("a"), Some("b"), None])),
            Arc::new(LargeStringArray::from(vec![Some("a"), Some("b"), None])),
            Arc::new(StringViewArray::from(vec![Some("a"), Some("b"), None])),
        ];
        for arr in str_arrays {
            let batch = RecordBatch::try_from_iter([("s", arr)]).unwrap();
            let res = apply_predicate_to_batch(
                Reference::new("s").is_in([Datum::string("a"), Datum::string("c")]),
                str_schema.clone(),
                "message schema { optional binary s (STRING) = 1; }",
                batch,
            )
            .unwrap();
            assert_eq!(res, BooleanArray::from(vec![Some(true), Some(false), None]));
        }
    }

    #[test]
    fn test_predicate_converter_in_empty_and_single() {
        use fnv::FnvHashSet;

        use crate::expr::{PredicateOperator, Reference, SetExpression};

        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::optional(1, "x", Type::Primitive(PrimitiveType::Int)).into(),
                ])
                .build()
                .unwrap(),
        );
        let parquet_type = parse_message_type("message schema { optional int32 x = 1; }").unwrap();
        let parquet_schema = SchemaDescriptor::new(Arc::new(parquet_type));
        let column_map = build_field_id_map(&parquet_schema).unwrap().unwrap();
        let column_indices: Vec<usize> = (0..parquet_schema.num_columns()).collect();
        let batch = RecordBatch::try_from_iter([(
            "x",
            Arc::new(Int32Array::from(vec![Some(1), Some(2), None])) as ArrayRef,
        )])
        .unwrap();

        let mut converter = PredicateConverter {
            parquet_schema: &parquet_schema,
            column_map: &column_map,
            column_indices: &column_indices,
        };
        let reference = Reference::new("x").bind(schema, true).unwrap();

        let empty_in = BoundPredicate::Set(SetExpression::new(
            PredicateOperator::In,
            reference.clone(),
            FnvHashSet::default(),
        ));
        let mut pred = visit(&mut converter, &empty_in).unwrap();
        assert_eq!(
            pred(batch.clone()).unwrap(),
            BooleanArray::from(vec![false, false, false])
        );

        let empty_not_in = BoundPredicate::Set(SetExpression::new(
            PredicateOperator::NotIn,
            reference.clone(),
            FnvHashSet::default(),
        ));
        let mut pred = visit(&mut converter, &empty_not_in).unwrap();
        assert_eq!(
            pred(batch.clone()).unwrap(),
            BooleanArray::from(vec![true, true, true])
        );

        let mut one_lit = FnvHashSet::default();
        one_lit.insert(Datum::int(1));
        let single_in = BoundPredicate::Set(SetExpression::new(
            PredicateOperator::In,
            reference,
            one_lit,
        ));
        let mut pred = visit(&mut converter, &single_in).unwrap();
        assert_eq!(
            pred(batch).unwrap(),
            BooleanArray::from(vec![Some(true), Some(false), None])
        );
    }

    #[test]
    fn test_predicate_converter_in_float_edge_cases() {
        use arrow_array::Float64Array;

        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::optional(1, "f", Type::Primitive(PrimitiveType::Double)).into(),
                ])
                .build()
                .unwrap(),
        );
        let batch = RecordBatch::try_from_iter([(
            "f",
            Arc::new(Float64Array::from(vec![
                Some(-0.0),
                Some(0.0),
                Some(1.0),
                Some(f64::NAN),
                None,
            ])) as ArrayRef,
        )])
        .unwrap();

        let in_res = apply_predicate_to_batch(
            Reference::new("f").is_in([Datum::double(0.0), Datum::double(f64::NAN)]),
            schema.clone(),
            "message schema { optional double f = 1; }",
            batch.clone(),
        )
        .unwrap();
        assert_eq!(
            in_res,
            BooleanArray::from(vec![
                Some(false),
                Some(true),
                Some(false),
                Some(true),
                None,
            ])
        );

        let not_in_res = apply_predicate_to_batch(
            Reference::new("f").is_not_in([Datum::double(0.0), Datum::double(f64::NAN)]),
            schema,
            "message schema { optional double f = 1; }",
            batch,
        )
        .unwrap();
        assert_eq!(
            not_in_res,
            BooleanArray::from(vec![
                Some(true),
                Some(false),
                Some(true),
                Some(false),
                None,
            ])
        );
    }

    /// Multi-literal `IN` / `NOT IN` must agree with the `=` / `!=` kernel path (bitwise float
    /// equality: `-0.0 != 0.0`, `NaN == NaN`), which bloom-filter pruning relies on.
    #[test]
    fn test_predicate_converter_in_matches_eq_kernel_for_floats() {
        use arrow_array::{Float32Array, Float64Array};

        let literal_sets: [&[f64]; 3] = [&[0.0, f64::NAN, 1.5], &[-0.0, 2.0], &[f64::NAN, -1.0]];
        let values = [
            Some(-0.0),
            Some(0.0),
            Some(1.5),
            Some(2.0),
            Some(-1.0),
            Some(f64::NAN),
            Some(f64::INFINITY),
            None,
        ];

        for (iceberg_type, message_type) in [
            (PrimitiveType::Float, "message schema { optional float f = 1; }"),
            (PrimitiveType::Double, "message schema { optional double f = 1; }"),
        ] {
            let schema = Arc::new(
                Schema::builder()
                    .with_fields(vec![
                        NestedField::optional(1, "f", Type::Primitive(iceberg_type.clone())).into(),
                    ])
                    .build()
                    .unwrap(),
            );
            let column: ArrayRef = match iceberg_type {
                PrimitiveType::Float => Arc::new(Float32Array::from(
                    values
                        .iter()
                        .map(|v| v.map(|v| v as f32))
                        .collect::<Vec<_>>(),
                )),
                _ => Arc::new(Float64Array::from(values.to_vec())),
            };
            let batch = RecordBatch::try_from_iter([("f", column)]).unwrap();
            let datum = |v: f64| match iceberg_type {
                PrimitiveType::Float => Datum::float(v as f32),
                _ => Datum::double(v),
            };

            for literals in literal_sets {
                let run = |predicate: Predicate| {
                    apply_predicate_to_batch(predicate, schema.clone(), message_type, batch.clone())
                        .unwrap()
                };
                let eq_chain = literals
                    .iter()
                    .map(|&v| Reference::new("f").equal_to(datum(v)))
                    .reduce(Predicate::or)
                    .unwrap();
                let not_eq_chain = literals
                    .iter()
                    .map(|&v| Reference::new("f").not_equal_to(datum(v)))
                    .reduce(Predicate::and)
                    .unwrap();

                assert_eq!(
                    run(Reference::new("f").is_in(literals.iter().map(|&v| datum(v)))),
                    run(eq_chain),
                    "IN {literals:?} on {iceberg_type:?}"
                );
                assert_eq!(
                    run(Reference::new("f").is_not_in(literals.iter().map(|&v| datum(v)))),
                    run(not_eq_chain),
                    "NOT IN {literals:?} on {iceberg_type:?}"
                );
            }
        }
    }

    #[test]
    fn test_predicate_converter_in_rejects_lossy_literal_cast() {
        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::required(1, "x", Type::Primitive(PrimitiveType::Long)).into(),
                ])
                .build()
                .unwrap(),
        );
        let column = Arc::new(Int32Array::from(vec![1])) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("x", column)]).unwrap();
        let result = apply_predicate_to_batch(
            Reference::new("x").is_in([Datum::long(1), Datum::long(i64::from(i32::MAX) + 1)]),
            schema,
            "message schema { required int32 x = 1; }",
            batch,
        );
        assert!(matches!(result, Err(ArrowError::CastError(_))));
    }

    #[test]
    fn test_predicate_converter_in_dictionary_fallback_and_multi_batch() {
        use arrow_array::DictionaryArray;

        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::optional(1, "s", Type::Primitive(PrimitiveType::String)).into(),
                ])
                .build()
                .unwrap(),
        );
        let dict: DictionaryArray<arrow_array::types::Int32Type> =
            vec![Some("a"), Some("b"), None].into_iter().collect();
        let batch = RecordBatch::try_from_iter([("s", Arc::new(dict) as ArrayRef)]).unwrap();

        let bound = Reference::new("s")
            .is_in([Datum::string("a"), Datum::string("c")])
            .bind(schema, true)
            .unwrap();
        let parquet_type =
            parse_message_type("message schema { optional binary s (STRING) = 1; }").unwrap();
        let parquet_schema = SchemaDescriptor::new(Arc::new(parquet_type));
        let column_map = build_field_id_map(&parquet_schema).unwrap().unwrap();
        let column_indices: Vec<usize> = (0..parquet_schema.num_columns()).collect();

        let mut converter = PredicateConverter {
            parquet_schema: &parquet_schema,
            column_map: &column_map,
            column_indices: &column_indices,
        };
        let mut pred = visit(&mut converter, &bound).unwrap();
        assert_eq!(
            pred(batch.clone()).unwrap(),
            BooleanArray::from(vec![Some(true), Some(false), None])
        );
        assert_eq!(
            pred(batch).unwrap(),
            BooleanArray::from(vec![Some(true), Some(false), None])
        );
    }
}
