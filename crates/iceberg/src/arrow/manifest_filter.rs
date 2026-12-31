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

//! Filtering manifests read into Arrow by a scan's row filter.

use std::cell::OnceCell;
use std::collections::HashMap;
use std::str::from_utf8;
use std::sync::Arc;

use arrow_arith::boolean::{and, is_not_null, is_null, not, or};
use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Decimal128Array, Float32Array, Float64Array,
    Int32Array, Int64Array, RecordBatch, Scalar,
};
use arrow_buffer::{BooleanBuffer, BooleanBufferBuilder};
use arrow_ord::cmp::{eq, gt, gt_eq, lt, lt_eq};
use arrow_schema::ArrowError;
use arrow_select::nullif::nullif;
use arrow_select::take::take;
use fnv::FnvHashSet;
use typed_builder::TypedBuilder;

use crate::error::invalid_data;
use crate::expr::visitors::bound_predicate_visitor::{BoundPredicateVisitor, visit};
use crate::expr::visitors::inclusive_projection::project_partition_filter;
use crate::expr::visitors::manifest_evaluator::IN_PREDICATE_LIMIT;
use crate::expr::{Bind, BoundPredicate, BoundReference, Predicate};
use crate::spec::decimal_utils::i128_from_be_bytes;
use crate::spec::{Datum, PartitionSpecRef, PrimitiveLiteral, PrimitiveType, SchemaRef};
use crate::{Error, ErrorKind, Result};

/// Evaluates a row filter against batches from
/// [`read_manifest_list`](crate::arrow::read_manifest_list), with the same
/// results as the manifest pruning in [`TableScan`](crate::scan::TableScan).
///
/// # Example
///
/// ```
/// use std::sync::Arc;
///
/// use iceberg::arrow::{ManifestFilter, read_manifest_list};
/// use iceberg::expr::Reference;
/// use iceberg::spec::{Datum, NestedField, PartitionSpec, PrimitiveType, Schema, Type};
///
/// let schema = Arc::new(
///     Schema::builder()
///         .with_fields(vec![
///             NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
///         ])
///         .build()?,
/// );
/// let filter = ManifestFilter::builder()
///     .schema(schema.clone())
///     .partition_specs(vec![Arc::new(PartitionSpec::unpartition_spec())])
///     .filter(Reference::new("id").equal_to(Datum::long(1)))
///     .build()?;
///
/// let bytes = std::fs::read(concat!(
///     env!("CARGO_MANIFEST_DIR"),
///     "/testdata/manifests_lists/manifest-list-v2-2.avro"
/// ))?;
/// for batch in read_manifest_list(&bytes)? {
///     // An unpartitioned manifest may contain any row.
///     let mask = filter.manifest_list_mask(&batch?)?;
///     assert!(mask.values().iter().all(|might_match| might_match));
/// }
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug, TypedBuilder)]
#[builder(build_method(into = Result<ManifestFilter>))]
pub struct ManifestFilter {
    /// The schema to bind the filter to. `TableScan` uses the table's current
    /// schema, or the snapshot's schema when it reads an older snapshot.
    schema: SchemaRef,
    /// Every partition spec the manifest list references, usually all of the
    /// table's specs.
    partition_specs: Vec<PartitionSpecRef>,
    /// The row filter.
    filter: Predicate,
    /// Whether the filter matches field names case-sensitively.
    #[builder(default = true)]
    case_sensitive: bool,
    /// The filter projected to each spec's partition values, by spec ID.
    #[builder(setter(skip), default)]
    partition_filters: HashMap<i32, BoundPredicate>,
}

impl From<ManifestFilter> for Result<ManifestFilter> {
    fn from(mut manifest_filter: ManifestFilter) -> Self {
        // `TableScanBuilder::with_filter` rewrites NOT the same way, and the
        // projection rejects NOT.
        let filter = manifest_filter.filter.clone().rewrite_not().bind(
            manifest_filter.schema.clone(),
            manifest_filter.case_sensitive,
        )?;
        let mut partition_filters = HashMap::with_capacity(manifest_filter.partition_specs.len());
        for spec in &manifest_filter.partition_specs {
            // A spec that references a dropped source column can't prune, as in
            // `TableScan`.
            let partition_filter = project_partition_filter(
                &manifest_filter.schema,
                spec,
                &filter,
                manifest_filter.case_sensitive,
            )?
            .unwrap_or(BoundPredicate::AlwaysTrue);
            if partition_filters
                .insert(spec.spec_id(), partition_filter)
                .is_some()
            {
                return Err(invalid_data!(
                    "duplicate partition spec ID {}",
                    spec.spec_id()
                ));
            }
        }
        manifest_filter.partition_filters = partition_filters;
        Ok(manifest_filter)
    }
}

impl ManifestFilter {
    /// Returns true for each manifest in `batch` that may contain rows matching
    /// the filter, judged by its partition summaries.
    ///
    /// Unlike `TableScan`, this evaluates delete manifests without added or
    /// existing files, so their errors below are reported too.
    ///
    /// # Errors
    ///
    /// Returns an error if `batch` doesn't have the schema that
    /// [`read_manifest_list`](crate::arrow::read_manifest_list) returns, if a
    /// manifest's partition spec isn't one the filter was built with, or if the
    /// filter reads a partition summary that is missing or doesn't decode.
    pub fn manifest_list_mask(&self, batch: &RecordBatch) -> Result<BooleanArray> {
        let spec_ids = column(batch, "partition_spec_id")?
            .as_primitive_opt::<Int32Type>()
            .ok_or_else(|| invalid_data!("partition_spec_id is not an int column"))?;
        let partitions = column(batch, "partitions")?
            .as_list_opt::<i32>()
            .ok_or_else(|| invalid_data!("partitions is not a list column"))?;
        let summaries = SummaryColumns::try_new(partitions.values())?;

        // A manifest without partition summaries may contain any row, as in
        // `ManifestEvaluator`.
        let mut rows_by_spec: HashMap<i32, Vec<usize>> = HashMap::new();
        for row in 0..batch.num_rows() {
            if spec_ids.is_null(row) {
                return Err(invalid_data!("manifest has no partition_spec_id"));
            }
            // `TableScan` looks up the spec of every manifest it evaluates,
            // including manifests without partition summaries.
            let spec_id = spec_ids.value(row);
            if !self.partition_filters.contains_key(&spec_id) {
                return Err(invalid_data!("no partition spec with ID {spec_id}"));
            }
            if partitions.is_valid(row) && partitions.value_length(row) > 0 {
                rows_by_spec.entry(spec_id).or_default().push(row);
            }
        }

        let mut mask = BooleanBufferBuilder::new(batch.num_rows());
        mask.append_n(batch.num_rows(), true);
        for (spec_id, rows) in rows_by_spec {
            let partition_filter = self
                .partition_filters
                .get(&spec_id)
                .ok_or_else(|| invalid_data!("no partition spec with ID {spec_id}"))?;
            if matches!(partition_filter, BoundPredicate::AlwaysTrue) {
                continue;
            }
            let mut visitor = SummaryVisitor {
                summaries: &summaries,
                starts: rows
                    .iter()
                    .map(|&row| partitions.value_offsets()[row])
                    .collect(),
                lengths: rows
                    .iter()
                    .map(|&row| partitions.value_length(row))
                    .collect(),
                fields: HashMap::new(),
            };
            let spec_mask = visit(&mut visitor, partition_filter)?;
            for (index, row) in rows.into_iter().enumerate() {
                mask.set_bit(row, spec_mask.value(index));
            }
        }
        Ok(BooleanArray::new(mask.finish(), None))
    }
}

fn column<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a ArrayRef> {
    batch
        .column_by_name(name)
        .ok_or_else(|| invalid_data!("manifest list batch has no {name} column"))
}

/// The `field_summary` columns of a manifest list's `partitions`, with one row
/// per summary.
struct SummaryColumns<'a> {
    contains_null: &'a BooleanArray,
    contains_nan: &'a BooleanArray,
    lower_bound: &'a BinaryArray,
    upper_bound: &'a BinaryArray,
}

impl<'a> SummaryColumns<'a> {
    fn try_new(summaries: &'a ArrayRef) -> Result<Self> {
        let summaries = summaries
            .as_struct_opt()
            .ok_or_else(|| invalid_data!("partitions is not a list of structs"))?;
        let field = |name: &str| {
            summaries
                .column_by_name(name)
                .ok_or_else(|| invalid_data!("partition summaries have no {name} field"))
        };
        let boolean = |name: &str| {
            field(name)?
                .as_boolean_opt()
                .ok_or_else(|| invalid_data!("partition summary {name} is not a boolean"))
        };
        let binary = |name: &str| {
            field(name)?
                .as_binary_opt::<i32>()
                .ok_or_else(|| invalid_data!("partition summary {name} is not binary"))
        };
        Ok(Self {
            contains_null: boolean("contains_null")?,
            contains_nan: boolean("contains_nan")?,
            lower_bound: binary("lower_bound")?,
            upper_bound: binary("upper_bound")?,
        })
    }
}

/// One partition field's summaries for the rows being evaluated.
struct FieldSummaries {
    contains_null: BooleanArray,
    /// Null where the manifest list doesn't say.
    contains_nan: BooleanArray,
    lower_bound: BinaryArray,
    upper_bound: BinaryArray,
    field_type: PrimitiveType,
    /// The bounds decoded by `decode_bounds` when a comparison first reads
    /// them, as `ManifestEvaluator` decodes only the bound it compares.
    lower: OnceCell<ArrayRef>,
    upper: OnceCell<ArrayRef>,
}

impl FieldSummaries {
    fn lower(&self) -> Result<&ArrayRef> {
        decoded(&self.lower, &self.lower_bound, &self.field_type)
    }

    fn upper(&self) -> Result<&ArrayRef> {
        decoded(&self.upper, &self.upper_bound, &self.field_type)
    }

    /// Whether every partition value is null, as in `ManifestEvaluator`.
    fn are_all_null(&self) -> Result<BooleanArray> {
        let all_null = and(&self.contains_null, &is_null(&self.lower_bound)?)?;
        if matches!(
            self.field_type,
            PrimitiveType::Float | PrimitiveType::Double
        ) {
            // NaN values have no bounds either, so a float field is all null
            // only if it's known to contain no NaN.
            let no_nan = null_as_false(&not(&self.contains_nan)?);
            Ok(and(&all_null, &no_nan)?)
        } else {
            Ok(all_null)
        }
    }

    /// The field's single value where it has one, and null elsewhere, as in
    /// `ManifestEvaluator::unique_value`. A field has a single value if it has
    /// no nulls, equal bounds, and, for floats, is known to contain no NaN.
    /// Bounds are decoded only where those other conditions hold.
    fn unique_value(&self) -> Result<ArrayRef> {
        let mut candidate = and(
            &not(&self.contains_null)?,
            &and(
                &is_not_null(&self.lower_bound)?,
                &is_not_null(&self.upper_bound)?,
            )?,
        )?;
        if matches!(
            self.field_type,
            PrimitiveType::Float | PrimitiveType::Double
        ) {
            candidate = and(&candidate, &null_as_false(&not(&self.contains_nan)?))?;
        }
        let skip = not(&candidate)?;
        let lower = decode_bounds(&null_where(&self.lower_bound, &skip)?, &self.field_type)?;
        let upper = decode_bounds(&null_where(&self.upper_bound, &skip)?, &self.field_type)?;
        let single = null_as_false(&eq(&lower, &upper)?);
        Ok(nullif(&lower, &not(&single)?)?)
    }
}

/// Evaluates a partition filter over the summaries of the manifests whose
/// summaries start at `starts` and have `lengths`.
struct SummaryVisitor<'a> {
    summaries: &'a SummaryColumns<'a>,
    starts: Vec<i32>,
    lengths: Vec<i32>,
    /// Summaries by partition field position, taken when a predicate first
    /// references the field.
    fields: HashMap<usize, FieldSummaries>,
}

impl SummaryVisitor<'_> {
    fn field(&mut self, reference: &BoundReference) -> Result<&FieldSummaries> {
        let position = reference.accessor().position();
        if !self.fields.contains_key(&position) {
            let field_type = reference
                .field()
                .field_type
                .as_primitive_type()
                .ok_or_else(|| invalid_data!("partition field is not a primitive type"))?;
            let offset = i32::try_from(position)?;
            let indices = Int32Array::from(
                self.starts
                    .iter()
                    .zip(&self.lengths)
                    .map(|(start, &length)| {
                        if offset >= length {
                            return Err(invalid_data!(
                                "manifest has {length} partition summaries, but the filter reads partition field {position}"
                            ));
                        }
                        start
                            .checked_add(offset)
                            .ok_or_else(|| invalid_data!("partition summary index overflows"))
                    })
                    .collect::<Result<Vec<_>>>()?,
            );
            let take_boolean = |array: &BooleanArray| -> Result<BooleanArray> {
                Ok(take(array, &indices, None)?.as_boolean().clone())
            };
            let take_binary = |array: &BinaryArray| -> Result<BinaryArray> {
                Ok(take(array, &indices, None)?.as_binary::<i32>().clone())
            };
            let summaries = FieldSummaries {
                contains_null: null_as_false(&take_boolean(self.summaries.contains_null)?),
                contains_nan: take_boolean(self.summaries.contains_nan)?,
                lower_bound: take_binary(self.summaries.lower_bound)?,
                upper_bound: take_binary(self.summaries.upper_bound)?,
                field_type: field_type.clone(),
                lower: OnceCell::new(),
                upper: OnceCell::new(),
            };
            self.fields.insert(position, summaries);
        }
        Ok(&self.fields[&position])
    }

    fn constant(&self, value: bool) -> BooleanArray {
        let values = if value {
            BooleanBuffer::new_set(self.starts.len())
        } else {
            BooleanBuffer::new_unset(self.starts.len())
        };
        BooleanArray::new(values, None)
    }
}

impl BoundPredicateVisitor for SummaryVisitor<'_> {
    type T = BooleanArray;

    fn always_true(&mut self) -> Result<BooleanArray> {
        Ok(self.constant(true))
    }

    fn always_false(&mut self) -> Result<BooleanArray> {
        Ok(self.constant(false))
    }

    fn and(&mut self, lhs: BooleanArray, rhs: BooleanArray) -> Result<BooleanArray> {
        Ok(and(&lhs, &rhs)?)
    }

    fn or(&mut self, lhs: BooleanArray, rhs: BooleanArray) -> Result<BooleanArray> {
        Ok(or(&lhs, &rhs)?)
    }

    fn not(&mut self, _inner: BooleanArray) -> Result<BooleanArray> {
        Err(Error::new(
            ErrorKind::Unexpected,
            "not operator is not supported in partition filter",
        ))
    }

    fn is_null(&mut self, reference: &BoundReference, _: &BoundPredicate) -> Result<BooleanArray> {
        Ok(self.field(reference)?.contains_null.clone())
    }

    fn not_null(&mut self, reference: &BoundReference, _: &BoundPredicate) -> Result<BooleanArray> {
        Ok(not(&self.field(reference)?.are_all_null()?)?)
    }

    fn is_nan(&mut self, reference: &BoundReference, _: &BoundPredicate) -> Result<BooleanArray> {
        let field = self.field(reference)?;
        let no_nan = null_as_false(&not(&field.contains_nan)?);
        Ok(not(&or(&no_nan, &field.are_all_null()?)?)?)
    }

    fn not_nan(&mut self, reference: &BoundReference, _: &BoundPredicate) -> Result<BooleanArray> {
        // A field is all NaN if it contains NaN but no null and has no bounds.
        let field = self.field(reference)?;
        let all_nan = and(
            &and(
                &null_as_false(&field.contains_nan),
                &not(&field.contains_null)?,
            )?,
            &is_null(&field.lower_bound)?,
        )?;
        Ok(not(&all_nan)?)
    }

    fn less_than(
        &mut self,
        reference: &BoundReference,
        datum: &Datum,
        _: &BoundPredicate,
    ) -> Result<BooleanArray> {
        let literal = literal_scalar(datum)?;
        compare(lt, self.field(reference)?.lower()?, &literal)
    }

    fn less_than_or_eq(
        &mut self,
        reference: &BoundReference,
        datum: &Datum,
        _: &BoundPredicate,
    ) -> Result<BooleanArray> {
        let literal = literal_scalar(datum)?;
        compare(lt_eq, self.field(reference)?.lower()?, &literal)
    }

    fn greater_than(
        &mut self,
        reference: &BoundReference,
        datum: &Datum,
        _: &BoundPredicate,
    ) -> Result<BooleanArray> {
        let literal = literal_scalar(datum)?;
        compare(gt, self.field(reference)?.upper()?, &literal)
    }

    fn greater_than_or_eq(
        &mut self,
        reference: &BoundReference,
        datum: &Datum,
        _: &BoundPredicate,
    ) -> Result<BooleanArray> {
        let literal = literal_scalar(datum)?;
        compare(gt_eq, self.field(reference)?.upper()?, &literal)
    }

    fn eq(
        &mut self,
        reference: &BoundReference,
        datum: &Datum,
        _: &BoundPredicate,
    ) -> Result<BooleanArray> {
        let literal = literal_scalar(datum)?;
        let field = self.field(reference)?;
        // `ManifestEvaluator` reads neither bound of a manifest missing one,
        // and reads the upper bound only if the lower bound doesn't rule the
        // literal out.
        let lower = decode_bounds(
            &null_where(&field.lower_bound, &is_null(&field.upper_bound)?)?,
            &field.field_type,
        )?;
        let might_match_lower = compare(lt_eq, &lower, &literal)?;
        let upper = decode_bounds(
            &null_where(&field.upper_bound, &not(&might_match_lower)?)?,
            &field.field_type,
        )?;
        compare(gt_eq, &upper, &literal)
    }

    fn not_eq(
        &mut self,
        reference: &BoundReference,
        datum: &Datum,
        _: &BoundPredicate,
    ) -> Result<BooleanArray> {
        // `!=` can't match only if every value is the literal, which the
        // bounds show only when the field holds a single value. The bounds are
        // decoded before the literal is checked, as `ManifestEvaluator` does,
        // so a malformed bound fails the same way.
        let value = self.field(reference)?.unique_value()?;
        if out_of_range(datum) {
            return Ok(self.constant(true));
        }
        Ok(not(&compare(eq, &value, &literal_scalar(datum)?)?)?)
    }

    fn starts_with(
        &mut self,
        reference: &BoundReference,
        datum: &Datum,
        _: &BoundPredicate,
    ) -> Result<BooleanArray> {
        let prefix = string_literal(datum, "Cannot perform starts_with on non-string value")?;
        let field = self.field(reference)?;
        // Matches `ManifestEvaluator`, which compares the prefix with each
        // bound truncated to the prefix length.
        let values = BooleanBuffer::collect_bool(field.lower_bound.len(), |row| {
            let (Some(lower), Some(upper)) = (
                field
                    .lower_bound
                    .is_valid(row)
                    .then(|| field.lower_bound.value(row)),
                field
                    .upper_bound
                    .is_valid(row)
                    .then(|| field.upper_bound.value(row)),
            ) else {
                return false;
            };
            prefix >= &lower[..lower.len().min(prefix.len())]
                && prefix <= &upper[..upper.len().min(prefix.len())]
        });
        Ok(BooleanArray::new(values, None))
    }

    fn not_starts_with(
        &mut self,
        reference: &BoundReference,
        datum: &Datum,
        _: &BoundPredicate,
    ) -> Result<BooleanArray> {
        let prefix = string_literal(datum, "Cannot perform not_starts_with on non-string value")?;
        let field = self.field(reference)?;
        // Every value starts with the prefix only if both bounds do.
        let values = BooleanBuffer::collect_bool(field.lower_bound.len(), |row| {
            if field.contains_null.value(row)
                || field.lower_bound.is_null(row)
                || field.upper_bound.is_null(row)
            {
                return true;
            }
            let both_start_with_prefix = field.lower_bound.value(row).starts_with(prefix)
                && field.upper_bound.value(row).starts_with(prefix);
            !both_start_with_prefix
        });
        Ok(BooleanArray::new(values, None))
    }

    fn r#in(
        &mut self,
        reference: &BoundReference,
        literals: &FnvHashSet<Datum>,
        _: &BoundPredicate,
    ) -> Result<BooleanArray> {
        let field = self.field(reference)?;
        // A missing lower bound means every value is null or NaN.
        let has_lower = not(&is_null(&field.lower_bound)?)?;
        // `ManifestEvaluator` doesn't prune on a literal that doesn't compare
        // with the bounds, such as one outside the field type's range, which
        // binding keeps as `AboveMax` or `BelowMin`.
        if literals.len() > IN_PREDICATE_LIMIT || literals.iter().any(out_of_range) {
            return Ok(has_lower);
        }
        let lower = field.lower()?;
        // `ManifestEvaluator` doesn't read the upper bound of a manifest without
        // a lower bound.
        let upper = decode_bounds(
            &null_where(&field.upper_bound, &not(&has_lower)?)?,
            &field.field_type,
        )?;
        let no_upper = is_null(&field.upper_bound)?;
        let mut any_inside = BooleanArray::new(BooleanBuffer::new_unset(has_lower.len()), None);
        for literal in literals {
            let literal = literal_scalar(literal)?;
            let inside = and(
                &compare(lt_eq, lower, &literal)?,
                &or(&no_upper, &compare(gt_eq, &upper, &literal)?)?,
            )?;
            any_inside = or(&any_inside, &inside)?;
        }
        Ok(and(&has_lower, &any_inside)?)
    }

    fn not_in(
        &mut self,
        reference: &BoundReference,
        literals: &FnvHashSet<Datum>,
        _: &BoundPredicate,
    ) -> Result<BooleanArray> {
        // `NOT IN` can't match only if every value is one of the literals,
        // which the bounds show only when the field holds a single value.
        let value = self.field(reference)?.unique_value()?;
        if value.null_count() == value.len() {
            return Ok(self.constant(true));
        }
        let mut excluded = BooleanArray::new(BooleanBuffer::new_unset(value.len()), None);
        for literal in literals.iter().filter(|literal| !out_of_range(literal)) {
            excluded = or(&excluded, &compare(eq, &value, &literal_scalar(literal)?)?)?;
        }
        Ok(not(&excluded)?)
    }
}

/// Whether binding kept `literal` as `AboveMax` or `BelowMin` because it's
/// outside the field type's range, so it compares with no bound.
fn out_of_range(literal: &Datum) -> bool {
    matches!(
        literal.literal(),
        PrimitiveLiteral::AboveMax | PrimitiveLiteral::BelowMin
    )
}

/// Compares `bounds` with `literal`, with false where a bound is missing.
fn compare(
    op: fn(
        &dyn arrow_array::Datum,
        &dyn arrow_array::Datum,
    ) -> std::result::Result<BooleanArray, ArrowError>,
    bounds: &ArrayRef,
    literal: &Scalar<ArrayRef>,
) -> Result<BooleanArray> {
    Ok(null_as_false(&op(bounds, literal)?))
}

fn null_as_false(array: &BooleanArray) -> BooleanArray {
    match array.nulls() {
        Some(nulls) => BooleanArray::new(array.values() & nulls.inner(), None),
        None => array.clone(),
    }
}

fn string_literal<'a>(datum: &'a Datum, message: &str) -> Result<&'a [u8]> {
    match datum.literal() {
        PrimitiveLiteral::String(value) => Ok(value.as_bytes()),
        _ => Err(Error::new(ErrorKind::Unexpected, message)),
    }
}

/// Returns `bounds` with null where `mask` is true, so `decode_bounds` skips
/// those bounds.
fn null_where(bounds: &BinaryArray, mask: &BooleanArray) -> Result<BinaryArray> {
    // `nullif` returns an array of its input's type.
    Ok(nullif(bounds, mask)?.as_binary::<i32>().clone())
}

/// Returns the bounds in `cell`, decoding them on first use.
fn decoded<'a>(
    cell: &'a OnceCell<ArrayRef>,
    bounds: &BinaryArray,
    field_type: &PrimitiveType,
) -> Result<&'a ArrayRef> {
    if let Some(decoded) = cell.get() {
        return Ok(decoded);
    }
    let decoded = decode_bounds(bounds, field_type)?;
    Ok(cell.get_or_init(|| decoded))
}

/// Decodes binary single-value serialized bounds the way
/// `Datum::try_from_bytes` does, into an array that Arrow orders the way
/// `Datum` does. Both order floats by IEEE 754 `totalOrder`. Strings, binary,
/// fixed, and uuid compare bytewise, so their bounds stay as they are once
/// strings are checked for UTF-8 and uuids for length.
fn decode_bounds(bounds: &BinaryArray, field_type: &PrimitiveType) -> Result<ArrayRef> {
    fn decode<T, A: FromIterator<Option<T>>>(
        bounds: &BinaryArray,
        decode: impl Fn(&[u8]) -> Result<T>,
    ) -> Result<A> {
        bounds
            .iter()
            .map(|bound| bound.map(&decode).transpose())
            .collect()
    }

    let array: ArrayRef = match field_type {
        PrimitiveType::Boolean => {
            Arc::new(decode::<_, BooleanArray>(bounds, |bytes| Ok(bytes != [0]))?)
        }
        PrimitiveType::Int | PrimitiveType::Date => {
            Arc::new(decode::<_, Int32Array>(bounds, |bytes| {
                Ok(i32::from_le_bytes(bytes.try_into()?))
            })?)
        }
        PrimitiveType::Long => Arc::new(decode::<_, Int64Array>(bounds, |bytes| {
            // A 4-byte bound was written before the field was promoted from int.
            Ok(match bytes.len() {
                4 => i64::from(i32::from_le_bytes(bytes.try_into()?)),
                _ => i64::from_le_bytes(bytes.try_into()?),
            })
        })?),
        PrimitiveType::Time
        | PrimitiveType::Timestamp
        | PrimitiveType::Timestamptz
        | PrimitiveType::TimestampNs
        | PrimitiveType::TimestamptzNs => Arc::new(decode::<_, Int64Array>(bounds, |bytes| {
            Ok(i64::from_le_bytes(bytes.try_into()?))
        })?),
        PrimitiveType::Float => Arc::new(decode::<_, Float32Array>(bounds, |bytes| {
            Ok(f32::from_le_bytes(bytes.try_into()?))
        })?),
        PrimitiveType::Double => Arc::new(decode::<_, Float64Array>(bounds, |bytes| {
            // A 4-byte bound was written before the field was promoted from float.
            Ok(match bytes.len() {
                4 => f64::from(f32::from_le_bytes(bytes.try_into()?)),
                _ => f64::from_le_bytes(bytes.try_into()?),
            })
        })?),
        // The default precision and scale are safe because only the order of
        // unscaled values matters, and binding gives the literal the field's
        // scale. `literal_scalar` uses the same default, so the types match.
        PrimitiveType::Decimal { .. } => Arc::new(decode::<_, Decimal128Array>(bounds, |bytes| {
            i128_from_be_bytes(bytes)
                .ok_or_else(|| invalid_data!("Can't convert bytes to i128: {bytes:?}"))
        })?),
        PrimitiveType::String => {
            for bound in bounds.iter().flatten() {
                from_utf8(bound).map_err(|error| {
                    invalid_data!("partition summary bound is not valid UTF-8: {error}")
                })?;
            }
            Arc::new(bounds.clone())
        }
        PrimitiveType::Uuid => {
            for bound in bounds.iter().flatten() {
                <[u8; 16]>::try_from(bound)?;
            }
            Arc::new(bounds.clone())
        }
        PrimitiveType::Fixed(_) | PrimitiveType::Binary => Arc::new(bounds.clone()),
        PrimitiveType::Unknown | PrimitiveType::Geometry(_) | PrimitiveType::Geography(_) => {
            return Err(Error::new(
                ErrorKind::FeatureUnsupported,
                format!("Partition summaries of type {field_type} are not supported"),
            ));
        }
    };
    Ok(array)
}

/// Converts a literal to a one-element array of the type `decode_bounds`
/// returns for the literal's type.
fn literal_scalar(datum: &Datum) -> Result<Scalar<ArrayRef>> {
    let array: ArrayRef = match datum.literal() {
        PrimitiveLiteral::Boolean(value) => Arc::new(BooleanArray::from(vec![*value])),
        PrimitiveLiteral::Int(value) => Arc::new(Int32Array::from(vec![*value])),
        PrimitiveLiteral::Long(value) => Arc::new(Int64Array::from(vec![*value])),
        PrimitiveLiteral::Float(value) => Arc::new(Float32Array::from(vec![value.into_inner()])),
        PrimitiveLiteral::Double(value) => Arc::new(Float64Array::from(vec![value.into_inner()])),
        PrimitiveLiteral::Int128(value) => Arc::new(Decimal128Array::from(vec![*value])),
        PrimitiveLiteral::String(value) => Arc::new(BinaryArray::from_vec(vec![value.as_bytes()])),
        PrimitiveLiteral::Binary(value) => Arc::new(BinaryArray::from_vec(vec![value.as_slice()])),
        PrimitiveLiteral::UInt128(value) => {
            // Uuid bounds are big-endian, which orders them like the integer.
            Arc::new(BinaryArray::from_vec(vec![value.to_be_bytes().as_slice()]))
        }
        PrimitiveLiteral::AboveMax | PrimitiveLiteral::BelowMin => {
            return Err(Error::new(
                ErrorKind::Unexpected,
                format!("Cannot compare partition summaries with {datum:?}"),
            ));
        }
    };
    Ok(Scalar::new(array))
}

#[cfg(test)]
mod tests {
    use arrow_select::concat::concat_batches;
    use uuid::Uuid;

    use super::*;
    use crate::arrow::read_manifest_list;
    use crate::arrow::test_utils::{listed_manifest, write_manifest_list};
    use crate::expr::Reference;
    use crate::expr::visitors::manifest_evaluator::ManifestEvaluator;
    use crate::spec::{
        FieldSummary, FormatVersion, ManifestContentType, ManifestFile, NestedField, PartitionSpec,
        Schema, Transform, Type,
    };

    fn table_schema() -> SchemaRef {
        let columns = [
            (1, "i", PrimitiveType::Int),
            (2, "l", PrimitiveType::Long),
            (3, "f", PrimitiveType::Float),
            (4, "d", PrimitiveType::Double),
            (5, "s", PrimitiveType::String),
            (6, "date", PrimitiveType::Date),
            (7, "dec", PrimitiveType::Decimal {
                precision: 10,
                scale: 2,
            }),
            (8, "b", PrimitiveType::Boolean),
            (9, "bin", PrimitiveType::Binary),
            (10, "fx", PrimitiveType::Fixed(3)),
            (11, "ts", PrimitiveType::Timestamp),
            (12, "u", PrimitiveType::Uuid),
        ];
        Arc::new(
            Schema::builder()
                .with_fields(columns.into_iter().map(|(id, name, ty)| {
                    NestedField::optional(id, name, Type::Primitive(ty)).into()
                }))
                .build()
                .unwrap(),
        )
    }

    fn partition_spec(
        schema: &SchemaRef,
        spec_id: i32,
        fields: &[(&str, Transform)],
    ) -> PartitionSpecRef {
        let spec = fields
            .iter()
            .fold(
                PartitionSpec::builder(schema.clone()).with_spec_id(spec_id),
                |builder, (source, transform)| {
                    builder
                        .add_partition_field(*source, format!("{source}_{transform}"), *transform)
                        .unwrap()
                },
            )
            .build()
            .unwrap();
        Arc::new(spec)
    }

    /// Spec 0 partitions by every column. Spec 1 uses transforms whose
    /// result types differ from their sources.
    fn partition_specs() -> Vec<PartitionSpecRef> {
        let columns = [
            "i", "l", "f", "d", "s", "date", "dec", "b", "bin", "fx", "ts", "u",
        ];
        let identity: Vec<_> = columns.iter().map(|c| (*c, Transform::Identity)).collect();
        let schema = table_schema();
        vec![
            partition_spec(&schema, 0, &identity),
            partition_spec(&schema, 1, &[
                ("i", Transform::Bucket(4)),
                ("s", Transform::Truncate(2)),
                ("ts", Transform::Day),
            ]),
        ]
    }

    /// Five ascending values for each column. A manifest's bounds are the
    /// second and fourth.
    fn values(column: &str) -> [Datum; 5] {
        match column {
            "i" => [5, 10, 15, 20, 25].map(Datum::int),
            "l" => [5, 10, 15, 20, 25].map(Datum::long),
            "f" => [0.5_f32, 1.5, 2.0, 2.5, 3.5].map(Datum::float),
            "d" => [0.5, 1.5, 2.0, 2.5, 3.5].map(Datum::double),
            "s" => ["aaa", "abc", "abm", "abz", "b"].map(Datum::string),
            "date" => [50, 100, 150, 200, 250].map(Datum::date),
            "dec" => ["0.50", "1.50", "2.00", "2.50", "3.50"]
                .map(|v| Datum::decimal_from_str(v).unwrap()),
            "b" => [false, false, true, true, true].map(Datum::bool),
            "bin" => [vec![0], vec![1, 2], vec![1, 5], vec![1, 9], vec![2]].map(Datum::binary),
            "fx" => [[0, 0, 0], [1, 2, 3], [1, 5, 5], [1, 9, 9], [2, 0, 0]].map(Datum::fixed),
            "ts" => [500, 1000, 1500, 2000, 2500].map(Datum::timestamp_micros),
            "u" => [1, 2, 3, 4, 5].map(|v| Datum::uuid(Uuid::from_u128(v))),
            _ => unreachable!("no column {column}"),
        }
    }

    /// Bounds for spec 1's fields: `bucket[4](i)`, `truncate[2](s)`, and
    /// `day(ts)`.
    fn transformed_bounds() -> [(Datum, Datum); 3] {
        [
            (Datum::int(1), Datum::int(2)),
            (Datum::string("ab"), Datum::string("ab")),
            (Datum::date(0), Datum::date(1)),
        ]
    }

    #[derive(Clone, Copy, Debug)]
    enum Summary {
        Bounded,
        BoundedWithNull,
        AllNull,
        AllNan,
        NanUnknown,
        LowerOnly,
        UpperOnly,
        AllNullNanUnknown,
        NullAndNan,
    }

    fn field_summary(summary: Summary, lower: &Datum, upper: &Datum) -> FieldSummary {
        let bounds = || {
            (
                Some(lower.to_bytes().unwrap()),
                Some(upper.to_bytes().unwrap()),
            )
        };
        let (contains_null, contains_nan, (lower_bound, upper_bound)) = match summary {
            Summary::Bounded => (false, Some(false), bounds()),
            Summary::BoundedWithNull => (true, Some(false), bounds()),
            Summary::AllNull => (true, Some(false), (None, None)),
            Summary::AllNan => (false, Some(true), (None, None)),
            Summary::NanUnknown => (false, None, bounds()),
            Summary::LowerOnly => (false, Some(false), (bounds().0, None)),
            Summary::UpperOnly => (false, Some(false), (None, bounds().1)),
            Summary::AllNullNanUnknown => (true, None, (None, None)),
            Summary::NullAndNan => (true, Some(true), (None, None)),
        };
        FieldSummary {
            contains_null,
            contains_nan,
            lower_bound,
            upper_bound,
        }
    }

    fn manifest(path: &str, spec_id: i32, partitions: Option<Vec<FieldSummary>>) -> ManifestFile {
        ManifestFile {
            partition_spec_id: spec_id,
            partitions,
            ..listed_manifest(path, ManifestContentType::Data)
        }
    }

    /// One manifest per summary kind for each spec, then one manifest
    /// without partition summaries and one with an empty list.
    fn manifests() -> Vec<ManifestFile> {
        let kinds = [
            Summary::Bounded,
            Summary::BoundedWithNull,
            Summary::AllNull,
            Summary::AllNan,
            Summary::NanUnknown,
            Summary::LowerOnly,
            Summary::UpperOnly,
            Summary::AllNullNanUnknown,
            Summary::NullAndNan,
        ];
        let identity_columns = partition_specs()[0]
            .fields()
            .iter()
            .map(|field| field.name.trim_end_matches("_identity").to_string())
            .collect::<Vec<_>>();
        let mut manifests = Vec::new();
        for kind in kinds {
            let summaries = identity_columns
                .iter()
                .map(|column| {
                    let values = values(column);
                    field_summary(kind, &values[1], &values[3])
                })
                .collect();
            manifests.push(manifest(&format!("spec0-{kind:?}"), 0, Some(summaries)));
            let summaries = transformed_bounds()
                .iter()
                .map(|(lower, upper)| field_summary(kind, lower, upper))
                .collect();
            manifests.push(manifest(&format!("spec1-{kind:?}"), 1, Some(summaries)));
        }
        // `l` and `d` bounds written before the columns were promoted from int
        // and float, which take 4 bytes.
        let promoted = identity_columns
            .iter()
            .map(|column| {
                let values = values(column);
                match column.as_str() {
                    "l" => field_summary(Summary::Bounded, &Datum::int(10), &Datum::int(20)),
                    "d" => field_summary(
                        Summary::Bounded,
                        &Datum::float(1.5_f32),
                        &Datum::float(2.5_f32),
                    ),
                    _ => field_summary(Summary::Bounded, &values[1], &values[3]),
                }
            })
            .collect();
        manifests.push(manifest("spec0-promoted", 0, Some(promoted)));
        manifests.push(manifest("no-summaries", 0, None));
        manifests.push(manifest("empty-summaries", 0, Some(vec![])));
        manifests
    }

    fn predicates() -> Vec<Predicate> {
        let mut predicates = vec![Predicate::AlwaysTrue, Predicate::AlwaysFalse];
        for column in [
            "i", "l", "f", "d", "s", "date", "dec", "bin", "fx", "ts", "u",
        ] {
            let values = values(column);
            let r = || Reference::new(column);
            predicates.push(r().is_null());
            predicates.push(r().is_not_null());
            for v in &values {
                predicates.push(r().less_than(v.clone()));
                predicates.push(r().less_than_or_equal_to(v.clone()));
                predicates.push(r().greater_than(v.clone()));
                predicates.push(r().greater_than_or_equal_to(v.clone()));
                predicates.push(r().equal_to(v.clone()));
                predicates.push(r().not_equal_to(v.clone()));
                predicates.push(r().is_in([v.clone()]));
                predicates.push(r().is_not_in([v.clone()]));
            }
            predicates.push(r().is_in([values[0].clone(), values[4].clone()]));
            predicates.push(r().is_in([values[0].clone(), values[2].clone()]));
        }
        for column in ["f", "d"] {
            predicates.push(Reference::new(column).is_nan());
            predicates.push(Reference::new(column).is_not_nan());
        }
        let b = || Reference::new("b");
        predicates.extend([
            b().equal_to(Datum::bool(true)),
            b().not_equal_to(Datum::bool(true)),
        ]);
        for prefix in ["a", "ab", "abc", "abm", "abcd", "abz", "abzz", "b"] {
            predicates.push(Reference::new("s").starts_with(Datum::string(prefix)));
            predicates.push(Reference::new("s").not_starts_with(Datum::string(prefix)));
        }
        // More literals than `IN_PREDICATE_LIMIT`, all outside the bounds, which
        // `ManifestEvaluator` doesn't check.
        predicates.push(Reference::new("i").is_in((1000..=1200).map(Datum::int)));
        // Binding keeps a literal outside the float range as `AboveMax`.
        predicates.push(Reference::new("f").is_in([Datum::float(1.5_f32), Datum::double(1e300)]));
        let lt = Reference::new("i").less_than(Datum::int(5));
        let gt = Reference::new("l").greater_than(Datum::long(15));
        predicates.extend([
            lt.clone().and(gt.clone()),
            lt.clone().or(gt.clone()),
            !lt.clone(),
            !(lt.or(gt)),
        ]);
        predicates
    }

    async fn manifest_list_batch(
        version: FormatVersion,
        manifests: Vec<ManifestFile>,
    ) -> RecordBatch {
        let bytes = write_manifest_list(version, manifests).await;
        let reader = read_manifest_list(&bytes).unwrap();
        let schema = reader.schema();
        let batches = reader.collect::<Result<Vec<_>>>().unwrap();
        concat_batches(&schema, &batches).unwrap()
    }

    /// Evaluates `filter` on each manifest the way `TableScan` does, which
    /// rewrites NOT before binding (`TableScanBuilder::with_filter`).
    fn manifest_evaluator_results(
        schema: &SchemaRef,
        specs: &[PartitionSpecRef],
        filter: &Predicate,
        case_sensitive: bool,
        manifests: &[ManifestFile],
    ) -> BooleanArray {
        let bound = filter
            .clone()
            .rewrite_not()
            .bind(schema.clone(), case_sensitive)
            .unwrap();
        let results = manifests
            .iter()
            .map(|manifest| {
                let spec = specs
                    .iter()
                    .find(|spec| spec.spec_id() == manifest.partition_spec_id)
                    .unwrap();
                let partition_filter =
                    project_partition_filter(schema, spec, &bound, case_sensitive)
                        .unwrap()
                        .unwrap_or(BoundPredicate::AlwaysTrue);
                ManifestEvaluator::builder(partition_filter)
                    .build()
                    .eval(manifest)
                    .unwrap()
            })
            .collect::<Vec<_>>();
        BooleanArray::from(results)
    }

    /// Checks that the mask for each predicate matches `ManifestEvaluator`,
    /// and returns how many manifests the predicates pruned in total.
    async fn assert_masks_match_manifest_evaluator(
        schema: &SchemaRef,
        specs: &[PartitionSpecRef],
        manifests: Vec<ManifestFile>,
        predicates: Vec<Predicate>,
        version: FormatVersion,
        case_sensitive: bool,
    ) -> usize {
        let batch = manifest_list_batch(version, manifests.clone()).await;
        let expected = predicates
            .into_iter()
            .map(|predicate| {
                let results = manifest_evaluator_results(
                    schema,
                    specs,
                    &predicate,
                    case_sensitive,
                    &manifests,
                );
                (predicate, results)
            })
            .collect::<Vec<_>>();
        let mut pruned = 0;
        for (predicate, expected) in expected {
            let filter = ManifestFilter::builder()
                .schema(schema.clone())
                .partition_specs(specs.to_vec())
                .filter(predicate.clone())
                .case_sensitive(case_sensitive)
                .build()
                .unwrap();
            let mask = filter.manifest_list_mask(&batch).unwrap();
            assert_eq!(mask, expected, "{predicate}");
            pruned += expected.false_count();
        }
        pruned
    }

    #[tokio::test]
    async fn test_manifest_list_mask_matches_manifest_evaluator() {
        for version in [FormatVersion::V1, FormatVersion::V2] {
            let pruned = assert_masks_match_manifest_evaluator(
                &table_schema(),
                &partition_specs(),
                manifests(),
                predicates(),
                version,
                true,
            )
            .await;
            assert!(pruned > 0, "{version}");
        }
    }

    #[tokio::test]
    async fn test_case_insensitive_filter() {
        let predicates = vec![
            Reference::new("I").less_than(Datum::int(10)),
            Reference::new("S").starts_with(Datum::string("abm")),
        ];
        let pruned = assert_masks_match_manifest_evaluator(
            &table_schema(),
            &partition_specs(),
            manifests(),
            predicates,
            FormatVersion::V2,
            false,
        )
        .await;
        assert!(pruned > 0);

        let result = ManifestFilter::builder()
            .schema(table_schema())
            .partition_specs(partition_specs())
            .filter(Reference::new("I").less_than(Datum::int(10)))
            .build();
        assert!(result.is_err());
    }

    /// `Datum` orders -0.0 before 0.0, as IEEE 754 `totalOrder` does.
    #[tokio::test]
    async fn test_signed_zero_bounds() {
        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::optional(1, "f", Type::Primitive(PrimitiveType::Float)).into(),
                    NestedField::optional(2, "d", Type::Primitive(PrimitiveType::Double)).into(),
                ])
                .build()
                .unwrap(),
        );
        let specs = vec![partition_spec(&schema, 0, &[
            ("f", Transform::Identity),
            ("d", Transform::Identity),
        ])];
        let manifests = [(-0.0, -0.0), (-0.0, 0.0), (0.0, 0.0)]
            .into_iter()
            .map(|(lower, upper): (f32, f32)| {
                let summaries = vec![
                    field_summary(Summary::Bounded, &Datum::float(lower), &Datum::float(upper)),
                    field_summary(
                        Summary::Bounded,
                        &Datum::double(f64::from(lower)),
                        &Datum::double(f64::from(upper)),
                    ),
                ];
                manifest(&format!("{lower}-{upper}"), 0, Some(summaries))
            })
            .collect();
        let mut predicates = Vec::new();
        for zero in [-0.0_f32, 0.0] {
            for literal in [Datum::float(zero), Datum::double(f64::from(zero))] {
                let r = || {
                    let column = if matches!(literal.data_type(), PrimitiveType::Float) {
                        "f"
                    } else {
                        "d"
                    };
                    Reference::new(column)
                };
                predicates.extend([
                    r().less_than(literal.clone()),
                    r().less_than_or_equal_to(literal.clone()),
                    r().greater_than(literal.clone()),
                    r().greater_than_or_equal_to(literal.clone()),
                    r().equal_to(literal.clone()),
                    r().is_in([literal.clone()]),
                ]);
            }
        }
        let pruned = assert_masks_match_manifest_evaluator(
            &schema,
            &specs,
            manifests,
            predicates,
            FormatVersion::V2,
            true,
        )
        .await;
        assert!(pruned > 0);
    }

    /// A summary with equal bounds, no nulls, and, for floats, no NaN holds a
    /// single value, so `!=` and `NOT IN` that exclude it can't match.
    #[tokio::test]
    async fn test_single_value_summaries_prune_not_eq_and_not_in() {
        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::optional(1, "i", Type::Primitive(PrimitiveType::Int)).into(),
                    NestedField::optional(2, "f", Type::Primitive(PrimitiveType::Float)).into(),
                ])
                .build()
                .unwrap(),
        );
        let specs = vec![partition_spec(&schema, 0, &[
            ("i", Transform::Identity),
            ("f", Transform::Identity),
        ])];
        let summary = |contains_null, contains_nan, lower: Option<Datum>, upper: Option<Datum>| {
            FieldSummary {
                contains_null,
                contains_nan,
                lower_bound: lower.map(|d| d.to_bytes().unwrap()),
                upper_bound: upper.map(|d| d.to_bytes().unwrap()),
            }
        };
        let int = |v| Some(Datum::int(v));
        let float = |v: f32| Some(Datum::float(v));
        let manifests = vec![
            // Both fields hold a single value.
            manifest(
                "single",
                0,
                Some(vec![
                    summary(false, None, int(5), int(5)),
                    summary(false, Some(false), float(1.0), float(1.0)),
                ]),
            ),
            // `i` also holds nulls, and `f` may hold NaN.
            manifest(
                "null-or-nan-unknown",
                0,
                Some(vec![
                    summary(true, None, int(5), int(5)),
                    summary(false, None, float(1.0), float(1.0)),
                ]),
            ),
            // `i` holds a range, and `f` holds NaN.
            manifest(
                "range-or-nan",
                0,
                Some(vec![
                    summary(false, None, int(5), int(6)),
                    summary(false, Some(true), float(1.0), float(1.0)),
                ]),
            ),
            // `i` has no upper bound, and `f` holds a range.
            manifest(
                "lower-only-or-range",
                0,
                Some(vec![
                    summary(false, None, int(5), None),
                    summary(false, Some(false), float(1.0), float(2.0)),
                ]),
            ),
        ];
        let batch = manifest_list_batch(FormatVersion::V2, manifests.clone()).await;
        let i = || Reference::new("i");
        let f = || Reference::new("f");
        let cases = [
            (i().not_equal_to(Datum::int(5)), [false, true, true, true]),
            (i().not_equal_to(Datum::int(6)), [true; 4]),
            (i().is_not_in([Datum::int(5), Datum::int(7)]), [
                false, true, true, true,
            ]),
            (i().is_not_in([Datum::int(6), Datum::int(7)]), [true; 4]),
            (f().not_equal_to(Datum::float(1.0_f32)), [
                false, true, true, true,
            ]),
            (f().not_equal_to(Datum::float(2.0_f32)), [true; 4]),
            (
                f().is_not_in([Datum::float(1.0_f32), Datum::float(3.0_f32)]),
                [false, true, true, true],
            ),
        ];
        for (predicate, expected) in cases.clone() {
            let filter = ManifestFilter::builder()
                .schema(schema.clone())
                .partition_specs(specs.clone())
                .filter(predicate.clone())
                .build()
                .unwrap();
            let mask = filter.manifest_list_mask(&batch).unwrap();
            assert_eq!(mask, BooleanArray::from(expected.to_vec()), "{predicate}");
        }
        let predicates = cases.into_iter().map(|(predicate, _)| predicate).collect();
        assert_masks_match_manifest_evaluator(
            &schema,
            &specs,
            manifests,
            predicates,
            FormatVersion::V2,
            true,
        )
        .await;
    }

    /// `TableScan` doesn't prune a spec that references a dropped source column.
    #[tokio::test]
    async fn test_spec_with_dropped_source_column_is_not_pruned() {
        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::optional(2, "l", Type::Primitive(PrimitiveType::Long)).into(),
                ])
                .build()
                .unwrap(),
        );
        let pruned = assert_masks_match_manifest_evaluator(
            &schema,
            &partition_specs(),
            manifests(),
            vec![Reference::new("l").less_than(Datum::long(0))],
            FormatVersion::V2,
            true,
        )
        .await;
        assert_eq!(pruned, 0);
    }

    #[tokio::test]
    async fn test_empty_manifest_list() {
        let batch = manifest_list_batch(FormatVersion::V2, vec![]).await;
        let filter = ManifestFilter::builder()
            .schema(table_schema())
            .partition_specs(partition_specs())
            .filter(Reference::new("i").less_than(Datum::int(10)))
            .build()
            .unwrap();
        assert_eq!(filter.manifest_list_mask(&batch).unwrap().len(), 0);
    }

    fn assert_data_invalid(result: Result<BooleanArray>, message: &str) {
        let error = result.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::DataInvalid);
        assert!(error.message().contains(message), "{error}");
    }

    /// `TableScan` looks up the spec of every manifest it evaluates, with or
    /// without partition summaries.
    #[tokio::test]
    async fn test_unknown_partition_spec_is_an_error() {
        let batch = manifest_list_batch(FormatVersion::V2, vec![
            manifest("no-summaries", 7, None),
            manifest("empty-summaries", 7, Some(vec![])),
        ])
        .await;
        let filter = ManifestFilter::builder()
            .schema(table_schema())
            .partition_specs(partition_specs())
            .filter(Reference::new("i").less_than(Datum::int(10)))
            .build()
            .unwrap();
        assert_data_invalid(
            filter.manifest_list_mask(&batch),
            "no partition spec with ID 7",
        );
    }

    /// Bounded summaries for spec 0's identity fields, in spec order.
    fn identity_summaries() -> Vec<FieldSummary> {
        partition_specs()[0]
            .fields()
            .iter()
            .map(|field| {
                let values = values(field.name.trim_end_matches("_identity"));
                field_summary(Summary::Bounded, &values[1], &values[3])
            })
            .collect()
    }

    async fn assert_masks_are_data_invalid(
        manifests: Vec<ManifestFile>,
        predicates: Vec<Predicate>,
        message: &str,
    ) {
        let batch = manifest_list_batch(FormatVersion::V2, manifests).await;
        for predicate in predicates {
            let filter = ManifestFilter::builder()
                .schema(table_schema())
                .partition_specs(partition_specs())
                .filter(predicate.clone())
                .build()
                .unwrap();
            match filter.manifest_list_mask(&batch) {
                Ok(mask) => panic!("{predicate}: expected an error, got {mask:?}"),
                Err(error) => {
                    assert_eq!(error.kind(), ErrorKind::DataInvalid, "{predicate}: {error}");
                    assert!(error.message().contains(message), "{predicate}: {error}");
                }
            }
        }
    }

    /// A manifest's summaries need to match its spec only where the filter
    /// reads them. `ManifestEvaluator` ignores extra summaries.
    #[tokio::test]
    async fn test_summary_count_mismatch_fails_only_filters_that_read_a_missing_summary() {
        let summaries = transformed_bounds()
            .iter()
            .map(|(lower, upper)| field_summary(Summary::Bounded, lower, upper))
            .collect::<Vec<_>>();
        let fewer = manifest("fewer", 1, Some(summaries[..2].to_vec()));
        let more = manifest(
            "more",
            1,
            Some([summaries.clone(), vec![summaries[0].clone()]].concat()),
        );
        // `day(ts)` is spec 1's third field.
        let reads_third_field = Reference::new("ts").less_than(Datum::timestamp_micros(1000));

        let pruned = assert_masks_match_manifest_evaluator(
            &table_schema(),
            &partition_specs(),
            vec![fewer.clone(), more.clone()],
            vec![
                // `bucket[4](i)` projects `<` to always true.
                Reference::new("i").less_than(Datum::int(10)),
                Reference::new("s").equal_to(Datum::string("abc")),
                Reference::new("s").equal_to(Datum::string("b")),
            ],
            FormatVersion::V2,
            true,
        )
        .await;
        assert!(pruned > 0);
        assert_masks_match_manifest_evaluator(
            &table_schema(),
            &partition_specs(),
            vec![more],
            vec![reads_third_field.clone()],
            FormatVersion::V2,
            true,
        )
        .await;
        assert_masks_are_data_invalid(
            vec![fewer],
            vec![reads_third_field],
            "manifest has 2 partition summaries, but the filter reads partition field 2",
        )
        .await;
    }

    /// A bound that doesn't decode fails only the comparisons that read it, as
    /// in `ManifestEvaluator`.
    #[tokio::test]
    async fn test_malformed_bound_fails_only_comparisons_that_read_it() {
        let i = || Reference::new("i");
        let read_neither = || {
            vec![
                i().is_null(),
                i().is_not_null(),
                i().is_in((1000..=1200).map(Datum::int)),
                Reference::new("l").less_than(Datum::long(15)),
            ]
        };
        // `i` is spec 0's first field. An int bound has 4 bytes.
        let malformed = || Some(vec![1, 2, 3].into());

        let mut summaries = identity_summaries();
        summaries[0].lower_bound = malformed();
        let bad_lower = vec![manifest("bad-lower", 0, Some(summaries))];
        let mut read_upper = read_neither();
        read_upper.extend([
            i().greater_than(Datum::int(15)),
            i().greater_than_or_equal_to(Datum::int(15)),
        ]);
        assert_masks_match_manifest_evaluator(
            &table_schema(),
            &partition_specs(),
            bad_lower.clone(),
            read_upper,
            FormatVersion::V2,
            true,
        )
        .await;
        assert_masks_are_data_invalid(
            bad_lower,
            vec![
                i().less_than(Datum::int(15)),
                i().less_than_or_equal_to(Datum::int(15)),
                i().equal_to(Datum::int(15)),
                i().is_in([Datum::int(15), Datum::int(16)]),
                i().not_equal_to(Datum::int(15)),
                i().is_not_in([Datum::int(15), Datum::int(16)]),
            ],
            "failed to convert byte slice to array",
        )
        .await;

        let mut summaries = identity_summaries();
        summaries[0].upper_bound = malformed();
        let bad_upper = vec![manifest("bad-upper", 0, Some(summaries))];
        let mut read_lower = read_neither();
        read_lower.extend([
            i().less_than(Datum::int(15)),
            i().less_than_or_equal_to(Datum::int(15)),
            // The lower bound, 10, rules out 5 before `=` reads the upper bound.
            i().equal_to(Datum::int(5)),
        ]);
        let pruned = assert_masks_match_manifest_evaluator(
            &table_schema(),
            &partition_specs(),
            bad_upper.clone(),
            read_lower,
            FormatVersion::V2,
            true,
        )
        .await;
        assert!(pruned > 0);
        assert_masks_are_data_invalid(
            bad_upper,
            vec![
                i().greater_than(Datum::int(15)),
                i().greater_than_or_equal_to(Datum::int(15)),
                i().equal_to(Datum::int(15)),
                i().is_in([Datum::int(15), Datum::int(16)]),
                i().not_equal_to(Datum::int(15)),
                i().is_not_in([Datum::int(15), Datum::int(16)]),
            ],
            "failed to convert byte slice to array",
        )
        .await;
    }

    /// For `=`, `ManifestEvaluator` reads neither bound of a manifest missing
    /// one. For `IN`, it doesn't read the upper bound of a manifest without a
    /// lower bound.
    #[tokio::test]
    async fn test_bound_of_manifest_missing_the_other_is_not_read() {
        let one_bound = |lower: Option<Vec<u8>>, upper: Option<Vec<u8>>| {
            let mut summaries = identity_summaries();
            summaries[0].lower_bound = lower.map(Into::into);
            summaries[0].upper_bound = upper.map(Into::into);
            summaries
        };
        let malformed = || Some(vec![1, 2, 3]);
        let lower_only = manifest("lower-only", 0, Some(one_bound(malformed(), None)));
        let upper_only = manifest("upper-only", 0, Some(one_bound(None, malformed())));
        let i = || Reference::new("i");

        let pruned = assert_masks_match_manifest_evaluator(
            &table_schema(),
            &partition_specs(),
            vec![lower_only, upper_only.clone()],
            vec![i().equal_to(Datum::int(15))],
            FormatVersion::V2,
            true,
        )
        .await;
        assert_eq!(pruned, 2);
        let pruned = assert_masks_match_manifest_evaluator(
            &table_schema(),
            &partition_specs(),
            vec![upper_only],
            vec![i().is_in([Datum::int(15), Datum::int(16)])],
            FormatVersion::V2,
            true,
        )
        .await;
        assert_eq!(pruned, 1);
    }

    /// Where a comparison reads them, string bounds need to be UTF-8 and uuid
    /// bounds 16 bytes, as `Datum::try_from_bytes` requires.
    #[tokio::test]
    async fn test_invalid_string_and_uuid_bounds_are_errors() {
        let mut summaries = identity_summaries();
        // `s` is spec 0's fifth field. 0xff never appears in UTF-8.
        summaries[4].lower_bound = Some(vec![b'a', b'b', 0xff].into());
        // `u` is spec 0's twelfth field.
        summaries[11].upper_bound = Some(vec![0; 15].into());
        let manifests = vec![manifest("m", 0, Some(summaries))];
        let s = || Reference::new("s");
        let u = || Reference::new("u");
        let uuid = || Datum::uuid(Uuid::from_u128(3));

        assert_masks_match_manifest_evaluator(
            &table_schema(),
            &partition_specs(),
            manifests.clone(),
            vec![
                s().greater_than(Datum::string("abc")),
                // `ManifestEvaluator` compares prefixes with the raw bounds.
                s().starts_with(Datum::string("ab")),
                s().not_starts_with(Datum::string("ab")),
                u().less_than(uuid()),
            ],
            FormatVersion::V2,
            true,
        )
        .await;
        assert_masks_are_data_invalid(
            manifests.clone(),
            vec![s().less_than(Datum::string("abz"))],
            "is not valid UTF-8",
        )
        .await;
        assert_masks_are_data_invalid(
            manifests,
            vec![u().greater_than(uuid())],
            "failed to convert byte slice to array",
        )
        .await;
    }

    /// `build()` finishes through the public `From` impl, which a caller can
    /// also apply to a built filter.
    #[test]
    fn test_converting_a_built_filter_again() {
        let filter = ManifestFilter::builder()
            .schema(table_schema())
            .partition_specs(partition_specs())
            .filter(Reference::new("i").less_than(Datum::int(10)))
            .build()
            .unwrap();
        let again: Result<ManifestFilter> = filter.into();
        assert_eq!(again.unwrap().partition_filters.len(), 2);
    }

    /// `read_manifest_list` declares `partition_spec_id` non-nullable, but a
    /// caller can pass any batch.
    #[tokio::test]
    async fn test_null_partition_spec_id_is_an_error() {
        let batch = manifest_list_batch(FormatVersion::V2, vec![manifest("m", 0, None)]).await;
        let index = batch.schema().index_of("partition_spec_id").unwrap();
        let mut fields = batch.schema().fields().to_vec();
        fields[index] = Arc::new(fields[index].as_ref().clone().with_nullable(true));
        let mut columns = batch.columns().to_vec();
        columns[index] = Arc::new(Int32Array::from(vec![None::<i32>]));
        let batch =
            RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(fields)), columns).unwrap();
        let filter = ManifestFilter::builder()
            .schema(table_schema())
            .partition_specs(partition_specs())
            .filter(Reference::new("i").less_than(Datum::int(10)))
            .build()
            .unwrap();
        assert_data_invalid(
            filter.manifest_list_mask(&batch),
            "manifest has no partition_spec_id",
        );
    }

    #[test]
    fn test_duplicate_partition_spec_ids_are_an_error() {
        let spec = partition_specs()[0].clone();
        let result = ManifestFilter::builder()
            .schema(table_schema())
            .partition_specs(vec![spec.clone(), spec])
            .filter(Predicate::AlwaysTrue)
            .build();
        assert_eq!(result.unwrap_err().kind(), ErrorKind::DataInvalid);
    }

    #[test]
    fn test_batch_without_manifest_list_columns_is_an_error() {
        let filter = ManifestFilter::builder()
            .schema(table_schema())
            .partition_specs(partition_specs())
            .filter(Predicate::AlwaysTrue)
            .build()
            .unwrap();
        let batch = RecordBatch::new_empty(Arc::new(arrow_schema::Schema::empty()));
        assert_data_invalid(
            filter.manifest_list_mask(&batch),
            "manifest list batch has no partition_spec_id column",
        );
    }
}
