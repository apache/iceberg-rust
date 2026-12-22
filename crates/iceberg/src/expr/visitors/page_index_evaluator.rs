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

//! Evaluates predicates against a Parquet Page Index

use std::collections::HashMap;

use fnv::FnvHashSet;
use ordered_float::OrderedFloat;
use parquet::arrow::arrow_reader::{RowSelection, RowSelector};
use parquet::basic::SortOrder;
use parquet::file::metadata::RowGroupMetaData;
use parquet::file::metadata::page_index::RowGroupPageIndex;
use parquet::file::page_index::column_index::ColumnIndexMetaData;
use parquet::file::page_index::offset_index::OffsetIndexMetaData;

use crate::expr::visitors::bound_predicate_visitor::{BoundPredicateVisitor, visit};
use crate::expr::visitors::missing_field_reads_as_null;
use crate::expr::{BoundPredicate, BoundReference};
use crate::spec::decimal_utils::i128_from_be_bytes;
use crate::spec::{Datum, PrimitiveLiteral, PrimitiveType, Schema};
use crate::{Error, ErrorKind, Result};

const IN_PREDICATE_LIMIT: usize = 200;

enum MissingColBehavior {
    CantMatch,
    MightMatch,
}

enum PageNullCount {
    AllNull,
    NoneNull,
    SomeNull,
    Unknown,
}

impl PageNullCount {
    fn from_row_and_null_counts(num_rows: usize, null_count: Option<i64>) -> Self {
        match (num_rows, null_count) {
            (x, Some(y)) if x == y as usize => PageNullCount::AllNull,
            (_, Some(0)) => PageNullCount::NoneNull,
            (_, Some(_)) => PageNullCount::SomeNull,
            _ => PageNullCount::Unknown,
        }
    }
}

pub(crate) struct PageIndexEvaluator<'a> {
    page_index: &'a RowGroupPageIndex,
    row_group_metadata: &'a RowGroupMetaData,
    iceberg_field_id_to_parquet_column_index: &'a HashMap<i32, usize>,
    snapshot_schema: &'a Schema,
    row_count_cache: HashMap<usize, Vec<usize>>,
}

impl<'a> PageIndexEvaluator<'a> {
    pub(crate) fn new(
        page_index: &'a RowGroupPageIndex,
        row_group_metadata: &'a RowGroupMetaData,
        field_id_map: &'a HashMap<i32, usize>,
        snapshot_schema: &'a Schema,
    ) -> Self {
        Self {
            page_index,
            row_group_metadata,
            iceberg_field_id_to_parquet_column_index: field_id_map,
            snapshot_schema,
            row_count_cache: HashMap::new(),
        }
    }

    /// Evaluate this `PageIndexEvaluator`'s filter predicate against a
    /// specific page's column index entry in a parquet file's page index.
    /// [`ArrowReader`] uses the resulting [`RowSelection`] to reject
    /// pages within a parquet file's row group that cannot contain rows
    /// matching the filter predicate.
    pub(crate) fn eval(
        filter: &'a BoundPredicate,
        page_index: &'a RowGroupPageIndex,
        row_group_metadata: &'a RowGroupMetaData,
        field_id_map: &'a HashMap<i32, usize>,
        snapshot_schema: &'a Schema,
    ) -> Result<Vec<RowSelector>> {
        if row_group_metadata.num_rows() == 0 {
            return Ok(vec![]);
        }

        let mut evaluator = Self::new(
            page_index,
            row_group_metadata,
            field_id_map,
            snapshot_schema,
        );

        Ok(visit(&mut evaluator, filter)?.iter().copied().collect())
    }

    fn select_all_rows(&self) -> Result<RowSelection> {
        Ok(vec![RowSelector::select(
            self.row_group_metadata.num_rows() as usize
        )]
        .into())
    }

    fn skip_all_rows(&self) -> Result<RowSelection> {
        Ok(vec![RowSelector::skip(
            self.row_group_metadata.num_rows() as usize
        )]
        .into())
    }

    fn calc_row_selection<F>(
        &mut self,
        field_id: i32,
        predicate: F,
        missing_col_behavior: MissingColBehavior,
    ) -> Result<RowSelection>
    where
        F: Fn(Option<Datum>, Option<Datum>, PageNullCount) -> Result<bool>,
    {
        let Some(&parquet_column_index) =
            self.iceberg_field_id_to_parquet_column_index.get(&field_id)
        else {
            // Skip all rows only when the missing column reads as null in every row;
            // nested fields with an initial-default still reach here and may match.
            return match missing_col_behavior {
                MissingColBehavior::CantMatch
                    if missing_field_reads_as_null(
                        field_id,
                        self.iceberg_field_id_to_parquet_column_index,
                        self.snapshot_schema,
                    ) =>
                {
                    self.skip_all_rows()
                }
                MissingColBehavior::CantMatch | MissingColBehavior::MightMatch => {
                    self.select_all_rows()
                }
            };
        };

        let Some(field) = self.snapshot_schema.field_by_id(field_id) else {
            return Err(Error::new(
                ErrorKind::Unexpected,
                format!("Field with id {field_id} missing from snapshot schema"),
            ));
        };

        let Some(field_type) = field.field_type.as_primitive_type() else {
            return Err(Error::new(
                ErrorKind::Unexpected,
                format!("Field with id {field_id} not convertible to primitive type"),
            ));
        };

        let Some(column_index) = self.page_index.column_index(parquet_column_index) else {
            // The writer can omit the column index for a column chunk, for example
            // when page statistics are disabled. Without it we can't prune pages.
            return self.select_all_rows();
        };

        // Declared byte width of a FIXED_LEN_BYTE_ARRAY column, used to detect
        // truncated page-index bounds when decoding decimals. `None` when the
        // column metadata is absent or reports no fixed width.
        let type_length = self
            .row_group_metadata
            .columns()
            .get(parquet_column_index)
            .map(|column| column.column_descr().type_length())
            .filter(|&len| len > 0)
            .map(|len| len as usize);

        // `UINT_32` (and narrower unsigned) columns store their page bounds as
        // INT32 bits ordered as unsigned values.
        let unsigned = self
            .row_group_metadata
            .columns()
            .get(parquet_column_index)
            .is_some_and(|column| column.column_descr().sort_order() == SortOrder::UNSIGNED);

        let row_counts = {
            // Caches row count calculations for columns that appear multiple times in
            // the predicate
            match self.row_count_cache.get(&parquet_column_index) {
                Some(count) => count.clone(),
                None => {
                    let Some(offset_index) = self.page_index.offset_index(parquet_column_index)
                    else {
                        // A page index provider can load column and offset indexes
                        // independently. Without offsets, we cannot construct a row
                        // selection, so preserve correctness by skipping page pruning.
                        return self.select_all_rows();
                    };

                    let count = self.calc_row_counts(offset_index);
                    self.row_count_cache
                        .insert(parquet_column_index, count.clone());

                    count
                }
            }
        };

        let Some(page_filter) = Self::apply_predicate_to_column_index(
            field_id,
            predicate,
            field_type,
            type_length,
            unsigned,
            column_index,
            &row_counts,
        )?
        else {
            return self.select_all_rows();
        };

        let row_selectors: Vec<_> = row_counts
            .iter()
            .zip(page_filter.iter())
            .map(|(&row_count, &is_selected)| {
                if is_selected {
                    RowSelector::select(row_count)
                } else {
                    RowSelector::skip(row_count)
                }
            })
            .collect();

        Ok(row_selectors.into())
    }

    /// Returns a list of row counts per page
    fn calc_row_counts(&self, offset_index: &OffsetIndexMetaData) -> Vec<usize> {
        let mut remaining_rows = self.row_group_metadata.num_rows() as usize;
        let page_locations = offset_index.page_locations();
        let mut row_counts = Vec::with_capacity(page_locations.len());
        for (idx, page_location) in page_locations.iter().enumerate() {
            let row_count = if idx < page_locations.len() - 1 {
                let row_count = (page_locations[idx + 1].first_row_index
                    - page_location.first_row_index) as usize;
                remaining_rows -= row_count;
                row_count
            } else {
                remaining_rows
            };

            row_counts.push(row_count);
        }

        row_counts
    }

    fn apply_predicate_to_column_index<F>(
        field_id: i32,
        predicate: F,
        field_type: &PrimitiveType,
        type_length: Option<usize>,
        unsigned: bool,
        column_index: &ColumnIndexMetaData,
        row_counts: &[usize],
    ) -> Result<Option<Vec<bool>>>
    where
        F: Fn(Option<Datum>, Option<Datum>, PageNullCount) -> Result<bool>,
    {
        let result: Result<Vec<bool>> = match column_index {
            ColumnIndexMetaData::BOOLEAN(idx) => idx
                .min_values_iter()
                .zip(idx.max_values_iter())
                .enumerate()
                .zip(row_counts.iter())
                .map(|((i, (min, max)), &row_count)| {
                    predicate(
                        min.map(|&val| {
                            Datum::new(field_type.clone(), PrimitiveLiteral::Boolean(val))
                        }),
                        max.map(|&val| {
                            Datum::new(field_type.clone(), PrimitiveLiteral::Boolean(val))
                        }),
                        PageNullCount::from_row_and_null_counts(row_count, idx.null_count(i)),
                    )
                })
                .collect(),
            ColumnIndexMetaData::INT32(idx) => idx
                .min_values_iter()
                .zip(idx.max_values_iter())
                .enumerate()
                .zip(row_counts.iter())
                .map(|((i, (min, max)), &row_count)| {
                    let (min, max) = Self::int32_bounds_to_datums(field_type, unsigned, min, max);
                    predicate(
                        min,
                        max,
                        PageNullCount::from_row_and_null_counts(row_count, idx.null_count(i)),
                    )
                })
                .collect(),
            ColumnIndexMetaData::INT64(idx) => idx
                .min_values_iter()
                .zip(idx.max_values_iter())
                .enumerate()
                .zip(row_counts.iter())
                .map(|((i, (min, max)), &row_count)| {
                    predicate(
                        min.map(|&val| Self::int64_bound_to_datum(field_type, val)),
                        max.map(|&val| Self::int64_bound_to_datum(field_type, val)),
                        PageNullCount::from_row_and_null_counts(row_count, idx.null_count(i)),
                    )
                })
                .collect(),
            ColumnIndexMetaData::FLOAT(idx) => idx
                .min_values_iter()
                .zip(idx.max_values_iter())
                .enumerate()
                .zip(row_counts.iter())
                .map(|((i, (min, max)), &row_count)| {
                    let (min, max) = Self::drop_nan_bounds(
                        min.map(|&val| Self::float_bound_to_datum(field_type, val)),
                        max.map(|&val| Self::float_bound_to_datum(field_type, val)),
                    );
                    predicate(
                        min,
                        max,
                        PageNullCount::from_row_and_null_counts(row_count, idx.null_count(i)),
                    )
                })
                .collect(),
            ColumnIndexMetaData::DOUBLE(idx) => idx
                .min_values_iter()
                .zip(idx.max_values_iter())
                .enumerate()
                .zip(row_counts.iter())
                .map(|((i, (min, max)), &row_count)| {
                    let (min, max) = Self::drop_nan_bounds(
                        min.map(|&val| {
                            Datum::new(
                                field_type.clone(),
                                PrimitiveLiteral::Double(OrderedFloat::from(val)),
                            )
                        }),
                        max.map(|&val| {
                            Datum::new(
                                field_type.clone(),
                                PrimitiveLiteral::Double(OrderedFloat::from(val)),
                            )
                        }),
                    );
                    predicate(
                        min,
                        max,
                        PageNullCount::from_row_and_null_counts(row_count, idx.null_count(i)),
                    )
                })
                .collect(),
            ColumnIndexMetaData::BYTE_ARRAY(idx) => {
                // Parquet stores Iceberg string and binary bounds as BYTE_ARRAY.
                // Any other field type on a BYTE_ARRAY column (e.g. a non-spec
                // BYTE_ARRAY decimal) can't be decoded safely, so skip page
                // pruning for it rather than risk pruning pages that match.
                if !matches!(field_type, PrimitiveType::String | PrimitiveType::Binary) {
                    tracing::debug!(
                        field_id,
                        %field_type,
                        "Skipping page-index pruning: BYTE_ARRAY column index on a non-string/binary field"
                    );
                    return Ok(None);
                }

                let mut page_filter = Vec::with_capacity(row_counts.len());
                for ((i, (min, max)), &row_count) in idx
                    .min_values_iter()
                    .zip(idx.max_values_iter())
                    .enumerate()
                    .zip(row_counts.iter())
                {
                    // A bound that won't decode (e.g. a min/max stat truncated
                    // mid-UTF-8-sequence) means this column's page index can't
                    // be trusted, so skip pruning for the whole column rather
                    // than abort the scan.
                    let (min, max) = match (
                        min.map(|val| Self::byte_array_bound_to_datum(field_type, val))
                            .transpose(),
                        max.map(|val| Self::byte_array_bound_to_datum(field_type, val))
                            .transpose(),
                    ) {
                        (Ok(min), Ok(max)) => (min, max),
                        (Err(err), _) | (_, Err(err)) => {
                            tracing::debug!(
                                field_id,
                                %field_type,
                                page_index = i,
                                %err,
                                "Skipping page-index pruning: undecodable BYTE_ARRAY page bound"
                            );
                            return Ok(None);
                        }
                    };

                    page_filter.push(predicate(
                        min,
                        max,
                        PageNullCount::from_row_and_null_counts(row_count, idx.null_count(i)),
                    )?);
                }

                Ok(page_filter)
            }
            ColumnIndexMetaData::FIXED_LEN_BYTE_ARRAY(idx) => {
                // Parquet stores Iceberg decimals with precision > 18 as
                // FIXED_LEN_BYTE_ARRAY. Other field types on such a column
                // (fixed, uuid) aren't decoded here, so skip page pruning for
                // them rather than risk pruning pages that match.
                if !matches!(field_type, PrimitiveType::Decimal { .. }) {
                    tracing::debug!(
                        field_id,
                        %field_type,
                        "Skipping page-index pruning: FIXED_LEN_BYTE_ARRAY column index on a non-decimal field"
                    );
                    return Ok(None);
                }

                let Some(type_length) = type_length else {
                    tracing::debug!(
                        field_id,
                        %field_type,
                        "Skipping page-index pruning: unknown FIXED_LEN_BYTE_ARRAY decimal column width"
                    );
                    return Ok(None);
                };

                let mut page_filter = Vec::with_capacity(row_counts.len());
                for ((i, (min, max)), &row_count) in idx
                    .min_values_iter()
                    .zip(idx.max_values_iter())
                    .enumerate()
                    .zip(row_counts.iter())
                {
                    // An undecodable bound (only a non-conforming writer
                    // produces one, see fixed_len_byte_array_decimal_bound_to_datum)
                    // means this column's page index can't be trusted, so skip
                    // pruning for the whole column rather than abort the scan.
                    let decode = |val: &[u8]| {
                        Self::fixed_len_byte_array_decimal_bound_to_datum(
                            field_type,
                            val,
                            type_length,
                        )
                    };
                    let (min, max) = match (
                        min.map(decode).transpose(),
                        max.map(decode).transpose(),
                    ) {
                        (Ok(min), Ok(max)) => (min, max),
                        (Err(err), _) | (_, Err(err)) => {
                            tracing::debug!(
                                field_id,
                                %field_type,
                                page_index = i,
                                %err,
                                "Skipping page-index pruning: undecodable FIXED_LEN_BYTE_ARRAY decimal page bound"
                            );
                            return Ok(None);
                        }
                    };

                    page_filter.push(predicate(
                        min,
                        max,
                        PageNullCount::from_row_and_null_counts(row_count, idx.null_count(i)),
                    )?);
                }

                Ok(page_filter)
            }
            // Column index types we can't interpret: skip page pruning rather
            // than abort the scan. Row-group filtering and the Arrow row filter
            // still apply the predicate.
            ColumnIndexMetaData::INT96(_) => {
                tracing::debug!(
                    field_id,
                    %field_type,
                    "Skipping page-index pruning: unsupported INT96 column index"
                );
                return Ok(None);
            }
        };

        Ok(Some(result?))
    }

    /// Converts the `INT32` bounds of a page into [`Datum`]s according to the
    /// field's primitive type.
    ///
    /// Bounds of an unsigned column read as `long` are zero-extended. If they
    /// come out with `min > max`, the writer ordered them as signed values, so
    /// both are dropped and the page might match.
    fn int32_bounds_to_datums(
        field_type: &PrimitiveType,
        unsigned: bool,
        min: Option<&i32>,
        max: Option<&i32>,
    ) -> (Option<Datum>, Option<Datum>) {
        if unsigned && *field_type == PrimitiveType::Long {
            let min = min.map(|&val| i64::from(val as u32));
            let max = max.map(|&val| i64::from(val as u32));
            if let (Some(min), Some(max)) = (min, max)
                && min > max
            {
                return (None, None);
            }
            return (min.map(Datum::long), max.map(Datum::long));
        }

        (
            min.map(|&val| Self::int32_bound_to_datum(field_type, val)),
            max.map(|&val| Self::int32_bound_to_datum(field_type, val)),
        )
    }

    /// Converts an `INT32` page bound into a [`Datum`] according to the field's
    /// primitive type, widening it for an `int` -> `long` promotion.
    fn int32_bound_to_datum(field_type: &PrimitiveType, val: i32) -> Datum {
        match field_type {
            PrimitiveType::Decimal { .. } => Datum::new(
                field_type.clone(),
                PrimitiveLiteral::Int128(i128::from(val)),
            ),
            _ => {
                let literal = PrimitiveLiteral::Int(val);
                Datum::new(
                    field_type.clone(),
                    literal.promote_to(field_type).unwrap_or(literal),
                )
            }
        }
    }

    /// Converts a `FLOAT` page bound into a [`Datum`] according to the field's
    /// primitive type, widening it for a `float` -> `double` promotion.
    fn float_bound_to_datum(field_type: &PrimitiveType, val: f32) -> Datum {
        let literal = PrimitiveLiteral::Float(OrderedFloat::from(val));
        Datum::new(
            field_type.clone(),
            literal.promote_to(field_type).unwrap_or(literal),
        )
    }

    /// Drops both bounds of a page if either is NaN. Legacy writers may store
    /// NaN bounds for pages that hold other values, so such bounds are
    /// unreliable and the page might match.
    fn drop_nan_bounds(min: Option<Datum>, max: Option<Datum>) -> (Option<Datum>, Option<Datum>) {
        if min.as_ref().is_some_and(Datum::is_nan) || max.as_ref().is_some_and(Datum::is_nan) {
            return (None, None);
        }
        (min, max)
    }

    /// Converts an `INT64` page bound into a [`Datum`] according to the field's
    /// primitive type.
    fn int64_bound_to_datum(field_type: &PrimitiveType, val: i64) -> Datum {
        match field_type {
            PrimitiveType::Decimal { .. } => Datum::new(
                field_type.clone(),
                PrimitiveLiteral::Int128(i128::from(val)),
            ),
            _ => Datum::new(field_type.clone(), PrimitiveLiteral::Long(val)),
        }
    }

    /// Converts a `BYTE_ARRAY` page bound into a [`Datum`] according to the
    /// field's primitive type. Parquet stores Iceberg `string` and `binary`
    /// bounds as `BYTE_ARRAY`.
    fn byte_array_bound_to_datum(field_type: &PrimitiveType, bytes: &[u8]) -> Result<Datum> {
        match field_type {
            PrimitiveType::String => {
                let value = std::str::from_utf8(bytes).map_err(|err| {
                    Error::new(ErrorKind::DataInvalid, "Invalid UTF-8 in string page bound")
                        .with_source(err)
                })?;
                Ok(Datum::string(value))
            }
            PrimitiveType::Binary => Ok(Datum::binary(bytes.to_vec())),
            // Defensive: production callers only invoke this for String/Binary.
            _ => Err(Error::new(
                ErrorKind::Unexpected,
                format!("Unsupported primitive type for BYTE_ARRAY page bound: {field_type}"),
            )),
        }
    }

    /// Converts a `FIXED_LEN_BYTE_ARRAY` decimal page bound into a [`Datum`].
    /// Parquet stores Iceberg decimals with precision > 18 as big-endian
    /// two's-complement `FIXED_LEN_BYTE_ARRAY` of width `type_length`.
    ///
    /// Returns an error for a bound whose width differs from `type_length`.
    /// Conforming writers never truncate a decimal column index (a truncated
    /// two's-complement prefix would not preserve numeric order), so a short
    /// bound comes from a non-conforming writer and would decode to the wrong
    /// value. Reject it rather than prune on a bad bound.
    fn fixed_len_byte_array_decimal_bound_to_datum(
        field_type: &PrimitiveType,
        bytes: &[u8],
        type_length: usize,
    ) -> Result<Datum> {
        if bytes.len() != type_length {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                format!(
                    "Truncated FIXED_LEN_BYTE_ARRAY decimal page bound: {} bytes (expected {type_length})",
                    bytes.len()
                ),
            ));
        }

        let value = i128_from_be_bytes(bytes).ok_or_else(|| {
            Error::new(
                ErrorKind::DataInvalid,
                format!("Can't convert bytes to i128: {bytes:?}"),
            )
        })?;
        Ok(Datum::new(
            field_type.clone(),
            PrimitiveLiteral::Int128(value),
        ))
    }

    fn visit_inequality(
        &mut self,
        reference: &BoundReference,
        datum: &Datum,
        cmp_fn: fn(&Datum, &Datum) -> bool,
        use_lower_bound: bool,
    ) -> Result<RowSelection> {
        let field_id = reference.field().id;

        self.calc_row_selection(
            field_id,
            |min, max, null_count| {
                if matches!(null_count, PageNullCount::AllNull) {
                    return Ok(false);
                }

                if datum.is_nan() {
                    // NaN indicates unreliable bounds.
                    return Ok(true);
                }

                let bound = if use_lower_bound { min } else { max };

                if let Some(bound) = bound {
                    // A bound that can't be compared with the literal (e.g. a
                    // file column narrower than the field type) might match.
                    if bound.partial_cmp(datum).is_none() || cmp_fn(&bound, datum) {
                        return Ok(true);
                    }

                    return Ok(false);
                }

                Ok(true)
            },
            MissingColBehavior::CantMatch,
        )
    }
}

impl BoundPredicateVisitor for PageIndexEvaluator<'_> {
    type T = RowSelection;

    fn always_true(&mut self) -> Result<RowSelection> {
        self.select_all_rows()
    }

    fn always_false(&mut self) -> Result<RowSelection> {
        self.skip_all_rows()
    }

    fn and(&mut self, lhs: RowSelection, rhs: RowSelection) -> Result<RowSelection> {
        Ok(lhs.intersection(&rhs))
    }

    fn or(&mut self, lhs: RowSelection, rhs: RowSelection) -> Result<RowSelection> {
        Ok(lhs.union(&rhs))
    }

    fn not(&mut self, _: RowSelection) -> Result<RowSelection> {
        Err(Error::new(
            ErrorKind::Unexpected,
            "NOT unsupported at this point. NOT-rewrite should be performed first",
        ))
    }

    fn is_null(
        &mut self,
        reference: &BoundReference,
        _predicate: &BoundPredicate,
    ) -> Result<RowSelection> {
        let field_id = reference.field().id;

        self.calc_row_selection(
            field_id,
            |_max, _min, null_count| Ok(!matches!(null_count, PageNullCount::NoneNull)),
            MissingColBehavior::MightMatch,
        )
    }

    fn not_null(
        &mut self,
        reference: &BoundReference,
        _predicate: &BoundPredicate,
    ) -> Result<RowSelection> {
        let field_id = reference.field().id;

        self.calc_row_selection(
            field_id,
            |_max, _min, null_count| Ok(!matches!(null_count, PageNullCount::AllNull)),
            MissingColBehavior::CantMatch,
        )
    }

    fn is_nan(
        &mut self,
        reference: &BoundReference,
        _predicate: &BoundPredicate,
    ) -> Result<RowSelection> {
        let field_id = reference.field().id;

        // NaN counts not present in ColumnChunkMetadata Statistics.
        // Only stored float columns (or nested missing fields with defaults) can be NaN;
        // a missing column without a default reads as null.
        if missing_field_reads_as_null(
            field_id,
            self.iceberg_field_id_to_parquet_column_index,
            self.snapshot_schema,
        ) || !reference.field().field_type.is_floating_type()
        {
            return self.skip_all_rows();
        }

        self.select_all_rows()
    }

    fn not_nan(
        &mut self,
        _reference: &BoundReference,
        _predicate: &BoundPredicate,
    ) -> Result<RowSelection> {
        // NaN counts not present in ColumnChunkMetadata Statistics
        self.select_all_rows()
    }

    fn less_than(
        &mut self,
        reference: &BoundReference,
        datum: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<RowSelection> {
        self.visit_inequality(reference, datum, PartialOrd::lt, true)
    }

    fn less_than_or_eq(
        &mut self,
        reference: &BoundReference,
        datum: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<RowSelection> {
        self.visit_inequality(reference, datum, PartialOrd::le, true)
    }

    fn greater_than(
        &mut self,
        reference: &BoundReference,
        datum: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<RowSelection> {
        self.visit_inequality(reference, datum, PartialOrd::gt, false)
    }

    fn greater_than_or_eq(
        &mut self,
        reference: &BoundReference,
        datum: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<RowSelection> {
        self.visit_inequality(reference, datum, PartialOrd::ge, false)
    }

    fn eq(
        &mut self,
        reference: &BoundReference,
        datum: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<RowSelection> {
        let field_id = reference.field().id;

        self.calc_row_selection(
            field_id,
            |min, max, nulls| {
                if matches!(nulls, PageNullCount::AllNull) {
                    return Ok(false);
                }

                if let Some(min) = min
                    && min.gt(datum)
                {
                    return Ok(false);
                }

                if let Some(max) = max
                    && max.lt(datum)
                {
                    return Ok(false);
                }

                Ok(true)
            },
            MissingColBehavior::CantMatch,
        )
    }

    fn not_eq(
        &mut self,
        _reference: &BoundReference,
        _datum: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<RowSelection> {
        // Because the bounds are not necessarily a min or max value,
        // this cannot be answered using them. notEq(col, X) with (X, Y)
        // doesn't guarantee that X is a value in col.
        self.select_all_rows()
    }

    fn starts_with(
        &mut self,
        reference: &BoundReference,
        datum: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<RowSelection> {
        let field_id = reference.field().id;

        let PrimitiveLiteral::String(datum) = datum.literal() else {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "Cannot use StartsWith operator on non-string values",
            ));
        };

        self.calc_row_selection(
            field_id,
            |min, max, nulls| {
                if matches!(nulls, PageNullCount::AllNull) {
                    return Ok(false);
                }

                if let Some(lower_bound) = min {
                    let PrimitiveLiteral::String(lower_bound) = lower_bound.literal() else {
                        return Err(Error::new(
                            ErrorKind::Unexpected,
                            "Cannot use StartsWith operator on non-string lower_bound value",
                        ));
                    };

                    let prefix_length = lower_bound.chars().count().min(datum.chars().count());

                    // truncate lower bound so that its length
                    // is not greater than the length of prefix
                    let truncated_lower_bound =
                        lower_bound.chars().take(prefix_length).collect::<String>();
                    if datum < &truncated_lower_bound {
                        return Ok(false);
                    }
                }

                if let Some(upper_bound) = max {
                    let PrimitiveLiteral::String(upper_bound) = upper_bound.literal() else {
                        return Err(Error::new(
                            ErrorKind::Unexpected,
                            "Cannot use StartsWith operator on non-string upper_bound value",
                        ));
                    };

                    let prefix_length = upper_bound.chars().count().min(datum.chars().count());

                    // truncate upper bound so that its length
                    // is not greater than the length of prefix
                    let truncated_upper_bound =
                        upper_bound.chars().take(prefix_length).collect::<String>();
                    if datum > &truncated_upper_bound {
                        return Ok(false);
                    }
                }

                Ok(true)
            },
            MissingColBehavior::CantMatch,
        )
    }

    fn not_starts_with(
        &mut self,
        reference: &BoundReference,
        datum: &Datum,
        _predicate: &BoundPredicate,
    ) -> Result<RowSelection> {
        let field_id = reference.field().id;

        // notStartsWith will match unless all values must start with the prefix.
        // This happens when the lower and upper bounds both start with the prefix.

        let PrimitiveLiteral::String(prefix) = datum.literal() else {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "Cannot use StartsWith operator on non-string values",
            ));
        };

        self.calc_row_selection(
            field_id,
            |min, max, nulls| {
                if !matches!(nulls, PageNullCount::NoneNull) {
                    return Ok(true);
                }

                let Some(lower_bound) = min else {
                    return Ok(true);
                };

                let PrimitiveLiteral::String(lower_bound_str) = lower_bound.literal() else {
                    return Err(Error::new(
                        ErrorKind::Unexpected,
                        "Cannot use NotStartsWith operator on non-string lower_bound value",
                    ));
                };

                if lower_bound_str < prefix {
                    // if lower is shorter than the prefix then lower doesn't start with the prefix
                    return Ok(true);
                }

                let prefix_len = prefix.chars().count();

                if lower_bound_str.chars().take(prefix_len).collect::<String>() == *prefix {
                    // lower bound matches the prefix

                    let Some(upper_bound) = max else {
                        return Ok(true);
                    };

                    let PrimitiveLiteral::String(upper_bound) = upper_bound.literal() else {
                        return Err(Error::new(
                            ErrorKind::Unexpected,
                            "Cannot use NotStartsWith operator on non-string upper_bound value",
                        ));
                    };

                    // if upper is shorter than the prefix then upper can't start with the prefix
                    if upper_bound.chars().count() < prefix_len {
                        return Ok(true);
                    }

                    if upper_bound.chars().take(prefix_len).collect::<String>() == *prefix {
                        // both bounds match the prefix, so all rows must match the
                        // prefix and therefore do not satisfy the predicate
                        return Ok(false);
                    }
                }

                Ok(true)
            },
            MissingColBehavior::MightMatch,
        )
    }

    fn r#in(
        &mut self,
        reference: &BoundReference,
        literals: &FnvHashSet<Datum>,
        _predicate: &BoundPredicate,
    ) -> Result<RowSelection> {
        let field_id = reference.field().id;

        if missing_field_reads_as_null(
            field_id,
            self.iceberg_field_id_to_parquet_column_index,
            self.snapshot_schema,
        ) {
            return self.skip_all_rows();
        }

        if literals.len() > IN_PREDICATE_LIMIT {
            // skip evaluating the predicate if the number of values is too big
            return self.select_all_rows();
        }
        self.calc_row_selection(
            field_id,
            |min, max, nulls| {
                if matches!(nulls, PageNullCount::AllNull) {
                    return Ok(false);
                }

                match (min, max) {
                    (Some(min), Some(max))
                        if literals
                            .iter()
                            .all(|datum| datum.lt(&min) || datum.gt(&max)) =>
                    {
                        // if all values are outside the bounds, no rows can match
                        return Ok(false);
                    }
                    // `all(lt)` rather than `!any(ge)`, so that a bound that
                    // can't be compared with the literals keeps the page.
                    (Some(min), _) if literals.iter().all(|datum| datum.lt(&min)) => {
                        // if no values are within the min bound, no rows can match
                        return Ok(false);
                    }
                    (_, Some(max)) if literals.iter().all(|datum| datum.gt(&max)) => {
                        // if no values are within the max bound, no rows can match
                        return Ok(false);
                    }
                    _ => {}
                }

                Ok(true)
            },
            MissingColBehavior::CantMatch,
        )
    }

    fn not_in(
        &mut self,
        _reference: &BoundReference,
        _literals: &FnvHashSet<Datum>,
        _predicate: &BoundPredicate,
    ) -> Result<RowSelection> {
        // Because the bounds are not necessarily a min or max value,
        // this cannot be answered using them. notIn(col, {X, ...})
        // with (X, Y) doesn't guarantee that X is a value in col.
        self.select_all_rows()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow_array::{
        ArrayRef, Decimal128Array, FixedSizeBinaryArray, Float32Array, Float64Array, Int32Array,
        LargeBinaryArray, RecordBatch, StringArray, UInt32Array,
    };
    use arrow_schema::{DataType, Field, Schema as ArrowSchema};
    use parquet::arrow::ArrowWriter;
    use parquet::arrow::arrow_reader::{
        ArrowReaderOptions, ParquetRecordBatchReaderBuilder, RowSelector,
    };
    use parquet::file::metadata::page_index::{PageIndex, PageIndexBuilder, RowGroupPageIndex};
    use parquet::file::metadata::{ColumnIndexBuilder, PageIndexPolicy, ParquetMetaData};
    use parquet::file::page_index::column_index::ColumnIndexMetaData;
    use parquet::file::properties::{EnabledStatistics, WriterProperties};
    use rand::Rng;
    use tempfile::NamedTempFile;

    use super::PageIndexEvaluator;
    use crate::expr::{Bind, Predicate, Reference};
    use crate::spec::decimal_utils::decimal_from_i128_with_scale;
    use crate::spec::{Datum, Literal, NestedField, PrimitiveType, Schema, StructType, Type};
    use crate::{ErrorKind, Result};

    /// Helper function to create a test parquet file with page indexes
    /// and return the metadata needed for testing
    fn create_test_parquet_file() -> Result<(Arc<ParquetMetaData>, NamedTempFile)> {
        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("col_float", DataType::Float32, true),
            Field::new("col_string", DataType::Utf8, true),
        ]));

        let temp_file = NamedTempFile::new().unwrap();
        let file = temp_file.reopen().unwrap();

        let props = WriterProperties::builder()
            .set_data_page_row_count_limit(1024)
            .set_write_batch_size(512)
            .build();

        let mut writer = ArrowWriter::try_new(file, arrow_schema.clone(), Some(props)).unwrap();

        let mut batches = vec![];

        // Batch 1: 1024 rows - strings with AARDVARK, BEAR, BISON
        let float_vals: Vec<Option<f32>> = vec![None; 1024];
        let mut string_vals = vec![];
        string_vals.push(Some("AARDVARK".to_string()));
        for _ in 1..1023 {
            string_vals.push(Some("BEAR".to_string()));
        }
        string_vals.push(Some("BISON".to_string()));

        batches.push(
            RecordBatch::try_new(arrow_schema.clone(), vec![
                Arc::new(Float32Array::from(float_vals)),
                Arc::new(StringArray::from(string_vals)),
            ])
            .unwrap(),
        );

        // Batch 2: 1024 rows - all DEER
        let float_vals: Vec<Option<f32>> = vec![None; 1024];
        let string_vals = vec![Some("DEER".to_string()); 1024];

        batches.push(
            RecordBatch::try_new(arrow_schema.clone(), vec![
                Arc::new(Float32Array::from(float_vals)),
                Arc::new(StringArray::from(string_vals)),
            ])
            .unwrap(),
        );

        // Batch 3: 1024 rows - float 0-10
        let mut float_vals = vec![];
        for i in 0..1024 {
            float_vals.push(Some(i as f32 * 10.0 / 1024.0));
        }
        let mut string_vals = vec![];
        string_vals.push(Some("GIRAFFE".to_string()));
        string_vals.push(None);
        for _ in 2..1024 {
            string_vals.push(Some("HIPPO".to_string()));
        }

        batches.push(
            RecordBatch::try_new(arrow_schema.clone(), vec![
                Arc::new(Float32Array::from(float_vals)),
                Arc::new(StringArray::from(string_vals)),
            ])
            .unwrap(),
        );

        // Batch 4: 1024 rows - float 10-20
        let mut float_vals = vec![None];
        for i in 1..1024 {
            float_vals.push(Some(10.0 + i as f32 * 10.0 / 1024.0));
        }
        let string_vals = vec![Some("HIPPO".to_string()); 1024];

        batches.push(
            RecordBatch::try_new(arrow_schema.clone(), vec![
                Arc::new(Float32Array::from(float_vals)),
                Arc::new(StringArray::from(string_vals)),
            ])
            .unwrap(),
        );

        // Write rows one at a time to give the writer a chance to split into pages
        for batch in &batches {
            for i in 0..batch.num_rows() {
                writer.write(&batch.slice(i, 1)).unwrap();
            }
        }

        writer.close().unwrap();

        let file = temp_file.reopen().unwrap();
        let options = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Required);
        let reader = ParquetRecordBatchReaderBuilder::try_new_with_options(file, options).unwrap();
        let metadata = reader.metadata().clone();

        Ok((metadata, temp_file))
    }

    /// Creates a single-column parquet file whose `col_binary` page bounds hold
    /// non-UTF-8 bytes, backing the binary path through `BYTE_ARRAY` column
    /// indexes. Page 0 is `[0x01]`, page 1 is `[0xff, 0x00]`.
    fn create_binary_parquet_file() -> Result<(Arc<ParquetMetaData>, NamedTempFile)> {
        let arrow_schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "col_binary",
            DataType::LargeBinary,
            true,
        )]));

        let temp_file = NamedTempFile::new().unwrap();
        let file = temp_file.reopen().unwrap();

        let props = WriterProperties::builder()
            .set_data_page_row_count_limit(1024)
            .set_write_batch_size(512)
            .build();

        let mut writer = ArrowWriter::try_new(file, arrow_schema.clone(), Some(props)).unwrap();

        // Each page holds 1024 rows of a single value, one page per byte pattern.
        let pages: [&[u8]; 2] = [&[0x01], &[0xff, 0x00]];

        for value in pages {
            let array = Arc::new(LargeBinaryArray::from_iter_values(std::iter::repeat_n(
                value, 1024,
            ))) as ArrayRef;
            let batch = RecordBatch::try_new(arrow_schema.clone(), vec![array]).unwrap();
            for i in 0..batch.num_rows() {
                writer.write(&batch.slice(i, 1)).unwrap();
            }
        }

        writer.close().unwrap();

        let file = temp_file.reopen().unwrap();
        let options = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Required);
        let reader = ParquetRecordBatchReaderBuilder::try_new_with_options(file, options).unwrap();
        let metadata = reader.metadata().clone();

        Ok((metadata, temp_file))
    }

    /// Creates a single-column parquet file with a `FixedSizeBinary(2)` column,
    /// producing `FIXED_LEN_BYTE_ARRAY` page bounds. Page 0 is `[0x01, 0x01]`,
    /// page 1 is `[0x02, 0x02]`.
    fn create_fixed_len_byte_array_parquet_file() -> Result<(Arc<ParquetMetaData>, NamedTempFile)> {
        let arrow_schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "col_fixed",
            DataType::FixedSizeBinary(2),
            true,
        )]));

        let temp_file = NamedTempFile::new().unwrap();
        let file = temp_file.reopen().unwrap();

        let props = WriterProperties::builder()
            .set_data_page_row_count_limit(1024)
            .set_write_batch_size(512)
            .build();

        let mut writer = ArrowWriter::try_new(file, arrow_schema.clone(), Some(props)).unwrap();

        // Each page holds 1024 rows of a single value, one page per byte pattern.
        let pages: [&[u8]; 2] = [&[0x01, 0x01], &[0x02, 0x02]];

        for value in pages {
            let array = Arc::new(
                FixedSizeBinaryArray::try_from_iter(std::iter::repeat_n(value, 1024)).unwrap(),
            ) as ArrayRef;
            let batch = RecordBatch::try_new(arrow_schema.clone(), vec![array]).unwrap();
            for i in 0..batch.num_rows() {
                writer.write(&batch.slice(i, 1)).unwrap();
            }
        }

        writer.close().unwrap();

        let file = temp_file.reopen().unwrap();
        let options = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Required);
        let reader = ParquetRecordBatchReaderBuilder::try_new_with_options(file, options).unwrap();
        let metadata = reader.metadata().clone();

        Ok((metadata, temp_file))
    }

    /// Creates a single-column `FixedSizeBinary(width)` parquet file whose column
    /// index is truncated to `truncate_length` bytes (`< width`), producing
    /// `FIXED_LEN_BYTE_ARRAY` page bounds narrower than the declared `type_length`.
    /// Writes one 1024-row page per value in `pages`; each value must be `width`
    /// bytes.
    fn create_truncated_flba_file(
        width: i32,
        truncate_length: usize,
        pages: &[&[u8]],
    ) -> Result<(Arc<ParquetMetaData>, NamedTempFile)> {
        let arrow_schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "col_fixed",
            DataType::FixedSizeBinary(width),
            true,
        )]));

        let temp_file = NamedTempFile::new().unwrap();
        let file = temp_file.reopen().unwrap();

        let props = WriterProperties::builder()
            .set_data_page_row_count_limit(1024)
            .set_write_batch_size(512)
            .set_column_index_truncate_length(Some(truncate_length))
            .build();

        let mut writer = ArrowWriter::try_new(file, arrow_schema.clone(), Some(props)).unwrap();

        for value in pages {
            let array = Arc::new(
                FixedSizeBinaryArray::try_from_iter(std::iter::repeat_n(*value, 1024)).unwrap(),
            ) as ArrayRef;
            let batch = RecordBatch::try_new(arrow_schema.clone(), vec![array]).unwrap();
            for i in 0..batch.num_rows() {
                writer.write(&batch.slice(i, 1)).unwrap();
            }
        }

        writer.close().unwrap();

        let file = temp_file.reopen().unwrap();
        let options = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Required);
        let reader = ParquetRecordBatchReaderBuilder::try_new_with_options(file, options).unwrap();
        let metadata = reader.metadata().clone();

        Ok((metadata, temp_file))
    }

    /// Creates a single-column `Decimal128(precision, scale)` parquet file.
    /// Parquet encodes precision <= 9 as `INT32`, precision 10..=18 as `INT64`,
    /// and precision > 18 as `FIXED_LEN_BYTE_ARRAY`, so `precision` selects which
    /// page-index encoding is exercised. Writes one 1024-row page per value in
    /// `unscaled`, so page bounds partition the value range.
    fn create_decimal_parquet_file(
        precision: u8,
        scale: i8,
        unscaled: &[i128],
    ) -> Result<(Arc<ParquetMetaData>, NamedTempFile)> {
        let pages: Vec<Option<i128>> = unscaled.iter().copied().map(Some).collect();
        create_decimal_parquet_file_with_null_pages(precision, scale, &pages)
    }

    /// Like [`create_decimal_parquet_file`], but each entry in `pages` is one
    /// 1024-row page: `Some(v)` writes that repeated unscaled value, `None`
    /// writes an all-null page (whose column index carries no min/max bound).
    fn create_decimal_parquet_file_with_null_pages(
        precision: u8,
        scale: i8,
        pages: &[Option<i128>],
    ) -> Result<(Arc<ParquetMetaData>, NamedTempFile)> {
        let pages: Vec<ArrayRef> = pages
            .iter()
            .map(|page| {
                Arc::new(
                    match page {
                        Some(unscaled) => {
                            Decimal128Array::from_iter_values(std::iter::repeat_n(*unscaled, 1024))
                        }
                        None => Decimal128Array::from(vec![None; 1024]),
                    }
                    .with_precision_and_scale(precision, scale)
                    .unwrap(),
                ) as ArrayRef
            })
            .collect();
        create_single_column_parquet_file(&pages)
    }

    /// Creates a single-column parquet file named `col` with one page per
    /// 1024-row array in `pages`. Used to back an Iceberg field with a
    /// narrower physical column, e.g. a `long` field with an `INT32` column
    /// written before an `int` -> `long` promotion.
    fn create_single_column_parquet_file(
        pages: &[ArrayRef],
    ) -> Result<(Arc<ParquetMetaData>, NamedTempFile)> {
        let arrow_schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "col",
            pages[0].data_type().clone(),
            true,
        )]));

        let temp_file = NamedTempFile::new().unwrap();
        let file = temp_file.reopen().unwrap();

        let props = WriterProperties::builder()
            .set_data_page_row_count_limit(1024)
            .set_write_batch_size(512)
            .build();

        let mut writer = ArrowWriter::try_new(file, arrow_schema.clone(), Some(props)).unwrap();

        for page in pages {
            let batch = RecordBatch::try_new(arrow_schema.clone(), vec![page.clone()]).unwrap();
            // Write rows one at a time so the writer splits into per-value pages.
            for i in 0..batch.num_rows() {
                writer.write(&batch.slice(i, 1)).unwrap();
            }
        }

        writer.close().unwrap();

        let file = temp_file.reopen().unwrap();
        let options = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Required);
        let reader = ParquetRecordBatchReaderBuilder::try_new_with_options(file, options).unwrap();
        let metadata = reader.metadata().clone();

        Ok((metadata, temp_file))
    }

    /// Creates a single-column parquet file with one 1024-row page per value,
    /// using `to_array` to build each page.
    fn create_parquet_file_from_values<T: Copy>(
        values: &[T],
        to_array: impl Fn(Vec<T>) -> ArrayRef,
    ) -> Result<(Arc<ParquetMetaData>, NamedTempFile)> {
        let pages: Vec<ArrayRef> = values.iter().map(|&v| to_array(vec![v; 1024])).collect();
        create_single_column_parquet_file(&pages)
    }

    /// Get the test metadata components for testing
    fn get_test_metadata(
        metadata: &ParquetMetaData,
    ) -> (
        RowGroupPageIndex,
        &parquet::file::metadata::RowGroupMetaData,
    ) {
        let row_group_metadata = metadata.row_group(0);
        let page_index = metadata.page_index_for_row_group(0);
        (page_index, row_group_metadata)
    }

    #[test]
    fn eval_matches_no_rows_for_empty_row_group() -> Result<()> {
        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("col_float", DataType::Float32, true),
            Field::new("col_string", DataType::Utf8, true),
        ]));

        let empty_float: ArrayRef = Arc::new(Float32Array::from(Vec::<Option<f32>>::new()));
        let empty_string: ArrayRef = Arc::new(StringArray::from(Vec::<Option<String>>::new()));
        let empty_batch =
            RecordBatch::try_new(arrow_schema.clone(), vec![empty_float, empty_string]).unwrap();

        let temp_file = NamedTempFile::new().unwrap();
        let file = temp_file.reopen().unwrap();

        let mut writer = ArrowWriter::try_new(file, arrow_schema, None).unwrap();
        writer.write(&empty_batch).unwrap();
        writer.close().unwrap();

        let file = temp_file.reopen().unwrap();
        let options = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Required);
        let reader = ParquetRecordBatchReaderBuilder::try_new_with_options(file, options).unwrap();
        let metadata = reader.metadata();

        if metadata.num_row_groups() == 0 || metadata.row_group(0).num_rows() == 0 {
            return Ok(());
        }

        let (iceberg_schema_ref, field_id_map) = build_iceberg_schema_and_field_map()?;

        let filter = Reference::new("col_float")
            .greater_than(Datum::float(1.0_f32))
            .bind(iceberg_schema_ref.clone(), false)?;

        let row_group_metadata = metadata.row_group(0);
        let page_index = metadata.page_index_for_row_group(0);

        let result = PageIndexEvaluator::eval(
            &filter,
            &page_index,
            row_group_metadata,
            &field_id_map,
            iceberg_schema_ref.as_ref(),
        )?;

        assert_eq!(result.len(), 0);

        Ok(())
    }

    #[test]
    fn eval_is_null_select_only_pages_with_nulls() -> Result<()> {
        let (metadata, _temp_file) = create_test_parquet_file()?;
        let (page_index, row_group_metadata) = get_test_metadata(&metadata);
        let (iceberg_schema_ref, field_id_map) = build_iceberg_schema_and_field_map()?;

        let filter = Reference::new("col_float")
            .is_null()
            .bind(iceberg_schema_ref.clone(), false)?;

        let result = PageIndexEvaluator::eval(
            &filter,
            &page_index,
            row_group_metadata,
            &field_id_map,
            iceberg_schema_ref.as_ref(),
        )?;

        let expected = vec![
            RowSelector::select(2048),
            RowSelector::skip(1024),
            RowSelector::select(1024),
        ];

        assert_eq!(result, expected);

        Ok(())
    }

    #[test]
    fn eval_selects_all_rows_when_column_lacks_offset_index() -> Result<()> {
        let (metadata, _temp_file) = create_test_parquet_file()?;
        let (iceberg_schema_ref, field_id_map) = build_iceberg_schema_and_field_map()?;

        let page_index = metadata.page_index().unwrap();
        let mut builder = page_index
            .as_any()
            .downcast_ref::<PageIndex>()
            .unwrap()
            .clone()
            .into_builder();
        builder.allocate_offset_indexes(1, 2);
        builder.try_put_offset_index(page_index.offset_index(0, 1).unwrap().clone(), 0, 1)?;
        let metadata = metadata
            .as_ref()
            .clone()
            .into_builder()
            .set_page_index(Some(Arc::new(builder.build())))
            .build();

        let filter = Reference::new("col_float")
            .is_not_null()
            .bind(iceberg_schema_ref.clone(), false)?;

        let result = PageIndexEvaluator::eval(
            &filter,
            &metadata.page_index_for_row_group(0),
            metadata.row_group(0),
            &field_id_map,
            iceberg_schema_ref.as_ref(),
        )?;

        assert_eq!(result, vec![RowSelector::select(4096)]);

        Ok(())
    }

    #[test]
    fn eval_is_not_null_dont_select_pages_with_all_nulls() -> Result<()> {
        let (metadata, _temp_file) = create_test_parquet_file()?;
        let (page_index, row_group_metadata) = get_test_metadata(&metadata);
        let (iceberg_schema_ref, field_id_map) = build_iceberg_schema_and_field_map()?;

        let filter = Reference::new("col_float")
            .is_not_null()
            .bind(iceberg_schema_ref.clone(), false)?;

        let result = PageIndexEvaluator::eval(
            &filter,
            &page_index,
            row_group_metadata,
            &field_id_map,
            iceberg_schema_ref.as_ref(),
        )?;

        let expected = vec![RowSelector::skip(2048), RowSelector::select(2048)];

        assert_eq!(result, expected);

        Ok(())
    }

    #[test]
    fn eval_is_nan_select_all() -> Result<()> {
        let (metadata, _temp_file) = create_test_parquet_file()?;
        let (page_index, row_group_metadata) = get_test_metadata(&metadata);
        let (iceberg_schema_ref, field_id_map) = build_iceberg_schema_and_field_map()?;

        let filter = Reference::new("col_float")
            .is_nan()
            .bind(iceberg_schema_ref.clone(), false)?;

        let result = PageIndexEvaluator::eval(
            &filter,
            &page_index,
            row_group_metadata,
            &field_id_map,
            iceberg_schema_ref.as_ref(),
        )?;

        let expected = vec![RowSelector::select(4096)];

        assert_eq!(result, expected);

        Ok(())
    }

    #[test]
    fn eval_not_nan_select_all() -> Result<()> {
        let (metadata, _temp_file) = create_test_parquet_file()?;
        let (page_index, row_group_metadata) = get_test_metadata(&metadata);
        let (iceberg_schema_ref, field_id_map) = build_iceberg_schema_and_field_map()?;

        let filter = Reference::new("col_float")
            .is_not_nan()
            .bind(iceberg_schema_ref.clone(), false)?;

        let result = PageIndexEvaluator::eval(
            &filter,
            &page_index,
            row_group_metadata,
            &field_id_map,
            iceberg_schema_ref.as_ref(),
        )?;

        let expected = vec![RowSelector::select(4096)];

        assert_eq!(result, expected);

        Ok(())
    }

    #[test]
    fn eval_inequality_nan_datum_all_rows_except_all_null_pages() -> Result<()> {
        let (metadata, _temp_file) = create_test_parquet_file()?;
        let (page_index, row_group_metadata) = get_test_metadata(&metadata);
        let (iceberg_schema_ref, field_id_map) = build_iceberg_schema_and_field_map()?;

        let filter = Reference::new("col_float")
            .less_than(Datum::float(f32::NAN))
            .bind(iceberg_schema_ref.clone(), false)?;

        let result = PageIndexEvaluator::eval(
            &filter,
            &page_index,
            row_group_metadata,
            &field_id_map,
            iceberg_schema_ref.as_ref(),
        )?;

        let expected = vec![RowSelector::skip(2048), RowSelector::select(2048)];

        assert_eq!(result, expected);

        Ok(())
    }

    #[test]
    fn eval_inequality_pages_containing_value_except_all_null_pages() -> Result<()> {
        let (metadata, _temp_file) = create_test_parquet_file()?;
        let (page_index, row_group_metadata) = get_test_metadata(&metadata);
        let (iceberg_schema_ref, field_id_map) = build_iceberg_schema_and_field_map()?;

        let filter = Reference::new("col_float")
            .less_than(Datum::float(5.0_f32))
            .bind(iceberg_schema_ref.clone(), false)?;

        let result = PageIndexEvaluator::eval(
            &filter,
            &page_index,
            row_group_metadata,
            &field_id_map,
            iceberg_schema_ref.as_ref(),
        )?;

        let expected = vec![
            RowSelector::skip(2048),
            RowSelector::select(1024),
            RowSelector::skip(1024),
        ];

        assert_eq!(result, expected);

        Ok(())
    }

    #[test]
    fn eval_eq_pages_containing_value_except_all_null_pages() -> Result<()> {
        let (metadata, _temp_file) = create_test_parquet_file()?;
        let (page_index, row_group_metadata) = get_test_metadata(&metadata);
        let (iceberg_schema_ref, field_id_map) = build_iceberg_schema_and_field_map()?;

        let filter = Reference::new("col_float")
            .equal_to(Datum::float(5.0_f32))
            .bind(iceberg_schema_ref.clone(), false)?;

        let result = PageIndexEvaluator::eval(
            &filter,
            &page_index,
            row_group_metadata,
            &field_id_map,
            iceberg_schema_ref.as_ref(),
        )?;

        // Pages 0-1: all null (skip)
        // Page 2: 0-10 (select, might contain 5.0)
        // Page 3: 10-20 (skip, min > 5.0)
        let expected = vec![
            RowSelector::skip(2048),
            RowSelector::select(1024),
            RowSelector::skip(1024),
        ];

        assert_eq!(result, expected);

        Ok(())
    }

    #[test]
    fn eval_not_eq_all_rows() -> Result<()> {
        let (metadata, _temp_file) = create_test_parquet_file()?;
        let (page_index, row_group_metadata) = get_test_metadata(&metadata);
        let (iceberg_schema_ref, field_id_map) = build_iceberg_schema_and_field_map()?;

        let filter = Reference::new("col_float")
            .not_equal_to(Datum::float(5.0_f32))
            .bind(iceberg_schema_ref.clone(), false)?;

        let result = PageIndexEvaluator::eval(
            &filter,
            &page_index,
            row_group_metadata,
            &field_id_map,
            iceberg_schema_ref.as_ref(),
        )?;

        let expected = vec![RowSelector::select(4096)];

        assert_eq!(result, expected);

        Ok(())
    }

    #[test]
    fn eval_inequality_prunes_binary_pages_with_non_utf8_bounds() -> Result<()> {
        let (metadata, _temp_file) = create_binary_parquet_file()?;
        let (page_index, row_group_metadata) = get_test_metadata(&metadata);

        let iceberg_schema = Arc::new(
            Schema::builder()
                .with_fields([Arc::new(NestedField::new(
                    1,
                    "col_binary",
                    Type::Primitive(PrimitiveType::Binary),
                    true,
                ))])
                .build()?,
        );
        let field_id_map = HashMap::from_iter([(1, 0)]);

        // Page 0 bounds are [0x01], page 1 bounds are [0xff, 0x00]; only page 1
        // exceeds [0x80]. Decoding [0xff, 0x00] as UTF-8 would panic.
        let filter = Reference::new("col_binary")
            .greater_than(Datum::binary(vec![0x80u8]))
            .bind(iceberg_schema.clone(), false)?;

        let result = PageIndexEvaluator::eval(
            &filter,
            &page_index,
            row_group_metadata,
            &field_id_map,
            iceberg_schema.as_ref(),
        )?;

        let expected = vec![RowSelector::skip(1024), RowSelector::select(1024)];

        assert_eq!(result, expected);

        Ok(())
    }

    #[test]
    fn eval_skips_pruning_for_byte_array_decimal_bounds() -> Result<()> {
        // A non-spec writer can store a decimal column as BYTE_ARRAY. Those
        // bounds can't be decoded safely (Parquet may truncate them, and
        // truncation only preserves lexicographic byte order, not decimal
        // order), so the evaluator skips page pruning rather than prune pages
        // that might match.
        let (metadata, _temp_file) = create_binary_parquet_file()?;
        let (page_index, row_group_metadata) = get_test_metadata(&metadata);

        let iceberg_schema = Arc::new(
            Schema::builder()
                .with_fields([Arc::new(NestedField::new(
                    1,
                    "col_decimal",
                    Type::Primitive(PrimitiveType::Decimal {
                        precision: 10,
                        scale: 2,
                    }),
                    true,
                ))])
                .build()?,
        );
        let field_id_map = HashMap::from_iter([(1, 0)]);

        // A predicate that would prune every page if the bounds were decoded.
        let filter = Reference::new("col_decimal")
            .greater_than(Datum::decimal_with_precision(
                decimal_from_i128_with_scale(99999, 2),
                10,
            )?)
            .bind(iceberg_schema.clone(), false)?;

        let result = PageIndexEvaluator::eval(
            &filter,
            &page_index,
            row_group_metadata,
            &field_id_map,
            iceberg_schema.as_ref(),
        )?;

        // Both 1024-row pages survive: no page pruning is applied.
        assert_eq!(result, vec![RowSelector::select(2048)]);

        Ok(())
    }

    #[test]
    fn eval_skips_pruning_for_fixed_len_byte_array() -> Result<()> {
        // FIXED_LEN_BYTE_ARRAY page indexes back spec-conforming fixed, uuid,
        // and decimal(P > 18) columns. Only decimals are decoded; fixed and uuid
        // bounds aren't, so the evaluator skips page pruning for them rather than
        // abort the scan.
        let (metadata, _temp_file) = create_fixed_len_byte_array_parquet_file()?;
        let (page_index, row_group_metadata) = get_test_metadata(&metadata);

        let iceberg_schema = Arc::new(
            Schema::builder()
                .with_fields([Arc::new(NestedField::new(
                    1,
                    "col_fixed",
                    Type::Primitive(PrimitiveType::Fixed(2)),
                    true,
                ))])
                .build()?,
        );
        let field_id_map = HashMap::from_iter([(1, 0)]);

        // A predicate that would prune every page if the bounds were decoded.
        let filter = Reference::new("col_fixed")
            .greater_than(Datum::fixed(vec![0xffu8, 0xff]))
            .bind(iceberg_schema.clone(), false)?;

        let result = PageIndexEvaluator::eval(
            &filter,
            &page_index,
            row_group_metadata,
            &field_id_map,
            iceberg_schema.as_ref(),
        )?;

        // All rows survive: no page pruning is applied for FIXED_LEN_BYTE_ARRAY.
        assert_eq!(result, vec![RowSelector::select(2048)]);

        Ok(())
    }

    #[test]
    fn eval_skips_pruning_for_non_utf8_string_bound() -> Result<()> {
        // A writer can truncate a string min/max stat mid-UTF-8-sequence,
        // leaving a BYTE_ARRAY page bound that isn't valid UTF-8. Decoding it
        // as a string fails, so the evaluator skips page pruning for the column
        // rather than aborting the whole file read.
        let (metadata, _temp_file) = create_binary_parquet_file()?;
        let (page_index, row_group_metadata) = get_test_metadata(&metadata);

        let iceberg_schema = Arc::new(
            Schema::builder()
                .with_fields([Arc::new(NestedField::new(
                    1,
                    "col_string",
                    Type::Primitive(PrimitiveType::String),
                    true,
                ))])
                .build()?,
        );
        let field_id_map = HashMap::from_iter([(1, 0)]);

        // Page 1's bound [0xff, 0x00] isn't valid UTF-8. A predicate that would
        // otherwise prune every page must not: the undecodable bound forces a
        // skip rather than an error.
        let filter = Reference::new("col_string")
            .greater_than(Datum::string("zzz"))
            .bind(iceberg_schema.clone(), false)?;

        let result = PageIndexEvaluator::eval(
            &filter,
            &page_index,
            row_group_metadata,
            &field_id_map,
            iceberg_schema.as_ref(),
        )?;

        // Both pages survive: no page pruning is applied when a bound won't decode.
        assert_eq!(result, vec![RowSelector::select(2048)]);

        Ok(())
    }

    #[test]
    fn eval_starts_with_error_float_col() -> Result<()> {
        let (metadata, _temp_file) = create_test_parquet_file()?;
        let (page_index, row_group_metadata) = get_test_metadata(&metadata);
        let (iceberg_schema_ref, field_id_map) = build_iceberg_schema_and_field_map()?;

        let filter = Reference::new("col_float")
            .starts_with(Datum::float(5.0_f32))
            .bind(iceberg_schema_ref.clone(), false)?;

        let result = PageIndexEvaluator::eval(
            &filter,
            &page_index,
            row_group_metadata,
            &field_id_map,
            iceberg_schema_ref.as_ref(),
        );

        assert_eq!(result.unwrap_err().kind(), ErrorKind::Unexpected);

        Ok(())
    }

    #[test]
    fn eval_starts_with_pages_containing_value_except_all_null_pages() -> Result<()> {
        let (metadata, _temp_file) = create_test_parquet_file()?;
        let (page_index, row_group_metadata) = get_test_metadata(&metadata);
        let (iceberg_schema_ref, field_id_map) = build_iceberg_schema_and_field_map()?;

        // Test starts_with on string column where only some pages match
        // Our file has 4 pages: ["AARDVARK".."BISON"], ["DEER"], ["GIRAFFE".."HIPPO"], ["HIPPO"]
        // Testing starts_with("B") should select only page 0
        let filter = Reference::new("col_string")
            .starts_with(Datum::string("B"))
            .bind(iceberg_schema_ref.clone(), false)?;

        let result = PageIndexEvaluator::eval(
            &filter,
            &page_index,
            row_group_metadata,
            &field_id_map,
            iceberg_schema_ref.as_ref(),
        )?;

        // Page 0 has "BEAR" and "BISON" (starts with B), rest don't
        let expected = vec![RowSelector::select(1024), RowSelector::skip(3072)];

        assert_eq!(result, expected);

        Ok(())
    }

    #[test]
    fn eval_not_starts_with_pages_containing_value_except_pages_with_min_and_max_equal_to_prefix_and_all_null_pages()
    -> Result<()> {
        let (metadata, _temp_file) = create_test_parquet_file()?;
        let (page_index, row_group_metadata) = get_test_metadata(&metadata);
        let (iceberg_schema_ref, field_id_map) = build_iceberg_schema_and_field_map()?;

        // Test not_starts_with where one page has ALL values starting with prefix
        // Our file has page 1 with all "DEER" (min="DEER", max="DEER")
        // Testing not_starts_with("DE") should skip page 1 where all values start with "DE"
        let filter = Reference::new("col_string")
            .not_starts_with(Datum::string("DE"))
            .bind(iceberg_schema_ref.clone(), false)?;

        let result = PageIndexEvaluator::eval(
            &filter,
            &page_index,
            row_group_metadata,
            &field_id_map,
            iceberg_schema_ref.as_ref(),
        )?;

        // Page 0: mixed values (select)
        // Page 1: all "DEER" starting with "DE" (skip)
        // Pages 2-3: other values not all starting with "DE" (select)
        let expected = vec![
            RowSelector::select(1024),
            RowSelector::skip(1024),
            RowSelector::select(2048),
        ];

        assert_eq!(result, expected);

        Ok(())
    }

    #[test]
    fn eval_in_length_of_set_above_limit_all_rows() -> Result<()> {
        let mut rng = rand::rng();
        let (metadata, _temp_file) = create_test_parquet_file()?;
        let (page_index, row_group_metadata) = get_test_metadata(&metadata);
        let (iceberg_schema_ref, field_id_map) = build_iceberg_schema_and_field_map()?;

        let filter = Reference::new("col_float")
            .is_in(
                std::iter::repeat_with(|| Datum::float(rng.random_range(0.0_f32..10.0_f32)))
                    .take(1000),
            )
            .bind(iceberg_schema_ref.clone(), false)?;

        let result = PageIndexEvaluator::eval(
            &filter,
            &page_index,
            row_group_metadata,
            &field_id_map,
            iceberg_schema_ref.as_ref(),
        )?;

        let expected = vec![RowSelector::select(4096)];

        assert_eq!(result, expected);

        Ok(())
    }

    #[test]
    fn eval_in_valid_set_size_some_rows() -> Result<()> {
        let (metadata, _temp_file) = create_test_parquet_file()?;
        let (page_index, row_group_metadata) = get_test_metadata(&metadata);
        let (iceberg_schema_ref, field_id_map) = build_iceberg_schema_and_field_map()?;

        // Test is_in with multiple values using min/max bounds
        // Our file has 4 pages: ["AARDVARK".."BISON"], ["DEER"], ["GIRAFFE".."HIPPO"], ["HIPPO"]
        // Testing is_in(["AARDVARK", "GIRAFFE"]) - both are in different pages
        let filter = Reference::new("col_string")
            .is_in([Datum::string("AARDVARK"), Datum::string("GIRAFFE")])
            .bind(iceberg_schema_ref.clone(), false)?;

        let result = PageIndexEvaluator::eval(
            &filter,
            &page_index,
            row_group_metadata,
            &field_id_map,
            iceberg_schema_ref.as_ref(),
        )?;

        // Page 0 contains "AARDVARK", page 1 doesn't contain either, page 2 contains "GIRAFFE", page 3 doesn't
        let expected = vec![
            RowSelector::select(1024),
            RowSelector::skip(1024),
            RowSelector::select(1024),
            RowSelector::skip(1024),
        ];

        assert_eq!(result, expected);

        Ok(())
    }

    #[test]
    fn eval_inequality_prunes_int32_decimal_pages() -> Result<()> {
        // precision 9 -> Parquet INT32 page bounds.
        let (metadata, _temp_file) = create_decimal_parquet_file(9, 2, &[100, 200, 300, 400])?;
        let (page_index, row_group_metadata) = get_test_metadata(&metadata);
        let (iceberg_schema, field_id_map) = build_decimal_schema_and_field_map(9, 2)?;

        // Pages hold 1.00, 2.00, 3.00, 4.00. `> 2.50` keeps the pages whose
        // upper bound exceeds 2.50 (3.00 and 4.00).
        let filter = Reference::new("col_decimal")
            .greater_than(decimal_datum(250, 2, 9)?)
            .bind(iceberg_schema.clone(), false)?;

        let result = PageIndexEvaluator::eval(
            &filter,
            &page_index,
            row_group_metadata,
            &field_id_map,
            iceberg_schema.as_ref(),
        )?;

        assert_eq!(result, vec![
            RowSelector::skip(2048),
            RowSelector::select(2048)
        ]);

        Ok(())
    }

    #[test]
    fn eval_in_prunes_int32_decimal_pages() -> Result<()> {
        // precision 9 -> Parquet INT32 page bounds.
        let (metadata, _temp_file) = create_decimal_parquet_file(9, 2, &[100, 200, 300, 400])?;
        let (page_index, row_group_metadata) = get_test_metadata(&metadata);
        let (iceberg_schema, field_id_map) = build_decimal_schema_and_field_map(9, 2)?;

        // Pages hold 1.00, 2.00, 3.00, 4.00. IN (2.00, 4.00) keeps only the
        // pages whose single value is one of the literals.
        let filter = Reference::new("col_decimal")
            .is_in([decimal_datum(200, 2, 9)?, decimal_datum(400, 2, 9)?])
            .bind(iceberg_schema.clone(), false)?;

        let result = PageIndexEvaluator::eval(
            &filter,
            &page_index,
            row_group_metadata,
            &field_id_map,
            iceberg_schema.as_ref(),
        )?;

        assert_eq!(result, vec![
            RowSelector::skip(1024),
            RowSelector::select(1024),
            RowSelector::skip(1024),
            RowSelector::select(1024),
        ]);

        Ok(())
    }

    #[test]
    fn eval_inequality_prunes_int64_decimal_pages() -> Result<()> {
        // precision 18 -> Parquet INT64 page bounds.
        let (metadata, _temp_file) = create_decimal_parquet_file(18, 2, &[100, 200, 300, 400])?;
        let (page_index, row_group_metadata) = get_test_metadata(&metadata);
        let (iceberg_schema, field_id_map) = build_decimal_schema_and_field_map(18, 2)?;

        // Pages hold 1.00, 2.00, 3.00, 4.00. `> 2.50` keeps the pages whose
        // upper bound exceeds 2.50 (3.00 and 4.00).
        let filter = Reference::new("col_decimal")
            .greater_than(decimal_datum(250, 2, 18)?)
            .bind(iceberg_schema.clone(), false)?;

        let result = PageIndexEvaluator::eval(
            &filter,
            &page_index,
            row_group_metadata,
            &field_id_map,
            iceberg_schema.as_ref(),
        )?;

        assert_eq!(result, vec![
            RowSelector::skip(2048),
            RowSelector::select(2048)
        ]);

        Ok(())
    }

    #[test]
    fn eval_in_prunes_int64_decimal_pages() -> Result<()> {
        // precision 18 -> Parquet INT64 page bounds.
        let (metadata, _temp_file) = create_decimal_parquet_file(18, 2, &[100, 200, 300, 400])?;
        let (page_index, row_group_metadata) = get_test_metadata(&metadata);
        let (iceberg_schema, field_id_map) = build_decimal_schema_and_field_map(18, 2)?;

        // Pages hold 1.00, 2.00, 3.00, 4.00. IN (2.00, 4.00) keeps only the
        // pages whose single value is one of the literals.
        let filter = Reference::new("col_decimal")
            .is_in([decimal_datum(200, 2, 18)?, decimal_datum(400, 2, 18)?])
            .bind(iceberg_schema.clone(), false)?;

        let result = PageIndexEvaluator::eval(
            &filter,
            &page_index,
            row_group_metadata,
            &field_id_map,
            iceberg_schema.as_ref(),
        )?;

        assert_eq!(result, vec![
            RowSelector::skip(1024),
            RowSelector::select(1024),
            RowSelector::skip(1024),
            RowSelector::select(1024),
        ]);

        Ok(())
    }

    #[test]
    fn eval_inequality_prunes_negative_decimal_pages_at_boundary() -> Result<()> {
        // precision 9 -> Parquet INT32 page bounds, spanning negative values.
        let (metadata, _temp_file) = create_decimal_parquet_file(9, 2, &[-400, -200, 100, 300])?;
        let (page_index, row_group_metadata) = get_test_metadata(&metadata);
        let (iceberg_schema, field_id_map) = build_decimal_schema_and_field_map(9, 2)?;

        // Pages hold -4.00, -2.00, 1.00, 3.00. `>= -2.00` keeps the pages whose
        // upper bound is at least -2.00, including page 1 whose bound equals it.
        let filter = Reference::new("col_decimal")
            .greater_than_or_equal_to(decimal_datum(-200, 2, 9)?)
            .bind(iceberg_schema.clone(), false)?;

        let result = PageIndexEvaluator::eval(
            &filter,
            &page_index,
            row_group_metadata,
            &field_id_map,
            iceberg_schema.as_ref(),
        )?;

        assert_eq!(result, vec![
            RowSelector::skip(1024),
            RowSelector::select(3072)
        ]);

        Ok(())
    }

    #[test]
    fn eval_inequality_prunes_fixed_len_byte_array_decimal_pages() -> Result<()> {
        // precision 30 -> Parquet FIXED_LEN_BYTE_ARRAY page bounds.
        let (metadata, _temp_file) = create_decimal_parquet_file(30, 2, &[100, 200, 300, 400])?;
        let (page_index, row_group_metadata) = get_test_metadata(&metadata);
        let (iceberg_schema, field_id_map) = build_decimal_schema_and_field_map(30, 2)?;

        // Pages hold 1.00, 2.00, 3.00, 4.00. `> 2.50` keeps the pages whose
        // upper bound exceeds 2.50 (3.00 and 4.00).
        let filter = Reference::new("col_decimal")
            .greater_than(decimal_datum(250, 2, 30)?)
            .bind(iceberg_schema.clone(), false)?;

        let result = PageIndexEvaluator::eval(
            &filter,
            &page_index,
            row_group_metadata,
            &field_id_map,
            iceberg_schema.as_ref(),
        )?;

        assert_eq!(result, vec![
            RowSelector::skip(2048),
            RowSelector::select(2048)
        ]);

        Ok(())
    }

    #[test]
    fn eval_in_prunes_fixed_len_byte_array_decimal_pages() -> Result<()> {
        // precision 30 -> Parquet FIXED_LEN_BYTE_ARRAY page bounds.
        let (metadata, _temp_file) = create_decimal_parquet_file(30, 2, &[100, 200, 300, 400])?;
        let (page_index, row_group_metadata) = get_test_metadata(&metadata);
        let (iceberg_schema, field_id_map) = build_decimal_schema_and_field_map(30, 2)?;

        // Pages hold 1.00, 2.00, 3.00, 4.00. IN (2.00, 4.00) keeps only the
        // pages whose single value is one of the literals.
        let filter = Reference::new("col_decimal")
            .is_in([decimal_datum(200, 2, 30)?, decimal_datum(400, 2, 30)?])
            .bind(iceberg_schema.clone(), false)?;

        let result = PageIndexEvaluator::eval(
            &filter,
            &page_index,
            row_group_metadata,
            &field_id_map,
            iceberg_schema.as_ref(),
        )?;

        assert_eq!(result, vec![
            RowSelector::skip(1024),
            RowSelector::select(1024),
            RowSelector::skip(1024),
            RowSelector::select(1024),
        ]);

        Ok(())
    }

    #[test]
    fn eval_inequality_prunes_negative_fixed_len_byte_array_decimal_pages() -> Result<()> {
        // precision 30 -> Parquet FIXED_LEN_BYTE_ARRAY page bounds, spanning
        // negative values. Negative decimals have a 0xff high byte in two's
        // complement, so this only prunes correctly if the bounds are compared
        // numerically rather than by raw byte order.
        let (metadata, _temp_file) = create_decimal_parquet_file(30, 2, &[-400, -200, 100, 300])?;
        let (page_index, row_group_metadata) = get_test_metadata(&metadata);
        let (iceberg_schema, field_id_map) = build_decimal_schema_and_field_map(30, 2)?;

        // Pages hold -4.00, -2.00, 1.00, 3.00. `>= -2.00` keeps the pages whose
        // upper bound is at least -2.00, including page 1 whose bound equals it.
        let filter = Reference::new("col_decimal")
            .greater_than_or_equal_to(decimal_datum(-200, 2, 30)?)
            .bind(iceberg_schema.clone(), false)?;

        let result = PageIndexEvaluator::eval(
            &filter,
            &page_index,
            row_group_metadata,
            &field_id_map,
            iceberg_schema.as_ref(),
        )?;

        assert_eq!(result, vec![
            RowSelector::skip(1024),
            RowSelector::select(3072)
        ]);

        Ok(())
    }

    #[test]
    fn eval_skips_pruning_for_truncated_fixed_len_byte_array_decimal_bound() -> Result<()> {
        // A non-Iceberg writer can store a decimal as a plain FIXED_LEN_BYTE_ARRAY
        // and truncate its column index (parquet-rs truncates FLBA bounds but not
        // decimal/float16 ones). A bound narrower than the column's declared
        // type_length can't be decoded as an i128 without changing its value, so
        // the evaluator skips page pruning for the column rather than aborting the
        // file read.
        //
        // Page 0 is 0.00, page 1 is 2.55; with full-width bounds `> 1.00` would
        // prune page 0. The 13-byte values are truncated to 4-byte column-index
        // bounds (!= type_length 13), so neither page is pruned instead.
        let page0 = [0u8; 13]; // unscaled 0 -> 0.00
        let mut page1 = [0u8; 13];
        page1[12] = 0xff; // unscaled 255 -> 2.55
        let (metadata, _temp_file) = create_truncated_flba_file(13, 4, &[&page0, &page1])?;
        let (page_index, row_group_metadata) = get_test_metadata(&metadata);

        // The Iceberg schema calls the 13-byte column a Decimal(30,2).
        let (iceberg_schema, field_id_map) = build_decimal_schema_and_field_map(30, 2)?;

        let filter = Reference::new("col_decimal")
            .greater_than(decimal_datum(100, 2, 30)?) // > 1.00
            .bind(iceberg_schema.clone(), false)?;

        let result = PageIndexEvaluator::eval(
            &filter,
            &page_index,
            row_group_metadata,
            &field_id_map,
            iceberg_schema.as_ref(),
        )?;

        // Truncated bounds -> no page pruning: every row survives.
        assert_eq!(result, vec![RowSelector::select(2048)]);

        Ok(())
    }

    #[test]
    fn eval_inequality_prunes_precision_38_fixed_len_byte_array_decimal_pages() -> Result<()> {
        // precision 38 is the max Iceberg decimal precision -> 16-byte
        // FIXED_LEN_BYTE_ARRAY bounds, the width extreme where decoding fills
        // the full i128 with no sign-extension padding. Values near +/-(10^38-1)
        // carry significant bits in the high-order bytes, and span both signs.
        let max = 10_i128.pow(38) - 1;
        let (metadata, _temp_file) = create_decimal_parquet_file(38, 2, &[-max, 0, max])?;
        let (page_index, row_group_metadata) = get_test_metadata(&metadata);
        let (iceberg_schema, field_id_map) = build_decimal_schema_and_field_map(38, 2)?;

        // `> 0` keeps only the +max page; the -max and 0 pages are pruned.
        let filter = Reference::new("col_decimal")
            .greater_than(decimal_datum(0, 2, 38)?)
            .bind(iceberg_schema.clone(), false)?;

        let result = PageIndexEvaluator::eval(
            &filter,
            &page_index,
            row_group_metadata,
            &field_id_map,
            iceberg_schema.as_ref(),
        )?;

        assert_eq!(result, vec![
            RowSelector::skip(2048),
            RowSelector::select(1024)
        ]);

        Ok(())
    }

    #[test]
    fn eval_inequality_prunes_precision_widened_fixed_len_byte_array_decimal_pages() -> Result<()> {
        // Precision widening keeps a file's original FIXED_LEN_BYTE_ARRAY width,
        // so a decimal(20,2) file's 9-byte bounds are read here as decimal(30,2).
        // The guard keys off the file's type_length (9), not the field
        // precision's canonical width (13).
        let (metadata, _temp_file) = create_decimal_parquet_file(20, 2, &[-400, 100, 300])?;
        let (page_index, row_group_metadata) = get_test_metadata(&metadata);
        // Read the 9-byte column as decimal(30,2).
        let (iceberg_schema, field_id_map) = build_decimal_schema_and_field_map(30, 2)?;

        // Pages hold -4.00, 1.00, 3.00. `> 1.50` keeps only the 3.00 page.
        let filter = Reference::new("col_decimal")
            .greater_than(decimal_datum(150, 2, 30)?)
            .bind(iceberg_schema.clone(), false)?;

        let result = PageIndexEvaluator::eval(
            &filter,
            &page_index,
            row_group_metadata,
            &field_id_map,
            iceberg_schema.as_ref(),
        )?;

        assert_eq!(result, vec![
            RowSelector::skip(2048),
            RowSelector::select(1024)
        ]);

        Ok(())
    }

    #[test]
    fn eval_is_null_selects_all_null_fixed_len_byte_array_decimal_page() -> Result<()> {
        // precision 30 -> FIXED_LEN_BYTE_ARRAY page bounds. Page 0 is all-null,
        // so its column index carries no min/max; the arm must pass those absent
        // bounds straight to the predicate rather than try to decode them. Pages
        // 1-2 hold 2.00 and 3.00.
        let (metadata, _temp_file) =
            create_decimal_parquet_file_with_null_pages(30, 2, &[None, Some(200), Some(300)])?;
        let (page_index, row_group_metadata) = get_test_metadata(&metadata);

        // The column is optional so IS NULL binds to a real predicate (on a
        // required field it would simplify to always-false).
        let iceberg_schema = Arc::new(
            Schema::builder()
                .with_fields([Arc::new(NestedField::new(
                    1,
                    "col_decimal",
                    Type::Primitive(PrimitiveType::Decimal {
                        precision: 30,
                        scale: 2,
                    }),
                    false,
                ))])
                .build()?,
        );
        let field_id_map = HashMap::from_iter([(1, 0)]);

        // IS NULL keeps the all-null page and prunes the two value pages.
        let filter = Reference::new("col_decimal")
            .is_null()
            .bind(iceberg_schema.clone(), false)?;

        let result = PageIndexEvaluator::eval(
            &filter,
            &page_index,
            row_group_metadata,
            &field_id_map,
            iceberg_schema.as_ref(),
        )?;

        assert_eq!(result, vec![
            RowSelector::select(1024),
            RowSelector::skip(2048)
        ]);

        Ok(())
    }

    #[test]
    fn eval_prunes_int32_pages_of_promoted_long_field() -> Result<()> {
        // An `int` -> `long` promotion leaves older files with INT32 page
        // bounds, which are widened to compare with a `long` literal.
        let (metadata, _temp_file) = create_parquet_file_from_values(&[100, 200, 300, 400], |v| {
            Arc::new(Int32Array::from(v))
        })?;

        assert_selects(&metadata, PrimitiveType::Long, [
            (Reference::new("col").less_than(Datum::long(250)), vec![
                RowSelector::select(2048),
                RowSelector::skip(2048),
            ]),
            (
                Reference::new("col").less_than_or_equal_to(Datum::long(250)),
                vec![RowSelector::select(2048), RowSelector::skip(2048)],
            ),
            (Reference::new("col").greater_than(Datum::long(250)), vec![
                RowSelector::skip(2048),
                RowSelector::select(2048),
            ]),
            (
                Reference::new("col").greater_than_or_equal_to(Datum::long(250)),
                vec![RowSelector::skip(2048), RowSelector::select(2048)],
            ),
            // Literals outside the `int` range.
            (
                Reference::new("col").less_than(Datum::long(i64::from(i32::MAX) + 1)),
                vec![RowSelector::select(4096)],
            ),
            (
                Reference::new("col").greater_than(Datum::long(i64::from(i32::MAX))),
                vec![RowSelector::skip(4096)],
            ),
            (
                Reference::new("col").is_in([Datum::long(200), Datum::long(400)]),
                vec![
                    RowSelector::skip(1024),
                    RowSelector::select(1024),
                    RowSelector::skip(1024),
                    RowSelector::select(1024),
                ],
            ),
        ])
    }

    #[test]
    fn eval_prunes_float_pages_of_promoted_double_field() -> Result<()> {
        // A `float` -> `double` promotion leaves older files with FLOAT page
        // bounds, which are widened to compare with a `double` literal.
        let (metadata, _temp_file) =
            create_parquet_file_from_values(&[1.0_f32, 2.0, 3.0, 4.0], |v| {
                Arc::new(Float32Array::from(v))
            })?;

        assert_selects(&metadata, PrimitiveType::Double, [
            (Reference::new("col").less_than(Datum::double(2.5)), vec![
                RowSelector::select(2048),
                RowSelector::skip(2048),
            ]),
            (
                Reference::new("col").less_than_or_equal_to(Datum::double(2.5)),
                vec![RowSelector::select(2048), RowSelector::skip(2048)],
            ),
            (
                Reference::new("col").greater_than(Datum::double(2.5)),
                vec![RowSelector::skip(2048), RowSelector::select(2048)],
            ),
            (
                Reference::new("col").greater_than_or_equal_to(Datum::double(2.5)),
                vec![RowSelector::skip(2048), RowSelector::select(2048)],
            ),
            (
                Reference::new("col").is_in([Datum::double(2.0), Datum::double(4.0)]),
                vec![
                    RowSelector::skip(1024),
                    RowSelector::select(1024),
                    RowSelector::skip(1024),
                    RowSelector::select(1024),
                ],
            ),
        ])
    }

    #[test]
    fn eval_prunes_uint32_pages_of_long_field() -> Result<()> {
        // Parquet `UINT_32` columns map to `long` but have INT32 page bounds.
        // The last page mixes both values, so its raw signed max is smaller
        // than its min and only a zero-extending widening keeps it.
        let mixed: Vec<u32> = [100_u32, 3_000_000_000].repeat(512);
        let (metadata, _temp_file) = create_single_column_parquet_file(&[
            Arc::new(UInt32Array::from(vec![100_u32; 1024])),
            Arc::new(UInt32Array::from(vec![3_000_000_000_u32; 1024])),
            Arc::new(UInt32Array::from(mixed)),
        ])?;

        let page_index = metadata.page_index_for_row_group(0);
        let column_index = page_index.column_index(0).unwrap();
        let ColumnIndexMetaData::INT32(idx) = column_index else {
            panic!("expected INT32 column index, got {column_index:?}");
        };
        let bounds: Vec<_> = idx.min_values_iter().zip(idx.max_values_iter()).collect();
        assert_eq!(bounds.len(), 3);
        assert_eq!(bounds[2], (Some(&100), Some(&(3_000_000_000_u32 as i32))));

        assert_selects(&metadata, PrimitiveType::Long, [
            (
                Reference::new("col").equal_to(Datum::long(3_000_000_000_i64)),
                vec![RowSelector::skip(1024), RowSelector::select(2048)],
            ),
            (
                Reference::new("col").greater_than(Datum::long(2_000_000_000)),
                vec![RowSelector::skip(1024), RowSelector::select(2048)],
            ),
            (Reference::new("col").less_than(Datum::long(200)), vec![
                RowSelector::select(1024),
                RowSelector::skip(1024),
                RowSelector::select(1024),
            ]),
            (
                Reference::new("col").is_in([
                    Datum::long(3_000_000_000_i64),
                    Datum::long(4_000_000_000_i64),
                ]),
                vec![RowSelector::skip(1024), RowSelector::select(2048)],
            ),
        ])
    }

    #[test]
    fn eval_keeps_float_pages_with_nan_bounds() -> Result<()> {
        // Legacy writers may store NaN bounds for pages holding other values.
        // The finite bound of each page here would otherwise prune it.
        fn nan_bounded_index(
            physical_type: parquet::basic::Type,
            to_bytes: impl Fn(f64) -> Vec<u8>,
        ) -> ColumnIndexMetaData {
            let mut builder = ColumnIndexBuilder::new(physical_type);
            builder.append(false, to_bytes(f64::NAN), to_bytes(1.0), 0, None);
            builder.append(false, to_bytes(2.0), to_bytes(f64::NAN), 0, None);
            builder.build().unwrap()
        }

        let float_index = nan_bounded_index(parquet::basic::Type::FLOAT, |v| {
            (v as f32).to_le_bytes().to_vec()
        });
        let double_index =
            nan_bounded_index(parquet::basic::Type::DOUBLE, |v| v.to_le_bytes().to_vec());
        let (float_metadata, _float_file) =
            create_parquet_file_from_values(&[1.0_f32, 2.0], |v| Arc::new(Float32Array::from(v)))?;
        let (double_metadata, _double_file) =
            create_parquet_file_from_values(&[1.0_f64, 2.0], |v| Arc::new(Float64Array::from(v)))?;

        for (metadata, column_index, field_type, datum, other) in [
            (
                &float_metadata,
                &float_index,
                PrimitiveType::Float,
                Datum::float(1.5_f32),
                Datum::float(1.25_f32),
            ),
            // FLOAT bounds widened for a `float` -> `double` promotion.
            (
                &float_metadata,
                &float_index,
                PrimitiveType::Double,
                Datum::double(1.5),
                Datum::double(1.25),
            ),
            (
                &double_metadata,
                &double_index,
                PrimitiveType::Double,
                Datum::double(1.5),
                Datum::double(1.25),
            ),
        ] {
            let (file_page_index, row_group_metadata) = get_test_metadata(metadata);
            let mut builder = PageIndexBuilder::new(1, 1);
            builder.try_put_column_index(column_index.clone(), 0, 0)?;
            builder.try_put_offset_index(file_page_index.offset_index(0).unwrap().clone(), 0, 0)?;
            let page_index = RowGroupPageIndex::new(0, Some(Arc::new(builder.build())));
            let (iceberg_schema, field_id_map) =
                build_single_field_schema_and_field_map(field_type)?;

            for filter in [
                Reference::new("col").equal_to(datum.clone()),
                Reference::new("col").less_than(datum.clone()),
                Reference::new("col").greater_than(datum.clone()),
                Reference::new("col").is_in([datum.clone(), other.clone()]),
            ] {
                let filter = filter.bind(iceberg_schema.clone(), false)?;

                let result = PageIndexEvaluator::eval(
                    &filter,
                    &page_index,
                    row_group_metadata,
                    &field_id_map,
                    iceberg_schema.as_ref(),
                )?;

                assert_eq!(result, vec![RowSelector::select(2048)], "{filter}");
            }
        }

        Ok(())
    }

    #[test]
    fn drop_nan_bounds_drops_both_bounds() {
        assert_eq!(
            PageIndexEvaluator::drop_nan_bounds(
                Some(Datum::double(f64::NAN)),
                Some(Datum::double(1.0)),
            ),
            (None, None)
        );
        assert_eq!(
            PageIndexEvaluator::drop_nan_bounds(
                Some(PageIndexEvaluator::float_bound_to_datum(
                    &PrimitiveType::Double,
                    1.0
                )),
                Some(PageIndexEvaluator::float_bound_to_datum(
                    &PrimitiveType::Double,
                    f32::NAN
                )),
            ),
            (None, None)
        );
        assert_eq!(
            PageIndexEvaluator::drop_nan_bounds(Some(Datum::double(1.0)), Some(Datum::double(2.0)),),
            (Some(Datum::double(1.0)), Some(Datum::double(2.0)))
        );
    }

    #[test]
    fn int32_bounds_of_unsigned_column_drop_signed_ordered_bounds() {
        // A writer that ordered `UINT_32` values as signed would report
        // 3_000_000_000 (negative as INT32) as the min of a page also holding 100.
        let signed_min = 3_000_000_000_u32 as i32;
        assert_eq!(
            PageIndexEvaluator::int32_bounds_to_datums(
                &PrimitiveType::Long,
                true,
                Some(&signed_min),
                Some(&100),
            ),
            (None, None)
        );
        assert_eq!(
            PageIndexEvaluator::int32_bounds_to_datums(
                &PrimitiveType::Long,
                true,
                Some(&100),
                Some(&signed_min),
            ),
            (Some(Datum::long(100)), Some(Datum::long(3_000_000_000_i64)))
        );
    }

    #[test]
    fn eval_keeps_pages_with_bounds_incomparable_to_predicate() -> Result<()> {
        // INT32 bounds on a `timestamp` field (e.g. a file whose column was
        // written as `date`) can't be compared with the predicate literal.
        let (metadata, _temp_file) = create_parquet_file_from_values(&[100, 200, 300, 400], |v| {
            Arc::new(Int32Array::from(v))
        })?;

        assert_keeps_all_pages(&metadata, PrimitiveType::Timestamp, 4096, [
            Reference::new("col").less_than(Datum::timestamp_micros(250)),
            Reference::new("col").less_than_or_equal_to(Datum::timestamp_micros(250)),
            Reference::new("col").greater_than(Datum::timestamp_micros(250)),
            Reference::new("col").greater_than_or_equal_to(Datum::timestamp_micros(250)),
            Reference::new("col").equal_to(Datum::timestamp_micros(250)),
            Reference::new("col")
                .is_in([Datum::timestamp_micros(200), Datum::timestamp_micros(400)]),
        ])
    }

    /// Asserts that each of `filters`, bound to a single `field_type` field
    /// over the column in `metadata`, selects all `row_count` rows. Pages
    /// whose bounds can't be compared with the predicate might match.
    fn assert_keeps_all_pages(
        metadata: &ParquetMetaData,
        field_type: PrimitiveType,
        row_count: usize,
        filters: impl IntoIterator<Item = Predicate>,
    ) -> Result<()> {
        assert_selects(
            metadata,
            field_type,
            filters
                .into_iter()
                .map(|filter| (filter, vec![RowSelector::select(row_count)])),
        )
    }

    /// Asserts that each filter, bound to a single `field_type` field over the
    /// column in `metadata`, produces the expected row selection.
    fn assert_selects(
        metadata: &ParquetMetaData,
        field_type: PrimitiveType,
        cases: impl IntoIterator<Item = (Predicate, Vec<RowSelector>)>,
    ) -> Result<()> {
        let (page_index, row_group_metadata) = get_test_metadata(metadata);
        let (iceberg_schema, field_id_map) = build_single_field_schema_and_field_map(field_type)?;

        for (filter, expected) in cases {
            let filter = filter.bind(iceberg_schema.clone(), false)?;

            let result = PageIndexEvaluator::eval(
                &filter,
                &page_index,
                row_group_metadata,
                &field_id_map,
                iceberg_schema.as_ref(),
            )?;

            assert_eq!(result, expected, "{filter}");
        }

        Ok(())
    }

    /// Builds a schema holding a single optional field `col` (id 1) of
    /// `field_type`, mapped to parquet column 0.
    fn build_single_field_schema_and_field_map(
        field_type: PrimitiveType,
    ) -> Result<(Arc<Schema>, HashMap<i32, usize>)> {
        let iceberg_schema = Arc::new(
            Schema::builder()
                .with_fields([Arc::new(NestedField::new(
                    1,
                    "col",
                    Type::Primitive(field_type),
                    false,
                ))])
                .build()?,
        );

        Ok((iceberg_schema, HashMap::from_iter([(1, 0)])))
    }

    /// Builds a decimal query [`Datum`] from an `unscaled` mantissa, matching
    /// the field's `scale` and `precision`.
    fn decimal_datum(unscaled: i128, scale: u32, precision: u32) -> Result<Datum> {
        Datum::decimal_with_precision(decimal_from_i128_with_scale(unscaled, scale), precision)
    }

    fn build_decimal_schema_and_field_map(
        precision: u32,
        scale: u32,
    ) -> Result<(Arc<Schema>, HashMap<i32, usize>)> {
        let iceberg_schema = Arc::new(
            Schema::builder()
                .with_fields([Arc::new(NestedField::new(
                    1,
                    "col_decimal",
                    Type::Primitive(PrimitiveType::Decimal { precision, scale }),
                    true,
                ))])
                .build()?,
        );

        Ok((iceberg_schema, HashMap::from_iter([(1, 0)])))
    }

    #[test]
    fn eval_column_not_in_file() -> Result<()> {
        let (metadata, _temp_file) = create_test_parquet_file()?;
        let (page_index, row_group_metadata) = get_test_metadata(&metadata);
        let (iceberg_schema_ref, field_id_map) = build_schema_with_missing_columns()?;

        let mf = || Reference::new("missing_float");
        let ms = || Reference::new("missing_string");
        let large_in: Vec<_> = (0..=super::IN_PREDICATE_LIMIT)
            .map(|i| Datum::float(i as f32))
            .collect();

        let skip_all = vec![RowSelector::skip(4096)];
        let select_all = vec![RowSelector::select(4096)];
        let mut cases = vec![
            (mf().less_than(Datum::float(5.0_f32)), &skip_all),
            (mf().less_than_or_equal_to(Datum::float(5.0_f32)), &skip_all),
            (mf().equal_to(Datum::float(5.0_f32)), &skip_all),
            (mf().greater_than(Datum::float(5.0_f32)), &skip_all),
            (
                mf().greater_than_or_equal_to(Datum::float(5.0_f32)),
                &skip_all,
            ),
            (mf().is_not_null(), &skip_all),
            (mf().is_nan(), &skip_all),
            (ms().starts_with(Datum::string("a")), &skip_all),
            (
                mf().is_in([Datum::float(1.0_f32), Datum::float(2.0_f32)]),
                &skip_all,
            ),
            (mf().is_in(large_in.clone()), &skip_all),
            (
                mf().less_than(Datum::float(5.0_f32))
                    .and(Reference::new("col_float").greater_than(Datum::float(0.0_f32))),
                &skip_all,
            ),
            (mf().is_null(), &select_all),
            (mf().not_equal_to(Datum::float(5.0_f32)), &select_all),
            (mf().is_not_nan(), &select_all),
            (ms().not_starts_with(Datum::string("a")), &select_all),
            (
                mf().is_not_in([Datum::float(1.0_f32), Datum::float(2.0_f32)]),
                &select_all,
            ),
        ];

        for path in [
            "missing_struct.nested_default_float",
            "missing_struct.nested_no_default_float",
        ] {
            let nested = || Reference::new(path);
            for predicate in [
                nested().less_than(Datum::float(5.0_f32)),
                nested().equal_to(Datum::float(1.0_f32)),
                nested().is_not_null(),
                nested().is_nan(),
                nested().is_in([Datum::float(1.0_f32), Datum::float(2.0_f32)]),
                nested().is_in(large_in.clone()),
                nested().is_null(),
            ] {
                cases.push((predicate, &select_all));
            }
        }

        for (predicate, expected) in cases {
            let filter = predicate.bind(iceberg_schema_ref.clone(), false)?;
            let result = PageIndexEvaluator::eval(
                &filter,
                &page_index,
                row_group_metadata,
                &field_id_map,
                iceberg_schema_ref.as_ref(),
            )?;
            assert_eq!(&result, expected, "{filter}");
        }

        Ok(())
    }

    #[test]
    fn eval_stored_column_without_column_index_selects_all_rows() -> Result<()> {
        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("col_float", DataType::Float32, true),
            Field::new("col_string", DataType::Utf8, true),
        ]));
        let temp_file = NamedTempFile::new().unwrap();
        let props = WriterProperties::builder()
            .set_statistics_enabled(EnabledStatistics::None)
            .build();
        let mut writer = ArrowWriter::try_new(
            temp_file.reopen().unwrap(),
            arrow_schema.clone(),
            Some(props),
        )
        .unwrap();
        let batch = RecordBatch::try_new(arrow_schema, vec![
            Arc::new(Float32Array::from(vec![Some(1.0_f32), None, Some(2.0_f32)])),
            Arc::new(StringArray::from(vec![Some("a"), None, Some("b")])),
        ])
        .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let opts = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Optional);
        let builder = ParquetRecordBatchReaderBuilder::try_new_with_options(
            temp_file.reopen().unwrap(),
            opts,
        )
        .unwrap();
        let metadata = builder.metadata();
        let (page_index, row_group_metadata) = get_test_metadata(metadata);
        assert!(page_index.column_index(0).is_none());
        assert!(page_index.column_index(1).is_none());

        let (iceberg_schema_ref, field_id_map) = build_iceberg_schema_and_field_map()?;
        let cf = || Reference::new("col_float");
        let cs = || Reference::new("col_string");
        let filters = [
            cf().less_than(Datum::float(0.0_f32)),
            cf().less_than_or_equal_to(Datum::float(0.0_f32)),
            cf().equal_to(Datum::float(99.0_f32)),
            cf().greater_than(Datum::float(99.0_f32)),
            cf().greater_than_or_equal_to(Datum::float(99.0_f32)),
            cf().is_not_null(),
            cf().is_null(),
            cf().is_nan(),
            cs().starts_with(Datum::string("z")),
            cf().is_in([Datum::float(99.0_f32), Datum::float(100.0_f32)]),
        ];

        for predicate in filters {
            let filter = predicate.bind(iceberg_schema_ref.clone(), false)?;
            let result = PageIndexEvaluator::eval(
                &filter,
                &page_index,
                row_group_metadata,
                &field_id_map,
                iceberg_schema_ref.as_ref(),
            )?;
            assert_eq!(result, vec![RowSelector::select(3)], "{filter}");
        }

        Ok(())
    }

    fn build_schema_with_missing_columns() -> Result<(Arc<Schema>, HashMap<i32, usize>)> {
        let (base_schema, field_id_map) = build_iceberg_schema_and_field_map()?;
        let mut fields = base_schema.as_struct().fields().to_vec();
        fields.extend([
            Arc::new(NestedField::new(
                3,
                "missing_float",
                Type::Primitive(PrimitiveType::Float),
                false,
            )),
            Arc::new(NestedField::new(
                4,
                "missing_string",
                Type::Primitive(PrimitiveType::String),
                false,
            )),
            Arc::new(NestedField::optional(
                5,
                "missing_struct",
                Type::Struct(StructType::new(vec![
                    Arc::new(
                        NestedField::optional(
                            6,
                            "nested_default_float",
                            Type::Primitive(PrimitiveType::Float),
                        )
                        .with_initial_default(Literal::float(1.0_f32)),
                    ),
                    Arc::new(NestedField::optional(
                        7,
                        "nested_no_default_float",
                        Type::Primitive(PrimitiveType::Float),
                    )),
                ])),
            )),
        ]);
        let schema = Schema::builder().with_fields(fields).build()?;
        Ok((Arc::new(schema), field_id_map))
    }

    fn build_iceberg_schema_and_field_map() -> Result<(Arc<Schema>, HashMap<i32, usize>)> {
        let iceberg_schema = Schema::builder()
            .with_fields([
                Arc::new(NestedField::new(
                    1,
                    "col_float",
                    Type::Primitive(PrimitiveType::Float),
                    false,
                )),
                Arc::new(NestedField::new(
                    2,
                    "col_string",
                    Type::Primitive(PrimitiveType::String),
                    false,
                )),
            ])
            .build()?;
        let iceberg_schema_ref = Arc::new(iceberg_schema);

        let field_id_map = HashMap::from_iter([(1, 0), (2, 1)]);

        Ok((iceberg_schema_ref, field_id_map))
    }
}
