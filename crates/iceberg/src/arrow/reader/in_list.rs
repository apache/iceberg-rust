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

use std::hash::BuildHasher;

use arrow_array::cast::AsArray;
use arrow_array::{
    Array, ArrayAccessor, ArrayRef, BinaryArray, BooleanArray, FixedSizeBinaryArray, StringArray,
};
use arrow_buffer::{ArrowNativeType, BooleanBuffer, ScalarBuffer};
use arrow_cast::cast::{CastOptions, cast_with_options};
use arrow_schema::{ArrowError, DataType};
use arrow_select::concat::concat;
use fnv::FnvHashSet;
use hashbrown::{DefaultHashBuilder, HashSet, HashTable};

use crate::arrow::get_arrow_datum;
use crate::error::Result;
use crate::spec::Datum;
use crate::{Error, ErrorKind};

pub(super) struct InList {
    data_type: DataType,
    state: DefaultHashBuilder,
    set: ValueSet,
}

enum ValueSet {
    Bits32(HashSet<i32>),
    Bits64(HashSet<i64>),
    Bits128(HashSet<i128>),
    Utf8(StringArray, HashTable<usize>),
    Binary(BinaryArray, HashTable<usize>),
    FixedSizeBinary(FixedSizeBinaryArray, HashTable<usize>),
}

impl InList {
    pub(super) fn new(literals: &FnvHashSet<Datum>) -> Result<Self> {
        let mut arrow_literals = Vec::with_capacity(literals.len());
        for literal in literals {
            arrow_literals.push(get_arrow_datum(literal)?);
        }

        let arrays: Vec<&dyn Array> = arrow_literals.iter().map(|lit| lit.get().0).collect();
        let values = concat(&arrays)?;
        let state = DefaultHashBuilder::default();
        let set = match values.data_type() {
            DataType::Int32 | DataType::Date32 | DataType::Float32 => {
                ValueSet::Bits32(native_bits(&values).iter().copied().collect())
            }
            DataType::Int64 | DataType::Float64 | DataType::Timestamp(..) => {
                ValueSet::Bits64(native_bits(&values).iter().copied().collect())
            }
            DataType::Decimal128(..) => {
                ValueSet::Bits128(native_bits(&values).iter().copied().collect())
            }
            DataType::Utf8 => {
                let values = values.as_string::<i32>().clone();
                let table = index_values(&state, &values);
                ValueSet::Utf8(values, table)
            }
            DataType::Binary => {
                let values = values.as_binary::<i32>().clone();
                let table = index_values(&state, &values);
                ValueSet::Binary(values, table)
            }
            DataType::FixedSizeBinary(_) => {
                let values = values.as_fixed_size_binary().clone();
                let table = index_values(&state, &values);
                ValueSet::FixedSizeBinary(values, table)
            }
            data_type => {
                return Err(Error::new(
                    ErrorKind::FeatureUnsupported,
                    format!("IN is not supported for {data_type}"),
                ));
            }
        };

        Ok(Self {
            data_type: values.data_type().clone(),
            state,
            set,
        })
    }

    pub(super) fn contains(
        &self,
        column: &ArrayRef,
    ) -> std::result::Result<BooleanArray, ArrowError> {
        let options = CastOptions {
            safe: false,
            ..Default::default()
        };
        let column = cast_with_options(column, &self.data_type, &options)?;
        let len = column.len();
        let values = match &self.set {
            ValueSet::Bits32(set) => {
                let bits = native_bits::<i32>(&column);
                BooleanBuffer::collect_bool(len, |i| set.contains(&bits[i]))
            }
            ValueSet::Bits64(set) => {
                let bits = native_bits::<i64>(&column);
                BooleanBuffer::collect_bool(len, |i| set.contains(&bits[i]))
            }
            ValueSet::Bits128(set) => {
                let bits = native_bits::<i128>(&column);
                BooleanBuffer::collect_bool(len, |i| set.contains(&bits[i]))
            }
            ValueSet::Utf8(values, table) => {
                find_values(&self.state, table, values, column.as_string::<i32>())
            }
            ValueSet::Binary(values, table) => {
                find_values(&self.state, table, values, column.as_binary::<i32>())
            }
            ValueSet::FixedSizeBinary(values, table) => {
                find_values(&self.state, table, values, column.as_fixed_size_binary())
            }
        };

        Ok(BooleanArray::new(values, column.logical_nulls()))
    }
}

fn index_values<A>(state: &DefaultHashBuilder, values: A) -> HashTable<usize>
where
    A: ArrayAccessor,
    A::Item: AsRef<[u8]>,
{
    let mut table = HashTable::with_capacity(values.len());
    for i in 0..values.len() {
        let hash = state.hash_one(values.value(i).as_ref());
        table.insert_unique(hash, i, |&j| state.hash_one(values.value(j).as_ref()));
    }

    table
}

fn find_values<A, B>(
    state: &DefaultHashBuilder,
    table: &HashTable<usize>,
    values: A,
    column: B,
) -> BooleanBuffer
where
    A: ArrayAccessor,
    A::Item: AsRef<[u8]>,
    B: ArrayAccessor,
    B::Item: AsRef<[u8]>,
{
    BooleanBuffer::collect_bool(column.len(), |i| {
        let needle = column.value(i);
        let needle = needle.as_ref();
        table
            .find(state.hash_one(needle), |&j| {
                values.value(j).as_ref() == needle
            })
            .is_some()
    })
}

fn native_bits<T: ArrowNativeType>(array: &dyn Array) -> ScalarBuffer<T> {
    let data = array.to_data();
    ScalarBuffer::new(data.buffers()[0].clone(), data.offset(), data.len())
}
