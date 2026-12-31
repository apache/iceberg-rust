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

//! Mumbling bitmaps, the compressed bitmap format of v4 manifest deletion
//! vectors, as defined by the
//! [Mumbling bitmap spec](https://github.com/apache/iceberg/blob/main/format/mumbling-spec.md)
//! (format version 1).

mod pfor;
pub(crate) mod reader;
pub(crate) mod writer;

const VERSION: u8 = 1;
const HEADER_SIZE: usize = 6;
const CONTAINER_BITS: usize = 256;
const DENSE_CONTAINER_SIZE: usize = 32;
const MAX_CONTAINER_COUNT: usize = 8_192;
/// One more than the largest position a bitmap can hold.
const MAX_CARDINALITY: usize = MAX_CONTAINER_COUNT * CONTAINER_BITS;

/// Java-generated fixtures from apache/iceberg-cpp
/// `src/iceberg/test/resources/mumbling`.
#[cfg(test)]
mod fixtures {
    fn rows(tsv: &str) -> impl Iterator<Item = (&str, &str)> {
        tsv.lines()
            .filter(|line| !line.starts_with('#') && !line.is_empty())
            .map(|line| line.split_once('\t').unwrap())
    }

    pub(super) fn header(cardinality: u32, container_count: u16) -> Vec<u8> {
        let mut bytes = vec![super::VERSION];
        bytes.extend_from_slice(&cardinality.to_le_bytes()[..3]);
        bytes.extend_from_slice(&container_count.to_le_bytes());
        bytes
    }

    /// The bitmap with every position set: 8,192 dense containers.
    pub(super) fn full_bitmap() -> Vec<u8> {
        use super::{DENSE_CONTAINER_SIZE, MAX_CARDINALITY, MAX_CONTAINER_COUNT};

        let mut bytes = header(MAX_CARDINALITY as u32, MAX_CONTAINER_COUNT as u16);
        for _ in 0..MAX_CONTAINER_COUNT / 256 {
            bytes.extend_from_slice(&[0x00, 0x00, DENSE_CONTAINER_SIZE as u8]);
        }
        bytes.extend(std::iter::repeat_n(
            0xFF,
            MAX_CONTAINER_COUNT * DENSE_CONTAINER_SIZE,
        ));
        bytes
    }

    pub(super) fn parse_hex(hex: &str) -> Vec<u8> {
        (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect()
    }

    fn parse_list<T: std::str::FromStr>(list: &str) -> Vec<T>
    where T::Err: std::fmt::Debug {
        if list.is_empty() {
            return vec![];
        }
        list.split(',').map(|v| v.parse().unwrap()).collect()
    }

    /// Returns `(values, encoded bytes)` pairs.
    pub(super) fn pfor() -> Vec<(Vec<u8>, Vec<u8>)> {
        rows(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/testdata/mumbling/pfor-java-fixtures.tsv"
        )))
        .map(|(values, hex)| (parse_list(values), parse_hex(hex)))
        .collect()
    }

    /// Returns `(serialized bitmap, sorted positions)` pairs.
    pub(super) fn bitmaps() -> Vec<(Vec<u8>, Vec<u32>)> {
        rows(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/testdata/mumbling/bitmap-java-fixtures.tsv"
        )))
        .map(|(hex, positions)| (parse_hex(hex), parse_list(positions)))
        .collect()
    }
}
