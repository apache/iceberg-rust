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

use super::reader::{MumblingBitmap, dense_contains};
use super::{CONTAINER_BITS, DENSE_CONTAINER_SIZE, HEADER_SIZE, MAX_CARDINALITY, VERSION, pfor};
use crate::Result;
use crate::error::invalid_data;

/// A Mumbling bitmap that positions can be added to.
///
/// It serializes to the bytes Java's `MumblingBitmaps.newMutableBitmap()`
/// writes after the same positions are set. It has as many containers as its
/// highest position needs, so `merge` drops the trailing empty containers of
/// its input, which Java's `asMutable()` on that input would keep.
#[derive(Debug, Default)]
pub(crate) struct MutableMumblingBitmap {
    /// Each container as a dense bit set. There are as many containers as the
    /// highest set position needs.
    containers: Vec<[u8; DENSE_CONTAINER_SIZE]>,
    cardinality: u32,
}

impl MutableMumblingBitmap {
    /// Returns an empty bitmap.
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Returns the number of set positions.
    pub(crate) fn cardinality(&self) -> u32 {
        self.cardinality
    }

    /// Sets `pos`, returning true if it was not set before.
    ///
    /// # Errors
    ///
    /// Returns [`crate::ErrorKind::DataInvalid`] if `pos` is 2,097,152 or more,
    /// the largest position the format can hold plus one.
    pub(crate) fn set(&mut self, pos: u32) -> Result<bool> {
        if pos as usize >= MAX_CARDINALITY {
            return Err(invalid_data!(
                "Invalid Mumbling bitmap position: {pos} (must be < {MAX_CARDINALITY})"
            ));
        }
        let index = pos as usize / CONTAINER_BITS;
        Ok(self.set_in_container(index, (pos as usize % CONTAINER_BITS) as u8))
    }

    /// Sets every position that is set in `bitmap`.
    pub(crate) fn merge(&mut self, bitmap: &MumblingBitmap) {
        for (index, container) in bitmap.containers() {
            if container.len() == DENSE_CONTAINER_SIZE {
                for pos in 0..=u8::MAX {
                    if dense_contains(container, pos) {
                        self.set_in_container(index, pos);
                    }
                }
            } else {
                for &pos in container {
                    self.set_in_container(index, pos);
                }
            }
        }
    }

    fn set_in_container(&mut self, index: usize, pos_in_container: u8) -> bool {
        if index >= self.containers.len() {
            self.containers.resize(index + 1, [0; DENSE_CONTAINER_SIZE]);
        }
        let byte = &mut self.containers[index][usize::from(pos_in_container / 8)];
        let bit = 0x80 >> (pos_in_container % 8);
        if *byte & bit != 0 {
            return false;
        }
        *byte |= bit;
        self.cardinality += 1;
        true
    }

    /// Returns the serialized bitmap.
    pub(crate) fn serialize(&self) -> Vec<u8> {
        // Containers with fewer than 32 positions are sparse, and the
        // descriptor of a sparse container is its length.
        let descriptors: Vec<u8> = self
            .containers
            .iter()
            .map(|bits| {
                let positions: u32 = bits.iter().map(|byte| byte.count_ones()).sum();
                positions.min(DENSE_CONTAINER_SIZE as u32) as u8
            })
            .collect();

        let mut out = Vec::with_capacity(HEADER_SIZE + descriptors.len() * 4);
        out.push(VERSION);
        out.extend_from_slice(&self.cardinality.to_le_bytes()[..3]);
        out.extend_from_slice(&(self.containers.len() as u16).to_le_bytes());
        pfor::encode(&descriptors, &mut out);
        for (bits, &descriptor) in self.containers.iter().zip(&descriptors) {
            if usize::from(descriptor) == DENSE_CONTAINER_SIZE {
                out.extend_from_slice(bits);
            } else {
                out.extend((0..=u8::MAX).filter(|&pos| dense_contains(bits, pos)));
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};

    use super::*;
    use crate::ErrorKind;
    use crate::mumbling::fixtures::{self, full_bitmap, header};

    fn bitmap_of(positions: impl IntoIterator<Item = u32>) -> MutableMumblingBitmap {
        let mut bitmap = MutableMumblingBitmap::new();
        for pos in positions {
            bitmap.set(pos).unwrap();
        }
        bitmap
    }

    fn read_back(bytes: &[u8]) -> Vec<u32> {
        MumblingBitmap::try_new(bytes).unwrap().iter().collect()
    }

    #[test]
    fn test_empty() {
        assert_eq!(MutableMumblingBitmap::new().serialize(), [
            0x01, 0, 0, 0, 0, 0
        ]);
    }

    #[test]
    fn test_java_fixtures() {
        for (bytes, positions) in fixtures::bitmaps() {
            assert_eq!(bitmap_of(positions.iter().copied()).serialize(), bytes);
            assert_eq!(
                bitmap_of(positions.iter().rev().copied()).serialize(),
                bytes
            );

            let mut merged = MutableMumblingBitmap::new();
            merged.merge(&MumblingBitmap::try_new(&bytes).unwrap());
            assert_eq!(merged.serialize(), bytes);
        }
    }

    #[test]
    fn test_set() {
        let mut bitmap = MutableMumblingBitmap::new();
        assert!(bitmap.set(7).unwrap());
        assert!(!bitmap.set(7).unwrap());
        assert!(bitmap.set(MAX_CARDINALITY as u32 - 1).unwrap());
        assert_eq!(bitmap.cardinality(), 2);
        assert_eq!(read_back(&bitmap.serialize()), vec![
            7,
            MAX_CARDINALITY as u32 - 1
        ]);
    }

    #[test]
    fn test_set_out_of_range() {
        let mut bitmap = MutableMumblingBitmap::new();
        for pos in [MAX_CARDINALITY as u32, u32::MAX] {
            let err = bitmap.set(pos).unwrap_err();
            assert_eq!(
                (err.kind(), err.message()),
                (
                    ErrorKind::DataInvalid,
                    format!("Invalid Mumbling bitmap position: {pos} (must be < 2097152)").as_str()
                )
            );
        }
        assert_eq!(bitmap.serialize(), MutableMumblingBitmap::new().serialize());
    }

    #[test]
    fn test_sparse_dense_threshold() {
        let mut sparse = header(31, 1);
        sparse.extend_from_slice(&[0x00, 0x00, 0x1F]);
        sparse.extend(0..31);
        assert_eq!(bitmap_of(0..31).serialize(), sparse);

        let mut dense = header(32, 1);
        dense.extend_from_slice(&[0x00, 0x00, 0x20, 0xFF, 0xFF, 0xFF, 0xFF]);
        dense.extend([0; 28]);
        assert_eq!(bitmap_of(0..32).serialize(), dense);
    }

    #[test]
    fn test_container_boundaries() {
        let mut bytes = header(2, 2);
        bytes.extend_from_slice(&[0x00, 0x00, 0x01, 0xFF, 0x00]);
        assert_eq!(bitmap_of([255, 256]).serialize(), bytes);

        // Container 0 is empty: descriptors [0, 1] pack into one bit each.
        let mut bytes = header(1, 2);
        bytes.extend_from_slice(&[0x01, 0x00, 0x00, 0x40, 0xFF]);
        assert_eq!(bitmap_of([511]).serialize(), bytes);
    }

    #[test]
    fn test_maximum_size() {
        assert_eq!(
            bitmap_of(0..MAX_CARDINALITY as u32).serialize(),
            full_bitmap()
        );
    }

    #[test]
    fn test_round_trip() {
        let mut rng = StdRng::seed_from_u64(7);
        for _ in 0..200 {
            let count = rng.random_range(0..2_000);
            let span = rng.random_range(1..=MAX_CARDINALITY as u32);
            let mut positions: Vec<u32> = (0..count).map(|_| rng.random_range(0..span)).collect();
            let bitmap = bitmap_of(positions.iter().copied());
            positions.sort_unstable();
            positions.dedup();
            assert_eq!(bitmap.cardinality() as usize, positions.len());
            assert_eq!(read_back(&bitmap.serialize()), positions);
        }
    }

    #[test]
    fn test_merge() {
        let other = bitmap_of((0..20).chain([300, 70_000])).serialize();
        let mut bitmap = bitmap_of((10..30).chain([301]));
        bitmap.merge(&MumblingBitmap::try_new(&other).unwrap());
        assert_eq!(bitmap.cardinality(), 33);
        assert_eq!(
            bitmap.serialize(),
            bitmap_of((0..30).chain([300, 301, 70_000])).serialize()
        );

        // A dense container merged into a sparse one.
        let other = bitmap_of(100..140).serialize();
        let mut bitmap = bitmap_of([0, 120]);
        bitmap.merge(&MumblingBitmap::try_new(&other).unwrap());
        assert_eq!(
            bitmap.serialize(),
            bitmap_of(std::iter::once(0).chain(100..140)).serialize()
        );
    }

    #[test]
    fn test_merge_ignores_trailing_empty_containers() {
        // Containers 1 and 2 are empty.
        let mut other = header(1, 3);
        other.extend_from_slice(&[0x08, 0x00, 0x00, 0x01, 0x00, 0x00, 0x05]);
        let mut bitmap = MutableMumblingBitmap::new();
        bitmap.merge(&MumblingBitmap::try_new(&other).unwrap());
        assert_eq!(bitmap.serialize(), bitmap_of([5]).serialize());
    }
}
