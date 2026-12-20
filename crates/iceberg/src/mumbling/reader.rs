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

use itertools::Either;

use super::{
    CONTAINER_BITS, DENSE_CONTAINER_SIZE, HEADER_SIZE, MAX_CARDINALITY, MAX_CONTAINER_COUNT,
    VERSION, pfor,
};
use crate::error::invalid_data;
use crate::{Error, ErrorKind, Result};

/// A read-only view of a serialized Mumbling bitmap.
#[derive(Debug)]
pub(crate) struct MumblingBitmap<'a> {
    cardinality: u32,
    /// Container `i` is `containers[offsets[i]..offsets[i + 1]]`: a sparse
    /// container of 0-31 sorted positions, or a 32-byte dense bit set.
    offsets: Vec<u32>,
    containers: &'a [u8],
}

impl<'a> MumblingBitmap<'a> {
    /// Reads a bitmap from `bytes`, which must hold exactly one bitmap.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::FeatureUnsupported`] for a format version other
    /// than 1, and [`ErrorKind::DataInvalid`] if `bytes` is truncated, has
    /// trailing bytes, or breaks a rule of the spec: header limits, PFOR
    /// encoding, descriptor types, sorted sparse containers, at least 32
    /// positions in a dense container, or a header cardinality that is not
    /// the number of stored positions.
    pub(crate) fn try_new(bytes: &'a [u8]) -> Result<Self> {
        let header = bytes.first_chunk::<HEADER_SIZE>().ok_or_else(|| {
            invalid_data!(
                "Truncated Mumbling bitmap header: {} bytes available, {HEADER_SIZE} required",
                bytes.len()
            )
        })?;
        if header[0] != VERSION {
            return Err(Error::new(
                ErrorKind::FeatureUnsupported,
                format!("Unsupported Mumbling bitmap version: {}", header[0]),
            ));
        }
        let cardinality = u32::from_le_bytes([header[1], header[2], header[3], 0]);
        let container_count = usize::from(u16::from_le_bytes([header[4], header[5]]));
        if container_count > MAX_CONTAINER_COUNT {
            return Err(invalid_data!(
                "Invalid Mumbling bitmap container count: {container_count} (must be <= {MAX_CONTAINER_COUNT})"
            ));
        }
        if cardinality as usize > MAX_CARDINALITY {
            return Err(invalid_data!(
                "Invalid Mumbling bitmap cardinality: {cardinality} (must be <= {MAX_CARDINALITY})"
            ));
        }

        let mut descriptors = vec![0; container_count];
        let descriptors_size = pfor::decode(&bytes[HEADER_SIZE..], &mut descriptors)?;

        let mut offsets = Vec::with_capacity(container_count + 1);
        let mut end = 0;
        offsets.push(end);
        for (index, &descriptor) in descriptors.iter().enumerate() {
            // The 3 most significant bits are the type: 000 is sparse with the
            // length in the other bits, 001 is dense and its other bits are
            // ignored.
            end += match descriptor >> 5 {
                0 => u32::from(descriptor),
                1 => DENSE_CONTAINER_SIZE as u32,
                _ => {
                    return Err(invalid_data!(
                        "Invalid Mumbling bitmap descriptor for container {index}: {descriptor:#04x} (not sparse or dense)"
                    ));
                }
            };
            offsets.push(end);
        }

        let containers = &bytes[HEADER_SIZE + descriptors_size..];
        let required = end as usize;
        if containers.len() < required {
            return Err(invalid_data!(
                "Truncated Mumbling bitmap containers: {} bytes available, {required} required",
                containers.len()
            ));
        }
        if containers.len() > required {
            return Err(invalid_data!(
                "Invalid Mumbling bitmap: {} unexpected trailing bytes",
                containers.len() - required
            ));
        }

        let bitmap = Self {
            cardinality,
            offsets,
            containers,
        };
        bitmap.check_containers()?;
        Ok(bitmap)
    }

    fn check_containers(&self) -> Result<()> {
        let mut stored = 0;
        for index in 0..self.container_count() {
            let container = self.container(index);
            if container.len() == DENSE_CONTAINER_SIZE {
                let positions: u32 = container.iter().map(|byte| byte.count_ones()).sum();
                if positions < DENSE_CONTAINER_SIZE as u32 {
                    return Err(invalid_data!(
                        "Invalid Mumbling bitmap container {index}: dense with {positions} positions (must be >= {DENSE_CONTAINER_SIZE})"
                    ));
                }
                stored += positions;
            } else {
                if !container.is_sorted_by(|a, b| a < b) {
                    return Err(invalid_data!(
                        "Invalid Mumbling bitmap container {index}: sparse positions are not strictly ascending"
                    ));
                }
                stored += container.len() as u32;
            }
        }
        if stored != self.cardinality {
            return Err(invalid_data!(
                "Invalid Mumbling bitmap cardinality: header has {}, containers have {stored}",
                self.cardinality
            ));
        }
        Ok(())
    }

    /// Returns the number of set positions.
    pub(crate) fn cardinality(&self) -> u32 {
        self.cardinality
    }

    /// Returns true if `pos` is set.
    pub(crate) fn contains(&self, pos: u32) -> bool {
        let index = pos as usize / CONTAINER_BITS;
        if index >= self.container_count() {
            return false;
        }
        let container = self.container(index);
        let pos_in_container = (pos as usize % CONTAINER_BITS) as u8;
        if container.len() == DENSE_CONTAINER_SIZE {
            dense_contains(container, pos_in_container)
        } else {
            container.binary_search(&pos_in_container).is_ok()
        }
    }

    /// Returns the set positions in ascending order.
    pub(crate) fn iter(&self) -> impl Iterator<Item = u32> + '_ {
        (0..self.container_count()).flat_map(move |index| {
            let base = (index * CONTAINER_BITS) as u32;
            let container = self.container(index);
            if container.len() == DENSE_CONTAINER_SIZE {
                Either::Left(
                    (0..=u8::MAX)
                        .filter(|&pos| dense_contains(container, pos))
                        .map(move |pos| base + u32::from(pos)),
                )
            } else {
                Either::Right(container.iter().map(move |&pos| base + u32::from(pos)))
            }
        })
    }

    /// Returns each container's index and bytes.
    pub(super) fn containers(&self) -> impl Iterator<Item = (usize, &'a [u8])> + '_ {
        (0..self.container_count()).map(|index| (index, self.container(index)))
    }

    fn container_count(&self) -> usize {
        self.offsets.len() - 1
    }

    fn container(&self, index: usize) -> &'a [u8] {
        &self.containers[self.offsets[index] as usize..self.offsets[index + 1] as usize]
    }
}

/// Bit 0 of a dense container is the most significant bit of its first byte.
pub(super) fn dense_contains(container: &[u8], pos_in_container: u8) -> bool {
    container[usize::from(pos_in_container / 8)] & (0x80 >> (pos_in_container % 8)) != 0
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mumbling::fixtures::{self, full_bitmap, header, parse_hex};

    fn positions(bytes: &[u8]) -> Vec<u32> {
        MumblingBitmap::try_new(bytes).unwrap().iter().collect()
    }

    fn error(bytes: &[u8]) -> (ErrorKind, String) {
        let err = MumblingBitmap::try_new(bytes).unwrap_err();
        (err.kind(), err.message().to_string())
    }

    /// A bitmap of one dense container, whose descriptor is `descriptor`.
    fn dense_bitmap(descriptor: u8, container: [u8; 32]) -> Vec<u8> {
        let cardinality = container.iter().map(|b| b.count_ones()).sum();
        let mut bytes = header(cardinality, 1);
        bytes.extend_from_slice(&[0x00, 0x00, descriptor]);
        bytes.extend_from_slice(&container);
        bytes
    }

    #[test]
    fn test_java_fixtures() {
        for (bytes, expected) in fixtures::bitmaps() {
            let bitmap = MumblingBitmap::try_new(&bytes).unwrap();
            assert_eq!(bitmap.iter().collect::<Vec<_>>(), expected);
            assert_eq!(bitmap.cardinality() as usize, expected.len());
            let last = *expected.last().unwrap();
            for pos in 0..=last + CONTAINER_BITS as u32 {
                assert_eq!(bitmap.contains(pos), expected.contains(&pos), "pos {pos}");
            }
        }
    }

    #[test]
    fn test_empty_bitmap() {
        let bitmap = MumblingBitmap::try_new(&[0x01, 0, 0, 0, 0, 0]).unwrap();
        assert_eq!(bitmap.cardinality(), 0);
        assert_eq!(bitmap.iter().next(), None);
        assert!(!bitmap.contains(0));
        assert!(!bitmap.contains(u32::MAX));
    }

    #[test]
    fn test_empty_containers() {
        // Containers 0, 1 and 3 are empty, container 2 holds 516 and 767.
        let mut bytes = header(2, 4);
        bytes.extend_from_slice(&[0x02, 0x00, 0x00, 0x08, 0x04, 0xFF]);
        assert_eq!(positions(&bytes), vec![516, 767]);

        // Only empty containers.
        let mut bytes = header(0, 3);
        bytes.extend_from_slice(&[0x00, 0x00, 0x00]);
        assert_eq!(positions(&bytes), Vec::<u32>::new());
    }

    #[test]
    fn test_sparse_spec_examples() {
        let mut bytes = header(3, 1);
        bytes.extend_from_slice(&[0x00, 0x00, 0x03, 0x00, 0x22, 0xFF]);
        assert_eq!(positions(&bytes), vec![0, 34, 255]);

        let mut bytes = header(31, 1);
        bytes.extend_from_slice(&[0x00, 0x00, 0x1F]);
        bytes.extend(0..31);
        assert_eq!(positions(&bytes), (0..31).collect::<Vec<_>>());
    }

    #[test]
    fn test_dense_spec_examples() {
        let mut container = [0; 32];
        container[..4].fill(0xFF);
        assert_eq!(
            positions(&dense_bitmap(0x20, container)),
            (0..32).collect::<Vec<_>>()
        );

        container[4] = 0x80;
        assert_eq!(
            positions(&dense_bitmap(0x20, container)),
            (0..=32).collect::<Vec<_>>()
        );

        let mut container = [0; 32];
        container[..2].fill(0xFF);
        container[30..].fill(0xFF);
        assert_eq!(
            positions(&dense_bitmap(0x20, container)),
            (0..16).chain(240..256).collect::<Vec<_>>()
        );

        assert_eq!(
            positions(&dense_bitmap(0x20, [0xAA; 32])),
            (0..256).step_by(2).collect::<Vec<_>>()
        );
    }

    #[test]
    fn test_dense_descriptor_ignores_low_bits() {
        for descriptor in [0x21, 0x3F] {
            assert_eq!(
                positions(&dense_bitmap(descriptor, [0xFF; 32])),
                (0..256).collect::<Vec<_>>()
            );
        }
    }

    #[test]
    fn test_contains_out_of_range() {
        let bytes = parse_hex("0103000001000000030022ff");
        let bitmap = MumblingBitmap::try_new(&bytes).unwrap();
        assert!(bitmap.contains(255));
        assert!(!bitmap.contains(256));
        assert!(!bitmap.contains(MAX_CARDINALITY as u32));
        assert!(!bitmap.contains(u32::MAX));
    }

    #[test]
    fn test_maximum_size() {
        let bytes = full_bitmap();
        let bitmap = MumblingBitmap::try_new(&bytes).unwrap();
        assert_eq!(bitmap.cardinality() as usize, MAX_CARDINALITY);
        assert!(bitmap.contains(MAX_CARDINALITY as u32 - 1));
        assert!(bitmap.iter().eq(0..MAX_CARDINALITY as u32));
    }

    #[test]
    fn test_largest_position_alone() {
        // 8,191 empty containers, then container 8,191 holds position 255.
        let mut bytes = header(1, MAX_CONTAINER_COUNT as u16);
        for _ in 0..MAX_CONTAINER_COUNT / 256 - 1 {
            bytes.extend_from_slice(&[0x00, 0x00, 0x00]);
        }
        // Last chunk: b1 = 0, b2 = 1, one exception at offset 255.
        bytes.extend_from_slice(&[0x10, 0x01, 0x00, 0xFF, 0x80, 0xFF]);
        assert_eq!(positions(&bytes), vec![MAX_CARDINALITY as u32 - 1]);
    }

    #[test]
    fn test_invalid_header() {
        let unsupported = |version: u8| {
            (
                ErrorKind::FeatureUnsupported,
                format!("Unsupported Mumbling bitmap version: {version}"),
            )
        };
        let invalid = |message: &str| (ErrorKind::DataInvalid, message.to_string());
        assert_eq!(
            error(&[]),
            invalid("Truncated Mumbling bitmap header: 0 bytes available, 6 required")
        );
        assert_eq!(
            error(&[0x01, 0, 0, 0, 0]),
            invalid("Truncated Mumbling bitmap header: 5 bytes available, 6 required")
        );
        assert_eq!(error(&[0x00, 0, 0, 0, 0, 0]), unsupported(0));
        assert_eq!(error(&[0x02, 0, 0, 0, 0, 0]), unsupported(2));
        assert_eq!(
            error(&header(MAX_CARDINALITY as u32 + 1, 0)),
            invalid("Invalid Mumbling bitmap cardinality: 2097153 (must be <= 2097152)")
        );
        assert_eq!(
            error(&header(0, MAX_CONTAINER_COUNT as u16 + 1)),
            invalid("Invalid Mumbling bitmap container count: 8193 (must be <= 8192)")
        );
        assert_eq!(
            error(&header(0, u16::MAX)),
            invalid("Invalid Mumbling bitmap container count: 65535 (must be <= 8192)")
        );
    }

    #[test]
    fn test_invalid_descriptors() {
        for descriptor in [0x40, 0x5F, 0x80, 0xE0, 0xFF] {
            let mut bytes = header(0, 2);
            bytes.extend_from_slice(&[0x08, 0x00, 0x00, 0x00, descriptor]);
            assert_eq!(
                error(&bytes),
                (
                    ErrorKind::DataInvalid,
                    format!(
                        "Invalid Mumbling bitmap descriptor for container 1: {descriptor:#04x} (not sparse or dense)"
                    )
                )
            );
        }

        let mut bytes = header(0, 1);
        bytes.extend_from_slice(&[0x08, 0x00]);
        assert_eq!(
            error(&bytes),
            (
                ErrorKind::DataInvalid,
                "Truncated PFOR chunk header: 2 bytes available, 3 required".to_string()
            )
        );
    }

    #[test]
    fn test_invalid_container_sizes() {
        let valid = parse_hex("0103000001000000030022ff");
        assert_eq!(
            error(&valid[..valid.len() - 1]),
            (
                ErrorKind::DataInvalid,
                "Truncated Mumbling bitmap containers: 2 bytes available, 3 required".to_string()
            )
        );

        let mut trailing = valid.clone();
        trailing.push(0x00);
        assert_eq!(
            error(&trailing),
            (
                ErrorKind::DataInvalid,
                "Invalid Mumbling bitmap: 1 unexpected trailing bytes".to_string()
            )
        );
    }

    #[test]
    fn test_invalid_container_contents() {
        let invalid = |message: &str| (ErrorKind::DataInvalid, message.to_string());

        let mut unsorted = header(3, 1);
        unsorted.extend_from_slice(&[0x00, 0x00, 0x03, 0x00, 0xFF, 0x22]);
        assert_eq!(
            error(&unsorted),
            invalid(
                "Invalid Mumbling bitmap container 0: sparse positions are not strictly ascending"
            )
        );

        let mut duplicate = header(2, 1);
        duplicate.extend_from_slice(&[0x00, 0x00, 0x02, 0x22, 0x22]);
        assert_eq!(
            error(&duplicate),
            invalid(
                "Invalid Mumbling bitmap container 0: sparse positions are not strictly ascending"
            )
        );

        let mut container = [0; 32];
        container[..4].fill(0xFF);
        container[0] = 0xFE;
        assert_eq!(
            error(&dense_bitmap(0x20, container)),
            invalid("Invalid Mumbling bitmap container 0: dense with 31 positions (must be >= 32)")
        );

        let mut wrong_cardinality = parse_hex("0103000001000000030022ff");
        wrong_cardinality[1] = 4;
        assert_eq!(
            error(&wrong_cardinality),
            invalid("Invalid Mumbling bitmap cardinality: header has 4, containers have 3")
        );
    }
}
