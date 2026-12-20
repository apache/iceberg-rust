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

//! PFOR encoding for unsigned bytes, Appendix A of the Mumbling bitmap spec.
//!
//! Values are split into chunks of 256 (the last chunk holds the rest). Each
//! chunk is a 3-byte header (`b1 | b2 << 4`, exception count `e`, base `m`),
//! the low `b1` bits of every value minus `m`, `e` exception offsets, and the
//! high `b2` bits of each exception. Bit-packed arrays are most significant
//! bit first and padded with zeros to a byte.

use crate::Result;
use crate::error::invalid_data;

const CHUNK_SIZE: usize = 256;
const CHUNK_HEADER_SIZE: usize = 3;

fn bytes_for_bits(bits: usize) -> usize {
    bits.div_ceil(8)
}

/// Returns the `index`-th `width`-bit value of `packed`. `packed` must hold at
/// least `bytes_for_bits((index + 1) * width)` bytes.
fn unpack_value(packed: &[u8], index: usize, width: u8) -> u8 {
    if width == 0 {
        return 0;
    }
    let bit_pos = index * usize::from(width);
    let byte_pos = bit_pos / 8;
    let high = u16::from(packed[byte_pos]) << 8;
    let low = packed.get(byte_pos + 1).copied().map_or(0, u16::from);
    let shift = 16 - (bit_pos % 8) as u16 - u16::from(width);
    (((high | low) >> shift) & ((1 << width) - 1)) as u8
}

/// Decodes `out.len()` values from the start of `data`.
///
/// Returns the number of bytes read; `data` may continue past them.
///
/// # Errors
///
/// Returns [`crate::ErrorKind::DataInvalid`] if a chunk is truncated, has a
/// bit width or exception count that the spec does not allow, has an
/// exception offset outside the chunk, or decodes to a value above 255.
pub(crate) fn decode(data: &[u8], out: &mut [u8]) -> Result<usize> {
    let mut bytes_read = 0;
    for chunk in out.chunks_mut(CHUNK_SIZE) {
        bytes_read += decode_chunk(&data[bytes_read..], chunk)?;
    }
    Ok(bytes_read)
}

fn decode_chunk(data: &[u8], out: &mut [u8]) -> Result<usize> {
    let count = out.len();
    let &[widths, exception_count, base] =
        data.first_chunk::<CHUNK_HEADER_SIZE>().ok_or_else(|| {
            invalid_data!(
                "Truncated PFOR chunk header: {} bytes available, {CHUNK_HEADER_SIZE} required",
                data.len()
            )
        })?;
    let b1 = widths & 0x0F;
    let b2 = widths >> 4;
    let exception_count = usize::from(exception_count);

    if b1 > 8 {
        return Err(invalid_data!(
            "Invalid PFOR primary bit width: {b1} (must be <= 8)"
        ));
    }
    if b2 > 8 - b1 {
        return Err(invalid_data!(
            "Invalid PFOR exception bit width: {b2} (must be <= {} when b1 is {b1})",
            8 - b1
        ));
    }
    if b1 == 8 && exception_count != 0 {
        return Err(invalid_data!(
            "Invalid PFOR chunk: {exception_count} exceptions with 8-bit primary values"
        ));
    }
    if exception_count > count {
        return Err(invalid_data!(
            "Invalid PFOR chunk: {exception_count} exceptions for {count} values"
        ));
    }

    let primary_size = bytes_for_bits(count * usize::from(b1));
    let chunk_size = CHUNK_HEADER_SIZE
        + primary_size
        + exception_count
        + bytes_for_bits(exception_count * usize::from(b2));
    let chunk = data.get(..chunk_size).ok_or_else(|| {
        invalid_data!(
            "Truncated PFOR chunk: {} bytes available, {chunk_size} required",
            data.len()
        )
    })?;
    let (primary, exceptions) = chunk[CHUNK_HEADER_SIZE..].split_at(primary_size);
    let (exception_offsets, exception_values) = exceptions.split_at(exception_count);

    for (index, value) in out.iter_mut().enumerate() {
        *value = unpack_value(primary, index, b1);
    }
    for (index, &offset) in exception_offsets.iter().enumerate() {
        let value = out.get_mut(usize::from(offset)).ok_or_else(|| {
            invalid_data!("Invalid PFOR exception offset: {offset} (chunk has {count} values)")
        })?;
        // b1 < 8 when there are exceptions, and b1 + b2 <= 8, so this fits.
        *value |= unpack_value(exception_values, index, b2) << b1;
    }
    for (index, value) in out.iter_mut().enumerate() {
        *value = value.checked_add(base).ok_or_else(|| {
            invalid_data!(
                "Invalid PFOR value at index {index}: {} exceeds 255",
                u16::from(*value) + u16::from(base)
            )
        })?;
    }

    Ok(chunk_size)
}

/// Appends `values` encoded to `out`.
///
/// Each chunk takes the primary bit width with the smallest encoded size,
/// the larger width on ties, and stores the original values when that width
/// is 8. These are the Java encoder's choices, so the bytes match it.
pub(crate) fn encode(values: &[u8], out: &mut Vec<u8>) {
    for chunk in values.chunks(CHUNK_SIZE) {
        encode_chunk(chunk, out);
    }
}

fn encode_chunk(values: &[u8], out: &mut Vec<u8>) {
    let count = values.len();
    let base = values.iter().copied().min().unwrap_or(0);
    let normalized = || values.iter().map(move |value| value - base);
    let max_width = (u8::BITS
        - normalized()
            .fold(0, |bits, value| bits | value)
            .leading_zeros()) as u8;
    let exceptions_for = |width: u8| {
        normalized()
            .filter(|&value| u16::from(value) >> width != 0)
            .count()
    };

    let (mut b1, mut best_size) = (0, usize::MAX);
    for width in 0..=max_width {
        let exception_count = exceptions_for(width);
        let size = bytes_for_bits(count * usize::from(width))
            + exception_count
            + bytes_for_bits(exception_count * usize::from(max_width - width));
        if size <= best_size {
            (b1, best_size) = (width, size);
        }
    }

    if b1 == 8 {
        out.extend_from_slice(&[0x08, 0x00, 0x00]);
        out.extend_from_slice(values);
        return;
    }

    let b2 = max_width - b1;
    // The minimum normalizes to 0, so at most 255 values are exceptions.
    let exception_count = exceptions_for(b1) as u8;
    out.extend_from_slice(&[(b2 << 4) | b1, exception_count, base]);
    pack(normalized(), b1, out);
    let exceptions = || {
        normalized()
            .enumerate()
            .filter(move |&(_, value)| value >> b1 != 0)
    };
    out.extend(exceptions().map(|(offset, _)| offset as u8));
    let exception_values: Vec<u8> = exceptions().map(|(_, value)| value >> b1).collect();
    pack(exception_values.into_iter(), b2, out);
}

/// Appends the low `width` bits of each value, most significant bit first,
/// padded with zeros to a byte.
fn pack(values: impl ExactSizeIterator<Item = u8>, width: u8, out: &mut Vec<u8>) {
    if width == 0 {
        return;
    }
    let start = out.len();
    out.resize(start + bytes_for_bits(values.len() * usize::from(width)), 0);
    let mask = (1u16 << width) - 1;
    for (index, value) in values.enumerate() {
        let bit_pos = index * usize::from(width);
        let byte_pos = start + bit_pos / 8;
        let shift = 16 - (bit_pos % 8) as u16 - u16::from(width);
        let [high, low] = ((u16::from(value) & mask) << shift).to_be_bytes();
        out[byte_pos] |= high;
        if low != 0 {
            out[byte_pos + 1] |= low;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ErrorKind;
    use crate::mumbling::fixtures;

    fn decode_all(data: &[u8], count: usize) -> Result<(Vec<u8>, usize)> {
        let mut out = vec![0; count];
        let bytes_read = decode(data, &mut out)?;
        Ok((out, bytes_read))
    }

    #[test]
    fn test_decode_spec_examples() {
        let examples: [(&[u8], Vec<u8>); 5] = [
            (&[0x00, 0x00, 0x00], vec![0; 256]),
            (&[0x00, 0x00, 0x05], vec![5; 51]),
            (&[0x80, 0x02, 0x00, 0x04, 0x07, 0xFF, 0xFE], vec![
                0, 0, 0, 0, 0xFF, 0, 0, 0xFE,
            ]),
            (&[0x02, 0x00, 0x06, 0x18], vec![6, 7, 8]),
            (&[0x32, 0x01, 0x06, 0x09, 0x01, 0xE0], vec![6, 34, 8, 7]),
        ];
        for (encoded, values) in examples {
            assert_eq!(
                decode_all(encoded, values.len()).unwrap(),
                (values, encoded.len())
            );
        }
    }

    #[test]
    fn test_decode_java_fixtures() {
        for (values, encoded) in fixtures::pfor() {
            assert_eq!(
                decode_all(&encoded, values.len()).unwrap(),
                (values, encoded.len()),
                "encoded: {encoded:02x?}"
            );
        }
    }

    #[test]
    fn test_decode_stops_at_last_chunk() {
        assert_eq!(
            decode_all(&[0x02, 0x00, 0x06, 0x18, 0xAB], 3).unwrap(),
            (vec![6, 7, 8], 4)
        );
        assert_eq!(decode_all(&[], 0).unwrap(), (vec![], 0));
    }

    #[test]
    fn test_decode_ignores_padding_bits() {
        assert_eq!(
            decode_all(&[0x02, 0x00, 0x06, 0x1B], 3).unwrap(),
            (vec![6, 7, 8], 4)
        );
    }

    #[test]
    fn test_decode_malformed() {
        let cases: [(&[u8], usize, &str); 12] = [
            (
                &[],
                1,
                "Truncated PFOR chunk header: 0 bytes available, 3 required",
            ),
            (
                &[0x00, 0x00],
                1,
                "Truncated PFOR chunk header: 2 bytes available, 3 required",
            ),
            (
                &[0x09, 0x00, 0x00],
                1,
                "Invalid PFOR primary bit width: 9 (must be <= 8)",
            ),
            (
                &[0x72, 0x00, 0x00],
                1,
                "Invalid PFOR exception bit width: 7 (must be <= 6 when b1 is 2)",
            ),
            (
                &[0x18, 0x00, 0x00],
                1,
                "Invalid PFOR exception bit width: 1 (must be <= 0 when b1 is 8)",
            ),
            (
                &[0x08, 0x01, 0x00, 0x00, 0x00],
                1,
                "Invalid PFOR chunk: 1 exceptions with 8-bit primary values",
            ),
            (
                &[0x80, 0x05, 0x00, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0],
                4,
                "Invalid PFOR chunk: 5 exceptions for 4 values",
            ),
            (
                &[0x02, 0x00, 0x00],
                3,
                "Truncated PFOR chunk: 3 bytes available, 4 required",
            ),
            (
                &[0x80, 0x01, 0x00, 0x00],
                4,
                "Truncated PFOR chunk: 4 bytes available, 5 required",
            ),
            (
                &[0x80, 0x01, 0x00, 0x04, 0x01],
                4,
                "Invalid PFOR exception offset: 4 (chunk has 4 values)",
            ),
            (
                &[0x08, 0x00, 0x01, 0xFF],
                1,
                "Invalid PFOR value at index 0: 256 exceeds 255",
            ),
            // The second chunk of 257 values is missing.
            (
                &[0x00, 0x00, 0x00],
                257,
                "Truncated PFOR chunk header: 0 bytes available, 3 required",
            ),
        ];
        for (encoded, count, message) in cases {
            let err = decode_all(encoded, count).unwrap_err();
            assert_eq!(
                (err.kind(), err.message()),
                (ErrorKind::DataInvalid, message),
                "encoded: {encoded:02x?}"
            );
        }
    }

    #[test]
    fn test_decode_exception_overflows_after_base() {
        // b1 = 0, b2 = 8, one exception of 0xFF at offset 1, base 1.
        let err = decode_all(&[0x80, 0x01, 0x01, 0x01, 0xFF], 2).unwrap_err();
        assert_eq!(
            (err.kind(), err.message()),
            (
                ErrorKind::DataInvalid,
                "Invalid PFOR value at index 1: 256 exceeds 255"
            )
        );
    }

    fn encode_all(values: &[u8]) -> Vec<u8> {
        let mut out = vec![];
        encode(values, &mut out);
        out
    }

    #[test]
    fn test_encode_spec_examples() {
        let examples: [(Vec<u8>, &[u8]); 4] = [
            (vec![0; 256], &[0x00, 0x00, 0x00]),
            (vec![5; 51], &[0x00, 0x00, 0x05]),
            (vec![0, 0, 0, 0, 0xFF, 0, 0, 0xFE], &[
                0x80, 0x02, 0x00, 0x04, 0x07, 0xFF, 0xFE,
            ]),
            (vec![6, 7, 8], &[0x02, 0x00, 0x06, 0x18]),
        ];
        for (values, encoded) in examples {
            assert_eq!(encode_all(&values), encoded);
        }
    }

    #[test]
    fn test_encode_ties_take_larger_width() {
        // The spec's example 5 encodes these with b1 = 2 and one exception.
        // b1 = 5 has the same size, and Java takes the larger width.
        assert_eq!(encode_all(&[6, 34, 8, 7]), [
            0x05, 0x00, 0x06, 0x07, 0x04, 0x10
        ]);
    }

    #[test]
    fn test_encode_java_fixtures() {
        for (values, encoded) in fixtures::pfor() {
            assert_eq!(encode_all(&values), encoded, "values: {values:?}");
        }
    }

    #[test]
    fn test_encode_every_primary_width() {
        for width in 0..=8u8 {
            let values: Vec<u8> = (0..300u16).map(|i| (i % (1 << width)) as u8).collect();
            let encoded = encode_all(&values);
            assert_eq!(encoded[0], width, "width {width}");
            assert_eq!(
                decode_all(&encoded, values.len()).unwrap(),
                (values, encoded.len())
            );
        }
    }

    #[test]
    fn test_encode_round_trip() {
        use rand::rngs::StdRng;
        use rand::{Rng, SeedableRng};

        let mut rng = StdRng::seed_from_u64(42);
        for _ in 0..500 {
            let len: usize = rng.random_range(0..1000);
            let max = rng.random_range(0..=u8::MAX);
            let outlier_every = rng.random_range(1..50);
            let values: Vec<u8> = (0..len)
                .map(|i| {
                    if i % outlier_every == 0 {
                        rng.random_range(0..=u8::MAX)
                    } else {
                        rng.random_range(0..=max)
                    }
                })
                .collect();
            let encoded = encode_all(&values);
            assert!(encoded.len() <= 3 * len.div_ceil(CHUNK_SIZE) + len);
            assert_eq!(decode_all(&encoded, len).unwrap(), (values, encoded.len()));
        }
    }
}
