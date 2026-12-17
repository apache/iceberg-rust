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

//! Splitting an Avro object container file by its data blocks, so the parts can
//! be decoded in parallel. Each block is compressed on its own and ends with the
//! file's sync marker, so the header followed by any run of blocks is itself a
//! valid Avro file.

use std::ops::Range;

use apache_avro::Schema as AvroSchema;
use apache_avro::reader::datum::GenericDatumReader;

use super::named_types::read_metadata;

const SYNC_LEN: usize = 16;

/// A part of a split Avro file: the end of its header, and the range of a run of
/// its blocks.
pub(crate) struct Part {
    pub(crate) header: usize,
    pub(crate) blocks: Range<usize>,
    /// The number of objects in the part's blocks.
    pub(crate) objects: u64,
}

/// `bs` as up to `parts` Avro files, in order, each its header and a run of its blocks.
/// Every part but the last holds at least an equal share of the blocks' bytes. `None` if
/// `bs` is not laid out as an Avro file, or would split into fewer than two parts.
pub(crate) fn split(bs: &[u8], parts: usize) -> Option<Vec<Part>> {
    let (header, blocks) = layout(bs)?;
    if blocks.len() < 2 || parts < 2 {
        return None;
    }
    let per_part = (bs.len() - header).div_ceil(parts);
    let mut out = Vec::with_capacity(parts.min(blocks.len()));
    let (mut start, mut objects) = (header, 0u64);
    for (i, block) in blocks.iter().enumerate() {
        objects = objects.checked_add(block.objects)?;
        if block.end - start >= per_part || i == blocks.len() - 1 {
            out.push(Part {
                header,
                blocks: start..block.end,
                objects,
            });
            (start, objects) = (block.end, 0);
        }
    }
    (out.len() > 1).then_some(out)
}

struct Block {
    end: usize,
    objects: u64,
}

/// The end of the header of the Avro file `bs` (after its sync marker), and its
/// data blocks; `None` if `bs` is not laid out as one.
fn layout(bs: &[u8]) -> Option<(usize, Vec<Block>)> {
    let (_, rest) = read_metadata(bs).ok()?;
    let mut at = bs.len() - rest.len();
    let sync = bs.get(at..at.checked_add(SYNC_LEN)?)?;
    at += SYNC_LEN;
    let header = at;
    let long_schema = AvroSchema::Long;
    let reader = GenericDatumReader::builder(&long_schema).build().ok()?;
    let mut blocks = Vec::new();
    while at < bs.len() {
        // apache-avro stops reading at an empty block, so a file with one isn't split.
        let objects = u64::try_from(long(&reader, bs, &mut at)?)
            .ok()
            .filter(|&n| n > 0)?;
        let size = usize::try_from(long(&reader, bs, &mut at)?).ok()?;
        at = at.checked_add(size)?;
        if bs.get(at..at.checked_add(SYNC_LEN)?)? != sync {
            return None;
        }
        at += SYNC_LEN;
        blocks.push(Block { end: at, objects });
    }
    Some((header, blocks))
}

/// The Avro `long` at `at`, advancing past it.
fn long(reader: &GenericDatumReader, bs: &[u8], at: &mut usize) -> Option<i64> {
    let mut rest = bs.get(*at..)?;
    let before = rest.len();
    let n = reader.read_deser::<i64>(&mut rest).ok()?;
    *at += before - rest.len();
    Some(n)
}

#[cfg(test)]
mod tests {
    use apache_avro::types::Value;
    use apache_avro::{Codec, Reader, Schema, Writer};

    use super::{SYNC_LEN, layout, split};

    fn file(rows: i64, codec: Codec) -> Vec<u8> {
        let schema = Schema::parse_str(
            r#"{"type": "record", "name": "r", "fields": [{"name": "n", "type": "long"}]}"#,
        )
        .unwrap();
        let mut writer = Writer::builder()
            .schema(&schema)
            .writer(Vec::new())
            .codec(codec)
            .block_size(64)
            .build()
            .unwrap();
        writer.add_user_metadata("k".to_string(), b"v").unwrap();
        for n in 0..rows {
            writer
                .append_value(Value::Record(vec![("n".into(), Value::Long(n))]))
                .unwrap();
        }
        writer.into_inner().unwrap()
    }

    fn rows(bs: &[u8]) -> Vec<i64> {
        Reader::new(bs)
            .unwrap()
            .map(|v| match v.unwrap() {
                Value::Record(fields) => match fields[0].1 {
                    Value::Long(n) => n,
                    _ => panic!("not a long"),
                },
                _ => panic!("not a record"),
            })
            .collect()
    }

    #[test]
    fn test_split_parts_read_back_every_row_in_order() {
        for codec in [Codec::Null, Codec::Deflate(Default::default())] {
            let bs = file(2000, codec);
            for parts in [2, 3, 7, 64] {
                let split = split(&bs, parts).unwrap();
                assert!(split.len() > 1 && split.len() <= parts, "{parts} parts");
                let mut all = Vec::new();
                for part in &split {
                    let part_rows = rows(&[&bs[..part.header], &bs[part.blocks.clone()]].concat());
                    assert_eq!(part_rows.len() as u64, part.objects);
                    all.extend(part_rows);
                }
                assert_eq!(all, (0..2000).collect::<Vec<_>>());
            }
        }
    }

    fn zigzag(n: i64) -> Vec<u8> {
        let mut v = ((n << 1) ^ (n >> 63)) as u64;
        let mut out = Vec::new();
        while v >= 0x80 {
            out.push(v as u8 | 0x80);
            v >>= 7;
        }
        out.push(v as u8);
        out
    }

    /// `bs`'s header followed by `blocks`, each its object count, its data and the sync
    /// marker.
    fn with_blocks(bs: &[u8], blocks: &[(i64, Vec<u8>)]) -> Vec<u8> {
        let (header, _) = layout(bs).unwrap();
        let mut out = bs[..header].to_vec();
        for (objects, data) in blocks {
            out.extend(zigzag(*objects));
            out.extend(zigzag(data.len() as i64));
            out.extend(data);
            out.extend_from_slice(&bs[header - SYNC_LEN..header]);
        }
        out
    }

    #[test]
    fn test_split_refuses_files_not_worth_or_not_safe_to_split() {
        let bs = file(2000, Codec::Null);
        assert!(split(&bs, 1).is_none());
        assert!(split(&file(1, Codec::Null), 4).is_none());
        assert!(split(b"not avro", 4).is_none());
        // Truncated mid-block, or a block whose sync marker is wrong.
        assert!(split(&bs[..bs.len() - 1], 4).is_none());
        let mut bad_sync = bs.clone();
        let last = bad_sync.len() - 1;
        bad_sync[last] ^= 1;
        assert!(split(&bad_sync, 4).is_none());
        // Object counts in one part that add up past `u64::MAX`.
        let mut blocks = vec![(i64::MAX, vec![]); 3];
        blocks.extend(vec![(1, vec![0; 1000]); 2]);
        assert!(split(&with_blocks(&bs, &blocks), 2).is_none());
        // An empty block, at which apache-avro stops reading.
        let empty = with_blocks(&bs, &[(1, zigzag(0)), (0, vec![]), (1, zigzag(1))]);
        assert_eq!(rows(&empty), [0]);
        assert!(split(&empty, 2).is_none());
        // The last block holds most of the bytes, so every block lands in one part.
        let skewed = with_blocks(&bs, &[(1, zigzag(0)), (1, vec![0; 1000])]);
        assert!(split(&skewed, 2).is_none());
        // Zero parts, which would divide by zero.
        assert!(split(&bs, 0).is_none());
    }
}
