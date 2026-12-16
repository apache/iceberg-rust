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

const MAGIC: &[u8] = b"Obj\x01";
const SYNC_LEN: usize = 16;

/// A part of a split Avro file: its header and a run of its blocks.
pub(crate) struct Part {
    pub(crate) bytes: Vec<u8>,
    /// The number of objects in the part's blocks.
    pub(crate) objects: u64,
}

/// `bs` as up to `parts` Avro files of about equal size, in order. `None` if `bs`
/// is not laid out as an Avro file, or would split into fewer than two parts.
pub(crate) fn split(bs: &[u8], parts: usize) -> Option<Vec<Part>> {
    let (header, blocks) = layout(bs)?;
    if blocks.len() < 2 || parts < 2 {
        return None;
    }
    let per_part = (bs.len() - header).div_ceil(parts);
    let mut out = Vec::with_capacity(parts);
    let (mut start, mut objects) = (header, 0);
    for (i, block) in blocks.iter().enumerate() {
        objects += block.objects;
        if block.end - start >= per_part || i == blocks.len() - 1 {
            out.push(Part {
                bytes: [&bs[..header], &bs[start..block.end]].concat(),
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
    let mut at = MAGIC.len();
    if !bs.starts_with(MAGIC) {
        return None;
    }
    // The metadata: a `map<bytes>` in blocks of entries, ending with an empty one.
    loop {
        let count = long(bs, &mut at)?;
        if count == 0 {
            break;
        }
        // A negative count is followed by the block's size in bytes.
        if count < 0 {
            long(bs, &mut at)?;
        }
        for _ in 0..count.unsigned_abs() {
            for _ in 0..2 {
                let len = usize::try_from(long(bs, &mut at)?).ok()?;
                at = at.checked_add(len)?;
            }
        }
    }
    let sync = bs.get(at..at.checked_add(SYNC_LEN)?)?;
    at += SYNC_LEN;
    let header = at;
    let mut blocks = Vec::new();
    while at < bs.len() {
        let objects = u64::try_from(long(bs, &mut at)?).ok()?;
        let size = usize::try_from(long(bs, &mut at)?).ok()?;
        at = at.checked_add(size)?;
        if bs.get(at..at.checked_add(SYNC_LEN)?)? != sync {
            return None;
        }
        at += SYNC_LEN;
        blocks.push(Block { end: at, objects });
    }
    Some((header, blocks))
}

/// The zig-zag varint `long` at `at`, advancing past it.
fn long(bs: &[u8], at: &mut usize) -> Option<i64> {
    let mut v = 0u64;
    for shift in (0..64).step_by(7) {
        let byte = *bs.get(*at)?;
        *at += 1;
        v |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Some((v >> 1) as i64 ^ -((v & 1) as i64));
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use apache_avro::types::Value;
    use apache_avro::{Codec, Reader, Schema, Writer};

    use super::split;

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
    fn parts_read_back_every_row_in_order() {
        for codec in [Codec::Null, Codec::Deflate(Default::default())] {
            let bs = file(2000, codec);
            for parts in [2, 3, 7, 64] {
                let split = split(&bs, parts).unwrap();
                assert!(split.len() > 1 && split.len() <= parts, "{parts} parts");
                let mut all = Vec::new();
                for part in &split {
                    let part_rows = rows(&part.bytes);
                    assert_eq!(part_rows.len() as u64, part.objects);
                    all.extend(part_rows);
                }
                assert_eq!(all, (0..2000).collect::<Vec<_>>());
            }
        }
    }

    #[test]
    fn files_not_worth_or_not_safe_to_split_are_refused() {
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
    }
}
