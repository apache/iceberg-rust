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

use std::collections::HashMap;
use std::hint::black_box;
use std::sync::Arc;

use criterion::{BatchSize, BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use iceberg::arrow::{read_manifest_entries, read_manifest_list};
use iceberg::io::FileIO;
use iceberg::spec::{
    DataContentType, DataFileBuilder, DataFileFormat, Datum, FormatVersion, Literal, Manifest,
    ManifestFile, ManifestList, ManifestListWriter, ManifestWriter, ManifestWriterBuilder,
    NestedField, PartitionSpec, PrimitiveType, Schema, Struct, Transform, Type,
};

const ENTRY_COUNTS: [usize; 5] = [1, 10, 100, 1_000, 10_000];

fn schema() -> Schema {
    let columns = [
        (1, "id", PrimitiveType::Long),
        (2, "category", PrimitiveType::Int),
        (3, "name", PrimitiveType::String),
        (4, "city", PrimitiveType::String),
        (5, "price", PrimitiveType::Double),
        (6, "score", PrimitiveType::Float),
        (7, "day", PrimitiveType::Date),
        (8, "ts", PrimitiveType::Timestamp),
        (9, "count", PrimitiveType::Long),
        (10, "flag", PrimitiveType::Boolean),
        (11, "comment", PrimitiveType::String),
        (12, "user_id", PrimitiveType::Long),
    ];
    Schema::builder()
        .with_fields(
            columns
                .into_iter()
                .map(|(id, name, ty)| NestedField::optional(id, name, Type::Primitive(ty)).into()),
        )
        .build()
        .unwrap()
}

fn bounds(i: i64, upper: bool) -> HashMap<i32, Datum> {
    let o = upper as i64;
    HashMap::from([
        (1, Datum::long((i + o) * 1000)),
        (2, Datum::int((i % 16) as i32)),
        (3, Datum::string(format!("name-{:08}", i + o))),
        (4, Datum::string(format!("city-{:04}", i % 500 + o))),
        (5, Datum::double((i + o) as f64 * 1.5)),
        (6, Datum::float((i + o) as f32 * 0.5)),
        (7, Datum::date(19_000 + (i % 365 + o) as i32)),
        (8, Datum::timestamp_micros(1_700_000_000_000_000 + i + o)),
        (9, Datum::long(i + o)),
        (10, Datum::bool(upper)),
        (11, Datum::string(format!("comment-{:016}", i + o))),
        (12, Datum::long((i + o) * 7)),
    ])
}

fn counts(v: u64) -> HashMap<i32, u64> {
    (1..=12).map(|id| (id, v)).collect()
}

fn manifest_writer(io: &FileIO, path: &str, entries: usize) -> ManifestWriter {
    let schema = Arc::new(schema());
    let spec = PartitionSpec::builder(schema.clone())
        .with_spec_id(0)
        .add_partition_field("category", "category", Transform::Identity)
        .unwrap()
        .build()
        .unwrap();
    let mut writer =
        ManifestWriterBuilder::new(io.new_output(path).unwrap(), Some(1), schema, spec)
            .build_v2_data();
    for i in 0..entries as i64 {
        let file = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path(format!(
                "s3://bucket/table/data/category={}/{i:08}.parquet",
                i % 16
            ))
            .file_format(DataFileFormat::Parquet)
            .partition(Struct::from_iter([Some(Literal::int((i % 16) as i32))]))
            .record_count(100_000)
            .file_size_in_bytes(64 << 20)
            .column_sizes(counts(1 << 20))
            .value_counts(counts(100_000))
            .null_value_counts(counts(10))
            .nan_value_counts(HashMap::from([(5, 0), (6, 0)]))
            .lower_bounds(bounds(i, false))
            .upper_bounds(bounds(i, true))
            .split_offsets(Some(vec![4]))
            .sort_order_id(0)
            .build()
            .unwrap();
        writer.add_file(file, 1).unwrap();
    }
    writer
}

async fn write_manifest(io: &FileIO, path: &str, entries: usize) -> (Vec<u8>, ManifestFile) {
    let writer = manifest_writer(io, path, entries);
    let manifest_file = writer.write_manifest_file().await.unwrap();
    let bytes = io.new_input(path).unwrap().read().await.unwrap().to_vec();
    (bytes, manifest_file)
}

async fn write_list(io: &FileIO, template: &ManifestFile, entries: usize) -> Vec<u8> {
    let path = format!("memory:///snap-{entries}.avro");
    let output = io.new_output(&path).unwrap();
    let mut writer = ManifestListWriter::v2(output.writer().await.unwrap(), 1, None, 1);
    writer
        .add_manifests((0..entries).map(|i| ManifestFile {
            manifest_path: format!("s3://bucket/table/metadata/{i:08}-m0.avro"),
            ..template.clone()
        }))
        .unwrap();
    writer.close().await.unwrap();
    io.new_input(&path).unwrap().read().await.unwrap().to_vec()
}

fn bench_manifest(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_multi_thread().build().unwrap();
    let io = FileIO::new_with_memory();
    let fixtures: Vec<_> = ENTRY_COUNTS
        .into_iter()
        .map(|entries| {
            let (bytes, manifest_file) = rt.block_on(write_manifest(
                &io,
                &format!("memory:///m-{entries}.avro"),
                entries,
            ));
            assert_eq!(
                Manifest::parse_avro(&bytes).unwrap().entries().len(),
                entries
            );
            let rows: usize = read_manifest_entries(&bytes[..], &manifest_file)
                .unwrap()
                .map(|b| b.unwrap().num_rows())
                .sum();
            assert_eq!(rows, entries);
            (entries, bytes, manifest_file)
        })
        .collect();

    let mut group = c.benchmark_group("manifest/avro");
    for (entries, bytes, _) in &fixtures {
        group.throughput(Throughput::Elements(*entries as u64));
        group.bench_with_input(BenchmarkId::from_parameter(entries), bytes, |b, bytes| {
            b.iter_with_large_drop(|| Manifest::parse_avro(black_box(bytes)).unwrap())
        });
    }
    group.finish();

    let mut group = c.benchmark_group("manifest/arrow");
    for (entries, bytes, manifest_file) in &fixtures {
        group.throughput(Throughput::Elements(*entries as u64));
        group.bench_with_input(BenchmarkId::from_parameter(entries), bytes, |b, bytes| {
            b.iter_with_large_drop(|| {
                read_manifest_entries(black_box(&bytes[..]), manifest_file)
                    .unwrap()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap()
            })
        });
    }
    group.finish();
}

fn bench_manifest_list(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_multi_thread().build().unwrap();
    let io = FileIO::new_with_memory();
    let (_, template) = rt.block_on(write_manifest(&io, "memory:///template.avro", 1));
    let fixtures: Vec<_> = ENTRY_COUNTS
        .into_iter()
        .map(|entries| {
            let bytes = rt.block_on(write_list(&io, &template, entries));
            assert_eq!(
                ManifestList::parse_with_version(&bytes, FormatVersion::V2)
                    .unwrap()
                    .entries()
                    .len(),
                entries
            );
            let rows: usize = read_manifest_list(&bytes[..])
                .unwrap()
                .map(|b| b.unwrap().num_rows())
                .sum();
            assert_eq!(rows, entries);
            (entries, bytes)
        })
        .collect();

    let mut group = c.benchmark_group("manifest_list/avro");
    for (entries, bytes) in &fixtures {
        group.throughput(Throughput::Elements(*entries as u64));
        group.bench_with_input(BenchmarkId::from_parameter(entries), bytes, |b, bytes| {
            b.iter_with_large_drop(|| {
                ManifestList::parse_with_version(black_box(bytes), FormatVersion::V2).unwrap()
            })
        });
    }
    group.finish();

    let mut group = c.benchmark_group("manifest_list/arrow");
    for (entries, bytes) in &fixtures {
        group.throughput(Throughput::Elements(*entries as u64));
        group.bench_with_input(BenchmarkId::from_parameter(entries), bytes, |b, bytes| {
            b.iter_with_large_drop(|| {
                read_manifest_list(black_box(&bytes[..]))
                    .unwrap()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap()
            })
        });
    }
    group.finish();
}

fn bench_manifest_write(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_multi_thread().build().unwrap();
    let io = FileIO::new_with_memory();
    let mut group = c.benchmark_group("manifest/write");
    for entries in ENTRY_COUNTS {
        group.throughput(Throughput::Elements(entries as u64));
        group.bench_function(BenchmarkId::from_parameter(entries), |b| {
            b.iter_batched(
                || manifest_writer(&io, "memory:///write.avro", entries),
                |writer| rt.block_on(writer.write_manifest_file()).unwrap(),
                BatchSize::PerIteration,
            )
        });
    }
    group.finish();
}

criterion_group!(
    benches,
    bench_manifest,
    bench_manifest_list,
    bench_manifest_write
);
criterion_main!(benches);
