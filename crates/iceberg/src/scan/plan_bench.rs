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

//! Times `plan_files` and a fast append on tables of large manifests:
//!
//! ```text
//! BENCH_TABLES=1x3800,64x3800,1x3800+63x20 BENCH_THREADS=4,16 \
//!     cargo test --release -p iceberg --lib plan_bench -- --ignored --nocapture
//! ```
//!
//! `AxB+CxD` is A manifests of B data files, then C manifests of D files, each written by
//! its own fast append. 3,800 files make an 8 MB manifest: 150 columns with stats on the
//! first 100, as Java writes by default. `BENCH_CONCURRENCY` sets the scan's concurrency
//! limit.

use std::collections::HashMap;
use std::time::Instant;

use futures::TryStreamExt;

use crate::expr::Reference;
use crate::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use crate::runtime::Runtime;
use crate::spec::{
    DataContentType, DataFile, DataFileBuilder, DataFileFormat, Datum, Literal, NestedField,
    PrimitiveType, Schema, Struct, Transform, Type, UnboundPartitionField, UnboundPartitionSpec,
};
use crate::transaction::{ApplyTransactionAction, Transaction};
use crate::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation};

const DAY_MICROS: i64 = 86_400_000_000;
const FIRST_DAY: i32 = 20_000;

fn column_type(id: i32) -> PrimitiveType {
    match id % 4 {
        _ if id == 1 => PrimitiveType::Timestamptz,
        0 => PrimitiveType::String,
        1 => PrimitiveType::Double,
        2 => PrimitiveType::Int,
        _ => PrimitiveType::Long,
    }
}

/// Data file `i`, in one of 30 days, with bounds that overlap from file to file.
fn data_file(i: u64) -> DataFile {
    let mut x = i.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    let mut rng = move || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        (x % 100_000) as i64
    };
    let day = FIRST_DAY + (i % 30) as i32;
    let base = (i / 7) as i64;
    let records = 200_000 + rng() as u64 * 8;
    let (mut lower, mut upper) = (HashMap::new(), HashMap::new());
    for id in 1..=100 {
        let (lo, hi) = (rng(), rng());
        let (lo, hi) = match column_type(id) {
            PrimitiveType::Timestamptz => {
                let start = i64::from(day) * DAY_MICROS + lo * 36_000;
                let end = start + hi * 72_000;
                (
                    Datum::timestamptz_micros(start),
                    Datum::timestamptz_micros(end),
                )
            }
            PrimitiveType::String => (
                Datum::string(format!("user_{:011}", base * 1000 + lo)),
                Datum::string(format!("user_{:011}", base * 1000 + 5000 + hi)),
            ),
            PrimitiveType::Double => (
                Datum::double(lo as f64 / 100.0),
                Datum::double((lo + hi) as f64 / 10.0),
            ),
            PrimitiveType::Int => (Datum::int(lo as i32), Datum::int((lo + hi * 10) as i32)),
            _ => (
                Datum::long(base * 10_000 + lo),
                Datum::long(base * 10_000 + lo + hi * 10),
            ),
        };
        lower.insert(id, lo);
        upper.insert(id, hi);
    }
    let stats = |value: &mut dyn FnMut() -> u64| (1..=100).map(|id| (id, value())).collect();
    DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path(format!(
            "s3://bucket/t/data/day={day}/{i:08}-{:05}.parquet",
            rng()
        ))
        .file_format(DataFileFormat::Parquet)
        .partition(Struct::from_iter([Some(Literal::date(day))]))
        .record_count(records)
        .file_size_in_bytes((64 << 20) + rng() as u64 * 600)
        .column_sizes(stats(&mut || records * 4 + rng() as u64))
        .value_counts(stats(&mut || records))
        .null_value_counts(stats(&mut || rng() as u64 % 1000))
        .lower_bounds(lower)
        .upper_bounds(upper)
        .split_offsets(Some(vec![4]))
        .build()
        .unwrap()
}

fn median(mut times: Vec<f64>) -> f64 {
    times.sort_by(f64::total_cmp);
    times[times.len() / 2]
}

#[test]
#[ignore]
fn plan_bench() {
    let env = |name: &str, default: &str| std::env::var(name).unwrap_or(default.to_string());
    let concurrency: Option<usize> = std::env::var("BENCH_CONCURRENCY")
        .ok()
        .map(|n| n.parse().unwrap());
    let build_rt = tokio::runtime::Runtime::new().unwrap();
    let mut next_file = 0;
    for tables in env("BENCH_TABLES", "1x3800,64x3800").split(',') {
        let dir = tempfile::TempDir::new().unwrap();
        let (catalog, ident) = build_rt.block_on(async {
            let warehouse = dir.path().to_str().unwrap().to_string();
            let catalog = MemoryCatalogBuilder::default()
                .load(
                    "memory",
                    HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_string(), warehouse)]),
                )
                .await
                .unwrap();
            let ns = NamespaceIdent::new("db".to_string());
            catalog.create_namespace(&ns, HashMap::new()).await.unwrap();
            let fields = (1..=150)
                .map(|id| {
                    NestedField::optional(id, format!("c{id}"), Type::Primitive(column_type(id)))
                })
                .map(Into::into);
            let creation = TableCreation::builder()
                .name("t".to_string())
                .schema(Schema::builder().with_fields(fields).build().unwrap())
                .partition_spec(
                    UnboundPartitionSpec::builder()
                        .add_partition_field(
                            UnboundPartitionField::builder()
                                .source_ids(vec![1])
                                .name("day".to_string())
                                .transform(Transform::Day)
                                .build()
                                .unwrap(),
                        )
                        .unwrap()
                        .build(),
                )
                .build();
            let mut table = catalog.create_table(&ns, creation).await.unwrap();
            for group in tables.split('+') {
                let (manifests, files) = group.split_once('x').unwrap();
                let files: u64 = files.parse().unwrap();
                for _ in 0..manifests.parse().unwrap() {
                    let tx = Transaction::new(&table);
                    let tx = tx
                        .fast_append()
                        .with_check_duplicate(false)
                        .add_data_files((next_file..next_file + files).map(data_file))
                        .apply(tx)
                        .unwrap();
                    table = tx.commit(&catalog).await.unwrap();
                    next_file += files;
                }
            }
            let snapshot = table.metadata().current_snapshot().unwrap();
            let manifests = table.manifest_list_reader(snapshot).load().await.unwrap();
            let bytes: i64 = manifests.entries().iter().map(|m| m.manifest_length).sum();
            let mb = bytes as f64 / manifests.entries().len() as f64 / f64::from(1 << 20);
            println!("{tables}: manifests of {mb:.1} MB on average");
            (catalog, table.identifier().clone())
        });

        for threads in env("BENCH_THREADS", "4,16").split(',') {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(threads.parse().unwrap())
                .enable_all()
                .build()
                .unwrap();
            let runtime = Runtime::new(&rt);
            let (plan, append) = rt.block_on(async {
                let day = i64::from(FIRST_DAY + 3) * DAY_MICROS;
                let filter = Reference::new("c1")
                    .greater_than_or_equal_to(Datum::timestamptz_micros(day))
                    .and(
                        Reference::new("c1").less_than(Datum::timestamptz_micros(day + DAY_MICROS)),
                    );
                let (mut plan, mut append) = (Vec::new(), Vec::new());
                for _ in 0..5 {
                    // A freshly loaded table, so its manifest cache is cold.
                    let table = catalog
                        .load_table(&ident)
                        .await
                        .unwrap()
                        .with_runtime(runtime.clone());
                    let start = Instant::now();
                    let mut scan = table.scan().with_filter(filter.clone());
                    if let Some(limit) = concurrency {
                        scan = scan.with_concurrency_limit(limit);
                    }
                    let plan_files = scan.build().unwrap().plan_files().await.unwrap();
                    plan_files.try_collect::<Vec<_>>().await.unwrap();
                    plan.push(start.elapsed().as_secs_f64());
                }
                for _ in 0..5 {
                    let table = catalog
                        .load_table(&ident)
                        .await
                        .unwrap()
                        .with_runtime(runtime.clone());
                    let start = Instant::now();
                    let tx = Transaction::new(&table);
                    let tx = tx
                        .fast_append()
                        .add_data_files((next_file..next_file + 10).map(data_file))
                        .apply(tx)
                        .unwrap();
                    tx.commit(&catalog).await.unwrap();
                    append.push(start.elapsed().as_secs_f64());
                    next_file += 10;
                }
                (median(plan), median(append))
            });
            println!("{tables} threads={threads} plan_files={plan:.3}s fast_append={append:.3}s");
        }
    }
}
