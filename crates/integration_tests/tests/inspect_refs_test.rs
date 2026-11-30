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

//! Reference metadata from a table persisted by the REST catalog.

mod common;

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_array::{Array, ArrayRef, BooleanArray, Int32Array, RecordBatch, StringArray};
use arrow_schema::Schema;
use arrow_select::concat::concat_batches;
use common::{random_ns, test_schema};
use futures::TryStreamExt;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, CatalogBuilder, TableCreation};
use iceberg_catalog_rest::{REST_CATALOG_PROP_URI, RestCatalogBuilder};
use iceberg_integration_tests::get_test_fixture;
use iceberg_storage_opendal::OpenDalStorageFactory;
use parquet::file::properties::WriterProperties;
use serde_json::json;

#[tokio::test]
async fn test_refs_after_catalog_reload() {
    let fixture = get_test_fixture();
    let catalog = RestCatalogBuilder::default()
        .with_storage_factory(Arc::new(OpenDalStorageFactory::S3 {
            customized_credential_load: None,
        }))
        .load("rest", fixture.catalog_config.clone())
        .await
        .unwrap();
    let namespace = random_ns().await;
    let table = catalog
        .create_table(
            namespace.name(),
            TableCreation::builder()
                .name("refs".to_string())
                .schema(test_schema())
                .build(),
        )
        .await
        .unwrap();
    let ident = table.identifier().clone();
    let empty = catalog.load_table(&ident).await.unwrap();
    let empty_refs: Vec<_> = empty
        .inspect()
        .refs()
        .scan()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(
        empty_refs.iter().map(RecordBatch::num_rows).sum::<usize>(),
        0
    );

    let schema: Arc<Schema> = Arc::new(
        table
            .metadata()
            .current_schema()
            .as_ref()
            .try_into()
            .unwrap(),
    );
    let batch = RecordBatch::try_new(schema, vec![
        Arc::new(StringArray::from(vec![
            Some("foo"),
            Some("bar"),
            None,
            Some("baz"),
        ])) as ArrayRef,
        Arc::new(Int32Array::from(vec![1, 2, 3, 4])),
        Arc::new(BooleanArray::from(vec![
            Some(true),
            Some(false),
            None,
            Some(false),
        ])),
    ])
    .unwrap();
    let mut table = table;
    let mut snapshot_ids = Vec::new();
    for index in 0..2 {
        let rolling_writer = RollingFileWriterBuilder::new_with_default_file_size(
            ParquetWriterBuilder::new(
                WriterProperties::default(),
                table.metadata().current_schema().clone(),
            ),
            table.file_io().clone(),
            DefaultLocationGenerator::new(table.metadata()).unwrap(),
            DefaultFileNameGenerator::new(
                format!("refs-{index}"),
                None,
                iceberg::spec::DataFileFormat::Parquet,
            ),
        );
        let mut writer = DataFileWriterBuilder::new(rolling_writer)
            .build(None)
            .await
            .unwrap();
        writer.write(batch.clone()).await.unwrap();
        let files = writer.close().await.unwrap();
        let transaction = Transaction::new(&table);
        table = transaction
            .fast_append()
            .add_data_files(files)
            .apply(transaction)
            .unwrap()
            .commit(&catalog)
            .await
            .unwrap();
        snapshot_ids.push(table.metadata().current_snapshot().unwrap().snapshot_id());
    }
    let first_snapshot_id = snapshot_ids[0];
    let snapshot_id = snapshot_ids[1];
    assert_ne!(first_snapshot_id, snapshot_id);
    let request = json!({
        "requirements": [
            {"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": snapshot_id},
            {"type": "assert-ref-snapshot-id", "ref": "audit", "snapshot-id": null},
            {"type": "assert-ref-snapshot-id", "ref": "release", "snapshot-id": null}
        ],
        "updates": [
            {"action": "set-snapshot-ref", "ref-name": "audit", "type": "branch", "snapshot-id": first_snapshot_id,
             "max-ref-age-ms": 604800000, "min-snapshots-to-keep": 2, "max-snapshot-age-ms": 86400000},
            {"action": "set-snapshot-ref", "ref-name": "release", "type": "tag", "snapshot-id": first_snapshot_id,
             "max-ref-age-ms": 2592000000_i64}
        ]
    });
    // Rust has no public branch/tag transaction action yet.
    reqwest::Client::new()
        .post(format!(
            "{}/v1/namespaces/{}/tables/{}",
            fixture.catalog_config[REST_CATALOG_PROP_URI],
            namespace.name().to_url_string(),
            ident.name
        ))
        .json(&request)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    let loaded = catalog.load_table(&ident).await.unwrap();
    let actual_data: Vec<_> = loaded
        .scan()
        .select_all()
        .build()
        .unwrap()
        .to_arrow(Default::default())
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let expected_data = concat_batches(&batch.schema(), [&batch, &batch]).unwrap();
    assert_eq!(
        concat_batches(&batch.schema(), &actual_data).unwrap(),
        expected_data
    );
    let refs: Vec<_> = loaded
        .inspect()
        .refs()
        .scan()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let refs_schema = Arc::new((&loaded.inspect().refs().schema()).try_into().unwrap());
    let refs = concat_batches(&refs_schema, &refs).unwrap();
    let names = refs.column(0).as_string::<i32>();
    let types = refs.column(1).as_string::<i32>();
    let ids = refs.column(2).as_primitive::<Int64Type>();
    let reference_age = refs.column(3).as_primitive::<Int64Type>();
    let min_snapshots = refs.column(4).as_primitive::<Int32Type>();
    let snapshot_age = refs.column(5).as_primitive::<Int64Type>();
    let rows: BTreeMap<_, _> = (0..refs.num_rows())
        .map(|i| {
            (
                names.value(i).to_string(),
                (
                    types.value(i).to_string(),
                    ids.value(i),
                    (!reference_age.is_null(i)).then(|| reference_age.value(i)),
                    (!min_snapshots.is_null(i)).then(|| min_snapshots.value(i)),
                    (!snapshot_age.is_null(i)).then(|| snapshot_age.value(i)),
                ),
            )
        })
        .collect();
    let expected = BTreeMap::from([
        (
            "main".to_string(),
            ("BRANCH".to_string(), snapshot_id, None, None, None),
        ),
        (
            "audit".to_string(),
            (
                "BRANCH".to_string(),
                first_snapshot_id,
                Some(604800000),
                Some(2),
                Some(86400000),
            ),
        ),
        (
            "release".to_string(),
            (
                "TAG".to_string(),
                first_snapshot_id,
                Some(2592000000),
                None,
                None,
            ),
        ),
    ]);
    assert_eq!(refs.num_rows(), expected.len());
    assert_eq!(rows, expected);
    println!(
        "table={ident:?} metadata_location={} snapshot_ids={snapshot_ids:?}",
        loaded.metadata_location().unwrap()
    );
    println!("refs_rows={rows:#?}");
    println!("verified_data_rows=8 empty_table_refs=0");
    catalog.drop_table(&ident).await.unwrap();
    catalog.drop_namespace(namespace.name()).await.unwrap();
}
