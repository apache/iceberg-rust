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

//! Integration tests for managing snapshot refs through the rest catalog.

mod common;

use std::sync::Arc;

use common::{random_ns, test_schema};
use iceberg::spec::{
    DataContentType, DataFile, DataFileBuilder, DataFileFormat, MAIN_BRANCH, SnapshotReference,
    SnapshotRetention, Struct,
};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, SnapshotTarget, Transaction};
use iceberg::{Catalog, CatalogBuilder, TableCreation};
use iceberg_catalog_rest::{RestCatalog, RestCatalogBuilder};
use iceberg_integration_tests::get_test_fixture;
use iceberg_storage_opendal::OpenDalStorageFactory;

fn data_file(table: &Table, path: &str) -> DataFile {
    DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path(format!("{}/data/{path}", table.metadata().location()))
        .file_format(DataFileFormat::Parquet)
        .file_size_in_bytes(100)
        .record_count(1)
        .partition_spec_id(table.metadata().default_partition_spec_id())
        .partition(Struct::empty())
        .build()
        .unwrap()
}

fn ref_snapshot_id(table: &Table, name: &str) -> Option<i64> {
    table
        .metadata()
        .snapshot_for_ref(name)
        .map(|snapshot| snapshot.snapshot_id())
}

async fn catalog_and_table() -> (RestCatalog, Table) {
    let fixture = get_test_fixture();
    let rest_catalog = RestCatalogBuilder::default()
        .with_storage_factory(Arc::new(OpenDalStorageFactory::S3 {
            customized_credential_load: None,
        }))
        .load("rest", fixture.catalog_config.clone())
        .await
        .unwrap();
    let ns = random_ns().await;
    let table = rest_catalog
        .create_table(
            ns.name(),
            TableCreation::builder()
                .name("t1".to_string())
                .schema(test_schema())
                .build(),
        )
        .await
        .unwrap();
    (rest_catalog, table)
}

async fn append(catalog: &RestCatalog, table: &Table, path: &str) -> Table {
    let tx = Transaction::new(table);
    let tx = tx
        .fast_append()
        .add_data_files(vec![data_file(table, path)])
        .apply(tx)
        .unwrap();
    tx.commit(catalog).await.unwrap()
}

#[tokio::test]
async fn test_tag_lifecycle() {
    let (rest_catalog, table) = catalog_and_table().await;
    let ident = table.identifier().clone();

    // The append and the tag on its snapshot are one commit.
    let tx = Transaction::new(&table);
    let tx = tx
        .fast_append()
        .add_data_files(vec![data_file(&table, "a.parquet")])
        .apply(tx)
        .unwrap();
    let tx = tx
        .manage_snapshots()
        .create_tag("v1", SnapshotTarget::Ref(MAIN_BRANCH.to_string()))
        .set_max_ref_age_ms("v1", 86_400_000)
        .apply(tx)
        .unwrap();
    let table = tx.commit(&rest_catalog).await.unwrap();
    let first = table.metadata().current_snapshot_id().unwrap();
    assert_eq!(table.metadata().snapshots().len(), 1);

    let table = rest_catalog.load_table(&ident).await.unwrap();
    assert_eq!(ref_snapshot_id(&table, "v1"), Some(first));

    // The tag stays on its snapshot when `main` moves on.
    let table = append(&rest_catalog, &table, "b.parquet").await;
    let second = table.metadata().current_snapshot_id().unwrap();
    assert_ne!(second, first);
    assert_eq!(ref_snapshot_id(&table, "v1"), Some(first));

    let tx = Transaction::new(&table);
    let tx = tx
        .manage_snapshots()
        .replace_tag("v1", SnapshotTarget::Snapshot(second))
        .apply(tx)
        .unwrap();
    tx.commit(&rest_catalog).await.unwrap();
    let table = rest_catalog.load_table(&ident).await.unwrap();
    assert_eq!(ref_snapshot_id(&table, "v1"), Some(second));

    let tx = Transaction::new(&table);
    let tx = tx.manage_snapshots().remove_tag("v1").apply(tx).unwrap();
    tx.commit(&rest_catalog).await.unwrap();
    let table = rest_catalog.load_table(&ident).await.unwrap();
    assert_eq!(ref_snapshot_id(&table, "v1"), None);
}

#[tokio::test]
async fn test_branch_lifecycle() {
    let (rest_catalog, table) = catalog_and_table().await;
    let ident = table.identifier().clone();

    let table = append(&rest_catalog, &table, "a.parquet").await;
    let first = table.metadata().current_snapshot_id().unwrap();

    let tx = Transaction::new(&table);
    let tx = tx
        .manage_snapshots()
        .create_branch("audit", SnapshotTarget::Ref(MAIN_BRANCH.to_string()))
        .set_min_snapshots_to_keep("audit", 2)
        .apply(tx)
        .unwrap();
    tx.commit(&rest_catalog).await.unwrap();
    let table = rest_catalog.load_table(&ident).await.unwrap();
    assert_eq!(ref_snapshot_id(&table, "audit"), Some(first));

    let table = append(&rest_catalog, &table, "b.parquet").await;
    let second = table.metadata().current_snapshot_id().unwrap();
    assert_eq!(ref_snapshot_id(&table, "audit"), Some(first));

    let tx = Transaction::new(&table);
    let tx = tx
        .manage_snapshots()
        .fast_forward_branch("audit", SnapshotTarget::Ref(MAIN_BRANCH.to_string()))
        .apply(tx)
        .unwrap();
    tx.commit(&rest_catalog).await.unwrap();
    let table = rest_catalog.load_table(&ident).await.unwrap();
    assert_eq!(ref_snapshot_id(&table, "audit"), Some(second));

    let tx = Transaction::new(&table);
    let tx = tx
        .manage_snapshots()
        .replace_branch(MAIN_BRANCH, SnapshotTarget::Snapshot(first))
        .apply(tx)
        .unwrap();
    tx.commit(&rest_catalog).await.unwrap();
    let table = rest_catalog.load_table(&ident).await.unwrap();
    assert_eq!(table.metadata().current_snapshot_id(), Some(first));

    let tx = Transaction::new(&table);
    let tx = tx
        .manage_snapshots()
        .rename_branch("audit", "released")
        .apply(tx)
        .unwrap();
    tx.commit(&rest_catalog).await.unwrap();
    let table = rest_catalog.load_table(&ident).await.unwrap();
    assert_eq!(
        (
            table.metadata().refs().get("audit"),
            table.metadata().refs().get("released")
        ),
        (
            None,
            Some(&SnapshotReference::new(
                second,
                SnapshotRetention::branch(Some(2), None, None)
            ))
        )
    );

    let tx = Transaction::new(&table);
    let tx = tx
        .manage_snapshots()
        .remove_branch("released")
        .apply(tx)
        .unwrap();
    tx.commit(&rest_catalog).await.unwrap();
    let table = rest_catalog.load_table(&ident).await.unwrap();
    assert_eq!(ref_snapshot_id(&table, "released"), None);
}
