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

//! Common update_table behavior across catalogs.
//!
//! These tests assume Docker containers are started externally via `make docker-up`.

mod common;

use std::collections::HashMap;

use common::{CatalogKind, TableMode, cleanup_namespace_dyn, load_catalog, table_creation};
use iceberg::spec::{DataContentType, DataFileBuilder, DataFileFormat, Struct};
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::{NamespaceIdent, Result};
use iceberg_test_utils::normalize_test_name_with_parts;
use rstest::rstest;

// Common behavior: the committed table matches the catalog's and keeps the table's FileIO.
// HMS is excluded because update_table is not yet supported.
#[rstest]
#[case::rest_catalog(CatalogKind::Rest)]
#[case::glue_catalog(CatalogKind::Glue)]
#[case::sql_catalog(CatalogKind::Sql)]
#[case::s3tables_catalog(CatalogKind::S3Tables)]
#[case::memory_catalog(CatalogKind::Memory)]
#[tokio::test]
async fn test_catalog_update_table_returns_the_committed_table(
    #[case] kind: CatalogKind,
) -> Result<()> {
    let Some(harness) = load_catalog(kind).await else {
        return Ok(());
    };
    let catalog = harness.catalog;
    let namespace = NamespaceIdent::new(normalize_test_name_with_parts!(
        "catalog_update_table_returns_the_committed_table",
        harness.label
    ));

    cleanup_namespace_dyn(catalog.as_ref(), &namespace).await;
    catalog.create_namespace(&namespace, HashMap::new()).await?;

    let table_name = normalize_test_name_with_parts!(
        "catalog_update_table_returns_the_committed_table",
        harness.label,
        "table"
    );
    let table = catalog
        .create_table(&namespace, table_creation(table_name))
        .await?;

    let tx = Transaction::new(&table);
    let committed = tx
        .update_table_properties()
        .set("key".to_string(), "value".to_string())
        .apply(tx)?
        .commit(catalog.as_ref())
        .await?;

    let loaded = catalog.load_table(table.identifier()).await?;
    assert_eq!(committed.metadata(), loaded.metadata());
    assert_eq!(committed.metadata_location(), loaded.metadata_location());
    assert_eq!(committed.file_io().config(), table.file_io().config());

    Ok(())
}

// Common behavior: the committed table reads the snapshot it committed.
// REST is excluded because its warehouse is on S3, which the harness's local FileIO
// doesn't write to, and HMS because update_table is not yet supported.
#[rstest]
#[case::glue_plain(CatalogKind::Glue, TableMode::Plain)]
#[case::glue_encrypted(CatalogKind::Glue, TableMode::Encrypted)]
#[case::sql_plain(CatalogKind::Sql, TableMode::Plain)]
#[case::sql_encrypted(CatalogKind::Sql, TableMode::Encrypted)]
#[case::s3tables_plain(CatalogKind::S3Tables, TableMode::Plain)]
#[case::s3tables_encrypted(CatalogKind::S3Tables, TableMode::Encrypted)]
#[case::memory_plain(CatalogKind::Memory, TableMode::Plain)]
#[case::memory_encrypted(CatalogKind::Memory, TableMode::Encrypted)]
#[tokio::test]
async fn test_catalog_committed_table_reads_its_snapshot(
    #[case] kind: CatalogKind,
    #[case] mode: TableMode,
) -> Result<()> {
    let Some(harness) = load_catalog(kind).await else {
        return Ok(());
    };
    let catalog = harness.catalog;
    let namespace = NamespaceIdent::new(normalize_test_name_with_parts!(
        "catalog_committed_table_reads_its_snapshot",
        harness.label,
        mode.label()
    ));

    cleanup_namespace_dyn(catalog.as_ref(), &namespace).await;
    catalog.create_namespace(&namespace, HashMap::new()).await?;

    let table_name = normalize_test_name_with_parts!(
        "catalog_committed_table_reads_its_snapshot",
        harness.label,
        mode.label(),
        "table"
    );
    let table = catalog
        .create_table(&namespace, mode.table_creation(table_name))
        .await?;
    let data_file = DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path(format!(
            "{}/data/00000.parquet",
            table.metadata().location()
        ))
        .file_format(DataFileFormat::Parquet)
        .partition(Struct::empty())
        .record_count(1)
        .file_size_in_bytes(16)
        .partition_spec_id(table.metadata().default_partition_spec_id())
        .build()
        .unwrap();

    let tx = Transaction::new(&table);
    let committed = tx
        .fast_append()
        .add_data_files(vec![data_file])
        .apply(tx)?
        .commit(catalog.as_ref())
        .await?;

    let loaded = catalog.load_table(table.identifier()).await?;
    let snapshot = loaded.metadata().current_snapshot().unwrap();
    let expected = loaded.manifest_list_reader(snapshot).load().await?;
    assert_eq!(
        committed.manifest_list_reader(snapshot).load().await?,
        expected
    );

    Ok(())
}
