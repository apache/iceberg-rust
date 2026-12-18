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

//! Integration tests for hms catalog.
//!
//! These tests assume Docker containers are started externally via `make docker-up`.
//! Each test uses unique namespaces based on module path to avoid conflicts.

use std::collections::HashMap;
use std::sync::Arc;

use hive_metastore::Client as HmsClient;
use hive_metastore::model::PrincipalType;
use iceberg::io::{
    FileIOBuilder, LocalFsStorageFactory, S3_ACCESS_KEY_ID, S3_ENDPOINT, S3_PATH_STYLE_ACCESS,
    S3_REGION, S3_SECRET_ACCESS_KEY,
};
use iceberg::{
    Catalog, CatalogBuilder, ErrorKind, Namespace, NamespaceIdent, TableCreation, TableIdent,
};
use iceberg_catalog_hms::{
    HMS_CATALOG_PROP_REQUEST_TIMEOUT, HMS_CATALOG_PROP_THRIFT_TRANSPORT, HMS_CATALOG_PROP_URI,
    HMS_CATALOG_PROP_WAREHOUSE, HmsCatalog, HmsCatalogBuilder, THRIFT_TRANSPORT_BUFFERED,
};
use iceberg_storage_opendal::OpenDalStorageFactory;
use iceberg_test_utils::{get_hms_endpoint, get_object_store_endpoint, set_up};
use tokio::time::sleep;
use tracing::info;

type Result<T> = std::result::Result<T, iceberg::Error>;

async fn get_catalog() -> HmsCatalog {
    get_catalog_with_warehouse("s3a://warehouse/hive").await
}

async fn get_catalog_with_warehouse(warehouse: &str) -> HmsCatalog {
    set_up();

    let hms_endpoint = get_hms_endpoint();
    let object_store_endpoint = get_object_store_endpoint();

    let props = HashMap::from([
        (HMS_CATALOG_PROP_URI.to_string(), hms_endpoint),
        (
            HMS_CATALOG_PROP_THRIFT_TRANSPORT.to_string(),
            THRIFT_TRANSPORT_BUFFERED.to_string(),
        ),
        (
            HMS_CATALOG_PROP_WAREHOUSE.to_string(),
            warehouse.to_string(),
        ),
        (S3_ENDPOINT.to_string(), object_store_endpoint),
        (S3_ACCESS_KEY_ID.to_string(), "admin".to_string()),
        (S3_SECRET_ACCESS_KEY.to_string(), "password".to_string()),
        (S3_REGION.to_string(), "us-east-1".to_string()),
        (S3_PATH_STYLE_ACCESS.to_string(), "true".to_string()),
    ]);

    // Wait for bucket to actually exist
    let file_io = FileIOBuilder::new(Arc::new(OpenDalStorageFactory::S3 {
        customized_credential_load: None,
    }))
    .with_props(props.clone())
    .build();

    let mut retries = 0;
    while retries < 30 {
        if file_io.exists("s3a://warehouse/").await.unwrap_or(false) {
            info!("S3 bucket 'warehouse' is ready");
            break;
        }
        info!("Waiting for bucket creation... (attempt {})", retries + 1);
        sleep(std::time::Duration::from_millis(1000)).await;
        retries += 1;
    }

    HmsCatalogBuilder::default()
        .with_storage_factory(Arc::new(OpenDalStorageFactory::S3 {
            customized_credential_load: None,
        }))
        .load("hms", props)
        .await
        .unwrap()
}

async fn get_local_catalog(warehouse: &std::path::Path) -> HmsCatalog {
    let hms_endpoint = get_hms_endpoint();
    let props = HashMap::from([
        (HMS_CATALOG_PROP_URI.to_string(), hms_endpoint),
        (
            HMS_CATALOG_PROP_THRIFT_TRANSPORT.to_string(),
            THRIFT_TRANSPORT_BUFFERED.to_string(),
        ),
        (
            HMS_CATALOG_PROP_WAREHOUSE.to_string(),
            warehouse.display().to_string(),
        ),
    ]);

    HmsCatalogBuilder::default()
        .with_storage_factory(Arc::new(LocalFsStorageFactory))
        .load("hms", props)
        .await
        .unwrap()
}

fn table_creation(name: &str, location: String) -> TableCreation {
    let schema = iceberg::spec::Schema::builder()
        .with_fields(vec![
            iceberg::spec::NestedField::required(
                1,
                "id",
                iceberg::spec::Type::Primitive(iceberg::spec::PrimitiveType::Long),
            )
            .into(),
        ])
        .build()
        .unwrap();
    TableCreation::builder()
        .name(name.to_string())
        .schema(schema)
        .location(location)
        .build()
}

fn metadata_files(location: &std::path::Path) -> Vec<std::path::PathBuf> {
    let metadata_dir = location.join("metadata");
    std::fs::read_dir(metadata_dir)
        .map(|entries| {
            entries
                .map(|entry| entry.unwrap().path())
                .collect::<Vec<_>>()
        })
        .unwrap_or_default()
}

#[tokio::test]
async fn test_get_default_namespace() -> Result<()> {
    let catalog = get_catalog().await;

    let ns = Namespace::new(NamespaceIdent::new("default".into()));
    let properties = HashMap::from([
        ("location".to_string(), "s3a://warehouse/hive".to_string()),
        (
            "hive.metastore.database.owner-type".to_string(),
            "Role".to_string(),
        ),
        ("comment".to_string(), "Default Hive database".to_string()),
        (
            "hive.metastore.database.owner".to_string(),
            "public".to_string(),
        ),
    ]);

    let expected = Namespace::with_properties(NamespaceIdent::new("default".into()), properties);

    let result = catalog.get_namespace(ns.name()).await?;

    assert_eq!(expected, result);

    Ok(())
}

async fn raw_hms_client() -> HmsClient {
    let endpoint = get_hms_endpoint();
    let uri = if endpoint.contains("://") {
        endpoint
    } else {
        format!("thrift://{endpoint}")
    };
    HmsClient::builder().uri(uri).build().unwrap()
}

#[tokio::test]
async fn test_update_namespace_uses_full_property_set() -> Result<()> {
    let catalog = get_catalog().await;
    let namespace = NamespaceIdent::new("catalog_update_namespace_full_set_hms".into());
    let name = namespace.as_ref()[0].as_str();

    let _ = catalog.drop_namespace(&namespace).await;

    let properties = HashMap::from([
        (
            "comment".to_string(),
            "created for full property update".to_string(),
        ),
        (
            "hive.metastore.database.owner".to_string(),
            "public".to_string(),
        ),
        (
            "hive.metastore.database.owner-type".to_string(),
            "Role".to_string(),
        ),
        ("custom.keep".to_string(), "keep-me".to_string()),
        ("custom.remove".to_string(), "remove-me".to_string()),
        ("custom.change".to_string(), "old-value".to_string()),
    ]);
    catalog.create_namespace(&namespace, properties).await?;

    let hms = raw_hms_client().await;
    let before = hms.get_database(name).await.unwrap();
    let before_location = before
        .location_uri
        .as_deref()
        .expect("HMS returns a location");
    assert!(before_location.starts_with("s3a://"));
    assert_eq!(before.owner_name.as_deref(), Some("public"));
    assert_eq!(before.owner_type, Some(PrincipalType::ROLE));

    // Start from the full property set the catalog reports, then edit only
    // custom keys. Removing a key must remove it from HMS as well.
    let mut updated = catalog
        .get_namespace(&namespace)
        .await?
        .properties()
        .clone();
    updated.remove("custom.remove");
    updated.insert("custom.change".to_string(), "new-value".to_string());
    updated.insert("custom.add".to_string(), "added-value".to_string());

    catalog.update_namespace(&namespace, updated).await?;

    let after = hms.get_database(name).await.unwrap();
    let mut expected = before.clone();
    expected.parameters = std::collections::BTreeMap::from([
        ("custom.keep".to_string(), "keep-me".to_string()),
        ("custom.change".to_string(), "new-value".to_string()),
        ("custom.add".to_string(), "added-value".to_string()),
    ]);
    assert_eq!(
        after, expected,
        "the full property update must replace custom parameters and keep every other HMS field"
    );
    assert_eq!(
        after.location_uri, before.location_uri,
        "a qualified namespace location must survive the update byte-for-byte"
    );

    let fetched = catalog.get_namespace(&namespace).await?;
    assert!(
        !fetched.properties().contains_key("custom.remove"),
        "a custom parameter removed from the full set must not survive"
    );
    assert_eq!(
        fetched.properties().get("custom.keep"),
        Some(&"keep-me".to_string())
    );
    assert_eq!(
        fetched.properties().get("custom.change"),
        Some(&"new-value".to_string())
    );
    assert_eq!(
        fetched.properties().get("custom.add"),
        Some(&"added-value".to_string())
    );
    assert_eq!(
        fetched.properties().get("location"),
        Some(&before_location.to_string()),
        "the public location must match the unchanged stored URI"
    );

    // A full set with no custom keys clears the whole parameter map.
    let mut cleared = fetched.properties().clone();
    for key in ["custom.keep", "custom.change", "custom.add"] {
        cleared.remove(key);
    }
    catalog.update_namespace(&namespace, cleared).await?;

    let after_clear = hms.get_database(name).await.unwrap();
    assert!(
        after_clear.parameters.is_empty(),
        "an empty custom property set must clear all managed parameters"
    );
    assert_eq!(after_clear.location_uri, before.location_uri);
    assert_eq!(after_clear.owner_name, before.owner_name);
    assert_eq!(after_clear.owner_type, before.owner_type);

    let fetched = catalog.get_namespace(&namespace).await?;
    assert!(!fetched.properties().contains_key("custom.keep"));
    assert_eq!(
        fetched.properties().get("location"),
        Some(&before_location.to_string())
    );

    catalog.drop_namespace(&namespace).await?;

    Ok(())
}

#[tokio::test]
async fn test_ambiguous_write_keeps_typed_hms_error_source() {
    use std::error::Error as _;

    use tokio::io::AsyncReadExt;

    // A peer that reads part of a request and disconnects leaves the outcome
    // of a write unknown. The catalog must preserve that typed ambiguity and
    // keep the metadata HMS may reference.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let mut request = [0_u8; 512];
            let _ = socket.read(&mut request).await;
            drop(socket);
        }
    });

    let tempdir = tempfile::tempdir().unwrap();
    let table_location = tempdir.path().join("ambiguous_write_table");
    let props = HashMap::from([
        (
            HMS_CATALOG_PROP_URI.to_string(),
            format!("thrift://{address}"),
        ),
        (
            HMS_CATALOG_PROP_THRIFT_TRANSPORT.to_string(),
            THRIFT_TRANSPORT_BUFFERED.to_string(),
        ),
        (
            HMS_CATALOG_PROP_WAREHOUSE.to_string(),
            tempdir.path().display().to_string(),
        ),
    ]);
    let catalog = HmsCatalogBuilder::default()
        .with_storage_factory(Arc::new(LocalFsStorageFactory))
        .load("hms", props)
        .await
        .unwrap();

    // `create_table` with an explicit location writes the metadata file and
    // then sends `create_table`, the first HMS RPC it makes. Local storage
    // lets the test inspect whether the uncertain create kept that file.
    let creation = table_creation(
        "ambiguous_write_table",
        table_location.display().to_string(),
    );

    let error = catalog
        .create_table(&NamespaceIdent::new("default".into()), creation)
        .await
        .expect_err("the peer never replies to the write");

    assert_eq!(error.kind(), ErrorKind::Unexpected);

    let source = error
        .source()
        .and_then(|source| source.downcast_ref::<hive_metastore::Error>())
        .expect("the typed HMS error must remain the source");
    assert!(
        source.is_uncertain(),
        "a mutating failure after request bytes must report an uncertain outcome: {source:?}"
    );

    assert_eq!(
        metadata_files(&table_location).len(),
        1,
        "an uncertain registration must keep the metadata file HMS may reference"
    );
}

#[tokio::test]
async fn test_namespace_without_location_uses_hms_default() -> Result<()> {
    // The catalog warehouse intentionally differs from the HMS server root
    // (`s3a://warehouse/hive/` in the test fixture). An omitted namespace
    // location must let HMS choose its own default rather than synthesizing a
    // path from the catalog warehouse.
    let catalog = get_catalog_with_warehouse("s3a://warehouse/iceberg-warehouse").await;
    let namespace = NamespaceIdent::new("catalog_namespace_hms_default_location".into());
    let name = namespace.as_ref()[0].as_str();
    let _ = catalog.drop_namespace(&namespace).await;

    catalog.create_namespace(&namespace, HashMap::new()).await?;

    let hms = raw_hms_client().await;
    let database = hms.get_database(name).await.unwrap();
    let location = database
        .location_uri
        .as_deref()
        .expect("HMS chooses the database location");
    assert!(
        location.starts_with("s3a://warehouse/hive/"),
        "the omitted location must default under the HMS server root, got {location}"
    );
    assert!(location.ends_with(".db"));
    assert_eq!(
        catalog
            .get_namespace(&namespace)
            .await?
            .properties()
            .get("location"),
        Some(&location.to_string())
    );

    // A table created without a location uses the namespace location returned
    // by HMS, so its metadata lives under the server root as well.
    let schema = iceberg::spec::Schema::builder()
        .with_fields(vec![
            iceberg::spec::NestedField::required(
                1,
                "id",
                iceberg::spec::Type::Primitive(iceberg::spec::PrimitiveType::Long),
            )
            .into(),
        ])
        .build()
        .unwrap();
    let creation = TableCreation::builder()
        .name("location_default_table".to_string())
        .schema(schema)
        .build();
    let table = catalog.create_table(&namespace, creation).await?;

    let expected_table_location = format!("{location}/location_default_table");
    assert_eq!(table.metadata().location(), expected_table_location);
    let metadata_location = table
        .metadata_location()
        .expect("created tables have a metadata location");
    assert!(
        metadata_location.starts_with(&format!("{expected_table_location}/metadata/")),
        "the metadata file must live under the HMS-selected namespace location, got {metadata_location}"
    );

    catalog
        .purge_table(&TableIdent::new(
            namespace.clone(),
            "location_default_table".to_string(),
        ))
        .await?;
    catalog.drop_namespace(&namespace).await?;

    Ok(())
}

#[tokio::test]
async fn test_create_table_duplicate_returns_table_already_exists_and_cleans_new_metadata()
-> Result<()> {
    use std::error::Error as _;

    let tempdir = tempfile::tempdir().unwrap();
    let catalog = get_local_catalog(tempdir.path()).await;
    let namespace = NamespaceIdent::new("catalog_duplicate_table_error_hms".into());
    let _ = catalog.drop_namespace(&namespace).await;

    let namespace_location = tempdir.path().join("duplicate_table_ns");
    catalog
        .create_namespace(
            &namespace,
            HashMap::from([(
                "location".to_string(),
                namespace_location.display().to_string(),
            )]),
        )
        .await?;

    let table_name = "duplicate_table";
    let table_location = namespace_location.join(table_name);
    let creation = || table_creation(table_name, table_location.display().to_string());
    let first = catalog.create_table(&namespace, creation()).await?;
    let first_metadata = first.metadata_location().unwrap().to_string();

    let error = catalog
        .create_table(&namespace, creation())
        .await
        .expect_err("creating the same table twice must fail");

    assert_eq!(error.kind(), ErrorKind::TableAlreadyExists);
    let source = error
        .source()
        .and_then(|source| source.downcast_ref::<hive_metastore::Error>())
        .expect("the typed HMS error must remain the source");
    assert!(source.is_already_exists());
    assert!(
        std::path::Path::new(&first_metadata).exists(),
        "the failed duplicate create must not delete the existing table metadata"
    );
    assert_eq!(
        metadata_files(&table_location).len(),
        1,
        "the failed duplicate create must delete the metadata it wrote"
    );

    catalog.drop_table(first.identifier()).await?;
    catalog.drop_namespace(&namespace).await?;
    Ok(())
}

#[tokio::test]
async fn test_invalid_table_name_rejection_cleans_new_metadata() -> Result<()> {
    use std::error::Error as _;

    let tempdir = tempfile::tempdir().unwrap();
    let catalog = get_local_catalog(tempdir.path()).await;
    let namespace = NamespaceIdent::new("catalog_invalid_table_name_hms".into());
    let _ = catalog.drop_namespace(&namespace).await;

    let namespace_location = tempdir.path().join("invalid_table_name_ns");
    catalog
        .create_namespace(
            &namespace,
            HashMap::from([(
                "location".to_string(),
                namespace_location.display().to_string(),
            )]),
        )
        .await?;

    let table_location = namespace_location.join("invalid_name_table");
    let error = catalog
        .create_table(
            &namespace,
            table_creation("invalid\\name", table_location.display().to_string()),
        )
        .await
        .expect_err("HMS rejects a table name outside its allowed character set");

    assert_eq!(error.kind(), ErrorKind::Unexpected);
    let source = error
        .source()
        .and_then(|source| source.downcast_ref::<hive_metastore::Error>())
        .expect("the HMS rejection must remain the source");
    assert!(!source.is_uncertain());
    assert!(matches!(
        source.server_error(),
        Some(hive_metastore::error::ServerError::InvalidObjectException { .. })
    ));
    assert_eq!(
        metadata_files(&table_location).len(),
        0,
        "a rejection during HMS validation must delete the metadata this attempt wrote"
    );

    catalog.drop_namespace(&namespace).await?;
    Ok(())
}

#[tokio::test]
async fn test_missing_table_errors_are_table_not_found() -> Result<()> {
    let tempdir = tempfile::tempdir().unwrap();
    let catalog = get_local_catalog(tempdir.path()).await;
    let namespace = NamespaceIdent::new("catalog_missing_table_error_hms".into());
    let _ = catalog.drop_namespace(&namespace).await;

    let namespace_location = tempdir.path().join("missing_table_ns");
    catalog
        .create_namespace(
            &namespace,
            HashMap::from([(
                "location".to_string(),
                namespace_location.display().to_string(),
            )]),
        )
        .await?;

    let missing = TableIdent::new(namespace.clone(), "missing".to_string());
    let load_error = catalog.load_table(&missing).await.unwrap_err();
    assert_eq!(load_error.kind(), ErrorKind::TableNotFound);

    let purge_error = catalog.purge_table(&missing).await.unwrap_err();
    assert_eq!(purge_error.kind(), ErrorKind::TableNotFound);

    let destination = TableIdent::new(namespace.clone(), "renamed_missing".to_string());
    let rename_error = catalog
        .rename_table(&missing, &destination)
        .await
        .unwrap_err();
    assert_eq!(rename_error.kind(), ErrorKind::TableNotFound);

    catalog.drop_namespace(&namespace).await?;
    Ok(())
}

#[tokio::test]
async fn test_missing_namespace_create_is_confirmed_rejection_and_cleans_metadata() -> Result<()> {
    use std::error::Error as _;

    let tempdir = tempfile::tempdir().unwrap();
    let catalog = get_local_catalog(tempdir.path()).await;
    let missing_namespace = NamespaceIdent::new(format!(
        "missing_create_namespace_{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let table_location = tempdir.path().join("failed_create_table");

    let error = catalog
        .create_table(
            &missing_namespace,
            table_creation("failed_create_table", table_location.display().to_string()),
        )
        .await
        .expect_err("creating a table in a missing namespace must fail");

    assert_eq!(error.kind(), ErrorKind::Unexpected);
    let source = error
        .source()
        .and_then(|source| source.downcast_ref::<hive_metastore::Error>())
        .expect("the HMS rejection must remain the source");
    assert!(!source.is_uncertain());
    assert!(matches!(
        source.server_error(),
        Some(hive_metastore::error::ServerError::InvalidObjectException { .. })
    ));
    assert_eq!(
        metadata_files(&table_location).len(),
        0,
        "a rejection while HMS resolves the database must delete the metadata this attempt wrote"
    );
    Ok(())
}

#[tokio::test]
async fn test_concurrent_create_namespace_has_single_winner() -> Result<()> {
    let tempdir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(get_local_catalog(tempdir.path()).await);
    let namespace = NamespaceIdent::new("catalog_concurrent_create_namespace_hms".into());
    let _ = catalog.drop_namespace(&namespace).await;

    let barrier = Arc::new(tokio::sync::Barrier::new(8));
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..8 {
        let catalog = Arc::clone(&catalog);
        let namespace = namespace.clone();
        let barrier = Arc::clone(&barrier);
        tasks.spawn(async move {
            barrier.wait().await;
            catalog.create_namespace(&namespace, HashMap::new()).await
        });
    }

    let mut successes = 0;
    let mut errors = Vec::new();
    while let Some(result) = tasks.join_next().await {
        match result.unwrap() {
            Ok(_) => successes += 1,
            Err(error) => errors.push(error),
        }
    }
    assert_eq!(successes, 1);
    assert_eq!(errors.len(), 7);
    for error in errors {
        use std::error::Error as _;

        match error.kind() {
            ErrorKind::NamespaceAlreadyExists => {
                // The loser may have lost the pre-check, or reached HMS and
                // gotten a typed AlreadyExistsException.
                if let Some(source) = error
                    .source()
                    .and_then(|source| source.downcast_ref::<hive_metastore::Error>())
                {
                    assert!(
                        source.is_already_exists(),
                        "a duplicate mapped from HMS must stay typed: {source:?}"
                    );
                }
            }
            ErrorKind::Unexpected => {
                // A Derby-backed Hive can report the race as a MetaException;
                // the status is then unclear and the typed source must stay.
                let source = error
                    .source()
                    .and_then(|source| source.downcast_ref::<hive_metastore::Error>())
                    .expect("an Unexpected create failure must keep its HMS source");
                assert!(
                    source.is_server(),
                    "the server failure must stay typed: {source:?}"
                );
            }
            other => panic!("unexpected concurrent create error kind: {other:?}"),
        }
    }

    catalog.drop_namespace(&namespace).await?;
    Ok(())
}

#[tokio::test]
async fn test_request_timeout_property_applies_to_hms_client() {
    use std::error::Error as _;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            tokio::spawn(async move {
                let _socket = socket;
                sleep(std::time::Duration::from_secs(30)).await;
            });
        }
    });

    let props = HashMap::from([
        (
            HMS_CATALOG_PROP_URI.to_string(),
            format!("thrift://{address}"),
        ),
        (
            HMS_CATALOG_PROP_THRIFT_TRANSPORT.to_string(),
            THRIFT_TRANSPORT_BUFFERED.to_string(),
        ),
        (
            HMS_CATALOG_PROP_WAREHOUSE.to_string(),
            "memory://hive".to_string(),
        ),
        (
            HMS_CATALOG_PROP_REQUEST_TIMEOUT.to_string(),
            "1".to_string(),
        ),
    ]);
    let catalog = HmsCatalogBuilder::default()
        .with_storage_factory(Arc::new(iceberg::io::MemoryStorageFactory))
        .load("hms", props)
        .await
        .unwrap();

    let error = catalog.list_namespaces(None).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unexpected);
    let source = error
        .source()
        .and_then(|source| source.downcast_ref::<hive_metastore::Error>())
        .expect("the typed HMS timeout must remain the source");
    assert!(source.is_timeout());
}
