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
    FileIOBuilder, S3_ACCESS_KEY_ID, S3_ENDPOINT, S3_PATH_STYLE_ACCESS, S3_REGION,
    S3_SECRET_ACCESS_KEY,
};
use iceberg::{Catalog, CatalogBuilder, Namespace, NamespaceIdent};
use iceberg_catalog_hms::{
    HMS_CATALOG_PROP_THRIFT_TRANSPORT, HMS_CATALOG_PROP_URI, HMS_CATALOG_PROP_WAREHOUSE,
    HmsCatalog, HmsCatalogBuilder, THRIFT_TRANSPORT_BUFFERED,
};
use iceberg_storage_opendal::OpenDalStorageFactory;
use iceberg_test_utils::{get_hms_endpoint, get_object_store_endpoint, set_up};
use tokio::time::sleep;
use tracing::info;

type Result<T> = std::result::Result<T, iceberg::Error>;

async fn get_catalog() -> HmsCatalog {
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
            "s3a://warehouse/hive".to_string(),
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
    assert!(before.location_uri.starts_with("s3a://"));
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
        Some(&before.location_uri),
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
        Some(&before.location_uri)
    );

    catalog.drop_namespace(&namespace).await?;

    Ok(())
}

#[tokio::test]
async fn test_ambiguous_write_keeps_typed_hms_error_source() {
    use std::error::Error as _;

    use tokio::io::AsyncReadExt;

    // A peer that reads part of a request and disconnects leaves the outcome
    // of a write unknown. The catalog must keep that ambiguity inspectable
    // instead of flattening it into a string.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let mut request = [0_u8; 512];
            let _ = socket.read(&mut request).await;
            drop(socket);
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
    ]);
    let catalog = HmsCatalogBuilder::default()
        .with_storage_factory(Arc::new(iceberg::io::MemoryStorageFactory))
        .load("hms", props)
        .await
        .unwrap();

    // `create_table` with an explicit location writes the metadata file and
    // then sends `create_table`, the first HMS RPC it makes. The in-memory
    // storage keeps this test on the catalog and error boundary.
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
    let creation = iceberg::TableCreation::builder()
        .name("ambiguous_write_table".to_string())
        .schema(schema)
        .location("memory://ambiguous_write_table".to_string())
        .build();

    let error = catalog
        .create_table(&NamespaceIdent::new("default".into()), creation)
        .await
        .expect_err("the peer never replies to the write");

    assert_eq!(error.kind(), iceberg::ErrorKind::Unexpected);
    assert!(
        !error.retryable(),
        "an ambiguous write must not be retried automatically"
    );

    let source = error
        .source()
        .and_then(|source| source.downcast_ref::<hive_metastore::Error>())
        .expect("the typed HMS error must remain the source");
    assert!(
        source.is_uncertain(),
        "a mutating failure after request bytes must report an uncertain outcome: {source:?}"
    );

    let outcome = source
        .uncertain_outcome()
        .expect("uncertain outcome payload");
    assert_eq!(outcome.operation(), "create_table");
    let mut underlying = outcome.source().expect("underlying failure");
    loop {
        if underlying
            .downcast_ref::<hive_metastore::error::TransportError>()
            .is_some()
            || underlying.downcast_ref::<std::io::Error>().is_some()
        {
            break;
        }
        underlying = underlying
            .source()
            .expect("the underlying transport failure must stay reachable");
    }
}
