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
async fn test_update_namespace_preserves_untouched_hms_metadata() -> Result<()> {
    let catalog = get_catalog().await;
    let namespace = NamespaceIdent::new("catalog_update_namespace_preserves_metadata_hms".into());
    let name = namespace.as_ref()[0].as_str();

    let _ = catalog.drop_namespace(&namespace).await;

    let properties = HashMap::from([
        (
            "comment".to_string(),
            "created for metadata preservation".to_string(),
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
    ]);
    catalog.create_namespace(&namespace, properties).await?;

    let hms = raw_hms_client().await;
    let before = hms.get_database(name).await.unwrap();
    assert!(!before.location_uri.is_empty());
    assert_eq!(before.owner_name.as_deref(), Some("public"));
    assert_eq!(before.owner_type, Some(PrincipalType::ROLE));
    assert_eq!(
        before.parameters.get("custom.keep"),
        Some(&"keep-me".to_string())
    );

    catalog
        .update_namespace(
            &namespace,
            HashMap::from([("custom.changed".to_string(), "changed-value".to_string())]),
        )
        .await?;

    let after = hms.get_database(name).await.unwrap();
    let mut expected = before.clone();
    expected
        .parameters
        .insert("custom.changed".to_string(), "changed-value".to_string());
    assert_eq!(
        after, expected,
        "alter_database must not drop fields the update did not mention"
    );

    let fetched = catalog.get_namespace(&namespace).await?;
    assert_eq!(
        fetched.properties().get("custom.keep"),
        Some(&"keep-me".to_string())
    );
    assert_eq!(
        fetched.properties().get("custom.changed"),
        Some(&"changed-value".to_string())
    );

    catalog.drop_namespace(&namespace).await?;

    Ok(())
}
