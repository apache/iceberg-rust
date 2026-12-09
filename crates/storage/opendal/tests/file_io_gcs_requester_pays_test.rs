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

#![cfg(feature = "opendal-gcs")]

use std::sync::Arc;

use bytes::Bytes;
use iceberg::io::{
    FileIO, FileIOBuilder, GCS_NO_AUTH, GCS_PROJECT_ID, GCS_SERVICE_HOST, GCS_USER_PROJECT,
    StorageFactory,
};
use iceberg_storage_opendal::{OpenDalResolvingStorageFactory, OpenDalStorageFactory};
use mockito::{Matcher, Server};
use rstest::rstest;

fn file_io(endpoint: &str, resolving: bool, project: Option<&str>) -> FileIO {
    let factory: Arc<dyn StorageFactory> = if resolving {
        Arc::new(OpenDalResolvingStorageFactory::new())
    } else {
        Arc::new(OpenDalStorageFactory::Gcs)
    };
    let mut builder = FileIOBuilder::new(factory)
        .with_prop(GCS_SERVICE_HOST, endpoint)
        .with_prop(GCS_NO_AUTH, "true")
        .with_prop(GCS_PROJECT_ID, "bucket-project");
    if let Some(project) = project {
        builder = builder.with_prop(GCS_USER_PROJECT, project);
    }
    builder.build()
}

#[rstest]
#[case(false)]
#[case(true)]
#[tokio::test]
async fn test_requester_pays_read_requires_billing_project(#[case] resolving: bool) {
    let mut server = Server::new_async().await;
    let missing = server
        .mock("GET", "/storage/v1/b/bucket/o/object")
        .match_query(Matcher::Exact("alt=media".to_string()))
        .with_status(400)
        .with_body(r#"{"error":{"code":400,"message":"Bucket is requester pays bucket but no user project provided.","errors":[{"reason":"userProjectMissing"}]}}"#)
        .create_async()
        .await;
    let billed = server
        .mock("GET", "/storage/v1/b/bucket/o/object")
        .match_query(Matcher::Exact(
            "alt=media&userProject=billing-project".to_string(),
        ))
        .with_body("iceberg-gcs")
        .create_async()
        .await;

    let error = file_io(&server.url(), resolving, None)
        .new_input("gs://bucket/object")
        .unwrap()
        .read()
        .await
        .unwrap_err();
    assert!(format!("{error:?}").contains("userProjectMissing"));
    let io = file_io(&server.url(), resolving, Some("billing-project"));
    let io = FileIO::deserialize_all(&io.serialize_all().unwrap()).unwrap();
    assert_eq!(
        io.new_input("gs://bucket/object")
            .unwrap()
            .read()
            .await
            .unwrap(),
        Bytes::from_static(b"iceberg-gcs")
    );
    missing.assert_async().await;
    billed.assert_async().await;
}

#[rstest]
#[case(false, None)]
#[case(true, None)]
#[case(false, Some("billing-project"))]
#[case(true, Some("billing-project"))]
#[tokio::test]
async fn test_gcs_write_billing_project(#[case] resolving: bool, #[case] project: Option<&str>) {
    let mut server = Server::new_async().await;
    let query = match project {
        Some(project) => format!("uploadType=media&name=object&userProject={project}"),
        None => "uploadType=media&name=object".to_string(),
    };
    let write = server
        .mock("POST", "/upload/storage/v1/b/bucket/o")
        .match_query(Matcher::Exact(query))
        .match_body("iceberg-gcs")
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"{"name":"object","bucket":"bucket","size":"11","generation":"1"}"#)
        .create_async()
        .await;
    file_io(&server.url(), resolving, project)
        .new_output("gs://bucket/object")
        .unwrap()
        .write(Bytes::from_static(b"iceberg-gcs"))
        .await
        .unwrap();
    write.assert_async().await;
}

#[rstest]
#[case(false)]
#[case(true)]
#[tokio::test]
async fn test_gcs_read_without_billing_project(#[case] resolving: bool) {
    let mut server = Server::new_async().await;
    let read = server
        .mock("GET", "/storage/v1/b/bucket/o/object")
        .match_query(Matcher::Exact("alt=media".to_string()))
        .with_body("ordinary-bucket")
        .create_async()
        .await;
    assert_eq!(
        file_io(&server.url(), resolving, None)
            .new_input("gs://bucket/object")
            .unwrap()
            .read()
            .await
            .unwrap(),
        Bytes::from_static(b"ordinary-bucket")
    );
    read.assert_async().await;
}
