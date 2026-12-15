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

use std::sync::Arc;

use bytes::Bytes;
use futures::TryStreamExt;
use iceberg::io::FileIOBuilder;
use iceberg_storage_opendal::OpenDalResolvingStorageFactory;

#[tokio::test]
async fn listing_reuses_the_configured_resolving_backend() {
    let io = FileIOBuilder::new(Arc::new(OpenDalResolvingStorageFactory::default()))
        .with_prop("opendal.io-timeout-ms", "5000")
        .build();
    for path in [
        "memory://table/a",
        "memory://table/nested/b",
        "memory://table-other/c",
    ] {
        io.new_output(path)
            .unwrap()
            .write(Bytes::from_static(b"data"))
            .await
            .unwrap();
    }
    let mut actual: Vec<_> = io
        .list_prefix("memory://table")
        .await
        .unwrap()
        .map_ok(|entry| (entry.location, entry.size))
        .try_collect()
        .await
        .unwrap();
    actual.sort();
    assert_eq!(actual, vec![
        ("memory://table/a".to_owned(), 4),
        ("memory://table/nested/b".to_owned(), 4)
    ]);
}

#[tokio::test]
async fn resolving_listing_honors_client_configuration() {
    let io = FileIOBuilder::new(Arc::new(OpenDalResolvingStorageFactory::default()))
        .with_prop("opendal.io-timeout-ms", "0")
        .build();
    assert!(io.list_prefix("memory://table").await.is_err());
}
