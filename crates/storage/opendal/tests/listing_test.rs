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
use iceberg::io::{DirectoryEntry, FileIOBuilder};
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
    for recursive in [false, true] {
        let mut actual: Vec<_> = io
            .list_prefix("memory://table", recursive)
            .await
            .unwrap()
            .map_ok(|entry| match entry {
                DirectoryEntry::File(file) => (file.location, Some(file.size)),
                DirectoryEntry::Directory { location } => (location, None),
            })
            .try_collect()
            .await
            .unwrap();
        actual.sort();
        let second = if recursive {
            ("memory://table/nested/b".to_owned(), Some(4))
        } else {
            ("memory://table/nested/".to_owned(), None)
        };
        assert_eq!(actual, vec![
            ("memory://table/a".to_owned(), Some(4)),
            second
        ]);
    }
}

#[tokio::test]
async fn resolving_listing_honors_client_configuration() {
    let io = FileIOBuilder::new(Arc::new(OpenDalResolvingStorageFactory::default()))
        .with_prop("opendal.io-timeout-ms", "0")
        .build();
    assert!(io.list_prefix("memory://table", true).await.is_err());
}
