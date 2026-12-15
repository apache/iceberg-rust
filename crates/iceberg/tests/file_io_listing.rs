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

use bytes::Bytes;
use futures::TryStreamExt;
use iceberg::io::{FileIO, FileInfo};

#[tokio::test]
async fn memory_listing_preserves_paths_and_excludes_sibling_prefixes() {
    let io = FileIO::new_with_memory();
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
        .try_collect()
        .await
        .unwrap();
    actual.sort_by(|a, b| a.location.cmp(&b.location));
    assert_eq!(actual, vec![
        FileInfo {
            location: "memory://table/a".to_owned(),
            size: 4,
            last_modified_millis: None
        },
        FileInfo {
            location: "memory://table/nested/b".to_owned(),
            size: 4,
            last_modified_millis: None
        },
    ]);
}

#[tokio::test]
async fn filesystem_listing_preserves_uri_and_reports_metadata() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("table");
    std::fs::create_dir_all(root.join("nested")).unwrap();
    let path = root.join("nested/file");
    std::fs::write(&path, b"data").unwrap();
    std::fs::File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .set_times(std::fs::FileTimes::new().set_modified(std::time::UNIX_EPOCH))
        .unwrap();
    std::fs::create_dir(directory.path().join("table-other")).unwrap();
    std::fs::write(directory.path().join("table-other/ignored"), b"ignored").unwrap();
    let io = FileIO::new_with_fs();
    for prefix in [
        root.display().to_string(),
        format!("file:{}", root.display()),
        format!("file://{}", root.display()),
    ] {
        let actual: Vec<_> = io
            .list_prefix(&prefix)
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(actual, vec![FileInfo {
            location: format!("{prefix}/nested/file"),
            size: 4,
            last_modified_millis: Some(0)
        }]);
    }
    assert!(
        io.list_prefix(directory.path().join("missing").to_str().unwrap())
            .await
            .is_err()
    );
}
