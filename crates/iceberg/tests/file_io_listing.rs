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
use iceberg::io::{DirectoryEntry, FileIO, FileInfo};

fn location(entry: &DirectoryEntry) -> &str {
    match entry {
        DirectoryEntry::File(file) => &file.location,
        DirectoryEntry::Directory { location } => location,
    }
}

#[tokio::test]
async fn memory_listing_supports_recursive_and_delimited_results() {
    let io = FileIO::new_with_memory();
    for path in [
        "memory://table/a",
        "memory://table/nested/b",
        "memory://table/nested/c",
        "memory://table-other/ignored",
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
            .try_collect()
            .await
            .unwrap();
        actual.sort_by(|a, b| location(a).cmp(location(b)));
        let mut expected = vec![DirectoryEntry::File(FileInfo {
            location: "memory://table/a".to_owned(),
            size: 4,
            last_modified_millis: None,
        })];
        if recursive {
            for name in ["b", "c"] {
                expected.push(DirectoryEntry::File(FileInfo {
                    location: format!("memory://table/nested/{name}"),
                    size: 4,
                    last_modified_millis: None,
                }));
            }
        } else {
            expected.push(DirectoryEntry::Directory {
                location: "memory://table/nested/".to_owned(),
            });
        }
        assert_eq!(actual, expected);
    }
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
        for recursive in [false, true] {
            let mut actual: Vec<_> = io
                .list_prefix(&prefix, recursive)
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            actual.sort_by(|a, b| location(a).cmp(location(b)));
            let mut expected = vec![DirectoryEntry::Directory {
                location: format!("{prefix}/nested/"),
            }];
            if recursive {
                expected.push(DirectoryEntry::File(FileInfo {
                    location: format!("{prefix}/nested/file"),
                    size: 4,
                    last_modified_millis: Some(0),
                }));
            }
            assert_eq!(actual, expected);
        }
    }
    assert!(
        io.list_prefix(directory.path().join("missing").to_str().unwrap(), true)
            .await
            .is_err()
    );
}
