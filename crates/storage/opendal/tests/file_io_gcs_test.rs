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

//! Integration tests for FileIO Google Cloud Storage (GCS).
//!
//! These tests assume Docker containers are started externally via `make docker-up`.

#[cfg(feature = "opendal-gcs")]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use bytes::Bytes;
    use futures::TryStreamExt;
    use iceberg::io::{DirectoryEntry, FileIO, FileIOBuilder, GCS_NO_AUTH, GCS_SERVICE_HOST};
    use iceberg_storage_opendal::OpenDalStorageFactory;
    use iceberg_test_utils::{get_gcs_endpoint, set_up};

    static FAKE_GCS_BUCKET: &str = "test-bucket";

    async fn get_file_io_gcs() -> FileIO {
        set_up();

        let gcs_endpoint = get_gcs_endpoint();

        // A bucket must exist for FileIO
        create_bucket(FAKE_GCS_BUCKET, &gcs_endpoint).await.unwrap();

        FileIOBuilder::new(Arc::new(OpenDalStorageFactory::Gcs))
            .with_props(vec![
                (GCS_SERVICE_HOST, gcs_endpoint),
                (GCS_NO_AUTH, "true".to_string()),
            ])
            .build()
    }

    fn roundtrip_file_io(file_io: &FileIO) -> FileIO {
        let serialized = file_io.serialize_all().unwrap();
        FileIO::deserialize_all(&serialized).unwrap()
    }

    #[tokio::test]
    async fn test_file_io_gcs_serialization_roundtrip() {
        let file_io = roundtrip_file_io(&get_file_io_gcs().await);
        let path = format!("{}/serialization-roundtrip", get_gs_path());

        let _ = file_io.delete(&path).await;
        file_io
            .new_output(&path)
            .unwrap()
            .write(Bytes::from_static(b"roundtrip"))
            .await
            .unwrap();
        assert_eq!(
            file_io.new_input(&path).unwrap().read().await.unwrap(),
            Bytes::from_static(b"roundtrip")
        );
        file_io.delete(&path).await.unwrap();
        assert!(!file_io.exists(&path).await.unwrap());
    }

    // Create a bucket against the emulated GCS storage server.
    async fn create_bucket(name: &str, server_endpoint: &str) -> anyhow::Result<()> {
        let mut bucket_data = HashMap::new();
        bucket_data.insert("name", name);

        let client = reqwest::Client::new();
        let endpoint = format!("{server_endpoint}/storage/v1/b");
        client.post(endpoint).json(&bucket_data).send().await?;
        Ok(())
    }

    fn get_gs_path() -> String {
        format!("gs://{FAKE_GCS_BUCKET}")
    }

    #[tokio::test]
    async fn gcs_exists() {
        let file_io = get_file_io_gcs().await;
        assert!(file_io.exists(format!("{}/", get_gs_path())).await.unwrap());
    }

    #[tokio::test]
    async fn gcs_write() {
        let gs_file = format!("{}/write-file", get_gs_path());
        let file_io = get_file_io_gcs().await;
        let output = file_io.new_output(&gs_file).unwrap();
        output
            .write(Bytes::from_static(b"iceberg-gcs!"))
            .await
            .expect("Write to test output file");
        assert!(file_io.exists(gs_file).await.unwrap())
    }

    #[tokio::test]
    async fn gcs_read() {
        let gs_file = format!("{}/read-gcs", get_gs_path());
        let file_io = get_file_io_gcs().await;
        let output = file_io.new_output(&gs_file).unwrap();
        output
            .write(Bytes::from_static(b"iceberg!"))
            .await
            .expect("Write to test output file");
        assert!(file_io.exists(&gs_file).await.unwrap());

        let input = file_io.new_input(gs_file).unwrap();
        assert_eq!(input.read().await.unwrap(), Bytes::from_static(b"iceberg!"));
    }
    #[tokio::test]
    async fn test_file_io_gcs_listing() {
        let file_io = get_file_io_gcs().await;
        let root = format!("{}/listing", get_gs_path());
        let sibling = format!("{root}-other");
        file_io.delete_prefix(&root).await.unwrap();
        for (path, data) in [
            (format!("{root}/a"), "data"),
            (format!("{root}/nested/b"), "more-data"),
            (format!("{sibling}/ignored"), "ignored"),
        ] {
            file_io
                .new_output(path)
                .unwrap()
                .write(Bytes::from(data))
                .await
                .unwrap();
        }
        for prefix in [root.clone(), format!("{root}/")] {
            for recursive in [false, true] {
                let mut entries: Vec<_> = file_io
                    .list_prefix(&prefix, recursive)
                    .await
                    .unwrap()
                    .map_ok(|entry| match entry {
                        DirectoryEntry::File(file) => (
                            file.location,
                            Some((file.size, file.last_modified_millis.is_some())),
                        ),
                        DirectoryEntry::Directory { location } => (location, None),
                    })
                    .try_collect()
                    .await
                    .unwrap();
                entries.sort();
                let second = if recursive {
                    (format!("{root}/nested/b"), Some((9, true)))
                } else {
                    (format!("{root}/nested/"), None)
                };
                assert_eq!(entries, vec![
                    (format!("{root}/a"), Some((4, true))),
                    second
                ]);
            }
        }
        file_io.delete_prefix(root).await.unwrap();
        file_io.delete_prefix(sibling).await.unwrap();
    }
}
