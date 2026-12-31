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

//! Metadata log entries table: the metadata files retained in the table's
//! metadata log, plus the current one, with the snapshot that was current when
//! each file was written. Older files drop out of the log once it exceeds
//! `write.metadata.previous-versions-max`.
//!
//! Java's `properties` column is left out. Filling it means reading every
//! logged metadata file, and `scan` has no projection to skip that work.
//!
//! References:
//! - <https://github.com/apache/iceberg/blob/206375bc0f1b234bee70fab2ca8e4effbe51391b/core/src/main/java/org/apache/iceberg/MetadataLogEntriesTable.java>
//! - <https://github.com/apache/iceberg/blob/206375bc0f1b234bee70fab2ca8e4effbe51391b/core/src/main/java/org/apache/iceberg/util/SnapshotUtil.java#L335-L347>

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_array::builder::{PrimitiveBuilder, StringBuilder};
use arrow_array::types::{Int32Type, Int64Type, TimestampMicrosecondType};
use futures::{StreamExt, stream};

use crate::Result;
use crate::arrow::{UTC_TIME_ZONE, schema_to_arrow_schema};
use crate::scan::ArrowRecordBatchStream;
use crate::spec::{NestedField, PrimitiveType, Type};
use crate::table::Table;
use crate::util::snapshot::snapshot_id_as_of_time;

/// Metadata log entries table.
pub struct MetadataLogEntriesTable<'a> {
    table: &'a Table,
}

impl<'a> MetadataLogEntriesTable<'a> {
    pub(crate) fn new(table: &'a Table) -> Self {
        Self { table }
    }

    /// Returns the iceberg schema of the metadata log entries table.
    pub fn schema(&self) -> crate::spec::Schema {
        let fields = vec![
            NestedField::required(1, "timestamp", Type::Primitive(PrimitiveType::Timestamptz)),
            NestedField::required(2, "file", Type::Primitive(PrimitiveType::String)),
            NestedField::optional(
                3,
                "latest_snapshot_id",
                Type::Primitive(PrimitiveType::Long),
            ),
            NestedField::optional(4, "latest_schema_id", Type::Primitive(PrimitiveType::Int)),
            NestedField::optional(
                5,
                "latest_sequence_number",
                Type::Primitive(PrimitiveType::Long),
            ),
        ];
        crate::spec::Schema::builder()
            .with_fields(fields.into_iter().map(|f| f.into()))
            .build()
            .unwrap()
    }

    /// Scans the metadata log entries table.
    ///
    /// Yields one row per metadata log entry, followed by a row for the current
    /// metadata file. A table without a metadata location (for example one built
    /// from in-memory metadata) has no current metadata file, so that last row is
    /// omitted.
    pub async fn scan(&self) -> Result<ArrowRecordBatchStream> {
        let schema = schema_to_arrow_schema(&self.schema())?;
        let metadata = self.table.metadata_ref();

        let mut timestamp =
            PrimitiveBuilder::<TimestampMicrosecondType>::new().with_timezone(UTC_TIME_ZONE);
        let mut file = StringBuilder::new();
        let mut latest_snapshot_id = PrimitiveBuilder::<Int64Type>::new();
        let mut latest_schema_id = PrimitiveBuilder::<Int32Type>::new();
        let mut latest_sequence_number = PrimitiveBuilder::<Int64Type>::new();

        let current_entry = self
            .table
            .metadata_location()
            .map(|location| (metadata.last_updated_ms(), location));
        let entries = metadata
            .metadata_log()
            .iter()
            .map(|entry| (entry.timestamp_ms, entry.metadata_file.as_str()))
            .chain(current_entry);

        for (timestamp_ms, metadata_file) in entries {
            // No snapshot-log entry at or before this time: the file predates the
            // first snapshot, or snapshot expiration trimmed the log past it.
            let snapshot_id = snapshot_id_as_of_time(&metadata, timestamp_ms).ok();
            let snapshot = snapshot_id.and_then(|id| metadata.snapshot_by_id(id));

            timestamp.append_value(timestamp_ms.saturating_mul(1000)); // ms -> µs
            file.append_value(metadata_file);
            latest_snapshot_id.append_option(snapshot_id);
            latest_schema_id.append_option(snapshot.and_then(|s| s.schema_id()));
            latest_sequence_number.append_option(snapshot.map(|s| s.sequence_number()));
        }

        let batch = RecordBatch::try_new(Arc::new(schema), vec![
            Arc::new(timestamp.finish()),
            Arc::new(file.finish()),
            Arc::new(latest_snapshot_id.finish()),
            Arc::new(latest_schema_id.finish()),
            Arc::new(latest_sequence_number.finish()),
        ])?;

        Ok(stream::iter(vec![Ok(batch)]).boxed())
    }
}

#[cfg(test)]
mod tests {
    use expect_test::expect;
    use futures::TryStreamExt;

    use crate::TableIdent;
    use crate::io::FileIO;
    use crate::spec::TableMetadata;
    use crate::table::Table;
    use crate::test_utils::{check_record_batches, test_runtime};

    const CURRENT_METADATA_LOCATION: &str = "s3://bucket/test/location/metadata/v4.json";

    fn table_from_metadata_json(metadata_json: &str, metadata_location: Option<&str>) -> Table {
        let metadata = serde_json::from_str::<TableMetadata>(metadata_json).unwrap();
        let mut builder = Table::builder()
            .metadata(metadata)
            .identifier(TableIdent::from_strs(["db", "metadata_log_entries"]).unwrap())
            .file_io(FileIO::new_with_fs())
            .runtime(test_runtime());
        if let Some(location) = metadata_location {
            builder = builder.metadata_location(location);
        }
        builder.build().unwrap()
    }

    /// Each logged file resolves the snapshot that was current at its timestamp.
    /// v1 was written while S1 was current, but expiring S99 removed S1's
    /// snapshot-log entry, so v1 resolves no snapshot. v2 sees S99, which the
    /// snapshot log still names but which has expired, so only its id is known.
    /// v3 sees S2, whose schema differs from the current one. The current file
    /// comes last, stamped with `last-updated-ms`.
    #[tokio::test]
    async fn test_metadata_log_entries_table() {
        let metadata_json = r#"{
            "format-version": 2,
            "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
            "location": "s3://bucket/test/location",
            "last-sequence-number": 3,
            "last-updated-ms": 1600000000000,
            "last-column-id": 2,
            "current-schema-id": 1,
            "schemas": [
                {"type": "struct", "schema-id": 0, "fields": [{"id": 1, "name": "x", "required": true, "type": "long"}]},
                {"type": "struct", "schema-id": 1, "fields": [{"id": 1, "name": "x", "required": true, "type": "long"}, {"id": 2, "name": "y", "required": false, "type": "long"}]}
            ],
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "last-partition-id": 999,
            "default-sort-order-id": 0,
            "sort-orders": [{"order-id": 0, "fields": []}],
            "properties": {},
            "current-snapshot-id": 3,
            "snapshots": [
                {
                    "snapshot-id": 1,
                    "timestamp-ms": 1500000000000,
                    "sequence-number": 1,
                    "summary": {"operation": "append"},
                    "manifest-list": "s3://bucket/metadata/snap-1.avro",
                    "schema-id": 0
                },
                {
                    "snapshot-id": 2,
                    "timestamp-ms": 1555100955770,
                    "sequence-number": 2,
                    "summary": {"operation": "append"},
                    "manifest-list": "s3://bucket/metadata/snap-2.avro",
                    "schema-id": 0
                },
                {
                    "snapshot-id": 3,
                    "parent-snapshot-id": 2,
                    "timestamp-ms": 1600000000000,
                    "sequence-number": 3,
                    "summary": {"operation": "append"},
                    "manifest-list": "s3://bucket/metadata/snap-3.avro",
                    "schema-id": 1
                }
            ],
            "snapshot-log": [
                {"snapshot-id": 99, "timestamp-ms": 1515100955770},
                {"snapshot-id": 2, "timestamp-ms": 1555100955770},
                {"snapshot-id": 3, "timestamp-ms": 1600000000000}
            ],
            "metadata-log": [
                {"metadata-file": "s3://bucket/test/location/metadata/v1.json", "timestamp-ms": 1500000000000},
                {"metadata-file": "s3://bucket/test/location/metadata/v2.json", "timestamp-ms": 1515100955770},
                {"metadata-file": "s3://bucket/test/location/metadata/v3.json", "timestamp-ms": 1555100955770}
            ],
            "refs": {"main": {"snapshot-id": 3, "type": "branch"}}
        }"#;

        let table = table_from_metadata_json(metadata_json, Some(CURRENT_METADATA_LOCATION));

        let batch_stream = table.inspect().metadata_log_entries().scan().await.unwrap();

        check_record_batches(
            batch_stream.try_collect::<Vec<_>>().await.unwrap(),
            expect![[r#"
                Field { "timestamp": Timestamp(µs, "+00:00"), metadata: {"PARQUET:field_id": "1"} },
                Field { "file": Utf8, metadata: {"PARQUET:field_id": "2"} },
                Field { "latest_snapshot_id": nullable Int64, metadata: {"PARQUET:field_id": "3"} },
                Field { "latest_schema_id": nullable Int32, metadata: {"PARQUET:field_id": "4"} },
                Field { "latest_sequence_number": nullable Int64, metadata: {"PARQUET:field_id": "5"} }"#]],
            expect![[r#"
                timestamp: PrimitiveArray<Timestamp(µs, "+00:00")>
                [
                  2017-07-14T02:40:00+00:00,
                  2018-01-04T21:22:35.770+00:00,
                  2019-04-12T20:29:15.770+00:00,
                  2020-09-13T12:26:40+00:00,
                ],
                file: StringArray
                [
                  "s3://bucket/test/location/metadata/v1.json",
                  "s3://bucket/test/location/metadata/v2.json",
                  "s3://bucket/test/location/metadata/v3.json",
                  "s3://bucket/test/location/metadata/v4.json",
                ],
                latest_snapshot_id: PrimitiveArray<Int64>
                [
                  null,
                  99,
                  2,
                  3,
                ],
                latest_schema_id: PrimitiveArray<Int32>
                [
                  null,
                  null,
                  0,
                  1,
                ],
                latest_sequence_number: PrimitiveArray<Int64>
                [
                  null,
                  null,
                  2,
                  3,
                ]"#]],
            &[],
            None,
        );
    }

    /// A table whose metadata log is empty lists only its current metadata file.
    #[tokio::test]
    async fn test_metadata_log_entries_table_with_empty_metadata_log() {
        let metadata_json = r#"{
            "format-version": 2,
            "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
            "location": "s3://bucket/test/location",
            "last-sequence-number": 1,
            "last-updated-ms": 1515100955770,
            "last-column-id": 1,
            "current-schema-id": 0,
            "schemas": [
                {"type": "struct", "schema-id": 0, "fields": [{"id": 1, "name": "x", "required": true, "type": "long"}]}
            ],
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "last-partition-id": 999,
            "default-sort-order-id": 0,
            "sort-orders": [{"order-id": 0, "fields": []}],
            "properties": {},
            "current-snapshot-id": 1,
            "snapshots": [
                {
                    "snapshot-id": 1,
                    "timestamp-ms": 1515100955770,
                    "sequence-number": 1,
                    "summary": {"operation": "append"},
                    "manifest-list": "s3://bucket/metadata/snap-1.avro",
                    "schema-id": 0
                }
            ],
            "snapshot-log": [
                {"snapshot-id": 1, "timestamp-ms": 1515100955770}
            ],
            "metadata-log": [],
            "refs": {"main": {"snapshot-id": 1, "type": "branch"}}
        }"#;

        let table = table_from_metadata_json(metadata_json, Some(CURRENT_METADATA_LOCATION));

        let batch_stream = table.inspect().metadata_log_entries().scan().await.unwrap();

        check_record_batches(
            batch_stream.try_collect::<Vec<_>>().await.unwrap(),
            expect![[r#"
                Field { "timestamp": Timestamp(µs, "+00:00"), metadata: {"PARQUET:field_id": "1"} },
                Field { "file": Utf8, metadata: {"PARQUET:field_id": "2"} },
                Field { "latest_snapshot_id": nullable Int64, metadata: {"PARQUET:field_id": "3"} },
                Field { "latest_schema_id": nullable Int32, metadata: {"PARQUET:field_id": "4"} },
                Field { "latest_sequence_number": nullable Int64, metadata: {"PARQUET:field_id": "5"} }"#]],
            expect![[r#"
                timestamp: PrimitiveArray<Timestamp(µs, "+00:00")>
                [
                  2018-01-04T21:22:35.770+00:00,
                ],
                file: StringArray
                [
                  "s3://bucket/test/location/metadata/v4.json",
                ],
                latest_snapshot_id: PrimitiveArray<Int64>
                [
                  1,
                ],
                latest_schema_id: PrimitiveArray<Int32>
                [
                  0,
                ],
                latest_sequence_number: PrimitiveArray<Int64>
                [
                  1,
                ]"#]],
            &[],
            None,
        );
    }

    /// Without any snapshot, no metadata file has a snapshot to report, so every
    /// row, the current file's included, leaves the `latest_*` fields null.
    #[tokio::test]
    async fn test_metadata_log_entries_table_without_snapshots() {
        let metadata_json = r#"{
            "format-version": 2,
            "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
            "location": "s3://bucket/test/location",
            "last-sequence-number": 0,
            "last-updated-ms": 1515100955770,
            "last-column-id": 1,
            "current-schema-id": 0,
            "schemas": [
                {"type": "struct", "schema-id": 0, "fields": [{"id": 1, "name": "x", "required": true, "type": "long"}]}
            ],
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "last-partition-id": 999,
            "default-sort-order-id": 0,
            "sort-orders": [{"order-id": 0, "fields": []}],
            "properties": {},
            "current-snapshot-id": -1,
            "snapshots": [],
            "snapshot-log": [],
            "metadata-log": [
                {"metadata-file": "s3://bucket/test/location/metadata/v1.json", "timestamp-ms": 1500000000000}
            ],
            "refs": {}
        }"#;

        let table = table_from_metadata_json(metadata_json, Some(CURRENT_METADATA_LOCATION));

        let batch_stream = table.inspect().metadata_log_entries().scan().await.unwrap();

        check_record_batches(
            batch_stream.try_collect::<Vec<_>>().await.unwrap(),
            expect![[r#"
                Field { "timestamp": Timestamp(µs, "+00:00"), metadata: {"PARQUET:field_id": "1"} },
                Field { "file": Utf8, metadata: {"PARQUET:field_id": "2"} },
                Field { "latest_snapshot_id": nullable Int64, metadata: {"PARQUET:field_id": "3"} },
                Field { "latest_schema_id": nullable Int32, metadata: {"PARQUET:field_id": "4"} },
                Field { "latest_sequence_number": nullable Int64, metadata: {"PARQUET:field_id": "5"} }"#]],
            expect![[r#"
                timestamp: PrimitiveArray<Timestamp(µs, "+00:00")>
                [
                  2017-07-14T02:40:00+00:00,
                  2018-01-04T21:22:35.770+00:00,
                ],
                file: StringArray
                [
                  "s3://bucket/test/location/metadata/v1.json",
                  "s3://bucket/test/location/metadata/v4.json",
                ],
                latest_snapshot_id: PrimitiveArray<Int64>
                [
                  null,
                  null,
                ],
                latest_schema_id: PrimitiveArray<Int32>
                [
                  null,
                  null,
                ],
                latest_sequence_number: PrimitiveArray<Int64>
                [
                  null,
                  null,
                ]"#]],
            &[],
            None,
        );
    }

    /// A table built without a metadata location has no current metadata file to
    /// list, so only the logged files appear.
    #[tokio::test]
    async fn test_metadata_log_entries_table_without_metadata_location() {
        let metadata_json = r#"{
            "format-version": 2,
            "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
            "location": "s3://bucket/test/location",
            "last-sequence-number": 1,
            "last-updated-ms": 1555100955770,
            "last-column-id": 1,
            "current-schema-id": 0,
            "schemas": [
                {"type": "struct", "schema-id": 0, "fields": [{"id": 1, "name": "x", "required": true, "type": "long"}]}
            ],
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "last-partition-id": 999,
            "default-sort-order-id": 0,
            "sort-orders": [{"order-id": 0, "fields": []}],
            "properties": {},
            "current-snapshot-id": 1,
            "snapshots": [
                {
                    "snapshot-id": 1,
                    "timestamp-ms": 1515100955770,
                    "sequence-number": 1,
                    "summary": {"operation": "append"},
                    "manifest-list": "s3://bucket/metadata/snap-1.avro",
                    "schema-id": 0
                }
            ],
            "snapshot-log": [
                {"snapshot-id": 1, "timestamp-ms": 1515100955770}
            ],
            "metadata-log": [
                {"metadata-file": "s3://bucket/test/location/metadata/v1.json", "timestamp-ms": 1515100955770}
            ],
            "refs": {"main": {"snapshot-id": 1, "type": "branch"}}
        }"#;

        let table = table_from_metadata_json(metadata_json, None);

        let batch_stream = table.inspect().metadata_log_entries().scan().await.unwrap();

        check_record_batches(
            batch_stream.try_collect::<Vec<_>>().await.unwrap(),
            expect![[r#"
                Field { "timestamp": Timestamp(µs, "+00:00"), metadata: {"PARQUET:field_id": "1"} },
                Field { "file": Utf8, metadata: {"PARQUET:field_id": "2"} },
                Field { "latest_snapshot_id": nullable Int64, metadata: {"PARQUET:field_id": "3"} },
                Field { "latest_schema_id": nullable Int32, metadata: {"PARQUET:field_id": "4"} },
                Field { "latest_sequence_number": nullable Int64, metadata: {"PARQUET:field_id": "5"} }"#]],
            expect![[r#"
                timestamp: PrimitiveArray<Timestamp(µs, "+00:00")>
                [
                  2018-01-04T21:22:35.770+00:00,
                ],
                file: StringArray
                [
                  "s3://bucket/test/location/metadata/v1.json",
                ],
                latest_snapshot_id: PrimitiveArray<Int64>
                [
                  1,
                ],
                latest_schema_id: PrimitiveArray<Int32>
                [
                  0,
                ],
                latest_sequence_number: PrimitiveArray<Int64>
                [
                  1,
                ]"#]],
            &[],
            None,
        );
    }
}
