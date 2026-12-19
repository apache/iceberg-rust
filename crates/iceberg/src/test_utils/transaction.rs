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

use std::collections::HashMap;

use crate::error::Result;
use crate::spec::{
    DataContentType, DataFile, DataFileBuilder, DataFileFormat, Literal, MAIN_BRANCH, SnapshotRef,
    SnapshotReference, SnapshotRetention, Struct,
};
use crate::table::Table;
use crate::transaction::snapshot::simple::{AppendIntent, SimpleSnapshotProducer};
use crate::transaction::{ActionCommit, Transaction, TransactionAction};

/// Runs a single commit attempt of an action with fresh state.
pub(crate) async fn commit_with_fresh_state<A: TransactionAction>(
    action: A,
    table: &Table,
) -> Result<ActionCommit> {
    let mut state = action.new_state();
    action.commit(&mut state, table).await
}

pub(crate) fn data_file(table: &Table, path: &str, record_count: u64) -> DataFile {
    DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path(path.to_string())
        .file_format(DataFileFormat::Parquet)
        .file_size_in_bytes(100)
        .record_count(record_count)
        .partition_spec_id(table.metadata().default_partition_spec_id())
        .partition(Struct::from_iter([Some(Literal::long(300))]))
        .build()
        .unwrap()
}

pub(crate) fn delete_file(table: &Table, path: &str) -> DataFile {
    DataFileBuilder::default()
        .content(DataContentType::PositionDeletes)
        .file_path(path.to_string())
        .file_format(DataFileFormat::Parquet)
        .file_size_in_bytes(50)
        .record_count(1)
        .partition_spec_id(table.metadata().default_partition_spec_id())
        .partition(Struct::from_iter([Some(Literal::long(300))]))
        .build()
        .unwrap()
}

/// A deletion vector for `data_path`: one blob of a Puffin file, located
/// by offset and size.
pub(crate) fn deletion_vector(table: &Table, path: &str, data_path: &str, offset: i64) -> DataFile {
    DataFileBuilder::default()
        .content(DataContentType::PositionDeletes)
        .file_path(path.to_string())
        .file_format(DataFileFormat::Puffin)
        .file_size_in_bytes(200)
        .record_count(1)
        .partition_spec_id(table.metadata().default_partition_spec_id())
        .partition(Struct::from_iter([Some(Literal::long(300))]))
        .referenced_data_file(Some(data_path.to_string()))
        .content_offset(Some(offset))
        .content_size_in_bytes(Some(10))
        .build()
        .unwrap()
}

pub(crate) fn equality_delete_file(table: &Table, path: &str) -> DataFile {
    DataFileBuilder::default()
        .content(DataContentType::EqualityDeletes)
        .file_path(path.to_string())
        .file_format(DataFileFormat::Parquet)
        .file_size_in_bytes(50)
        .record_count(1)
        .partition_spec_id(table.metadata().default_partition_spec_id())
        .partition(Struct::from_iter([Some(Literal::long(300))]))
        .equality_ids(Some(vec![1]))
        .build()
        .unwrap()
}

/// Commits `data_files` to `table` through a fresh producer, returning the
/// table with every update applied, as `TableCommit::apply` would.
pub(crate) async fn append_to(table: &Table, data_files: Vec<DataFile>) -> Table {
    let mut producer = SimpleSnapshotProducer::new(AppendIntent {
        commit_uuid: None,
        snapshot_properties: HashMap::new(),
        data_files,
    });
    let updates = producer.apply(table).await.unwrap().take_updates();
    Transaction::update_table_metadata(table.clone(), &updates).unwrap()
}

/// Returns `table` with `snapshot` added and set as current, as a local
/// `TableCommit::apply` would.
pub(crate) fn with_snapshot(table: &Table, snapshot: SnapshotRef) -> Table {
    let metadata = table
        .metadata()
        .clone()
        .into_builder(None)
        .add_snapshot(snapshot.as_ref().clone())
        .unwrap()
        .set_ref(
            MAIN_BRANCH,
            SnapshotReference::new(
                snapshot.snapshot_id(),
                SnapshotRetention::branch(None, None, None),
            ),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
    table
        .clone()
        .into_builder()
        .metadata(metadata)
        .build()
        .unwrap()
}
