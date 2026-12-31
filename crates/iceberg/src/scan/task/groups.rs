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

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;

use serde::{Deserialize, Serialize, Serializer};
use serde_with::skip_serializing_none;

use super::_serde::{partition_from_raw, partition_to_raw};
use super::{FileScanTask, FileScanTaskColumnStats, FileScanTaskDeleteFile};
use crate::error::invalid_data;
use crate::expr::BoundPredicate;
use crate::spec::{
    DataFileFormat, NameMapping, PartitionSpecRef, RawLiteral, SchemaRef, SortOrderRef, StructType,
};
use crate::{Error, Result};

/// Groups of file scan tasks, such as one group per partition of a distributed scan.
///
/// Serializes the fields that tasks have in common, such as the table schema, once per distinct
/// combination, and each distinct delete file once. Deserialized tasks with the same combination
/// share its schema in memory.
///
/// Serializing compares each task with every distinct combination so far. A scan plans few of
/// them, but if every task had its own predicate, for example, the schema would be written once
/// per task and the time to serialize would be quadratic in the number of tasks.
///
/// Like [`FileScanTask`], needs a serialization format that writes field names, because absent
/// fields are left out. Also like [`FileScanTask`], the serialized form includes the key metadata
/// of encrypted files, which holds the *plaintext* DEK for the standard encryption scheme.
#[derive(Debug, Deserialize)]
#[serde(try_from = "GroupsSerde")]
pub struct FileScanTaskGroups(Vec<Vec<FileScanTask>>);

impl FileScanTaskGroups {
    /// Creates groups from the tasks of each group.
    pub fn new(groups: Vec<Vec<FileScanTask>>) -> Self {
        Self(groups)
    }

    /// Returns the tasks of each group.
    pub fn groups(&self) -> &[Vec<FileScanTask>] {
        &self.0
    }
}

impl Serialize for FileScanTaskGroups {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where S: Serializer {
        GroupsSerde::try_from(self)
            .map_err(serde::ser::Error::custom)?
            .serialize(serializer)
    }
}

#[derive(Serialize, Deserialize)]
struct GroupsSerde<'a> {
    shared: Vec<SharedFields<'a>>,
    deletes: Vec<Cow<'a, FileScanTaskDeleteFile>>,
    groups: Vec<Vec<TaskSerde<'a>>>,
}

/// A task whose `shared` and `deletes` are indexes into those of [`GroupsSerde`].
#[derive(Serialize, Deserialize)]
struct TaskSerde<'a> {
    shared: usize,
    deletes: Vec<usize>,
    file: FileFields<'a>,
}

/// The fields of a [`FileScanTask`] that come from the scan and the table's metadata. Tasks
/// planned by one scan differ in them only by partition spec and sort order.
#[derive(PartialEq, Serialize, Deserialize)]
struct SharedFields<'a> {
    schema: SchemaRef,
    project_field_ids: Cow<'a, [i32]>,
    predicate: Option<Cow<'a, BoundPredicate>>,
    partition_spec: Option<PartitionSpecRef>,
    name_mapping: Option<Arc<NameMapping>>,
    unified_partition_type: Option<Arc<StructType>>,
    sort_order_id: Option<i32>,
    sort_order: Option<SortOrderRef>,
    case_sensitive: bool,
}

/// The fields of a [`FileScanTask`] that are specific to its data file.
#[skip_serializing_none]
#[derive(Serialize, Deserialize)]
struct FileFields<'a> {
    data_file_path: Cow<'a, str>,
    data_file_format: DataFileFormat,
    file_size_in_bytes: u64,
    start: u64,
    length: u64,
    record_count: Option<u64>,
    first_row_id: Option<i64>,
    data_sequence_number: Option<i64>,
    partition: Option<RawLiteral>,
    column_stats: Option<Cow<'a, FileScanTaskColumnStats>>,
    split_offsets: Option<Cow<'a, [u64]>>,
    key_metadata: Option<Cow<'a, [u8]>>,
}

impl<'a> TryFrom<&'a FileScanTaskGroups> for GroupsSerde<'a> {
    type Error = Error;

    fn try_from(value: &'a FileScanTaskGroups) -> Result<Self> {
        let mut shared = Vec::new();
        let mut deletes = DeleteFiles::default();
        let mut task_serde = |task: &'a FileScanTask| {
            Ok(TaskSerde {
                shared: index_of(&mut shared, task.into()),
                deletes: task.deletes.iter().map(|d| deletes.index_of(d)).collect(),
                file: task.try_into()?,
            })
        };
        let groups = value
            .0
            .iter()
            .map(|group| group.iter().map(&mut task_serde).collect())
            .collect::<Result<_>>()?;
        Ok(Self {
            shared,
            deletes: deletes.files,
            groups,
        })
    }
}

impl TryFrom<GroupsSerde<'_>> for FileScanTaskGroups {
    type Error = Error;

    fn try_from(value: GroupsSerde<'_>) -> Result<Self> {
        let GroupsSerde {
            shared,
            deletes,
            groups,
        } = value;
        let join_task = |task: TaskSerde<'_>| {
            let shared = get(&shared, task.shared, "shared fields")?;
            let deletes = task
                .deletes
                .into_iter()
                .map(|index| Ok(get(&deletes, index, "delete file")?.as_ref().clone()))
                .collect::<Result<_>>()?;
            join(shared, deletes, task.file)
        };
        groups
            .into_iter()
            .map(|group| group.into_iter().map(join_task).collect())
            .collect::<Result<_>>()
            .map(Self)
    }
}

impl<'a> From<&'a FileScanTask> for SharedFields<'a> {
    fn from(task: &'a FileScanTask) -> Self {
        Self {
            schema: task.schema.clone(),
            project_field_ids: Cow::Borrowed(&task.project_field_ids),
            predicate: task.predicate.as_ref().map(Cow::Borrowed),
            partition_spec: task.partition_spec.clone(),
            name_mapping: task.name_mapping.clone(),
            unified_partition_type: task.unified_partition_type.clone(),
            sort_order_id: task.sort_order_id,
            sort_order: task.sort_order.clone(),
            case_sensitive: task.case_sensitive,
        }
    }
}

impl<'a> TryFrom<&'a FileScanTask> for FileFields<'a> {
    type Error = Error;

    fn try_from(task: &'a FileScanTask) -> Result<Self> {
        Ok(Self {
            data_file_path: Cow::Borrowed(&task.data_file_path),
            data_file_format: task.data_file_format,
            file_size_in_bytes: task.file_size_in_bytes,
            start: task.start,
            length: task.length,
            record_count: task.record_count,
            first_row_id: task.first_row_id,
            data_sequence_number: task.data_sequence_number,
            partition: task
                .partition
                .as_ref()
                .map(|partition| {
                    partition_to_raw(partition, task.partition_spec.as_deref(), &task.schema)
                })
                .transpose()?,
            column_stats: task.column_stats.as_deref().map(Cow::Borrowed),
            split_offsets: task.split_offsets.as_deref().map(Cow::Borrowed),
            key_metadata: task.key_metadata.as_deref().map(Cow::Borrowed),
        })
    }
}

/// Builds a task from its parts. Names every field, which the builder doesn't require, so that
/// adding one to [`FileScanTask`] doesn't compile until it is handled here.
fn join(
    shared: &SharedFields<'_>,
    deletes: Vec<FileScanTaskDeleteFile>,
    file: FileFields<'_>,
) -> Result<FileScanTask> {
    let task = FileScanTask {
        file_size_in_bytes: file.file_size_in_bytes,
        start: file.start,
        length: file.length,
        record_count: file.record_count,
        first_row_id: file.first_row_id,
        data_sequence_number: file.data_sequence_number,
        data_file_path: file.data_file_path.into_owned(),
        data_file_format: file.data_file_format,
        schema: shared.schema.clone(),
        project_field_ids: shared.project_field_ids.to_vec(),
        predicate: shared.predicate.as_deref().cloned(),
        deletes,
        partition: file
            .partition
            .map(|raw| partition_from_raw(raw, shared.partition_spec.as_deref(), &shared.schema))
            .transpose()?,
        partition_spec: shared.partition_spec.clone(),
        name_mapping: shared.name_mapping.clone(),
        unified_partition_type: shared.unified_partition_type.clone(),
        sort_order_id: shared.sort_order_id,
        sort_order: shared.sort_order.clone(),
        column_stats: file.column_stats.map(|stats| Box::new(stats.into_owned())),
        split_offsets: file.split_offsets.map(Cow::into_owned),
        case_sensitive: shared.case_sensitive,
        key_metadata: file.key_metadata.map(|key| key.into_owned().into()),
    };
    task.validate()?;
    Ok(task)
}

/// Returns the index of `fields` in `shared`, adding them if absent. Searches linearly, because
/// a scan has few distinct shared fields.
fn index_of<'a>(shared: &mut Vec<SharedFields<'a>>, fields: SharedFields<'a>) -> usize {
    shared
        .iter()
        .position(|other| *other == fields)
        .unwrap_or_else(|| {
            shared.push(fields);
            shared.len() - 1
        })
}

/// Distinct delete files, with a map to find them by path and content offset. There can be as
/// many as data files, because each data file can have its own deletion vector.
#[derive(Default)]
struct DeleteFiles<'a> {
    files: Vec<Cow<'a, FileScanTaskDeleteFile>>,
    indexes: HashMap<(&'a str, Option<u64>), Vec<usize>>,
}

impl<'a> DeleteFiles<'a> {
    /// Returns the index of `file`, adding it if absent.
    fn index_of(&mut self, file: &'a FileScanTaskDeleteFile) -> usize {
        let key = (file.file_path.as_str(), file.content_offset);
        let candidates = self.indexes.entry(key).or_default();
        candidates
            .iter()
            .copied()
            .find(|&index| *self.files[index] == *file)
            .unwrap_or_else(|| {
                self.files.push(Cow::Borrowed(file));
                candidates.push(self.files.len() - 1);
                self.files.len() - 1
            })
    }
}

fn get<'t, T>(values: &'t [T], index: usize, name: &str) -> Result<&'t T> {
    values.get(index).ok_or_else(|| {
        invalid_data!(
            "FileScanTask {name} index {index} is out of range, only {} were serialized",
            values.len()
        )
    })
}

#[cfg(test)]
mod tests {
    use futures::TryStreamExt;
    use serde_json::{Value, json};

    use super::*;
    use crate::expr::Reference;
    use crate::scan::tests::{file_scan_task_with_all_optional_fields, serde_round_trip};
    use crate::spec::{Datum, Literal, PrimitiveLiteral, Struct};
    use crate::test_utils::scan::TableTestFixture;

    /// A task whose only optional fields are its partition and spec. Each call allocates its own
    /// schema and spec, so tasks are equal in them but share no memory.
    fn task(path: &str) -> FileScanTask {
        let task = file_scan_task_with_all_optional_fields();
        FileScanTask::builder()
            .with_data_file_path(path.to_string())
            .with_data_file_format(task.data_file_format)
            .with_file_size_in_bytes(task.file_size_in_bytes)
            .with_start(task.start)
            .with_length(task.length)
            .with_schema(task.schema)
            .with_project_field_ids(task.project_field_ids)
            .with_partition(task.partition)
            .with_partition_spec(task.partition_spec)
            .with_case_sensitive(task.case_sensitive)
            .build()
            .unwrap()
    }

    fn to_json(groups: &FileScanTaskGroups) -> Value {
        serde_json::to_value(groups).unwrap()
    }

    #[test]
    fn test_writes_distinct_shared_fields_once() {
        let groups = FileScanTaskGroups::new(vec![
            vec![task("a"), FileScanTask {
                case_sensitive: false,
                ..task("b")
            }],
            vec![],
            vec![FileScanTask {
                partition: Some(Struct::from_iter([None])),
                ..task("c")
            }],
        ]);

        let FileScanTask {
            schema,
            partition_spec,
            ..
        } = task("a");
        let shared = |case_sensitive| {
            json!({
                "schema": schema,
                "project_field_ids": [1],
                "predicate": null,
                "partition_spec": partition_spec,
                "name_mapping": null,
                "unified_partition_type": null,
                "sort_order_id": null,
                "sort_order": null,
                "case_sensitive": case_sensitive,
            })
        };
        let task = |path, partition_value, shared| {
            json!({
                "shared": shared,
                "deletes": [],
                "file": {
                    "data_file_path": path,
                    "data_file_format": "parquet",
                    "file_size_in_bytes": 123,
                    "start": 10,
                    "length": 100,
                    "partition": {"x": partition_value},
                },
            })
        };
        assert_eq!(
            to_json(&groups),
            json!({
                "shared": [shared(true), shared(false)],
                "deletes": [],
                "groups": [
                    [task("a", json!(42), 0), task("b", json!(42), 1)],
                    [],
                    [task("c", json!(null), 0)],
                ],
            })
        );
        assert_eq!(serde_round_trip(&groups).groups(), groups.groups());
    }

    #[test]
    fn test_writes_distinct_delete_files_once() {
        let delete = |content_offset, record_count| FileScanTaskDeleteFile {
            content_offset: Some(content_offset),
            record_count: Some(record_count),
            ..file_scan_task_with_all_optional_fields().deletes.remove(0)
        };
        let task = |deletes| FileScanTask {
            deletes,
            ..task("a")
        };
        let groups = FileScanTaskGroups::new(vec![
            vec![task(vec![delete(4, 1), delete(8, 1)])],
            vec![task(vec![delete(8, 2), delete(8, 1)])],
        ]);

        let json = to_json(&groups);

        assert_eq!(
            json["deletes"],
            json!([delete(4, 1), delete(8, 1), delete(8, 2)])
        );
        assert_eq!([0, 1].map(|group| &json["groups"][group][0]["deletes"]), [
            &json!([0, 1]),
            &json!([2, 1])
        ]);
        assert_eq!(serde_round_trip(&groups).groups(), groups.groups());
    }

    #[test]
    fn test_deserialized_tasks_share_fields_in_memory() {
        let task = file_scan_task_with_all_optional_fields;
        let groups = serde_round_trip(&FileScanTaskGroups::new(vec![vec![task()], vec![task()]]));

        let [a, b] = [0, 1].map(|group| &groups.groups()[group][0]);

        fn is_shared<T>(a: &Option<Arc<T>>, b: &Option<Arc<T>>) -> bool {
            a.as_ref()
                .zip(b.as_ref())
                .is_some_and(|(a, b)| Arc::ptr_eq(a, b))
        }
        assert!(Arc::ptr_eq(&a.schema, &b.schema));
        assert!(is_shared(&a.partition_spec, &b.partition_spec));
        assert!(is_shared(&a.name_mapping, &b.name_mapping));
        assert!(is_shared(
            &a.unified_partition_type,
            &b.unified_partition_type
        ));
        assert!(is_shared(&a.sort_order, &b.sort_order));
    }

    #[tokio::test]
    async fn test_files_planned_by_a_scan_share_fields_per_sort_order() {
        let mut fixture = TableTestFixture::new();
        fixture
            .setup_manifest_files_with_sort_order_ids([Some(3), None, Some(3), None])
            .await;
        let scan = fixture
            .table
            .scan()
            .with_filter(Reference::new("y").greater_than(Datum::long(0)))
            .build()
            .unwrap();
        let tasks = scan.plan_files().await.unwrap();
        let mut tasks: Vec<_> = tasks.try_collect().await.unwrap();
        tasks.sort_by(|a, b| a.data_file_path.cmp(&b.data_file_path));
        let groups = FileScanTaskGroups::new(vec![tasks]);

        let json = to_json(&groups);

        let shared: Vec<_> = json["groups"][0]
            .as_array()
            .unwrap()
            .iter()
            .map(|task| &task["shared"])
            .collect();
        assert_eq!(shared, [0, 1, 0, 1]);
        assert_eq!(serde_round_trip(&groups).groups(), groups.groups());
    }

    #[test]
    fn test_serialize_rejects_partition_values_out_of_range() {
        let groups = FileScanTaskGroups::new(vec![vec![FileScanTask {
            partition: Some(Struct::from_iter([Some(Literal::Primitive(
                PrimitiveLiteral::AboveMax,
            ))])),
            ..task("a")
        }]]);

        let error = serde_json::to_value(&groups).unwrap_err();

        assert_eq!(
            error.to_string(),
            "DataInvalid => Can't convert AboveMax or BelowMax"
        );
    }

    #[test]
    fn test_deserialize_rejects_malformed_tasks() {
        let json = to_json(&FileScanTaskGroups::new(vec![vec![task("a")]]));
        let error_with = |field: &str, value| {
            let mut json = json.clone();
            json["groups"][0][0][field] = value;
            serde_json::from_value::<FileScanTaskGroups>(json)
                .unwrap_err()
                .to_string()
        };
        let error_with_file = |field: &str, value| {
            let mut file = json["groups"][0][0]["file"].clone();
            file[field] = value;
            error_with("file", file)
        };

        assert_eq!(
            [
                error_with("shared", json!(1)),
                error_with("deletes", json!([0])),
                error_with_file("partition", json!(42)),
                error_with_file("split_offsets", json!([4, 123])),
            ],
            [
                "DataInvalid => FileScanTask shared fields index 1 is out of range, only 1 were serialized",
                "DataInvalid => FileScanTask delete file index 0 is out of range, only 0 were serialized",
                "DataInvalid => Unable to convert raw literal (long) fail convert to type struct<long> for: type mismatch",
                "DataInvalid => FileScanTask split offsets for a must be non-empty, strictly ascending, and below the file size 123, got [4, 123]",
            ]
        );
    }
}
