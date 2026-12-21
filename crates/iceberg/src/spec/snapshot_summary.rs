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

use itertools::Itertools;

use super::{DataContentType, DataFile, DataFileFormat, PartitionSpecRef};
use crate::error::invalid_data;
use crate::spec::{ManifestContentType, ManifestFile, Operation, SchemaRef, Summary};
use crate::{Error, ErrorKind, Result};

const ADDED_DATA_FILES: &str = "added-data-files";
const ADDED_DELETE_FILES: &str = "added-delete-files";
const ADDED_DVS: &str = "added-dvs";
const ADDED_EQUALITY_DELETES: &str = "added-equality-deletes";
const ADDED_FILE_SIZE: &str = "added-files-size";
const ADDED_POSITION_DELETES: &str = "added-position-deletes";
const ADDED_POSITION_DELETE_FILES: &str = "added-position-delete-files";
const ADDED_RECORDS: &str = "added-records";
const DELETED_DATA_FILES: &str = "deleted-data-files";
const DELETED_RECORDS: &str = "deleted-records";
const ADDED_EQUALITY_DELETE_FILES: &str = "added-equality-delete-files";
const REMOVED_DELETE_FILES: &str = "removed-delete-files";
const REMOVED_DVS: &str = "removed-dvs";
const REMOVED_EQUALITY_DELETES: &str = "removed-equality-deletes";
const REMOVED_EQUALITY_DELETE_FILES: &str = "removed-equality-delete-files";
const REMOVED_FILE_SIZE: &str = "removed-files-size";
const REMOVED_POSITION_DELETES: &str = "removed-position-deletes";
const REMOVED_POSITION_DELETE_FILES: &str = "removed-position-delete-files";
const TOTAL_EQUALITY_DELETES: &str = "total-equality-deletes";
const TOTAL_POSITION_DELETES: &str = "total-position-deletes";
const TOTAL_DATA_FILES: &str = "total-data-files";
const TOTAL_DELETE_FILES: &str = "total-delete-files";
const TOTAL_RECORDS: &str = "total-records";
const TOTAL_FILE_SIZE: &str = "total-files-size";
const CHANGED_PARTITION_COUNT_PROP: &str = "changed-partition-count";
const CHANGED_PARTITION_PREFIX: &str = "partitions.";
const ICEBERG_VERSION_PROP: &str = "iceberg-version";

/// `SnapshotSummaryCollector` collects and aggregates snapshot update metrics.
/// It gathers metrics about added or removed data files and manifests, and tracks
/// partition-specific updates.
#[derive(Default)]
pub struct SnapshotSummaryCollector {
    metrics: UpdateMetrics,
    partition_metrics: HashMap<String, UpdateMetrics>,
    max_changed_partitions_for_summaries: u64,
    properties: HashMap<String, String>,
    trust_partition_metrics: bool,
}

impl SnapshotSummaryCollector {
    /// Set properties for snapshot summary
    pub fn set(&mut self, key: &str, value: &str) {
        self.properties.insert(key.to_string(), value.to_string());
    }

    /// Sets the limit for including partition summaries. Summaries are not
    /// included if the number of partitions is exceeded.
    pub fn set_partition_summary_limit(&mut self, limit: u64) {
        self.max_changed_partitions_for_summaries = limit;
    }

    /// Adds a data file to the summary collector
    pub fn add_file(
        &mut self,
        data_file: &DataFile,
        schema: SchemaRef,
        partition_spec: PartitionSpecRef,
    ) {
        self.metrics.add_file(data_file);
        self.update_partition_metrics(schema, partition_spec, data_file, true);
    }

    /// Removes a data file from the summary collector
    pub fn remove_file(
        &mut self,
        data_file: &DataFile,
        schema: SchemaRef,
        partition_spec: PartitionSpecRef,
    ) {
        self.metrics.remove_file(data_file);
        self.update_partition_metrics(schema, partition_spec, data_file, false);
    }

    /// Adds a manifest to the summary collector
    pub fn add_manifest(&mut self, manifest: &ManifestFile) {
        self.trust_partition_metrics = false;
        self.partition_metrics.clear();
        self.metrics.add_manifest(manifest);
    }

    /// Updates partition-specific metrics for a data file.
    pub fn update_partition_metrics(
        &mut self,
        schema: SchemaRef,
        partition_spec: PartitionSpecRef,
        data_file: &DataFile,
        is_add_file: bool,
    ) {
        let partition_path = partition_spec.partition_to_path(&data_file.partition, schema);
        let metrics = self.partition_metrics.entry(partition_path).or_default();

        if is_add_file {
            metrics.add_file(data_file);
        } else {
            metrics.remove_file(data_file);
        }
    }

    /// Merges another `SnapshotSummaryCollector` into the current one
    pub fn merge(&mut self, summary: SnapshotSummaryCollector) {
        self.metrics.merge(&summary.metrics);
        self.properties.extend(summary.properties);

        if self.trust_partition_metrics && summary.trust_partition_metrics {
            for (partition, partition_metric) in summary.partition_metrics.iter() {
                self.partition_metrics
                    .entry(partition.to_string())
                    .or_default()
                    .merge(partition_metric);
            }
        } else {
            self.partition_metrics.clear();
            self.trust_partition_metrics = false;
        }
    }

    /// Builds final map of summaries
    pub fn build(&self) -> HashMap<String, String> {
        let mut properties = self.metrics.to_map();
        let changed_partitions_count = self.partition_metrics.len() as u64;
        set_if_positive(
            &mut properties,
            changed_partitions_count,
            CHANGED_PARTITION_COUNT_PROP,
        );

        if changed_partitions_count <= self.max_changed_partitions_for_summaries {
            for (partition_path, update_metrics_partition) in &self.partition_metrics {
                // An unpartitioned file has an empty partition path. It counts as a changed
                // partition but gets no summary of its own, as in Java.
                if partition_path.is_empty() {
                    continue;
                }
                let property_key = format!("{CHANGED_PARTITION_PREFIX}{partition_path}");
                let partition_summary = update_metrics_partition
                    .to_map()
                    .into_iter()
                    .map(|(property, value)| format!("{property}={value}"))
                    .join(",");

                if !partition_summary.is_empty() {
                    properties.insert(property_key, partition_summary);
                }
            }
        }
        properties
    }
}

#[derive(Debug, Default)]
struct UpdateMetrics {
    added_file_size: u64,
    removed_file_size: u64,
    added_data_files: u32,
    removed_data_files: u32,
    added_eq_delete_files: u64,
    removed_eq_delete_files: u64,
    added_pos_delete_files: u64,
    removed_pos_delete_files: u64,
    added_dvs: u64,
    removed_dvs: u64,
    added_delete_files: u32,
    removed_delete_files: u32,
    added_records: u64,
    deleted_records: u64,
    added_pos_deletes: u64,
    removed_pos_deletes: u64,
    added_eq_deletes: u64,
    removed_eq_deletes: u64,
}

impl UpdateMetrics {
    fn add_file(&mut self, data_file: &DataFile) {
        self.added_file_size += content_size_in_bytes(data_file);
        match data_file.content_type() {
            DataContentType::Data => {
                self.added_data_files += 1;
                self.added_records += data_file.record_count;
            }
            DataContentType::PositionDeletes => {
                self.added_delete_files += 1;
                if is_deletion_vector(data_file) {
                    self.added_dvs += 1;
                } else {
                    self.added_pos_delete_files += 1;
                }
                self.added_pos_deletes += data_file.record_count;
            }
            DataContentType::EqualityDeletes => {
                self.added_delete_files += 1;
                self.added_eq_delete_files += 1;
                self.added_eq_deletes += data_file.record_count;
            }
        }
    }

    fn remove_file(&mut self, data_file: &DataFile) {
        self.removed_file_size += content_size_in_bytes(data_file);
        match data_file.content_type() {
            DataContentType::Data => {
                self.removed_data_files += 1;
                self.deleted_records += data_file.record_count;
            }
            DataContentType::PositionDeletes => {
                self.removed_delete_files += 1;
                if is_deletion_vector(data_file) {
                    self.removed_dvs += 1;
                } else {
                    self.removed_pos_delete_files += 1;
                }
                self.removed_pos_deletes += data_file.record_count;
            }
            DataContentType::EqualityDeletes => {
                self.removed_delete_files += 1;
                self.removed_eq_delete_files += 1;
                self.removed_eq_deletes += data_file.record_count;
            }
        }
    }

    fn add_manifest(&mut self, manifest: &ManifestFile) {
        match manifest.content {
            ManifestContentType::Data => {
                self.added_data_files += manifest.added_files_count.unwrap_or(0);
                self.added_records += manifest.added_rows_count.unwrap_or(0);
                self.removed_data_files += manifest.deleted_files_count.unwrap_or(0);
                self.deleted_records += manifest.deleted_rows_count.unwrap_or(0);
            }
            ManifestContentType::Deletes => {
                self.added_delete_files += manifest.added_files_count.unwrap_or(0);
                self.removed_delete_files += manifest.deleted_files_count.unwrap_or(0);
            }
        }
    }

    fn to_map(&self) -> HashMap<String, String> {
        let mut properties = HashMap::new();
        set_if_positive(&mut properties, self.added_file_size, ADDED_FILE_SIZE);
        set_if_positive(&mut properties, self.removed_file_size, REMOVED_FILE_SIZE);
        set_if_positive(&mut properties, self.added_data_files, ADDED_DATA_FILES);
        set_if_positive(&mut properties, self.removed_data_files, DELETED_DATA_FILES);
        set_if_positive(
            &mut properties,
            self.added_eq_delete_files,
            ADDED_EQUALITY_DELETE_FILES,
        );
        set_if_positive(
            &mut properties,
            self.removed_eq_delete_files,
            REMOVED_EQUALITY_DELETE_FILES,
        );
        set_if_positive(
            &mut properties,
            self.added_pos_delete_files,
            ADDED_POSITION_DELETE_FILES,
        );
        set_if_positive(
            &mut properties,
            self.removed_pos_delete_files,
            REMOVED_POSITION_DELETE_FILES,
        );
        set_if_positive(&mut properties, self.added_dvs, ADDED_DVS);
        set_if_positive(&mut properties, self.removed_dvs, REMOVED_DVS);
        set_if_positive(&mut properties, self.added_delete_files, ADDED_DELETE_FILES);
        set_if_positive(
            &mut properties,
            self.removed_delete_files,
            REMOVED_DELETE_FILES,
        );
        set_if_positive(&mut properties, self.added_records, ADDED_RECORDS);
        set_if_positive(&mut properties, self.deleted_records, DELETED_RECORDS);
        set_if_positive(
            &mut properties,
            self.added_pos_deletes,
            ADDED_POSITION_DELETES,
        );
        set_if_positive(
            &mut properties,
            self.removed_pos_deletes,
            REMOVED_POSITION_DELETES,
        );
        set_if_positive(
            &mut properties,
            self.added_eq_deletes,
            ADDED_EQUALITY_DELETES,
        );
        set_if_positive(
            &mut properties,
            self.removed_eq_deletes,
            REMOVED_EQUALITY_DELETES,
        );
        properties
    }

    fn merge(&mut self, other: &UpdateMetrics) {
        self.added_file_size += other.added_file_size;
        self.removed_file_size += other.removed_file_size;
        self.added_data_files += other.added_data_files;
        self.removed_data_files += other.removed_data_files;
        self.added_eq_delete_files += other.added_eq_delete_files;
        self.removed_eq_delete_files += other.removed_eq_delete_files;
        self.added_pos_delete_files += other.added_pos_delete_files;
        self.removed_pos_delete_files += other.removed_pos_delete_files;
        self.added_dvs += other.added_dvs;
        self.removed_dvs += other.removed_dvs;
        self.added_delete_files += other.added_delete_files;
        self.removed_delete_files += other.removed_delete_files;
        self.added_records += other.added_records;
        self.deleted_records += other.deleted_records;
        self.added_pos_deletes += other.added_pos_deletes;
        self.removed_pos_deletes += other.removed_pos_deletes;
        self.added_eq_deletes += other.added_eq_deletes;
        self.removed_eq_deletes += other.removed_eq_deletes;
    }
}

/// A deletion vector is a position delete stored as a blob in a Puffin file.
fn is_deletion_vector(data_file: &DataFile) -> bool {
    data_file.content_type() == DataContentType::PositionDeletes
        && data_file.file_format() == DataFileFormat::Puffin
}

/// The size of a file's content, as Java's `ScanTaskUtil.contentSizeInBytes`: for a
/// deletion vector that is its blob, not the whole Puffin file it shares with others.
/// A deletion vector without a valid `content_size_in_bytes` falls back to the file size
/// instead of failing the commit. The read path rejects such a file.
fn content_size_in_bytes(data_file: &DataFile) -> u64 {
    if is_deletion_vector(data_file)
        && let Some(size) = data_file
            .content_size_in_bytes()
            .and_then(|size| u64::try_from(size).ok())
    {
        return size;
    }
    data_file.file_size_in_bytes
}

fn set_if_positive<T>(properties: &mut HashMap<String, String>, value: T, property_name: &str)
where T: PartialOrd + Default + ToString {
    if value > T::default() {
        properties.insert(property_name.to_string(), value.to_string());
    }
}

pub(crate) fn set_iceberg_version(properties: &mut HashMap<String, String>) {
    let version = env!("CARGO_PKG_VERSION");
    properties.insert(
        ICEBERG_VERSION_PROP.to_string(),
        format!("Apache Iceberg Rust {version}"),
    );
}

pub(crate) fn update_snapshot_summaries(
    summary: Summary,
    previous_summary: Option<&Summary>,
    truncate_full_table: bool,
) -> Result<Summary> {
    // Validate that the operation is supported
    if summary.operation != Operation::Append
        && summary.operation != Operation::Overwrite
        && summary.operation != Operation::Delete
    {
        return Err(invalid_data!("Operation is not supported."));
    }

    let mut summary = match previous_summary {
        Some(prev_summary) if truncate_full_table && summary.operation == Operation::Overwrite => {
            truncate_table_summary(summary, prev_summary).map_err(|err| {
                Error::new(ErrorKind::Unexpected, "Failed to truncate table summary.")
                    .with_source(err)
            })?
        }
        _ => summary,
    };

    update_totals(
        &mut summary,
        previous_summary,
        TOTAL_DATA_FILES,
        ADDED_DATA_FILES,
        DELETED_DATA_FILES,
    );

    update_totals(
        &mut summary,
        previous_summary,
        TOTAL_DELETE_FILES,
        ADDED_DELETE_FILES,
        REMOVED_DELETE_FILES,
    );

    update_totals(
        &mut summary,
        previous_summary,
        TOTAL_RECORDS,
        ADDED_RECORDS,
        DELETED_RECORDS,
    );

    update_totals(
        &mut summary,
        previous_summary,
        TOTAL_FILE_SIZE,
        ADDED_FILE_SIZE,
        REMOVED_FILE_SIZE,
    );

    update_totals(
        &mut summary,
        previous_summary,
        TOTAL_POSITION_DELETES,
        ADDED_POSITION_DELETES,
        REMOVED_POSITION_DELETES,
    );

    update_totals(
        &mut summary,
        previous_summary,
        TOTAL_EQUALITY_DELETES,
        ADDED_EQUALITY_DELETES,
        REMOVED_EQUALITY_DELETES,
    );
    Ok(summary)
}

fn get_prop(previous_summary: &Summary, prop: &str) -> Result<u64> {
    let value_str = previous_summary
        .additional_properties
        .get(prop)
        .map(String::as_str)
        .unwrap_or("0");
    value_str.parse::<u64>().map_err(|err| {
        Error::new(
            ErrorKind::Unexpected,
            format!("Failed to parse summary property '{prop}' value '{value_str}' as u64."),
        )
        .with_source(err)
    })
}

fn truncate_table_summary(mut summary: Summary, previous_summary: &Summary) -> Result<Summary> {
    for prop in [
        TOTAL_DATA_FILES,
        TOTAL_DELETE_FILES,
        TOTAL_RECORDS,
        TOTAL_FILE_SIZE,
        TOTAL_POSITION_DELETES,
        TOTAL_EQUALITY_DELETES,
    ] {
        summary
            .additional_properties
            .insert(prop.to_string(), "0".to_string());
    }

    let value = get_prop(previous_summary, TOTAL_DATA_FILES)?;
    if value != 0 {
        summary
            .additional_properties
            .insert(DELETED_DATA_FILES.to_string(), value.to_string());
    }
    let value = get_prop(previous_summary, TOTAL_DELETE_FILES)?;
    if value != 0 {
        summary
            .additional_properties
            .insert(REMOVED_DELETE_FILES.to_string(), value.to_string());
    }
    let value = get_prop(previous_summary, TOTAL_RECORDS)?;
    if value != 0 {
        summary
            .additional_properties
            .insert(DELETED_RECORDS.to_string(), value.to_string());
    }
    let value = get_prop(previous_summary, TOTAL_FILE_SIZE)?;
    if value != 0 {
        summary
            .additional_properties
            .insert(REMOVED_FILE_SIZE.to_string(), value.to_string());
    }

    let value = get_prop(previous_summary, TOTAL_POSITION_DELETES)?;
    if value != 0 {
        summary
            .additional_properties
            .insert(REMOVED_POSITION_DELETES.to_string(), value.to_string());
    }

    let value = get_prop(previous_summary, TOTAL_EQUALITY_DELETES)?;
    if value != 0 {
        summary
            .additional_properties
            .insert(REMOVED_EQUALITY_DELETES.to_string(), value.to_string());
    }

    Ok(summary)
}

fn update_totals(
    summary: &mut Summary,
    previous_summary: Option<&Summary>,
    total_property: &str,
    added_property: &str,
    removed_property: &str,
) {
    let previous_total = match previous_summary {
        None => 0,
        Some(prev_summary) => match prev_summary.additional_properties.get(total_property) {
            Some(value_str) => match value_str.parse::<u64>() {
                Ok(v) => v,
                Err(parse_err) => {
                    tracing::warn!(
                        "Property '{total_property}' could not be parsed in the previous snapshot summary: {parse_err}. \
                         Skipping total computation.",
                    );
                    return;
                }
            },
            None => {
                tracing::debug!(
                    "Property '{total_property}' was not set in the previous snapshot summary. \
                     Skipping total computation."
                );
                return;
            }
        },
    };

    // Parse the added/removed deltas, tolerating an unparsable value by skipping
    // the total entirely rather than panicking. Computed metrics always overwrite
    // user-supplied summary properties (see `SnapshotProducer::summary`), so a bad
    // value should only ever come from a previous snapshot's summary; matching
    // iceberg-java's `updateTotal`, we ignore it instead of failing the commit.
    let parse_delta = |property: &str| -> Option<u64> {
        match summary.additional_properties.get(property) {
            None => Some(0),
            Some(value) => match value.parse::<u64>() {
                Ok(v) => Some(v),
                Err(parse_err) => {
                    tracing::warn!(
                        "Property '{property}' could not be parsed when computing '{total_property}': {parse_err}. \
                         Skipping total computation.",
                    );
                    None
                }
            },
        }
    };

    let (Some(added), Some(removed)) = (parse_delta(added_property), parse_delta(removed_property))
    else {
        return;
    };

    // Like Java, a total that would go negative is omitted rather than written as a false basis.
    let Some(new_total) = previous_total.saturating_add(added).checked_sub(removed) else {
        return;
    };
    summary
        .additional_properties
        .insert(total_property.to_string(), new_total.to_string());
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use super::*;
    use crate::spec::{
        DataFileBuilder, DataFileFormat, Datum, Literal, NestedField, PartitionSpec, PrimitiveType,
        Schema, Struct, Transform, Type, UnboundPartitionField,
    };

    #[test]
    fn test_update_snapshot_summaries_append() {
        let prev_props: HashMap<String, String> = [
            (TOTAL_DATA_FILES.to_string(), "10".to_string()),
            (TOTAL_DELETE_FILES.to_string(), "5".to_string()),
            (TOTAL_RECORDS.to_string(), "100".to_string()),
            (TOTAL_FILE_SIZE.to_string(), "1000".to_string()),
            (TOTAL_POSITION_DELETES.to_string(), "3".to_string()),
            (TOTAL_EQUALITY_DELETES.to_string(), "2".to_string()),
        ]
        .into_iter()
        .collect();

        let previous_summary = Summary {
            operation: Operation::Append,
            additional_properties: prev_props,
        };

        let new_props: HashMap<String, String> = [
            (ADDED_DATA_FILES.to_string(), "4".to_string()),
            (DELETED_DATA_FILES.to_string(), "1".to_string()),
            (ADDED_DELETE_FILES.to_string(), "2".to_string()),
            (REMOVED_DELETE_FILES.to_string(), "1".to_string()),
            (ADDED_RECORDS.to_string(), "40".to_string()),
            (DELETED_RECORDS.to_string(), "10".to_string()),
            (ADDED_FILE_SIZE.to_string(), "400".to_string()),
            (REMOVED_FILE_SIZE.to_string(), "100".to_string()),
            (ADDED_POSITION_DELETES.to_string(), "5".to_string()),
            (REMOVED_POSITION_DELETES.to_string(), "2".to_string()),
            (ADDED_EQUALITY_DELETES.to_string(), "3".to_string()),
            (REMOVED_EQUALITY_DELETES.to_string(), "1".to_string()),
        ]
        .into_iter()
        .collect();

        let summary = Summary {
            operation: Operation::Append,
            additional_properties: new_props,
        };

        let updated = update_snapshot_summaries(summary, Some(&previous_summary), false).unwrap();

        assert_eq!(
            updated.additional_properties.get(TOTAL_DATA_FILES).unwrap(),
            "13"
        );
        assert_eq!(
            updated
                .additional_properties
                .get(TOTAL_DELETE_FILES)
                .unwrap(),
            "6"
        );
        assert_eq!(
            updated.additional_properties.get(TOTAL_RECORDS).unwrap(),
            "130"
        );
        assert_eq!(
            updated.additional_properties.get(TOTAL_FILE_SIZE).unwrap(),
            "1300"
        );
        assert_eq!(
            updated
                .additional_properties
                .get(TOTAL_POSITION_DELETES)
                .unwrap(),
            "6"
        );
        assert_eq!(
            updated
                .additional_properties
                .get(TOTAL_EQUALITY_DELETES)
                .unwrap(),
            "4"
        );
    }

    #[test]
    fn test_truncate_table_summary() {
        let prev_props: HashMap<String, String> = [
            (TOTAL_DATA_FILES.to_string(), "10".to_string()),
            (TOTAL_DELETE_FILES.to_string(), "5".to_string()),
            (TOTAL_RECORDS.to_string(), "100".to_string()),
            (TOTAL_FILE_SIZE.to_string(), "1000".to_string()),
            (TOTAL_POSITION_DELETES.to_string(), "3".to_string()),
            (TOTAL_EQUALITY_DELETES.to_string(), "2".to_string()),
        ]
        .into_iter()
        .collect();

        let previous_summary = Summary {
            operation: Operation::Overwrite,
            additional_properties: prev_props,
        };

        let mut new_props = HashMap::new();
        new_props.insert("dummy".to_string(), "value".to_string());
        let summary = Summary {
            operation: Operation::Overwrite,
            additional_properties: new_props,
        };

        let truncated = truncate_table_summary(summary, &previous_summary).unwrap();

        assert_eq!(
            truncated
                .additional_properties
                .get(TOTAL_DATA_FILES)
                .unwrap(),
            "0"
        );
        assert_eq!(
            truncated
                .additional_properties
                .get(TOTAL_DELETE_FILES)
                .unwrap(),
            "0"
        );
        assert_eq!(
            truncated.additional_properties.get(TOTAL_RECORDS).unwrap(),
            "0"
        );
        assert_eq!(
            truncated
                .additional_properties
                .get(TOTAL_FILE_SIZE)
                .unwrap(),
            "0"
        );
        assert_eq!(
            truncated
                .additional_properties
                .get(TOTAL_POSITION_DELETES)
                .unwrap(),
            "0"
        );
        assert_eq!(
            truncated
                .additional_properties
                .get(TOTAL_EQUALITY_DELETES)
                .unwrap(),
            "0"
        );

        assert_eq!(
            truncated
                .additional_properties
                .get(DELETED_DATA_FILES)
                .unwrap(),
            "10"
        );
        assert_eq!(
            truncated
                .additional_properties
                .get(REMOVED_DELETE_FILES)
                .unwrap(),
            "5"
        );
        assert_eq!(
            truncated
                .additional_properties
                .get(DELETED_RECORDS)
                .unwrap(),
            "100"
        );
        assert_eq!(
            truncated
                .additional_properties
                .get(REMOVED_FILE_SIZE)
                .unwrap(),
            "1000"
        );
        assert_eq!(
            truncated
                .additional_properties
                .get(REMOVED_POSITION_DELETES)
                .unwrap(),
            "3"
        );
        assert_eq!(
            truncated
                .additional_properties
                .get(REMOVED_EQUALITY_DELETES)
                .unwrap(),
            "2"
        );
    }

    #[test]
    fn test_update_snapshot_summaries_overwrite_truncate_handles_totals_above_i32_max() {
        // A table can legitimately accumulate more than i32::MAX rows or files
        // over its lifetime. Truncating such a table on overwrite must succeed
        // and surface the previous totals into the deleted-* counters.
        let big = (i32::MAX as u64 + 1).to_string(); // 2_147_483_648
        let prev_props: HashMap<String, String> = [
            (TOTAL_DATA_FILES.to_string(), big.clone()),
            (TOTAL_DELETE_FILES.to_string(), "0".to_string()),
            (TOTAL_RECORDS.to_string(), big.clone()),
            (TOTAL_FILE_SIZE.to_string(), "0".to_string()),
            (TOTAL_POSITION_DELETES.to_string(), "0".to_string()),
            (TOTAL_EQUALITY_DELETES.to_string(), "0".to_string()),
        ]
        .into_iter()
        .collect();

        let previous_summary = Summary {
            operation: Operation::Overwrite,
            additional_properties: prev_props,
        };

        let summary = Summary {
            operation: Operation::Overwrite,
            additional_properties: HashMap::new(),
        };

        let updated = update_snapshot_summaries(summary, Some(&previous_summary), true)
            .expect("overwrite truncation should accept totals above i32::MAX");
        assert_eq!(
            updated
                .additional_properties
                .get(DELETED_DATA_FILES)
                .unwrap(),
            &big
        );
        assert_eq!(
            updated.additional_properties.get(DELETED_RECORDS).unwrap(),
            &big
        );
    }

    #[test]
    fn test_update_snapshot_summaries_overwrite_truncate_returns_err_on_malformed_total() {
        // Non-numeric values in the previous summary (corruption, manual edits,
        // a foreign implementation) must surface as a recoverable Err - not
        // crash the process.
        let prev_props: HashMap<String, String> = [
            (TOTAL_DATA_FILES.to_string(), "not_a_number".to_string()),
            (TOTAL_DELETE_FILES.to_string(), "0".to_string()),
            (TOTAL_RECORDS.to_string(), "0".to_string()),
            (TOTAL_FILE_SIZE.to_string(), "0".to_string()),
            (TOTAL_POSITION_DELETES.to_string(), "0".to_string()),
            (TOTAL_EQUALITY_DELETES.to_string(), "0".to_string()),
        ]
        .into_iter()
        .collect();

        let previous_summary = Summary {
            operation: Operation::Overwrite,
            additional_properties: prev_props,
        };

        let summary = Summary {
            operation: Operation::Overwrite,
            additional_properties: HashMap::new(),
        };

        let err = update_snapshot_summaries(summary, Some(&previous_summary), true)
            .expect_err("malformed previous summary must produce an Err, not a panic");
        assert!(
            err.message().contains("truncate table summary"),
            "expected wrapped 'Failed to truncate table summary' context, got: {}",
            err.message()
        );
    }

    #[test]
    fn test_snapshot_summary_collector_build() {
        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                    NestedField::required(2, "name", Type::Primitive(PrimitiveType::String)).into(),
                ])
                .build()
                .unwrap(),
        );

        let partition_spec = Arc::new(
            PartitionSpec::builder(schema.clone())
                .add_unbound_fields(vec![
                    UnboundPartitionField::builder()
                        .source_ids(vec![2])
                        .name("year".to_string())
                        .transform(Transform::Identity)
                        .build()
                        .unwrap(),
                ])
                .unwrap()
                .with_spec_id(1)
                .build()
                .unwrap(),
        );

        let mut collector = SnapshotSummaryCollector::default();
        collector.set_partition_summary_limit(10);

        let file1 = DataFile {
            content: DataContentType::Data,
            file_path: "s3://testbucket/path/to/file1.parquet".to_string(),
            file_format: DataFileFormat::Parquet,
            partition: Struct::from_iter(vec![Some(Literal::string("2024"))]),
            record_count: 10,
            file_size_in_bytes: 100,
            column_sizes: HashMap::from([(1, 46), (2, 48), (3, 48)]),
            value_counts: HashMap::from([(1, 10), (2, 10), (3, 10)]),
            null_value_counts: HashMap::from([(1, 0), (2, 0), (3, 0)]),
            nan_value_counts: HashMap::new(),
            lower_bounds: HashMap::from([
                (1, Datum::long(1)),
                (2, Datum::string("a")),
                (3, Datum::string("x")),
            ]),
            upper_bounds: HashMap::from([
                (1, Datum::long(1)),
                (2, Datum::string("a")),
                (3, Datum::string("x")),
            ]),
            key_metadata: None,
            split_offsets: Some(vec![4]),
            equality_ids: None,
            sort_order_id: Some(0),
            partition_spec_id: 0,
            first_row_id: None,
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        };

        let file2 = DataFile {
            content: DataContentType::Data,
            file_path: "s3://testbucket/path/to/file2.parquet".to_string(),
            file_format: DataFileFormat::Parquet,
            partition: Struct::from_iter(vec![Some(Literal::string("2025"))]),
            record_count: 20,
            file_size_in_bytes: 200,
            column_sizes: HashMap::from([(1, 46), (2, 48), (3, 48)]),
            value_counts: HashMap::from([(1, 20), (2, 20), (3, 20)]),
            null_value_counts: HashMap::from([(1, 0), (2, 0), (3, 0)]),
            nan_value_counts: HashMap::new(),
            lower_bounds: HashMap::from([
                (1, Datum::long(1)),
                (2, Datum::string("a")),
                (3, Datum::string("x")),
            ]),
            upper_bounds: HashMap::from([
                (1, Datum::long(1)),
                (2, Datum::string("a")),
                (3, Datum::string("x")),
            ]),
            key_metadata: None,
            split_offsets: Some(vec![4]),
            equality_ids: None,
            sort_order_id: Some(0),
            partition_spec_id: 0,
            first_row_id: None,
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        };

        collector.add_file(&file1, schema.clone(), partition_spec.clone());
        collector.add_file(&file2, schema.clone(), partition_spec.clone());

        collector.remove_file(&file1, schema.clone(), partition_spec.clone());

        let props = collector.build();

        assert_eq!(props.get(ADDED_FILE_SIZE).unwrap(), "300");
        assert_eq!(props.get(REMOVED_FILE_SIZE).unwrap(), "100");

        assert_eq!(props.get(CHANGED_PARTITION_COUNT_PROP).unwrap(), "2");

        let partition_key = format!("{}{}", CHANGED_PARTITION_PREFIX, "year=2025");

        assert!(props.contains_key(&partition_key));

        let partition_summary = props.get(&partition_key).unwrap();
        assert!(partition_summary.contains(&format!("{ADDED_FILE_SIZE}=200")));
        assert!(partition_summary.contains(&format!("{ADDED_DATA_FILES}=1")));
        assert!(partition_summary.contains(&format!("{ADDED_RECORDS}=20")));
    }

    #[test]
    fn test_snapshot_summary_collector_counts_deletion_vectors() {
        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                ])
                .build()
                .unwrap(),
        );
        let partition_spec = Arc::new(PartitionSpec::unpartition_spec());
        let position_delete = |file_path: &str,
                               file_format: DataFileFormat,
                               file_size: u64,
                               content_size: Option<i64>,
                               records: u64| {
            DataFileBuilder::default()
                .content(DataContentType::PositionDeletes)
                .file_path(file_path.to_string())
                .file_format(file_format)
                .partition(Struct::empty())
                .partition_spec_id(0)
                .record_count(records)
                .file_size_in_bytes(file_size)
                .content_offset(content_size.map(|_| 4))
                .content_size_in_bytes(content_size)
                .build()
                .unwrap()
        };
        // Three deletion vectors stored in one Puffin file of 1000 bytes.
        let puffin = "s3://bucket/data/deletes.puffin";
        let dv1 = position_delete(puffin, DataFileFormat::Puffin, 1000, Some(10), 1);
        let dv2 = position_delete(puffin, DataFileFormat::Puffin, 1000, Some(20), 2);
        let dv3 = position_delete(puffin, DataFileFormat::Puffin, 1000, Some(30), 3);
        // A deletion vector without a valid content size counts its whole file.
        let dv_without_size = position_delete(
            "s3://bucket/data/other-deletes.puffin",
            DataFileFormat::Puffin,
            500,
            None,
            5,
        );
        let dv_negative_size = position_delete(
            "s3://bucket/data/corrupt-deletes.puffin",
            DataFileFormat::Puffin,
            200,
            Some(-1),
            6,
        );
        // A position delete that is not a deletion vector counts its whole file,
        // even with a content size.
        let pos_delete = position_delete(
            "s3://bucket/data/deletes.parquet",
            DataFileFormat::Parquet,
            100,
            Some(7),
            4,
        );

        let mut collector = SnapshotSummaryCollector::default();
        for file in [&dv1, &dv2, &dv_without_size, &dv_negative_size, &pos_delete] {
            collector.add_file(file, schema.clone(), partition_spec.clone());
        }
        collector.remove_file(&dv1, schema.clone(), partition_spec.clone());
        let mut other = SnapshotSummaryCollector::default();
        other.add_file(&dv3, schema.clone(), partition_spec.clone());
        other.remove_file(&dv2, schema.clone(), partition_spec.clone());
        collector.merge(other);

        let props = collector.build();
        assert_eq!(props.get(ADDED_FILE_SIZE).unwrap(), "860");
        assert_eq!(props.get(REMOVED_FILE_SIZE).unwrap(), "30");
        assert_eq!(props.get(ADDED_DVS).unwrap(), "5");
        assert_eq!(props.get(REMOVED_DVS).unwrap(), "2");
        assert_eq!(props.get(ADDED_POSITION_DELETE_FILES).unwrap(), "1");
        assert!(!props.contains_key(REMOVED_POSITION_DELETE_FILES));
        assert_eq!(props.get(ADDED_DELETE_FILES).unwrap(), "6");
        assert_eq!(props.get(REMOVED_DELETE_FILES).unwrap(), "2");
        assert_eq!(props.get(ADDED_POSITION_DELETES).unwrap(), "21");
        assert_eq!(props.get(REMOVED_POSITION_DELETES).unwrap(), "3");
    }

    #[test]
    fn test_snapshot_summary_collector_counts_unpartitioned_files() {
        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                ])
                .build()
                .unwrap(),
        );
        let partition_spec = Arc::new(PartitionSpec::unpartition_spec());

        let file = |path: &str, record_count: u64| DataFile {
            content: DataContentType::Data,
            file_path: path.to_string(),
            file_format: DataFileFormat::Parquet,
            partition: Struct::empty(),
            record_count,
            file_size_in_bytes: 100,
            column_sizes: HashMap::new(),
            value_counts: HashMap::new(),
            null_value_counts: HashMap::new(),
            nan_value_counts: HashMap::new(),
            lower_bounds: HashMap::new(),
            upper_bounds: HashMap::new(),
            key_metadata: None,
            split_offsets: None,
            equality_ids: None,
            sort_order_id: None,
            partition_spec_id: 0,
            first_row_id: None,
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        };

        // Java's `SnapshotSummary.Builder` files an unpartitioned file under the empty
        // partition path, so a snapshot of an unpartitioned table changes one partition.
        // The empty path gets no `partitions.` entry, even within the summary limit.
        let mut collector = SnapshotSummaryCollector::default();
        collector.set_partition_summary_limit(10);
        collector.add_file(
            &file("file1.parquet", 10),
            schema.clone(),
            partition_spec.clone(),
        );
        collector.add_file(
            &file("file2.parquet", 20),
            schema.clone(),
            partition_spec.clone(),
        );
        let props = collector.build();
        assert_eq!(props.get(ADDED_DATA_FILES).unwrap(), "2");
        assert_eq!(props.get(CHANGED_PARTITION_COUNT_PROP).unwrap(), "1");
        assert!(
            props
                .keys()
                .all(|key| !key.starts_with(CHANGED_PARTITION_PREFIX))
        );

        let mut collector = SnapshotSummaryCollector::default();
        collector.remove_file(&file("file1.parquet", 10), schema, partition_spec);
        let props = collector.build();
        assert_eq!(props.get(DELETED_DATA_FILES).unwrap(), "1");
        assert_eq!(props.get(CHANGED_PARTITION_COUNT_PROP).unwrap(), "1");
    }

    #[test]
    fn test_snapshot_summary_collector_add_manifest() {
        let mut collector = SnapshotSummaryCollector::default();
        collector.set_partition_summary_limit(10);

        let manifest = ManifestFile {
            manifest_path: "file://dummy.manifest".to_string(),
            manifest_length: 0,
            partition_spec_id: 0,
            content: ManifestContentType::Data,
            sequence_number: 0,
            min_sequence_number: 0,
            added_snapshot_id: 0,
            added_files_count: Some(3),
            existing_files_count: Some(0),
            deleted_files_count: Some(1),
            added_rows_count: Some(100),
            existing_rows_count: Some(0),
            deleted_rows_count: Some(50),
            partitions: Some(Vec::new()),
            key_metadata: None,
            first_row_id: None,
        };

        collector
            .partition_metrics
            .insert("dummy".to_string(), UpdateMetrics::default());
        collector.add_manifest(&manifest);

        let props = collector.build();
        assert_eq!(props.get(ADDED_DATA_FILES).unwrap(), "3");
        assert_eq!(props.get(DELETED_DATA_FILES).unwrap(), "1");
        assert_eq!(props.get(ADDED_RECORDS).unwrap(), "100");
        assert_eq!(props.get(DELETED_RECORDS).unwrap(), "50");
    }

    #[test]
    fn test_snapshot_summary_collector_merge() {
        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                    NestedField::required(2, "name", Type::Primitive(PrimitiveType::String)).into(),
                ])
                .build()
                .unwrap(),
        );

        let partition_spec = Arc::new(
            PartitionSpec::builder(schema.clone())
                .add_unbound_fields(vec![
                    UnboundPartitionField::builder()
                        .source_ids(vec![2])
                        .name("year".to_string())
                        .transform(Transform::Identity)
                        .build()
                        .unwrap(),
                ])
                .unwrap()
                .with_spec_id(1)
                .build()
                .unwrap(),
        );

        let mut summary_one = SnapshotSummaryCollector::default();
        let mut summary_two = SnapshotSummaryCollector::default();

        summary_one.add_file(
            &DataFile {
                content: DataContentType::Data,
                file_path: "test.parquet".into(),
                file_format: DataFileFormat::Parquet,
                partition: Struct::from_iter(vec![Some(Literal::string("2024"))]),
                record_count: 10,
                file_size_in_bytes: 100,
                column_sizes: HashMap::new(),
                value_counts: HashMap::new(),
                null_value_counts: HashMap::new(),
                nan_value_counts: HashMap::new(),
                lower_bounds: HashMap::new(),
                upper_bounds: HashMap::new(),
                key_metadata: None,
                split_offsets: None,
                equality_ids: None,
                sort_order_id: None,
                partition_spec_id: 0,
                first_row_id: None,
                referenced_data_file: None,
                content_offset: None,
                content_size_in_bytes: None,
            },
            schema.clone(),
            partition_spec.clone(),
        );

        summary_two.add_file(
            &DataFile {
                content: DataContentType::Data,
                file_path: "test.parquet".into(),
                file_format: DataFileFormat::Parquet,
                partition: Struct::from_iter(vec![Some(Literal::string("2024"))]),
                record_count: 20,
                file_size_in_bytes: 200,
                column_sizes: HashMap::new(),
                value_counts: HashMap::new(),
                null_value_counts: HashMap::new(),
                nan_value_counts: HashMap::new(),
                lower_bounds: HashMap::new(),
                upper_bounds: HashMap::new(),
                key_metadata: None,
                split_offsets: None,
                equality_ids: None,
                sort_order_id: None,
                partition_spec_id: 0,
                first_row_id: None,
                referenced_data_file: None,
                content_offset: None,
                content_size_in_bytes: None,
            },
            schema.clone(),
            partition_spec.clone(),
        );

        summary_one.merge(summary_two);
        let props = summary_one.build();
        assert_eq!(props.get(ADDED_DATA_FILES).unwrap(), "2");
        assert_eq!(props.get(ADDED_RECORDS).unwrap(), "30");

        let mut summary_three = SnapshotSummaryCollector::default();
        let mut summary_four = SnapshotSummaryCollector::default();

        summary_three.add_manifest(&ManifestFile {
            manifest_path: "test.manifest".to_string(),
            manifest_length: 0,
            partition_spec_id: 0,
            content: ManifestContentType::Data,
            sequence_number: 0,
            min_sequence_number: 0,
            added_snapshot_id: 0,
            added_files_count: Some(1),
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            added_rows_count: Some(5),
            existing_rows_count: Some(0),
            deleted_rows_count: Some(0),
            partitions: Some(Vec::new()),
            key_metadata: None,
            first_row_id: None,
        });

        summary_four.add_file(
            &DataFile {
                content: DataContentType::Data,
                file_path: "test.parquet".into(),
                file_format: DataFileFormat::Parquet,
                partition: Struct::from_iter(vec![Some(Literal::string("2024"))]),
                record_count: 1,
                file_size_in_bytes: 10,
                column_sizes: HashMap::new(),
                value_counts: HashMap::new(),
                null_value_counts: HashMap::new(),
                nan_value_counts: HashMap::new(),
                lower_bounds: HashMap::new(),
                upper_bounds: HashMap::new(),
                key_metadata: None,
                split_offsets: None,
                equality_ids: None,
                sort_order_id: None,
                partition_spec_id: 0,
                first_row_id: None,
                referenced_data_file: None,
                content_offset: None,
                content_size_in_bytes: None,
            },
            schema.clone(),
            partition_spec.clone(),
        );

        summary_three.merge(summary_four);
        let props = summary_three.build();

        assert_eq!(props.get(ADDED_DATA_FILES).unwrap(), "2");
        assert_eq!(props.get(ADDED_RECORDS).unwrap(), "6");
        assert!(
            props
                .iter()
                .all(|(k, _)| !k.starts_with(CHANGED_PARTITION_PREFIX))
        );
    }

    #[test]
    fn test_update_totals_skipped_when_previous_summary_missing_totals() {
        let prev_props: HashMap<String, String> = [(TOTAL_DATA_FILES, "8")]
            .into_iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();

        let previous_summary = Summary {
            operation: Operation::Overwrite,
            additional_properties: prev_props,
        };

        let new_props: HashMap<String, String> = [
            (ADDED_DATA_FILES, "4"),
            (ADDED_DELETE_FILES, "2"),
            (ADDED_RECORDS, "40"),
            (ADDED_FILE_SIZE, "400"),
            (ADDED_POSITION_DELETES, "5"),
            (ADDED_EQUALITY_DELETES, "3"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();

        let summary = Summary {
            operation: Operation::Append,
            additional_properties: new_props,
        };

        let updated = update_snapshot_summaries(summary, Some(&previous_summary), false).unwrap();
        let props = &updated.additional_properties;

        assert_eq!(props.get(TOTAL_DATA_FILES).unwrap(), "12");

        for total_field in [
            TOTAL_DELETE_FILES,
            TOTAL_RECORDS,
            TOTAL_FILE_SIZE,
            TOTAL_POSITION_DELETES,
            TOTAL_EQUALITY_DELETES,
        ] {
            assert!(
                !props.contains_key(total_field),
                "{total_field} should not be set when previous summary lacks it",
            );
        }
    }

    #[test]
    fn test_update_totals_tolerates_unparsable_added_value() {
        // A non-integer added value (which can survive in a previous snapshot's
        // summary) must not panic the commit. Matching iceberg-java's `updateTotal`
        // try/catch, the affected total is skipped while other totals still compute.
        let prev_props: HashMap<String, String> = [(TOTAL_DATA_FILES, "8"), (TOTAL_RECORDS, "80")]
            .into_iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();

        let previous_summary = Summary {
            operation: Operation::Append,
            additional_properties: prev_props,
        };

        let new_props: HashMap<String, String> =
            [(ADDED_DATA_FILES, "not-a-number"), (ADDED_RECORDS, "40")]
                .into_iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect();

        let summary = Summary {
            operation: Operation::Append,
            additional_properties: new_props,
        };

        // Must not panic.
        let updated = update_snapshot_summaries(summary, Some(&previous_summary), false).unwrap();
        let props = &updated.additional_properties;

        // The total whose added delta was unparsable is skipped...
        assert!(
            !props.contains_key(TOTAL_DATA_FILES),
            "TOTAL_DATA_FILES should be skipped when its added value is unparsable",
        );
        // ...while a sibling total with valid deltas still computes.
        assert_eq!(props.get(TOTAL_RECORDS).unwrap(), "120");
    }

    #[test]
    fn test_update_totals_computed_when_no_previous_summary() {
        let new_props: HashMap<String, String> = [
            (ADDED_DATA_FILES, "4"),
            (ADDED_RECORDS, "40"),
            (ADDED_FILE_SIZE, "400"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();

        let summary = Summary {
            operation: Operation::Append,
            additional_properties: new_props,
        };

        let updated = update_snapshot_summaries(summary, None, false).unwrap();
        let props = &updated.additional_properties;

        assert_eq!(props.get(TOTAL_DATA_FILES).unwrap(), "4");
        assert_eq!(props.get(TOTAL_RECORDS).unwrap(), "40");
        assert_eq!(props.get(TOTAL_FILE_SIZE).unwrap(), "400");
    }

    #[test]
    fn test_update_totals_with_removes_only() {
        let prev_props: HashMap<String, String> = [
            (TOTAL_DATA_FILES, "10"),
            (TOTAL_DELETE_FILES, "5"),
            (TOTAL_RECORDS, "100"),
            (TOTAL_FILE_SIZE, "1000"),
            (TOTAL_POSITION_DELETES, "3"),
            (TOTAL_EQUALITY_DELETES, "2"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();

        let previous_summary = Summary {
            operation: Operation::Overwrite,
            additional_properties: prev_props,
        };

        let new_props: HashMap<String, String> = [
            (DELETED_DATA_FILES, "2"),
            (REMOVED_DELETE_FILES, "1"),
            (DELETED_RECORDS, "20"),
            (REMOVED_FILE_SIZE, "200"),
            (REMOVED_POSITION_DELETES, "1"),
            (REMOVED_EQUALITY_DELETES, "1"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();

        let summary = Summary {
            operation: Operation::Delete,
            additional_properties: new_props,
        };

        let updated = update_snapshot_summaries(summary, Some(&previous_summary), false).unwrap();
        let props = &updated.additional_properties;

        assert_eq!(props.get(TOTAL_DATA_FILES).unwrap(), "8");
        assert_eq!(props.get(TOTAL_DELETE_FILES).unwrap(), "4");
        assert_eq!(props.get(TOTAL_RECORDS).unwrap(), "80");
        assert_eq!(props.get(TOTAL_FILE_SIZE).unwrap(), "800");
        assert_eq!(props.get(TOTAL_POSITION_DELETES).unwrap(), "2");
        assert_eq!(props.get(TOTAL_EQUALITY_DELETES).unwrap(), "1");
    }

    #[test]
    fn test_update_totals_omits_total_when_removed_exceeds_previous_total() {
        let previous_summary = Summary {
            operation: Operation::Append,
            additional_properties: HashMap::from([(TOTAL_DATA_FILES.to_string(), "2".to_string())]),
        };
        let summary = Summary {
            operation: Operation::Delete,
            additional_properties: HashMap::from([(
                DELETED_DATA_FILES.to_string(),
                "3".to_string(),
            )]),
        };

        let updated = update_snapshot_summaries(summary, Some(&previous_summary), false).unwrap();

        assert!(!updated.additional_properties.contains_key(TOTAL_DATA_FILES));
    }
}
