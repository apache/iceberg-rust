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
use std::sync::Arc;

use futures::stream::BoxStream;
use serde::{Deserialize, Serialize};
use typed_builder::TypedBuilder;

use crate::error::invalid_data;
use crate::expr::BoundPredicate;
use crate::spec::{
    DataContentType, DataFile, DataFileFormat, Datum, ManifestEntryRef, NameMapping, PartitionSpec,
    PartitionSpecRef, PrimitiveType, Schema, SchemaRef, SortOrderRef, Struct, StructType,
};
use crate::{Error, Result};

/// A stream of [`FileScanTask`].
pub type FileScanTaskStream = BoxStream<'static, Result<FileScanTask>>;

/// A task to scan part of file.
#[derive(Debug, Clone, Deserialize, PartialEq, TypedBuilder)]
#[serde(try_from = "crate::scan::task::_serde::FileScanTaskSerde")]
#[builder(
    field_defaults(setter(prefix = "with_")),
    build_method(into = Result<FileScanTask>)
)]
pub struct FileScanTask {
    /// The total size of the data file in bytes, from the manifest entry.
    /// Used to skip a stat/HEAD request when reading Parquet footers.
    file_size_in_bytes: u64,
    /// The start offset of the file to scan.
    start: u64,
    /// The length of the file to scan.
    length: u64,
    /// The number of records in the file to scan.
    ///
    /// This is an optional field, and only available if we are
    /// reading the entire data file.
    #[builder(default)]
    record_count: Option<u64>,

    /// The first row id assigned to the data file.
    ///
    /// Used to derive the `_row_id` metadata column: for a row without an
    /// explicit `_row_id`, it is this value plus the row's ordinal position.
    #[builder(default)]
    first_row_id: Option<i64>,

    /// The data sequence number of the file, as opposed to its file sequence
    /// number: the sequence number preserved when a file is carried forward
    /// across a rewrite. May be null for an existing entry in a malformed
    /// manifest that lacks one.
    ///
    /// Used to derive the `_last_updated_sequence_number` metadata column.
    #[builder(default)]
    data_sequence_number: Option<i64>,

    /// The data file path corresponding to the task.
    data_file_path: String,

    /// The format of the file to scan.
    data_file_format: DataFileFormat,

    /// The schema of the file to scan.
    schema: SchemaRef,
    /// The schema the equality deletes are applied with: `schema` plus the equality fields of
    /// `deletes` that were since dropped from the table. `None` if no equality field was dropped.
    #[builder(default)]
    equality_delete_schema: Option<SchemaRef>,
    /// The field ids to project.
    project_field_ids: Vec<i32>,
    /// The predicate to filter.
    #[builder(default)]
    predicate: Option<BoundPredicate>,

    /// The list of delete files that may need to be applied to this data file
    #[builder(default)]
    deletes: Vec<FileScanTaskDeleteFile>,

    /// Partition data from the manifest entry, used to identify which columns can use
    /// constant values from partition metadata vs. reading from the data file.
    /// Per the Iceberg spec, only identity-transformed partition fields should use constants.
    #[builder(default)]
    partition: Option<Struct>,

    /// The partition spec for this file, used to distinguish identity transforms
    /// (which use partition metadata constants) from non-identity transforms like
    /// bucket/truncate (which must read source columns from the data file).
    #[builder(default)]
    partition_spec: Option<Arc<PartitionSpec>>,

    /// Name mapping from table metadata (property: schema.name-mapping.default),
    /// used to resolve field IDs from column names when Parquet files lack field IDs
    /// or have field ID conflicts.
    #[builder(default)]
    name_mapping: Option<Arc<NameMapping>>,

    /// The unified partition type across all specs in the table.
    /// When `RESERVED_FIELD_ID_PARTITION` is in the projected field IDs, the reader
    /// uses this type along with the task's partition_spec and partition data to
    /// materialize the `_partition` struct column at read time.
    ///
    /// This is a table-level value (same for all tasks in a scan), stored per-task
    /// so that readers are self-contained without needing back-pointers to table
    /// metadata. The cost is one Arc clone per task.
    #[builder(default)]
    unified_partition_type: Option<Arc<StructType>>,

    /// The raw `sort_order_id` recorded on the data file (spec field 140), carried through
    /// unresolved. See [`DataFile::sort_order_id()`](crate::spec::DataFile::sort_order_id).
    /// `None` if the file has no sort order id.
    ///
    /// This preserves the distinction that [`sort_order`](Self::sort_order) collapses: a
    /// non-zero id that does not resolve against the table's sort orders still marks the file
    /// as physically sorted, which a consumer such as the DataFusion sorted-scan optimizer
    /// needs even when the order definition itself is unavailable.
    #[builder(default)]
    sort_order_id: Option<i32>,

    /// The sort order that this file's rows are sorted by, resolved from the data file's
    /// [`sort_order_id`](Self::sort_order_id) against the table's known sort orders. `Some`
    /// only when the id resolves to an order that has sort fields. `None` if the file has no
    /// sort order id, the id does not resolve, or it resolves to an order with no sort fields
    /// (the reserved unsorted order, id 0 per the spec). Use [`sort_order_id`](Self::sort_order_id)
    /// to tell those cases apart.
    #[builder(default)]
    sort_order: Option<SortOrderRef>,

    #[builder(default, setter(transform = |stats: Option<FileScanTaskColumnStats>| stats.map(Box::new)))]
    column_stats: Option<Box<FileScanTaskColumnStats>>,
    /// Split offsets recorded on the data file (spec field 132): the byte offsets at which
    /// the file can be split for parallel reading, in Parquet the start of each row group.
    /// An engine that splits large files into several tasks uses these so a split boundary
    /// never falls inside a row group. `Some` is always well defined (non-empty, strictly
    /// ascending, below `file_size_in_bytes`), enforced by [`Self::validate`]; `None` when
    /// the writer did not record them or recorded a list that is not.
    #[builder(default)]
    split_offsets: Option<Vec<u64>>,

    /// Whether this scan task should treat column names as case-sensitive when binding predicates.
    case_sensitive: bool,

    /// Key metadata for encrypted data files (Parquet Modular Encryption).
    /// When present, the reader uses this to build `FileDecryptionProperties`.
    ///
    /// Note on the trust boundary: for the standard encryption scheme this
    /// carries `StandardKeyMetadata`, whose payload is the *plaintext* DEK.
    /// Because `FileScanTask` implements [`Serialize`], that plaintext DEK is part
    /// of the serialized scan plan should these tasks ever be serialized and sent
    /// over the network.
    #[builder(default)]
    key_metadata: Option<Box<[u8]>>,
}

impl FileScanTask {
    /// Returns the total size of the data file in bytes.
    pub fn file_size_in_bytes(&self) -> u64 {
        self.file_size_in_bytes
    }

    /// Returns the start offset of the file to scan.
    pub fn start(&self) -> u64 {
        self.start
    }

    /// Returns the length of the file to scan.
    pub fn length(&self) -> u64 {
        self.length
    }

    /// Returns the number of records in the file when the whole file is scanned.
    pub fn record_count(&self) -> Option<u64> {
        self.record_count
    }

    /// Returns the first row id assigned to the data file.
    pub fn first_row_id(&self) -> Option<i64> {
        self.first_row_id
    }

    /// Returns the data sequence number of the file.
    pub fn data_sequence_number(&self) -> Option<i64> {
        self.data_sequence_number
    }

    /// Returns the data file path of this file scan task.
    pub fn data_file_path(&self) -> &str {
        &self.data_file_path
    }

    /// Returns the format of the data file.
    pub fn data_file_format(&self) -> DataFileFormat {
        self.data_file_format
    }

    /// Returns the schema of this file scan task as a reference.
    pub fn schema(&self) -> &Schema {
        &self.schema
    }

    /// Returns the schema of this file scan task as a [`SchemaRef`].
    pub fn schema_ref(&self) -> SchemaRef {
        self.schema.clone()
    }

    /// Returns the schema to apply this task's equality deletes with, if it is not
    /// [`Self::schema`]: that schema plus the equality fields that were since dropped from the
    /// table. A task rebuilt from another one has to keep it.
    pub fn equality_delete_schema(&self) -> Option<&SchemaRef> {
        self.equality_delete_schema.as_ref()
    }

    /// Returns [`Self::equality_delete_schema`], or [`Self::schema`] if there is none.
    pub(crate) fn schema_for_equality_deletes(&self) -> &SchemaRef {
        self.equality_delete_schema.as_ref().unwrap_or(&self.schema)
    }

    /// Returns the project field id of this file scan task.
    pub fn project_field_ids(&self) -> &[i32] {
        &self.project_field_ids
    }

    /// Returns the predicate of this file scan task.
    pub fn predicate(&self) -> Option<&BoundPredicate> {
        self.predicate.as_ref()
    }

    /// Clears the row predicate of this file scan task.
    ///
    /// The COW rewrite path uses this after candidate selection: candidates are
    /// chosen with the predicate during planning, but each chosen file must then
    /// be read in full so the rewrite sees every surviving row. Delete-file
    /// application is unaffected.
    pub(crate) fn clear_predicate(&mut self) {
        self.predicate = None;
    }

    /// Returns the delete files that may need to be applied to the data file.
    pub fn deletes(&self) -> &[FileScanTaskDeleteFile] {
        &self.deletes
    }

    /// Returns the partition data from the manifest entry.
    pub fn partition(&self) -> Option<&Struct> {
        self.partition.as_ref()
    }

    /// Returns the partition spec for the data file.
    pub fn partition_spec(&self) -> Option<&Arc<PartitionSpec>> {
        self.partition_spec.as_ref()
    }

    /// Returns the name mapping used to resolve field ids.
    pub fn name_mapping(&self) -> Option<&Arc<NameMapping>> {
        self.name_mapping.as_ref()
    }

    /// Returns the unified partition type across all table partition specs.
    pub fn unified_partition_type(&self) -> Option<&Arc<StructType>> {
        self.unified_partition_type.as_ref()
    }

    /// Returns the raw sort order id recorded on the data file, unresolved.
    pub fn sort_order_id(&self) -> Option<i32> {
        self.sort_order_id
    }

    /// The data file's split offsets, see [`DataFile::split_offsets()`](crate::spec::DataFile::split_offsets).
    ///
    /// `Some` is always well defined: non-empty, strictly ascending, and with its last
    /// offset below [`Self::file_size_in_bytes`], the conditions Java's `BaseFile.splitOffsets`
    /// and `BaseContentScanTask.split` check before a file is cut on them. Planning drops a
    /// list a writer recorded that fails that check, and building or deserializing a task
    /// with one is an error, so an engine cutting a file at these offsets never cuts past
    /// its end or out of order.
    pub fn split_offsets(&self) -> Option<&[u64]> {
        self.split_offsets.as_deref()
    }

    /// Returns the sort order this file's rows are sorted by, if resolved.
    pub fn sort_order(&self) -> Option<&SortOrderRef> {
        self.sort_order.as_ref()
    }

    /// Returns the data file's column statistics for the columns requested with
    /// [`TableScanBuilder::with_column_stats`](crate::scan::TableScanBuilder::with_column_stats),
    /// or `None` if none were requested.
    pub fn column_stats(&self) -> Option<&FileScanTaskColumnStats> {
        self.column_stats.as_deref()
    }

    /// Returns whether names are treated as case-sensitive.
    pub fn case_sensitive(&self) -> bool {
        self.case_sensitive
    }

    /// Returns the key metadata for the encrypted data file.
    pub fn key_metadata(&self) -> Option<&[u8]> {
        self.key_metadata.as_deref()
    }

    fn validate(&self) -> Result<()> {
        if let Some(offsets) = &self.split_offsets
            && !split_offsets_are_well_defined(offsets, self.file_size_in_bytes)
        {
            return Err(invalid_data!(
                "FileScanTask split offsets for {} must be non-empty, strictly ascending, and below the file size {}, got {:?}",
                self.data_file_path,
                self.file_size_in_bytes,
                offsets
            ));
        }
        match (self.partition.as_ref(), self.partition_spec.as_deref()) {
            (None, None) => Ok(()),
            (None, Some(partition_spec)) if partition_spec.is_unpartitioned() => Ok(()),
            (None, Some(_)) => Err(invalid_data!(
                "FileScanTask with a partitioned spec requires partition values"
            )),
            (Some(partition), None) if partition.fields().is_empty() => Ok(()),
            (Some(_), None) => Err(invalid_data!(
                "Non-empty FileScanTask partition requires a partition spec"
            )),
            (Some(partition), Some(partition_spec))
                if partition.fields().len() != partition_spec.fields().len() =>
            {
                Err(invalid_data!(
                    "FileScanTask partition has {} fields but partition spec has {} fields",
                    partition.fields().len(),
                    partition_spec.fields().len()
                ))
            }
            (Some(_), Some(partition_spec)) => {
                partition_spec.partition_type(&self.schema)?;
                Ok(())
            }
        }
    }
}

impl From<FileScanTask> for Result<FileScanTask> {
    fn from(task: FileScanTask) -> Self {
        task.validate()?;
        Ok(task)
    }
}

/// Whether `offsets` can split a file of `file_size_in_bytes` bytes: non-empty, strictly
/// ascending, and below the file size. Java's `BaseFile.splitOffsets` returns no offsets when
/// the last one is not below the file size, and `BaseContentScanTask.split` cuts on them only
/// when they are strictly ascending, falling back to fixed-size splits otherwise; the spec
/// requires the list to be sorted ascending.
pub(crate) fn split_offsets_are_well_defined(offsets: &[u64], file_size_in_bytes: u64) -> bool {
    offsets
        .last()
        .is_some_and(|&last| last < file_size_in_bytes)
        && offsets.windows(2).all(|pair| pair[0] < pair[1])
}

#[derive(Debug)]
pub(crate) struct DeleteFileContext {
    pub(crate) manifest_entry: ManifestEntryRef,
    pub(crate) partition_spec_id: i32,
    /// The delete file's partition spec, or `None` if the table metadata does not have it.
    /// Building the delete file index fails for an equality delete without one.
    pub(crate) partition_spec: Option<PartitionSpecRef>,
}

impl TryFrom<&DeleteFileContext> for FileScanTaskDeleteFile {
    type Error = Error;

    fn try_from(ctx: &DeleteFileContext) -> Result<Self> {
        // The manifest stores these as i64. Convert here so a negative byte offset is
        // rejected once at the boundary, for every delete-file kind rather than only
        // deletion vectors, instead of being carried inward and re-checked per consumer.
        let file_path = ctx.manifest_entry.file_path();
        let to_offset = |value: Option<i64>, field: &str| -> Result<Option<u64>> {
            value
                .map(|value| {
                    u64::try_from(value).map_err(|_| {
                        invalid_data!("delete file {file_path} has negative {field} {value}")
                    })
                })
                .transpose()
        };

        FileScanTaskDeleteFile::builder()
            .with_file_path(ctx.manifest_entry.file_path().to_string())
            .with_file_size_in_bytes(ctx.manifest_entry.file_size_in_bytes())
            .with_file_type(ctx.manifest_entry.content_type())
            .with_file_format(ctx.manifest_entry.data_file().file_format())
            .with_partition_spec_id(ctx.partition_spec_id)
            .with_equality_ids(ctx.manifest_entry.data_file.equality_ids.clone())
            .with_referenced_data_file(ctx.manifest_entry.data_file.referenced_data_file.clone())
            .with_content_offset(to_offset(
                ctx.manifest_entry.data_file.content_offset,
                "content_offset",
            )?)
            .with_content_size_in_bytes(to_offset(
                ctx.manifest_entry.data_file.content_size_in_bytes,
                "content_size_in_bytes",
            )?)
            .with_record_count(Some(ctx.manifest_entry.record_count()))
            .with_key_metadata(
                ctx.manifest_entry
                    .data_file
                    .key_metadata
                    .as_deref()
                    .map(Box::from),
            )
            .build()
    }
}

/// A task to scan part of file.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, TypedBuilder)]
#[serde(try_from = "crate::scan::task::_serde::FileScanTaskDeleteFileSerde")]
#[builder(
    field_defaults(setter(prefix = "with_")),
    build_method(into = Result<FileScanTaskDeleteFile>)
)]
pub struct FileScanTaskDeleteFile {
    /// The delete file path
    file_path: String,

    /// The total size of the delete file in bytes. Tasks planned from manifest entries carry
    /// the recorded size, unless the scan was built with
    /// [`TableScanBuilder::with_ignore_delete_file_sizes`](crate::scan::TableScanBuilder::with_ignore_delete_file_sizes).
    /// An externally constructed task may pass `None` when the size is
    /// unavailable or the recorded size can't be trusted, such as position delete files
    /// rewritten by `rewrite_table_path` before Iceberg Java 1.12.0
    /// (<https://github.com/apache/iceberg/issues/12554>). The Parquet delete-file loader then
    /// resolves it with one metadata request when the file is first loaded. Deletion vectors
    /// do not use it.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[builder(setter(strip_option(fallback = with_file_size_in_bytes_opt)))]
    file_size_in_bytes: Option<u64>,

    /// delete file type
    file_type: DataContentType,

    /// The delete file's format, from the manifest entry. A `PositionDeletes` entry written as
    /// `Puffin` is a V3 deletion vector; one written as `Parquet` is a position delete file.
    file_format: DataFileFormat,

    /// partition id
    partition_spec_id: i32,

    /// equality ids for equality deletes (null for anything other than equality-deletes)
    #[builder(default)]
    equality_ids: Option<Vec<i32>>,

    /// For a deletion vector, the location of the data file whose rows it deletes. Required for
    /// deletion vectors, and may also be set on a position delete file scoped to one data file.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[builder(default)]
    referenced_data_file: Option<String>,

    /// For a deletion vector, the offset of the blob within its Puffin file. Set only for
    /// deletion vectors, where it locates the blob for direct access. Unsigned because it is a
    /// byte offset: a negative value is rejected once, when the task is built from a manifest
    /// entry, rather than re-checked by every consumer.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[builder(default)]
    content_offset: Option<u64>,

    /// For a deletion vector, the length in bytes of the blob within its Puffin file.
    /// Required together with `content_offset`; both are absent for non-DV delete files.
    /// Unsigned for the same reason as `content_offset`.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[builder(default)]
    content_size_in_bytes: Option<u64>,

    /// The number of records in the delete file, from the manifest entry; for a deletion vector,
    /// the cardinality of its bitmap. `None` only for a task not built from a manifest entry.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[builder(default)]
    record_count: Option<u64>,

    /// Key metadata for an encrypted delete file. When present, the reader uses this to
    /// decrypt the file: for a Parquet equality or position delete file, this builds
    /// `FileDecryptionProperties` (Parquet Modular Encryption); for a deletion vector, whose
    /// Puffin file has no native encryption, this wraps the range read in an
    /// `EncryptedInputFile` (AGS1 stream encryption).
    ///
    /// Same plaintext-DEK trust boundary as [`FileScanTask::key_metadata`]:
    /// this is serialized into the scan plan and crosses the planner -> worker
    /// channel in the clear for the standard encryption scheme.
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[builder(default)]
    key_metadata: Option<Box<[u8]>>,
}

mod _serde {
    use std::sync::Arc;

    use serde::{Deserialize, Serialize};

    use super::{FileScanTask, FileScanTaskColumnStats, FileScanTaskDeleteFile};
    use crate::error::invalid_data;
    use crate::expr::BoundPredicate;
    use crate::spec::{
        DataContentType, DataFileFormat, Literal, NameMapping, PartitionSpec, RawLiteral,
        SchemaRef, SortOrderRef, StructType, Type,
    };
    use crate::{Error, Result};

    #[derive(Deserialize)]
    pub(super) struct FileScanTaskSerde {
        file_size_in_bytes: u64,
        start: u64,
        length: u64,
        record_count: Option<u64>,
        first_row_id: Option<i64>,
        data_sequence_number: Option<i64>,
        data_file_path: String,
        data_file_format: DataFileFormat,
        schema: SchemaRef,
        #[serde(default)]
        equality_delete_schema: Option<SchemaRef>,
        project_field_ids: Vec<i32>,
        predicate: Option<BoundPredicate>,
        deletes: Vec<FileScanTaskDeleteFile>,
        #[serde(default)]
        partition: Option<RawLiteral>,
        #[serde(default)]
        partition_spec: Option<Arc<PartitionSpec>>,
        #[serde(default)]
        name_mapping: Option<Arc<NameMapping>>,
        #[serde(default)]
        unified_partition_type: Option<Arc<StructType>>,
        #[serde(default)]
        sort_order_id: Option<i32>,
        #[serde(default)]
        split_offsets: Option<Vec<u64>>,
        #[serde(default)]
        sort_order: Option<SortOrderRef>,
        #[serde(default)]
        column_stats: Option<FileScanTaskColumnStats>,
        case_sensitive: bool,
        #[serde(default)]
        key_metadata: Option<Box<[u8]>>,
    }

    #[derive(Serialize)]
    struct FileScanTaskRefSerde<'a> {
        file_size_in_bytes: u64,
        start: u64,
        length: u64,
        #[serde(skip_serializing_if = "Option::is_none")]
        record_count: Option<u64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        first_row_id: Option<i64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        data_sequence_number: Option<i64>,
        data_file_path: &'a str,
        data_file_format: DataFileFormat,
        schema: &'a SchemaRef,
        #[serde(skip_serializing_if = "Option::is_none")]
        equality_delete_schema: Option<&'a SchemaRef>,
        project_field_ids: &'a [i32],
        #[serde(skip_serializing_if = "Option::is_none")]
        predicate: Option<&'a BoundPredicate>,
        deletes: &'a [FileScanTaskDeleteFile],
        #[serde(skip_serializing_if = "Option::is_none")]
        partition: Option<RawLiteral>,
        #[serde(skip_serializing_if = "Option::is_none")]
        partition_spec: Option<&'a Arc<PartitionSpec>>,
        #[serde(skip_serializing_if = "Option::is_none")]
        name_mapping: Option<&'a Arc<NameMapping>>,
        #[serde(skip_serializing_if = "Option::is_none")]
        unified_partition_type: Option<&'a Arc<StructType>>,
        #[serde(skip_serializing_if = "Option::is_none")]
        sort_order_id: Option<i32>,
        #[serde(skip_serializing_if = "Option::is_none")]
        split_offsets: Option<&'a [u64]>,
        #[serde(skip_serializing_if = "Option::is_none")]
        sort_order: Option<&'a SortOrderRef>,
        #[serde(skip_serializing_if = "Option::is_none")]
        column_stats: Option<&'a FileScanTaskColumnStats>,
        case_sensitive: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        key_metadata: Option<&'a [u8]>,
    }

    fn partition_type(
        partition_spec: Option<&PartitionSpec>,
        schema: &crate::spec::Schema,
    ) -> Result<Type> {
        let partition_type = match partition_spec {
            Some(partition_spec) => partition_spec.partition_type(schema)?,
            None => PartitionSpec::unpartition_spec().partition_type(schema)?,
        };
        Ok(Type::Struct(partition_type))
    }

    impl<'a> TryFrom<&'a FileScanTask> for FileScanTaskRefSerde<'a> {
        type Error = Error;

        fn try_from(value: &'a FileScanTask) -> Result<Self> {
            let partition = value
                .partition
                .as_ref()
                .map(|partition| {
                    let partition_type =
                        partition_type(value.partition_spec.as_deref(), &value.schema)?;
                    RawLiteral::try_from(Literal::Struct(partition.clone()), &partition_type)
                })
                .transpose()?;

            Ok(Self {
                file_size_in_bytes: value.file_size_in_bytes,
                start: value.start,
                length: value.length,
                record_count: value.record_count,
                first_row_id: value.first_row_id,
                data_sequence_number: value.data_sequence_number,
                data_file_path: &value.data_file_path,
                data_file_format: value.data_file_format,
                schema: &value.schema,
                equality_delete_schema: value.equality_delete_schema.as_ref(),
                project_field_ids: &value.project_field_ids,
                predicate: value.predicate.as_ref(),
                deletes: &value.deletes,
                partition,
                partition_spec: value.partition_spec.as_ref(),
                name_mapping: value.name_mapping.as_ref(),
                unified_partition_type: value.unified_partition_type.as_ref(),
                sort_order_id: value.sort_order_id,
                split_offsets: value.split_offsets.as_deref(),
                sort_order: value.sort_order.as_ref(),
                column_stats: value.column_stats.as_deref(),
                case_sensitive: value.case_sensitive,
                key_metadata: value.key_metadata.as_deref(),
            })
        }
    }

    impl Serialize for FileScanTask {
        fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
        where S: serde::Serializer {
            FileScanTaskRefSerde::try_from(self)
                .map_err(serde::ser::Error::custom)?
                .serialize(serializer)
        }
    }

    impl TryFrom<FileScanTaskSerde> for FileScanTask {
        type Error = Error;

        fn try_from(value: FileScanTaskSerde) -> Result<Self> {
            let partition = value
                .partition
                .map(|partition| {
                    let partition_type =
                        partition_type(value.partition_spec.as_deref(), &value.schema)?;
                    match partition.try_into(&partition_type)? {
                        Some(Literal::Struct(partition)) => Ok(partition),
                        _ => Err(invalid_data!("FileScanTask partition must be a struct")),
                    }
                })
                .transpose()?;

            Self::builder()
                .with_file_size_in_bytes(value.file_size_in_bytes)
                .with_start(value.start)
                .with_length(value.length)
                .with_record_count(value.record_count)
                .with_first_row_id(value.first_row_id)
                .with_data_sequence_number(value.data_sequence_number)
                .with_data_file_path(value.data_file_path)
                .with_data_file_format(value.data_file_format)
                .with_schema(value.schema)
                .with_equality_delete_schema(value.equality_delete_schema)
                .with_project_field_ids(value.project_field_ids)
                .with_predicate(value.predicate)
                .with_deletes(value.deletes)
                .with_partition(partition)
                .with_partition_spec(value.partition_spec)
                .with_name_mapping(value.name_mapping)
                .with_unified_partition_type(value.unified_partition_type)
                .with_sort_order_id(value.sort_order_id)
                .with_split_offsets(value.split_offsets)
                .with_sort_order(value.sort_order)
                .with_column_stats(value.column_stats)
                .with_case_sensitive(value.case_sensitive)
                .with_key_metadata(value.key_metadata)
                .build()
        }
    }

    #[derive(Deserialize)]
    pub(super) struct FileScanTaskDeleteFileSerde {
        file_path: String,
        #[serde(default)]
        file_size_in_bytes: Option<u64>,
        file_type: DataContentType,
        file_format: DataFileFormat,
        partition_spec_id: i32,
        equality_ids: Option<Vec<i32>>,
        #[serde(default)]
        referenced_data_file: Option<String>,
        #[serde(default)]
        content_offset: Option<u64>,
        #[serde(default)]
        content_size_in_bytes: Option<u64>,
        #[serde(default)]
        record_count: Option<u64>,
        #[serde(default)]
        key_metadata: Option<Box<[u8]>>,
    }

    impl TryFrom<FileScanTaskDeleteFileSerde> for FileScanTaskDeleteFile {
        type Error = Error;

        fn try_from(value: FileScanTaskDeleteFileSerde) -> Result<Self> {
            Self::builder()
                .with_file_path(value.file_path)
                .with_file_size_in_bytes_opt(value.file_size_in_bytes)
                .with_file_type(value.file_type)
                .with_file_format(value.file_format)
                .with_partition_spec_id(value.partition_spec_id)
                .with_equality_ids(value.equality_ids)
                .with_referenced_data_file(value.referenced_data_file)
                .with_content_offset(value.content_offset)
                .with_content_size_in_bytes(value.content_size_in_bytes)
                .with_record_count(value.record_count)
                .with_key_metadata(value.key_metadata)
                .build()
        }
    }

    /// Serializes column bounds as their type and the spec's single-value binary encoding,
    /// because the JSON encoding of [`RawLiteral`] does not round-trip every float value.
    pub(super) mod bounds {
        use std::collections::HashMap;

        use serde::ser::SerializeMap;
        use serde::{Deserialize, Deserializer, Serialize, Serializer};
        use serde_bytes::ByteBuf;

        use crate::spec::{Datum, PrimitiveType};

        #[derive(Serialize, Deserialize)]
        struct BoundSerde {
            r#type: PrimitiveType,
            bytes: ByteBuf,
        }

        pub(in crate::scan::task) fn serialize<S: Serializer>(
            bounds: &HashMap<i32, Datum>,
            serializer: S,
        ) -> Result<S::Ok, S::Error> {
            let mut map = serializer.serialize_map(Some(bounds.len()))?;
            for (field_id, datum) in bounds {
                let bound = BoundSerde {
                    r#type: datum.data_type().clone(),
                    bytes: datum.to_bytes().map_err(serde::ser::Error::custom)?,
                };
                map.serialize_entry(field_id, &bound)?;
            }
            map.end()
        }

        pub(in crate::scan::task) fn deserialize<'de, D: Deserializer<'de>>(
            deserializer: D,
        ) -> Result<HashMap<i32, Datum>, D::Error> {
            HashMap::<i32, BoundSerde>::deserialize(deserializer)?
                .into_iter()
                .map(|(field_id, bound)| {
                    Datum::try_from_bytes(&bound.bytes, bound.r#type)
                        .map(|datum| (field_id, datum))
                        .map_err(serde::de::Error::custom)
                })
                .collect()
        }
    }
}

impl FileScanTaskDeleteFile {
    /// Returns the delete file path.
    pub fn file_path(&self) -> &str {
        &self.file_path
    }

    /// Returns the total size of the delete file in bytes, or `None` if the task does not
    /// carry it.
    pub fn file_size_in_bytes(&self) -> Option<u64> {
        self.file_size_in_bytes
    }

    /// Returns the delete file content type.
    pub fn file_type(&self) -> DataContentType {
        self.file_type
    }

    /// Returns the delete file format.
    pub fn file_format(&self) -> DataFileFormat {
        self.file_format
    }

    /// Returns the partition spec id.
    pub fn partition_spec_id(&self) -> i32 {
        self.partition_spec_id
    }

    /// Returns the equality field ids for an equality delete file.
    pub fn equality_ids(&self) -> Option<&[i32]> {
        self.equality_ids.as_deref()
    }

    /// Returns the referenced data file path.
    pub fn referenced_data_file(&self) -> Option<&str> {
        self.referenced_data_file.as_deref()
    }

    /// Returns the deletion vector blob offset.
    pub fn content_offset(&self) -> Option<u64> {
        self.content_offset
    }

    /// Returns the deletion vector blob size in bytes.
    pub fn content_size_in_bytes(&self) -> Option<u64> {
        self.content_size_in_bytes
    }

    /// Returns the number of records in the delete file.
    pub fn record_count(&self) -> Option<u64> {
        self.record_count
    }

    /// Returns the key metadata for the encrypted delete file.
    pub fn key_metadata(&self) -> Option<&[u8]> {
        self.key_metadata.as_deref()
    }

    pub(crate) fn clear_file_size_in_bytes(&mut self) {
        self.file_size_in_bytes = None;
    }

    fn is_deletion_vector(&self) -> bool {
        self.file_type == DataContentType::PositionDeletes
            && self.file_format == DataFileFormat::Puffin
    }

    fn validate(&self) -> Result<()> {
        // Negative offsets/sizes are unrepresentable: both fields are u64, and the
        // conversion from the manifest entry's i64 rejects a negative there.

        // Spec: `content_size_in_bytes` is required whenever `content_offset` is
        // present, for every delete-file kind (not only deletion vectors).
        if self.content_offset.is_some() && self.content_size_in_bytes.is_none() {
            return Err(invalid_data!(
                "delete file {} is missing content_size_in_bytes while content_offset is present",
                self.file_path
            ));
        }

        // Presence of the deletion-vector coordinates is required only for
        // deletion vectors; other delete files legitimately carry none of these.
        if !self.is_deletion_vector() {
            return Ok(());
        }

        let missing = if self.referenced_data_file.is_none() {
            Some("referenced_data_file")
        } else if self.content_offset.is_none() {
            Some("content_offset")
        } else if self.content_size_in_bytes.is_none() {
            Some("content_size_in_bytes")
        } else if self.record_count.is_none() {
            Some("record_count")
        } else {
            None
        };

        if let Some(field) = missing {
            return Err(invalid_data!(
                "deletion vector {} is missing {field}",
                self.file_path
            ));
        }

        Ok(())
    }
}

impl From<FileScanTaskDeleteFile> for Result<FileScanTaskDeleteFile> {
    fn from(task: FileScanTaskDeleteFile) -> Self {
        task.validate()?;
        Ok(task)
    }
}

/// Column statistics of a [`FileScanTask`]'s data file, keyed by field id and limited to the
/// columns requested for the scan.
///
/// A requested column missing from a map has unknown statistics of that kind. Bounds are
/// inclusive, and all statistics cover the whole file, not the scan's filter, delete files or
/// task splits.
///
/// A manifest written before a type promotion stores the narrower type, so bounds are promoted to
/// the column's type in the scan schema: `int` to `long`, `float` to `double`, and a decimal to a
/// wider precision with the same scale. A bound of any other type is omitted.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize, TypedBuilder)]
#[builder(field_defaults(default, setter(prefix = "with_")))]
pub struct FileScanTaskColumnStats {
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    column_sizes: HashMap<i32, u64>,

    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    value_counts: HashMap<i32, u64>,

    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    null_value_counts: HashMap<i32, u64>,

    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    nan_value_counts: HashMap<i32, u64>,

    #[serde(
        default,
        skip_serializing_if = "HashMap::is_empty",
        with = "crate::scan::task::_serde::bounds"
    )]
    lower_bounds: HashMap<i32, Datum>,

    #[serde(
        default,
        skip_serializing_if = "HashMap::is_empty",
        with = "crate::scan::task::_serde::bounds"
    )]
    upper_bounds: HashMap<i32, Datum>,
}

/// The field id and type of each column whose statistics a scan keeps.
pub(crate) type ColumnStatsColumns = Arc<[(i32, PrimitiveType)]>;

/// Returns `bound` typed as `column_type`, or `None` if it cannot be promoted to it.
fn bound_as_column_type(bound: &Datum, column_type: &PrimitiveType) -> Option<Datum> {
    if bound.data_type() == column_type {
        return Some(bound.clone());
    }
    // A date bound that overflows the promoted timestamp type is dropped, which
    // only loses pruning for that column.
    if let Ok(Some(promoted)) = bound.promote_to(column_type) {
        return Some(promoted);
    }
    match (bound.data_type(), column_type) {
        (
            PrimitiveType::Decimal {
                precision: from_precision,
                scale: from_scale,
            },
            PrimitiveType::Decimal { precision, scale },
        ) if from_scale == scale && from_precision <= precision => {
            Some(Datum::new(column_type.clone(), bound.literal().clone()))
        }
        _ => None,
    }
}

impl FileScanTaskColumnStats {
    pub(crate) fn from_data_file(data_file: &DataFile, columns: &[(i32, PrimitiveType)]) -> Self {
        fn retain<V: Clone>(
            map: &HashMap<i32, V>,
            columns: &[(i32, PrimitiveType)],
        ) -> HashMap<i32, V> {
            if map.is_empty() {
                return HashMap::new();
            }
            let mut retained = HashMap::with_capacity(columns.len().min(map.len()));
            retained.extend(
                columns
                    .iter()
                    .filter_map(|(id, _)| map.get(id).map(|value| (*id, value.clone()))),
            );
            retained
        }

        fn retain_bounds(
            bounds: &HashMap<i32, Datum>,
            columns: &[(i32, PrimitiveType)],
        ) -> HashMap<i32, Datum> {
            if bounds.is_empty() {
                return HashMap::new();
            }
            let mut retained = HashMap::with_capacity(columns.len().min(bounds.len()));
            retained.extend(columns.iter().filter_map(|(id, column_type)| {
                let bound = bound_as_column_type(bounds.get(id)?, column_type)?;
                Some((*id, bound))
            }));
            retained
        }

        Self {
            column_sizes: retain(data_file.column_sizes(), columns),
            value_counts: retain(data_file.value_counts(), columns),
            null_value_counts: retain(data_file.null_value_counts(), columns),
            nan_value_counts: retain(data_file.nan_value_counts(), columns),
            lower_bounds: retain_bounds(data_file.lower_bounds(), columns),
            upper_bounds: retain_bounds(data_file.upper_bounds(), columns),
        }
    }

    /// Returns the size in bytes of each column's data in the file, per field id.
    pub fn column_sizes(&self) -> &HashMap<i32, u64> {
        &self.column_sizes
    }

    /// Returns the number of values per field id, including nulls and NaNs.
    pub fn value_counts(&self) -> &HashMap<i32, u64> {
        &self.value_counts
    }

    /// Returns the number of null values per field id.
    pub fn null_value_counts(&self) -> &HashMap<i32, u64> {
        &self.null_value_counts
    }

    /// Returns the number of NaN values per field id.
    pub fn nan_value_counts(&self) -> &HashMap<i32, u64> {
        &self.nan_value_counts
    }

    /// Returns the inclusive lower bound per field id.
    pub fn lower_bounds(&self) -> &HashMap<i32, Datum> {
        &self.lower_bounds
    }

    /// Returns the inclusive upper bound per field id.
    pub fn upper_bounds(&self) -> &HashMap<i32, Datum> {
        &self.upper_bounds
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use crate::ErrorKind;
    use crate::spec::{
        DataFileBuilder, Literal, ManifestEntry, ManifestStatus, NestedField, PrimitiveLiteral,
        PrimitiveType, Transform, Type,
    };

    fn build_file_scan_task(
        schema: SchemaRef,
        partition: Option<Struct>,
        partition_spec: Option<Arc<PartitionSpec>>,
    ) -> Result<FileScanTask> {
        FileScanTask::builder()
            .with_file_size_in_bytes(100)
            .with_start(0)
            .with_length(100)
            .with_data_file_path("data_file_path".to_string())
            .with_data_file_format(DataFileFormat::Parquet)
            .with_schema(schema)
            .with_project_field_ids(vec![])
            .with_partition(partition)
            .with_partition_spec(partition_spec)
            .with_case_sensitive(false)
            .build()
    }

    fn schema_and_spec(
        primitive_type: PrimitiveType,
        transform: Transform,
    ) -> (SchemaRef, Arc<PartitionSpec>) {
        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![Arc::new(NestedField::required(
                    1,
                    "x",
                    Type::Primitive(primitive_type),
                ))])
                .build()
                .unwrap(),
        );
        let partition_spec = Arc::new(
            PartitionSpec::builder(schema.clone())
                .add_partition_field("x", "x_partition", transform)
                .unwrap()
                .build()
                .unwrap(),
        );
        (schema, partition_spec)
    }

    fn build_delete_file_task(
        file_type: DataContentType,
        file_format: DataFileFormat,
    ) -> Result<FileScanTaskDeleteFile> {
        FileScanTaskDeleteFile::builder()
            .with_file_path("delete-file".to_string())
            .with_file_size_in_bytes(100)
            .with_file_type(file_type)
            .with_file_format(file_format)
            .with_partition_spec_id(0)
            .build()
    }

    fn assert_delete_file_builder_error(
        result: Result<FileScanTaskDeleteFile>,
        expected_message: &str,
    ) {
        match result {
            Ok(task) => panic!(
                "expected delete file builder to fail with `{expected_message}`, but got Ok({task:?})"
            ),
            Err(err) => {
                assert_eq!(err.kind(), ErrorKind::DataInvalid);
                assert_eq!(err.message(), expected_message);
            }
        }
    }

    #[test]
    fn test_file_scan_task_builder_rejects_non_empty_partition_without_spec() {
        // Regression test for https://github.com/apache/iceberg-rust/issues/3130.
        let err = build_file_scan_task(
            Arc::new(Schema::builder().build().unwrap()),
            Some(Struct::from_iter([Some(Literal::long(42))])),
            None,
        )
        .unwrap_err();

        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert_eq!(
            err.message(),
            "Non-empty FileScanTask partition requires a partition spec"
        );
    }

    #[test]
    fn test_file_scan_task_builder_accepts_empty_partition_without_spec() {
        build_file_scan_task(
            Arc::new(Schema::builder().build().unwrap()),
            Some(Struct::empty()),
            None,
        )
        .unwrap();
    }

    #[test]
    fn test_file_scan_task_builder_rejects_partitioned_spec_without_partition() {
        let (schema, partition_spec) = schema_and_spec(PrimitiveType::Long, Transform::Identity);

        let err = build_file_scan_task(schema, None, Some(partition_spec)).unwrap_err();

        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert_eq!(
            err.message(),
            "FileScanTask with a partitioned spec requires partition values"
        );
    }

    #[test]
    fn test_file_scan_task_builder_accepts_unpartitioned_spec_without_partition() {
        build_file_scan_task(
            Arc::new(Schema::builder().build().unwrap()),
            None,
            Some(Arc::new(PartitionSpec::unpartition_spec())),
        )
        .unwrap();
    }

    #[test]
    fn test_file_scan_task_serde_keeps_equality_delete_schema() {
        let (equality_delete_schema, _) = schema_and_spec(PrimitiveType::Long, Transform::Identity);
        let task = FileScanTask::builder()
            .with_file_size_in_bytes(100)
            .with_start(0)
            .with_length(100)
            .with_data_file_path("data_file_path".to_string())
            .with_data_file_format(DataFileFormat::Parquet)
            .with_schema(Arc::new(Schema::builder().build().unwrap()))
            .with_equality_delete_schema(Some(equality_delete_schema))
            .with_project_field_ids(vec![])
            .with_case_sensitive(false)
            .build()
            .unwrap();

        let serialized = serde_json::to_string(&task).unwrap();

        assert_eq!(
            serde_json::from_str::<FileScanTask>(&serialized).unwrap(),
            task
        );
    }

    fn build_file_scan_task_with_split_offsets(
        split_offsets: Option<Vec<u64>>,
    ) -> Result<FileScanTask> {
        FileScanTask::builder()
            .with_file_size_in_bytes(100)
            .with_start(0)
            .with_length(100)
            .with_data_file_path("data_file_path".to_string())
            .with_data_file_format(DataFileFormat::Parquet)
            .with_schema(Arc::new(Schema::builder().build().unwrap()))
            .with_project_field_ids(vec![])
            .with_split_offsets(split_offsets)
            .with_case_sensitive(false)
            .build()
    }

    #[test]
    fn test_file_scan_task_builder_rejects_split_offsets_that_are_not_well_defined() {
        let err = build_file_scan_task_with_split_offsets(Some(vec![4, 100])).unwrap_err();

        assert_eq!(
            (err.kind(), err.message()),
            (
                ErrorKind::DataInvalid,
                "FileScanTask split offsets for data_file_path must be non-empty, strictly ascending, and below the file size 100, got [4, 100]"
            )
        );
    }

    #[test]
    fn test_file_scan_task_builder_rejects_partition_arity_mismatch() {
        let (schema, partition_spec) = schema_and_spec(PrimitiveType::Long, Transform::Identity);

        let err =
            build_file_scan_task(schema, Some(Struct::empty()), Some(partition_spec)).unwrap_err();

        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert!(err.message().contains("partition has 0 fields"));
        assert!(err.message().contains("partition spec has 1 fields"));
    }

    #[test]
    fn test_file_scan_task_builder_accepts_dropped_partition_source_column() {
        let (_historical_schema, partition_spec) =
            schema_and_spec(PrimitiveType::Long, Transform::Identity);
        let current_schema = Arc::new(
            Schema::builder()
                .with_fields(vec![Arc::new(NestedField::required(
                    2,
                    "y",
                    Type::Primitive(PrimitiveType::String),
                ))])
                .build()
                .unwrap(),
        );

        build_file_scan_task(
            current_schema,
            Some(Struct::from_iter([Some(Literal::long(42))])),
            Some(partition_spec),
        )
        .unwrap();
    }

    #[test]
    fn test_file_scan_task_builder_rejects_partition_spec_incompatible_with_schema() {
        let (_historical_schema, partition_spec) =
            schema_and_spec(PrimitiveType::Timestamp, Transform::Day);
        let current_schema = Arc::new(
            Schema::builder()
                .with_fields(vec![Arc::new(NestedField::required(
                    1,
                    "x",
                    Type::Primitive(PrimitiveType::String),
                ))])
                .build()
                .unwrap(),
        );

        let err = build_file_scan_task(
            current_schema,
            Some(Struct::from_iter([Some(Literal::date(20_000))])),
            Some(partition_spec),
        )
        .unwrap_err();

        assert_eq!(err.kind(), ErrorKind::DataInvalid);
    }

    #[test]
    fn test_delete_file_builder_accepts_valid_deletion_vector() {
        let task = FileScanTaskDeleteFile::builder()
            .with_file_path("dv.puffin".to_string())
            .with_file_size_in_bytes(100)
            .with_file_type(DataContentType::PositionDeletes)
            .with_file_format(DataFileFormat::Puffin)
            .with_partition_spec_id(7)
            .with_referenced_data_file(Some("data.parquet".to_string()))
            .with_content_offset(Some(11))
            .with_content_size_in_bytes(Some(13))
            .with_record_count(Some(3))
            .with_key_metadata(Some(vec![17, 19].into_boxed_slice()))
            .build()
            .unwrap();

        assert_eq!(task.file_path(), "dv.puffin");
        assert_eq!(task.file_size_in_bytes(), Some(100));
        assert_eq!(task.file_type(), DataContentType::PositionDeletes);
        assert_eq!(task.file_format(), DataFileFormat::Puffin);
        assert_eq!(task.partition_spec_id(), 7);
        assert_eq!(task.equality_ids(), None);
        assert_eq!(task.referenced_data_file(), Some("data.parquet"));
        assert_eq!(task.content_offset(), Some(11));
        assert_eq!(task.content_size_in_bytes(), Some(13));
        assert_eq!(task.record_count(), Some(3));
        assert_eq!(task.key_metadata(), Some([17, 19].as_slice()));
    }

    #[test]
    fn test_delete_file_builder_rejects_dv_missing_referenced_data_file() {
        assert_delete_file_builder_error(
            FileScanTaskDeleteFile::builder()
                .with_file_path("dv.puffin".to_string())
                .with_file_size_in_bytes(100)
                .with_file_type(DataContentType::PositionDeletes)
                .with_file_format(DataFileFormat::Puffin)
                .with_partition_spec_id(0)
                .with_content_offset(Some(7))
                .with_content_size_in_bytes(Some(11))
                .with_record_count(Some(3))
                .build(),
            "deletion vector dv.puffin is missing referenced_data_file",
        );
    }

    #[test]
    fn test_delete_file_builder_rejects_dv_missing_content_offset() {
        assert_delete_file_builder_error(
            FileScanTaskDeleteFile::builder()
                .with_file_path("dv.puffin".to_string())
                .with_file_size_in_bytes(100)
                .with_file_type(DataContentType::PositionDeletes)
                .with_file_format(DataFileFormat::Puffin)
                .with_partition_spec_id(0)
                .with_referenced_data_file(Some("data.parquet".to_string()))
                .with_content_size_in_bytes(Some(11))
                .with_record_count(Some(3))
                .build(),
            "deletion vector dv.puffin is missing content_offset",
        );
    }

    #[test]
    fn test_delete_file_builder_rejects_dv_missing_content_size() {
        assert_delete_file_builder_error(
            FileScanTaskDeleteFile::builder()
                .with_file_path("dv.puffin".to_string())
                .with_file_size_in_bytes(100)
                .with_file_type(DataContentType::PositionDeletes)
                .with_file_format(DataFileFormat::Puffin)
                .with_partition_spec_id(0)
                .with_referenced_data_file(Some("data.parquet".to_string()))
                .with_content_offset(Some(7))
                .with_record_count(Some(3))
                .build(),
            "delete file dv.puffin is missing content_size_in_bytes while content_offset is present",
        );
    }

    #[test]
    fn test_delete_file_builder_rejects_dv_missing_record_count() {
        assert_delete_file_builder_error(
            FileScanTaskDeleteFile::builder()
                .with_file_path("dv.puffin".to_string())
                .with_file_size_in_bytes(100)
                .with_file_type(DataContentType::PositionDeletes)
                .with_file_format(DataFileFormat::Puffin)
                .with_partition_spec_id(0)
                .with_referenced_data_file(Some("data.parquet".to_string()))
                .with_content_offset(Some(7))
                .with_content_size_in_bytes(Some(11))
                .build(),
            "deletion vector dv.puffin is missing record_count",
        );
    }

    #[test]
    fn test_delete_file_builder_rejects_non_dv_offset_without_size() {
        // Spec pairing rule applies to every delete-file kind: a Parquet
        // position-delete file that carries a content_offset must also carry a
        // content_size_in_bytes, even though it is not a deletion vector.
        assert_delete_file_builder_error(
            FileScanTaskDeleteFile::builder()
                .with_file_path("position-deletes.parquet".to_string())
                .with_file_size_in_bytes(100)
                .with_file_type(DataContentType::PositionDeletes)
                .with_file_format(DataFileFormat::Parquet)
                .with_partition_spec_id(0)
                .with_content_offset(Some(7))
                .build(),
            "delete file position-deletes.parquet is missing content_size_in_bytes while content_offset is present",
        );
    }

    fn delete_manifest_entry(
        file_path: &str,
        file_format: DataFileFormat,
        content_offset: Option<i64>,
        content_size_in_bytes: Option<i64>,
    ) -> DeleteFileContext {
        let mut data_file = DataFileBuilder::default()
            .content(DataContentType::PositionDeletes)
            .file_path(file_path.to_string())
            .file_format(file_format)
            .partition(Struct::empty())
            .record_count(3)
            .file_size_in_bytes(100)
            .column_sizes(HashMap::new())
            .value_counts(HashMap::new())
            .null_value_counts(HashMap::new())
            .partition_spec_id(0)
            .referenced_data_file(Some("data.parquet".to_string()))
            .build()
            .unwrap();
        data_file.content_offset = content_offset;
        data_file.content_size_in_bytes = content_size_in_bytes;

        DeleteFileContext {
            manifest_entry: Arc::new(
                ManifestEntry::builder()
                    .status(ManifestStatus::Added)
                    .data_file(data_file)
                    .build(),
            ),
            partition_spec_id: 0,
            partition_spec: None,
        }
    }

    fn assert_delete_context_error(ctx: &DeleteFileContext, expected_message: &str) {
        match FileScanTaskDeleteFile::try_from(ctx) {
            Ok(task) => panic!(
                "expected conversion to fail with `{expected_message}`, but got Ok({task:?})"
            ),
            Err(error) => {
                assert_eq!(error.kind(), ErrorKind::DataInvalid);
                assert!(
                    error.message().contains(expected_message),
                    "expected `{expected_message}`, got `{}`",
                    error.message()
                );
            }
        }
    }

    /// The manifest entry supplies `content_offset` / `content_size_in_bytes` as
    /// `i64`; the conversion into a task rejects a negative value as it enters,
    /// since the task fields are `u64`.
    #[test]
    fn test_delete_context_rejects_negative_dv_offset() {
        assert_delete_context_error(
            &delete_manifest_entry("dv.puffin", DataFileFormat::Puffin, Some(-1), Some(11)),
            "delete file dv.puffin has negative content_offset -1",
        );
    }

    #[test]
    fn test_delete_context_rejects_negative_dv_size() {
        assert_delete_context_error(
            &delete_manifest_entry("dv.puffin", DataFileFormat::Puffin, Some(7), Some(-1)),
            "delete file dv.puffin has negative content_size_in_bytes -1",
        );
    }

    /// The negative-coordinate check applies to every delete-file kind, including
    /// a Parquet position-delete file rather than only deletion vectors.
    #[test]
    fn test_delete_context_rejects_negative_coordinates_for_non_dv() {
        assert_delete_context_error(
            &delete_manifest_entry(
                "position-deletes.parquet",
                DataFileFormat::Parquet,
                Some(-1),
                None,
            ),
            "delete file position-deletes.parquet has negative content_offset -1",
        );
        assert_delete_context_error(
            &delete_manifest_entry(
                "position-deletes.parquet",
                DataFileFormat::Parquet,
                None,
                Some(-1),
            ),
            "delete file position-deletes.parquet has negative content_size_in_bytes -1",
        );
    }

    #[test]
    fn test_bound_as_column_type() {
        let decimal = |precision, scale| PrimitiveType::Decimal { precision, scale };
        let decimal_datum =
            |precision, scale| Datum::new(decimal(precision, scale), PrimitiveLiteral::Int128(150));
        let cases = [
            (Datum::int(-5), PrimitiveType::Long, Some(Datum::long(-5))),
            (
                Datum::float(f32::NEG_INFINITY),
                PrimitiveType::Double,
                Some(Datum::double(f64::NEG_INFINITY)),
            ),
            (
                Datum::float(1.5_f32),
                PrimitiveType::Double,
                Some(Datum::double(1.5)),
            ),
            (
                Datum::string("a"),
                PrimitiveType::String,
                Some(Datum::string("a")),
            ),
            (
                decimal_datum(9, 2),
                decimal(18, 2),
                Some(decimal_datum(18, 2)),
            ),
            (decimal_datum(9, 2), decimal(18, 3), None),
            (decimal_datum(38, 2), decimal(18, 2), None),
            (Datum::long(6), PrimitiveType::Int, None),
            (Datum::string("a"), PrimitiveType::Long, None),
        ];

        for (bound, column_type, expected) in cases {
            assert_eq!(
                bound_as_column_type(&bound, &column_type),
                expected,
                "{bound:?} as {column_type:?}"
            );
        }
    }

    #[test]
    fn test_delete_file_builder_accepts_non_dv_delete_without_dv_fields() {
        build_delete_file_task(DataContentType::PositionDeletes, DataFileFormat::Parquet).unwrap();
        build_delete_file_task(DataContentType::EqualityDeletes, DataFileFormat::Parquet).unwrap();
    }
}
