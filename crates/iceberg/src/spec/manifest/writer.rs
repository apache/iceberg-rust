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
use std::cmp::min;
use std::sync::Arc;

use apache_avro::to_value;
use bytes::Bytes;
use itertools::Itertools;
use serde_json::to_vec;

use super::{
    Datum, FormatVersion, ManifestContentType, PartitionSpec, PrimitiveType,
    UNASSIGNED_SEQUENCE_NUMBER,
};
use crate::avro::{avro_field_name, new_writer};
use crate::encryption::EncryptedOutputFile;
use crate::error::{Result, invalid_data};
use crate::io::{FileMetadata, FileWrite, OutputFile};
use crate::spec::manifest::_serde::{ManifestEntryV1, ManifestEntryV2, ManifestEntryV3};
use crate::spec::manifest::{manifest_schema_v1, manifest_schema_v2, manifest_schema_v3};
use crate::spec::{
    DataContentType, DataFile, FieldSummary, ManifestEntry, ManifestFile, ManifestMetadata,
    ManifestStatus, NestedField, PrimitiveLiteral, SchemaRef, StructType, Type,
};

/// Placeholder for snapshot ID. The field with this value must be replaced
/// with the actual snapshot ID before it is committed.
const UNASSIGNED_SNAPSHOT_ID: i64 = -1;

/// Retains the output until close provides the size required by encrypted key metadata.
pub(crate) enum ManifestOutput {
    Plain(OutputFile),
    Encrypted(EncryptedOutputFile),
}

impl ManifestOutput {
    async fn writer(&self) -> Result<Box<dyn FileWrite>> {
        match self {
            Self::Plain(output) => output.writer().await,
            Self::Encrypted(output) => output.writer().await,
        }
    }

    fn encoded_key_metadata(&self, file_metadata: &FileMetadata) -> Result<Option<Vec<u8>>> {
        match self {
            Self::Plain(_) => Ok(None),
            Self::Encrypted(output) => Ok(Some(
                output
                    .key_metadata_with_saved_file_metadata(file_metadata)
                    .encode()?
                    .into_vec(),
            )),
        }
    }
}

/// The builder used to create a [`ManifestWriter`].
pub struct ManifestWriterBuilder {
    output: ManifestOutput,
    location: String,
    snapshot_id: Option<i64>,
    schema: SchemaRef,
    partition_spec: PartitionSpec,
}

impl ManifestWriterBuilder {
    /// Create a new builder for unencrypted manifests.
    pub fn new(
        output: OutputFile,
        snapshot_id: Option<i64>,
        schema: SchemaRef,
        partition_spec: PartitionSpec,
    ) -> Self {
        let location = output.location().to_owned();
        Self {
            output: ManifestOutput::Plain(output),
            location,
            snapshot_id,
            schema,
            partition_spec,
        }
    }

    /// Create a new builder from an [`EncryptedOutputFile`].
    ///
    /// Use this when writing manifests with transparent encryption.
    pub fn new_from_encrypted(
        encrypted_output: EncryptedOutputFile,
        snapshot_id: Option<i64>,
        schema: SchemaRef,
        partition_spec: PartitionSpec,
    ) -> Result<Self> {
        let location = encrypted_output.location().to_owned();
        Ok(Self {
            output: ManifestOutput::Encrypted(encrypted_output),
            location,
            snapshot_id,
            schema,
            partition_spec,
        })
    }

    /// Build a [`ManifestWriter`] for format version 1.
    pub fn build_v1(self) -> ManifestWriter {
        let metadata = ManifestMetadata::builder()
            .schema_id(self.schema.schema_id())
            .schema(self.schema)
            .partition_spec(self.partition_spec)
            .format_version(FormatVersion::V1)
            .content(ManifestContentType::Data)
            .build();
        ManifestWriter::new(self.output, self.location, self.snapshot_id, metadata, None)
    }

    /// Build a [`ManifestWriter`] for format version 2, data content.
    pub fn build_v2_data(self) -> ManifestWriter {
        let metadata = ManifestMetadata::builder()
            .schema_id(self.schema.schema_id())
            .schema(self.schema)
            .partition_spec(self.partition_spec)
            .format_version(FormatVersion::V2)
            .content(ManifestContentType::Data)
            .build();

        ManifestWriter::new(self.output, self.location, self.snapshot_id, metadata, None)
    }

    /// Build a [`ManifestWriter`] for format version 2, deletes content.
    pub fn build_v2_deletes(self) -> ManifestWriter {
        let metadata = ManifestMetadata::builder()
            .schema_id(self.schema.schema_id())
            .schema(self.schema)
            .partition_spec(self.partition_spec)
            .format_version(FormatVersion::V2)
            .content(ManifestContentType::Deletes)
            .build();
        ManifestWriter::new(self.output, self.location, self.snapshot_id, metadata, None)
    }

    /// Build a [`ManifestWriter`] for format version 2, data content.
    pub fn build_v3_data(self) -> ManifestWriter {
        let metadata = ManifestMetadata::builder()
            .schema_id(self.schema.schema_id())
            .schema(self.schema)
            .partition_spec(self.partition_spec)
            .format_version(FormatVersion::V3)
            .content(ManifestContentType::Data)
            .build();
        ManifestWriter::new(
            self.output,
            self.location,
            self.snapshot_id,
            metadata,
            // First row id is assigned by the [`ManifestListWriter`] when the manifest
            // is added to the list.
            None,
        )
    }

    /// Build a [`ManifestWriter`] for format version 3, deletes content.
    pub fn build_v3_deletes(self) -> ManifestWriter {
        let metadata = ManifestMetadata::builder()
            .schema_id(self.schema.schema_id())
            .schema(self.schema)
            .partition_spec(self.partition_spec)
            .format_version(FormatVersion::V3)
            .content(ManifestContentType::Deletes)
            .build();
        ManifestWriter::new(self.output, self.location, self.snapshot_id, metadata, None)
    }
}

/// A manifest writer.
pub struct ManifestWriter {
    output: ManifestOutput,
    location: String,

    snapshot_id: Option<i64>,

    added_files: u32,
    added_rows: u64,
    existing_files: u32,
    existing_rows: u64,
    deleted_files: u32,
    deleted_rows: u64,
    first_row_id: Option<u64>,

    min_seq_num: Option<i64>,

    manifest_entries: Vec<ManifestEntry>,

    metadata: ManifestMetadata,
}

impl ManifestWriter {
    /// Create a new manifest writer.
    pub(crate) fn new(
        output: ManifestOutput,
        location: String,
        snapshot_id: Option<i64>,
        metadata: ManifestMetadata,
        first_row_id: Option<u64>,
    ) -> Self {
        Self {
            output,
            location,
            snapshot_id,
            added_files: 0,
            added_rows: 0,
            existing_files: 0,
            existing_rows: 0,
            deleted_files: 0,
            deleted_rows: 0,
            first_row_id,
            min_seq_num: None,
            manifest_entries: Vec::new(),
            metadata,
        }
    }

    fn construct_partition_summaries(
        &mut self,
        partition_type: &StructType,
    ) -> Result<Vec<FieldSummary>> {
        let mut field_stats: Vec<_> = partition_type
            .fields()
            .iter()
            .map(|f| PartitionFieldStats::new(f.field_type.as_primitive_type().unwrap().clone()))
            .collect();
        for partition in self.manifest_entries.iter().map(|e| &e.data_file.partition) {
            for (literal, stat) in partition.iter().zip_eq(field_stats.iter_mut()) {
                let primitive_literal = literal.map(|v| v.as_primitive_literal().unwrap());
                stat.update(primitive_literal)?;
            }
        }
        Ok(field_stats.into_iter().map(|stat| stat.finish()).collect())
    }

    fn check_data_file(&self, data_file: &DataFile) -> Result<()> {
        match self.metadata.content {
            ManifestContentType::Data => {
                if data_file.content != DataContentType::Data {
                    return Err(invalid_data!(
                        "Date file at path {} with manifest content type `data`, should have DataContentType `Data`, but has `{:?}`",
                        data_file.file_path(),
                        data_file.content
                    ));
                }
            }
            ManifestContentType::Deletes => {
                if data_file.content != DataContentType::EqualityDeletes
                    && data_file.content != DataContentType::PositionDeletes
                {
                    return Err(invalid_data!(
                        "Date file at path {} with manifest content type `deletes`, should have DataContentType `Data`, but has `{:?}`",
                        data_file.file_path(),
                        data_file.content
                    ));
                }
            }
        }
        Ok(())
    }

    /// Add a new manifest entry. This method will update following status of the entry:
    /// - Update the entry status to `Added`
    /// - Set the snapshot id to the current snapshot id
    /// - Set the sequence number to `None` if it is invalid(smaller than 0)
    /// - Set the file sequence number to `None`
    pub(crate) fn add_entry(&mut self, mut entry: ManifestEntry) -> Result<()> {
        self.check_data_file(&entry.data_file)?;
        if entry.sequence_number().is_some_and(|n| n >= 0) {
            entry.status = ManifestStatus::Added;
            entry.snapshot_id = self.snapshot_id;
            entry.file_sequence_number = None;
        } else {
            entry.status = ManifestStatus::Added;
            entry.snapshot_id = self.snapshot_id;
            entry.sequence_number = None;
            entry.file_sequence_number = None;
        };
        self.add_entry_inner(entry)?;
        Ok(())
    }

    /// Add file as an added entry with a specific sequence number. The entry's snapshot ID will be this manifest's snapshot ID. The entry's data sequence
    /// number will be the provided data sequence number. The entry's file sequence number will be
    /// assigned at commit.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::DataInvalid`](crate::ErrorKind::DataInvalid) if the file's content
    /// type does not match the manifest, or if the file has a `first_row_id`, which must be null
    /// for added files.
    pub fn add_file(&mut self, data_file: DataFile, sequence_number: i64) -> Result<()> {
        self.check_data_file(&data_file)?;
        let entry = ManifestEntry {
            status: ManifestStatus::Added,
            snapshot_id: self.snapshot_id,
            sequence_number: (sequence_number >= 0).then_some(sequence_number),
            file_sequence_number: None,
            data_file,
        };
        self.add_entry_inner(entry)?;
        Ok(())
    }

    /// Add a delete manifest entry. This method will update following status of the entry:
    /// - Update the entry status to `Deleted`
    /// - Set the snapshot id to the current snapshot id
    pub(crate) fn add_delete_entry(&mut self, mut entry: ManifestEntry) -> Result<()> {
        self.check_data_file(&entry.data_file)?;
        entry.status = ManifestStatus::Deleted;
        entry.snapshot_id = self.snapshot_id;
        self.add_entry_inner(entry)?;
        Ok(())
    }

    /// Add a file as delete manifest entry. The entry's snapshot ID will be this manifest's snapshot ID.
    /// However, the original data and file sequence numbers of the file must be preserved when
    /// the file is marked as deleted.
    pub fn add_delete_file(
        &mut self,
        data_file: DataFile,
        sequence_number: i64,
        file_sequence_number: Option<i64>,
    ) -> Result<()> {
        self.check_data_file(&data_file)?;
        let entry = ManifestEntry {
            status: ManifestStatus::Deleted,
            snapshot_id: self.snapshot_id,
            sequence_number: Some(sequence_number),
            file_sequence_number,
            data_file,
        };
        self.add_entry_inner(entry)?;
        Ok(())
    }

    /// Add an existing manifest entry. This method will update following status of the entry:
    /// - Update the entry status to `Existing`
    pub(crate) fn add_existing_entry(&mut self, mut entry: ManifestEntry) -> Result<()> {
        self.check_data_file(&entry.data_file)?;
        entry.status = ManifestStatus::Existing;
        self.add_entry_inner(entry)?;
        Ok(())
    }

    /// Add an file as existing manifest entry. The original data and file sequence numbers, snapshot ID,
    /// which were assigned at commit, must be preserved when adding an existing entry.
    pub fn add_existing_file(
        &mut self,
        data_file: DataFile,
        snapshot_id: i64,
        sequence_number: i64,
        file_sequence_number: Option<i64>,
    ) -> Result<()> {
        self.check_data_file(&data_file)?;
        let entry = ManifestEntry {
            status: ManifestStatus::Existing,
            snapshot_id: Some(snapshot_id),
            sequence_number: Some(sequence_number),
            file_sequence_number,
            data_file,
        };
        self.add_entry_inner(entry)?;
        Ok(())
    }

    fn add_entry_inner(&mut self, entry: ManifestEntry) -> Result<()> {
        // Check if the entry has sequence number
        if (entry.status == ManifestStatus::Deleted || entry.status == ManifestStatus::Existing)
            && (entry.sequence_number.is_none() || entry.file_sequence_number.is_none())
        {
            return Err(invalid_data!(
                "Manifest entry with status Existing or Deleted should have sequence number"
            ));
        }
        if entry.status == ManifestStatus::Added
            && let Some(first_row_id) = entry.data_file.first_row_id
        {
            return Err(invalid_data!(
                "Cannot add data file {} with first_row_id {first_row_id}: first_row_id must not be assigned for added files",
                entry.data_file.file_path()
            ));
        }

        // Update the statistics
        match entry.status {
            ManifestStatus::Added => {
                self.added_files += 1;
                self.added_rows += entry.data_file.record_count;
            }
            ManifestStatus::Deleted => {
                self.deleted_files += 1;
                self.deleted_rows += entry.data_file.record_count;
            }
            ManifestStatus::Existing => {
                self.existing_files += 1;
                self.existing_rows += entry.data_file.record_count;
            }
        }
        if entry.is_alive()
            && let Some(seq_num) = entry.sequence_number
        {
            self.min_seq_num = Some(self.min_seq_num.map_or(seq_num, |v| min(v, seq_num)));
        }
        self.manifest_entries.push(entry);
        Ok(())
    }

    /// Write manifest file and return it.
    pub async fn write_manifest_file(mut self) -> Result<ManifestFile> {
        // Create the avro writer
        let partition_type = self
            .metadata
            .partition_spec
            .partition_type(&self.metadata.schema)?;
        // A partition value is written as a record whose fields have the Avro
        // names of the partition fields. Wrap once and reuse for every entry so
        // the per-entry conversion does not rebuild the partition type's
        // field-name lookup on each call.
        let partition_struct_type = Type::Struct(with_avro_field_names(&partition_type));
        let table_schema = &self.metadata.schema;
        let avro_schema = match self.metadata.format_version {
            FormatVersion::V1 => manifest_schema_v1(&partition_type)?,
            FormatVersion::V2 => manifest_schema_v2(&partition_type)?,
            FormatVersion::V3 => manifest_schema_v3(&partition_type)?,
        };
        let mut avro_writer = new_writer(&avro_schema, Vec::new())?;
        avro_writer.add_user_metadata(
            "schema".to_string(),
            to_vec(table_schema)
                .map_err(|err| invalid_data!("Fail to serialize table schema").with_source(err))?,
        )?;
        avro_writer.add_user_metadata(
            "schema-id".to_string(),
            table_schema.schema_id().to_string(),
        )?;
        avro_writer.add_user_metadata(
            "partition-spec".to_string(),
            to_vec(&self.metadata.partition_spec.fields()).map_err(|err| {
                invalid_data!("Fail to serialize partition spec").with_source(err)
            })?,
        )?;
        avro_writer.add_user_metadata(
            "partition-spec-id".to_string(),
            self.metadata.partition_spec.spec_id().to_string(),
        )?;
        avro_writer.add_user_metadata(
            "format-version".to_string(),
            (self.metadata.format_version as u8).to_string(),
        )?;
        match self.metadata.format_version {
            FormatVersion::V1 => {}
            FormatVersion::V2 | FormatVersion::V3 => {
                avro_writer
                    .add_user_metadata("content".to_string(), self.metadata.content.to_string())?;
            }
        }

        let partition_summary = self.construct_partition_summaries(&partition_type)?;
        // Write manifest entries
        for entry in std::mem::take(&mut self.manifest_entries) {
            let value = match self.metadata.format_version {
                FormatVersion::V1 => {
                    to_value(ManifestEntryV1::try_from(entry, &partition_struct_type)?)?
                        .resolve(&avro_schema)?
                }
                FormatVersion::V2 => {
                    to_value(ManifestEntryV2::try_from(entry, &partition_struct_type)?)?
                        .resolve(&avro_schema)?
                }
                FormatVersion::V3 => {
                    to_value(ManifestEntryV3::try_from(entry, &partition_struct_type)?)?
                        .resolve(&avro_schema)?
                }
            };

            avro_writer.append_value(value)?;
        }

        let content = avro_writer.into_inner()?;
        let mut writer = self.output.writer().await?;
        writer.write(Bytes::from(content)).await?;
        let file_metadata = writer.close().await?;
        let key_metadata = self.output.encoded_key_metadata(&file_metadata)?;

        Ok(ManifestFile {
            manifest_path: self.location,
            // Manifest lengths are on-disk sizes, including encryption overhead.
            manifest_length: file_metadata.size.try_into()?,
            partition_spec_id: self.metadata.partition_spec.spec_id(),
            content: self.metadata.content,
            // sequence_number and min_sequence_number with UNASSIGNED_SEQUENCE_NUMBER will be replace with
            // real sequence number in `ManifestListWriter`.
            sequence_number: UNASSIGNED_SEQUENCE_NUMBER,
            min_sequence_number: self.min_seq_num.unwrap_or(UNASSIGNED_SEQUENCE_NUMBER),
            added_snapshot_id: self.snapshot_id.unwrap_or(UNASSIGNED_SNAPSHOT_ID),
            added_files_count: Some(self.added_files),
            existing_files_count: Some(self.existing_files),
            deleted_files_count: Some(self.deleted_files),
            added_rows_count: Some(self.added_rows),
            existing_rows_count: Some(self.existing_rows),
            deleted_rows_count: Some(self.deleted_rows),
            partitions: Some(partition_summary),
            key_metadata,
            first_row_id: self.first_row_id,
        })
    }
}

struct PartitionFieldStats {
    partition_type: PrimitiveType,

    contains_null: bool,
    contains_nan: Option<bool>,
    lower_bound: Option<Datum>,
    upper_bound: Option<Datum>,
}

impl PartitionFieldStats {
    pub(crate) fn new(partition_type: PrimitiveType) -> Self {
        Self {
            partition_type,
            contains_null: false,
            contains_nan: Some(false),
            upper_bound: None,
            lower_bound: None,
        }
    }

    pub(crate) fn update(&mut self, value: Option<PrimitiveLiteral>) -> Result<()> {
        let Some(value) = value else {
            self.contains_null = true;
            return Ok(());
        };
        if !self.partition_type.compatible(&value) {
            return Err(invalid_data!("value is not compatible with type"));
        }
        let value = Datum::new(self.partition_type.clone(), value);

        if value.is_nan() {
            self.contains_nan = Some(true);
            return Ok(());
        }

        self.lower_bound = Some(self.lower_bound.take().map_or(value.clone(), |original| {
            if value < original {
                value.clone()
            } else {
                original
            }
        }));
        self.upper_bound = Some(self.upper_bound.take().map_or(value.clone(), |original| {
            if value > original { value } else { original }
        }));

        Ok(())
    }

    pub(crate) fn finish(self) -> FieldSummary {
        FieldSummary {
            contains_null: self.contains_null,
            contains_nan: self.contains_nan,
            upper_bound: self.upper_bound.map(|v| v.to_bytes().unwrap()),
            lower_bound: self.lower_bound.map(|v| v.to_bytes().unwrap()),
        }
    }
}

/// `partition_type` with each field renamed to its name in the manifest's Avro
/// schema, which differs where the field's own name is not a valid Avro name.
fn with_avro_field_names(partition_type: &StructType) -> StructType {
    StructType::new(
        partition_type
            .fields()
            .iter()
            .map(|field| match avro_field_name(&field.name) {
                Cow::Borrowed(_) => field.clone(),
                Cow::Owned(name) => Arc::new(NestedField {
                    name,
                    ..field.as_ref().clone()
                }),
            })
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::fs;
    use std::sync::Arc;

    use apache_avro::Reader as AvroReader;
    use apache_avro::schema::Schema as AvroSchema;
    use tempfile::TempDir;

    use super::*;
    use crate::ErrorKind;
    use crate::avro::{assert_deflate_codec, define_named_types_repeatedly};
    use crate::io::FileIO;
    use crate::runtime::Runtime;
    use crate::spec::{
        DataContentType, DataFileBuilder, DataFileFormat, Literal, Manifest, NestedField,
        PrimitiveType, Schema, Struct, Transform, Type,
    };
    use crate::test_utils::uncached_manifest_reader;

    #[tokio::test]
    async fn test_add_delete_existing() {
        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    Arc::new(NestedField::optional(
                        1,
                        "id",
                        Type::Primitive(PrimitiveType::Int),
                    )),
                    Arc::new(NestedField::optional(
                        2,
                        "name",
                        Type::Primitive(PrimitiveType::String),
                    )),
                ])
                .build()
                .unwrap(),
        );
        let metadata = ManifestMetadata {
            schema_id: 0,
            schema: schema.clone(),
            partition_spec: PartitionSpec::builder(schema)
                .with_spec_id(0)
                .build()
                .unwrap(),
            content: ManifestContentType::Data,
            format_version: FormatVersion::V2,
        };
        let mut entries = vec![
                ManifestEntry {
                    status: ManifestStatus::Added,
                    snapshot_id: None,
                    sequence_number: Some(1),
                    file_sequence_number: Some(1),
                    data_file: DataFile {
                        content: DataContentType::Data,
                        file_path: "s3a://icebergdata/demo/s1/t1/data/00000-0-ba56fbfa-f2ff-40c9-bb27-565ad6dc2be8-00000.parquet".to_string(),
                        file_format: DataFileFormat::Parquet,
                        partition: Struct::empty(),
                        record_count: 1,
                        file_size_in_bytes: 5442,
                        column_sizes: HashMap::from([(1, 61), (2, 73)]),
                        value_counts: HashMap::from([(1, 1), (2, 1)]),
                        null_value_counts: HashMap::from([(1, 0), (2, 0)]),
                        nan_value_counts: HashMap::new(),
                        lower_bounds: HashMap::new(),
                        upper_bounds: HashMap::new(),
                        key_metadata: Some(Vec::new()),
                        split_offsets: Some(vec![4]),
                        equality_ids: None,
                        sort_order_id: None,
                        partition_spec_id: 0,
                        first_row_id: None,
                        referenced_data_file: None,
                        content_offset: None,
                        content_size_in_bytes: None,
                    },
                },
                ManifestEntry {
                    status: ManifestStatus::Deleted,
                    snapshot_id: Some(1),
                    sequence_number: Some(1),
                    file_sequence_number: Some(1),
                    data_file: DataFile {
                        content: DataContentType::Data,
                        file_path: "s3a://icebergdata/demo/s1/t1/data/00000-0-ba56fbfa-f2ff-40c9-bb27-565ad6dc2be8-00000.parquet".to_string(),
                        file_format: DataFileFormat::Parquet,
                        partition: Struct::empty(),
                        record_count: 1,
                        file_size_in_bytes: 5442,
                        column_sizes: HashMap::from([(1, 61), (2, 73)]),
                        value_counts: HashMap::from([(1, 1), (2, 1)]),
                        null_value_counts: HashMap::from([(1, 0), (2, 0)]),
                        nan_value_counts: HashMap::new(),
                        lower_bounds: HashMap::new(),
                        upper_bounds: HashMap::new(),
                        key_metadata: Some(Vec::new()),
                        split_offsets: Some(vec![4]),
                        equality_ids: None,
                        sort_order_id: None,
                        partition_spec_id: 0,
                        first_row_id: None,
                        referenced_data_file: None,
                        content_offset: None,
                        content_size_in_bytes: None,
                    },
                },
                ManifestEntry {
                    status: ManifestStatus::Existing,
                    snapshot_id: Some(1),
                    sequence_number: Some(1),
                    file_sequence_number: Some(1),
                    data_file: DataFile {
                        content: DataContentType::Data,
                        file_path: "s3a://icebergdata/demo/s1/t1/data/00000-0-ba56fbfa-f2ff-40c9-bb27-565ad6dc2be8-00000.parquet".to_string(),
                        file_format: DataFileFormat::Parquet,
                        partition: Struct::empty(),
                        record_count: 1,
                        file_size_in_bytes: 5442,
                        column_sizes: HashMap::from([(1, 61), (2, 73)]),
                        value_counts: HashMap::from([(1, 1), (2, 1)]),
                        null_value_counts: HashMap::from([(1, 0), (2, 0)]),
                        nan_value_counts: HashMap::new(),
                        lower_bounds: HashMap::new(),
                        upper_bounds: HashMap::new(),
                        key_metadata: Some(Vec::new()),
                        split_offsets: Some(vec![4]),
                        equality_ids: None,
                        sort_order_id: None,
                        partition_spec_id: 0,
                        first_row_id: None,
                        referenced_data_file: None,
                        content_offset: None,
                        content_size_in_bytes: None,
                    },
                },
            ];

        // write manifest to file
        let tmp_dir = TempDir::new().unwrap();
        let path = tmp_dir.path().join("test_manifest.avro");
        let io = FileIO::new_with_fs();
        let output_file = io.new_output(path.to_str().unwrap()).unwrap();
        let mut writer = ManifestWriterBuilder::new(
            output_file,
            Some(3),
            metadata.schema.clone(),
            metadata.partition_spec.clone(),
        )
        .build_v2_data();
        writer.add_entry(entries[0].clone()).unwrap();
        writer.add_delete_entry(entries[1].clone()).unwrap();
        writer.add_existing_entry(entries[2].clone()).unwrap();
        writer.write_manifest_file().await.unwrap();

        // read back the manifest file and check the content
        let bytes = fs::read(path).expect("read_file must succeed");
        assert_deflate_codec(&bytes);
        let actual_manifest = Manifest::parse_avro(&bytes).unwrap();

        // The snapshot id is assigned when the entry is added and delete to the manifest. Existing entries are keep original.
        entries[0].snapshot_id = Some(3);
        entries[1].snapshot_id = Some(3);
        // file sequence number is assigned to None when the entry is added and delete to the manifest.
        entries[0].file_sequence_number = None;
        assert_eq!(actual_manifest, Manifest::new(metadata, entries));
    }

    #[tokio::test]
    async fn test_v3_delete_manifest_delete_file_roundtrip() {
        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    Arc::new(NestedField::optional(
                        1,
                        "id",
                        Type::Primitive(PrimitiveType::Long),
                    )),
                    Arc::new(NestedField::optional(
                        2,
                        "data",
                        Type::Primitive(PrimitiveType::String),
                    )),
                ])
                .build()
                .unwrap(),
        );

        let partition_spec = PartitionSpec::builder(schema.clone())
            .with_spec_id(0)
            .build()
            .unwrap();

        // Create a position delete file entry
        let delete_entry = ManifestEntry {
            status: ManifestStatus::Added,
            snapshot_id: None,
            sequence_number: None,
            file_sequence_number: None,
            data_file: DataFile {
                content: DataContentType::PositionDeletes,
                file_path: "s3://bucket/table/data/delete-00000.parquet".to_string(),
                file_format: DataFileFormat::Parquet,
                partition: Struct::empty(),
                record_count: 10,
                file_size_in_bytes: 1024,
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
        };

        // Write a V3 delete manifest
        let tmp_dir = TempDir::new().unwrap();
        let path = tmp_dir.path().join("v3_delete_manifest.avro");
        let io = FileIO::new_with_fs();
        let output_file = io.new_output(path.to_str().unwrap()).unwrap();

        let mut writer = ManifestWriterBuilder::new(
            output_file,
            Some(1),
            schema.clone(),
            partition_spec.clone(),
        )
        .build_v3_deletes();

        writer.add_entry(delete_entry).unwrap();
        let manifest_file = writer.write_manifest_file().await.unwrap();

        // The returned ManifestFile correctly reports Deletes content
        assert_eq!(manifest_file.content, ManifestContentType::Deletes);

        // Read back the manifest file
        let bytes = fs::read(&path).expect("read_file must succeed");
        assert_deflate_codec(&bytes);
        assert_eq!(manifest_file.manifest_length, bytes.len() as i64);
        let actual_manifest = Manifest::parse_avro(&bytes).unwrap();

        // Verify the content type is correctly preserved as Deletes
        assert_eq!(
            actual_manifest.metadata().content,
            ManifestContentType::Deletes,
        );
    }

    /// Writes a manifest partitioned by identity on two columns of `field_type`,
    /// reads it back, and returns the manifest file.
    async fn roundtrip_two_partition_fields_of_type(
        field_type: Type,
        values: [Literal; 2],
    ) -> Vec<u8> {
        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::optional(1, "a", field_type.clone()).into(),
                    NestedField::optional(2, "b", field_type).into(),
                ])
                .build()
                .unwrap(),
        );
        let partition_spec = PartitionSpec::builder(schema.clone())
            .with_spec_id(0)
            .add_partition_field("a", "a", Transform::Identity)
            .unwrap()
            .add_partition_field("b", "b", Transform::Identity)
            .unwrap()
            .build()
            .unwrap();
        let partition = Struct::from_iter(values.map(Some));
        let tmp_dir = TempDir::new().unwrap();
        let path = tmp_dir.path().join("manifest.avro");
        let output_file = FileIO::new_with_fs()
            .new_output(path.to_str().unwrap())
            .unwrap();
        let mut writer = ManifestWriterBuilder::new(output_file, Some(1), schema, partition_spec)
            .build_v2_data();
        writer
            .add_file(
                DataFileBuilder::default()
                    .content(DataContentType::Data)
                    .file_path("s3://bucket/table/data/a.parquet".to_string())
                    .file_format(DataFileFormat::Parquet)
                    .partition(partition.clone())
                    .record_count(1)
                    .file_size_in_bytes(1)
                    .partition_spec_id(0)
                    .build()
                    .unwrap(),
                1,
            )
            .unwrap();
        writer.write_manifest_file().await.unwrap();
        let bs = fs::read(&path).unwrap();

        // Also read the manifest as iceberg-rust wrote it before defining each
        // named type once.
        for bs in [bs.clone(), define_named_types_repeatedly(&bs)] {
            let manifest = Manifest::parse_avro(&bs).unwrap();

            assert_eq!(*manifest.entries()[0].data_file().partition(), partition);
        }
        bs
    }

    #[tokio::test]
    async fn test_write_manifest_header_marks_int_keyed_maps() {
        // Java and PyIceberg read an array of key-value records as a map only if
        // it has `logicalType: map`. apache-avro 0.22 drops the attribute when it
        // parses a schema (https://github.com/apache/avro-rs/issues/654), so this
        // checks the schema JSON in the written header.
        let bs = roundtrip_two_partition_fields_of_type(Type::Primitive(PrimitiveType::Int), [
            Literal::int(1),
            Literal::int(2),
        ])
        .await;

        let file = String::from_utf8_lossy(&bs);
        // `column_sizes`, `value_counts`, `null_value_counts`,
        // `nan_value_counts`, `lower_bounds`, and `upper_bounds`.
        assert_eq!(file.matches(r#""logicalType":"map""#).count(), 6);
    }

    #[tokio::test]
    async fn test_write_manifest_with_partition_names_that_are_not_avro_names() {
        // Avro names must match `[A-Za-z_][A-Za-z0-9_]*`, and apache-avro refuses
        // to parse a schema with any other. As Java does, such a field gets a valid
        // Avro name, with its own name in `iceberg-field-name`.
        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::optional(1, "event-date", Type::Primitive(PrimitiveType::String))
                        .into(),
                    NestedField::optional(2, "9col", Type::Primitive(PrimitiveType::Int)).into(),
                    NestedField::optional(3, "id", Type::Primitive(PrimitiveType::Long)).into(),
                ])
                .build()
                .unwrap(),
        );
        let partition_spec = PartitionSpec::builder(schema.clone())
            .with_spec_id(0)
            .add_partition_field("event-date", "event-date", Transform::Identity)
            .unwrap()
            .add_partition_field("9col", "9col", Transform::Identity)
            .unwrap()
            .add_partition_field("id", "id", Transform::Identity)
            .unwrap()
            .build()
            .unwrap();
        let partition = Struct::from_iter([
            Some(Literal::string("2026-12-16")),
            Some(Literal::int(9)),
            Some(Literal::long(1)),
        ]);

        /// The schema of the field `name` of `schema`, a record.
        fn field<'a>(schema: &'a AvroSchema, name: &str) -> &'a AvroSchema {
            let AvroSchema::Record(record) = schema else {
                panic!("not a record: {schema:?}");
            };
            &record.fields[record.lookup[name]].schema
        }

        for format_version in [FormatVersion::V1, FormatVersion::V2, FormatVersion::V3] {
            let tmp_dir = TempDir::new().unwrap();
            let path = tmp_dir.path().join("manifest.avro");
            let output_file = FileIO::new_with_fs()
                .new_output(path.to_str().unwrap())
                .unwrap();
            let builder = ManifestWriterBuilder::new(
                output_file,
                Some(1),
                schema.clone(),
                partition_spec.clone(),
            );
            let mut writer = match format_version {
                FormatVersion::V1 => builder.build_v1(),
                FormatVersion::V2 => builder.build_v2_data(),
                FormatVersion::V3 => builder.build_v3_data(),
            };
            writer
                .add_file(
                    DataFileBuilder::default()
                        .content(DataContentType::Data)
                        .file_path("s3://bucket/table/data/a.parquet".to_string())
                        .file_format(DataFileFormat::Parquet)
                        .partition(partition.clone())
                        .record_count(1)
                        .file_size_in_bytes(1)
                        .partition_spec_id(0)
                        .build()
                        .unwrap(),
                    1,
                )
                .unwrap();
            writer.write_manifest_file().await.unwrap();
            let bs = fs::read(&path).unwrap();

            let reader = AvroReader::new(bs.as_slice()).unwrap();
            let AvroSchema::Record(partition_record) =
                field(field(reader.writer_schema(), "data_file"), "partition")
            else {
                panic!("the partition is not a record");
            };
            let names: Vec<_> = partition_record
                .fields
                .iter()
                .map(|field| {
                    let own_name = field.custom_attributes.get("iceberg-field-name");
                    (field.name.as_str(), own_name.and_then(|name| name.as_str()))
                })
                .collect();
            assert_eq!(names, [
                ("event_x2Ddate", Some("event-date")),
                ("_9col", Some("9col")),
                ("id", None),
            ]);

            let manifest = Manifest::parse_avro(&bs).unwrap();
            assert_eq!(manifest.metadata().format_version, format_version);
            assert_eq!(manifest.metadata().partition_spec, partition_spec);
            assert_eq!(*manifest.entries()[0].data_file().partition(), partition);
        }
    }

    #[tokio::test]
    async fn test_write_manifest_with_repeated_decimal_partition_type() {
        roundtrip_two_partition_fields_of_type(
            Type::Primitive(PrimitiveType::Decimal {
                precision: 10,
                scale: 2,
            }),
            [Literal::decimal(12345), Literal::decimal(-678)],
        )
        .await;
    }

    #[tokio::test]
    async fn test_write_manifest_with_repeated_fixed_partition_type() {
        roundtrip_two_partition_fields_of_type(Type::Primitive(PrimitiveType::Fixed(4)), [
            Literal::fixed(vec![1, 2, 3, 4]),
            Literal::fixed(vec![5, 6, 7, 8]),
        ])
        .await;
    }

    #[tokio::test]
    async fn test_write_manifest_with_repeated_uuid_partition_type() {
        roundtrip_two_partition_fields_of_type(Type::Primitive(PrimitiveType::Uuid), [
            Literal::uuid(uuid::Uuid::from_u128(
                0xf79c3e09_677c_4bbd_a479_3f349cb785e7,
            )),
            Literal::uuid(uuid::Uuid::from_u128(
                0x0b1c4f2a_9d3e_4a5b_8c6d_7e8f9a0b1c2d,
            )),
        ])
        .await;
    }

    /// Writes a manifest with one added data file and returns the field names
    /// of its Avro `data_file` record.
    async fn written_data_file_field_names(
        build: fn(ManifestWriterBuilder) -> ManifestWriter,
    ) -> Vec<String> {
        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                ])
                .build()
                .unwrap(),
        );
        let partition_spec = PartitionSpec::builder(schema.clone())
            .with_spec_id(0)
            .build()
            .unwrap();
        let tmp_dir = TempDir::new().unwrap();
        let path = tmp_dir.path().join("manifest.avro");
        let output_file = FileIO::new_with_fs()
            .new_output(path.to_str().unwrap())
            .unwrap();
        let mut writer = build(ManifestWriterBuilder::new(
            output_file,
            Some(1),
            schema,
            partition_spec,
        ));
        writer
            .add_file(
                DataFileBuilder::default()
                    .content(DataContentType::Data)
                    .file_path("s3://bucket/table/data/a.parquet".to_string())
                    .file_format(DataFileFormat::Parquet)
                    .partition(Struct::empty())
                    .record_count(1)
                    .file_size_in_bytes(1)
                    .partition_spec_id(0)
                    .build()
                    .unwrap(),
                1,
            )
            .unwrap();
        writer.write_manifest_file().await.unwrap();
        let bs = fs::read(&path).unwrap();

        let reader = AvroReader::new(&bs[..]).unwrap();
        let AvroSchema::Record(entry) = reader.writer_schema() else {
            panic!("manifest_entry is not a record");
        };
        let data_file_schema = &entry.fields[entry.lookup["data_file"]].schema;
        let AvroSchema::Record(data_file) = data_file_schema else {
            panic!("data_file is not a record");
        };
        data_file.fields.iter().map(|f| f.name.clone()).collect()
    }

    #[tokio::test]
    async fn test_v1_manifest_data_file_schema() {
        let field_names = written_data_file_field_names(ManifestWriterBuilder::build_v1).await;
        assert_eq!(field_names, vec![
            "file_path",
            "file_format",
            "partition",
            "record_count",
            "file_size_in_bytes",
            "block_size_in_bytes",
            "column_sizes",
            "value_counts",
            "null_value_counts",
            "nan_value_counts",
            "lower_bounds",
            "upper_bounds",
            "key_metadata",
            "split_offsets",
            "sort_order_id",
        ]);
    }

    #[tokio::test]
    async fn test_v2_manifest_data_file_schema() {
        let field_names = written_data_file_field_names(ManifestWriterBuilder::build_v2_data).await;
        assert_eq!(field_names, vec![
            "content",
            "file_path",
            "file_format",
            "partition",
            "record_count",
            "file_size_in_bytes",
            "column_sizes",
            "value_counts",
            "null_value_counts",
            "nan_value_counts",
            "lower_bounds",
            "upper_bounds",
            "key_metadata",
            "split_offsets",
            "equality_ids",
            "sort_order_id",
            "referenced_data_file",
        ]);
    }

    #[tokio::test]
    async fn test_v3_manifest_data_file_schema() {
        let field_names = written_data_file_field_names(ManifestWriterBuilder::build_v3_data).await;
        assert_eq!(field_names, vec![
            "content",
            "file_path",
            "file_format",
            "partition",
            "record_count",
            "file_size_in_bytes",
            "column_sizes",
            "value_counts",
            "null_value_counts",
            "nan_value_counts",
            "lower_bounds",
            "upper_bounds",
            "key_metadata",
            "split_offsets",
            "equality_ids",
            "sort_order_id",
            "first_row_id",
            "referenced_data_file",
            "content_offset",
            "content_size_in_bytes",
        ]);
    }

    #[tokio::test]
    async fn test_manifest_roundtrips_uuid_and_fixed_partitions_in_each_format_version() {
        let uuid = uuid::Uuid::from_u128(0xf79c3e09_677c_4bbd_a479_3f349cb785e7);
        let cases = [
            (
                Type::Primitive(PrimitiveType::Uuid),
                Some(Literal::uuid(uuid)),
            ),
            (Type::Primitive(PrimitiveType::Uuid), None),
            (
                Type::Primitive(PrimitiveType::Fixed(16)),
                Some(Literal::fixed(uuid.into_bytes())),
            ),
        ];
        let builds: [fn(ManifestWriterBuilder) -> ManifestWriter; 3] = [
            ManifestWriterBuilder::build_v1,
            ManifestWriterBuilder::build_v2_data,
            ManifestWriterBuilder::build_v3_data,
        ];

        for build in builds {
            for (partition_field_type, value) in cases.clone() {
                let data_file = DataFileBuilder::default()
                    .content(DataContentType::Data)
                    .file_path("memory:///table/data/00000.parquet".to_string())
                    .file_format(DataFileFormat::Parquet)
                    .partition(Struct::from_iter([value]))
                    .record_count(123)
                    .file_size_in_bytes(456)
                    .build()
                    .unwrap();

                let output =
                    write_and_read_data_file(build, partition_field_type, data_file.clone()).await;

                assert_eq!(output, data_file);
            }
        }
    }

    #[test]
    fn test_added_file_with_first_row_id_fails() {
        let file = |content| {
            DataFileBuilder::default()
                .content(content)
                .file_path("memory:///table/data/00000.parquet".to_string())
                .file_format(DataFileFormat::Parquet)
                .partition(Struct::empty())
                .record_count(10)
                .file_size_in_bytes(100)
                .first_row_id(Some(3))
                .build()
                .unwrap()
        };
        let expected = (
            ErrorKind::DataInvalid,
            "Cannot add data file memory:///table/data/00000.parquet with first_row_id 3: first_row_id must not be assigned for added files",
        );
        type Build = fn(ManifestWriterBuilder) -> ManifestWriter;
        let cases: [(Build, DataContentType); 5] = [
            (ManifestWriterBuilder::build_v1, DataContentType::Data),
            (ManifestWriterBuilder::build_v2_data, DataContentType::Data),
            (ManifestWriterBuilder::build_v3_data, DataContentType::Data),
            (
                ManifestWriterBuilder::build_v2_deletes,
                DataContentType::PositionDeletes,
            ),
            (
                ManifestWriterBuilder::build_v3_deletes,
                DataContentType::EqualityDeletes,
            ),
        ];
        for (build, content) in cases {
            let data_file = file(content);
            let schema = Arc::new(Schema::builder().build().unwrap());
            let partition_spec = PartitionSpec::builder(schema.clone())
                .with_spec_id(0)
                .build()
                .unwrap();
            let mut writer = build(ManifestWriterBuilder::new(
                FileIO::new_with_memory()
                    .new_output("memory:///table/metadata/manifest.avro")
                    .unwrap(),
                Some(1),
                schema,
                partition_spec,
            ));

            let err = writer.add_file(data_file.clone(), 1).unwrap_err();
            assert_eq!((err.kind(), err.message()), expected);

            let err = writer
                .add_entry(
                    ManifestEntry::builder()
                        .status(ManifestStatus::Added)
                        .data_file(data_file.clone())
                        .build(),
                )
                .unwrap_err();
            assert_eq!((err.kind(), err.message()), expected);
        }
    }

    /// Writes `data_file` to a manifest partitioned by identity on one column
    /// of `partition_field_type`, then reads it back with [`ManifestReader`].
    async fn write_and_read_data_file(
        build: fn(ManifestWriterBuilder) -> ManifestWriter,
        partition_field_type: Type,
        data_file: DataFile,
    ) -> DataFile {
        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::optional(1, "id", partition_field_type).into(),
                ])
                .build()
                .unwrap(),
        );
        let partition_spec = PartitionSpec::builder(schema.clone())
            .with_spec_id(0)
            .add_partition_field("id", "id", Transform::Identity)
            .unwrap()
            .build()
            .unwrap();
        let io = FileIO::new_with_memory();
        let mut writer = build(ManifestWriterBuilder::new(
            io.new_output("memory:///table/metadata/manifest.avro")
                .unwrap(),
            Some(1),
            schema,
            partition_spec,
        ));
        writer.add_file(data_file, 1).unwrap();
        let manifest_file = writer.write_manifest_file().await.unwrap();

        let manifest = uncached_manifest_reader(io, Runtime::current())
            .read(&manifest_file)
            .await
            .unwrap();
        manifest.entries()[0].data_file().clone()
    }
}
