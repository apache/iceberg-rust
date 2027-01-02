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

//! Serde forms of manifest entries.
//!
//! `Manifest::parse_avro` deserializes these structs from the writer schema
//! without a reader schema, so they decide which manifests read. A field that
//! a writer may omit, per the spec's read rules for every format version the
//! struct reads, must be an `Option` or have `#[serde(default)]`.
//! `test_parse_manifest_without_each_field` and
//! `test_parse_v1_manifest_without_each_field` check each field.

use std::collections::HashMap;

use serde::ser::{SerializeStruct, Serializer};
use serde_derive::{Deserialize, Serialize};
use serde_with::serde_as;

use super::{Datum, ManifestEntry, Schema, Struct};
use crate::error::invalid_data;
use crate::spec::{FormatVersion, Literal, RawLiteral, Type};
use crate::{Error, metadata_columns};

#[derive(Serialize, Deserialize)]
#[serde(transparent)]
pub(super) struct ManifestEntryV2(ManifestEntryV2V3<2>);

impl ManifestEntryV2 {
    pub fn try_from(value: ManifestEntry, partition_type: &Type) -> Result<Self, Error> {
        ManifestEntryV2V3::try_from(value, partition_type, FormatVersion::V2).map(Self)
    }

    pub fn try_into(
        self,
        partition_spec_id: i32,
        partition_type: &Type,
        schema: &Schema,
    ) -> Result<ManifestEntry, Error> {
        self.0.try_into(partition_spec_id, partition_type, schema)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(transparent)]
pub(super) struct ManifestEntryV3(ManifestEntryV2V3<3>);

impl ManifestEntryV3 {
    pub fn try_from(value: ManifestEntry, partition_type: &Type) -> Result<Self, Error> {
        ManifestEntryV2V3::try_from(value, partition_type, FormatVersion::V3).map(Self)
    }

    pub fn try_into(
        self,
        partition_spec_id: i32,
        partition_type: &Type,
        schema: &Schema,
    ) -> Result<ManifestEntry, Error> {
        self.0.try_into(partition_spec_id, partition_type, schema)
    }
}

/// The manifest entry layout shared by format versions 2 and 3.
#[derive(Serialize, Deserialize)]
struct ManifestEntryV2V3<const VERSION: u8> {
    status: i32,
    snapshot_id: Option<i64>,
    sequence_number: Option<i64>,
    file_sequence_number: Option<i64>,
    #[serde(serialize_with = "DataFileSerde::serialize_avro::<VERSION, _>")]
    data_file: DataFileSerde,
}

impl<const VERSION: u8> ManifestEntryV2V3<VERSION> {
    fn try_from(
        value: ManifestEntry,
        partition_type: &Type,
        format_version: FormatVersion,
    ) -> Result<Self, Error> {
        Ok(Self {
            status: value.status as i32,
            snapshot_id: value.snapshot_id,
            sequence_number: value.sequence_number,
            file_sequence_number: value.file_sequence_number,
            data_file: DataFileSerde::try_from(value.data_file, partition_type, format_version)?
                .with_avro_partition(partition_type)?,
        })
    }

    fn try_into(
        self,
        partition_spec_id: i32,
        partition_type: &Type,
        schema: &Schema,
    ) -> Result<ManifestEntry, Error> {
        Ok(ManifestEntry {
            status: self.status.try_into()?,
            snapshot_id: self.snapshot_id,
            sequence_number: self.sequence_number,
            file_sequence_number: self.file_sequence_number,
            data_file: self
                .data_file
                .project_partition_by_name(partition_type)?
                .try_into(partition_spec_id, partition_type, schema)?,
        })
    }
}

#[derive(Serialize, Deserialize)]
pub(super) struct ManifestEntryV1 {
    status: i32,
    // Required in v1 by the spec. Java declares it optional and writes null when
    // snapshot ID inheritance is enabled, which #3371 tracks.
    pub snapshot_id: i64,
    #[serde(serialize_with = "DataFileSerde::serialize_avro::<1, _>")]
    data_file: DataFileSerde,
}

impl ManifestEntryV1 {
    pub fn try_from(value: ManifestEntry, partition_type: &Type) -> Result<Self, Error> {
        Ok(Self {
            status: value.status as i32,
            snapshot_id: value.snapshot_id.unwrap_or_default(),
            data_file: DataFileSerde::try_from(value.data_file, partition_type, FormatVersion::V1)?
                .with_avro_partition(partition_type)?,
        })
    }

    pub fn try_into(
        self,
        partition_spec_id: i32,
        partition_type: &Type,
        schema: &Schema,
    ) -> Result<ManifestEntry, Error> {
        Ok(ManifestEntry {
            status: self.status.try_into()?,
            snapshot_id: Some(self.snapshot_id),
            sequence_number: Some(0),
            file_sequence_number: Some(0),
            data_file: self
                .data_file
                .project_partition_by_name(partition_type)?
                .try_into(partition_spec_id, partition_type, schema)?,
        })
    }
}

#[serde_as]
#[derive(Serialize, Deserialize)]
pub(super) struct DataFileSerde {
    #[serde(default)]
    content: i32,
    file_path: String,
    file_format: String,
    partition: RawLiteral,
    record_count: i64,
    file_size_in_bytes: i64,
    #[serde(skip_deserializing, skip_serializing_if = "Option::is_none")]
    block_size_in_bytes: Option<i64>,
    column_sizes: Option<Vec<I64Entry>>,
    value_counts: Option<Vec<I64Entry>>,
    null_value_counts: Option<Vec<I64Entry>>,
    nan_value_counts: Option<Vec<I64Entry>>,
    lower_bounds: Option<Vec<BytesEntry>>,
    upper_bounds: Option<Vec<BytesEntry>>,
    key_metadata: Option<serde_bytes::ByteBuf>,
    split_offsets: Option<Vec<i64>>,
    equality_ids: Option<Vec<i32>>,
    sort_order_id: Option<i32>,
    first_row_id: Option<i64>,
    referenced_data_file: Option<String>,
    content_offset: Option<i64>,
    content_size_in_bytes: Option<i64>,
}

impl DataFileSerde {
    pub fn try_from(
        value: super::DataFile,
        partition_type: &Type,
        format_version: FormatVersion,
    ) -> Result<Self, Error> {
        let block_size_in_bytes = if format_version == FormatVersion::V1 {
            Some(0)
        } else {
            None
        };
        Ok(Self {
            content: value.content as i32,
            file_path: value.file_path,
            file_format: value.file_format.to_string().to_ascii_uppercase(),
            partition: RawLiteral::try_from(Literal::Struct(value.partition), partition_type)?,
            record_count: value.record_count.try_into()?,
            file_size_in_bytes: value.file_size_in_bytes.try_into()?,
            block_size_in_bytes,
            column_sizes: Some(to_i64_entry(value.column_sizes)?),
            value_counts: Some(to_i64_entry(value.value_counts)?),
            null_value_counts: Some(to_i64_entry(value.null_value_counts)?),
            nan_value_counts: Some(to_i64_entry(value.nan_value_counts)?),
            lower_bounds: Some(to_bytes_entry(value.lower_bounds)?),
            upper_bounds: Some(to_bytes_entry(value.upper_bounds)?),
            key_metadata: value.key_metadata.map(serde_bytes::ByteBuf::from),
            split_offsets: value.split_offsets,
            equality_ids: value.equality_ids,
            sort_order_id: value.sort_order_id,
            first_row_id: value.first_row_id,
            referenced_data_file: value.referenced_data_file,
            content_offset: value.content_offset,
            content_size_in_bytes: value.content_size_in_bytes,
        })
    }

    /// Gives the partition the form that `partition_type`'s Avro schema needs.
    fn with_avro_partition(mut self, partition_type: &Type) -> Result<Self, Error> {
        if let Type::Struct(struct_type) = partition_type {
            self.partition = self.partition.into_avro(struct_type)?;
        }
        Ok(self)
    }

    /// Serializes the fields in the Avro schema of format version `VERSION`. The
    /// derived `Serialize` can't be used because apache-avro refuses a field that
    /// the schema lacks, even one that `skip_serializing_if` leaves out.
    fn serialize_avro<const VERSION: u8, S: Serializer>(
        &self,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let mut record = serializer.serialize_struct("data_file", 20)?;
        if VERSION >= 2 {
            record.serialize_field("content", &self.content)?;
        }
        record.serialize_field("file_path", &self.file_path)?;
        record.serialize_field("file_format", &self.file_format)?;
        record.serialize_field("partition", &self.partition)?;
        record.serialize_field("record_count", &self.record_count)?;
        record.serialize_field("file_size_in_bytes", &self.file_size_in_bytes)?;
        if let Some(block_size_in_bytes) = &self.block_size_in_bytes {
            record.serialize_field("block_size_in_bytes", block_size_in_bytes)?;
        }
        record.serialize_field("column_sizes", &self.column_sizes)?;
        record.serialize_field("value_counts", &self.value_counts)?;
        record.serialize_field("null_value_counts", &self.null_value_counts)?;
        record.serialize_field("nan_value_counts", &self.nan_value_counts)?;
        record.serialize_field("lower_bounds", &self.lower_bounds)?;
        record.serialize_field("upper_bounds", &self.upper_bounds)?;
        record.serialize_field("key_metadata", &self.key_metadata)?;
        record.serialize_field("split_offsets", &self.split_offsets)?;
        if VERSION >= 2 {
            record.serialize_field("equality_ids", &self.equality_ids)?;
        }
        record.serialize_field("sort_order_id", &self.sort_order_id)?;
        if VERSION >= 3 {
            record.serialize_field("first_row_id", &self.first_row_id)?;
        }
        if VERSION >= 2 {
            record.serialize_field("referenced_data_file", &self.referenced_data_file)?;
        }
        if VERSION >= 3 {
            record.serialize_field("content_offset", &self.content_offset)?;
            record.serialize_field("content_size_in_bytes", &self.content_size_in_bytes)?;
        }
        record.end()
    }

    /// Matches the partition value's fields to `partition_type` by name. Manifest
    /// entries are deserialized with the writer's partition fields and order,
    /// which can differ from the partition spec's.
    fn project_partition_by_name(mut self, partition_type: &Type) -> Result<Self, Error> {
        if let Type::Struct(struct_type) = partition_type {
            self.partition = self.partition.project_by_name(struct_type)?;
        }
        Ok(self)
    }

    pub fn try_into(
        self,
        partition_spec_id: i32,
        partition_type: &Type,
        schema: &Schema,
    ) -> Result<super::DataFile, Error> {
        let partition = self
            .partition
            .try_into(partition_type)?
            .map(|v| {
                if let Literal::Struct(v) = v {
                    Ok(v)
                } else {
                    Err(invalid_data!("partition value is not a struct"))
                }
            })
            .transpose()?
            .unwrap_or(Struct::empty());
        Ok(super::DataFile {
            content: self.content.try_into()?,
            file_path: self.file_path,
            file_format: self.file_format.parse()?,
            partition,
            record_count: self.record_count.try_into()?,
            file_size_in_bytes: self.file_size_in_bytes.try_into()?,
            column_sizes: self
                .column_sizes
                .map(parse_i64_entry)
                .transpose()?
                .unwrap_or_default(),
            value_counts: self
                .value_counts
                .map(parse_i64_entry)
                .transpose()?
                .unwrap_or_default(),
            null_value_counts: self
                .null_value_counts
                .map(parse_i64_entry)
                .transpose()?
                .unwrap_or_default(),
            nan_value_counts: self
                .nan_value_counts
                .map(parse_i64_entry)
                .transpose()?
                .unwrap_or_default(),
            lower_bounds: self
                .lower_bounds
                .map(|v| parse_bytes_entry(v, schema))
                .transpose()?
                .unwrap_or_default(),
            upper_bounds: self
                .upper_bounds
                .map(|v| parse_bytes_entry(v, schema))
                .transpose()?
                .unwrap_or_default(),
            key_metadata: self.key_metadata.map(|v| v.to_vec()),
            split_offsets: self.split_offsets,
            equality_ids: self.equality_ids,
            sort_order_id: self.sort_order_id,
            partition_spec_id,
            first_row_id: self.first_row_id,
            referenced_data_file: self.referenced_data_file,
            content_offset: self.content_offset,
            content_size_in_bytes: self.content_size_in_bytes,
        })
    }
}

#[serde_as]
#[derive(Serialize, Deserialize)]
#[cfg_attr(test, derive(Debug, PartialEq, Eq))]
struct BytesEntry {
    key: i32,
    value: serde_bytes::ByteBuf,
}

fn parse_bytes_entry(v: Vec<BytesEntry>, schema: &Schema) -> Result<HashMap<i32, Datum>, Error> {
    let mut m = HashMap::with_capacity(v.len());
    for entry in v {
        // First try to find the field in the schema, or check if it's a reserved metadata field
        let field = schema
            .field_by_id(entry.key)
            .or_else(|| metadata_columns::get_metadata_field(entry.key).ok());

        if let Some(field) = field {
            let data_type = field
                .field_type
                .as_primitive_type()
                .ok_or_else(|| invalid_data!("field {} is not a primitive type", field.name))?
                .clone();
            m.insert(entry.key, Datum::try_from_bytes(&entry.value, data_type)?);
        }
        // We ignore the entry if the field is not found in schema or metadata columns (schema evolution).
    }
    Ok(m)
}

fn to_bytes_entry(v: impl IntoIterator<Item = (i32, Datum)>) -> Result<Vec<BytesEntry>, Error> {
    let iter = v.into_iter();
    // Reserve the capacity to the lower bound.
    let mut bs = Vec::with_capacity(iter.size_hint().0);
    for (k, d) in iter {
        bs.push(BytesEntry {
            key: k,
            value: d.to_bytes()?,
        });
    }
    Ok(bs)
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(test, derive(Debug, PartialEq, Eq))]
struct I64Entry {
    key: i32,
    value: i64,
}

fn parse_i64_entry(v: Vec<I64Entry>) -> Result<HashMap<i32, u64>, Error> {
    let mut m = HashMap::with_capacity(v.len());
    for entry in v {
        // We ignore the entry if it's value is negative since these entries are supposed to be used for
        // counting, which should never be negative.
        if let Ok(v) = entry.value.try_into() {
            m.insert(entry.key, v);
        }
    }
    Ok(m)
}

#[allow(unused_mut)]
fn to_i64_entry(entries: HashMap<i32, u64>) -> Result<Vec<I64Entry>, Error> {
    let mut i64_entries = entries
        .iter()
        .map(|e| {
            Ok(I64Entry {
                key: *e.0,
                value: (*e.1).try_into()?,
            })
        })
        .collect::<Result<Vec<_>, Error>>()?;

    // Ensure that the order is deterministic during testing
    #[cfg(test)]
    i64_entries.sort_by_key(|e| e.key);

    Ok(i64_entries)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::io::Cursor;
    use std::sync::Arc;

    use apache_avro::writer::datum::GenericDatumWriter;
    use apache_avro::{Schema as AvroSchema, to_value};
    use serde_derive::Serialize;

    use super::{DataFileSerde, ManifestEntryV1, ManifestEntryV2, ManifestEntryV3};
    use crate::avro::{assert_deflate_codec, define_named_types_repeatedly};
    use crate::spec::manifest::_serde::{I64Entry, parse_i64_entry};
    use crate::spec::manifest::{manifest_schema_v1, manifest_schema_v2, manifest_schema_v3};
    use crate::spec::{
        DataContentType, DataFile, DataFileBuilder, DataFileFormat, Datum, FormatVersion, Literal,
        ManifestEntry, ManifestStatus, NestedField, PrimitiveType, Schema, Struct, StructType,
        Type, read_data_files_from_avro, write_data_files_to_avro,
    };
    use crate::{ErrorKind, Result};

    fn manifest_schema(version: FormatVersion, partition_type: &StructType) -> AvroSchema {
        match version {
            FormatVersion::V1 => manifest_schema_v1(partition_type),
            FormatVersion::V2 => manifest_schema_v2(partition_type),
            FormatVersion::V3 => manifest_schema_v3(partition_type),
        }
        .unwrap()
    }

    fn serialize_entry(
        entry: ManifestEntry,
        partition_type: &StructType,
        version: FormatVersion,
    ) -> Result<Vec<u8>> {
        let schema = manifest_schema(version, partition_type);
        let writer = GenericDatumWriter::builder(&schema).build()?;
        let ty = Type::Struct(partition_type.clone());
        Ok(match version {
            FormatVersion::V1 => {
                writer.write_ser_to_vec(&ManifestEntryV1::try_from(entry, &ty)?)?
            }
            FormatVersion::V2 => {
                writer.write_ser_to_vec(&ManifestEntryV2::try_from(entry, &ty)?)?
            }
            FormatVersion::V3 => {
                writer.write_ser_to_vec(&ManifestEntryV3::try_from(entry, &ty)?)?
            }
        })
    }

    /// An entry with every optional field null.
    fn minimal_entry(partition: Struct) -> ManifestEntry {
        ManifestEntry::builder()
            .status(ManifestStatus::Added)
            .data_file(
                DataFileBuilder::default()
                    .content(DataContentType::Data)
                    .file_path("s3://bucket/a.parquet".to_string())
                    .file_format(DataFileFormat::Parquet)
                    .partition(partition)
                    .record_count(1)
                    .file_size_in_bytes(2)
                    .build()
                    .unwrap(),
            )
            .build()
    }

    /// An entry with a different value in every field.
    fn full_entry(partition: Struct) -> ManifestEntry {
        ManifestEntry {
            status: ManifestStatus::Deleted,
            snapshot_id: Some(3),
            sequence_number: Some(4),
            file_sequence_number: Some(5),
            data_file: DataFile {
                content: DataContentType::EqualityDeletes,
                file_path: "s3://bucket/b.parquet".to_string(),
                file_format: DataFileFormat::Parquet,
                partition,
                record_count: 6,
                file_size_in_bytes: 7,
                column_sizes: HashMap::from([(1, 8)]),
                value_counts: HashMap::from([(1, 9)]),
                null_value_counts: HashMap::from([(1, 10)]),
                nan_value_counts: HashMap::from([(1, 11)]),
                lower_bounds: HashMap::from([(1, Datum::int(12))]),
                upper_bounds: HashMap::from([(1, Datum::int(13))]),
                key_metadata: Some(vec![14]),
                split_offsets: Some(vec![15, 16]),
                equality_ids: Some(vec![17, 18]),
                sort_order_id: Some(19),
                partition_spec_id: 0,
                first_row_id: Some(20),
                referenced_data_file: Some("s3://bucket/c.parquet".to_string()),
                content_offset: Some(21),
                content_size_in_bytes: Some(22),
            },
        }
    }

    /// The expected bytes come from the derived `Serialize` of [`DataFileSerde`],
    /// with apache-avro's schema resolution fitting the value to the schema. This
    /// also catches a field missing from `serialize_avro`, for which apache-avro
    /// writes the schema's default without an error.
    #[test]
    fn test_entry_is_encoded_like_its_resolved_value() {
        #[derive(Serialize)]
        struct Unresolved {
            status: i32,
            snapshot_id: Option<i64>,
            sequence_number: Option<i64>,
            file_sequence_number: Option<i64>,
            data_file: DataFileSerde,
        }

        let decimal = |precision| PrimitiveType::Decimal {
            precision,
            scale: 0,
        };
        let max = 10i128.pow(38) - 1;
        let uuid = "f79c3e09-677c-4bbd-a479-3f349cb785e7";
        let fields = [
            (PrimitiveType::Boolean, Some(Literal::bool(true))),
            (PrimitiveType::Int, Some(Literal::int(-1))),
            (PrimitiveType::Long, Some(Literal::long(i64::MIN))),
            (PrimitiveType::Float, Some(Literal::float(1.5f32))),
            (PrimitiveType::Double, Some(Literal::double(f64::NAN))),
            (PrimitiveType::Date, Some(Literal::date(-2))),
            (PrimitiveType::Time, Some(Literal::time(3))),
            (PrimitiveType::Timestamp, Some(Literal::timestamp(-4))),
            (PrimitiveType::Timestamptz, Some(Literal::timestamptz(5))),
            (PrimitiveType::TimestampNs, Some(Literal::long(-6))),
            (PrimitiveType::TimestamptzNs, Some(Literal::long(7))),
            (PrimitiveType::String, Some(Literal::string("é"))),
            (
                PrimitiveType::Uuid,
                Some(Literal::uuid_from_str(uuid).unwrap()),
            ),
            (PrimitiveType::Fixed(3), Some(Literal::fixed([1, 2, 3]))),
            (PrimitiveType::Binary, Some(Literal::binary([4, 5]))),
            (decimal(1), Some(Literal::decimal(9))),
            (decimal(1), Some(Literal::decimal(-9))),
            (decimal(9), Some(Literal::decimal(0))),
            (decimal(10), Some(Literal::decimal(-1))),
            (decimal(10), Some(Literal::decimal(9_999_999_999))),
            (decimal(38), Some(Literal::decimal(max))),
            (decimal(38), Some(Literal::decimal(-max))),
            (PrimitiveType::Unknown, None),
        ];
        // Alternate required and optional fields. The nulls also stand for void
        // partition fields, which have the source type.
        let partition_type = |all_optional: bool| {
            StructType::new(
                fields
                    .iter()
                    .enumerate()
                    .map(|(i, (ty, value))| {
                        let required = !all_optional && value.is_some() && i % 2 == 0;
                        let ty = Type::Primitive(ty.clone());
                        NestedField::new(1000 + i as i32, format!("p{i}"), ty, required).into()
                    })
                    .collect(),
            )
        };
        let values = Struct::from_iter(fields.iter().map(|(_, value)| value.clone()));
        let nulls = Struct::from_iter(fields.iter().map(|_| None));
        let cases = [
            (partition_type(true), full_entry(values.clone())),
            (partition_type(false), full_entry(values)),
            (partition_type(true), minimal_entry(nulls)),
            (StructType::new(vec![]), minimal_entry(Struct::empty())),
        ];

        for version in [FormatVersion::V1, FormatVersion::V2, FormatVersion::V3] {
            for (i, (partition_type, entry)) in cases.iter().enumerate() {
                let schema = manifest_schema(version, partition_type);
                let ty = Type::Struct(partition_type.clone());
                let unresolved = Unresolved {
                    status: entry.status as i32,
                    // V1 requires a snapshot ID and writes 0 without one.
                    snapshot_id: entry
                        .snapshot_id
                        .or((version == FormatVersion::V1).then_some(0)),
                    sequence_number: entry.sequence_number,
                    file_sequence_number: entry.file_sequence_number,
                    data_file: DataFileSerde::try_from(entry.data_file.clone(), &ty, version)
                        .unwrap(),
                };
                let value = to_value(unresolved).unwrap().resolve(&schema).unwrap();
                let writer = GenericDatumWriter::builder(&schema).build().unwrap();
                let expected = writer.write_value_to_vec(value).unwrap();

                let actual = serialize_entry(entry.clone(), partition_type, version).unwrap();

                assert_eq!(actual, expected, "{version:?}, case {i}");
            }
        }
    }

    #[test]
    fn test_partition_decimal_that_does_not_fit_its_precision_fails() {
        let decimal = Type::decimal(2, 0).unwrap();
        let partition_type =
            StructType::new(vec![NestedField::optional(1000, "p", decimal).into()]);
        for value in [128, -129, 256] {
            let partition = Struct::from_iter([Some(Literal::decimal(value))]);
            let err = serialize_entry(minimal_entry(partition), &partition_type, FormatVersion::V2)
                .unwrap_err();
            assert_eq!(
                (err.kind(), err.message()),
                (ErrorKind::DataInvalid, "Decimal does not fit in 1 bytes"),
                "{value}"
            );
        }
    }

    #[test]
    fn test_partition_decimal_with_scale_above_precision_fails() {
        let serialize = |scale, value: Option<Literal>, version| {
            let decimal = Type::decimal(5, scale).unwrap();
            let partition_type =
                StructType::new(vec![NestedField::optional(1000, "p", decimal).into()]);
            let entry = minimal_entry(Struct::from_iter([value]));
            serialize_entry(entry, &partition_type, version)
        };
        for version in [FormatVersion::V1, FormatVersion::V2, FormatVersion::V3] {
            let err = serialize(8, Some(Literal::decimal(1)), version).unwrap_err();
            assert_eq!(
                (err.kind(), err.message()),
                (
                    ErrorKind::DataInvalid,
                    "Avro decimal scale 8 is greater than its precision 5"
                ),
                "{version:?}"
            );
            // A null has no decimal to encode, and a scale equal to the precision is valid.
            serialize(8, None, version).unwrap();
            serialize(5, Some(Literal::decimal(1)), version).unwrap();
        }
    }

    #[test]
    fn test_parse_negative_manifest_entry() {
        let entries = vec![I64Entry { key: 1, value: -1 }, I64Entry {
            key: 2,
            value: 3,
        }];

        let ret = parse_i64_entry(entries).unwrap();

        let expected_ret = HashMap::from([(2, 3)]);
        assert_eq!(ret, expected_ret, "Negative i64 entry should be ignored!");
    }

    fn schema() -> Arc<Schema> {
        Arc::new(
            Schema::builder()
                .with_fields(vec![
                    Arc::new(NestedField::optional(
                        1,
                        "v1",
                        Type::Primitive(PrimitiveType::Int),
                    )),
                    Arc::new(NestedField::optional(
                        2,
                        "v2",
                        Type::Primitive(PrimitiveType::String),
                    )),
                    Arc::new(NestedField::optional(
                        3,
                        "v3",
                        Type::Primitive(PrimitiveType::String),
                    )),
                ])
                .build()
                .unwrap(),
        )
    }

    fn data_files() -> Vec<DataFile> {
        vec![DataFile {
            content: DataContentType::Data,
            file_path: "s3://testbucket/iceberg_data/iceberg_ctl/iceberg_db/iceberg_tbl/data/00000-7-45268d71-54eb-476c-b42c-942d880c04a1-00001.parquet".to_string(),
            file_format: DataFileFormat::Parquet,
            partition: Struct::empty(),
            record_count: 1,
            file_size_in_bytes: 875,
            column_sizes: HashMap::from([(1,47),(2,48),(3,52)]),
            value_counts: HashMap::from([(1,1),(2,1),(3,1)]),
            null_value_counts: HashMap::from([(1,0),(2,0),(3,0)]),
            nan_value_counts: HashMap::new(),
            lower_bounds: HashMap::from([(1,Datum::int(1)),(2,Datum::string("a")),(3,Datum::string("AC/DC"))]),
            upper_bounds: HashMap::from([(1,Datum::int(1)),(2,Datum::string("a")),(3,Datum::string("AC/DC"))]),
            key_metadata: None,
            split_offsets: Some(vec![4]),
            equality_ids: None,
            sort_order_id: Some(0),
            partition_spec_id: 0,
            first_row_id: None,
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        }]
    }

    #[tokio::test]
    async fn test_data_file_serialize_deserialize() {
        let schema = schema();
        let data_files = data_files();

        let mut buffer = Vec::new();
        let _ = write_data_files_to_avro(
            &mut buffer,
            data_files.clone().into_iter(),
            &StructType::new(vec![]),
            FormatVersion::V2,
        )
        .unwrap();
        assert_deflate_codec(&buffer);

        let actual_data_file = read_data_files_from_avro(
            &mut Cursor::new(buffer),
            &schema,
            0,
            &StructType::new(vec![]),
            FormatVersion::V2,
        )
        .unwrap();

        assert_eq!(data_files, actual_data_file);
    }

    /// apache-avro 0.22 checks the writer schema for repeated names only when
    /// the reader has no reader schema, so this path reads 0.21 output without
    /// the header rewrite that `Manifest::parse_avro` needs.
    #[test]
    fn test_read_data_files_with_repeated_named_type_definitions() {
        let decimal = Type::Primitive(PrimitiveType::Decimal {
            precision: 10,
            scale: 2,
        });
        let schema = Schema::builder()
            .with_fields(schema().as_struct().fields().to_vec())
            .with_fields(vec![
                NestedField::optional(4, "a", decimal.clone()).into(),
                NestedField::optional(5, "b", decimal.clone()).into(),
            ])
            .build()
            .unwrap();
        let partition_type = StructType::new(vec![
            NestedField::optional(1000, "a", decimal.clone()).into(),
            NestedField::optional(1001, "b", decimal).into(),
        ]);
        let mut data_files = data_files();
        data_files[0].partition =
            Struct::from_iter([Some(Literal::decimal(12345)), Some(Literal::decimal(-678))]);
        let mut buffer = Vec::new();
        write_data_files_to_avro(
            &mut buffer,
            data_files.clone(),
            &partition_type,
            FormatVersion::V2,
        )
        .unwrap();
        let legacy = define_named_types_repeatedly(&buffer);

        let actual = read_data_files_from_avro(
            &mut Cursor::new(legacy),
            &schema,
            0,
            &partition_type,
            FormatVersion::V2,
        )
        .unwrap();

        assert_eq!(actual, data_files);
    }

    #[tokio::test]
    async fn test_data_file_serialize_deserialize_v1_data_on_v2_reader() {
        let schema = schema();
        let data_files = data_files();

        let mut buffer = Vec::new();
        let _ = write_data_files_to_avro(
            &mut buffer,
            data_files.clone().into_iter(),
            &StructType::new(vec![]),
            FormatVersion::V1,
        )
        .unwrap();
        assert_deflate_codec(&buffer);

        let actual_data_file = read_data_files_from_avro(
            &mut Cursor::new(buffer),
            &schema,
            0,
            &StructType::new(vec![]),
            FormatVersion::V2,
        )
        .unwrap();

        assert_eq!(actual_data_file[0].content, DataContentType::Data)
    }

    #[test]
    fn test_manifest_entry_v1_to_v2_projection() {
        use crate::spec::manifest::_serde::{DataFileSerde, ManifestEntryV1};
        use crate::spec::{Literal, RawLiteral, Struct, StructType};

        let partition = RawLiteral::try_from(
            Literal::Struct(Struct::empty()),
            &Type::Struct(StructType::new(vec![])),
        )
        .unwrap();

        // Create a V1 manifest entry struct (lacks V2 sequence number fields)
        let v1_entry = ManifestEntryV1 {
            status: 1, // Added
            snapshot_id: 12345,
            data_file: DataFileSerde {
                content: 0, // DataFileSerde is shared between V1/V2
                file_path: "test/path.parquet".to_string(),
                file_format: "PARQUET".to_string(),
                partition,
                record_count: 100,
                file_size_in_bytes: 1024,
                block_size_in_bytes: Some(0), // V1 includes this field
                column_sizes: None,
                value_counts: None,
                null_value_counts: None,
                nan_value_counts: None,
                lower_bounds: None,
                upper_bounds: None,
                key_metadata: None,
                split_offsets: None,
                equality_ids: None, // Will be converted to empty vec
                sort_order_id: None,
                first_row_id: None,
                referenced_data_file: None,
                content_offset: None,
                content_size_in_bytes: None,
            },
        };

        // Test the explicit V1→V2 conversion logic in ManifestEntryV1::try_into()
        let v2_entry = v1_entry
            .try_into(
                0, // partition_spec_id
                &Type::Struct(StructType::new(vec![])),
                &schema(),
            )
            .unwrap();

        // Verify that V1→V2 conversion adds the missing V2 sequence number fields
        assert_eq!(
            v2_entry.sequence_number,
            Some(0),
            "ManifestEntryV1::try_into() should set sequence_number to 0"
        );
        assert_eq!(
            v2_entry.file_sequence_number,
            Some(0),
            "ManifestEntryV1::try_into() should set file_sequence_number to 0"
        );
        assert_eq!(
            v2_entry.snapshot_id,
            Some(12345),
            "snapshot_id should be preserved during conversion"
        );

        // Verify that DataFileSerde conversion applies V2 defaults
        assert_eq!(
            v2_entry.data_file.content,
            DataContentType::Data,
            "DataFileSerde should convert content 0 to DataContentType::Data"
        );
        assert_eq!(
            v2_entry.data_file.equality_ids, None,
            "DataFileSerde should preserve None equality_ids as None"
        );

        // Verify other fields are preserved during conversion
        assert_eq!(v2_entry.data_file.file_path, "test/path.parquet");
        assert_eq!(v2_entry.data_file.record_count, 100);
        assert_eq!(v2_entry.data_file.file_size_in_bytes, 1024);
    }

    #[test]
    fn test_data_file_serde_v1_field_defaults() {
        use crate::spec::manifest::_serde::DataFileSerde;
        use crate::spec::{Literal, RawLiteral, Struct, StructType};

        let partition = RawLiteral::try_from(
            Literal::Struct(Struct::empty()),
            &Type::Struct(StructType::new(vec![])),
        )
        .unwrap();

        // Create a DataFileSerde that simulates V1 deserialization behavior
        // (missing V2 fields would be None due to #[serde(default)])
        let v1_style_data_file = DataFileSerde {
            content: 0, // V1 doesn't have this field, defaults to 0 via #[serde(default)]
            file_path: "test/data.parquet".to_string(),
            file_format: "PARQUET".to_string(),
            partition,
            record_count: 500,
            file_size_in_bytes: 2048,
            block_size_in_bytes: Some(1024), // V1 includes this field, V2 skips it
            column_sizes: None,
            value_counts: None,
            null_value_counts: None,
            nan_value_counts: None,
            lower_bounds: None,
            upper_bounds: None,
            key_metadata: None,
            split_offsets: None,
            equality_ids: None, // V1 doesn't have this field, defaults to None via #[serde(default)]
            sort_order_id: None,
            first_row_id: None,
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        };

        // Test the DataFileSerde::try_into() conversion that handles V1 field defaults
        let data_file = v1_style_data_file
            .try_into(
                0, // partition_spec_id
                &Type::Struct(StructType::new(vec![])),
                &schema(),
            )
            .unwrap();

        // Verify that DataFileSerde::try_into() applies correct defaults for missing V2 fields
        assert_eq!(
            data_file.content,
            DataContentType::Data,
            "content 0 should convert to DataContentType::Data"
        );
        assert_eq!(
            data_file.equality_ids, None,
            "None equality_ids should remain as None"
        );

        // Verify other fields are handled correctly during conversion
        assert_eq!(data_file.file_path, "test/data.parquet");
        assert_eq!(data_file.file_format, DataFileFormat::Parquet);
        assert_eq!(data_file.record_count, 500);
        assert_eq!(data_file.file_size_in_bytes, 2048);
        assert_eq!(data_file.partition_spec_id, 0);
    }

    #[test]
    fn test_parse_bytes_entry_with_metadata_column() {
        use crate::metadata_columns::RESERVED_FIELD_ID_POS;
        use crate::spec::manifest::_serde::{BytesEntry, parse_bytes_entry};

        // Create a minimal schema that doesn't include the _pos metadata column
        let test_schema = schema();

        // Create a BytesEntry with the _pos field ID (reserved metadata field)
        // The _pos field is a Long (i64) in the metadata column definition
        let pos_value: i64 = 42;
        let bytes_entry = BytesEntry {
            key: RESERVED_FIELD_ID_POS,
            value: serde_bytes::ByteBuf::from(pos_value.to_le_bytes().to_vec()),
        };

        // Parse the bytes entry - should use metadata column definition for _pos
        let result = parse_bytes_entry(vec![bytes_entry], &test_schema).unwrap();

        // Verify that the _pos field was parsed correctly using metadata column definition
        assert!(
            result.contains_key(&RESERVED_FIELD_ID_POS),
            "_pos metadata field should be parsed"
        );
        assert_eq!(
            result.get(&RESERVED_FIELD_ID_POS),
            Some(&Datum::long(pos_value)),
            "_pos should be parsed as long with correct value"
        );
    }
}
