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
use std::io::{Read, Write};
use std::str::FromStr;

use apache_avro::{Reader as AvroReader, from_value, to_value};
use serde_derive::{Deserialize, Serialize};
use serde_with::{DeserializeFromStr, SerializeDisplay};

use super::_serde::DataFileSerde;
use super::{
    Datum, FormatVersion, Schema, data_file_schema_v1, data_file_schema_v2, data_file_schema_v3,
};
use crate::Error;
use crate::avro::new_writer;
use crate::error::{Result, invalid_data};
use crate::spec::{
    DEFAULT_PARTITION_SPEC_ID, Literal, NestedFieldRef, PrimitiveType, Struct, StructType, Type,
};

/// Data file carries data file path, partition tuple, metrics, …
#[derive(Debug, PartialEq, Clone, Eq, Builder)]
pub struct DataFile {
    /// field id: 134
    ///
    /// Type of content stored by the data file: data, equality deletes,
    /// or position deletes (all v1 files are data files)
    pub(crate) content: DataContentType,
    /// field id: 100
    ///
    /// Full URI for the file with FS scheme
    pub(crate) file_path: String,
    /// field id: 101
    ///
    /// String file format name, `avro`, `orc`, `parquet`, or `puffin`
    pub(crate) file_format: DataFileFormat,
    /// field id: 102
    ///
    /// Partition data tuple, schema based on the partition spec output using
    /// partition field ids for the struct field ids
    #[builder(default = "Struct::empty()")]
    pub(crate) partition: Struct,
    /// field id: 103
    ///
    /// Number of records in this file, or the cardinality of a deletion vector
    pub(crate) record_count: u64,
    /// field id: 104
    ///
    /// Total file size in bytes
    pub(crate) file_size_in_bytes: u64,
    /// field id: 108
    /// key field id: 117
    /// value field id: 118
    ///
    /// Map from column id to the total size on disk of all regions that
    /// store the column. Does not include bytes necessary to read other
    /// columns, like footers. Leave null for row-oriented formats (Avro)
    #[builder(default)]
    pub(crate) column_sizes: HashMap<i32, u64>,
    /// field id: 109
    /// key field id: 119
    /// value field id: 120
    ///
    /// Map from column id to number of values in the column (including null
    /// and NaN values)
    #[builder(default)]
    pub(crate) value_counts: HashMap<i32, u64>,
    /// field id: 110
    /// key field id: 121
    /// value field id: 122
    ///
    /// Map from column id to number of null values in the column
    #[builder(default)]
    pub(crate) null_value_counts: HashMap<i32, u64>,
    /// field id: 137
    /// key field id: 138
    /// value field id: 139
    ///
    /// Map from column id to number of NaN values in the column
    #[builder(default)]
    pub(crate) nan_value_counts: HashMap<i32, u64>,
    /// field id: 125
    /// key field id: 126
    /// value field id: 127
    ///
    /// Map from column id to lower bound in the column serialized as binary.
    /// Each value must be less than or equal to all non-null, non-NaN values
    /// in the column for the file.
    ///
    /// Reference:
    ///
    /// - [Binary single-value serialization](https://iceberg.apache.org/spec/#binary-single-value-serialization)
    #[builder(default)]
    pub(crate) lower_bounds: HashMap<i32, Datum>,
    /// field id: 128
    /// key field id: 129
    /// value field id: 130
    ///
    /// Map from column id to upper bound in the column serialized as binary.
    /// Each value must be greater than or equal to all non-null, non-Nan
    /// values in the column for the file.
    ///
    /// Reference:
    ///
    /// - [Binary single-value serialization](https://iceberg.apache.org/spec/#binary-single-value-serialization)
    #[builder(default)]
    pub(crate) upper_bounds: HashMap<i32, Datum>,
    /// field id: 131
    ///
    /// Implementation-specific key metadata for encryption
    #[builder(default)]
    pub(crate) key_metadata: Option<Vec<u8>>,
    /// field id: 132
    /// element field id: 133
    ///
    /// Split offsets for the data file. For example, all row group offsets
    /// in a Parquet file. Must be sorted ascending. Optional field that
    /// should be serialized as null when not present.
    #[builder(default)]
    pub(crate) split_offsets: Option<Vec<i64>>,
    /// field id: 135
    /// element field id: 136
    ///
    /// Field ids used to determine row equality in equality delete files.
    /// Required when content is EqualityDeletes and should be null
    /// otherwise. Fields with ids listed in this column must be present
    /// in the delete file
    #[builder(default)]
    pub(crate) equality_ids: Option<Vec<i32>>,
    /// field id: 140
    ///
    /// ID representing sort order for this file.
    ///
    /// If sort order ID is missing or unknown, then the order is assumed to
    /// be unsorted. Only data files and equality delete files should be
    /// written with a non-null order id. Position deletes are required to be
    /// sorted by file and position, not a table order, and should set sort
    /// order id to null. Readers must ignore sort order id for position
    /// delete files.
    #[builder(default, setter(strip_option))]
    pub(crate) sort_order_id: Option<i32>,
    /// field id: 142
    ///
    /// The _row_id for the first row in the data file.
    /// For more details, refer to <https://github.com/apache/iceberg/blob/main/format/spec.md#first-row-id-inheritance>
    #[builder(default)]
    pub(crate) first_row_id: Option<i64>,
    /// This field is not included in spec. It is just store in memory representation used
    /// in process.
    #[builder(default = "DEFAULT_PARTITION_SPEC_ID")]
    pub(crate) partition_spec_id: i32,
    /// field id: 143
    ///
    /// Fully qualified location (URI with FS scheme) of a data file that all deletes reference.
    /// Position delete metadata can use `referenced_data_file` when all deletes tracked by the
    /// entry are in a single data file. Setting the referenced file is required for deletion vectors.
    #[builder(default)]
    pub(crate) referenced_data_file: Option<String>,
    /// field: 144
    ///
    /// The offset in the file where the content starts.
    /// The `content_offset` and `content_size_in_bytes` fields are used to reference a specific blob
    /// for direct access to a deletion vector. For deletion vectors, these values are required and must
    /// exactly match the `offset` and `length` stored in the Puffin footer for the deletion vector blob.
    #[builder(default)]
    pub(crate) content_offset: Option<i64>,
    /// field: 145
    ///
    /// The length of a referenced content stored in the file; required if `content_offset` is present
    #[builder(default)]
    pub(crate) content_size_in_bytes: Option<i64>,
}

fn promote_partition_value(
    value: Option<&Literal>,
    current_field: &NestedFieldRef,
    written_field: &NestedFieldRef,
) -> Option<Literal> {
    match value {
        Some(Literal::Primitive(primitive)) => {
            let promoted = match current_field.field_type.as_primitive_type() {
                // The source column was dropped, so there is no current type to widen to.
                // Widen a numeric to its promotion ceiling so this value and its deletes
                // normalize the same way; keep every other type (e.g. a `date`, stored as
                // an `int`) at its written type so deletes that skip normalization match.
                Some(PrimitiveType::Unknown) => {
                    match written_field.field_type.as_primitive_type() {
                        Some(PrimitiveType::Int | PrimitiveType::Float) => primitive.widen(),
                        _ => None,
                    }
                }
                Some(target) => primitive.promote_to(target),
                None => None,
            };
            promoted.map(Literal::Primitive).or_else(|| value.cloned())
        }
        other => other.cloned(),
    }
}

/// A data file's lower and upper column bounds, keyed by field id.
pub(crate) type ColumnBounds = (HashMap<i32, Datum>, HashMap<i32, Datum>);

impl DataFile {
    /// Returns this file's partition tuple normalized to the current schema: a field
    /// promoted (`int` -> `long`, `float` -> `double`) since the manifest was written is
    /// widened to its `current` type; a dropped numeric source, which has no `current`
    /// type, is widened to its promotion ceiling by its `written` type; all other values
    /// are copied through. Column bounds are widened separately, lazily, where they are
    /// compared.
    ///
    /// `current` and `written` are the file's spec resolved against the current schema and
    /// against the manifest's schema, so they match the stored tuple in length.
    ///
    /// # Errors
    /// Returns `DataInvalid` if the stored tuple and `current` have different lengths; the
    /// lengths should always match, since both come from the same spec.
    pub(crate) fn promoted_partition(
        &self,
        current: &StructType,
        written: &StructType,
    ) -> Result<Struct> {
        if self.partition.fields().len() != current.fields().len() {
            return Err(invalid_data!(
                "Partition tuple has {} values but the spec partition type has {} fields",
                self.partition.fields().len(),
                current.fields().len()
            ));
        }

        Ok(self
            .partition
            .iter()
            .zip(current.fields())
            .zip(written.fields())
            .map(|((value, current_field), written_field)| {
                promote_partition_value(value, current_field, written_field)
            })
            .collect())
    }

    /// Returns this file's column bounds projected to the current schema, or `None` when
    /// no bound needs it: a bound written under a type that the current schema promotes
    /// (`int` -> `long`, `float` -> `double`, `date` -> `timestamp` / `timestamp_ns`) is
    /// widened to its current type, and every other bound is left as it is. Callers get
    /// bounds that compare against predicates bound to `current` without a separate
    /// promotion.
    ///
    /// A `date` bound outside the range of the timestamp type it would be promoted to
    /// cannot be projected and is left as written: a scan that never reads that bound is
    /// unaffected, and the evaluator rejects it when a predicate needs that bound,
    /// instead of comparing values of different types. Nothing is allocated or copied
    /// unless a bound is actually promoted.
    pub(crate) fn promoted_bounds(&self, current: &Schema) -> Option<ColumnBounds> {
        fn project(bounds: &HashMap<i32, Datum>, current: &Schema) -> Option<HashMap<i32, Datum>> {
            let mut projected: Option<HashMap<i32, Datum>> = None;
            for (field_id, bound) in bounds {
                let Some(target) = current
                    .field_by_id(*field_id)
                    .and_then(|field| field.field_type.as_primitive_type())
                else {
                    continue;
                };
                if let Ok(Some(promoted)) = bound.promote_to(target) {
                    projected
                        .get_or_insert_with(|| bounds.clone())
                        .insert(*field_id, promoted);
                }
            }
            projected
        }

        match (
            project(&self.lower_bounds, current),
            project(&self.upper_bounds, current),
        ) {
            (None, None) => None,
            (lower, upper) => Some((
                lower.unwrap_or_else(|| self.lower_bounds.clone()),
                upper.unwrap_or_else(|| self.upper_bounds.clone()),
            )),
        }
    }

    /// Get the content type of the data file (data, equality deletes, or position deletes)
    pub fn content_type(&self) -> DataContentType {
        self.content
    }
    /// Get the file path as full URI with FS scheme
    pub fn file_path(&self) -> &str {
        &self.file_path
    }
    /// Get the file format of the file (avro, orc or parquet).
    pub fn file_format(&self) -> DataFileFormat {
        self.file_format
    }
    /// Get the partition values of the file.
    pub fn partition(&self) -> &Struct {
        &self.partition
    }
    /// Get the record count in the data file.
    pub fn record_count(&self) -> u64 {
        self.record_count
    }
    /// Get the file size in bytes.
    pub fn file_size_in_bytes(&self) -> u64 {
        self.file_size_in_bytes
    }
    /// Get the column sizes.
    /// Map from column id to the total size on disk of all regions that
    /// store the column. Does not include bytes necessary to read other
    /// columns, like footers. Null for row-oriented formats (Avro)
    pub fn column_sizes(&self) -> &HashMap<i32, u64> {
        &self.column_sizes
    }
    /// Get the columns value counts for the data file.
    /// Map from column id to number of values in the column (including null
    /// and NaN values)
    pub fn value_counts(&self) -> &HashMap<i32, u64> {
        &self.value_counts
    }
    /// Get the null value counts of the data file.
    /// Map from column id to number of null values in the column
    pub fn null_value_counts(&self) -> &HashMap<i32, u64> {
        &self.null_value_counts
    }
    /// Get the nan value counts of the data file.
    /// Map from column id to number of NaN values in the column
    pub fn nan_value_counts(&self) -> &HashMap<i32, u64> {
        &self.nan_value_counts
    }
    /// Get the lower bounds of the data file values per column.
    /// Map from column id to lower bound in the column serialized as binary.
    pub fn lower_bounds(&self) -> &HashMap<i32, Datum> {
        &self.lower_bounds
    }
    /// Get the upper bounds of the data file values per column.
    /// Map from column id to upper bound in the column serialized as binary.
    pub fn upper_bounds(&self) -> &HashMap<i32, Datum> {
        &self.upper_bounds
    }
    /// Get the Implementation-specific key metadata for the data file.
    pub fn key_metadata(&self) -> Option<&[u8]> {
        self.key_metadata.as_deref()
    }
    /// Get the split offsets of the data file.
    /// For example, all row group offsets in a Parquet file.
    /// Returns `None` if no split offsets are present.
    pub fn split_offsets(&self) -> Option<&[i64]> {
        self.split_offsets.as_deref()
    }
    /// Get the equality ids of the data file.
    /// Field ids used to determine row equality in equality delete files.
    /// null when content is not EqualityDeletes.
    pub fn equality_ids(&self) -> Option<Vec<i32>> {
        self.equality_ids.clone()
    }
    /// Get the first row id in the data file.
    pub fn first_row_id(&self) -> Option<i64> {
        self.first_row_id
    }
    /// Get the sort order id of the data file.
    /// Only data files and equality delete files should be
    /// written with a non-null order id. Position deletes are required to be
    /// sorted by file and position, not a table order, and should set sort
    /// order id to null. Readers must ignore sort order id for position
    /// delete files.
    pub fn sort_order_id(&self) -> Option<i32> {
        self.sort_order_id
    }
    /// Get the fully qualified referenced location for the corresponding data file.
    /// Positional delete files could have the field set, and deletion vectors must the field set.
    pub fn referenced_data_file(&self) -> Option<String> {
        self.referenced_data_file.clone()
    }
    /// Get the offset in the file where the blob content starts.
    /// Only meaningful for puffin blobs, and required for deletion vectors.
    pub fn content_offset(&self) -> Option<i64> {
        self.content_offset
    }
    /// Get the length of a puffin blob.
    /// Only meaningful for puffin blobs, and required for deletion vectors.
    pub fn content_size_in_bytes(&self) -> Option<i64> {
        self.content_size_in_bytes
    }
}

/// Convert data files to avro bytes and write to writer.
/// Return the bytes written.
pub fn write_data_files_to_avro<W: Write>(
    writer: &mut W,
    data_files: impl IntoIterator<Item = DataFile>,
    partition_type: &StructType,
    version: FormatVersion,
) -> Result<usize> {
    let avro_schema = match version {
        FormatVersion::V1 => data_file_schema_v1(partition_type).unwrap(),
        FormatVersion::V2 => data_file_schema_v2(partition_type).unwrap(),
        FormatVersion::V3 => data_file_schema_v3(partition_type).unwrap(),
    };
    let mut writer = new_writer(&avro_schema, writer)?;

    // Wrap once and reuse across files so the field-name lookup is not rebuilt
    // for each data file.
    let partition_struct_type = Type::Struct(partition_type.clone());
    for data_file in data_files {
        let value = to_value(DataFileSerde::try_from(
            data_file,
            &partition_struct_type,
            version,
        )?)?
        .resolve(&avro_schema)?;
        writer.append_value(value)?;
    }

    Ok(writer.flush()?)
}

/// Parse data files from avro bytes.
pub fn read_data_files_from_avro<R: Read>(
    reader: &mut R,
    schema: &Schema,
    partition_spec_id: i32,
    partition_type: &StructType,
    version: FormatVersion,
) -> Result<Vec<DataFile>> {
    let avro_schema = match version {
        FormatVersion::V1 => data_file_schema_v1(partition_type).unwrap(),
        FormatVersion::V2 => data_file_schema_v2(partition_type).unwrap(),
        FormatVersion::V3 => data_file_schema_v3(partition_type).unwrap(),
    };

    let reader = AvroReader::builder(reader)
        .reader_schema(&avro_schema)
        .build()?;
    // Wrap once and reuse across files so the field-name lookup is not rebuilt
    // for each data file.
    let partition_struct_type = Type::Struct(partition_type.clone());
    reader
        .into_iter()
        .map(|value| {
            from_value::<DataFileSerde>(&value?)?.try_into(
                partition_spec_id,
                &partition_struct_type,
                schema,
            )
        })
        .collect::<Result<Vec<_>>>()
}

/// Type of content stored by the data file: data, equality deletes, or
/// position deletes (all v1 files are data files)
#[derive(Debug, PartialEq, Eq, Clone, Copy, Serialize, Deserialize, Default)]
pub enum DataContentType {
    /// value: 0
    #[default]
    Data = 0,
    /// value: 1
    PositionDeletes = 1,
    /// value: 2
    EqualityDeletes = 2,
}

impl TryFrom<i32> for DataContentType {
    type Error = Error;

    fn try_from(v: i32) -> Result<DataContentType> {
        match v {
            0 => Ok(DataContentType::Data),
            1 => Ok(DataContentType::PositionDeletes),
            2 => Ok(DataContentType::EqualityDeletes),
            _ => Err(invalid_data!("data content type {v} is invalid")),
        }
    }
}

/// Format of this data.
#[derive(Debug, PartialEq, Eq, Clone, Copy, SerializeDisplay, DeserializeFromStr)]
pub enum DataFileFormat {
    /// Avro file format: <https://avro.apache.org/>
    Avro,
    /// Orc file format: <https://orc.apache.org/>
    Orc,
    /// Parquet file format: <https://parquet.apache.org/>
    Parquet,
    /// Puffin file format: <https://iceberg.apache.org/puffin-spec/>
    Puffin,
}

impl FromStr for DataFileFormat {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        match s.to_lowercase().as_str() {
            "avro" => Ok(Self::Avro),
            "orc" => Ok(Self::Orc),
            "parquet" => Ok(Self::Parquet),
            "puffin" => Ok(Self::Puffin),
            _ => Err(invalid_data!("Unsupported data file format: {s}")),
        }
    }
}

impl std::fmt::Display for DataFileFormat {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DataFileFormat::Avro => write!(f, "avro"),
            DataFileFormat::Orc => write!(f, "orc"),
            DataFileFormat::Parquet => write!(f, "parquet"),
            DataFileFormat::Puffin => write!(f, "puffin"),
        }
    }
}

#[cfg(test)]
mod test {
    use std::collections::HashMap;

    use crate::ErrorKind;
    use crate::spec::{
        DataContentType, DataFile, DataFileBuilder, DataFileFormat, Datum, Literal, NestedField,
        PrimitiveType, Schema, Struct, StructType, Type,
    };

    #[test]
    fn test_data_content_type_default() {
        assert_eq!(DataContentType::default(), DataContentType::Data);
    }

    #[test]
    fn test_data_content_type_default_value() {
        assert_eq!(DataContentType::default() as i32, 0);
    }

    #[test]
    fn promoted_partition_widens_int_and_float() {
        // Partition columns promoted int -> long and float -> double; a file
        // written before the promotion still carries the narrower types.
        let current = StructType::new(vec![
            NestedField::required(1000, "b", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(1001, "c", Type::Primitive(PrimitiveType::Double)).into(),
        ]);
        let written = StructType::new(vec![
            NestedField::required(1000, "b", Type::Primitive(PrimitiveType::Int)).into(),
            NestedField::required(1001, "c", Type::Primitive(PrimitiveType::Float)).into(),
        ]);

        let data_file = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path("x.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .partition(Struct::from_iter([
                Some(Literal::int(7)),
                Some(Literal::float(1.5_f32)),
            ]))
            .record_count(1)
            .file_size_in_bytes(1)
            .partition_spec_id(0)
            .build()
            .unwrap();

        assert_eq!(
            data_file.promoted_partition(&current, &written).unwrap(),
            Struct::from_iter([Some(Literal::long(7)), Some(Literal::double(1.5))])
        );
    }

    #[test]
    fn promoted_partition_widens_dropped_numeric_source() {
        // A dropped partition source resolves to `Unknown`, so there is no current
        // type; a numeric still widens to its ceiling by its written type, keeping it
        // aligned with deletes written while the source still existed.
        let current = StructType::new(vec![
            NestedField::required(1000, "b", Type::Primitive(PrimitiveType::Unknown)).into(),
        ]);
        let written = StructType::new(vec![
            NestedField::required(1000, "b", Type::Primitive(PrimitiveType::Int)).into(),
        ]);

        let data_file = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path("x.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .partition(Struct::from_iter([Some(Literal::int(7))]))
            .record_count(1)
            .file_size_in_bytes(1)
            .partition_spec_id(0)
            .build()
            .unwrap();

        assert_eq!(
            data_file.promoted_partition(&current, &written).unwrap(),
            Struct::from_iter([Some(Literal::long(7))])
        );
    }

    #[test]
    fn promoted_partition_preserves_dropped_date_source() {
        // A `date` is stored as an `int`, so widening a dropped date the way a dropped
        // int widens would turn it into a `long` and diverge from delete manifests that
        // skip normalization. A dropped non-numeric source is copied through unchanged.
        let current = StructType::new(vec![
            NestedField::required(1000, "d", Type::Primitive(PrimitiveType::Unknown)).into(),
        ]);
        let written = StructType::new(vec![
            NestedField::required(1000, "d", Type::Primitive(PrimitiveType::Date)).into(),
        ]);

        let data_file = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path("x.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .partition(Struct::from_iter([Some(Literal::date(20_000))]))
            .record_count(1)
            .file_size_in_bytes(1)
            .partition_spec_id(0)
            .build()
            .unwrap();

        assert_eq!(
            data_file.promoted_partition(&current, &written).unwrap(),
            data_file.partition
        );
    }

    #[test]
    fn promoted_partition_leaves_matching_types_unchanged() {
        let partition_type = StructType::new(vec![
            NestedField::required(1000, "b", Type::Primitive(PrimitiveType::Long)).into(),
        ]);

        let data_file = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path("x.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .partition(Struct::from_iter([Some(Literal::long(7))]))
            .record_count(1)
            .file_size_in_bytes(1)
            .partition_spec_id(0)
            .build()
            .unwrap();

        assert_eq!(
            data_file
                .promoted_partition(&partition_type, &partition_type)
                .unwrap(),
            data_file.partition
        );
    }

    #[test]
    fn promoted_partition_rejects_tuple_length_mismatch() {
        let data_file = |values: Vec<Option<Literal>>| {
            DataFileBuilder::default()
                .content(DataContentType::Data)
                .file_path("x.parquet".to_string())
                .file_format(DataFileFormat::Parquet)
                .partition(Struct::from_iter(values))
                .record_count(1)
                .file_size_in_bytes(1)
                .partition_spec_id(0)
                .build()
                .unwrap()
        };
        let one_field = StructType::new(vec![
            NestedField::required(1000, "b", Type::Primitive(PrimitiveType::Long)).into(),
        ]);
        let two_fields = StructType::new(vec![
            NestedField::required(1000, "b", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(1001, "c", Type::Primitive(PrimitiveType::Long)).into(),
        ]);

        let longer = data_file(vec![Some(Literal::int(7)), Some(Literal::int(8))]);
        assert_eq!(
            longer
                .promoted_partition(&one_field, &one_field)
                .unwrap_err()
                .kind(),
            ErrorKind::DataInvalid
        );

        let shorter = data_file(vec![Some(Literal::int(7))]);
        assert_eq!(
            shorter
                .promoted_partition(&two_fields, &two_fields)
                .unwrap_err()
                .kind(),
            ErrorKind::DataInvalid
        );
    }

    fn bounds_file(lower: HashMap<i32, Datum>, upper: HashMap<i32, Datum>) -> DataFile {
        DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path("x.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .partition(Struct::from_iter([Some(Literal::long(7))]))
            .lower_bounds(lower)
            .upper_bounds(upper)
            .record_count(1)
            .file_size_in_bytes(1)
            .partition_spec_id(0)
            .build()
            .unwrap()
    }

    #[test]
    fn promoted_bounds_widens_only_promoted_bounds() {
        let current = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "a", PrimitiveType::Long).into(),
                NestedField::required(2, "b", PrimitiveType::String).into(),
            ])
            .build()
            .unwrap();
        let data_file = bounds_file(
            HashMap::from([(1, Datum::int(5)), (2, Datum::string("a"))]),
            HashMap::from([(1, Datum::int(7)), (2, Datum::string("z"))]),
        );

        assert_eq!(
            data_file.promoted_bounds(&current),
            Some((
                HashMap::from([(1, Datum::long(5)), (2, Datum::string("a")),]),
                HashMap::from([(1, Datum::long(7)), (2, Datum::string("z")),]),
            ))
        );
    }

    #[test]
    fn promoted_bounds_copies_nothing_when_no_bound_is_promoted() {
        let current = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "a", PrimitiveType::Long).into(),
                NestedField::required(2, "b", PrimitiveType::String).into(),
            ])
            .build()
            .unwrap();
        let data_file = bounds_file(
            HashMap::from([(1, Datum::long(5)), (2, Datum::string("a"))]),
            HashMap::from([(1, Datum::long(7)), (2, Datum::string("z"))]),
        );

        assert_eq!(data_file.promoted_bounds(&current), None);
    }

    #[test]
    fn promoted_bounds_leaves_an_out_of_range_date_bound_as_written() {
        // A date with no timestamp value cannot be projected; it is left as written
        // rather than failing, so a scan that does not read the column goes on.
        let current = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "d", PrimitiveType::Timestamp).into(),
            ])
            .build()
            .unwrap();
        let data_file = bounds_file(
            HashMap::from([(1, Datum::date(19_723))]),
            HashMap::from([(1, Datum::date(200_000_000))]),
        );

        assert_eq!(
            data_file.promoted_bounds(&current),
            Some((
                HashMap::from([(1, Datum::timestamp_micros(19_723 * 86_400_000_000))]),
                HashMap::from([(1, Datum::date(200_000_000))]),
            ))
        );
    }
}
