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

//! This module provides `SortingPositionOnlyDeleteWriter`.
//!
//! Like Java's class of the same name, it accepts position deletes in any order. It does not split
//! its output by data file: for `write.delete.granularity=file`, use one writer per data file.

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;

use crate::delete_vector::DeleteVector;
use crate::error::invalid_data;
use crate::spec::{DataFile, PartitionKey};
use crate::writer::base_writer::position_delete_input::PositionDeletes;
use crate::writer::base_writer::position_delete_writer::{
    PositionDeleteFileWriter, PositionDeleteFileWriterBuilder, validate_position_delete_batch,
};
use crate::writer::file_writer::FileWriterBuilder;
use crate::writer::file_writer::location_generator::{FileNameGenerator, LocationGenerator};
use crate::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use crate::writer::{IcebergWriter, IcebergWriterBuilder};
use crate::{Error, ErrorKind, Result};

/// Rows per batch handed to the rolling writer, which checks the target file size once per batch.
/// Java checks every 1000 rows.
const ROWS_PER_BATCH: usize = 1000;

/// Builder for [`SortingPositionOnlyDeleteWriter`].
#[derive(Debug)]
pub struct SortingPositionOnlyDeleteWriterBuilder<
    B: FileWriterBuilder,
    L: LocationGenerator,
    F: FileNameGenerator,
> {
    inner: PositionDeleteFileWriterBuilder<B, L, F>,
}

impl<B, L, F> SortingPositionOnlyDeleteWriterBuilder<B, L, F>
where
    B: FileWriterBuilder,
    L: LocationGenerator,
    F: FileNameGenerator,
{
    /// Creates a builder from a `RollingFileWriterBuilder` configured as
    /// [`PositionDeleteFileWriterBuilder::new`] requires.
    pub fn new(inner: RollingFileWriterBuilder<B, L, F>) -> Self {
        Self {
            inner: PositionDeleteFileWriterBuilder::new(inner),
        }
    }
}

#[async_trait::async_trait]
impl<B, L, F> IcebergWriterBuilder for SortingPositionOnlyDeleteWriterBuilder<B, L, F>
where
    B: FileWriterBuilder,
    L: LocationGenerator,
    F: FileNameGenerator,
{
    type R = SortingPositionOnlyDeleteWriter<B, L, F>;

    async fn build(&self, partition_key: Option<PartitionKey>) -> Result<Self::R> {
        Ok(SortingPositionOnlyDeleteWriter {
            inner: Some(self.inner.build(partition_key).await?),
            deletes: PositionDeletes::new(),
        })
    }
}

/// Writes unordered position deletes of one spec/partition as sorted, de-duplicated files.
///
/// Deletes stay in memory, and no file is opened, until [`close`](IcebergWriter::close).
///
/// [`merge`](Self::merge) is not part of [`IcebergWriter`], so a caller that needs it has to own
/// this writer directly: partitioning writers such as
/// [`FanoutWriter`](crate::writer::partitioning::fanout_writer::FanoutWriter) don't expose it.
#[derive(Debug)]
pub struct SortingPositionOnlyDeleteWriter<
    B: FileWriterBuilder,
    L: LocationGenerator,
    F: FileNameGenerator,
> {
    inner: Option<PositionDeleteFileWriter<B, L, F>>,
    deletes: PositionDeletes,
}

impl<B, L, F> SortingPositionOnlyDeleteWriter<B, L, F>
where
    B: FileWriterBuilder,
    L: LocationGenerator,
    F: FileNameGenerator,
{
    /// Adds `positions` of the data file `file_path`, such as those of a delete file this writer's
    /// output replaces.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::Unexpected`] if the writer is closed, and [`ErrorKind::DataInvalid`]
    /// if a position is above `i64::MAX`, the highest one a delete file can hold.
    pub fn merge(&mut self, file_path: &str, positions: DeleteVector) -> Result<()> {
        self.ensure_open()?;
        if let Some(position) = positions.max()
            && position > i64::MAX as u64
        {
            return Err(invalid_data!(
                "Position delete exceeds i64::MAX: {position}"
            ));
        }
        self.deletes.merge(file_path, positions);
        Ok(())
    }

    fn ensure_open(&self) -> Result<()> {
        if self.inner.is_none() {
            return Err(closed_error());
        }
        Ok(())
    }
}

fn closed_error() -> Error {
    Error::new(
        ErrorKind::Unexpected,
        "Sorting position-only delete writer is already closed.",
    )
}

#[async_trait::async_trait]
impl<B, L, F> IcebergWriter for SortingPositionOnlyDeleteWriter<B, L, F>
where
    B: FileWriterBuilder,
    L: LocationGenerator,
    F: FileNameGenerator,
{
    /// Buffers a batch of `(file_path, pos)` records, in any order. The batch has the shape
    /// [`PositionDeleteFileWriter`] requires. A rejected batch leaves the writer unchanged.
    async fn write(&mut self, batch: RecordBatch) -> Result<()> {
        self.ensure_open()?;
        validate_position_delete_batch(&batch)?;
        let paths = batch.column(0).as_string::<i32>();
        let positions = batch.column(1).as_primitive::<Int64Type>().values();
        if let Some(position) = positions.iter().find(|position| **position < 0) {
            return Err(invalid_data!(
                "Position delete has a negative position: {position}"
            ));
        }

        let mut start = 0;
        while start < batch.num_rows() {
            let path = paths.value(start);
            let end = (start + 1..batch.num_rows())
                .find(|row| paths.value(*row) != path)
                .unwrap_or(batch.num_rows());
            self.deletes
                .extend(path, positions[start..end].iter().map(|pos| *pos as u64));
            start = end;
        }
        Ok(())
    }

    async fn close(&mut self) -> Result<Vec<DataFile>> {
        let mut inner = self.inner.take().ok_or_else(closed_error)?;
        let deletes = std::mem::take(&mut self.deletes);
        for batch in deletes.to_record_batches(ROWS_PER_BATCH) {
            inner.write(batch?).await?;
        }
        inner.close().await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Int64Array, LargeStringArray, StringArray};
    use arrow_schema::{DataType, Schema as ArrowSchema};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::file::properties::WriterProperties;
    use tempfile::TempDir;

    use super::*;
    use crate::io::FileIO;
    use crate::metadata_columns::RESERVED_FIELD_ID_DELETE_FILE_PATH;
    use crate::spec::{
        DataContentType, DataFileFormat, Datum, Literal, NestedField, PartitionSpec, PrimitiveType,
        Schema, Struct, Transform, Type,
    };
    use crate::writer::base_writer::position_delete_writer::{
        position_delete_arrow_schema, position_delete_schema,
    };
    use crate::writer::file_writer::ParquetWriterBuilder;
    use crate::writer::file_writer::location_generator::{
        DefaultFileNameGenerator, DefaultLocationGenerator,
    };

    type TestWriter = SortingPositionOnlyDeleteWriter<
        ParquetWriterBuilder,
        DefaultLocationGenerator,
        DefaultFileNameGenerator,
    >;

    async fn writer(temp_dir: &TempDir, target_file_size: usize) -> TestWriter {
        partitioned_writer(temp_dir, target_file_size, None).await
    }

    async fn partitioned_writer(
        temp_dir: &TempDir,
        target_file_size: usize,
        partition_key: Option<PartitionKey>,
    ) -> TestWriter {
        let rolling_writer = RollingFileWriterBuilder::new(
            ParquetWriterBuilder::new(
                WriterProperties::builder().build(),
                position_delete_schema(),
            ),
            target_file_size,
            FileIO::new_with_fs(),
            DefaultLocationGenerator::with_data_location(
                temp_dir.path().to_str().unwrap().to_string(),
            ),
            DefaultFileNameGenerator::new("deletes".to_string(), None, DataFileFormat::Parquet),
        );
        SortingPositionOnlyDeleteWriterBuilder::new(rolling_writer)
            .build(partition_key)
            .await
            .unwrap()
    }

    fn batch(rows: &[(&str, i64)]) -> RecordBatch {
        RecordBatch::try_new(position_delete_arrow_schema(), vec![
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
        ])
        .unwrap()
    }

    fn read_rows(file: &DataFile) -> Vec<(String, i64)> {
        assert_eq!(file.content_type(), DataContentType::PositionDeletes);
        let file = std::fs::File::open(file.file_path()).unwrap();
        ParquetRecordBatchReaderBuilder::try_new(file)
            .unwrap()
            .build()
            .unwrap()
            .flat_map(|batch| {
                let batch = batch.unwrap();
                let paths = batch.column(0).as_string::<i32>();
                let positions = batch.column(1).as_primitive::<Int64Type>();
                (0..batch.num_rows())
                    .map(|i| (paths.value(i).to_string(), positions.value(i)))
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    fn rows(rows: &[(&str, i64)]) -> Vec<(String, i64)> {
        rows.iter().map(|(p, pos)| (p.to_string(), *pos)).collect()
    }

    #[tokio::test]
    async fn test_sorts_and_deduplicates_across_batches_and_merged_positions() {
        let temp_dir = TempDir::new().unwrap();
        let mut writer = writer(&temp_dir, usize::MAX).await;
        writer
            .write(batch(&[("b", 8), ("a", 9), ("b", 1), ("b", 8)]))
            .await
            .unwrap();
        let mut previous = DeleteVector::default();
        previous.insert_positions(&[2, 9, i64::MAX as u64]).unwrap();
        writer.merge("a", previous).unwrap();
        writer.write(batch(&[("a", 2), ("a", 0)])).await.unwrap();

        let files = writer.close().await.unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(
            read_rows(&files[0]),
            rows(&[
                ("a", 0),
                ("a", 2),
                ("a", 9),
                ("a", i64::MAX),
                ("b", 1),
                ("b", 8)
            ])
        );
    }

    /// Java's `Comparators.charSequences` orders a supplementary character after the whole BMP.
    #[tokio::test]
    async fn test_orders_supplementary_characters_like_java() {
        let temp_dir = TempDir::new().unwrap();
        let mut writer = writer(&temp_dir, usize::MAX).await;
        writer
            .write(batch(&[("\u{10000}", 1), ("\u{e000}", 1)]))
            .await
            .unwrap();
        let files = writer.close().await.unwrap();
        assert_eq!(
            read_rows(&files[0]),
            rows(&[("\u{e000}", 1), ("\u{10000}", 1)])
        );
    }

    #[tokio::test]
    async fn test_rolls_to_new_files_at_the_target_size() {
        let temp_dir = TempDir::new().unwrap();
        let mut writer = writer(&temp_dir, 1).await;
        let input: Vec<_> = (0..2500).rev().map(|position| ("a", position)).collect();
        writer.write(batch(&input)).await.unwrap();
        let files = writer.close().await.unwrap();
        let counts: Vec<_> = files.iter().map(DataFile::record_count).collect();
        assert_eq!(counts, vec![1000, 1000, 500]);
        let written: Vec<_> = files.iter().flat_map(read_rows).collect();
        let expected: Vec<_> = (0..2500).map(|position| ("a", position)).collect();
        assert_eq!(written, rows(&expected));
    }

    /// The files after the first roll must carry the partition too. A file that holds deletes of
    /// one data file must keep that path as both bounds, because readers use equal bounds to
    /// apply the file to that data file only.
    #[tokio::test]
    async fn test_rolled_files_keep_order_partition_and_path_bounds() {
        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                ])
                .build()
                .unwrap(),
        );
        let spec = PartitionSpec::builder(schema.clone())
            .with_spec_id(7)
            .add_partition_field("id", "id", Transform::Identity)
            .unwrap()
            .build()
            .unwrap();
        let partition = Struct::from_iter([Some(Literal::int(42))]);
        let partition_key = PartitionKey::new(spec, schema, partition.clone());

        let temp_dir = TempDir::new().unwrap();
        let mut writer = partitioned_writer(&temp_dir, 1, Some(partition_key)).await;
        // Longer than the 64 bytes that Parquet truncates statistics to by default.
        let directory = "x".repeat(80);
        let [a, b] = ["a", "b"].map(|name| format!("s3://bucket/{directory}/{name}.parquet"));
        let expected: Vec<_> = (0..1500)
            .map(|position| (a.as_str(), position))
            .chain((0..1500).map(|position| (b.as_str(), position)))
            .collect();
        let input: Vec<_> = expected.iter().rev().copied().collect();
        writer.write(batch(&input)).await.unwrap();
        let files = writer.close().await.unwrap();

        let written: Vec<_> = files.iter().flat_map(read_rows).collect();
        assert_eq!(written, rows(&expected));
        for file in &files {
            assert_eq!(file.partition(), &partition);
            assert_eq!(file.partition_spec_id, 7);
            assert_eq!(file.sort_order_id(), None);
        }
        let bounds: Vec<_> = files
            .iter()
            .map(|file| {
                [file.lower_bounds(), file.upper_bounds()]
                    .map(|bounds| bounds[&RESERVED_FIELD_ID_DELETE_FILE_PATH].clone())
            })
            .collect();
        let [a, b] = [a, b].map(Datum::string);
        let expected_bounds = [[a.clone(), a.clone()], [a, b.clone()], [b.clone(), b]];
        assert_eq!(bounds, expected_bounds);
    }

    #[tokio::test]
    async fn test_writes_merged_positions_alone() {
        let temp_dir = TempDir::new().unwrap();
        let mut writer = writer(&temp_dir, usize::MAX).await;
        for (path, position) in [("b", 1), ("a", 5), ("a", 3)] {
            writer
                .merge(path, DeleteVector::new([position].into_iter().collect()))
                .unwrap();
        }
        let files = writer.close().await.unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(read_rows(&files[0]), rows(&[("a", 3), ("a", 5), ("b", 1)]));
    }

    #[tokio::test]
    async fn test_rejected_deletes_leave_the_writer_unchanged() {
        let temp_dir = TempDir::new().unwrap();
        let mut writer = writer(&temp_dir, usize::MAX).await;
        writer.write(batch(&[("a", 1)])).await.unwrap();

        let mut too_large = DeleteVector::default();
        too_large
            .insert_positions(&[2, i64::MAX as u64 + 1])
            .unwrap();
        let schema = position_delete_arrow_schema();
        let large_path = schema.field(0).clone().with_data_type(DataType::LargeUtf8);
        let schema = ArrowSchema::new(vec![large_path, schema.field(1).clone()]);
        let wrong_schema = RecordBatch::try_new(Arc::new(schema), vec![
            Arc::new(LargeStringArray::from(vec!["a"])),
            Arc::new(Int64Array::from(vec![4])),
        ])
        .unwrap();
        for error in [
            writer.write(wrong_schema).await.unwrap_err(),
            writer
                .write(batch(&[("a", 3), ("a", -1)]))
                .await
                .unwrap_err(),
            writer.merge("b", too_large).unwrap_err(),
        ] {
            assert_eq!(error.kind(), ErrorKind::DataInvalid);
        }

        let files = writer.close().await.unwrap();
        assert_eq!(read_rows(&files[0]), rows(&[("a", 1)]));
    }

    #[tokio::test]
    async fn test_empty_input_writes_no_file() {
        let temp_dir = TempDir::new().unwrap();
        let mut writer = writer(&temp_dir, usize::MAX).await;
        writer.write(batch(&[])).await.unwrap();
        writer.merge("a", DeleteVector::default()).unwrap();
        assert_eq!(writer.close().await.unwrap(), vec![]);
        assert_eq!(std::fs::read_dir(temp_dir.path()).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn test_closed_writer_rejects_every_call() {
        let temp_dir = TempDir::new().unwrap();
        let mut writer = writer(&temp_dir, usize::MAX).await;
        writer.close().await.unwrap();
        for error in [
            writer.write(batch(&[("a", 1)])).await.unwrap_err(),
            writer.merge("a", DeleteVector::default()).unwrap_err(),
            writer.close().await.unwrap_err(),
        ] {
            assert_eq!(error.kind(), ErrorKind::Unexpected);
        }
    }
}
