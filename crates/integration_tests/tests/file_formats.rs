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

//! Exercise the public format traits from outside the iceberg crate.

use std::collections::VecDeque;
use std::pin::Pin;
use std::task::{Context, Poll};

use futures::{Stream, TryStreamExt};
use iceberg::formats::{
    AppenderBuilderContext, FileAppender, FileAppenderBuilder, FileCreationMode, FileReader,
    FileReaderBuilder, FormatModel, ReaderBuilderContext,
};
use iceberg::io::{FileIO, OutputFile};
use iceberg::spec::{DataContentType, DataFileBuilder, DataFileFormat};
use iceberg::{Error, ErrorKind, Result};

#[derive(Debug, PartialEq)]
struct Row(u8);

#[derive(Debug)]
struct TestModel;

impl FormatModel for TestModel {
    type Data = Row;
    type Schema = String;
    type ReaderBuilder = ReaderBuilder;
    type AppenderBuilder = AppenderBuilder;

    fn format(&self) -> DataFileFormat {
        // The test codec uses one byte per row and only needs a format identifier.
        DataFileFormat::Orc
    }

    fn reader_builder(&self) -> ReaderBuilder {
        ReaderBuilder
    }

    fn appender_builder(&self) -> AppenderBuilder {
        AppenderBuilder
    }
}

struct ReaderBuilder;

impl FileReaderBuilder for ReaderBuilder {
    type Data = Row;
    type Schema = String;
    type Reader = Reader;

    async fn build(&self, context: ReaderBuilderContext<String>) -> Result<Reader> {
        let bytes = context.input_file.read().await?;
        Ok(Reader {
            schema: context.engine_projection.unwrap_or_default(),
            rows: bytes.into_iter().map(Row).collect(),
        })
    }
}

struct Reader {
    schema: String,
    rows: VecDeque<Row>,
}

impl Stream for Reader {
    type Item = Result<Row>;

    fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(self.rows.pop_front().map(Ok))
    }
}

impl FileReader for Reader {
    type Data = Row;
    type Schema = String;

    fn schema(&self) -> &String {
        &self.schema
    }
}

struct AppenderBuilder;

impl FileAppenderBuilder for AppenderBuilder {
    type Data = Row;
    type Schema = String;
    type Appender = Appender;

    async fn build(&self, context: AppenderBuilderContext<String>) -> Result<Appender> {
        let AppenderBuilderContext {
            file_io,
            output_path,
            creation_mode,
            ..
        } = context;
        let output = file_io.new_output(output_path)?;
        if creation_mode == FileCreationMode::FailIfExists && output.exists().await? {
            return Err(Error::new(ErrorKind::PreconditionFailed, "File exists"));
        }
        Ok(Appender {
            output,
            rows: Vec::new(),
        })
    }
}

struct Appender {
    output: OutputFile,
    rows: Vec<u8>,
}

impl FileAppender for Appender {
    type Data = Row;
    type Output = DataFileBuilder;

    async fn write(&mut self, row: &Row) -> Result<()> {
        self.rows.push(row.0);
        Ok(())
    }

    fn current_row_num(&self) -> usize {
        self.rows.len()
    }

    fn current_written_size(&self) -> usize {
        self.rows.len()
    }

    async fn close(self) -> Result<DataFileBuilder> {
        let mut file = DataFileBuilder::default();
        file.file_path(self.output.location().to_owned())
            .file_format(TestModel.format())
            .record_count(self.current_row_num() as u64)
            .file_size_in_bytes(self.current_written_size() as u64);
        self.output.write(self.rows.into()).await?;
        Ok(file)
    }

    async fn abort(self) -> Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn reusable_builders_keep_files_and_schemas_independent() -> Result<()> {
    let io = FileIO::new_with_memory();
    let reader = TestModel.reader_builder();
    let appender = TestModel.appender_builder();
    for (path, column, rows) in [
        ("memory:///data", "id", vec![Row(2), Row(5)]),
        ("memory:///empty", "count", vec![]),
    ] {
        let context = AppenderBuilderContext::new(io.clone(), path);
        assert_eq!(context.content, DataContentType::Data);
        let mut writer = appender.build(context).await?;
        for row in &rows {
            writer.write(row).await?;
        }
        let file = writer
            .close()
            .await?
            .content(DataContentType::Data)
            .build()
            .unwrap();
        let count = rows.len() as u64;
        let actual = (
            file.file_path(),
            file.record_count(),
            file.file_size_in_bytes(),
        );
        assert_eq!(actual, (path, count, count));

        let mut context = ReaderBuilderContext::new(io.new_input(path)?);
        let defaults = (&context.split, context.case_sensitive, context.batch_size);
        assert_eq!(defaults, (&None, true, None));
        context.engine_projection = Some(column.to_owned());
        let stream = reader.build(context).await?;
        assert_eq!(stream.schema(), column);
        assert_eq!(stream.try_collect::<Vec<_>>().await?, rows);
    }
    Ok(())
}

#[tokio::test]
async fn abort_discards_buffered_rows_without_replacing_an_existing_file() -> Result<()> {
    let io = FileIO::new_with_memory();
    let path = "memory:///existing";
    io.new_output(path)?.write("original".into()).await?;
    let builder = TestModel.appender_builder();
    let mut context = AppenderBuilderContext::new(io.clone(), path);
    assert!(
        matches!(builder.build(context.clone()).await, Err(err) if err.kind() == ErrorKind::PreconditionFailed)
    );

    context.creation_mode = FileCreationMode::Overwrite;
    let mut writer = builder.build(context).await?;
    writer.write(&Row(7)).await?;
    writer.abort().await?;
    assert_eq!(io.new_input(path)?.read().await?, "original");
    Ok(())
}
