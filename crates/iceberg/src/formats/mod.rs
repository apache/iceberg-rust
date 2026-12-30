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

//! Typed readers and appenders for individual Iceberg data and delete files.
//!
//! A [`FormatModel`] pairs a file format with an engine's data and schema types.
//! Its builders can be reused across files. Each call to `build` takes ownership
//! of a [`ReaderBuilderContext`] or [`AppenderBuilderContext`] for one file.
//!
//! ```
//! use iceberg::Result;
//! use iceberg::formats::{FileReader, FileReaderBuilder, FormatModel, ReaderBuilderContext};
//! use iceberg::io::InputFile;
//! use iceberg::spec::SchemaRef;
//!
//! async fn open<M: FormatModel>(
//!     model: &M,
//!     input: InputFile,
//!     projection: SchemaRef,
//! ) -> Result<impl FileReader<Data = M::Data, Schema = M::Schema>> {
//!     let mut context = ReaderBuilderContext::new(input, projection);
//!     context.batch_size = Some(1024);
//!     model.reader_builder().build(context).await
//! }
//! ```

mod model;
mod read;
mod write;

pub use model::FormatModel;
pub use read::{FileReader, FileReaderBuilder, ReaderBuilderContext};
pub use write::{AppenderBuilderContext, FileAppender, FileAppenderBuilder, FileCreationMode};
