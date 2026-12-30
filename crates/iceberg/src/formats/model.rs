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

use std::fmt::Debug;

use super::{FileAppenderBuilder, FileReaderBuilder};
use crate::spec::DataFileFormat;

/// Bridges a physical [`DataFileFormat`] and its in-memory data and schema types.
pub trait FormatModel: Debug + Send + Sync + 'static {
    /// In-memory record or batch type.
    type Data: Send + Sync + 'static;
    /// Engine schema for the in-memory data.
    type Schema: Send + Sync + 'static;
    /// Builder for reading this model's data.
    type ReaderBuilder: FileReaderBuilder<Data = Self::Data, Schema = Self::Schema>;
    /// Builder for this model's file appenders.
    type AppenderBuilder: FileAppenderBuilder<Data = Self::Data, Schema = Self::Schema>;

    /// Physical file format read and written by this model.
    fn format(&self) -> DataFileFormat;

    /// Returns a reusable builder for this model's readers.
    fn reader_builder(&self) -> Self::ReaderBuilder;

    /// Returns a reusable builder for this model's file appenders.
    fn appender_builder(&self) -> Self::AppenderBuilder;
}
