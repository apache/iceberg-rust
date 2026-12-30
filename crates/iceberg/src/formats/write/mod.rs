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

use crate::Result;
use crate::encryption::EncryptionManagerRef;
use crate::io::FileIO;
use crate::spec::{DataContentType, DataFileBuilder, SchemaRef};

/// Controls how an appender handles an existing output file.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum FileCreationMode {
    /// Check for an existing file before writing and fail if found.
    ///
    /// This check is separate from file creation. Concurrent writers must use unique paths.
    #[default]
    FailIfExists,
    /// Allow replacing an existing file without checking for it first.
    Overwrite,
}

/// Appends records or batches and returns their metadata on close.
///
/// A physical file appender returns a [`DataFileBuilder`] with the file's
/// statistics and the content type from [`AppenderBuilderContext::content`].
/// The caller can then add partition metadata, equality IDs, and a sort order ID.
pub trait FileAppender: Send {
    /// In-memory record or batch accepted by this appender.
    type Data: Send + Sync + 'static;
    /// Metadata returned by [`close`](Self::close).
    type Output: Send;

    /// Appends a batch or record to the open file.
    fn write<'a>(&'a mut self, data: &'a Self::Data) -> impl Future<Output = Result<()>> + Send;

    /// Number of rows in the current file, or zero if no file is open.
    fn current_row_num(&self) -> u64;

    /// Encoded bytes in the current file, or zero if no file is open.
    ///
    /// For data still being encoded, include an estimate of its encoded size.
    /// Exclude the memory occupied by the input batches.
    fn current_written_size(&self) -> u64;

    /// Finishes writing and returns the metadata for the completed file or files.
    ///
    /// On success, the caller takes responsibility for the returned files.
    /// On failure, attempt the same cleanup as [`Self::abort`] before returning
    /// the error.
    fn close(self) -> impl Future<Output = Result<Self::Output>> + Send;

    /// Abandons the write without finalizing the active file.
    ///
    /// Make a best effort to cancel pending uploads and delete all partial
    /// and completed files owned by this appender, including earlier rolls.
    /// Callers must not rely on cleanup, even when this method succeeds.
    ///
    /// Call this explicitly when abandoning a write, including after a write
    /// error. Dropping the appender cannot await cleanup.
    fn abort(self) -> impl Future<Output = Result<()>> + Send;
}

/// Storage, destination and options for a physical file.
///
/// Cloned contexts share [`Self::properties`] and [`Self::metadata`].
/// Use [`Arc::make_mut`] to override entries for one file.
#[derive(Clone)]
#[non_exhaustive]
pub struct AppenderBuilderContext<S> {
    /// Storage used to create the output file.
    pub file_io: FileIO,
    /// Absolute path of the file to write.
    pub output_path: String,
    /// Iceberg schema defining the file's fields, their IDs, and logical types.
    pub schema: SchemaRef,
    /// Optional in-memory representation of the incoming data.
    /// The writer always takes the output field IDs from [`Self::schema`].
    pub engine_schema: Option<S>,
    /// Iceberg content type to record in the file metadata.
    pub content: DataContentType,
    /// Iceberg and format-specific writer properties.
    /// Appenders must honor `write.metadata.metrics.*` when collecting column statistics.
    pub properties: Arc<HashMap<String, String>>,
    /// Key-value entries for the file header or footer.
    pub metadata: Arc<HashMap<String, String>>,
    /// How to handle an existing file at the output path.
    pub creation_mode: FileCreationMode,
    /// When set, the appender builder must use this manager to generate fresh
    /// key metadata for each physical file and encrypt the file.
    pub encryption_manager: Option<EncryptionManagerRef>,
}

impl<S> AppenderBuilderContext<S> {
    /// Creates a context for writing a new data file with default options.
    pub fn new(file_io: FileIO, output_path: impl Into<String>, schema: SchemaRef) -> Self {
        Self {
            file_io,
            output_path: output_path.into(),
            schema,
            engine_schema: None,
            content: DataContentType::Data,
            properties: Arc::default(),
            metadata: Arc::default(),
            creation_mode: FileCreationMode::default(),
            encryption_manager: None,
        }
    }
}

/// Opens typed file appenders for a format.
pub trait FileAppenderBuilder: Send + Sync + 'static {
    /// In-memory record or batch type.
    type Data: Send + Sync + 'static;
    /// Engine schema for the in-memory data.
    type Schema: Send + Sync + 'static;
    /// File appender returned by this builder.
    type Appender: FileAppender<Data = Self::Data, Output = DataFileBuilder> + 'static;

    /// Creates an appender for the supplied path and file options.
    ///
    /// Implementations must honor [`AppenderBuilderContext::creation_mode`]
    /// before writing to the destination.
    fn build(
        &self,
        context: AppenderBuilderContext<Self::Schema>,
    ) -> impl Future<Output = Result<Self::Appender>> + Send;
}
