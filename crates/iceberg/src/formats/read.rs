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
use std::ops::Range;
use std::sync::Arc;

use futures::Stream;

use crate::Result;
use crate::encryption::SensitiveBytes;
use crate::expr::BoundPredicate;
use crate::io::InputFile;
use crate::spec::{Datum, NameMapping, SchemaRef};

/// Stream of records or batches decoded from one file.
pub trait FileReader: Stream<Item = Result<Self::Data>> + Send + 'static {
    /// In-memory record or batch yielded by the stream.
    type Data: Send + 'static;
    /// Engine schema of the decoded data.
    type Schema: Send + Sync + 'static;

    /// Returns the output schema before any records are read, including for empty files.
    fn schema(&self) -> &Self::Schema;
}

/// Input file and options for one read.
#[non_exhaustive]
pub struct ReaderBuilderContext<S> {
    /// File to read.
    pub input_file: InputFile,
    /// Size of the entire input file in bytes, when known.
    pub file_size_in_bytes: Option<u64>,
    /// Half-open byte range to read, or `None` for the entire file.
    ///
    /// Each format determines which rows belong to a given range. When adjacent
    /// ranges partition the file, each row must belong to exactly one range
    /// before filtering. An empty range selects no rows.
    pub split: Option<Range<u64>>,
    /// Iceberg schema defining the requested fields, their IDs, and logical types.
    pub projected_schema: SchemaRef,
    /// Optional in-memory representation of [`Self::projected_schema`].
    /// It may change how values are represented but must preserve field selection and IDs.
    pub engine_projection: Option<S>,
    /// Best-effort pushdown predicate bound to the logical scan schema.
    ///
    /// Resolve references by field ID because the binding schema may differ
    /// from both [`Self::projected_schema`] and the physical file schema.
    /// For missing fields, use the same values as projection, including
    /// constants and initial defaults.
    ///
    /// Readers may return extra rows but must never discard matching rows.
    /// Callers apply residual predicates for exact filtering.
    pub filter: Option<BoundPredicate>,
    /// Format-specific reader properties.
    pub properties: Arc<HashMap<String, String>>,
    /// Target number of records per batch.
    pub batch_size: Option<usize>,
    /// Metadata-derived constants keyed by Iceberg field ID.
    ///
    /// A present entry with `None` means an explicit null. An absent entry
    /// means no constant was supplied.
    ///
    /// A file column with a matching embedded field ID takes precedence.
    /// For files without field IDs, use the identity partition value, including
    /// an explicit null, before consulting [`Self::name_mapping`]. If neither
    /// supplies a value, use the field's `initial-default` or null.
    /// The scan resolves row lineage columns separately.
    pub id_to_constant: HashMap<i32, Option<Datum>>,
    /// Field ID mapping for files without embedded IDs.
    pub name_mapping: Option<Arc<NameMapping>>,
    /// Encoded [`StandardKeyMetadata`](crate::encryption::StandardKeyMetadata) for decryption.
    pub key_metadata: Option<SensitiveBytes>,
}

impl<S> ReaderBuilderContext<S> {
    /// Creates a context for reading the requested Iceberg projection from the entire file.
    pub fn new(input_file: InputFile, projected_schema: SchemaRef) -> Self {
        Self {
            input_file,
            file_size_in_bytes: None,
            split: None,
            projected_schema,
            engine_projection: None,
            filter: None,
            properties: Arc::default(),
            batch_size: None,
            id_to_constant: HashMap::new(),
            name_mapping: None,
            key_metadata: None,
        }
    }
}

/// Opens a typed reader for one input file.
pub trait FileReaderBuilder: Send + Sync + 'static {
    /// In-memory record or batch type.
    type Data: Send + 'static;
    /// Engine schema for the in-memory data.
    type Schema: Send + Sync + 'static;
    /// Stream returned by this builder.
    type Reader: FileReader<Data = Self::Data, Schema = Self::Schema>;

    /// Opens the input file using the supplied options.
    ///
    /// Readers decode both data and delete files. The scan applies deletes.
    /// When projected, `_pos` must preserve zero-based positions in the original
    /// file across splits and pruning. Report unsupported projections as
    /// [`crate::ErrorKind::FeatureUnsupported`].
    ///
    /// For position deletes, the scan projects `file_path` (string) and `pos`
    /// (long) with their reserved Iceberg field IDs. For equality deletes, the
    /// scan selects the fields in `equality_ids`, preserving their parent structs.
    /// Readers must project and evolve these fields by ID. Arrow readers carry
    /// IDs in `PARQUET:field_id` metadata for every file format.
    fn build(
        &self,
        context: ReaderBuilderContext<Self::Schema>,
    ) -> impl Future<Output = Result<Self::Reader>> + Send;
}
