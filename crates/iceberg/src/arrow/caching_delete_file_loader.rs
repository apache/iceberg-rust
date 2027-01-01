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

use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Int64Array, StringArray, StructArray};
use bytes::Bytes;
use fnv::FnvHashSet;
use futures::{StreamExt, TryStreamExt};
use tokio::sync::oneshot::{Receiver, channel};

use super::delete_filter::{
    DeleteFilter, EqDelLoadAction, EqDelLoadGuard, PosDelLoadAction, PosDelLoadGuard,
};
use crate::arrow::arrow_primitive_to_literal;
use crate::arrow::delete_file_loader::{
    BasicDeleteFileLoader, equality_delete_schema, evolve_equality_delete_stream,
    validate_equality_ids,
};
use crate::arrow::scan_metrics::ScanMetrics;
use crate::delete_vector::DeleteVector;
use crate::encryption::{EncryptedInputFile, StandardKeyMetadata};
use crate::error::invalid_data;
use crate::io::FileIO;
use crate::runtime::Runtime;
use crate::scan::{ArrowRecordBatchStream, FileScanTaskDeleteFile};
use crate::spec::{
    DataContentType, DataFileFormat, Datum, ListType, MapType, NestedField, NestedFieldRef,
    PartnerAccessor, PrimitiveType, Schema, SchemaRef, SchemaWithPartnerVisitor, StructType, Type,
    VariantType, visit_schema_with_partner,
};
use crate::{Error, ErrorKind, Result};

/// A single composite equality-delete key: one entry per column, in the
/// column order of [`EqDeleteSet::fields`]. `None` encodes a SQL null.
#[derive(Eq, PartialEq, Debug, Clone)]
pub(crate) struct EqDeleteKey(pub(crate) Vec<Option<Datum>>);

/// Hashes only the literals. Every key of a set has the column types of [`EqDeleteSet::fields`],
/// so hashing each value's type adds work and no information. Equality still compares whole
/// `Datum`s, so equal keys hash alike.
impl Hash for EqDeleteKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        for value in &self.0 {
            value.as_ref().map(Datum::literal).hash(state);
        }
    }
}

/// The keys of an [`EqDeleteSet`]. Every data row is hashed once, so the hasher is on the hot
/// path of a scan with equality deletes.
pub(crate) type EqDeleteKeySet = FnvHashSet<EqDeleteKey>;

/// The parsed contents of equality-delete files sharing one column layout.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct EqDeleteSet {
    pub(crate) keys: EqDeleteKeySet,
    pub(crate) fields: Vec<(String, i32, Type)>,
}

impl EqDeleteSet {
    fn new(fields: Vec<(String, i32, Type)>) -> Self {
        Self {
            keys: EqDeleteKeySet::default(),
            fields,
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }

    /// Returns the set with its key columns typed as in `schema`. A reader keeps a loaded set
    /// across tasks, and a later task's schema may have promoted a key column.
    pub(crate) fn convert_to_schema(self: &Arc<Self>, schema: &Schema) -> Result<Arc<Self>> {
        let fields = self
            .fields
            .iter()
            .map(|(name, id, _)| {
                let field = schema.field_by_id(*id).ok_or_else(|| {
                    invalid_data!("Equality delete field id {id} is not in the scan schema")
                })?;
                Ok((name.clone(), *id, field.field_type.as_ref().clone()))
            })
            .collect::<Result<Vec<_>>>()?;
        if fields == self.fields {
            return Ok(Arc::clone(self));
        }

        let keys = self
            .keys
            .iter()
            .map(|key| {
                let values = key
                    .0
                    .iter()
                    .zip(&fields)
                    .map(|(value, (_, _, ty))| value.clone().map(|datum| datum.to(ty)).transpose())
                    .collect::<Result<_>>()?;
                Ok(EqDeleteKey(values))
            })
            .collect::<Result<_>>()?;
        Ok(Arc::new(Self { keys, fields }))
    }

    /// Check if the layout of `other` matches `self`'s layout by Id and Type.
    pub(crate) fn layout_matches(&self, other: &EqDeleteSet) -> bool {
        self.fields.len() == other.fields.len()
            && self
                .fields
                .iter()
                .zip(other.fields.iter())
                .all(|((_, id, ty), (_, other_id, other_ty))| id == other_id && ty == other_ty)
    }

    /// Merges `other`'s keys into this set if the layouts match, errors if
    /// they do not match.
    pub(crate) fn union(&mut self, other: &EqDeleteSet) -> Result<()> {
        if !self.layout_matches(other) {
            return Err(Error::new(
                ErrorKind::Unexpected,
                format!(
                    "Cannot union equality-delete sets with different layouts: \
                     {:?} vs {:?}",
                    self.fields, other.fields
                ),
            ));
        }
        self.keys.extend(other.keys.iter().cloned());
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub(crate) struct CachingDeleteFileLoader {
    basic_delete_file_loader: BasicDeleteFileLoader,
    concurrency_limit_data_files: usize,
    /// Shared filter state to allow caching loaded deletes across multiple
    /// calls to `load_deletes` (e.g., across multiple file scan tasks).
    delete_filter: DeleteFilter,
    runtime: Runtime,
}

// Intermediate context during processing of a delete file task.
enum DeleteFileContext {
    ExistingEqDel,
    ExistingPosDel,
    PosDels {
        guard: PosDelLoadGuard,
        stream: ArrowRecordBatchStream,
    },
    FreshEqDel {
        guard: EqDelLoadGuard,
        batch_stream: ArrowRecordBatchStream,
        equality_ids: HashSet<i32>,
        /// The table schema pruned to the equality fields; the batches are read as this schema.
        delete_schema: Arc<Schema>,
    },
    // A V3 deletion vector: the raw deletion-vector-v1 blob bytes, the data file whose rows it
    // deletes, and the manifest's expected cardinality. The blob is decoded and validated in the
    // parse phase.
    DelVec {
        data_file_path: String,
        blob: Bytes,
        record_count: u64,
        dv_path: String,
    },
}

// Final result of the processing of a delete file task before
// results are fully merged into the DeleteFileManager's state
enum ParsedDeleteFileContext {
    DelVecs {
        guard: PosDelLoadGuard,
        results: HashMap<String, DeleteVector>,
    },
    // A single deletion vector decoded from a Puffin blob, keyed by the data file it applies to.
    DelVec {
        data_file_path: String,
        delete_vector: DeleteVector,
    },
    EqDel,
    ExistingPosDel,
}

#[allow(unused_variables)]
impl CachingDeleteFileLoader {
    pub(crate) fn new(
        file_io: FileIO,
        concurrency_limit_data_files: usize,
        runtime: Runtime,
    ) -> Self {
        let scan_metrics = ScanMetrics::new();
        CachingDeleteFileLoader {
            basic_delete_file_loader: BasicDeleteFileLoader::new(file_io, scan_metrics),
            concurrency_limit_data_files,
            delete_filter: DeleteFilter::new(),
            runtime,
        }
    }

    pub(crate) fn with_scan_metrics(mut self, scan_metrics: ScanMetrics) -> Self {
        self.basic_delete_file_loader = BasicDeleteFileLoader::new(
            self.basic_delete_file_loader.file_io().clone(),
            scan_metrics,
        );
        self
    }

    /// Initiates loading of all deletes for all the specified tasks
    ///
    /// Returned future completes once all positional deletes, delete vectors, and equality
    /// deletes for the task have loaded.
    ///
    ///  * Create a single stream of all delete file tasks irrespective of type,
    ///    so that we can respect the combined concurrency limit
    ///  * We then process each in two phases: load and parse.
    ///  * for positional deletes the load phase instantiates an ArrowRecordBatchStream to
    ///    stream the file contents out
    ///  * for eq deletes, we first check if the EQ delete is already loaded or being loaded by
    ///    another concurrently processing data file scan task. If already loaded, we skip it;
    ///    if another task is loading it, we wait for that attempt (receiving its error on failure
    ///    or retrying if it was cancelled). Otherwise we claim the load with an `EqDelLoadGuard`,
    ///    parse the equality-delete set, persist it into the delete filter, and notify waiters.
    ///  * For a V3 deletion vector, the load phase reads the blob's byte range directly from its
    ///    Puffin file (decrypting first if the entry carries key metadata), and the parse phase
    ///    decodes it into a single `DeleteVector`.
    ///  * The parse phase parses each record batch stream according to its associated data type.
    ///    The result of this is a map of data file paths to delete vectors for the positional
    ///    delete tasks, or a single (data file path, delete vector) pair for a deletion vector
    ///    task. For equality delete file tasks, this results in an equality-delete set persisted
    ///    through its load guard.
    ///  * The results of all of these futures are awaited on in parallel with the specified
    ///    level of concurrency and collected into a vec. We then combine all the delete
    ///    vector maps that resulted from any positional delete or delete vector files into a
    ///    single map and persist it in the state.
    ///
    ///
    ///  Conceptually, the data flow is like this:
    /// ```none
    ///                                          FileScanTaskDeleteFile
    ///                                                     |
    ///                                        Deduplicate / Wait on Deletes
    ///                                                     |
    ///                                                     |
    ///                                       [load recordbatch stream / puffin]
    ///                                             DeleteFileContext
    ///                                                     |
    ///                                                     |
    ///                       +-----------------------------+--------------------------+
    ///                     Pos Del                       Del Vec                    EQ Del
    ///                       |                             |                          |
    ///              [parse pos del stream]         [parse del vec puffin]       [parse eq del]
    ///          HashMap<String, RoaringTreeMap>        DeleteVector             (EqDeleteSet, Guard)
    ///                       |                             |                          |
    ///                       |                             |                 [persist to state]
    ///                       |                             |                          ()
    ///                       |                             |                          |
    ///                       +-----------------------------+--------------------------+
    ///                                                     |
    ///                                             [buffer unordered]
    ///                                                     |
    ///                                            [combine del vectors]
    ///                                        HashMap<String, RoaringTreeMap>
    ///                                                     |
    ///                                        [persist del vectors to state]
    ///                                                    ()
    ///                                                    |
    ///                                                    |
    ///                                                 [join!]
    /// ```
    pub(crate) fn load_deletes(
        &self,
        delete_file_entries: &[FileScanTaskDeleteFile],
        schema: SchemaRef,
    ) -> Receiver<Result<DeleteFilter>> {
        let (tx, rx) = channel();

        let stream_items = delete_file_entries
            .iter()
            .map(|t| {
                (
                    t.clone(),
                    self.basic_delete_file_loader.clone(),
                    self.delete_filter.clone(),
                    schema.clone(),
                )
            })
            .collect::<Vec<_>>();
        let task_stream = futures::stream::iter(stream_items);

        let del_filter = self.delete_filter.clone();
        let concurrency_limit_data_files = self.concurrency_limit_data_files;
        let basic_delete_file_loader = self.basic_delete_file_loader.clone();
        self.runtime.io().spawn(async move {
            let result = async move {
                let mut del_filter = del_filter;
                let basic_delete_file_loader = basic_delete_file_loader.clone();

                let mut results_stream = task_stream
                    .map(move |(task, file_io, del_filter, schema)| {
                        let basic_delete_file_loader = basic_delete_file_loader.clone();
                        async move {
                            Self::load_file_for_task(
                                &task,
                                basic_delete_file_loader.clone(),
                                del_filter,
                                schema,
                            )
                            .await
                        }
                    })
                    .map(move |ctx| {
                        Ok(async { Self::parse_file_content_for_task(ctx.await?).await })
                    })
                    .try_buffer_unordered(concurrency_limit_data_files);

                while let Some(item) = results_stream.next().await {
                    match item? {
                        ParsedDeleteFileContext::DelVecs { guard, results } => {
                            for (data_file_path, delete_vector) in results.into_iter() {
                                del_filter.upsert_delete_vector(data_file_path, delete_vector);
                            }
                            // Mark the positional delete file as fully loaded so waiters can proceed
                            guard.finish();
                        }
                        ParsedDeleteFileContext::DelVec {
                            data_file_path,
                            delete_vector,
                        } => {
                            del_filter.upsert_delete_vector(data_file_path, delete_vector);
                        }
                        ParsedDeleteFileContext::EqDel
                        | ParsedDeleteFileContext::ExistingPosDel => {}
                    }
                }

                Ok(del_filter)
            }
            .await;

            let _ = tx.send(result);
        });

        rx
    }

    async fn load_file_for_task(
        task: &FileScanTaskDeleteFile,
        basic_delete_file_loader: BasicDeleteFileLoader,
        del_filter: DeleteFilter,
        schema: SchemaRef,
    ) -> Result<DeleteFileContext> {
        match task.file_type() {
            DataContentType::PositionDeletes => {
                // A V3 deletion vector arrives as a PositionDeletes entry whose deletes live in
                // a Puffin blob, not in a positional-delete parquet file.
                if task.file_format() == DataFileFormat::Puffin {
                    return Self::load_deletion_vector(task, basic_delete_file_loader).await;
                }

                loop {
                    match del_filter.try_start_pos_del_load(task.file_path()) {
                        PosDelLoadAction::AlreadyLoaded => {
                            return Ok(DeleteFileContext::ExistingPosDel);
                        }
                        PosDelLoadAction::WaitFor(wait) => {
                            // Positional deletes are accessed synchronously by ArrowReader.
                            // We must wait here to ensure the data is ready before returning,
                            // otherwise ArrowReader might get an empty/partial result.
                            // A failed load returns its error here. A load dropped without
                            // one (cancelled) ends the wait too, so check again.
                            wait.wait().await?;
                        }
                        PosDelLoadAction::Load(guard) => {
                            let stream = match basic_delete_file_loader
                                .parquet_to_batch_stream(
                                    task.file_path(),
                                    task.file_size_in_bytes(),
                                    task.key_metadata(),
                                )
                                .await
                            {
                                Ok(stream) => stream,
                                Err(err) => {
                                    guard.fail(&err);
                                    return Err(err);
                                }
                            };
                            return Ok(DeleteFileContext::PosDels { guard, stream });
                        }
                    }
                }
            }

            DataContentType::EqualityDeletes => {
                let equality_ids_vec = task
                    .equality_ids()
                    .ok_or_else(|| {
                        Error::new(
                            ErrorKind::DataInvalid,
                            format!(
                                "Equality delete file '{}' is missing equality_ids",
                                task.file_path()
                            ),
                        )
                    })?
                    .to_vec();
                validate_equality_ids(&schema, &equality_ids_vec)?;
                // Per the Iceberg spec, evolve schema for equality deletes but only for the
                // columns holding the equality_ids, not all table columns.
                let delete_schema = equality_delete_schema(&schema, &equality_ids_vec)?;

                loop {
                    match del_filter.try_start_eq_del_load(task.file_path()) {
                        EqDelLoadAction::AlreadyLoaded => {
                            return Ok(DeleteFileContext::ExistingEqDel);
                        }
                        EqDelLoadAction::WaitFor(wait) => {
                            wait.wait().await?;
                        }
                        EqDelLoadAction::Load(guard) => {
                            let evolved_stream = match basic_delete_file_loader
                                .parquet_to_batch_stream(
                                    task.file_path(),
                                    task.file_size_in_bytes(),
                                    task.key_metadata(),
                                )
                                .await
                                .and_then(|stream| {
                                    evolve_equality_delete_stream(stream, delete_schema.clone())
                                }) {
                                Ok(stream) => stream,
                                Err(err) => {
                                    guard.fail(&err);
                                    return Err(err);
                                }
                            };

                            return Ok(DeleteFileContext::FreshEqDel {
                                guard,
                                batch_stream: evolved_stream,
                                delete_schema,
                                equality_ids: HashSet::from_iter(equality_ids_vec),
                            });
                        }
                    }
                }
            }

            DataContentType::Data => Err(Error::new(
                ErrorKind::Unexpected,
                "tasks with files of type Data not expected here",
            )),
        }
    }

    /// Extracts a deletion-vector task's metadata as the values needed by the read:
    /// `(start, len, referenced data file path, expected cardinality)`.
    ///
    /// Both builder construction and deserialization validate the task's required fields.
    /// The fallible extraction here converts the optional fields into values for the
    /// byte-range read, preserving `DataInvalid` errors instead of unwrapping them.
    fn validate_deletion_vector_task(
        task: &FileScanTaskDeleteFile,
    ) -> Result<(u64, u64, String, u64)> {
        let content_offset = task.content_offset().ok_or_else(|| {
            invalid_data!(
                "deletion vector {} is missing content_offset",
                task.file_path()
            )
        })?;
        let content_size = task.content_size_in_bytes().ok_or_else(|| {
            invalid_data!(
                "deletion vector {} is missing content_size_in_bytes",
                task.file_path()
            )
        })?;
        let data_file_path = task
            .referenced_data_file()
            .map(ToOwned::to_owned)
            .ok_or_else(|| {
                invalid_data!(
                    "deletion vector {} is missing referenced_data_file",
                    task.file_path()
                )
            })?;
        let record_count = task.record_count().ok_or_else(|| {
            invalid_data!(
                "deletion vector {} is missing record_count",
                task.file_path()
            )
        })?;

        // content_offset / content_size_in_bytes are u64 on the task, and the
        // manifest -> task conversion already rejected a negative, so there is
        // nothing left to convert or re-check here.
        Ok((content_offset, content_size, data_file_path, record_count))
    }

    /// Validates a decoded deletion vector's cardinality against the manifest entry's
    /// `record_count`, mirroring Iceberg-Java's `BitmapPositionDeleteIndex.deserializeBitmap`.
    fn validate_deletion_vector_cardinality(
        delete_vector: &DeleteVector,
        expected: u64,
        dv_path: &str,
    ) -> Result<()> {
        let actual = delete_vector.len();
        if actual != expected {
            return Err(invalid_data!(
                "deletion vector {dv_path} decoded to {actual} positions, expected {expected} from record_count"
            ));
        }
        Ok(())
    }

    /// Reads a V3 deletion vector blob directly from its Puffin file.
    ///
    /// The spec requires a delete manifest entry's `content_offset` / `content_size_in_bytes` to
    /// match the blob's offset and length in the Puffin footer, so the blob is read by range
    /// without parsing the footer. It is decoded into a [`DeleteVector`] in the parse phase.
    ///
    /// Decrypts the range read when `task.key_metadata` is set, the same way `ManifestReader`
    /// decrypts a manifest file (`spec/manifest/reader.rs`): the coordinate space of
    /// `content_offset` / `content_size_in_bytes` is the plaintext file, which is what
    /// `EncryptedInputFile` reads over.
    async fn load_deletion_vector(
        task: &FileScanTaskDeleteFile,
        basic_delete_file_loader: BasicDeleteFileLoader,
    ) -> Result<DeleteFileContext> {
        let (start, len, data_file_path, record_count) = Self::validate_deletion_vector_task(task)?;

        let input_file = basic_delete_file_loader
            .file_io()
            .new_input(task.file_path())?;
        let blob = match task.key_metadata() {
            Some(key_metadata) => {
                let key_metadata = StandardKeyMetadata::decode(key_metadata)?;
                EncryptedInputFile::new(input_file, key_metadata)
                    .reader()
                    .await?
                    .read(start..start + len)
                    .await?
            }
            None => input_file.reader().await?.read(start..start + len).await?,
        };

        Ok(DeleteFileContext::DelVec {
            data_file_path,
            blob,
            record_count,
            dv_path: task.file_path().to_string(),
        })
    }

    async fn parse_file_content_for_task(
        ctx: DeleteFileContext,
    ) -> Result<ParsedDeleteFileContext> {
        match ctx {
            DeleteFileContext::ExistingEqDel => Ok(ParsedDeleteFileContext::EqDel),
            DeleteFileContext::ExistingPosDel => Ok(ParsedDeleteFileContext::ExistingPosDel),
            DeleteFileContext::PosDels { guard, stream } => {
                match Self::parse_positional_deletes_record_batch_stream(stream).await {
                    Ok(del_vecs) => Ok(ParsedDeleteFileContext::DelVecs {
                        guard,
                        results: del_vecs,
                    }),
                    Err(err) => {
                        guard.fail(&err);
                        Err(err)
                    }
                }
            }
            DeleteFileContext::DelVec {
                data_file_path,
                blob,
                record_count,
                dv_path,
            } => {
                let delete_vector = DeleteVector::deserialize(&blob)?;
                Self::validate_deletion_vector_cardinality(&delete_vector, record_count, &dv_path)?;

                Ok(ParsedDeleteFileContext::DelVec {
                    data_file_path,
                    delete_vector,
                })
            }
            DeleteFileContext::FreshEqDel {
                guard,
                batch_stream,
                equality_ids,
                delete_schema,
            } => match Self::parse_equality_deletes_record_batch_stream(
                batch_stream,
                equality_ids,
                &delete_schema,
            )
            .await
            {
                Ok(eq_delete_set) => {
                    guard.finish(Arc::new(eq_delete_set));
                    Ok(ParsedDeleteFileContext::EqDel)
                }
                Err(err) => {
                    guard.fail(&err);
                    Err(err)
                }
            },
        }
    }

    /// Parses a record batch stream coming from positional delete files
    ///
    /// Returns a map of data file path to a delete vector
    async fn parse_positional_deletes_record_batch_stream(
        mut stream: ArrowRecordBatchStream,
    ) -> Result<HashMap<String, DeleteVector>> {
        let mut result: HashMap<String, DeleteVector> = HashMap::default();
        let mut run_positions: Vec<u64> = Vec::new();

        while let Some(batch) = stream.next().await {
            // run_positions is reused across batches, so the end-of-batch flush
            // below must drain it before the next batch opens a new run.
            debug_assert!(run_positions.is_empty());

            let batch = batch?;
            let columns = batch.columns();

            let Some(file_paths) = columns[0].as_any().downcast_ref::<StringArray>() else {
                return Err(invalid_data!(
                    "Could not downcast file paths array to StringArray"
                ));
            };
            let Some(positions) = columns[1].as_any().downcast_ref::<Int64Array>() else {
                return Err(invalid_data!(
                    "Could not downcast positions array to Int64Array"
                ));
            };

            // Within a batch, positional deletes are sorted by (file_path, pos),
            // so the rows for one data file form a contiguous run. Buffer each
            // run and merge it with a single map lookup, allocating and hashing
            // the key once per run instead of once per row. Grouping is per
            // batch, not across the whole stream: a run never spans batch
            // boundaries, so a path that also appears in another batch merges
            // into its existing delete vector (order does not affect the result).
            let mut run_path: Option<&str> = None;

            for (file_path, pos) in file_paths.iter().zip(positions.iter()) {
                let (Some(file_path), Some(pos)) = (file_path, pos) else {
                    return Err(invalid_data!("null values in delete file"));
                };
                if pos < 0 {
                    return Err(invalid_data!(
                        "negative position in delete file {file_path}: {pos}"
                    ));
                }

                if run_path != Some(file_path) {
                    if let Some(prev_path) = run_path {
                        Self::merge_delete_positions(&mut result, prev_path, &run_positions);
                        run_positions.clear();
                    }

                    run_path = Some(file_path);
                }

                run_positions.push(pos as u64);
            }

            if let Some(prev_path) = run_path {
                Self::merge_delete_positions(&mut result, prev_path, &run_positions);
                run_positions.clear();
            }
        }

        Ok(result)
    }

    /// Marks every position in `positions` as deleted for `file_path`, merging
    /// into any delete vector already recorded for that file.
    fn merge_delete_positions(
        result: &mut HashMap<String, DeleteVector>,
        file_path: &str,
        positions: &[u64],
    ) {
        // Callers only flush a run after pushing at least one position onto it.
        debug_assert!(!positions.is_empty());

        let delete_vector = result.entry(file_path.to_string()).or_default();
        // In spec-compliant files rows are sorted by (file_path, pos), so a run is
        // usually ascending with no value already recorded, which `insert_positions`
        // bulk-appends in one pass. Its precondition is stricter than the spec,
        // though: it rejects duplicate positions (sorted means non-decreasing, so
        // ties are compliant) as well as out-of-order rows and runs that overlap
        // positions from an earlier batch. Fall back to per-position inserts in
        // those cases; `insert` is idempotent, so re-inserting any prefix the failed
        // append already added is harmless.
        if let Err(err) = delete_vector.insert_positions(positions) {
            tracing::debug!(
                file_path,
                run_len = positions.len(),
                error = %err,
                "positional delete run fell back to per-position insert"
            );
            for &pos in positions {
                delete_vector.insert(pos);
            }
        }
    }

    /// Builds the key set of an equality delete file.
    ///
    /// `delete_schema` gives the Iceberg types of the equality columns. It is the table schema
    /// pruned to the equality fields, as in Java's `DeleteFilter`: the delete file's Arrow
    /// schema cannot tell a uuid column written as plain `FIXED_LEN_BYTE_ARRAY(16)` from a
    /// `fixed(16)` one.
    async fn parse_equality_deletes_record_batch_stream(
        mut stream: ArrowRecordBatchStream,
        equality_ids: HashSet<i32>,
        delete_schema: &Schema,
    ) -> Result<EqDeleteSet> {
        let mut eq_delete_set: Option<EqDeleteSet> = None;
        let accessor = EqDelRecordBatchPartnerAccessor;

        while let Some(record_batch) = stream.next().await {
            let record_batch = record_batch?;

            if record_batch.num_columns() == 0 {
                return Ok(EqDeleteSet::new(Vec::new()));
            }

            let root_array: ArrayRef =
                push_struct_nulls_down(&(Arc::new(StructArray::from(record_batch)) as ArrayRef))?;

            let mut processor = EqDelColumnProcessor::new(&equality_ids, delete_schema);
            visit_schema_with_partner(delete_schema, &root_array, &mut processor, &accessor)?;

            let mut datum_columns = processor.finish()?;
            if datum_columns.is_empty() {
                continue;
            }

            let eq_delete_set = eq_delete_set.get_or_insert_with(|| {
                let fields = datum_columns
                    .iter()
                    .map(|(_, name, id, field_type)| (name.clone(), *id, field_type.clone()))
                    .collect();
                EqDeleteSet::new(fields)
            });

            // Each delete record is one composite key tuple over all equality columns, in
            // `fields` order. A null cell is a first-class tuple element (`None`): per the
            // Iceberg spec a null data value equals only a null delete value.
            #[allow(clippy::len_zero)]
            while datum_columns[0].0.len() > 0 {
                let mut key = Vec::with_capacity(datum_columns.len());
                for (column, _, _, _) in datum_columns.iter_mut() {
                    match column.next() {
                        Some(item) => key.push(item?),
                        None => key.push(None),
                    }
                }
                eq_delete_set.keys.insert(EqDeleteKey(key));
            }
        }

        Ok(eq_delete_set.unwrap_or_else(|| EqDeleteSet::new(Vec::new())))
    }
}

/// Copies the nulls of every struct in `array` down to its fields, so a field under a null struct
/// reads as null. The children of a struct array keep whatever was stored under a null parent: a
/// required `s.g` under a null `s` comes back as 0, not null.
fn push_struct_nulls_down(array: &ArrayRef) -> Result<ArrayRef> {
    let Some(struct_array) = array.as_any().downcast_ref::<StructArray>() else {
        return Ok(array.clone());
    };
    let nulls = struct_array.nulls();
    let columns = struct_array
        .columns()
        .iter()
        .map(|column| {
            let column = match nulls {
                None => column.clone(),
                Some(_) => arrow_array::make_array(
                    column
                        .to_data()
                        .into_builder()
                        .nulls(arrow_buffer::NullBuffer::union(nulls, column.nulls()))
                        .build()?,
                ),
            };
            push_struct_nulls_down(&column)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(StructArray::try_new(
        struct_array.fields().clone(),
        columns,
        nulls.cloned(),
    )?) as ArrayRef)
}

struct EqDelColumnProcessor<'a> {
    equality_ids: &'a HashSet<i32>,
    schema: &'a Schema,
    collected_columns: Vec<(ArrayRef, String, i32, Type)>,
}

impl<'a> EqDelColumnProcessor<'a> {
    fn new(equality_ids: &'a HashSet<i32>, schema: &'a Schema) -> Self {
        Self {
            equality_ids,
            schema,
            collected_columns: Vec::with_capacity(equality_ids.len()),
        }
    }

    #[allow(clippy::type_complexity)]
    fn finish(
        self,
    ) -> Result<
        Vec<(
            Box<dyn ExactSizeIterator<Item = Result<Option<Datum>>>>,
            String,
            i32,
            Type,
        )>,
    > {
        self.collected_columns
            .into_iter()
            .map(|(array, field_name, field_id, field_type)| {
                let primitive_type = field_type
                    .as_primitive_type()
                    .ok_or_else(|| {
                        Error::new(ErrorKind::Unexpected, "field is not a primitive type")
                    })?
                    .clone();

                let lit_vec = arrow_primitive_to_literal(&array, &field_type)?;
                let datum_iterator: Box<dyn ExactSizeIterator<Item = Result<Option<Datum>>>> =
                    Box::new(lit_vec.into_iter().map(move |c| {
                        c.map(|literal| {
                            literal
                                .as_primitive_literal()
                                .map(|primitive_literal| {
                                    Datum::new(primitive_type.clone(), primitive_literal)
                                })
                                .ok_or(Error::new(
                                    ErrorKind::Unexpected,
                                    "failed to convert to primitive literal",
                                ))
                        })
                        .transpose()
                    }));

                Ok((datum_iterator, field_name, field_id, field_type))
            })
            .collect::<Result<Vec<_>>>()
    }
}

impl SchemaWithPartnerVisitor<ArrayRef> for EqDelColumnProcessor<'_> {
    type T = ();

    fn schema(&mut self, _schema: &Schema, _partner: &ArrayRef, _value: ()) -> Result<()> {
        Ok(())
    }

    fn field(&mut self, field: &NestedFieldRef, partner: &ArrayRef, _value: ()) -> Result<()> {
        if self.equality_ids.contains(&field.id) && field.field_type.as_primitive_type().is_some() {
            // Use the full name so a nested field (`s.f`) binds to itself, not to a top-level
            // column with the same leaf name.
            let name = self.schema.name_by_field_id(field.id).ok_or_else(|| {
                Error::new(
                    ErrorKind::Unexpected,
                    format!("equality delete field {} not found in schema", field.id),
                )
            })?;
            self.collected_columns.push((
                partner.clone(),
                name.to_string(),
                field.id,
                field.field_type.as_ref().clone(),
            ));
        }
        Ok(())
    }

    fn r#struct(
        &mut self,
        _struct: &StructType,
        _partner: &ArrayRef,
        _results: Vec<()>,
    ) -> Result<()> {
        Ok(())
    }

    fn list(&mut self, _list: &ListType, _partner: &ArrayRef, _value: ()) -> Result<()> {
        Ok(())
    }

    fn map(
        &mut self,
        _map: &MapType,
        _partner: &ArrayRef,
        _key_value: (),
        _value: (),
    ) -> Result<()> {
        Ok(())
    }

    fn primitive(&mut self, _primitive: &PrimitiveType, _partner: &ArrayRef) -> Result<()> {
        Ok(())
    }

    fn variant(&mut self, _v: &VariantType, _partner: &ArrayRef) -> Result<()> {
        Ok(())
    }
}

struct EqDelRecordBatchPartnerAccessor;

impl PartnerAccessor<ArrayRef> for EqDelRecordBatchPartnerAccessor {
    fn struct_partner<'a>(&self, schema_partner: &'a ArrayRef) -> Result<&'a ArrayRef> {
        Ok(schema_partner)
    }

    fn field_partner<'a>(
        &self,
        struct_partner: &'a ArrayRef,
        field: &NestedField,
    ) -> Result<&'a ArrayRef> {
        let Some(struct_array) = struct_partner.as_any().downcast_ref::<StructArray>() else {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "Expected struct array for field extraction",
            ));
        };

        // Find the field by name within the struct
        for (i, field_def) in struct_array.fields().iter().enumerate() {
            if field_def.name() == &field.name {
                return Ok(struct_array.column(i));
            }
        }

        Err(Error::new(
            ErrorKind::Unexpected,
            format!("Field {} not found in parent struct", field.name),
        ))
    }

    fn list_element_partner<'a>(&self, _list_partner: &'a ArrayRef) -> Result<&'a ArrayRef> {
        Err(Error::new(
            ErrorKind::FeatureUnsupported,
            "List columns are unsupported in equality deletes",
        ))
    }

    fn map_key_partner<'a>(&self, _map_partner: &'a ArrayRef) -> Result<&'a ArrayRef> {
        Err(Error::new(
            ErrorKind::FeatureUnsupported,
            "Map columns are unsupported in equality deletes",
        ))
    }

    fn map_value_partner<'a>(&self, _map_partner: &'a ArrayRef) -> Result<&'a ArrayRef> {
        Err(Error::new(
            ErrorKind::FeatureUnsupported,
            "Map columns are unsupported in equality deletes",
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::fs::File;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use arrow_array::cast::AsArray;
    use arrow_array::{
        ArrayRef, BinaryArray, Int32Array, Int64Array, RecordBatch, StringArray, StructArray,
    };
    use arrow_schema::{DataType, Field, Fields};
    use futures::stream::BoxStream;
    use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
    use parquet::basic::Compression;
    use parquet::file::properties::WriterProperties;
    use tempfile::TempDir;

    use super::*;
    use crate::arrow::arrow_schema_to_schema;
    use crate::arrow::delete_filter::tests::setup;
    use crate::io::{
        FileIOBuilder, FileMetadata, FileRead, FileWrite, InputFile, LocalFsStorage, OutputFile,
        Storage, StorageConfig, StorageFactory,
    };
    use crate::scan::FileScanTaskDeleteFile;
    use crate::spec::{DataContentType, DataFileFormat, Datum, PrimitiveType, Schema, Type};
    use crate::test_utils::encode_dv_blob;

    #[test]
    fn test_delete_file_without_size_round_trips_through_serde() {
        let task = FileScanTaskDeleteFile::builder()
            .with_file_path("pos-del.parquet".to_string())
            .with_file_size_in_bytes_opt(None)
            .with_file_type(DataContentType::PositionDeletes)
            .with_file_format(DataFileFormat::Parquet)
            .with_partition_spec_id(0)
            .build()
            .unwrap();
        assert_eq!(task.file_size_in_bytes(), None);

        // The unknown size is left out when serializing, and a task without the
        // field deserializes to `None`.
        let json = serde_json::to_value(&task).unwrap();
        assert!(json.get("file_size_in_bytes").is_none(), "{json}");
        let round_tripped: FileScanTaskDeleteFile = serde_json::from_value(json).unwrap();
        assert_eq!(round_tripped, task);
    }

    #[test]
    fn test_deserialized_deletion_vector_rejects_missing_fields() {
        // A deletion vector that omits its required coordinates fails validation
        // during deserialization (the try_from mirror routes through `build()`),
        // before the loader ever sees the task.
        let err = serde_json::from_value::<FileScanTaskDeleteFile>(serde_json::json!({
            "file_path": "dv.puffin",
            "file_size_in_bytes": 100,
            "file_type": "PositionDeletes",
            "file_format": "Puffin",
            "partition_spec_id": 0
        }))
        .unwrap_err();

        assert!(
            err.to_string().contains("missing referenced_data_file"),
            "expected a missing-field validation error, got `{err}`"
        );
    }

    #[tokio::test]
    async fn test_delete_file_loader_parse_equality_deletes() {
        let tmp_dir = TempDir::new().unwrap();
        let table_location = tmp_dir.path().as_os_str().to_str().unwrap();
        let file_io = FileIO::new_with_fs();

        let eq_delete_file_path = setup_write_equality_delete_file_1(table_location);

        let basic_delete_file_loader =
            BasicDeleteFileLoader::new(file_io.clone(), ScanMetrics::new());
        let record_batch_stream = basic_delete_file_loader
            .parquet_to_batch_stream(
                &eq_delete_file_path,
                Some(std::fs::metadata(&eq_delete_file_path).unwrap().len()),
                None,
            )
            .await
            .expect("could not get batch stream");

        let delete_schema = arrow_schema_to_schema(
            parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
                File::open(&eq_delete_file_path).unwrap(),
            )
            .unwrap()
            .schema(),
        )
        .unwrap();

        let eq_ids = HashSet::from_iter(vec![2, 3, 4, 6, 8]);

        let parsed_eq_delete = CachingDeleteFileLoader::parse_equality_deletes_record_batch_stream(
            record_batch_stream,
            eq_ids,
            &delete_schema,
        )
        .await
        .expect("error parsing batch stream");

        assert_eq!(parsed_eq_delete.fields, vec![
            ("y".to_string(), 2, Type::Primitive(PrimitiveType::Long)),
            ("z".to_string(), 3, Type::Primitive(PrimitiveType::Long)),
            ("a".to_string(), 4, Type::Primitive(PrimitiveType::String)),
            ("s.sa".to_string(), 6, Type::Primitive(PrimitiveType::Int)),
            ("b".to_string(), 8, Type::Primitive(PrimitiveType::Binary)),
        ]);

        let expected_keys = EqDeleteKeySet::from_iter([
            EqDeleteKey(vec![
                Some(Datum::long(1)),
                Some(Datum::long(100)),
                Some(Datum::string("HELP")),
                Some(Datum::int(4)),
                Some(Datum::binary(b"binary_data".to_vec())),
            ]),
            EqDeleteKey(vec![
                Some(Datum::long(2)),
                None,
                None,
                Some(Datum::int(5)),
                None,
            ]),
        ]);
        assert_eq!(parsed_eq_delete.keys, expected_keys);
    }

    // An equality delete keyed on a nullable column must not delete rows whose value in that
    // column is null: per the Iceberg spec (Equality Delete Files), a null matches only a null
    // delete value. Mirrors Iceberg-Java's
    // TestSparkReaderDeletes.testEqualityDeleteWithSchemaEvolution.
    #[tokio::test]
    async fn test_equality_delete_set_preserves_null_rows() {
        let schema = Arc::new(arrow_schema::Schema::new(vec![simple_field(
            "status",
            DataType::Utf8,
            true,
            "3",
        )]));
        let batch =
            RecordBatch::try_new(schema, vec![
                Arc::new(StringArray::from(vec![Some("INACTIVE")])) as ArrayRef,
            ])
            .unwrap();
        let delete_schema = arrow_schema_to_schema(batch.schema_ref()).unwrap();
        let stream: ArrowRecordBatchStream = futures::stream::iter(vec![Ok(batch)]).boxed();

        let set = CachingDeleteFileLoader::parse_equality_deletes_record_batch_stream(
            stream,
            HashSet::from_iter(vec![3]),
            &delete_schema,
        )
        .await
        .expect("error parsing equality delete stream");

        assert_eq!(set.fields, vec![(
            "status".to_string(),
            3,
            Type::Primitive(PrimitiveType::String)
        )]);
        assert_eq!(
            set.keys,
            EqDeleteKeySet::from_iter([EqDeleteKey(vec![Some(Datum::string("INACTIVE"))])])
        );
    }

    // A delete row with a null value in the column matches only rows whose value is null (Iceberg
    // spec, Equality Delete Files), so the keep predicate is `col IS NOT NULL`.
    #[tokio::test]
    async fn test_equality_delete_set_matches_null_delete_value() {
        let schema = Arc::new(arrow_schema::Schema::new(vec![simple_field(
            "status",
            DataType::Utf8,
            true,
            "3",
        )]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(vec![
            None as Option<&str>,
        ])) as ArrayRef])
        .unwrap();
        let delete_schema = arrow_schema_to_schema(batch.schema_ref()).unwrap();
        let stream: ArrowRecordBatchStream = futures::stream::iter(vec![Ok(batch)]).boxed();

        let set = CachingDeleteFileLoader::parse_equality_deletes_record_batch_stream(
            stream,
            HashSet::from_iter(vec![3]),
            &delete_schema,
        )
        .await
        .expect("error parsing equality delete stream");

        assert_eq!(
            set.keys,
            EqDeleteKeySet::from_iter([EqDeleteKey(vec![None])])
        );
    }

    // A delete row with several equality columns keeps a data row that differs in any one of them,
    // so the per-column keep predicates are OR-ed.
    #[tokio::test]
    async fn test_equality_delete_set_multiple_columns() {
        let schema = Arc::new(arrow_schema::Schema::new(vec![
            simple_field("id", DataType::Int64, true, "1"),
            simple_field("status", DataType::Utf8, true, "3"),
        ]));
        let batch = RecordBatch::try_new(schema, vec![
            Arc::new(Int64Array::from(vec![1])) as ArrayRef,
            Arc::new(StringArray::from(vec![Some("X")])) as ArrayRef,
        ])
        .unwrap();
        let delete_schema = arrow_schema_to_schema(batch.schema_ref()).unwrap();
        let stream: ArrowRecordBatchStream = futures::stream::iter(vec![Ok(batch)]).boxed();

        let set = CachingDeleteFileLoader::parse_equality_deletes_record_batch_stream(
            stream,
            HashSet::from_iter(vec![1, 3]),
            &delete_schema,
        )
        .await
        .expect("error parsing equality delete stream");

        assert_eq!(set.fields, vec![
            ("id".to_string(), 1, Type::Primitive(PrimitiveType::Long)),
            (
                "status".to_string(),
                3,
                Type::Primitive(PrimitiveType::String)
            ),
        ]);
        assert_eq!(
            set.keys,
            EqDeleteKeySet::from_iter([EqDeleteKey(vec![
                Some(Datum::long(1)),
                Some(Datum::string("X")),
            ])])
        );
    }

    // Each delete row is a distinct key; a data row is deleted if it matches any of them.
    #[tokio::test]
    async fn test_equality_delete_set_multiple_delete_rows() {
        let schema = Arc::new(arrow_schema::Schema::new(vec![simple_field(
            "status",
            DataType::Utf8,
            true,
            "3",
        )]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(vec![
            Some("A"),
            Some("B"),
        ])) as ArrayRef])
        .unwrap();
        let delete_schema = arrow_schema_to_schema(batch.schema_ref()).unwrap();
        let stream: ArrowRecordBatchStream = futures::stream::iter(vec![Ok(batch)]).boxed();

        let set = CachingDeleteFileLoader::parse_equality_deletes_record_batch_stream(
            stream,
            HashSet::from_iter(vec![3]),
            &delete_schema,
        )
        .await
        .expect("error parsing equality delete stream");

        assert_eq!(
            set.keys,
            EqDeleteKeySet::from_iter([
                EqDeleteKey(vec![Some(Datum::string("A"))]),
                EqDeleteKey(vec![Some(Datum::string("B"))]),
            ])
        );
    }

    /// Create a simple field with metadata.
    fn simple_field(name: &str, ty: DataType, nullable: bool, value: &str) -> Field {
        Field::new(name, ty, nullable).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            value.to_string(),
        )]))
    }

    fn setup_write_equality_delete_file_1(table_location: &str) -> String {
        let col_y_vals = vec![1, 2];
        let col_y = Arc::new(Int64Array::from(col_y_vals)) as ArrayRef;

        let col_z_vals = vec![Some(100), None];
        let col_z = Arc::new(Int64Array::from(col_z_vals)) as ArrayRef;

        let col_a_vals = vec![Some("HELP"), None];
        let col_a = Arc::new(StringArray::from(col_a_vals)) as ArrayRef;

        let col_s = Arc::new(StructArray::from(vec![
            (
                Arc::new(simple_field("sa", DataType::Int32, false, "6")),
                Arc::new(Int32Array::from(vec![4, 5])) as ArrayRef,
            ),
            (
                Arc::new(simple_field("sb", DataType::Utf8, true, "7")),
                Arc::new(StringArray::from(vec![Some("x"), None])) as ArrayRef,
            ),
        ]));

        let col_b_vals = vec![Some(&b"binary_data"[..]), None];
        let col_b = Arc::new(BinaryArray::from(col_b_vals)) as ArrayRef;

        let equality_delete_schema = {
            let struct_field = DataType::Struct(Fields::from(vec![
                simple_field("sa", DataType::Int32, false, "6"),
                simple_field("sb", DataType::Utf8, true, "7"),
            ]));

            let fields = vec![
                Field::new("y", DataType::Int64, true).with_metadata(HashMap::from([(
                    PARQUET_FIELD_ID_META_KEY.to_string(),
                    "2".to_string(),
                )])),
                Field::new("z", DataType::Int64, true).with_metadata(HashMap::from([(
                    PARQUET_FIELD_ID_META_KEY.to_string(),
                    "3".to_string(),
                )])),
                Field::new("a", DataType::Utf8, true).with_metadata(HashMap::from([(
                    PARQUET_FIELD_ID_META_KEY.to_string(),
                    "4".to_string(),
                )])),
                simple_field("s", struct_field, false, "5"),
                simple_field("b", DataType::Binary, true, "8"),
            ];
            Arc::new(arrow_schema::Schema::new(fields))
        };

        let equality_deletes_to_write = RecordBatch::try_new(equality_delete_schema.clone(), vec![
            col_y, col_z, col_a, col_s, col_b,
        ])
        .unwrap();

        let path = format!("{}/equality-deletes-1.parquet", &table_location);

        let file = File::create(&path).unwrap();

        let props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .build();

        let mut writer = ArrowWriter::try_new(
            file,
            equality_deletes_to_write.schema(),
            Some(props.clone()),
        )
        .unwrap();

        writer
            .write(&equality_deletes_to_write)
            .expect("Writing batch");

        // writer must be closed to write footer
        writer.close().unwrap();

        path
    }

    #[tokio::test]
    async fn test_caching_delete_file_loader_load_deletes() {
        let tmp_dir = TempDir::new().unwrap();
        let table_location = tmp_dir.path();
        let file_io = FileIO::new_with_fs();

        let delete_file_loader =
            CachingDeleteFileLoader::new(file_io.clone(), 10, Runtime::current());

        let file_scan_tasks = setup(table_location);

        let delete_filter = delete_file_loader
            .load_deletes(
                file_scan_tasks[0].deletes(),
                file_scan_tasks[0].schema_ref(),
            )
            .await
            .unwrap()
            .unwrap();

        let result = delete_filter
            .get_delete_vector(&file_scan_tasks[0])
            .unwrap();

        // union of pos dels from pos del file 1 and 2, ie
        // [0, 1, 3, 5, 6, 8, 1022, 1023] | [0, 1, 3, 5, 20, 21, 22, 23]
        // = [0, 1, 3, 5, 6, 8, 20, 21, 22, 23, 1022, 1023]
        assert_eq!(result.lock().unwrap().len(), 12);

        let result = delete_filter.get_delete_vector(&file_scan_tasks[1]);
        assert!(result.is_none()); // no pos dels for file 3
    }

    /// Local filesystem storage that counts metadata requests.
    #[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
    struct MetadataCountingStorage {
        #[serde(skip)]
        inner: LocalFsStorage,
        #[serde(skip)]
        calls: Arc<AtomicUsize>,
        /// Fail every metadata request with a retryable error.
        #[serde(skip)]
        fail_metadata: bool,
    }

    #[async_trait::async_trait]
    #[typetag::serde(name = "test_metadata_counting_storage")]
    impl Storage for MetadataCountingStorage {
        async fn metadata(&self, path: &str) -> Result<FileMetadata> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            // `LocalFsStorage::metadata` doesn't yield, so without this the first of two
            // concurrent loads finishes before the second starts.
            tokio::task::yield_now().await;
            if self.fail_metadata {
                return Err(
                    Error::new(ErrorKind::Unexpected, "metadata temporarily unavailable")
                        .with_retryable(true),
                );
            }
            self.inner.metadata(path).await
        }

        fn new_input(&self, path: &str) -> Result<InputFile> {
            Ok(InputFile::new(Arc::new(self.clone()), path.to_string()))
        }

        fn new_output(&self, path: &str) -> Result<OutputFile> {
            Ok(OutputFile::new(Arc::new(self.clone()), path.to_string()))
        }

        async fn exists(&self, path: &str) -> Result<bool> {
            self.inner.exists(path).await
        }

        async fn read(&self, path: &str) -> Result<Bytes> {
            self.inner.read(path).await
        }

        async fn reader(&self, path: &str) -> Result<Box<dyn FileRead>> {
            self.inner.reader(path).await
        }

        async fn write(&self, path: &str, bs: Bytes) -> Result<()> {
            self.inner.write(path, bs).await
        }

        async fn writer(&self, path: &str) -> Result<Box<dyn FileWrite>> {
            self.inner.writer(path).await
        }

        async fn delete(&self, path: &str) -> Result<()> {
            self.inner.delete(path).await
        }

        async fn delete_prefix(&self, path: &str) -> Result<()> {
            self.inner.delete_prefix(path).await
        }

        async fn delete_stream(&self, paths: BoxStream<'static, String>) -> Result<()> {
            self.inner.delete_stream(paths).await
        }
    }

    #[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
    struct MetadataCountingStorageFactory {
        #[serde(skip)]
        calls: Arc<AtomicUsize>,
        #[serde(skip)]
        fail_metadata: bool,
    }

    #[typetag::serde(name = "test_metadata_counting_storage_factory")]
    impl StorageFactory for MetadataCountingStorageFactory {
        fn build(&self, _config: &StorageConfig) -> Result<Arc<dyn Storage>> {
            Ok(Arc::new(MetadataCountingStorage {
                inner: LocalFsStorage,
                calls: Arc::clone(&self.calls),
                fail_metadata: self.fail_metadata,
            }))
        }
    }

    /// Rebuilds `delete` at `path` without a file size.
    fn without_size(delete: &FileScanTaskDeleteFile, path: &str) -> FileScanTaskDeleteFile {
        FileScanTaskDeleteFile::builder()
            .with_file_path(path.to_string())
            .with_file_size_in_bytes_opt(None)
            .with_file_type(delete.file_type())
            .with_file_format(delete.file_format())
            .with_partition_spec_id(delete.partition_spec_id())
            .with_equality_ids(delete.equality_ids().map(<[i32]>::to_vec))
            .with_referenced_data_file(delete.referenced_data_file().map(str::to_string))
            .with_content_offset(delete.content_offset())
            .with_content_size_in_bytes(delete.content_size_in_bytes())
            .with_record_count(delete.record_count())
            .with_key_metadata(delete.key_metadata().map(Box::from))
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn test_unknown_delete_sizes_are_resolved_once_per_file() {
        let tmp_dir = TempDir::new().unwrap();
        let file_scan_tasks = setup(tmp_dir.path());
        let factory = Arc::new(MetadataCountingStorageFactory::default());
        let calls = Arc::clone(&factory.calls);
        let file_io = FileIOBuilder::new(factory).build();
        let file_io_for_join = file_io.clone();
        let task = &file_scan_tasks[0];
        let unknown: Vec<_> = task
            .deletes()
            .iter()
            .map(|delete| without_size(delete, delete.file_path()))
            .collect();
        let positions = |filter: &DeleteFilter| -> Vec<u64> {
            filter
                .get_delete_vector(task)
                .unwrap()
                .lock()
                .unwrap()
                .iter()
                .collect()
        };

        // Known sizes never request metadata.
        let known = CachingDeleteFileLoader::new(file_io.clone(), 10, Runtime::current())
            .load_deletes(task.deletes(), task.schema_ref())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 0);

        // Unknown sizes: one request per delete file, and none again when
        // another task references an already loaded delete file.
        let loader = CachingDeleteFileLoader::new(file_io, 10, Runtime::current());
        let lazy = loader
            .load_deletes(&unknown, task.schema_ref())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), unknown.len());
        loader
            .load_deletes(&unknown[1..], task.schema_ref())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), unknown.len());

        // The same positions are deleted either way.
        let expected = positions(&known);
        assert_eq!(expected.len(), 12);
        assert_eq!(positions(&lazy), expected);

        // Two concurrent loads of the same files on a fresh loader: the second waits on
        // the first instead of requesting the sizes again.
        let before = calls.load(Ordering::SeqCst);
        let loader = CachingDeleteFileLoader::new(file_io_for_join, 10, Runtime::current());
        let (first, second) = futures::join!(
            loader.load_deletes(&unknown, task.schema_ref()),
            loader.load_deletes(&unknown, task.schema_ref())
        );
        let (first, second) = (first.unwrap().unwrap(), second.unwrap().unwrap());
        assert_eq!(calls.load(Ordering::SeqCst) - before, unknown.len());
        assert_eq!(positions(&first), expected);
        assert_eq!(positions(&second), expected);
    }

    #[tokio::test]
    async fn test_unknown_size_equality_deletes_are_resolved_once_and_cached() {
        use crate::scan::FileScanTask;
        use crate::spec::DataFileFormat;

        let tmp_dir = TempDir::new().unwrap();
        let table_location = tmp_dir.path().to_str().unwrap();
        let eq_delete_path = setup_write_equality_delete_file_1(table_location);
        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::optional(2, "y", Type::Primitive(PrimitiveType::Long)).into(),
                    NestedField::optional(3, "z", Type::Primitive(PrimitiveType::Long)).into(),
                ])
                .build()
                .unwrap(),
        );
        let equality_delete = |file_size_in_bytes| {
            FileScanTaskDeleteFile::builder()
                .with_file_path(eq_delete_path.clone())
                .with_file_size_in_bytes_opt(file_size_in_bytes)
                .with_file_type(DataContentType::EqualityDeletes)
                .with_file_format(DataFileFormat::Parquet)
                .with_partition_spec_id(0)
                .with_equality_ids(Some(vec![2, 3]))
                .build()
                .unwrap()
        };
        let data_task = |name: &str, delete| {
            FileScanTask::builder()
                .with_file_size_in_bytes(0)
                .with_start(0)
                .with_length(0)
                .with_data_file_path(format!("{table_location}/{name}"))
                .with_data_file_format(DataFileFormat::Parquet)
                .with_schema(Arc::clone(&schema))
                .with_project_field_ids(vec![2, 3])
                .with_deletes(vec![delete])
                .with_case_sensitive(false)
                .build()
                .unwrap()
        };
        let known_size = std::fs::metadata(&eq_delete_path).unwrap().len();

        let factory = Arc::new(MetadataCountingStorageFactory::default());
        let calls = Arc::clone(&factory.calls);
        let file_io = FileIOBuilder::new(factory).build();

        // Known size: no metadata request.
        let known_task = data_task("known.parquet", equality_delete(Some(known_size)));
        let known = CachingDeleteFileLoader::new(file_io.clone(), 10, Runtime::current())
            .load_deletes(known_task.deletes(), known_task.schema_ref())
            .await
            .unwrap()
            .unwrap()
            .build_equality_delete_sets(&known_task)
            .await
            .unwrap();
        assert_eq!(known.len(), 1);
        assert_eq!(calls.load(Ordering::SeqCst), 0);

        // Unknown size: one metadata request, and none when a second data
        // file referencing the same equality delete file is loaded.
        let loader = CachingDeleteFileLoader::new(file_io, 10, Runtime::current());
        for (name, expected_calls) in [("first.parquet", 1), ("second.parquet", 1)] {
            let task = data_task(name, equality_delete(None));
            let sets = loader
                .load_deletes(task.deletes(), task.schema_ref())
                .await
                .unwrap()
                .unwrap()
                .build_equality_delete_sets(&task)
                .await
                .unwrap();
            assert_eq!(sets, known, "{name}");
            assert_eq!(calls.load(Ordering::SeqCst), expected_calls, "{name}");
        }
    }

    #[tokio::test]
    async fn test_load_deletes_reports_unknown_size_failures() {
        let tmp_dir = TempDir::new().unwrap();
        let file_scan_tasks = setup(tmp_dir.path());
        let task = &file_scan_tasks[0];
        let unknown_size = |path: &str| without_size(&task.deletes()[0], path);

        // A missing delete file fails the load instead of dropping its deletes.
        let missing = unknown_size(&format!(
            "{}/missing-pos-del.parquet",
            tmp_dir.path().to_str().unwrap()
        ));
        let error = CachingDeleteFileLoader::new(FileIO::new_with_fs(), 10, Runtime::current())
            .load_deletes(&[missing], task.schema_ref())
            .await
            .unwrap()
            .err()
            .unwrap();
        assert!(
            error.to_string().contains("Failed to stat delete file"),
            "{error}"
        );

        // A retryable storage failure stays retryable through the loader.
        let factory = Arc::new(MetadataCountingStorageFactory {
            fail_metadata: true,
            ..Default::default()
        });
        let file_io = FileIOBuilder::new(factory).build();
        let present = unknown_size(task.deletes()[0].file_path());
        let error = CachingDeleteFileLoader::new(file_io, 10, Runtime::current())
            .load_deletes(&[present], task.schema_ref())
            .await
            .unwrap()
            .err()
            .unwrap();
        assert!(
            error.to_string().contains("Failed to stat delete file"),
            "{error}"
        );
        assert_eq!(error.kind(), ErrorKind::Unexpected);
        assert!(error.retryable());
    }

    #[tokio::test]
    async fn test_parse_positional_deletes_rejects_negative_positions() {
        let schema = crate::arrow::delete_filter::tests::create_pos_del_schema();
        let file_path_col = Arc::new(StringArray::from_iter_values(vec!["data.parquet"]));
        let pos_col = Arc::new(Int64Array::from_iter_values(vec![-1i64]));
        let batch = RecordBatch::try_new(schema, vec![file_path_col, pos_col]).unwrap();
        let stream = futures::stream::iter(vec![Ok(batch)]).boxed();

        let err = CachingDeleteFileLoader::parse_positional_deletes_record_batch_stream(stream)
            .await
            .unwrap_err();

        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert!(err.message().contains("negative position"));
    }

    fn sorted_positions(dv: &DeleteVector) -> Vec<u64> {
        let mut positions: Vec<u64> = dv.iter().collect();
        positions.sort_unstable();
        positions
    }

    /// Spec-compliant input: rows sorted by (file_path, pos). Exercises the
    /// common shape: multi-position runs, several files in one batch, and a path
    /// "b" whose positions span two batches, so its two runs merge into one
    /// delete vector.
    #[tokio::test]
    async fn test_parse_positional_deletes_merges_sorted_runs() {
        let schema = crate::arrow::delete_filter::tests::create_pos_del_schema();

        let batch1 = RecordBatch::try_new(schema.clone(), vec![
            Arc::new(StringArray::from_iter_values(vec!["a", "a", "a", "b"])),
            Arc::new(Int64Array::from_iter_values(vec![1i64, 3, 5, 2])),
        ])
        .unwrap();
        let batch2 = RecordBatch::try_new(schema, vec![
            Arc::new(StringArray::from_iter_values(vec!["b", "c"])),
            Arc::new(Int64Array::from_iter_values(vec![4i64, 0])),
        ])
        .unwrap();
        let stream = futures::stream::iter(vec![Ok(batch1), Ok(batch2)]).boxed();

        let result = CachingDeleteFileLoader::parse_positional_deletes_record_batch_stream(stream)
            .await
            .unwrap();

        assert_eq!(result.len(), 3);
        assert_eq!(sorted_positions(&result["a"]), vec![1, 3, 5]);
        assert_eq!(sorted_positions(&result["b"]), vec![2, 4]);
        assert_eq!(sorted_positions(&result["c"]), vec![0]);
    }

    /// Deliberately unsorted input. The spec requires position delete rows to be
    /// sorted by (file_path, pos), but the reader must not depend on it: run
    /// buffering only groups *contiguous* rows, so a path split into
    /// non-contiguous runs (here "a" before and after "b") must still merge into
    /// a single delete vector rather than silently dropping positions.
    #[tokio::test]
    async fn test_parse_positional_deletes_merges_spec_noncompliant_unsorted_runs() {
        let schema = crate::arrow::delete_filter::tests::create_pos_del_schema();

        let batch = RecordBatch::try_new(schema, vec![
            Arc::new(StringArray::from_iter_values(vec!["a", "b", "a"])),
            Arc::new(Int64Array::from_iter_values(vec![3i64, 2, 1])),
        ])
        .unwrap();
        let stream = futures::stream::iter(vec![Ok(batch)]).boxed();

        let result = CachingDeleteFileLoader::parse_positional_deletes_record_batch_stream(stream)
            .await
            .unwrap();

        assert_eq!(result.len(), 2);
        assert_eq!(sorted_positions(&result["a"]), vec![1, 3]);
        assert_eq!(sorted_positions(&result["b"]), vec![2]);
    }

    /// Cross-batch overlap: batch2 carries lower positions for "a" than batch1
    /// already recorded, so the run fails the append precondition (every value
    /// must exceed all recorded) and drops to the per-position fallback. All
    /// positions must still merge.
    #[tokio::test]
    async fn test_parse_positional_deletes_merges_overlapping_cross_batch_runs() {
        let schema = crate::arrow::delete_filter::tests::create_pos_del_schema();

        let batch1 = RecordBatch::try_new(schema.clone(), vec![
            Arc::new(StringArray::from_iter_values(vec!["a", "a"])),
            Arc::new(Int64Array::from_iter_values(vec![5i64, 10])),
        ])
        .unwrap();
        let batch2 = RecordBatch::try_new(schema, vec![
            Arc::new(StringArray::from_iter_values(vec!["a", "a"])),
            Arc::new(Int64Array::from_iter_values(vec![3i64, 7])),
        ])
        .unwrap();
        let stream = futures::stream::iter(vec![Ok(batch1), Ok(batch2)]).boxed();

        let result = CachingDeleteFileLoader::parse_positional_deletes_record_batch_stream(stream)
            .await
            .unwrap();

        assert_eq!(result.len(), 1);
        assert_eq!(sorted_positions(&result["a"]), vec![3, 5, 7, 10]);
    }

    /// Spec-compliant duplicate positions: sorted by (file_path, pos) is only
    /// non-decreasing, so a repeated position is valid input. It fails the
    /// strictly-ascending append precondition and exercises the fallback, whose
    /// idempotent inserts collapse the duplicate.
    #[tokio::test]
    async fn test_parse_positional_deletes_merges_duplicate_positions() {
        let schema = crate::arrow::delete_filter::tests::create_pos_del_schema();

        let batch = RecordBatch::try_new(schema, vec![
            Arc::new(StringArray::from_iter_values(vec!["a", "a", "a"])),
            Arc::new(Int64Array::from_iter_values(vec![3i64, 3, 7])),
        ])
        .unwrap();
        let stream = futures::stream::iter(vec![Ok(batch)]).boxed();

        let result = CachingDeleteFileLoader::parse_positional_deletes_record_batch_stream(stream)
            .await
            .unwrap();

        assert_eq!(result.len(), 1);
        assert_eq!(sorted_positions(&result["a"]), vec![3, 7]);
    }

    /// Verifies that evolve_schema on partial-schema equality deletes works correctly
    /// when only equality_ids columns are evolved, not all table columns.
    ///
    /// Per the [Iceberg spec](https://iceberg.apache.org/spec/#equality-delete-files),
    /// equality delete files can contain only a subset of columns.
    #[tokio::test]
    async fn test_partial_schema_equality_deletes_evolve_succeeds() {
        let tmp_dir = TempDir::new().unwrap();
        let table_location = tmp_dir.path().as_os_str().to_str().unwrap();

        // Create table schema with REQUIRED fields
        let table_schema = Arc::new(
            Schema::builder()
                .with_schema_id(1)
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                    NestedField::required(2, "data", Type::Primitive(PrimitiveType::String)).into(),
                ])
                .build()
                .unwrap(),
        );

        // Write equality delete file with PARTIAL schema (only 'data' column)
        let delete_file_path = {
            let data_vals = vec!["a", "d", "g"];
            let data_col = Arc::new(StringArray::from(data_vals)) as ArrayRef;

            let delete_schema = Arc::new(arrow_schema::Schema::new(vec![simple_field(
                "data",
                DataType::Utf8,
                false,
                "2", // field ID
            )]));

            let delete_batch = RecordBatch::try_new(delete_schema.clone(), vec![data_col]).unwrap();

            let path = format!("{}/partial-eq-deletes.parquet", &table_location);
            let file = File::create(&path).unwrap();
            let props = WriterProperties::builder()
                .set_compression(Compression::SNAPPY)
                .build();
            let mut writer =
                ArrowWriter::try_new(file, delete_batch.schema(), Some(props)).unwrap();
            writer.write(&delete_batch).expect("Writing batch");
            writer.close().unwrap();
            path
        };

        let file_io = FileIO::new_with_fs();
        let basic_delete_file_loader =
            BasicDeleteFileLoader::new(file_io.clone(), ScanMetrics::new());

        let batch_stream = basic_delete_file_loader
            .parquet_to_batch_stream(
                &delete_file_path,
                Some(std::fs::metadata(&delete_file_path).unwrap().len()),
                None,
            )
            .await
            .unwrap();

        // Only evolve the equality_ids columns (field 2), not all table columns
        let equality_ids = vec![2];
        let evolved_stream =
            BasicDeleteFileLoader::evolve_schema(batch_stream, table_schema, &equality_ids)
                .await
                .unwrap();

        let result = evolved_stream.try_collect::<Vec<_>>().await;

        assert!(
            result.is_ok(),
            "Expected success when evolving only equality_ids columns, got error: {:?}",
            result.err()
        );

        let batches = result.unwrap();
        assert_eq!(batches.len(), 1);

        let batch = &batches[0];
        assert_eq!(batch.num_rows(), 3);
        assert_eq!(batch.num_columns(), 1); // Only 'data' column

        // Verify the actual values are preserved after schema evolution
        let data_col = batch.column(0).as_string::<i32>();
        assert_eq!(data_col.value(0), "a");
        assert_eq!(data_col.value(1), "d");
        assert_eq!(data_col.value(2), "g");
    }

    /// Test loading a FileScanTask with BOTH positional and equality deletes.
    /// Verifies the fix for the inverted condition that caused "Missing predicate for equality delete file" errors.
    #[tokio::test]
    async fn test_load_deletes_with_mixed_types() {
        use crate::scan::FileScanTask;
        use crate::spec::{DataFileFormat, Schema};

        let tmp_dir = TempDir::new().unwrap();
        let table_location = tmp_dir.path();
        let file_io = FileIO::new_with_fs();

        // Create the data file schema
        let data_file_schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::optional(2, "y", Type::Primitive(PrimitiveType::Long)).into(),
                    NestedField::optional(3, "z", Type::Primitive(PrimitiveType::Long)).into(),
                ])
                .build()
                .unwrap(),
        );

        // Write positional delete file
        let positional_delete_schema = crate::arrow::delete_filter::tests::create_pos_del_schema();
        let file_path_values =
            vec![format!("{}/data-1.parquet", table_location.to_str().unwrap()); 4];
        let file_path_col = Arc::new(StringArray::from_iter_values(&file_path_values));
        let pos_col = Arc::new(Int64Array::from_iter_values(vec![0i64, 1, 2, 3]));

        let positional_deletes_to_write =
            RecordBatch::try_new(positional_delete_schema.clone(), vec![
                file_path_col,
                pos_col,
            ])
            .unwrap();

        let props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .build();

        let pos_del_path = format!("{}/pos-del-mixed.parquet", table_location.to_str().unwrap());
        let file = File::create(&pos_del_path).unwrap();
        let mut writer = ArrowWriter::try_new(
            file,
            positional_deletes_to_write.schema(),
            Some(props.clone()),
        )
        .unwrap();
        writer.write(&positional_deletes_to_write).unwrap();
        writer.close().unwrap();

        // Write equality delete file
        let eq_delete_path = setup_write_equality_delete_file_1(table_location.to_str().unwrap());

        // Create FileScanTask with BOTH positional and equality deletes
        let pos_del = FileScanTaskDeleteFile::builder()
            .with_file_path(pos_del_path.clone())
            .with_file_size_in_bytes(std::fs::metadata(&pos_del_path).unwrap().len())
            .with_file_type(DataContentType::PositionDeletes)
            .with_file_format(DataFileFormat::Parquet)
            .with_partition_spec_id(0)
            .build()
            .unwrap();

        let eq_del = FileScanTaskDeleteFile::builder()
            .with_file_path(eq_delete_path.clone())
            .with_file_size_in_bytes(std::fs::metadata(&eq_delete_path).unwrap().len())
            .with_file_type(DataContentType::EqualityDeletes)
            .with_file_format(DataFileFormat::Parquet)
            .with_partition_spec_id(0)
            .with_equality_ids(Some(vec![2, 3])) // Only use field IDs that exist in both schemas
            .build()
            .unwrap();

        let file_scan_task = FileScanTask::builder()
            .with_file_size_in_bytes(0)
            .with_start(0)
            .with_length(0)
            .with_data_file_path(format!(
                "{}/data-1.parquet",
                table_location.to_str().unwrap()
            ))
            .with_data_file_format(DataFileFormat::Parquet)
            .with_schema(data_file_schema.clone())
            .with_project_field_ids(vec![2, 3])
            .with_deletes(vec![pos_del, eq_del])
            .with_case_sensitive(false)
            .build()
            .unwrap();

        // Load the deletes - should handle both types without error
        let delete_file_loader =
            CachingDeleteFileLoader::new(file_io.clone(), 10, Runtime::current());
        let delete_filter = delete_file_loader
            .load_deletes(file_scan_task.deletes(), file_scan_task.schema_ref())
            .await
            .unwrap()
            .unwrap();

        // Verify both delete types can be processed together
        let result = delete_filter
            .build_equality_delete_sets(&file_scan_task)
            .await;
        assert!(
            result.is_ok(),
            "Failed to build equality delete sets: {:?}",
            result.err()
        );
    }

    #[tokio::test]
    async fn test_large_equality_delete_batch_stack_overflow() {
        let tmp_dir = TempDir::new().unwrap();
        let table_location = tmp_dir.path().as_os_str().to_str().unwrap();
        let file_io = FileIO::new_with_fs();

        // Create a large batch of equality deletes
        let num_rows = 20_000;
        let col_y_vals: Vec<i64> = (0..num_rows).collect();
        let col_y = Arc::new(Int64Array::from(col_y_vals)) as ArrayRef;

        let schema = Arc::new(arrow_schema::Schema::new(vec![
            Field::new("y", DataType::Int64, false).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                "2".to_string(),
            )])),
        ]));

        let record_batch = RecordBatch::try_new(schema.clone(), vec![col_y]).unwrap();

        // Write to file
        let path = format!("{}/large-eq-deletes.parquet", &table_location);
        let file = File::create(&path).unwrap();
        let props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .build();
        let mut writer = ArrowWriter::try_new(file, schema, Some(props)).unwrap();
        writer.write(&record_batch).unwrap();
        writer.close().unwrap();

        let basic_delete_file_loader =
            BasicDeleteFileLoader::new(file_io.clone(), ScanMetrics::new());
        let record_batch_stream = basic_delete_file_loader
            .parquet_to_batch_stream(&path, Some(std::fs::metadata(&path).unwrap().len()), None)
            .await
            .expect("could not get batch stream");

        let delete_schema = arrow_schema_to_schema(record_batch.schema_ref()).unwrap();

        let eq_ids = HashSet::from_iter(vec![2]);

        let set = CachingDeleteFileLoader::parse_equality_deletes_record_batch_stream(
            record_batch_stream,
            eq_ids,
            &delete_schema,
        )
        .await
        .expect("error parsing equality delete stream");

        assert_eq!(set.keys.len(), 20_000);
    }

    #[tokio::test]
    async fn test_caching_delete_file_loader_caches_results() {
        let tmp_dir = TempDir::new().unwrap();
        let table_location = tmp_dir.path();
        let file_io = FileIO::new_with_fs();

        let delete_file_loader =
            CachingDeleteFileLoader::new(file_io.clone(), 10, Runtime::current());

        let file_scan_tasks = setup(table_location);

        // Load deletes for the first time
        let delete_filter_1 = delete_file_loader
            .load_deletes(
                file_scan_tasks[0].deletes(),
                file_scan_tasks[0].schema_ref(),
            )
            .await
            .unwrap()
            .unwrap();

        // Load deletes for the second time (same task/files)
        let delete_filter_2 = delete_file_loader
            .load_deletes(
                file_scan_tasks[0].deletes(),
                file_scan_tasks[0].schema_ref(),
            )
            .await
            .unwrap()
            .unwrap();

        let dv1 = delete_filter_1
            .get_delete_vector(&file_scan_tasks[0])
            .unwrap();
        let dv2 = delete_filter_2
            .get_delete_vector(&file_scan_tasks[0])
            .unwrap();

        // Verify that the delete vectors point to the same memory location,
        // confirming that the second load reused the result from the first.
        assert!(Arc::ptr_eq(&dv1, &dv2));
    }

    fn dv_task(
        dv_path: String,
        file_size: u64,
        data_file_path: String,
        content_offset: u64,
        content_size: u64,
        record_count: u64,
        key_metadata: Option<Box<[u8]>>,
    ) -> FileScanTaskDeleteFile {
        FileScanTaskDeleteFile::builder()
            .with_file_path(dv_path)
            .with_file_size_in_bytes(file_size)
            .with_file_type(DataContentType::PositionDeletes)
            .with_file_format(DataFileFormat::Puffin)
            .with_partition_spec_id(0)
            .with_referenced_data_file(Some(data_file_path))
            .with_content_offset(Some(content_offset))
            .with_content_size_in_bytes(Some(content_size))
            .with_record_count(Some(record_count))
            .with_key_metadata(key_metadata)
            .build()
            .expect("deletion vector task should be valid")
    }

    #[tokio::test]
    async fn test_load_deletes_applies_deletion_vector() {
        let tmp_dir = TempDir::new().unwrap();
        let table_location = tmp_dir.path().to_str().unwrap().to_string();
        let file_io = FileIO::new_with_fs();

        let blob = encode_dv_blob([0u64, 1, 5]);

        // Embed the blob in a Puffin-like file behind leading bytes so content_offset is
        // non-zero, then let the loader read it back by range.
        let content_offset = 12u64;
        let content_size = blob.len() as u64;
        let mut file_bytes = vec![0u8; content_offset as usize];
        file_bytes.extend_from_slice(&blob);
        file_bytes.extend_from_slice(&[0u8; 8]);
        let dv_path = format!("{table_location}/deletes.puffin");
        std::fs::write(&dv_path, &file_bytes).unwrap();

        let data_file_path = format!("{table_location}/data-1.parquet");
        let dv = dv_task(
            dv_path.clone(),
            std::fs::metadata(&dv_path).unwrap().len(),
            data_file_path.clone(),
            content_offset,
            content_size,
            3,
            None,
        );

        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::optional(1, "x", Type::Primitive(PrimitiveType::Long)).into(),
                ])
                .build()
                .unwrap(),
        );

        let loader = CachingDeleteFileLoader::new(file_io, 10, Runtime::current());
        let delete_filter = loader.load_deletes(&[dv], schema).await.unwrap().unwrap();

        let delete_vector = delete_filter
            .get_delete_vector_for_path(&data_file_path)
            .expect("a delete vector should be indexed for the referenced data file");
        let mut positions: Vec<u64> = delete_vector.lock().unwrap().iter().collect();
        positions.sort_unstable();
        assert_eq!(positions, vec![0, 1, 5]);
    }

    #[tokio::test]
    async fn test_load_deletes_decrypts_deletion_vector() {
        use crate::encryption::{EncryptedOutputFile, StandardKeyMetadata};

        let tmp_dir = TempDir::new().unwrap();
        let table_location = tmp_dir.path().to_str().unwrap().to_string();
        let file_io = FileIO::new_with_fs();

        let key_metadata = StandardKeyMetadata::try_new(b"0123456789abcdef")
            .unwrap()
            .with_aad_prefix(b"test-aad-prefix!");

        let blob = encode_dv_blob([2u64, 4]);
        let plaintext_size = blob.len() as u64;
        let dv_path = format!("{table_location}/deletes.puffin");
        let output = EncryptedOutputFile::new(file_io.new_output(&dv_path).unwrap(), key_metadata);
        let file_metadata = output.write(Bytes::from(blob)).await.unwrap();
        let encoded_key_metadata = output
            .key_metadata_with_saved_file_metadata(&file_metadata)
            .encode()
            .unwrap();

        // content_offset / content_size_in_bytes are in the plaintext coordinate space, distinct
        // from the ciphertext's on-disk size (header, nonce, and tag overhead).
        let file_size = std::fs::metadata(&dv_path).unwrap().len();
        let data_file_path = format!("{table_location}/data-1.parquet");
        let dv = dv_task(
            dv_path.clone(),
            file_size,
            data_file_path.clone(),
            0,
            plaintext_size,
            2,
            Some(encoded_key_metadata),
        );

        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::optional(1, "x", Type::Primitive(PrimitiveType::Long)).into(),
                ])
                .build()
                .unwrap(),
        );

        let loader = CachingDeleteFileLoader::new(file_io, 10, Runtime::current());
        let delete_filter = loader.load_deletes(&[dv], schema).await.unwrap().unwrap();

        let delete_vector = delete_filter
            .get_delete_vector_for_path(&data_file_path)
            .expect("a delete vector should be indexed for the referenced data file");
        let mut positions: Vec<u64> = delete_vector.lock().unwrap().iter().collect();
        positions.sort_unstable();
        assert_eq!(positions, vec![2, 4]);
    }

    #[tokio::test]
    async fn test_load_deletes_rejects_deletion_vector_cardinality_mismatch() {
        let tmp_dir = TempDir::new().unwrap();
        let table_location = tmp_dir.path().to_str().unwrap().to_string();
        let file_io = FileIO::new_with_fs();

        let blob = encode_dv_blob([0u64, 1, 5]);
        let dv_path = format!("{table_location}/deletes.puffin");
        std::fs::write(&dv_path, &blob).unwrap();

        let data_file_path = format!("{table_location}/data-1.parquet");
        // record_count says 2 positions, but the blob decodes to 3.
        let dv = dv_task(
            dv_path.clone(),
            std::fs::metadata(&dv_path).unwrap().len(),
            data_file_path,
            0,
            blob.len() as u64,
            2,
            None,
        );

        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::optional(1, "x", Type::Primitive(PrimitiveType::Long)).into(),
                ])
                .build()
                .unwrap(),
        );

        let loader = CachingDeleteFileLoader::new(file_io, 10, Runtime::current());
        let err = loader
            .load_deletes(&[dv], schema)
            .await
            .unwrap()
            .unwrap_err();

        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert!(err.message().contains("expected 2 from record_count"));
    }

    // A well-formed deletion-vector task, for tests that then corrupt one field after builder
    // validation.
    fn valid_dv_task() -> FileScanTaskDeleteFile {
        dv_task(
            "deletes.puffin".to_string(),
            100,
            "data.parquet".to_string(),
            4,
            40,
            2,
            None,
        )
    }

    // The coordinate fields are unsigned, so a negative byte offset is rejected during
    // deserialization: a hand-written or corrupted scan plan fails before any loader
    // code runs.
    #[test]
    fn test_deserializing_negative_content_offset_is_rejected() {
        let mut task = serde_json::to_value(valid_dv_task()).unwrap();
        task["content_offset"] = serde_json::json!(-1);

        let err = serde_json::from_value::<FileScanTaskDeleteFile>(task).unwrap_err();
        assert!(
            err.to_string().contains("invalid value"),
            "expected an out-of-range integer error, got `{err}`"
        );
    }

    #[test]
    fn test_deserializing_negative_content_size_is_rejected() {
        let mut task = serde_json::to_value(valid_dv_task()).unwrap();
        task["content_size_in_bytes"] = serde_json::json!(-1);

        let err = serde_json::from_value::<FileScanTaskDeleteFile>(task).unwrap_err();
        assert!(
            err.to_string().contains("invalid value"),
            "expected an out-of-range integer error, got `{err}`"
        );
    }

    #[test]
    fn test_validate_deletion_vector_task_accepts_valid_coordinates() {
        let (start, len, data_file_path, record_count) =
            CachingDeleteFileLoader::validate_deletion_vector_task(&valid_dv_task()).unwrap();
        assert_eq!(start, 4);
        assert_eq!(len, 40);
        assert_eq!(data_file_path, "data.parquet");
        assert_eq!(record_count, 2);
    }

    #[test]
    fn test_validate_deletion_vector_cardinality_accepts_matching_count() {
        let mut dv = DeleteVector::default();
        dv.insert(1);
        dv.insert(2);

        CachingDeleteFileLoader::validate_deletion_vector_cardinality(&dv, 2, "deletes.puffin")
            .unwrap();
    }

    #[test]
    fn test_validate_deletion_vector_cardinality_rejects_mismatched_count() {
        let mut dv = DeleteVector::default();
        dv.insert(1);

        let err =
            CachingDeleteFileLoader::validate_deletion_vector_cardinality(&dv, 2, "deletes.puffin")
                .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert!(err.message().contains("expected 2 from record_count"));
    }

    #[tokio::test]
    async fn test_pos_del_load_can_be_retried_after_failure() {
        let tmp_dir = TempDir::new().unwrap();
        let file_scan_tasks = setup(tmp_dir.path());
        let task = &file_scan_tasks[0];
        let pos_del = task
            .deletes()
            .iter()
            .find(|delete| delete.file_type() == DataContentType::PositionDeletes)
            .unwrap()
            .clone();
        let path = pos_del.file_path().to_string();
        let hidden = format!("{path}.hidden");
        let load = |loader: &CachingDeleteFileLoader| {
            loader.load_deletes(std::slice::from_ref(&pos_del), task.schema_ref())
        };

        // The first load fails because the file is not there yet.
        std::fs::rename(&path, &hidden).unwrap();
        let loader = CachingDeleteFileLoader::new(FileIO::new_with_fs(), 10, Runtime::current());
        assert!(load(&loader).await.unwrap().is_err());

        // Once it is, the same loader loads it instead of waiting on the failed load.
        std::fs::rename(&hidden, &path).unwrap();
        let retried = tokio::time::timeout(std::time::Duration::from_secs(5), load(&loader))
            .await
            .expect("retry waited on the failed load")
            .unwrap()
            .unwrap();
        let fresh = load(&CachingDeleteFileLoader::new(
            FileIO::new_with_fs(),
            10,
            Runtime::current(),
        ))
        .await
        .unwrap()
        .unwrap();

        let positions = |filter: &DeleteFilter| -> Vec<u64> {
            filter
                .get_delete_vector(task)
                .unwrap()
                .lock()
                .unwrap()
                .iter()
                .collect()
        };
        assert!(!positions(&fresh).is_empty());
        assert_eq!(positions(&retried), positions(&fresh));
    }

    /// The load of a positional delete file taken by the test, and tasks polled until
    /// they wait on it.
    struct PendingPosDelLoad {
        guard: PosDelLoadGuard,
        waiters: Vec<futures::future::BoxFuture<'static, Result<DeleteFileContext>>>,
        path: String,
    }

    /// Takes the load of the first test task's positional delete file, then polls
    /// `load_file_for_task` for the same file from `waiters` tasks until each waits on it.
    async fn wait_on_pos_del_load(tmp_dir: &TempDir, waiters: usize) -> PendingPosDelLoad {
        let task = setup(tmp_dir.path()).remove(0);
        let pos_del = task
            .deletes()
            .iter()
            .find(|delete| delete.file_type() == DataContentType::PositionDeletes)
            .unwrap()
            .clone();
        let loader = CachingDeleteFileLoader::new(FileIO::new_with_fs(), 10, Runtime::current());

        let PosDelLoadAction::Load(guard) = loader
            .delete_filter
            .try_start_pos_del_load(pos_del.file_path())
        else {
            panic!("expected Load for a new file");
        };
        let mut pending = Vec::with_capacity(waiters);
        for _ in 0..waiters {
            let (pos_del, schema) = (pos_del.clone(), task.schema_ref());
            let (basic, filter) = (
                loader.basic_delete_file_loader.clone(),
                loader.delete_filter.clone(),
            );
            let mut waiter: futures::future::BoxFuture<'static, _> = Box::pin(async move {
                CachingDeleteFileLoader::load_file_for_task(&pos_del, basic, filter, schema).await
            });
            assert!(futures::poll!(&mut waiter).is_pending());
            pending.push(waiter);
        }
        PendingPosDelLoad {
            guard,
            waiters: pending,
            path: pos_del.file_path().to_string(),
        }
    }

    #[tokio::test]
    async fn test_pos_del_waiter_loads_file_after_cancelled_load() {
        let tmp_dir = TempDir::new().unwrap();
        let PendingPosDelLoad {
            guard, mut waiters, ..
        } = wait_on_pos_del_load(&tmp_dir, 1).await;

        // Dropped without an error, as when a sibling's error stops `load_deletes`.
        drop(guard);

        let ctx = tokio::time::timeout(std::time::Duration::from_secs(5), waiters.remove(0))
            .await
            .expect("waiter did not wake after the load was cancelled")
            .unwrap();
        assert!(matches!(ctx, DeleteFileContext::PosDels { .. }));
    }

    #[tokio::test]
    async fn test_pos_del_waiters_return_the_error_of_a_failed_load() {
        let tmp_dir = TempDir::new().unwrap();
        let PendingPosDelLoad { guard, waiters, .. } = wait_on_pos_del_load(&tmp_dir, 2).await;

        // The file is still there, so a waiter that opened it again would succeed.
        guard.fail(&Error::new(ErrorKind::Unexpected, "load failed"));

        for waiter in waiters {
            let err = tokio::time::timeout(std::time::Duration::from_secs(5), waiter)
                .await
                .expect("waiter did not wake after the load failed")
                .err()
                .unwrap();
            assert_eq!(err.kind(), ErrorKind::Unexpected);
            assert!(err.message().contains("load failed"), "{err}");
        }
    }

    #[tokio::test]
    async fn test_pos_del_waiters_retry_after_cancelled_load() {
        let tmp_dir = TempDir::new().unwrap();
        let PendingPosDelLoad {
            guard,
            waiters,
            path,
        } = wait_on_pos_del_load(&tmp_dir, 2).await;

        // Each waiter loads the file itself after a cancelled load, and gets its own error.
        std::fs::remove_file(&path).unwrap();
        drop(guard);

        for waiter in waiters {
            let err = tokio::time::timeout(std::time::Duration::from_secs(5), waiter)
                .await
                .expect("waiter did not wake after the load was cancelled")
                .err()
                .unwrap();
            assert!(err.to_string().contains("Failed to open file"), "{err}");
        }
    }

    /// Local filesystem storage that yields before every read, so the loads of several
    /// delete files in one `load_deletes` call start together, and holds reads of
    /// `gated.parquet` until the gate is opened, so one of them is still in flight when
    /// another fails. `LocalFsStorage` never yields, so on the current-thread test
    /// runtime each load would otherwise finish before the next one starts.
    mod gated_storage {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};

        use bytes::Bytes;
        use futures::stream::BoxStream;

        use crate::Result;
        use crate::io::{
            FileMetadata, FileRead, FileWrite, InputFile, LocalFsStorage, OutputFile, Storage,
            StorageConfig, StorageFactory,
        };

        #[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
        pub(super) struct GatedStorage {
            #[serde(skip)]
            inner: LocalFsStorage,
            #[serde(skip)]
            open: Arc<AtomicBool>,
        }

        impl GatedStorage {
            async fn wait_for_gate(&self, path: &str) {
                tokio::task::yield_now().await;
                while path.ends_with("gated.parquet") && !self.open.load(Ordering::SeqCst) {
                    tokio::task::yield_now().await;
                }
            }
        }

        #[async_trait::async_trait]
        #[typetag::serde(name = "test_gated_storage")]
        impl Storage for GatedStorage {
            async fn metadata(&self, path: &str) -> Result<FileMetadata> {
                self.inner.metadata(path).await
            }

            fn new_input(&self, path: &str) -> Result<InputFile> {
                Ok(InputFile::new(Arc::new(self.clone()), path.to_string()))
            }

            fn new_output(&self, path: &str) -> Result<OutputFile> {
                Ok(OutputFile::new(Arc::new(self.clone()), path.to_string()))
            }

            async fn exists(&self, path: &str) -> Result<bool> {
                self.inner.exists(path).await
            }

            async fn read(&self, path: &str) -> Result<Bytes> {
                self.wait_for_gate(path).await;
                self.inner.read(path).await
            }

            async fn reader(&self, path: &str) -> Result<Box<dyn FileRead>> {
                self.wait_for_gate(path).await;
                self.inner.reader(path).await
            }

            async fn write(&self, path: &str, bs: Bytes) -> Result<()> {
                self.inner.write(path, bs).await
            }

            async fn writer(&self, path: &str) -> Result<Box<dyn FileWrite>> {
                self.inner.writer(path).await
            }

            async fn delete(&self, path: &str) -> Result<()> {
                self.inner.delete(path).await
            }

            async fn delete_prefix(&self, path: &str) -> Result<()> {
                self.inner.delete_prefix(path).await
            }

            async fn delete_stream(&self, paths: BoxStream<'static, String>) -> Result<()> {
                self.inner.delete_stream(paths).await
            }
        }

        #[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
        pub(super) struct GatedStorageFactory {
            #[serde(skip)]
            pub(super) open: Arc<AtomicBool>,
        }

        #[typetag::serde(name = "test_gated_storage_factory")]
        impl StorageFactory for GatedStorageFactory {
            fn build(&self, _config: &StorageConfig) -> Result<Arc<dyn Storage>> {
                Ok(Arc::new(GatedStorage {
                    inner: LocalFsStorage,
                    open: Arc::clone(&self.open),
                }))
            }
        }
    }

    /// Writes a position delete file at `path` for `data.parquet` with `positions`.
    fn write_pos_del_file(path: &str, positions: Vec<i64>) -> FileScanTaskDeleteFile {
        let batch = RecordBatch::try_new(
            crate::arrow::delete_filter::tests::create_pos_del_schema(),
            vec![
                Arc::new(StringArray::from_iter_values(vec![
                    "data.parquet";
                    positions.len()
                ])),
                Arc::new(Int64Array::from_iter_values(positions)),
            ],
        )
        .unwrap();
        let mut writer =
            ArrowWriter::try_new(File::create(path).unwrap(), batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        FileScanTaskDeleteFile::builder()
            .with_file_path(path.to_string())
            .with_file_size_in_bytes(std::fs::metadata(path).unwrap().len())
            .with_file_type(DataContentType::PositionDeletes)
            .with_file_format(DataFileFormat::Parquet)
            .with_partition_spec_id(0)
            .build()
            .unwrap()
    }

    /// A failing positional delete file ends `load_deletes` early while the load of the
    /// other file in the same call is still in flight, dropping its guard. That file
    /// still loads later.
    #[tokio::test]
    async fn test_pos_del_load_dropped_by_a_failing_sibling_can_be_loaded_later() {
        let tmp_dir = TempDir::new().unwrap();
        let schema = Arc::new(Schema::builder().build().unwrap());
        let invalid = write_pos_del_file(
            tmp_dir.path().join("invalid.parquet").to_str().unwrap(),
            vec![-1],
        );
        // Its read waits for the gate, so its load is in flight when `invalid` fails.
        let valid = write_pos_del_file(
            tmp_dir.path().join("gated.parquet").to_str().unwrap(),
            vec![1, 3],
        );
        let factory = Arc::new(gated_storage::GatedStorageFactory::default());
        let gate = Arc::clone(&factory.open);
        let file_io = FileIOBuilder::new(factory).build();
        let loader = CachingDeleteFileLoader::new(file_io, 10, Runtime::current());

        let err = loader
            .load_deletes(&[invalid, valid.clone()], Arc::clone(&schema))
            .await
            .unwrap()
            .err()
            .unwrap();
        assert!(err.message().contains("negative position"), "{err}");

        gate.store(true, Ordering::SeqCst);
        let filter = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            loader.load_deletes(&[valid], schema),
        )
        .await
        .expect("load waited on the dropped load")
        .unwrap()
        .unwrap();
        let positions: Vec<u64> = filter
            .get_delete_vector_for_path("data.parquet")
            .unwrap()
            .lock()
            .unwrap()
            .iter()
            .collect();
        assert_eq!(positions, vec![1, 3]);
    }

    #[tokio::test]
    async fn test_pos_del_load_can_be_retried_after_parse_failure() {
        let tmp_dir = TempDir::new().unwrap();
        let path = tmp_dir.path().join("pos-del.parquet");
        let path = path.to_str().unwrap();
        let schema = Arc::new(Schema::builder().build().unwrap());
        let loader = CachingDeleteFileLoader::new(FileIO::new_with_fs(), 10, Runtime::current());

        // The file opens but fails to parse, so the load is abandoned after the open.
        let invalid = write_pos_del_file(path, vec![-1]);
        let err = loader
            .load_deletes(&[invalid], Arc::clone(&schema))
            .await
            .unwrap()
            .err()
            .unwrap();
        assert!(err.message().contains("negative position"), "{err}");

        // Once the file is valid, the same loader loads it instead of waiting.
        let valid = write_pos_del_file(path, vec![1, 3]);
        let filter = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            loader.load_deletes(&[valid], schema),
        )
        .await
        .expect("retry waited on the failed load")
        .unwrap()
        .unwrap();
        let positions: Vec<u64> = filter
            .get_delete_vector_for_path("data.parquet")
            .unwrap()
            .lock()
            .unwrap()
            .iter()
            .collect();
        assert_eq!(positions, vec![1, 3]);
    }

    /// Top-level `f` (id 1) and `s.f` (id 3, in struct `s` with id 2), so a predicate that
    /// binds by leaf name would pick the wrong column.
    fn nested_eq_delete_table_schema() -> SchemaRef {
        Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::optional(1, "f", Type::Primitive(PrimitiveType::Long)).into(),
                    NestedField::optional(
                        2,
                        "s",
                        Type::Struct(StructType::new(vec![
                            NestedField::optional(3, "f", Type::Primitive(PrimitiveType::Long))
                                .into(),
                            NestedField::required(4, "g", Type::Primitive(PrimitiveType::Long))
                                .into(),
                        ])),
                    )
                    .into(),
                ])
                .build()
                .unwrap(),
        )
    }

    /// Loads one equality delete file with `equality_ids` through `load_deletes` and returns the
    /// sets the delete filter builds for a scan of `schema`.
    async fn load_eq_delete_sets(
        path: &str,
        equality_ids: Vec<i32>,
        schema: SchemaRef,
    ) -> Result<Vec<Arc<EqDeleteSet>>> {
        use crate::scan::FileScanTask;

        let eq_del = eq_delete_task(path, equality_ids);
        let task = FileScanTask::builder()
            .with_file_size_in_bytes(0)
            .with_start(0)
            .with_length(0)
            .with_data_file_path(format!("{path}.data"))
            .with_data_file_format(DataFileFormat::Parquet)
            .with_schema(schema.clone())
            .with_project_field_ids(vec![1, 2])
            .with_deletes(vec![eq_del])
            .with_case_sensitive(true)
            .build()
            .unwrap();
        let loader = CachingDeleteFileLoader::new(FileIO::new_with_fs(), 10, Runtime::current());
        let filter = loader
            .load_deletes(task.deletes(), task.schema_ref())
            .await
            .unwrap()?;
        filter.build_equality_delete_sets(&task).await
    }

    /// One set with `keys` over the `long` fields in `fields`, given as full name and field id.
    fn long_eq_delete_sets(
        fields: &[(&str, i32)],
        keys: &[&[Option<i64>]],
    ) -> Vec<Arc<EqDeleteSet>> {
        vec![Arc::new(EqDeleteSet {
            keys: keys
                .iter()
                .map(|key| EqDeleteKey(key.iter().map(|value| value.map(Datum::long)).collect()))
                .collect(),
            fields: fields
                .iter()
                .map(|(name, id)| (name.to_string(), *id, Type::Primitive(PrimitiveType::Long)))
                .collect(),
        })]
    }

    /// An equality delete task for the file at `path` on `equality_ids`.
    fn eq_delete_task(path: &str, equality_ids: Vec<i32>) -> FileScanTaskDeleteFile {
        FileScanTaskDeleteFile::builder()
            .with_file_path(path.to_string())
            .with_file_size_in_bytes(std::fs::metadata(path).unwrap().len())
            .with_file_type(DataContentType::EqualityDeletes)
            .with_file_format(DataFileFormat::Parquet)
            .with_partition_spec_id(0)
            .with_equality_ids(Some(equality_ids))
            .build()
            .unwrap()
    }

    /// Writes an equality delete file with `s.<name>` (field `id`) under its parent struct `s`,
    /// the way Java writes a nested equality field. `s_valid` marks the rows whose `s` is not
    /// null.
    fn write_struct_layout_eq_delete(
        path: &str,
        name: &str,
        id: &str,
        nullable: bool,
        values: Vec<i64>,
        s_valid: Option<Vec<bool>>,
    ) {
        let child = Arc::new(simple_field(name, DataType::Int64, nullable, id));
        let fields = Fields::from(vec![child]);
        let s_field = simple_field("s", DataType::Struct(fields.clone()), true, "2");
        let delete_schema = Arc::new(arrow_schema::Schema::new(vec![s_field]));
        let s = StructArray::new(
            fields,
            vec![Arc::new(Int64Array::from(values)) as ArrayRef],
            s_valid.map(Into::into),
        );
        let batch = RecordBatch::try_new(delete_schema.clone(), vec![Arc::new(s)]).unwrap();
        let mut writer =
            ArrowWriter::try_new(File::create(path).unwrap(), delete_schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }

    /// A row of `nested_eq_delete_table_schema`: `f`, then `s.f` and `s.g`, or a null `s`.
    type NestedRow = (Option<i64>, Option<(Option<i64>, i64)>);

    fn nested_rows_batch(schema: &Schema, rows: &[NestedRow]) -> RecordBatch {
        let arrow_schema = Arc::new(crate::arrow::schema_to_arrow_schema(schema).unwrap());
        let DataType::Struct(s_fields) = arrow_schema.field(1).data_type().clone() else {
            unreachable!()
        };
        let s = StructArray::new(
            s_fields,
            vec![
                Arc::new(Int64Array::from_iter(
                    rows.iter().map(|(_, s)| s.and_then(|s| s.0)),
                )) as ArrayRef,
                Arc::new(Int64Array::from_iter_values(
                    rows.iter().map(|(_, s)| s.map_or(0, |s| s.1)),
                )) as ArrayRef,
            ],
            Some(
                rows.iter()
                    .map(|(_, s)| s.is_some())
                    .collect::<Vec<_>>()
                    .into(),
            ),
        );
        RecordBatch::try_new(arrow_schema, vec![
            Arc::new(Int64Array::from_iter(rows.iter().map(|(f, _)| *f))) as ArrayRef,
            Arc::new(s) as ArrayRef,
        ])
        .unwrap()
    }

    /// Writes `rows` as an equality delete file on `equality_ids` with `EqualityDeleteWriter`
    /// and returns its path.
    async fn write_eq_delete_with_writer(
        dir: &TempDir,
        schema: SchemaRef,
        equality_ids: Vec<i32>,
        rows: RecordBatch,
    ) -> String {
        use crate::writer::base_writer::equality_delete_writer::{
            EqualityDeleteFileWriterBuilder, EqualityDeleteWriterConfig,
        };
        use crate::writer::file_writer::ParquetWriterBuilder;
        use crate::writer::file_writer::location_generator::{
            DefaultFileNameGenerator, DefaultLocationGenerator,
        };
        use crate::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
        use crate::writer::{IcebergWriter, IcebergWriterBuilder};

        let config = EqualityDeleteWriterConfig::new(equality_ids, schema).unwrap();
        let delete_schema = arrow_schema_to_schema(config.projected_arrow_schema_ref()).unwrap();
        let rolling = RollingFileWriterBuilder::new_with_default_file_size(
            ParquetWriterBuilder::new(WriterProperties::builder().build(), Arc::new(delete_schema)),
            FileIO::new_with_fs(),
            DefaultLocationGenerator::with_data_location(dir.path().to_str().unwrap().to_string()),
            DefaultFileNameGenerator::new("eq-del".to_string(), None, DataFileFormat::Parquet),
        );
        let mut writer = EqualityDeleteFileWriterBuilder::new(rolling, config)
            .build(None)
            .await
            .unwrap();
        writer.write(rows).await.unwrap();
        let data_file = writer.close().await.unwrap().pop().unwrap();
        data_file.file_path().to_string()
    }

    /// A delete file in Java's layout: `s.f` under its parent struct `s`.
    #[tokio::test]
    async fn test_nested_field_equality_delete_in_struct_layout() {
        let tmp_dir = TempDir::new().unwrap();
        let schema = nested_eq_delete_table_schema();
        let path = format!("{}/eq-delete.parquet", tmp_dir.path().to_str().unwrap());
        write_struct_layout_eq_delete(&path, "f", "3", true, vec![7], None);

        let sets = load_eq_delete_sets(&path, vec![3], schema).await.unwrap();
        assert_eq!(sets, long_eq_delete_sets(&[("s.f", 3)], &[&[Some(7)]]));
    }

    /// A delete file in the layout earlier versions of `EqualityDeleteWriter` wrote: `s.f` as
    /// a top-level column.
    #[tokio::test]
    async fn test_nested_field_equality_delete_in_top_level_layout() {
        let tmp_dir = TempDir::new().unwrap();
        let schema = nested_eq_delete_table_schema();
        let path = format!("{}/eq-delete.parquet", tmp_dir.path().to_str().unwrap());
        let delete_schema = Arc::new(arrow_schema::Schema::new(vec![simple_field(
            "f",
            DataType::Int64,
            true,
            "3",
        )]));
        let batch =
            RecordBatch::try_new(delete_schema.clone(), vec![
                Arc::new(Int64Array::from(vec![7])) as ArrayRef,
            ])
            .unwrap();
        let mut writer =
            ArrowWriter::try_new(File::create(&path).unwrap(), delete_schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let sets = load_eq_delete_sets(&path, vec![3], schema).await.unwrap();
        assert_eq!(sets, long_eq_delete_sets(&[("s.f", 3)], &[&[Some(7)]]));
    }

    /// A delete file from `EqualityDeleteWriter`, which writes `s.f` under `s`.
    #[tokio::test]
    async fn test_nested_field_equality_delete_from_equality_delete_writer() {
        let tmp_dir = TempDir::new().unwrap();
        let schema = nested_eq_delete_table_schema();
        let rows = nested_rows_batch(&schema, &[(Some(1), Some((Some(7), 0)))]);
        let path = write_eq_delete_with_writer(&tmp_dir, schema.clone(), vec![3], rows).await;

        let sets = load_eq_delete_sets(&path, vec![3], schema).await.unwrap();
        assert_eq!(sets, long_eq_delete_sets(&[("s.f", 3)], &[&[Some(7)]]));
    }

    /// A delete row with a null `s` on the required `s.g`. The file stores 0 for `g` under the
    /// null `s`, which loads as a null key, not as 0.
    #[tokio::test]
    async fn test_required_nested_field_under_null_struct_loads_as_null() {
        let tmp_dir = TempDir::new().unwrap();
        let schema = nested_eq_delete_table_schema();
        let path = format!("{}/eq-delete.parquet", tmp_dir.path().to_str().unwrap());
        write_struct_layout_eq_delete(&path, "g", "4", false, vec![0], Some(vec![false]));

        let sets = load_eq_delete_sets(&path, vec![4], schema).await.unwrap();
        assert_eq!(sets, long_eq_delete_sets(&[("s.g", 4)], &[&[None]]));
    }

    /// The nesting worked out for the first batch of a file is reused for the next ones.
    #[tokio::test]
    async fn test_equality_delete_stream_nests_every_batch() {
        let schema = nested_eq_delete_table_schema();
        let flat_schema = Arc::new(arrow_schema::Schema::new(vec![simple_field(
            "f",
            DataType::Int64,
            true,
            "3",
        )]));
        let batch = |value: i64| {
            RecordBatch::try_new(flat_schema.clone(), vec![
                Arc::new(Int64Array::from(vec![value])) as ArrayRef,
            ])
            .unwrap()
        };
        let input = Box::pin(futures::stream::iter(vec![Ok(batch(7)), Ok(batch(8))]))
            as ArrowRecordBatchStream;

        let batches: Vec<RecordBatch> =
            evolve_equality_delete_stream(input, equality_delete_schema(&schema, &[3]).unwrap())
                .unwrap()
                .try_collect()
                .await
                .unwrap();
        let values: Vec<i64> = batches
            .iter()
            .map(|batch| {
                batch
                    .column(0)
                    .as_struct()
                    .column(0)
                    .as_primitive::<arrow_array::types::Int64Type>()
                    .value(0)
            })
            .collect();
        assert_eq!(values, vec![7, 8]);
    }

    /// A batch with a different schema gets its own nesting: a flat `s.f`, then `s.f` under `s`,
    /// then a flat one again.
    #[tokio::test]
    async fn test_equality_delete_stream_renests_on_schema_change() {
        let schema = nested_eq_delete_table_schema();
        let flat_schema = Arc::new(arrow_schema::Schema::new(vec![simple_field(
            "f",
            DataType::Int64,
            true,
            "3",
        )]));
        let flat = |value: i64| {
            RecordBatch::try_new(flat_schema.clone(), vec![
                Arc::new(Int64Array::from(vec![value])) as ArrayRef,
            ])
            .unwrap()
        };
        let s_fields = Fields::from(vec![simple_field("f", DataType::Int64, true, "3")]);
        let struct_schema = Arc::new(arrow_schema::Schema::new(vec![simple_field(
            "s",
            DataType::Struct(s_fields.clone()),
            true,
            "2",
        )]));
        let nested = |value: i64| {
            let s = StructArray::new(
                s_fields.clone(),
                vec![Arc::new(Int64Array::from(vec![value])) as ArrayRef],
                None,
            );
            RecordBatch::try_new(struct_schema.clone(), vec![Arc::new(s) as ArrayRef]).unwrap()
        };
        let input = Box::pin(futures::stream::iter(vec![
            Ok(flat(7)),
            Ok(nested(8)),
            Ok(flat(9)),
        ])) as ArrowRecordBatchStream;

        let batches: Vec<RecordBatch> =
            evolve_equality_delete_stream(input, equality_delete_schema(&schema, &[3]).unwrap())
                .unwrap()
                .try_collect()
                .await
                .unwrap();
        let values: Vec<i64> = batches
            .iter()
            .map(|batch| {
                batch
                    .column(0)
                    .as_struct()
                    .column(0)
                    .as_primitive::<arrow_array::types::Int64Type>()
                    .value(0)
            })
            .collect();
        assert_eq!(values, vec![7, 8, 9]);
    }

    /// `s.f` and `s.g` from `EqualityDeleteWriter` are two top-level columns that go back under
    /// one `s`.
    #[tokio::test]
    async fn test_two_equality_fields_under_one_parent_from_equality_delete_writer() {
        let tmp_dir = TempDir::new().unwrap();
        let schema = nested_eq_delete_table_schema();
        let rows = nested_rows_batch(&schema, &[(Some(1), Some((Some(7), 5)))]);
        let path = write_eq_delete_with_writer(&tmp_dir, schema.clone(), vec![3, 4], rows).await;

        let sets = load_eq_delete_sets(&path, vec![3, 4], schema)
            .await
            .unwrap();
        assert_eq!(
            sets,
            long_eq_delete_sets(&[("s.f", 3), ("s.g", 4)], &[&[Some(7), Some(5)]])
        );
    }

    /// `f` (id 1) and the required `a.b.c` (id 4, in `b` with id 3, in `a` with id 2).
    fn two_level_eq_delete_table_schema() -> SchemaRef {
        Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::optional(1, "f", Type::Primitive(PrimitiveType::Long)).into(),
                    NestedField::optional(
                        2,
                        "a",
                        Type::Struct(StructType::new(vec![
                            NestedField::optional(
                                3,
                                "b",
                                Type::Struct(StructType::new(vec![
                                    NestedField::required(
                                        4,
                                        "c",
                                        Type::Primitive(PrimitiveType::Long),
                                    )
                                    .into(),
                                ])),
                            )
                            .into(),
                        ])),
                    )
                    .into(),
                ])
                .build()
                .unwrap(),
        )
    }

    /// A batch of `two_level_eq_delete_table_schema` holding `c`, with `a` and `b` valid where
    /// `a_valid` and `b_valid` say so.
    fn two_level_rows_batch(c: Vec<i64>, a_valid: Vec<bool>, b_valid: Vec<bool>) -> RecordBatch {
        let schema = two_level_eq_delete_table_schema();
        let arrow_schema = Arc::new(crate::arrow::schema_to_arrow_schema(&schema).unwrap());
        let DataType::Struct(a_fields) = arrow_schema.field(1).data_type().clone() else {
            unreachable!()
        };
        let DataType::Struct(b_fields) = a_fields[0].data_type().clone() else {
            unreachable!()
        };
        let rows = c.len();
        let b = StructArray::new(
            b_fields,
            vec![Arc::new(Int64Array::from(c)) as ArrayRef],
            Some(b_valid.into()),
        );
        let a = StructArray::new(
            a_fields,
            vec![Arc::new(b) as ArrayRef],
            Some(a_valid.into()),
        );
        RecordBatch::try_new(arrow_schema, vec![
            Arc::new(Int64Array::from(vec![0; rows])) as ArrayRef,
            Arc::new(a) as ArrayRef,
        ])
        .unwrap()
    }

    /// `a.b.c` from `EqualityDeleteWriter`, a top-level column that goes back under `b` and `a`.
    #[tokio::test]
    async fn test_two_level_nested_equality_delete_from_equality_delete_writer() {
        let tmp_dir = TempDir::new().unwrap();
        let schema = two_level_eq_delete_table_schema();
        let rows = two_level_rows_batch(vec![7], vec![true], vec![true]);
        let path = write_eq_delete_with_writer(&tmp_dir, schema.clone(), vec![4], rows).await;

        let sets = load_eq_delete_sets(&path, vec![4], schema).await.unwrap();
        assert_eq!(sets, long_eq_delete_sets(&[("a.b.c", 4)], &[&[Some(7)]]));
    }

    /// `a.b.c` under its parents, the way Java writes it. The required `c` reads back as a
    /// value under a null `a` and under a null `b`, and loads as null there, so those rows give
    /// a null key.
    #[tokio::test]
    async fn test_two_level_nested_equality_delete_in_struct_layout_with_null_parents() {
        let tmp_dir = TempDir::new().unwrap();
        let schema = two_level_eq_delete_table_schema();
        let path = format!("{}/eq-delete.parquet", tmp_dir.path().to_str().unwrap());
        let rows = two_level_rows_batch(vec![5, 6, 7], vec![false, true, true], vec![
            true, false, true,
        ]);
        let batch = rows.project(&[1]).unwrap();
        let mut writer =
            ArrowWriter::try_new(File::create(&path).unwrap(), batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let sets = load_eq_delete_sets(&path, vec![4], schema).await.unwrap();
        assert_eq!(
            sets,
            long_eq_delete_sets(&[("a.b.c", 4)], &[&[None], &[Some(7)]])
        );
    }

    /// `s.f` under a required `s`: the `s` put back over a flat `s.f` is required too, and the
    /// delete loads the same as under an optional `s`.
    #[tokio::test]
    async fn test_nested_equality_delete_under_required_parent() {
        let schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::optional(1, "f", Type::Primitive(PrimitiveType::Long)).into(),
                    NestedField::required(
                        2,
                        "s",
                        Type::Struct(StructType::new(vec![
                            NestedField::optional(3, "f", Type::Primitive(PrimitiveType::Long))
                                .into(),
                        ])),
                    )
                    .into(),
                ])
                .build()
                .unwrap(),
        );
        let flat_schema = Arc::new(arrow_schema::Schema::new(vec![simple_field(
            "f",
            DataType::Int64,
            true,
            "3",
        )]));
        let flat = RecordBatch::try_new(flat_schema, vec![
            Arc::new(Int64Array::from(vec![7])) as ArrayRef
        ])
        .unwrap();
        let input = Box::pin(futures::stream::iter(vec![Ok(flat)])) as ArrowRecordBatchStream;
        let batches: Vec<RecordBatch> =
            evolve_equality_delete_stream(input, equality_delete_schema(&schema, &[3]).unwrap())
                .unwrap()
                .try_collect()
                .await
                .unwrap();
        assert!(!batches[0].schema().field(0).is_nullable());

        let tmp_dir = TempDir::new().unwrap();
        let s_fields = Fields::from(vec![simple_field("f", DataType::Int64, true, "3")]);
        let s = StructArray::new(
            s_fields.clone(),
            vec![Arc::new(Int64Array::from(vec![7])) as ArrayRef],
            None,
        );
        let arrow_schema = Arc::new(arrow_schema::Schema::new(vec![
            simple_field("f", DataType::Int64, true, "1"),
            simple_field("s", DataType::Struct(s_fields), false, "2"),
        ]));
        let rows = RecordBatch::try_new(arrow_schema, vec![
            Arc::new(Int64Array::from(vec![1])) as ArrayRef,
            Arc::new(s) as ArrayRef,
        ])
        .unwrap();
        let path = write_eq_delete_with_writer(&tmp_dir, schema.clone(), vec![3], rows).await;
        let sets = load_eq_delete_sets(&path, vec![3], schema).await.unwrap();
        assert_eq!(sets, long_eq_delete_sets(&[("s.f", 3)], &[&[Some(7)]]));
    }

    /// An equality id the scan schema does not have is an error, not a column to skip. The check
    /// runs before the load of the file is claimed, so loading it again through the same loader
    /// fails the same way instead of waiting on the first load.
    #[tokio::test]
    async fn test_equality_delete_with_id_missing_from_schema_fails() {
        let tmp_dir = TempDir::new().unwrap();
        // Columns y (id 2) and z (id 3).
        let path = setup_write_equality_delete_file_1(tmp_dir.path().to_str().unwrap());
        let schema = nested_eq_delete_table_schema();
        let eq_del = eq_delete_task(&path, vec![1, 9]);
        let loader = CachingDeleteFileLoader::new(FileIO::new_with_fs(), 10, Runtime::current());

        for _ in 0..2 {
            let loaded = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                loader.load_deletes(std::slice::from_ref(&eq_del), schema.clone()),
            )
            .await
            .expect("the load waited on an earlier failed load")
            .unwrap();
            let Err(err) = loaded else {
                panic!("expected an error for field id 9");
            };
            assert_eq!(err.kind(), ErrorKind::DataInvalid);
            assert!(err.message().contains("field id 9"), "{err}");
        }
    }

    #[tokio::test]
    async fn test_rejected_equality_delete_does_not_leave_cache_loading() {
        use crate::arrow::ArrowReaderBuilder;
        use crate::scan::{FileScanTask, FileScanTaskStream};

        let tmp_dir = TempDir::new().unwrap();
        let schema = Arc::new(
            Schema::builder()
                .with_schema_id(1)
                .with_fields(vec![
                    NestedField::optional(1, "x", Type::Primitive(PrimitiveType::Int)).into(),
                ])
                .build()
                .unwrap(),
        );

        let write_parquet = |path: &str, batch: &RecordBatch| {
            let mut writer =
                ArrowWriter::try_new(File::create(path).unwrap(), batch.schema(), None).unwrap();
            writer.write(batch).unwrap();
            writer.close().unwrap();
        };

        let eq_del_path = format!(
            "{}/eq-delete-no-id.parquet",
            tmp_dir.path().to_str().unwrap()
        );
        let eq_del_schema = Arc::new(arrow_schema::Schema::new(vec![Field::new(
            "x",
            DataType::Int32,
            true,
        )]));
        let eq_del_batch =
            RecordBatch::try_new(eq_del_schema, vec![
                Arc::new(Int32Array::from(vec![Some(7)])) as ArrayRef,
            ])
            .unwrap();
        write_parquet(&eq_del_path, &eq_del_batch);
        let eq_del = eq_delete_task(&eq_del_path, vec![1]);

        let data_arrow_schema = Arc::new(arrow_schema::Schema::new(vec![simple_field(
            "x",
            DataType::Int32,
            true,
            "1",
        )]));
        let make_task = |name: &str, value: i32| {
            let path = format!("{}/{name}", tmp_dir.path().to_str().unwrap());
            let batch = RecordBatch::try_new(data_arrow_schema.clone(), vec![Arc::new(
                Int32Array::from(vec![Some(value)]),
            )
                as ArrayRef])
            .unwrap();
            write_parquet(&path, &batch);
            FileScanTask::builder()
                .with_file_size_in_bytes(std::fs::metadata(&path).unwrap().len())
                .with_start(0)
                .with_length(0)
                .with_data_file_path(path)
                .with_data_file_format(DataFileFormat::Parquet)
                .with_schema(schema.clone())
                .with_project_field_ids(vec![1])
                .with_deletes(vec![eq_del.clone()])
                .with_case_sensitive(true)
                .build()
                .unwrap()
        };

        let task_1 = make_task("data-1.parquet", 7);
        let task_2 = make_task("data-2.parquet", 8);
        let reader = ArrowReaderBuilder::new(FileIO::new_with_fs(), Runtime::current()).build();

        for (attempt, (reader, task)) in
            [(reader.clone(), task_1.clone()), (reader.clone(), task_2)]
                .into_iter()
                .enumerate()
        {
            let tasks = Box::pin(futures::stream::iter(vec![Ok(task)])) as FileScanTaskStream;
            let err = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                reader.read(tasks).unwrap().stream().try_collect::<Vec<_>>(),
            )
            .await
            .unwrap_or_else(|_| panic!("read attempt {attempt} hung on rejected equality delete"))
            .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::DataInvalid);
        }

        let valid_eq_del_batch =
            RecordBatch::try_new(data_arrow_schema, vec![
                Arc::new(Int32Array::from(vec![Some(7)])) as ArrayRef,
            ])
            .unwrap();
        write_parquet(&eq_del_path, &valid_eq_del_batch);
        let valid_eq_del = eq_delete_task(&eq_del_path, vec![1]);
        let task_3 = FileScanTask::builder()
            .with_file_size_in_bytes(task_1.file_size_in_bytes())
            .with_start(0)
            .with_length(0)
            .with_data_file_path(task_1.data_file_path().to_string())
            .with_data_file_format(DataFileFormat::Parquet)
            .with_schema(schema)
            .with_project_field_ids(vec![1])
            .with_deletes(vec![valid_eq_del])
            .with_case_sensitive(true)
            .build()
            .unwrap();
        let tasks = Box::pin(futures::stream::iter(vec![Ok(task_3)])) as FileScanTaskStream;
        let batches = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            reader.read(tasks).unwrap().stream().try_collect::<Vec<_>>(),
        )
        .await
        .expect("retry read hung after previous rejected equality delete")
        .unwrap();
        let remaining_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(remaining_rows, 0);
    }

    /// `s.f = 7` matches only the first row: the second has a top-level `f` of 7 and the third
    /// a null `s`.
    const NESTED_ROWS: &[NestedRow] = &[
        (Some(1), Some((Some(7), 0))),
        (Some(7), Some((Some(1), 1))),
        (Some(2), None),
        (Some(3), Some((Some(8), 2))),
    ];

    /// Scans a data file of `nested_eq_delete_table_schema` holding `NESTED_ROWS` with `deletes`
    /// applied, and returns the top-level `f` of the rows left.
    async fn scan_nested_rows(
        dir: &TempDir,
        deletes: Vec<FileScanTaskDeleteFile>,
    ) -> Vec<Option<i64>> {
        use crate::arrow::ArrowReaderBuilder;
        use crate::scan::{FileScanTask, FileScanTaskStream};

        let schema = nested_eq_delete_table_schema();
        let batch = nested_rows_batch(&schema, NESTED_ROWS);
        let path = format!("{}/data.parquet", dir.path().to_str().unwrap());
        let mut writer =
            ArrowWriter::try_new(File::create(&path).unwrap(), batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let task = FileScanTask::builder()
            .with_file_size_in_bytes(std::fs::metadata(&path).unwrap().len())
            .with_start(0)
            .with_length(0)
            .with_data_file_path(path)
            .with_data_file_format(DataFileFormat::Parquet)
            .with_schema(schema)
            .with_project_field_ids(vec![1, 2])
            .with_deletes(deletes)
            .with_case_sensitive(true)
            .build()
            .unwrap();
        let tasks = Box::pin(futures::stream::iter(vec![Ok(task)])) as FileScanTaskStream;
        let batches: Vec<RecordBatch> =
            ArrowReaderBuilder::new(FileIO::new_with_fs(), Runtime::current())
                .build()
                .read(tasks)
                .unwrap()
                .stream()
                .try_collect()
                .await
                .unwrap();
        batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_primitive::<arrow_array::types::Int64Type>()
                    .iter()
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    #[tokio::test]
    #[ignore = "applying a nested equality delete on scan needs #2906"]
    async fn test_scan_applies_nested_equality_delete_in_struct_layout() {
        let tmp_dir = TempDir::new().unwrap();
        let path = format!("{}/eq-delete.parquet", tmp_dir.path().to_str().unwrap());
        write_struct_layout_eq_delete(&path, "f", "3", true, vec![7], None);

        let left = scan_nested_rows(&tmp_dir, vec![eq_delete_task(&path, vec![3])]).await;
        assert_eq!(left, vec![Some(7), Some(2), Some(3)]);
    }

    #[tokio::test]
    #[ignore = "applying a nested equality delete on scan needs #2906"]
    async fn test_scan_applies_nested_equality_delete_from_equality_delete_writer() {
        let tmp_dir = TempDir::new().unwrap();
        let schema = nested_eq_delete_table_schema();
        let rows = nested_rows_batch(&schema, &NESTED_ROWS[..1]);
        let path = write_eq_delete_with_writer(&tmp_dir, schema, vec![3], rows).await;

        let left = scan_nested_rows(&tmp_dir, vec![eq_delete_task(&path, vec![3])]).await;
        assert_eq!(left, vec![Some(7), Some(2), Some(3)]);
    }

    /// A delete row with a null `s` on `s.g`, which is required inside the optional `s`, deletes
    /// the data rows whose `s` is null. Until #3306, the `s.g IS NOT NULL` it loads as binds to
    /// `AlwaysTrue` (#3292) and the scan keeps those rows.
    #[tokio::test]
    #[ignore = "needs #2906 to apply nested equality deletes and #3306 to bind IS NULL on s.g"]
    async fn test_scan_applies_null_parent_equality_delete_on_required_nested_field() {
        let tmp_dir = TempDir::new().unwrap();
        let path = format!("{}/eq-delete.parquet", tmp_dir.path().to_str().unwrap());
        write_struct_layout_eq_delete(&path, "g", "4", false, vec![0], Some(vec![false]));

        let left = scan_nested_rows(&tmp_dir, vec![eq_delete_task(&path, vec![4])]).await;
        assert_eq!(left, vec![Some(1), Some(7), Some(3)]);
    }
}
