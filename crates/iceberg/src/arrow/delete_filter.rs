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
use std::hash::{Hash, Hasher};
use std::sync::{Arc, Mutex, OnceLock, PoisonError, RwLock};

use moka::future::Cache;
use tokio::sync::Notify;
use tokio::sync::futures::OwnedNotified;
use tokio::sync::oneshot::Receiver;

use crate::arrow::caching_delete_file_loader::EqDeleteSet;
use crate::delete_vector::DeleteVector;
use crate::runtime::Runtime;
use crate::scan::{FileScanTask, FileScanTaskDeleteFile};
use crate::spec::{DataContentType, Type};
use crate::{Error, ErrorKind, Result};

/// Maximum combined weight retained across all cached merged equality-delete sets per
/// [`DeleteFilter`]. Each entry's weight accounts for both the merged set's keys and the
/// owned path strings stored in its cache key, bounding memory even when many tasks reference
/// long lists of delete files with few distinct keys.
const MAX_MERGED_EQ_DELETE_CACHE_WEIGHT: u64 = 1_000_000;

fn merged_eq_delete_entry_weight(key: &MergedEqDeleteCacheKey, value: &Arc<EqDeleteSet>) -> u32 {
    let path_bytes: usize = key.paths.iter().map(String::len).sum();
    value
        .keys
        .len()
        .saturating_add(key.paths.len())
        .saturating_add(path_bytes / 64)
        .clamp(1, u32::MAX as usize) as u32
}

/// Cache key for a merged equality-delete set shared across scan tasks.
#[derive(Debug, Clone, PartialEq, Eq)]
struct MergedEqDeleteCacheKey {
    /// Sorted, deduplicated equality-delete file paths belonging to this layout group.
    paths: Vec<String>,
    /// Target `(name, field_id, field_type)` tuples in the task schema so tasks with promoted
    /// or renamed columns never alias an incompatible merged set.
    fields: Vec<(String, i32, Type)>,
}

impl Hash for MergedEqDeleteCacheKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.paths.hash(state);
        self.fields.len().hash(state);
        for (name, id, _) in &self.fields {
            name.hash(state);
            id.hash(state);
        }
    }
}

#[derive(Debug)]
enum EqDelState {
    Loading(Arc<Notify>),
    Loaded(Arc<EqDeleteSet>),
}

/// State tracking for positional delete files.
/// Unlike equality deletes, positional deletes must be fully loaded before
/// the ArrowReader proceeds because retrieval is synchronous and non-blocking.
#[derive(Debug)]
enum PosDelState {
    /// The file is currently being loaded by a task.
    /// Other tasks wait on the attempt for it to finish or fail.
    Loading(Arc<PosDelAttempt>),
    /// The file has been fully loaded and merged into the delete vector map.
    Loaded,
}

#[derive(Debug, Default)]
struct DeleteFileFilterState {
    delete_vectors: HashMap<String, Arc<Mutex<DeleteVector>>>,
    equality_deletes: HashMap<String, EqDelState>,
    positional_deletes: HashMap<String, PosDelState>,
}

#[derive(Clone, Debug)]
pub(crate) struct DeleteFilter {
    state: Arc<RwLock<DeleteFileFilterState>>,
    /// Lazily initialized bounded cache of merged [`EqDeleteSet`]s so multiple scan tasks
    /// referencing the same equality-delete files share one unioned `Arc<EqDeleteSet>`.
    merged_eq_deletes: Arc<OnceLock<Cache<MergedEqDeleteCacheKey, Arc<EqDeleteSet>>>>,
    runtime: Runtime,
}

/// One attempt to load a positional delete file, shared with the tasks waiting on it.
#[derive(Debug, Default)]
pub(crate) struct PosDelAttempt {
    notify: Arc<Notify>,
    /// Set when the load fails, so the tasks waiting on it get the error instead of
    /// each opening the file again.
    failure: OnceLock<(ErrorKind, String)>,
}

/// A wait on another task's positional delete load, from [`PosDelLoadAction::WaitFor`].
pub(crate) struct PosDelWait {
    notified: OwnedNotified,
    attempt: Arc<PosDelAttempt>,
}

impl PosDelWait {
    /// Waits for the load to end. Returns its error if it failed. `Ok` means it finished
    /// or was dropped without an error, so the caller must call
    /// [`DeleteFilter::try_start_pos_del_load`] again rather than assume the file is loaded.
    pub(crate) async fn wait(self) -> Result<()> {
        self.notified.await;
        match self.attempt.failure.get() {
            Some((kind, message)) => Err(Error::new(*kind, message.clone())),
            None => Ok(()),
        }
    }
}

/// Action to take when trying to start loading a positional delete file
pub(crate) enum PosDelLoadAction {
    /// The file is not loaded, the caller should load it and call
    /// [`PosDelLoadGuard::finish`] once its delete vectors are merged.
    Load(PosDelLoadGuard),
    /// The file is already loaded, nothing to do.
    AlreadyLoaded,
    /// The file is currently being loaded by another task.
    /// The caller *must* await [`PosDelWait::wait`] to ensure data availability before
    /// returning, as subsequent access (get_delete_vector) is synchronous. The
    /// wait is created under the state lock so it cannot miss the loader's
    /// `notify_waiters()` (which stores no permit).
    WaitFor(PosDelWait),
}

/// Ownership of an in-progress positional delete load, returned by
/// [`DeleteFilter::try_start_pos_del_load`].
///
/// [`finish`](Self::finish) marks the file loaded. [`fail`](Self::fail) hands the error to
/// the tasks waiting on this attempt. Dropping the guard without finishing removes the
/// `Loading` marker and wakes the waiters, so a later attempt can load the file instead of
/// waiting forever.
pub(crate) struct PosDelLoadGuard {
    filter: DeleteFilter,
    file_path: String,
    attempt: Arc<PosDelAttempt>,
    finished: bool,
}

impl PosDelLoadGuard {
    /// Marks the file as loaded and wakes any waiters.
    pub(crate) fn finish(mut self) {
        self.finished = true;
        self.filter.finish_pos_del_load(&self.file_path);
    }

    /// Ends the load with `error`, which the tasks waiting on it return. Later calls to
    /// [`DeleteFilter::try_start_pos_del_load`] start a new attempt.
    pub(crate) fn fail(self, error: &Error) {
        let _ = self.attempt.failure.set((error.kind(), error.to_string()));
    }
}

impl Drop for PosDelLoadGuard {
    fn drop(&mut self) {
        if !self.finished {
            self.filter.abandon_pos_del_load(&self.file_path);
        }
    }
}

impl DeleteFilter {
    /// Create a new DeleteFilter with the given runtime.
    pub(crate) fn new(runtime: Runtime) -> Self {
        Self {
            state: Arc::new(RwLock::new(DeleteFileFilterState::default())),
            merged_eq_deletes: Arc::new(OnceLock::new()),
            runtime,
        }
    }

    fn merged_eq_delete_cache(&self) -> &Cache<MergedEqDeleteCacheKey, Arc<EqDeleteSet>> {
        self.merged_eq_deletes.get_or_init(|| {
            Cache::builder()
                .max_capacity(MAX_MERGED_EQ_DELETE_CACHE_WEIGHT)
                .weigher(merged_eq_delete_entry_weight)
                .build()
        })
    }

    /// Retrieve a delete vector for the data file associated with a given file scan task
    pub(crate) fn get_delete_vector(
        &self,
        file_scan_task: &FileScanTask,
    ) -> Option<Arc<Mutex<DeleteVector>>> {
        self.get_delete_vector_for_path(file_scan_task.data_file_path())
    }

    /// Retrieve a delete vector for a data file
    pub(crate) fn get_delete_vector_for_path(
        &self,
        data_file_path: &str,
    ) -> Option<Arc<Mutex<DeleteVector>>> {
        self.state
            .read()
            .ok()
            .and_then(|st| st.delete_vectors.get(data_file_path).cloned())
    }

    pub(crate) fn try_start_eq_del_load(&self, file_path: &str) -> Option<Arc<Notify>> {
        let mut state = self.state.write().unwrap();

        // Skip if already loaded/loading - another task owns it
        if state.equality_deletes.contains_key(file_path) {
            return None;
        }

        // Mark as loading to prevent duplicate work
        let notifier = Arc::new(Notify::new());
        state
            .equality_deletes
            .insert(file_path.to_string(), EqDelState::Loading(notifier.clone()));

        Some(notifier)
    }

    /// Attempts to mark a positional delete file as "loading".
    ///
    /// Returns an action dictating whether the caller should load the file,
    /// wait for another task to load it, or do nothing.
    pub(crate) fn try_start_pos_del_load(&self, file_path: &str) -> PosDelLoadAction {
        let mut state = self.state.write().unwrap();

        if let Some(state) = state.positional_deletes.get(file_path) {
            match state {
                PosDelState::Loaded => return PosDelLoadAction::AlreadyLoaded,
                PosDelState::Loading(attempt) => {
                    return PosDelLoadAction::WaitFor(PosDelWait {
                        notified: attempt.notify.clone().notified_owned(),
                        attempt: attempt.clone(),
                    });
                }
            }
        }

        let attempt = Arc::new(PosDelAttempt::default());
        state
            .positional_deletes
            .insert(file_path.to_string(), PosDelState::Loading(attempt.clone()));

        PosDelLoadAction::Load(PosDelLoadGuard {
            filter: self.clone(),
            file_path: file_path.to_string(),
            attempt,
            finished: false,
        })
    }

    /// Marks a positional delete file as successfully loaded and notifies any waiting tasks.
    fn finish_pos_del_load(&self, file_path: &str) {
        let notify = {
            let mut state = self.state.write().unwrap();
            if let Some(PosDelState::Loading(attempt)) = state
                .positional_deletes
                .insert(file_path.to_string(), PosDelState::Loaded)
            {
                Some(attempt)
            } else {
                None
            }
        };

        if let Some(attempt) = notify {
            attempt.notify.notify_waiters();
        }
    }

    /// Removes the `Loading` marker of a positional delete file whose load failed or was
    /// dropped, and wakes the tasks waiting on it.
    fn abandon_pos_del_load(&self, file_path: &str) {
        // This runs from `Drop`, possibly while unwinding from a panic that poisoned the
        // lock; a second panic here would abort.
        let removed = self
            .state
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .positional_deletes
            .remove(file_path);
        debug_assert!(matches!(removed, Some(PosDelState::Loading(_))));
        if let Some(PosDelState::Loading(attempt)) = removed {
            attempt.notify.notify_waiters();
        }
    }

    /// Retrieve the equality delete set for a given eq delete file path
    pub(crate) async fn get_equality_delete_set_for_delete_file_path(
        &self,
        file_path: &str,
    ) -> Option<Arc<EqDeleteSet>> {
        // Build the `Notified` while holding the read lock. `notified_owned()` records tokio's
        // `notify_waiters_calls` counter at construction and completes on first poll if that
        // counter has since advanced. Reading the counter under the lock guarantees it is taken
        // before `insert_equality_delete` can advance it via `notify_waiters()`, so the
        // notification is never missed even though we `.await` after releasing the lock.
        let notified = {
            match self.state.read().unwrap().equality_deletes.get(file_path) {
                None => return None,
                Some(EqDelState::Loading(notifier)) => notifier.clone().notified_owned(),
                Some(EqDelState::Loaded(set)) => {
                    return Some(set.clone());
                }
            }
        };

        notified.await;

        match self.state.read().unwrap().equality_deletes.get(file_path) {
            Some(EqDelState::Loaded(set)) => Some(set.clone()),
            _ => unreachable!("Cannot be any other state than loaded"),
        }
    }

    /// Builds the equality-delete sets applicable to the given task, one per distinct
    /// equality-column layout.
    pub(crate) async fn build_equality_delete_sets(
        &self,
        file_scan_task: &FileScanTask,
    ) -> Result<Vec<Arc<EqDeleteSet>>> {
        let mut groups: HashMap<Vec<i32>, Vec<(&str, Arc<EqDeleteSet>)>> = HashMap::new();
        for delete in file_scan_task.deletes() {
            if !is_equality_delete(delete) {
                continue;
            }

            let Some(set) = self
                .get_equality_delete_set_for_delete_file_path(delete.file_path())
                .await
            else {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    format!(
                        "Missing equality delete set for delete file '{}'",
                        delete.file_path()
                    ),
                ));
            };

            let layout = set.fields.iter().map(|(_, id, _)| *id).collect();
            groups
                .entry(layout)
                .or_default()
                .push((delete.file_path(), set));
        }

        let task_schema = file_scan_task.schema_ref();
        let mut result = Vec::with_capacity(groups.len());
        for mut entries in groups.into_values() {
            // Canonicalize path order and deduplicate identical delete file references so tasks
            // listing the same delete files in different orders hit the same cache entry.
            entries.sort_by_key(|(a, _)| *a);
            entries.dedup_by(|(a, _), (b, _)| a == b);

            if entries.len() == 1 {
                result.push(entries.pop().unwrap().1.convert_to_schema(&task_schema)?);
            } else {
                let fields = entries[0].1.fields_in_schema(&task_schema)?;
                let paths: Vec<String> = entries.iter().map(|(p, _)| (*p).to_string()).collect();
                let cache_key = MergedEqDeleteCacheKey { paths, fields };
                let sets_to_merge: Vec<Arc<EqDeleteSet>> =
                    entries.into_iter().map(|(_, set)| set).collect();
                let schema_for_merge = Arc::clone(&task_schema);

                let merged = self
                    .merged_eq_delete_cache()
                    .try_get_with(cache_key, async move {
                        let mut converted = Vec::with_capacity(sets_to_merge.len());
                        for set in sets_to_merge {
                            converted.push(set.convert_to_schema(&schema_for_merge)?);
                        }
                        let base = converted
                            .iter()
                            .enumerate()
                            .max_by_key(|(_, set)| set.keys.len())
                            .map(|(idx, _)| idx)
                            .expect("group is non-empty");
                        let mut combined = (*converted.swap_remove(base)).clone();
                        for other in &converted {
                            combined.union(other)?;
                        }
                        Ok::<Arc<EqDeleteSet>, Error>(Arc::new(combined))
                    })
                    .await
                    .map_err(|err| {
                        Arc::try_unwrap(err).unwrap_or_else(|shared| {
                            Error::new(shared.kind(), shared.message().to_string())
                                .with_source(shared)
                        })
                    })?;
                result.push(merged);
            }
        }
        Ok(result)
    }

    pub(crate) fn upsert_delete_vector(
        &mut self,
        data_file_path: String,
        delete_vector: DeleteVector,
    ) {
        let mut state = self.state.write().unwrap();

        let Some(entry) = state.delete_vectors.get_mut(&data_file_path) else {
            state
                .delete_vectors
                .insert(data_file_path, Arc::new(Mutex::new(delete_vector)));
            return;
        };

        *entry.lock().unwrap() |= delete_vector;
    }

    /// Stores the equality delete set that `eq_del` delivers, and wakes the tasks
    /// waiting on `notify`, the notifier from [`Self::try_start_eq_del_load`].
    pub(crate) fn insert_equality_delete(
        &self,
        delete_file_path: &str,
        notify: Arc<Notify>,
        eq_del: Receiver<Arc<EqDeleteSet>>,
    ) {
        debug_assert!(matches!(
            self.state.read().unwrap().equality_deletes.get(delete_file_path),
            Some(EqDelState::Loading(stored)) if Arc::ptr_eq(stored, &notify)
        ));
        let state = self.state.clone();
        let delete_file_path = delete_file_path.to_string();
        self.runtime.cpu().spawn(async move {
            let eq_del = eq_del.await.unwrap();
            {
                let mut state = state.write().unwrap();
                state
                    .equality_deletes
                    .insert(delete_file_path, EqDelState::Loaded(eq_del));
            }
            notify.notify_waiters();
        });
    }
}

pub(crate) fn is_equality_delete(f: &FileScanTaskDeleteFile) -> bool {
    matches!(f.file_type(), DataContentType::EqualityDeletes)
}

#[cfg(test)]
pub(crate) mod tests {
    use std::fs::File;
    use std::path::Path;
    use std::sync::Arc;

    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_schema::Schema as ArrowSchema;
    use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
    use parquet::basic::Compression;
    use parquet::file::properties::WriterProperties;
    use tempfile::TempDir;

    use super::*;
    use crate::arrow::caching_delete_file_loader::{
        CachingDeleteFileLoader, EqDeleteKey, EqDeleteKeySet, EqDeleteSet,
    };
    use crate::io::FileIO;
    use crate::spec::{DataFileFormat, Datum, NestedField, PrimitiveType, Schema, Type};

    type ArrowSchemaRef = Arc<ArrowSchema>;

    const FIELD_ID_POSITIONAL_DELETE_FILE_PATH: u64 = 2147483546;
    const FIELD_ID_POSITIONAL_DELETE_POS: u64 = 2147483545;

    // Regression test for the positional-delete lost-wakeup hang.
    //
    // Drives the real API through the losing interleaving: the loader fires
    // `notify_waiters()` (via `finish_pos_del_load`) *before* the waiter awaits the notifier
    // handed back by `WaitFor`. `notify_waiters()` stores no permit, so this only completes if
    // the waiter's `Notified` was created before the signal. Because `WaitFor` now carries an
    // `OwnedNotified` created under the lock in `try_start_pos_del_load`, it is; on the old
    // `WaitFor(Arc<Notify>)` contract the waiter created its `Notified` too late and hung.
    #[tokio::test]
    async fn test_wait_for_completes_when_load_finishes_before_await() {
        let filter = DeleteFilter::new(Runtime::current());
        let path = "s3://bucket/pos-delete.parquet";

        let PosDelLoadAction::Load(guard) = filter.try_start_pos_del_load(path) else {
            panic!("expected Load for a new file");
        };

        let PosDelLoadAction::WaitFor(wait) = filter.try_start_pos_del_load(path) else {
            panic!("expected WaitFor for an in-progress load");
        };

        // Loader completes and signals before the waiter awaits.
        guard.finish();

        let waited = tokio::time::timeout(std::time::Duration::from_secs(5), wait.wait()).await;
        assert!(
            matches!(waited, Ok(Ok(()))),
            "WaitFor future must resolve after finish_pos_del_load"
        );
    }

    #[tokio::test]
    async fn test_cancelled_pos_del_load_wakes_waiters_and_can_be_retried() {
        let filter = DeleteFilter::new(Runtime::current());
        let path = "s3://bucket/pos-delete.parquet";

        let PosDelLoadAction::Load(guard) = filter.try_start_pos_del_load(path) else {
            panic!("expected Load for a new file");
        };
        let PosDelLoadAction::WaitFor(wait) = filter.try_start_pos_del_load(path) else {
            panic!("expected WaitFor for an in-progress load");
        };

        // The load is cancelled: its guard is dropped without `finish` or `fail`.
        drop(guard);

        let waited = tokio::time::timeout(std::time::Duration::from_secs(5), wait.wait()).await;
        assert!(
            matches!(waited, Ok(Ok(()))),
            "WaitFor future must resolve when the load is dropped"
        );

        // The file is not loaded, so the next caller is told to load it.
        assert!(matches!(
            filter.try_start_pos_del_load(path),
            PosDelLoadAction::Load(_)
        ));
    }

    #[tokio::test]
    async fn test_failed_pos_del_load_returns_its_error_to_waiters() {
        let filter = DeleteFilter::new(Runtime::current());
        let path = "s3://bucket/pos-delete.parquet";

        let PosDelLoadAction::Load(guard) = filter.try_start_pos_del_load(path) else {
            panic!("expected Load for a new file");
        };
        let waits: Vec<_> = (0..2)
            .map(|_| match filter.try_start_pos_del_load(path) {
                PosDelLoadAction::WaitFor(wait) => wait,
                _ => panic!("expected WaitFor for an in-progress load"),
            })
            .collect();

        guard.fail(
            &Error::new(ErrorKind::DataInvalid, "bad file")
                .with_source(std::io::Error::other("403 Forbidden")),
        );

        for wait in waits {
            let err = tokio::time::timeout(std::time::Duration::from_secs(5), wait.wait())
                .await
                .expect("WaitFor future must resolve when the load fails")
                .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::DataInvalid);
            assert!(err.message().contains("bad file"), "{err}");
            assert!(err.message().contains("403 Forbidden"), "{err}");
        }

        // Only the waiters of that attempt get the error; a later call loads again.
        assert!(matches!(
            filter.try_start_pos_del_load(path),
            PosDelLoadAction::Load(_)
        ));
    }

    // A task that finds the load started before the loader calls `insert_equality_delete`
    // must be woken when the set arrives.
    #[tokio::test]
    async fn test_eq_del_waiter_registered_before_insert_is_woken() {
        let filter = DeleteFilter::new(Runtime::current());
        let path = "s3://bucket/eq-delete.parquet";
        let notify = filter.try_start_eq_del_load(path).unwrap();

        let mut waiter = Box::pin(filter.get_equality_delete_set_for_delete_file_path(path));
        // Registers the waiter on the notifier that `try_start_eq_del_load` stored.
        assert!(futures::poll!(&mut waiter).is_pending());

        let (tx, rx) = tokio::sync::oneshot::channel();
        filter.insert_equality_delete(path, notify, rx);
        let set = Arc::new(EqDeleteSet {
            keys: EqDeleteKeySet::from_iter([EqDeleteKey(vec![Some(Datum::long(1))])]),
            fields: vec![("id".to_string(), 1, Type::Primitive(PrimitiveType::Long))],
        });
        tx.send(set.clone()).unwrap();

        let loaded = tokio::time::timeout(std::time::Duration::from_secs(5), waiter)
            .await
            .expect("waiter did not wake after the set arrived");
        assert_eq!(loaded, Some(set));
    }

    #[tokio::test]
    async fn test_delete_file_filter_load_deletes() {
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
        assert_eq!(result.lock().unwrap().len(), 12); // pos dels from pos del file 1 and 2

        let delete_filter = delete_file_loader
            .load_deletes(
                file_scan_tasks[1].deletes(),
                file_scan_tasks[1].schema_ref(),
            )
            .await
            .unwrap()
            .unwrap();

        let result = delete_filter
            .get_delete_vector(&file_scan_tasks[1])
            .unwrap();
        assert_eq!(result.lock().unwrap().len(), 8); // no pos dels for file 3
    }

    pub(crate) fn setup(table_location: &Path) -> Vec<FileScanTask> {
        let data_file_schema = Arc::new(Schema::builder().build().unwrap());
        let positional_delete_schema = create_pos_del_schema();

        let file_path_values = [
            vec![format!("{}/1.parquet", table_location.to_str().unwrap()); 8],
            vec![format!("{}/1.parquet", table_location.to_str().unwrap()); 8],
            vec![format!("{}/2.parquet", table_location.to_str().unwrap()); 8],
        ];
        let pos_values = [
            vec![0i64, 1, 3, 5, 6, 8, 1022, 1023],
            vec![0i64, 1, 3, 5, 20, 21, 22, 23],
            vec![0i64, 1, 3, 5, 6, 8, 1022, 1023],
        ];

        let props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .build();

        for n in 1..=3 {
            let file_path_vals = file_path_values.get(n - 1).unwrap();
            let file_path_col = Arc::new(StringArray::from_iter_values(file_path_vals));

            let pos_vals = pos_values.get(n - 1).unwrap();
            let pos_col = Arc::new(Int64Array::from_iter_values(pos_vals.clone()));

            let positional_deletes_to_write =
                RecordBatch::try_new(positional_delete_schema.clone(), vec![
                    file_path_col.clone(),
                    pos_col.clone(),
                ])
                .unwrap();

            let file = File::create(format!(
                "{}/pos-del-{}.parquet",
                table_location.to_str().unwrap(),
                n
            ))
            .unwrap();
            let mut writer = ArrowWriter::try_new(
                file,
                positional_deletes_to_write.schema(),
                Some(props.clone()),
            )
            .unwrap();

            writer
                .write(&positional_deletes_to_write)
                .expect("Writing batch");

            // writer must be closed to write footer
            writer.close().unwrap();
        }

        let pos_del_1 = FileScanTaskDeleteFile::builder()
            .with_file_path(format!(
                "{}/pos-del-1.parquet",
                table_location.to_str().unwrap()
            ))
            .with_file_size_in_bytes(
                std::fs::metadata(format!(
                    "{}/pos-del-1.parquet",
                    table_location.to_str().unwrap()
                ))
                .unwrap()
                .len(),
            )
            .with_file_type(DataContentType::PositionDeletes)
            .with_file_format(DataFileFormat::Parquet)
            .with_partition_spec_id(0)
            .build()
            .unwrap();

        let pos_del_2 = FileScanTaskDeleteFile::builder()
            .with_file_path(format!(
                "{}/pos-del-2.parquet",
                table_location.to_str().unwrap()
            ))
            .with_file_size_in_bytes(
                std::fs::metadata(format!(
                    "{}/pos-del-2.parquet",
                    table_location.to_str().unwrap()
                ))
                .unwrap()
                .len(),
            )
            .with_file_type(DataContentType::PositionDeletes)
            .with_file_format(DataFileFormat::Parquet)
            .with_partition_spec_id(0)
            .build()
            .unwrap();

        let pos_del_3 = FileScanTaskDeleteFile::builder()
            .with_file_path(format!(
                "{}/pos-del-3.parquet",
                table_location.to_str().unwrap()
            ))
            .with_file_size_in_bytes(
                std::fs::metadata(format!(
                    "{}/pos-del-3.parquet",
                    table_location.to_str().unwrap()
                ))
                .unwrap()
                .len(),
            )
            .with_file_type(DataContentType::PositionDeletes)
            .with_file_format(DataFileFormat::Parquet)
            .with_partition_spec_id(0)
            .build()
            .unwrap();

        let file_scan_tasks = vec![
            FileScanTask::builder()
                .with_file_size_in_bytes(0)
                .with_start(0)
                .with_length(0)
                .with_data_file_path(format!("{}/1.parquet", table_location.to_str().unwrap()))
                .with_data_file_format(DataFileFormat::Parquet)
                .with_schema(data_file_schema.clone())
                .with_project_field_ids(vec![])
                .with_deletes(vec![pos_del_1, pos_del_2.clone()])
                .with_case_sensitive(false)
                .build()
                .unwrap(),
            FileScanTask::builder()
                .with_file_size_in_bytes(0)
                .with_start(0)
                .with_length(0)
                .with_data_file_path(format!("{}/2.parquet", table_location.to_str().unwrap()))
                .with_data_file_format(DataFileFormat::Parquet)
                .with_schema(data_file_schema.clone())
                .with_project_field_ids(vec![])
                .with_deletes(vec![pos_del_3])
                .with_case_sensitive(false)
                .build()
                .unwrap(),
        ];

        file_scan_tasks
    }

    pub(crate) fn create_pos_del_schema() -> ArrowSchemaRef {
        let fields = vec![
            arrow_schema::Field::new("file_path", arrow_schema::DataType::Utf8, false)
                .with_metadata(HashMap::from([(
                    PARQUET_FIELD_ID_META_KEY.to_string(),
                    FIELD_ID_POSITIONAL_DELETE_FILE_PATH.to_string(),
                )])),
            arrow_schema::Field::new("pos", arrow_schema::DataType::Int64, false).with_metadata(
                HashMap::from([(
                    PARQUET_FIELD_ID_META_KEY.to_string(),
                    FIELD_ID_POSITIONAL_DELETE_POS.to_string(),
                )]),
            ),
        ];
        Arc::new(arrow_schema::Schema::new(fields))
    }

    fn eq_delete_file(path: &str) -> FileScanTaskDeleteFile {
        FileScanTaskDeleteFile::builder()
            .with_file_path(path.to_string())
            .with_file_size_in_bytes(1)
            .with_file_type(DataContentType::EqualityDeletes)
            .with_file_format(DataFileFormat::Parquet)
            .with_partition_spec_id(0)
            .build()
            .unwrap()
    }

    fn task_with_eq_deletes(paths: &[&str]) -> FileScanTask {
        let schema = Arc::new(
            Schema::builder()
                .with_schema_id(1)
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                    NestedField::required(2, "id2", Type::Primitive(PrimitiveType::Long)).into(),
                ])
                .build()
                .unwrap(),
        );
        FileScanTask::builder()
            .with_file_size_in_bytes(0)
            .with_start(0)
            .with_length(0)
            .with_data_file_path("data.parquet".to_string())
            .with_data_file_format(DataFileFormat::Parquet)
            .with_schema(schema)
            .with_project_field_ids(vec![])
            .with_deletes(paths.iter().map(|p| eq_delete_file(p)).collect())
            .with_case_sensitive(false)
            .build()
            .unwrap()
    }

    fn insert_set(filter: &DeleteFilter, path: &str, set: EqDeleteSet) {
        let notify = filter.try_start_eq_del_load(path).unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel();
        filter.insert_equality_delete(path, notify, rx);
        tx.send(Arc::new(set)).unwrap();
    }

    // Delete files that key on different equality columns must not be merged.
    #[tokio::test]
    async fn test_build_equality_delete_sets_mixed_ids_not_merged() {
        let task = task_with_eq_deletes(&["eq-a.parquet", "eq-b.parquet"]);
        let filter = DeleteFilter::new(Runtime::current());

        insert_set(&filter, "eq-a.parquet", EqDeleteSet {
            keys: EqDeleteKeySet::from_iter([EqDeleteKey(vec![Some(Datum::long(1))])]),
            fields: vec![("id".to_string(), 1, Type::Primitive(PrimitiveType::Long))],
        });
        insert_set(&filter, "eq-b.parquet", EqDeleteSet {
            keys: EqDeleteKeySet::from_iter([EqDeleteKey(vec![Some(Datum::long(2))])]),
            fields: vec![("id2".to_string(), 2, Type::Primitive(PrimitiveType::Long))],
        });

        let sets = filter.build_equality_delete_sets(&task).await.unwrap();
        assert_eq!(sets.len(), 2);
    }

    // `union` must refuse a mismatch itself rather than trusting the caller to have grouped.
    #[test]
    fn test_union_rejects_mismatched_layout() {
        let mut a = EqDeleteSet {
            keys: EqDeleteKeySet::from_iter([EqDeleteKey(vec![Some(Datum::long(1))])]),
            fields: vec![("id".to_string(), 1, Type::Primitive(PrimitiveType::Long))],
        };
        let b = EqDeleteSet {
            keys: EqDeleteKeySet::from_iter([EqDeleteKey(vec![Some(Datum::int(2))])]),
            fields: vec![("id".to_string(), 1, Type::Primitive(PrimitiveType::Int))],
        };
        assert!(!a.layout_matches(&b));
        let err = a.union(&b).expect_err("differing types must be rejected");
        assert!(err.to_string().contains("different layouts"), "{err}");
        assert_eq!(
            a.keys.len(),
            1,
            "a rejected union must not mutate the target"
        );
    }

    // Delete files sharing an equality-column layout are unioned into a single set.
    #[tokio::test]
    async fn test_build_equality_delete_sets_same_layout_unioned() {
        let task = task_with_eq_deletes(&["eq-a.parquet", "eq-b.parquet"]);
        let filter = DeleteFilter::new(Runtime::current());

        let fields = vec![("id".to_string(), 1, Type::Primitive(PrimitiveType::Long))];
        insert_set(&filter, "eq-a.parquet", EqDeleteSet {
            keys: EqDeleteKeySet::from_iter([EqDeleteKey(vec![Some(Datum::long(1))])]),
            fields: fields.clone(),
        });
        insert_set(&filter, "eq-b.parquet", EqDeleteSet {
            keys: EqDeleteKeySet::from_iter([EqDeleteKey(vec![Some(Datum::long(2))])]),
            fields,
        });

        let sets = filter.build_equality_delete_sets(&task).await.unwrap();
        assert_eq!(sets.len(), 1);
        assert_eq!(
            sets[0].keys,
            EqDeleteKeySet::from_iter([
                EqDeleteKey(vec![Some(Datum::long(1))]),
                EqDeleteKey(vec![Some(Datum::long(2))]),
            ])
        );
    }

    // Multiple scan tasks referencing the same equality-delete files (even in a different order)
    // share one cached merged `Arc<EqDeleteSet>`.
    #[tokio::test]
    async fn test_build_equality_delete_sets_caches_merged_set_across_tasks() {
        let task_a = task_with_eq_deletes(&["eq-a.parquet", "eq-b.parquet"]);
        let task_b = task_with_eq_deletes(&["eq-b.parquet", "eq-a.parquet"]);
        let filter = DeleteFilter::new(Runtime::current());

        let fields = vec![("id".to_string(), 1, Type::Primitive(PrimitiveType::Long))];
        insert_set(&filter, "eq-a.parquet", EqDeleteSet {
            keys: EqDeleteKeySet::from_iter([EqDeleteKey(vec![Some(Datum::long(1))])]),
            fields: fields.clone(),
        });
        insert_set(&filter, "eq-b.parquet", EqDeleteSet {
            keys: EqDeleteKeySet::from_iter([EqDeleteKey(vec![Some(Datum::long(2))])]),
            fields,
        });

        let (sets_a, sets_b) = tokio::join!(
            filter.build_equality_delete_sets(&task_a),
            filter.build_equality_delete_sets(&task_b),
        );
        let sets_a = sets_a.unwrap();
        let sets_b = sets_b.unwrap();
        assert_eq!(sets_a.len(), 1);
        assert_eq!(sets_b.len(), 1);
        assert!(
            Arc::ptr_eq(&sets_a[0], &sets_b[0]),
            "concurrent tasks referencing the same delete files should share one cached merged Arc"
        );
    }

    // Duplicate references to the same delete file in one task deduplicate to the original Arc.
    #[tokio::test]
    async fn test_build_equality_delete_sets_deduplicates_paths() {
        let task = task_with_eq_deletes(&["eq-a.parquet", "eq-a.parquet"]);
        let filter = DeleteFilter::new(Runtime::current());

        let fields = vec![("id".to_string(), 1, Type::Primitive(PrimitiveType::Long))];
        insert_set(&filter, "eq-a.parquet", EqDeleteSet {
            keys: EqDeleteKeySet::from_iter([EqDeleteKey(vec![Some(Datum::long(1))])]),
            fields,
        });
        let loaded = filter
            .get_equality_delete_set_for_delete_file_path("eq-a.parquet")
            .await
            .unwrap();
        let sets = filter.build_equality_delete_sets(&task).await.unwrap();
        assert_eq!(sets.len(), 1);
        assert!(Arc::ptr_eq(&sets[0], &loaded));
    }

    // Tasks with promoted schemas get separate cache entries rather than aliasing unpromoted types.
    #[tokio::test]
    async fn test_build_equality_delete_sets_cache_separates_promoted_schemas() {
        let int_schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                ])
                .build()
                .unwrap(),
        );
        let long_schema = Arc::new(
            Schema::builder()
                .with_fields(vec![
                    NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                ])
                .build()
                .unwrap(),
        );
        let make_task = |schema: Arc<Schema>| {
            FileScanTask::builder()
                .with_start(0)
                .with_length(0)
                .with_file_size_in_bytes(0)
                .with_data_file_path("data.parquet".to_string())
                .with_data_file_format(DataFileFormat::Parquet)
                .with_schema(schema)
                .with_project_field_ids(vec![1])
                .with_deletes(
                    ["eq-a.parquet", "eq-b.parquet"]
                        .iter()
                        .map(|p| {
                            FileScanTaskDeleteFile::builder()
                                .with_file_path((*p).to_string())
                                .with_file_size_in_bytes(0)
                                .with_file_type(DataContentType::EqualityDeletes)
                                .with_file_format(DataFileFormat::Parquet)
                                .with_partition_spec_id(0)
                                .build()
                                .unwrap()
                        })
                        .collect(),
                )
                .with_case_sensitive(false)
                .build()
                .unwrap()
        };

        let filter = DeleteFilter::new(Runtime::current());
        let fields = vec![("id".to_string(), 1, Type::Primitive(PrimitiveType::Int))];
        insert_set(&filter, "eq-a.parquet", EqDeleteSet {
            keys: EqDeleteKeySet::from_iter([EqDeleteKey(vec![Some(Datum::int(1))])]),
            fields: fields.clone(),
        });
        insert_set(&filter, "eq-b.parquet", EqDeleteSet {
            keys: EqDeleteKeySet::from_iter([EqDeleteKey(vec![Some(Datum::int(2))])]),
            fields,
        });

        let int_sets = filter
            .build_equality_delete_sets(&make_task(int_schema))
            .await
            .unwrap();
        let long_sets = filter
            .build_equality_delete_sets(&make_task(long_schema))
            .await
            .unwrap();
        assert!(!Arc::ptr_eq(&int_sets[0], &long_sets[0]));
        assert_eq!(int_sets[0].fields[0].2, Type::Primitive(PrimitiveType::Int));
        assert_eq!(
            long_sets[0].fields[0].2,
            Type::Primitive(PrimitiveType::Long)
        );
        assert_eq!(
            long_sets[0].keys,
            EqDeleteKeySet::from_iter([
                EqDeleteKey(vec![Some(Datum::long(1))]),
                EqDeleteKey(vec![Some(Datum::long(2))]),
            ])
        );
    }

    #[test]
    fn test_merged_eq_delete_entry_weight_accounts_for_key_paths() {
        let single_key_set = Arc::new(EqDeleteSet {
            keys: EqDeleteKeySet::from_iter([EqDeleteKey(vec![Some(Datum::long(1))])]),
            fields: vec![("id".to_string(), 1, Type::Primitive(PrimitiveType::Long))],
        });
        let small_key = MergedEqDeleteCacheKey {
            paths: vec![
                "s3://b/1.parquet".to_string(),
                "s3://b/2.parquet".to_string(),
            ],
            fields: single_key_set.fields.clone(),
        };
        let large_key = MergedEqDeleteCacheKey {
            paths: (0..1_000)
                .map(|i| format!("s3://bucket/prefix/commit_{i:06}/eq_delete_{i:06}.parquet"))
                .collect(),
            fields: single_key_set.fields.clone(),
        };

        let small_weight = merged_eq_delete_entry_weight(&small_key, &single_key_set);
        let large_weight = merged_eq_delete_entry_weight(&large_key, &single_key_set);
        assert!(
            large_weight > small_weight + 1_000,
            "entry weight must grow with owned path count and bytes (small={small_weight}, large={large_weight})"
        );
    }
}
