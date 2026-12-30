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

//! This module contains transaction api.
//!
//! The transaction API enables changes to be made to an existing table.
//!
//! Note that this may also have side effects, such as producing new manifest
//! files.
//!
//! Below is a basic example using the "fast-append" action:
//!
//! ```ignore
//! use iceberg::transaction::{ApplyTransactionAction, Transaction};
//! use iceberg::Catalog;
//!
//! // Create a transaction.
//! let tx = Transaction::new(my_table);
//!
//! // Create a `FastAppendAction` which will not rewrite or append
//! // to existing metadata. This will create a new manifest.
//! let action = tx.fast_append().add_data_files(my_data_files);
//!
//! // Apply the fast-append action to the given transaction, returning
//! // the newly updated `Transaction`.
//! let tx = action.apply(tx).unwrap();
//!
//!
//! // End the transaction by committing to an `iceberg::Catalog`
//! // implementation. This will cause a table update to occur.
//! let table = tx
//!     .commit(&some_catalog_impl)
//!     .await
//!     .unwrap();
//! ```

/// The `ApplyTransactionAction` trait provides an `apply` method
/// that allows users to apply a transaction action to a `Transaction`.
mod action;

pub use action::*;
mod append;
mod expire_snapshots;
mod manage_snapshots;
mod replace_table;
pub(crate) mod snapshot;
mod sort_order;
mod update_location;
mod update_properties;
mod update_schema;
mod update_statistics;
mod upgrade_format_version;

use std::time::Duration;

use backon::{BackoffBuilder, ExponentialBackoff, ExponentialBuilder, RetryableWithContext};
pub use update_schema::AddColumn;

use crate::error::Result;
use crate::spec::TableProperties;
use crate::table::Table;
use crate::transaction::action::TransactionActionEntry;
pub use crate::transaction::append::FastAppendAction;
pub use crate::transaction::expire_snapshots::ExpireSnapshotsAction;
pub use crate::transaction::manage_snapshots::{ManageSnapshotsAction, SnapshotTarget};
pub use crate::transaction::replace_table::ReplaceTableAction;
pub use crate::transaction::sort_order::ReplaceSortOrderAction;
pub use crate::transaction::update_location::UpdateLocationAction;
pub use crate::transaction::update_properties::UpdatePropertiesAction;
pub use crate::transaction::update_schema::UpdateSchemaAction;
pub use crate::transaction::update_statistics::UpdateStatisticsAction;
pub use crate::transaction::upgrade_format_version::UpgradeFormatVersionAction;
use crate::{
    Catalog, CommitErrorKind, Error, ErrorKind, TableCommit, TableRequirement, TableUpdate,
};

/// Table transaction.
pub struct Transaction {
    table: Table,
    actions: Vec<TransactionActionEntry>,
}

impl Transaction {
    /// Starts a transaction that replaces the table `replace` was created from, keeping its
    /// history.
    pub fn replace(replace: ReplaceTableAction) -> Self {
        replace.into_transaction()
    }

    /// Creates a new transaction.
    pub fn new(table: &Table) -> Self {
        Self {
            table: table.clone(),
            actions: vec![],
        }
    }

    pub(crate) fn update_table_metadata(table: Table, updates: &[TableUpdate]) -> Result<Table> {
        let mut metadata_builder = table.metadata().clone().into_builder(None);
        for update in updates {
            metadata_builder = update.clone().apply(metadata_builder)?;
        }

        table
            .into_builder()
            .metadata(metadata_builder.build()?.metadata)
            .build()
    }

    /// Applies an [`ActionCommit`] to the given [`Table`], returning a new [`Table`] with updated metadata.
    /// Also appends any derived [`TableUpdate`]s and [`TableRequirement`]s to the provided vectors.
    fn apply(
        table: Table,
        mut action_commit: ActionCommit,
        existing_updates: &mut Vec<TableUpdate>,
        existing_requirements: &mut Vec<TableRequirement>,
    ) -> Result<Table> {
        let updates = action_commit.take_updates();
        let requirements = action_commit.take_requirements();

        for requirement in &requirements {
            requirement.check(Some(table.metadata()))?;
        }

        let updated_table = Self::update_table_metadata(table, &updates)?;

        existing_updates.extend(updates);
        Self::merge_requirements(existing_requirements, requirements);

        Ok(updated_table)
    }

    // Catalogs check against the base, so keep only the first requirement per value.
    fn merge_requirements(
        existing_requirements: &mut Vec<TableRequirement>,
        requirements: Vec<TableRequirement>,
    ) {
        for requirement in requirements {
            if !existing_requirements
                .iter()
                .any(|existing| Self::asserts_same_value(existing, &requirement))
            {
                existing_requirements.push(requirement);
            }
        }
    }

    fn asserts_same_value(left: &TableRequirement, right: &TableRequirement) -> bool {
        match (left, right) {
            (
                TableRequirement::RefSnapshotIdMatch { r#ref: left, .. },
                TableRequirement::RefSnapshotIdMatch { r#ref: right, .. },
            ) => left == right,
            _ => std::mem::discriminant(left) == std::mem::discriminant(right),
        }
    }

    /// Sets table to a new version.
    pub fn upgrade_table_version(&self) -> UpgradeFormatVersionAction {
        UpgradeFormatVersionAction::new()
    }

    /// Update table's property.
    pub fn update_table_properties(&self) -> UpdatePropertiesAction {
        UpdatePropertiesAction::new()
    }

    /// Creates an update schema action.
    pub fn update_schema(&self) -> UpdateSchemaAction {
        UpdateSchemaAction::new()
    }

    /// Creates a fast append action.
    pub fn fast_append(&self) -> FastAppendAction {
        FastAppendAction::new()
    }

    /// Creates replace sort order action.
    pub fn replace_sort_order(&self) -> ReplaceSortOrderAction {
        ReplaceSortOrderAction::new()
    }

    /// Set the location of table
    pub fn update_location(&self) -> UpdateLocationAction {
        UpdateLocationAction::new()
    }

    /// Update the statistics of table
    pub fn update_statistics(&self) -> UpdateStatisticsAction {
        UpdateStatisticsAction::new()
    }

    /// Expire snapshots from the table metadata.
    pub fn expire_snapshots(&self) -> ExpireSnapshotsAction {
        ExpireSnapshotsAction::new()
    }

    /// Creates a manage snapshots action, for changing tags and ref retention.
    pub fn manage_snapshots(&self) -> ManageSnapshotsAction {
        ManageSnapshotsAction::new()
    }

    /// Commit transaction.
    ///
    /// Returns `ErrorKind::PreconditionFailed` if the table is read-only
    /// (`Table::readonly()`), even when the transaction has no actions.
    /// Returns `CommitErrorKind::Conflict` if the transaction has actions and the
    /// table was dropped and recreated since it was loaded.
    ///
    /// An attempt is retried when its error is retryable. Once the commit has
    /// succeeded, or has failed and will not be retried, the metadata files
    /// the actions wrote that the result does not need are deleted on a
    /// best-effort basis. Files are deleted after a failure only when the
    /// returned error is [`CommitErrorKind::Conflict`]; after any other error
    /// the commit may have been applied, and nothing is deleted.
    ///
    /// Cleanup is best effort and awaited before `commit` returns. Deletes
    /// that fail are logged and left for orphan file cleanup. A caller that
    /// drops the `commit` future, for example with `tokio::time::timeout`,
    /// after the catalog applied the commit loses the `Ok` and may leave
    /// files behind.
    pub async fn commit(self, catalog: &dyn Catalog) -> Result<Table> {
        if self.table.readonly() {
            return Err(Error::new(
                ErrorKind::PreconditionFailed,
                "Cannot modify a read-only table",
            )
            .with_context("table", self.table.identifier().to_string()));
        }

        if self.actions.is_empty() {
            // nothing to commit
            return Ok(self.table);
        }

        let table_props = self.table.metadata().table_properties();

        let backoff = Self::build_backoff(table_props)?;
        let tx = self;

        let (tx, result) = (|mut tx: Transaction| async {
            let result = tx.do_commit(catalog).await;
            (tx, result)
        })
        .retry(backoff)
        .sleep(tokio::time::sleep)
        .context(tx)
        .when(|e| e.retryable())
        .await;

        let (status, table) = match &result {
            Ok(committed) => (CommitStatus::Committed, committed.clone()),
            Err(e) if e.kind() == ErrorKind::Commit(CommitErrorKind::Conflict) => {
                (CommitStatus::Failed, tx.table)
            }
            Err(_) => (CommitStatus::Unknown, tx.table),
        };
        if status != CommitStatus::Unknown {
            let io = table.runtime().io().clone();
            futures::future::join_all(tx.actions.into_iter().map(|entry| {
                let table = table.clone();
                io.spawn(async move { entry.cleanup(&table, status).await })
                    .abort_on_drop()
            }))
            .await;
        }

        result
    }

    fn build_backoff(props: TableProperties<'_>) -> Result<ExponentialBackoff> {
        Ok(ExponentialBuilder::new()
            .with_min_delay(Duration::from_millis(props.commit_min_retry_wait_ms()?))
            .with_max_delay(Duration::from_millis(props.commit_max_retry_wait_ms()?))
            .with_total_delay(Some(Duration::from_millis(
                props.commit_total_retry_timeout_ms()?,
            )))
            .with_max_times(props.commit_num_retries()?)
            .with_factor(2.0)
            .with_jitter()
            .build())
    }

    async fn do_commit(&mut self, catalog: &dyn Catalog) -> Result<Table> {
        let refreshed = catalog.load_table(self.table.identifier()).await?;

        // A recreated table never gets its old UUID back, so do not retry.
        let uuid_match = TableRequirement::UuidMatch {
            uuid: self.table.metadata().uuid(),
        };
        uuid_match
            .check(Some(refreshed.metadata()))
            .map_err(|e| e.with_retryable(false))?;

        if self.table.metadata() != refreshed.metadata()
            || self.table.metadata_location() != refreshed.metadata_location()
        {
            // current base is stale, use refreshed as base and re-apply transaction actions
            self.table = refreshed.clone();
        }

        let mut current_table = self.table.clone();
        let mut existing_updates: Vec<TableUpdate> = vec![];
        let mut existing_requirements = vec![uuid_match];

        for entry in self.actions.iter_mut() {
            let action_commit = entry.commit(&current_table).await?;
            // apply action commit to current_table
            current_table = Self::apply(
                current_table,
                action_commit,
                &mut existing_updates,
                &mut existing_requirements,
            )?;
        }

        let table_commit = TableCommit::builder()
            .ident(self.table.identifier().to_owned())
            .updates(existing_updates)
            .requirements(existing_requirements)
            .build();

        let result = catalog.update_table(table_commit).await?;
        Ok(self
            .table
            .clone()
            .into_builder()
            .metadata(result.metadata_ref())
            .metadata_location(result.metadata_location().to_string())
            .build()?
            .with_labels(refreshed.labels().cloned()))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::fs::File;
    use std::io::BufReader;
    use std::sync::atomic::{AtomicU32, Ordering};

    use crate::catalog::{MockCatalog, UpdateTableResult};
    use crate::io::FileIO;
    use crate::memory::tests::new_memory_catalog;
    use crate::spec::{
        DataContentType, DataFileBuilder, DataFileFormat, Literal, NullOrder, PartitionSpec,
        PrimitiveType, SortDirection, SortField, Struct, TableMetadata, TableProperties, Transform,
        Type,
    };
    use crate::table::{StaticTable, Table};
    use crate::test_utils::{data_file, make_encrypted_table, test_runtime};
    use crate::transaction::{AddColumn, ApplyTransactionAction, Transaction};
    use crate::{
        Catalog, CommitErrorKind, Error, ErrorKind, Labels, TableCreation, TableIdent,
        TableRequirement,
    };

    pub fn make_v1_table() -> Table {
        let file = File::open(format!(
            "{}/testdata/table_metadata/{}",
            env!("CARGO_MANIFEST_DIR"),
            "TableMetadataV1Valid.json"
        ))
        .unwrap();
        let reader = BufReader::new(file);
        let resp = serde_json::from_reader::<_, TableMetadata>(reader).unwrap();

        Table::builder()
            .metadata(resp)
            .metadata_location("s3://bucket/test/location/metadata/v1.json")
            .identifier(TableIdent::from_strs(["ns1", "test1"]).unwrap())
            .file_io(FileIO::new_with_memory())
            .runtime(test_runtime())
            .build()
            .unwrap()
    }

    pub fn make_v2_table() -> Table {
        let file = File::open(format!(
            "{}/testdata/table_metadata/{}",
            env!("CARGO_MANIFEST_DIR"),
            "TableMetadataV2Valid.json"
        ))
        .unwrap();
        let reader = BufReader::new(file);
        let resp = serde_json::from_reader::<_, TableMetadata>(reader).unwrap();

        Table::builder()
            .metadata(resp)
            .metadata_location("s3://bucket/test/location/metadata/v1.json")
            .identifier(TableIdent::from_strs(["ns1", "test1"]).unwrap())
            .file_io(FileIO::new_with_memory())
            .runtime(test_runtime())
            .build()
            .unwrap()
    }

    pub fn make_v2_minimal_table() -> Table {
        let file = File::open(format!(
            "{}/testdata/table_metadata/{}",
            env!("CARGO_MANIFEST_DIR"),
            "TableMetadataV2ValidMinimal.json"
        ))
        .unwrap();
        let reader = BufReader::new(file);
        let resp = serde_json::from_reader::<_, TableMetadata>(reader).unwrap();

        Table::builder()
            .metadata(resp)
            .metadata_location("s3://bucket/test/location/metadata/v1.json")
            .identifier(TableIdent::from_strs(["ns1", "test1"]).unwrap())
            .file_io(FileIO::new_with_memory())
            .runtime(test_runtime())
            .build()
            .unwrap()
    }

    pub(crate) fn make_v3_minimal_table() -> Table {
        let file = File::open(format!(
            "{}/testdata/table_metadata/{}",
            env!("CARGO_MANIFEST_DIR"),
            "TableMetadataV3ValidMinimal.json"
        ))
        .unwrap();
        let reader = BufReader::new(file);
        let resp = serde_json::from_reader::<_, TableMetadata>(reader).unwrap();

        Table::builder()
            .metadata(resp)
            .metadata_location("s3://bucket/test/location/metadata/v1.json")
            .identifier(TableIdent::from_strs(["ns1", "test1"]).unwrap())
            .file_io(FileIO::new_with_memory())
            .runtime(test_runtime())
            .build()
            .unwrap()
    }

    pub(super) fn with_bucket_partition_spec(table: Table) -> Table {
        let spec = PartitionSpec::builder(table.metadata().current_schema().clone())
            .add_partition_field("x", "x", Transform::Identity)
            .unwrap()
            .add_partition_field("y", "y_bucket", Transform::Bucket(16))
            .unwrap()
            .build()
            .unwrap()
            .into_unbound();
        let metadata = table
            .metadata()
            .clone()
            .into_builder(None)
            .add_default_partition_spec(spec)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        table.into_builder().metadata(metadata).build().unwrap()
    }

    async fn make_v2_minimal_readonly_table() -> Table {
        let table = make_v2_minimal_table();
        StaticTable::from_metadata(
            table.metadata().clone(),
            table.identifier().clone(),
            FileIO::new_with_memory(),
        )
        .await
        .unwrap()
        .into_table()
    }

    pub(crate) async fn make_v3_minimal_table_in_catalog(catalog: &impl Catalog) -> Table {
        let table_ident =
            TableIdent::from_strs([format!("ns1-{}", uuid::Uuid::new_v4()), "test1".to_string()])
                .unwrap();

        catalog
            .create_namespace(table_ident.namespace(), HashMap::new())
            .await
            .unwrap();

        let file = File::open(format!(
            "{}/testdata/table_metadata/{}",
            env!("CARGO_MANIFEST_DIR"),
            "TableMetadataV3ValidMinimal.json"
        ))
        .unwrap();
        let reader = BufReader::new(file);
        let base_metadata = serde_json::from_reader::<_, TableMetadata>(reader).unwrap();

        let table_creation = TableCreation::builder()
            .schema((**base_metadata.current_schema()).clone())
            .partition_spec((**base_metadata.default_partition_spec()).clone())
            .sort_order((**base_metadata.default_sort_order()).clone())
            .name(table_ident.name().to_string())
            .format_version(crate::spec::FormatVersion::V3)
            .build();

        catalog
            .create_table(table_ident.namespace(), table_creation)
            .await
            .unwrap()
    }

    /// Helper function to create a test table with retry properties
    pub(super) fn setup_test_table(num_retries: &str) -> Table {
        with_retry_properties(make_v2_table(), num_retries)
    }

    /// Sets fast commit retry properties on `table`.
    pub(super) fn with_retry_properties(table: Table, num_retries: &str) -> Table {
        // Set retry properties
        let mut props = HashMap::new();
        props.insert("commit.retry.min-wait-ms".to_string(), "10".to_string());
        props.insert("commit.retry.max-wait-ms".to_string(), "100".to_string());
        props.insert(
            "commit.retry.total-timeout-ms".to_string(),
            "1000".to_string(),
        );
        props.insert(
            "commit.retry.num-retries".to_string(),
            num_retries.to_string(),
        );

        // Update table properties
        let metadata = table
            .metadata()
            .clone()
            .into_builder(None)
            .set_properties(props)
            .unwrap()
            .build()
            .unwrap()
            .metadata;

        table.into_builder().metadata(metadata).build().unwrap()
    }

    /// Helper function to create a transaction with a simple update action
    fn create_test_transaction(table: &Table) -> Transaction {
        let tx = Transaction::new(table);
        tx.update_table_properties()
            .set("test.key".to_string(), "test.value".to_string())
            .apply(tx)
            .unwrap()
    }

    /// Helper function to set up a mock catalog with retryable errors
    fn setup_mock_catalog_with_retryable_errors(
        success_after_attempts: Option<u32>,
        expected_calls: usize,
    ) -> MockCatalog {
        let mut mock_catalog = MockCatalog::new();

        mock_catalog
            .expect_load_table()
            .returning_st(|_| Box::pin(async move { Ok(make_v2_table()) }));

        let attempts = AtomicU32::new(0);
        mock_catalog
            .expect_update_table()
            .times(expected_calls)
            .returning_st(move |_| {
                if let Some(success_after_attempts) = success_after_attempts {
                    attempts.fetch_add(1, Ordering::SeqCst);
                    if attempts.load(Ordering::SeqCst) <= success_after_attempts {
                        Box::pin(async move {
                            Err(Error::new(
                                ErrorKind::Commit(CommitErrorKind::Conflict),
                                "Commit conflict",
                            )
                            .with_retryable(true))
                        })
                    } else {
                        Box::pin(async move { UpdateTableResult::from_table(&make_v2_table()) })
                    }
                } else {
                    // Always fail with retryable error
                    Box::pin(async move {
                        Err(Error::new(
                            ErrorKind::Commit(CommitErrorKind::Conflict),
                            "Commit conflict",
                        )
                        .with_retryable(true))
                    })
                }
            });

        mock_catalog
    }

    /// Helper function to set up a mock catalog with non-retryable error
    fn setup_mock_catalog_with_non_retryable_error() -> MockCatalog {
        let mut mock_catalog = MockCatalog::new();

        mock_catalog
            .expect_load_table()
            .returning_st(|_| Box::pin(async move { Ok(make_v2_table()) }));

        mock_catalog
            .expect_update_table()
            .times(1) // Should only be called once since error is not retryable
            .returning_st(move |_| {
                Box::pin(async move {
                    Err(Error::new(ErrorKind::Unexpected, "Non-retryable error")
                        .with_retryable(false))
                })
            });

        mock_catalog
    }

    #[tokio::test]
    async fn test_commit_retryable_error() {
        // Create a test table with retry properties
        let table = setup_test_table("3");

        // Create a transaction with a simple update action
        let tx = create_test_transaction(&table);

        // Create a mock catalog that fails twice then succeeds
        let mock_catalog = setup_mock_catalog_with_retryable_errors(Some(2), 3);

        // Commit the transaction
        let result = tx.commit(&mock_catalog).await;

        // Verify the result
        assert!(result.is_ok(), "Transaction should eventually succeed");
    }

    #[tokio::test]
    async fn test_commit_non_retryable_error() {
        // Create a test table with retry properties
        let table = setup_test_table("3");

        // Create a transaction with a simple update action
        let tx = create_test_transaction(&table);

        // Create a mock catalog that fails with non-retryable error
        let mock_catalog = setup_mock_catalog_with_non_retryable_error();

        // Commit the transaction
        let result = tx.commit(&mock_catalog).await;

        // Verify the result
        assert!(result.is_err(), "Transaction should fail immediately");
        if let Err(err) = result {
            assert_eq!(err.kind(), ErrorKind::Unexpected);
            assert_eq!(err.message(), "Non-retryable error");
            assert!(!err.retryable(), "Error should not be retryable");
        }
    }

    #[tokio::test]
    async fn test_fast_append_rejects_recreated_table() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        catalog.drop_table(table.identifier()).await.unwrap();
        let recreated = catalog
            .create_table(
                table.identifier().namespace(),
                TableCreation::builder()
                    .name(table.identifier().name().to_string())
                    .schema((**table.metadata().current_schema()).clone())
                    .partition_spec((**table.metadata().default_partition_spec()).clone())
                    .format_version(crate::spec::FormatVersion::V3)
                    .build(),
            )
            .await
            .unwrap();

        let tx = Transaction::new(&table);
        let action = tx
            .fast_append()
            .add_data_files(vec![data_file(&table, "test/a.parquet", 1)]);
        let err = action
            .apply(tx)
            .unwrap()
            .commit(&catalog)
            .await
            .unwrap_err();

        assert_uuid_mismatch(&err, &table, &recreated);
        let loaded = catalog.load_table(table.identifier()).await.unwrap();
        assert_eq!(loaded.metadata(), recreated.metadata());
    }

    #[tokio::test]
    async fn test_commit_rejects_table_recreated_after_refresh() {
        let table = setup_test_table("3")
            .into_builder()
            .metadata_location(
                "memory:///table/metadata/00000-9c12d441-03fe-4693-9a96-a0705ddf69c1.metadata.json",
            )
            .build()
            .unwrap();
        let recreated_metadata = table
            .metadata()
            .clone()
            .into_builder(None)
            .assign_uuid(uuid::Uuid::now_v7())
            .build()
            .unwrap()
            .metadata;
        let recreated = table
            .clone()
            .into_builder()
            .metadata(recreated_metadata)
            .build()
            .unwrap();

        let mut mock_catalog = MockCatalog::new();
        let mut loads = [table.clone(), recreated.clone()].into_iter();
        mock_catalog
            .expect_load_table()
            .times(2)
            .returning_st(move |_| {
                let loaded = loads.next().unwrap();
                Box::pin(async move { Ok(loaded) })
            });
        let current = recreated.clone();
        mock_catalog
            .expect_update_table()
            .times(1)
            .returning_st(move |commit| {
                let current = current.clone();
                Box::pin(async move { UpdateTableResult::from_table(&commit.apply(current)?) })
            });

        let err = create_test_transaction(&table)
            .commit(&mock_catalog)
            .await
            .unwrap_err();

        assert_uuid_mismatch(&err, &table, &recreated);
    }

    fn assert_uuid_mismatch(err: &Error, expected: &Table, found: &Table) {
        assert_eq!(
            (err.retryable(), err.to_string()),
            (
                false,
                format!(
                    "{}, context: {{ expected: {}, found: {} }} => Requirement failed: Table UUID does not match",
                    ErrorKind::Commit(CommitErrorKind::Conflict),
                    expected.metadata().uuid(),
                    found.metadata().uuid()
                )
            )
        );
    }

    #[tokio::test]
    async fn test_commit_max_retries_exceeded() {
        // Create a test table with retry properties (only allow 2 retries)
        let table = setup_test_table("2");

        // Create a transaction with a simple update action
        let tx = create_test_transaction(&table);

        // Create a mock catalog that always fails with retryable error
        let mock_catalog = setup_mock_catalog_with_retryable_errors(None, 3); // Initial attempt + 2 retries = 3 total attempts

        // Commit the transaction
        let result = tx.commit(&mock_catalog).await;

        // Verify the result
        assert!(result.is_err(), "Transaction should fail after max retries");
        if let Err(err) = result {
            assert_eq!(err.kind(), ErrorKind::Commit(CommitErrorKind::Conflict));
            assert_eq!(err.message(), "Commit conflict");
            assert!(err.retryable(), "Error should be retryable");
        }
    }

    #[test]
    fn test_commit_backoff_is_jittered() {
        let table = setup_test_table("4");
        let delays = || {
            Transaction::build_backoff(table.metadata().table_properties())
                .unwrap()
                .collect::<Vec<_>>()
        };

        assert_ne!(delays(), delays());
    }

    #[tokio::test]
    async fn test_transaction_snapshot_summary() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;

        let mut file_seq = 0u32;
        let mut append_file = |table: &Table, record_count: u64, file_size: u64| {
            file_seq += 1;
            let file = DataFileBuilder::default()
                .content(DataContentType::Data)
                .file_path(format!("test/{file_seq}.parquet"))
                .file_format(DataFileFormat::Parquet)
                .file_size_in_bytes(file_size)
                .record_count(record_count)
                .partition(Struct::from_iter([Some(Literal::long(1))]))
                .partition_spec_id(0)
                .build()
                .unwrap();
            let tx = Transaction::new(table);
            tx.fast_append()
                .add_data_files(vec![file])
                .apply(tx)
                .unwrap()
        };

        let table = append_file(&table, /*record_count=*/ 10, /*file_size=*/ 100)
            .commit(&catalog)
            .await
            .unwrap();
        let table = append_file(&table, /*record_count=*/ 20, /*file_size=*/ 200)
            .commit(&catalog)
            .await
            .unwrap();

        let summary = &table
            .metadata()
            .current_snapshot()
            .unwrap()
            .summary()
            .additional_properties;

        assert_eq!(summary.get("total-records").unwrap(), "30");
        assert_eq!(summary.get("total-data-files").unwrap(), "2");
        assert_eq!(summary.get("total-files-size").unwrap(), "300");
    }

    #[tokio::test]
    async fn test_commit_two_fast_appends_in_one_transaction() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        let data_file = |path: &str| {
            DataFileBuilder::default()
                .content(DataContentType::Data)
                .file_path(path.to_string())
                .file_format(DataFileFormat::Parquet)
                .file_size_in_bytes(100)
                .record_count(10)
                .partition(Struct::from_iter([Some(Literal::long(1))]))
                .partition_spec_id(0)
                .build()
                .unwrap()
        };

        let tx = Transaction::new(&table);
        let tx = tx
            .fast_append()
            .add_data_files(vec![data_file("test/1.parquet")])
            .apply(tx)
            .unwrap();
        let tx = tx
            .fast_append()
            .add_data_files(vec![data_file("test/2.parquet")])
            .apply(tx)
            .unwrap();
        let table = tx.commit(&catalog).await.unwrap();

        let current = table.metadata().current_snapshot().unwrap();
        let parent = table
            .metadata()
            .snapshot_by_id(current.parent_snapshot_id().unwrap())
            .unwrap();
        assert_eq!(
            (
                table.metadata().snapshots().count(),
                parent.parent_snapshot_id(),
                current.summary().additional_properties["total-data-files"].as_str(),
            ),
            (2, None, "2")
        );
    }

    #[tokio::test]
    async fn test_commit_add_column_then_sort_on_it_in_one_transaction() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;

        let tx = Transaction::new(&table);
        let tx = tx
            .update_schema()
            .add_column(AddColumn::optional(
                "new_col",
                Type::Primitive(PrimitiveType::Int),
            ))
            .apply(tx)
            .unwrap();
        let tx = tx
            .replace_sort_order()
            .asc("new_col", NullOrder::First)
            .apply(tx)
            .unwrap();
        let table = tx.commit(&catalog).await.unwrap();

        let new_col_id = table
            .metadata()
            .current_schema()
            .field_by_name("new_col")
            .unwrap()
            .id;
        assert_eq!(table.metadata().default_sort_order().fields, vec![
            SortField {
                source_id: new_col_id,
                transform: Transform::Identity,
                direction: SortDirection::Ascending,
                null_order: NullOrder::First,
            }
        ]);
    }

    #[test]
    fn test_merge_requirements_keeps_the_first_requirement_on_each_value() {
        let main = |snapshot_id| TableRequirement::RefSnapshotIdMatch {
            r#ref: "main".to_string(),
            snapshot_id,
        };
        let branch = TableRequirement::RefSnapshotIdMatch {
            r#ref: "branch".to_string(),
            snapshot_id: Some(2),
        };
        let mut requirements = vec![main(None), TableRequirement::CurrentSchemaIdMatch {
            current_schema_id: 0,
        }];

        Transaction::merge_requirements(&mut requirements, vec![
            main(Some(1)),
            branch.clone(),
            TableRequirement::CurrentSchemaIdMatch {
                current_schema_id: 1,
            },
            TableRequirement::DefaultSpecIdMatch { default_spec_id: 0 },
        ]);

        assert_eq!(requirements, vec![
            main(None),
            TableRequirement::CurrentSchemaIdMatch {
                current_schema_id: 0
            },
            branch,
            TableRequirement::DefaultSpecIdMatch { default_spec_id: 0 },
        ]);
    }

    #[tokio::test]
    async fn test_commit_to_encrypted_table() {
        let table = make_encrypted_table()
            .await
            .into_builder()
            .metadata_location(
                "memory:///table/metadata/00000-9c12d441-03fe-4693-9a96-a0705ddf69c1.metadata.json",
            )
            .build()
            .unwrap();
        let refreshed_table = table.clone();
        let update_table = table.clone();
        let mut mock_catalog = MockCatalog::new();
        mock_catalog
            .expect_load_table()
            .times(1)
            .returning_st(move |_| {
                let refreshed_table = refreshed_table.clone();
                Box::pin(async move { Ok(refreshed_table) })
            });
        mock_catalog
            .expect_update_table()
            .times(1)
            .returning_st(move |commit| {
                let update_table = update_table.clone();
                Box::pin(async move { UpdateTableResult::from_table(&commit.apply(update_table)?) })
            });

        let tx = Transaction::new(&table);
        let tx = tx
            .update_table_properties()
            .set("test.key".to_string(), "test.value".to_string())
            .apply(tx)
            .unwrap();

        let updated_table = tx.commit(&mock_catalog).await.unwrap();

        assert_eq!(
            updated_table
                .metadata()
                .properties()
                .get(TableProperties::PROPERTY_ENCRYPTION_KEY_ID)
                .map(String::as_str),
            Some("master-1")
        );
        assert_eq!(
            updated_table
                .metadata()
                .properties()
                .get("test.key")
                .map(String::as_str),
            Some("test.value")
        );
        assert!(updated_table.encryption_manager().is_some());
    }

    fn labels_with_owner(owner: &str) -> Labels {
        Labels {
            object_labels: HashMap::from([("owner".to_string(), owner.to_string())]),
            fields: vec![],
        }
    }

    #[tokio::test]
    async fn test_commit_carries_loaded_labels() {
        let base_table = make_v2_table().with_labels(Some(labels_with_owner("finance")));
        let loaded_labels = labels_with_owner("marketing");
        let loaded_table = base_table.clone().with_labels(Some(loaded_labels.clone()));
        let updated_table = make_v2_table();

        let mut mock_catalog = MockCatalog::new();
        mock_catalog
            .expect_load_table()
            .times(1)
            .returning_st(move |_| {
                let loaded_table = loaded_table.clone();
                Box::pin(async move { Ok(loaded_table) })
            });
        mock_catalog
            .expect_update_table()
            .times(1)
            .returning_st(move |_| {
                let updated_table = updated_table.clone();
                Box::pin(async move { UpdateTableResult::from_table(&updated_table) })
            });

        let table = create_test_transaction(&base_table)
            .commit(&mock_catalog)
            .await
            .unwrap();

        assert_eq!(table.labels(), Some(&loaded_labels));
    }

    #[tokio::test]
    async fn test_commit_readonly_table_fails() {
        let table = make_v2_minimal_readonly_table().await;
        let catalog = MockCatalog::new();

        // make sure even empty transactions fail
        let err = Transaction::new(&table).commit(&catalog).await.unwrap_err();

        assert_eq!(err.kind(), ErrorKind::PreconditionFailed);
        assert_eq!(err.message(), "Cannot modify a read-only table");
        assert!(!err.retryable(), "Error should not be retryable");
    }

    #[tokio::test]
    async fn test_commit_readonly_table_with_actions_fails() {
        let table = make_v2_minimal_readonly_table().await;
        let catalog = MockCatalog::new();

        let err = create_test_transaction(&table)
            .commit(&catalog)
            .await
            .unwrap_err();

        assert_eq!(err.kind(), ErrorKind::PreconditionFailed);
    }

    #[tokio::test]
    async fn test_commit_empty_transaction_is_noop() {
        let table = make_v2_minimal_table();
        let catalog = MockCatalog::new();

        let result = Transaction::new(&table).commit(&catalog).await.unwrap();

        assert_eq!(result.metadata(), table.metadata());
    }
}

#[cfg(test)]
mod test_row_lineage {
    use crate::memory::tests::new_memory_catalog;
    use crate::spec::{
        DataContentType, DataFile, DataFileBuilder, DataFileFormat, Literal, Struct,
    };
    use crate::test_utils::data_file;
    use crate::transaction::tests::make_v3_minimal_table_in_catalog;
    use crate::transaction::{ApplyTransactionAction, Transaction};
    use crate::{Catalog, ErrorKind};

    #[tokio::test]
    async fn test_fast_append_with_row_lineage() {
        // Helper function to create a data file with specified number of rows
        fn file_with_rows(record_count: u64) -> DataFile {
            DataFileBuilder::default()
                .content(DataContentType::Data)
                .file_path(format!("test/{record_count}.parquet"))
                .file_format(DataFileFormat::Parquet)
                .file_size_in_bytes(100)
                .record_count(record_count)
                .partition(Struct::from_iter([Some(Literal::long(0))]))
                .partition_spec_id(0)
                .build()
                .unwrap()
        }
        let catalog = new_memory_catalog().await;

        let table = make_v3_minimal_table_in_catalog(&catalog).await;

        // Check initial state - next_row_id should be 0
        assert_eq!(table.metadata().next_row_id(), 0);

        // First fast append with 30 rows
        let tx = Transaction::new(&table);
        let data_file_30 = file_with_rows(30);
        let action = tx.fast_append().add_data_files(vec![data_file_30]);
        let tx = action.apply(tx).unwrap();
        let table = tx.commit(&catalog).await.unwrap();

        // Check snapshot and table state after first append
        let snapshot = table.metadata().current_snapshot().unwrap();
        assert_eq!(snapshot.first_row_id(), Some(0));
        assert_eq!(table.metadata().next_row_id(), 30);

        // Check written manifest for first_row_id
        let snapshot = table.metadata().current_snapshot().unwrap();
        let manifest_list = table.manifest_list_reader(snapshot).load().await.unwrap();

        assert_eq!(manifest_list.entries().len(), 1);
        let manifest_file = &manifest_list.entries()[0];
        assert_eq!(manifest_file.first_row_id, Some(0));

        // Second fast append with 17 and 11 rows
        let tx = Transaction::new(&table);
        let data_file_17 = file_with_rows(17);
        let data_file_11 = file_with_rows(11);
        let action = tx
            .fast_append()
            .add_data_files(vec![data_file_17, data_file_11]);
        let tx = action.apply(tx).unwrap();
        let table = tx.commit(&catalog).await.unwrap();

        // Check snapshot and table state after second append
        let snapshot = table.metadata().current_snapshot().unwrap();
        assert_eq!(snapshot.first_row_id(), Some(30));
        assert_eq!(table.metadata().next_row_id(), 30 + 17 + 11);

        // Check written manifest for first_row_id
        let manifest_list = table.manifest_list_reader(snapshot).load().await.unwrap();
        assert_eq!(manifest_list.entries().len(), 2);
        let manifest_file = &manifest_list.entries()[1];
        assert_eq!(manifest_file.first_row_id, Some(30));
    }

    #[tokio::test]
    async fn test_fast_append_rejects_caller_first_row_id() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;

        let tx = Transaction::new(&table);
        let action = tx
            .fast_append()
            .add_data_files(vec![data_file(&table, "test/a.parquet", 10)]);
        let table = action.apply(tx).unwrap().commit(&catalog).await.unwrap();

        // Row ids 0..10 already belong to a.parquet.
        let tx = Transaction::new(&table);
        let action = tx.fast_append().add_data_files(vec![DataFile {
            first_row_id: Some(0),
            ..data_file(&table, "test/b.parquet", 5)
        }]);
        let err = action
            .apply(tx)
            .unwrap()
            .commit(&catalog)
            .await
            .expect_err("a caller-set first_row_id must fail the commit");
        assert_eq!(
            (err.kind(), err.message()),
            (
                ErrorKind::DataInvalid,
                "Cannot add data file test/b.parquet with first_row_id 0: first_row_id must not be assigned for added files"
            )
        );
        let reloaded = catalog.load_table(table.identifier()).await.unwrap();
        assert_eq!(reloaded.metadata(), table.metadata());
    }
}
