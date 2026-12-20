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

use async_trait::async_trait;

use crate::error::{Error, ErrorKind, Result};
use crate::spec::{
    FormatVersion, MAIN_BRANCH, PartitionSpecRef, Schema, SortOrder, SortOrderRef, StructType,
    TableMetadata, TableMetadataBuildResult, UnboundPartitionSpec,
};
use crate::table::Table;
use crate::transaction::Transaction;
use crate::transaction::action::{ActionCommit, ApplyTransactionAction, StatelessAction};
use crate::{TableRequirement, TableUpdate};

/// Replaces a table's schema, partition spec and sort order, leaving it with no current
/// snapshot. Backs `REPLACE TABLE`.
///
/// Must be the first action in its transaction: applying it to a transaction that already has
/// actions returns [`ErrorKind::PreconditionFailed`]. Write the new contents against
/// [`ReplaceTableAction::staged_table`] and add them with a later action, such as
/// [`FastAppendAction`](crate::transaction::FastAppendAction).
///
/// Committing fails with [`ErrorKind::PreconditionFailed`], without retrying, if since the
/// transaction started the table was dropped and recreated, a concurrent change assigned new
/// column or partition field ids, or a concurrent change would give the replacement's partition
/// spec or sort order a different id than its staged table.
#[derive(Clone)]
pub struct ReplaceTableAction {
    table: Table,
    schema: Schema,
    partition_spec: UnboundPartitionSpec,
    sort_order: SortOrder,
    location: Option<String>,
    format_version: Option<FormatVersion>,
    properties: HashMap<String, String>,
}

impl ReplaceTableAction {
    pub(crate) fn new(table: Table, schema: Schema) -> Self {
        Self {
            table,
            schema,
            partition_spec: UnboundPartitionSpec::builder().build(),
            sort_order: SortOrder::unsorted_order(),
            location: None,
            format_version: None,
            properties: HashMap::new(),
        }
    }

    /// Sets the partition spec. Defaults to unpartitioned.
    pub fn set_partition_spec(mut self, partition_spec: impl Into<UnboundPartitionSpec>) -> Self {
        self.partition_spec = partition_spec.into();
        self
    }

    /// Sets the sort order. Defaults to unsorted.
    pub fn set_sort_order(mut self, sort_order: SortOrder) -> Self {
        self.sort_order = sort_order;
        self
    }

    /// Moves the table to `location`.
    pub fn set_location(mut self, location: String) -> Self {
        self.location = Some(location);
        self
    }

    /// Upgrades the table to `format_version`.
    pub fn set_format_version(mut self, format_version: FormatVersion) -> Self {
        self.format_version = Some(format_version);
        self
    }

    /// Sets `properties` on top of the table's existing ones.
    pub fn set_properties(mut self, properties: HashMap<String, String>) -> Self {
        self.properties = properties;
        self
    }

    /// Returns the table as it will be after the replacement, to write its new contents against.
    ///
    /// # Errors
    /// - The table is format version 1, which is not supported.
    /// - The format version would downgrade the table.
    /// - The partition spec or sort order names a column missing from the schema.
    /// - The schema takes the name of a partition field in one of the table's specs without
    ///   being that field's source column.
    /// - The properties contain a reserved property.
    pub fn staged_table(&self) -> Result<Table> {
        let metadata = self.replace(self.table.metadata())?.metadata;
        self.table.clone().into_builder().metadata(metadata).build()
    }

    fn replace(&self, metadata: &TableMetadata) -> Result<TableMetadataBuildResult> {
        metadata
            .clone()
            .into_builder(None)
            .build_replacement(
                self.schema.clone(),
                self.partition_spec.clone(),
                self.sort_order.clone(),
                self.location.clone(),
                self.format_version,
                self.properties.clone(),
            )?
            .build()
    }
}

impl ApplyTransactionAction for ReplaceTableAction {
    fn apply(self, tx: Transaction) -> Result<Transaction> {
        if !tx.actions.is_empty() {
            return Err(Error::new(
                ErrorKind::PreconditionFailed,
                "Cannot replace table: it must be the first action in its transaction",
            ));
        }
        ReplaceTable(self).apply(tx)
    }
}

/// The [`ReplaceTableAction`] as committed, behind its check that it is the first action.
#[derive(Clone)]
struct ReplaceTable(ReplaceTableAction);

#[async_trait]
impl StatelessAction for ReplaceTable {
    async fn commit(&self, table: &Table) -> Result<ActionCommit> {
        let action = &self.0;
        let original = action.table.metadata();
        let base = table.metadata();
        // Catches the table being dropped and recreated under the same name.
        if base.uuid() != original.uuid() {
            return Err(Error::new(
                ErrorKind::PreconditionFailed,
                "Cannot replace table: it was recreated since the transaction started",
            )
            .with_context("expected", original.uuid())
            .with_context("found", base.uuid()));
        }
        // Catches a concurrent change assigning ids the staged replacement may also have used.
        if (base.last_column_id(), base.last_partition_id())
            != (original.last_column_id(), original.last_partition_id())
        {
            return Err(Error::new(
                ErrorKind::PreconditionFailed,
                "Cannot replace table: a concurrent change assigned new column or partition field ids",
            ));
        }

        let staged = action.replace(original)?;
        let sets = |matches: fn(&TableUpdate) -> bool| staged.changes.iter().any(matches);
        let mut updates = Vec::new();
        // main didn't exist when staged, but a concurrent commit such as a first append created it.
        if base.snapshot_for_ref(MAIN_BRANCH).is_some()
            && !sets(
                |update| matches!(update, TableUpdate::RemoveSnapshotRef { ref_name } if ref_name == MAIN_BRANCH),
            )
        {
            updates.push(TableUpdate::RemoveSnapshotRef {
                ref_name: MAIN_BRANCH.to_string(),
            });
        }
        // The staged schema was already current, but a concurrent change may have switched it.
        if !sets(|update| matches!(update, TableUpdate::SetCurrentSchema { .. })) {
            updates.push(TableUpdate::SetCurrentSchema {
                schema_id: staged.metadata.current_schema_id(),
            });
        }
        // The staged spec was already the default, but a concurrent change may have switched it.
        if !sets(|update| matches!(update, TableUpdate::SetDefaultSpec { .. })) {
            updates.push(TableUpdate::SetDefaultSpec {
                spec_id: staged.metadata.default_partition_spec_id(),
            });
        }
        // The staged sort order was already default, but a concurrent change may have switched it.
        if !sets(|update| matches!(update, TableUpdate::SetDefaultSortOrder { .. })) {
            updates.push(TableUpdate::SetDefaultSortOrder {
                sort_order_id: staged.metadata.default_sort_order_id(),
            });
        }
        updates.extend(staged.changes);

        let mut builder = base.clone().into_builder(None);
        for update in &updates {
            builder = update.clone().apply(builder)?;
        }
        // Catches the catalog renumbering the staged spec or sort order the data files reference.
        if layout(&staged.metadata) != layout(&builder.build()?.metadata) {
            return Err(Error::new(
                ErrorKind::PreconditionFailed,
                "Cannot replace table: a concurrent change would give the replacement different ids than its staged table",
            ));
        }

        let requirements = vec![
            TableRequirement::UuidMatch { uuid: base.uuid() },
            TableRequirement::RefSnapshotIdMatch {
                r#ref: MAIN_BRANCH.to_string(),
                snapshot_id: base.current_snapshot_id(),
            },
            TableRequirement::LastAssignedFieldIdMatch {
                last_assigned_field_id: base.last_column_id(),
            },
            TableRequirement::CurrentSchemaIdMatch {
                current_schema_id: base.current_schema_id(),
            },
            TableRequirement::LastAssignedPartitionIdMatch {
                last_assigned_partition_id: base.last_partition_id(),
            },
            TableRequirement::DefaultSpecIdMatch {
                default_spec_id: base.default_partition_spec_id(),
            },
            TableRequirement::DefaultSortOrderIdMatch {
                default_sort_order_id: base.default_sort_order_id(),
            },
        ];

        Ok(ActionCommit::new(updates, requirements))
    }
}

/// The parts of the table that the staged table's data files are written against.
fn layout(metadata: &TableMetadata) -> (&StructType, &PartitionSpecRef, &SortOrderRef) {
    (
        metadata.current_schema().as_struct(),
        metadata.default_partition_spec(),
        metadata.default_sort_order(),
    )
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::{Arc, Mutex};

    use super::ReplaceTable;
    use crate::catalog::MockCatalog;
    use crate::memory::tests::new_memory_catalog;
    use crate::spec::{
        DataContentType, DataFile, DataFileBuilder, DataFileFormat, FormatVersion, Literal,
        MAIN_BRANCH, NestedField, PrimitiveType, Schema, SortOrder, Struct, Transform, Type,
        UnboundPartitionField, UnboundPartitionSpec,
    };
    use crate::table::Table;
    use crate::test_utils::commit_with_fresh_state;
    use crate::transaction::tests::{make_v2_table, make_v3_minimal_table_in_catalog};
    use crate::transaction::{AddColumn, ApplyTransactionAction, Transaction};
    use crate::{
        Catalog, CommitErrorKind, Error, ErrorKind, TableCommit, TableCreation, TableIdent,
        TableRequirement, TableUpdate, UpdateTableResult,
    };

    fn replacement_schema() -> Schema {
        Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "x", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::optional(2, "w", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .unwrap()
    }

    fn data_file(table: &Table, path: &str) -> DataFile {
        let partition = if table.metadata().default_partition_spec().is_unpartitioned() {
            Struct::empty()
        } else {
            Struct::from_iter([Some(Literal::long(1))])
        };
        DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path(path.to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(10)
            .partition(partition)
            .partition_spec_id(table.metadata().default_partition_spec_id())
            .build()
            .unwrap()
    }

    async fn append(table: &Table, path: &str, catalog: &impl Catalog) -> Table {
        let tx = Transaction::new(table);
        tx.fast_append()
            .add_data_files(vec![data_file(table, path)])
            .apply(tx)
            .unwrap()
            .commit(catalog)
            .await
            .unwrap()
    }

    fn replace_with_new_contents(table: &Table) -> (Transaction, Table) {
        let tx = Transaction::new(table);
        let replace = tx.replace_table(replacement_schema());
        let staged = replace.staged_table().unwrap();
        let tx = replace.apply(tx).unwrap();
        let tx = tx
            .fast_append()
            .add_data_files(vec![data_file(&staged, "test/new.parquet")])
            .apply(tx)
            .unwrap();
        (tx, staged)
    }

    /// Creates a v2 table partitioned by `identity(x)`, as v2 can't hold the v3 fixture's defaults.
    async fn make_v2_table_in_catalog(catalog: &impl Catalog) -> Table {
        let ident =
            TableIdent::from_strs([format!("ns-{}", uuid::Uuid::new_v4()), "t".into()]).unwrap();
        catalog
            .create_namespace(ident.namespace(), HashMap::new())
            .await
            .unwrap();
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "x", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::required(2, "y", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .unwrap();
        let spec = UnboundPartitionSpec::builder()
            .add_partition_field(
                UnboundPartitionField::builder()
                    .source_ids(vec![1])
                    .name("x")
                    .transform(Transform::Identity)
                    .build()
                    .unwrap(),
            )
            .unwrap()
            .build();
        catalog
            .create_table(
                ident.namespace(),
                TableCreation::builder()
                    .name(ident.name().to_string())
                    .schema(schema)
                    .partition_spec(spec)
                    .format_version(FormatVersion::V2)
                    .build(),
            )
            .await
            .unwrap()
    }

    async fn assert_replace_commits_new_contents_and_keeps_history(
        catalog: &impl Catalog,
        table: Table,
    ) {
        let table = append(&table, "test/old.parquet", catalog).await;

        let (tx, staged) = replace_with_new_contents(&table);
        let replaced = tx.commit(catalog).await.unwrap();

        let metadata = replaced.metadata();
        let current = metadata.current_snapshot().unwrap();
        assert_eq!(metadata.format_version(), table.metadata().format_version());
        assert_eq!(metadata.uuid(), table.metadata().uuid());
        assert_eq!(
            metadata.current_schema(),
            staged.metadata().current_schema()
        );
        assert_eq!(current.parent_snapshot_id(), None);
        assert_eq!(metadata.snapshots().count(), 2);
        assert_eq!(
            current.summary().additional_properties["total-data-files"],
            "1"
        );
    }

    #[tokio::test]
    async fn test_replace_table_commits_new_contents_and_keeps_history_on_v3() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        assert_replace_commits_new_contents_and_keeps_history(&catalog, table).await;
    }

    #[tokio::test]
    async fn test_replace_table_commits_new_contents_and_keeps_history_on_v2() {
        let catalog = new_memory_catalog().await;
        let table = make_v2_table_in_catalog(&catalog).await;
        assert_replace_commits_new_contents_and_keeps_history(&catalog, table).await;
    }

    #[tokio::test]
    async fn test_replace_table_retry_rederives_the_replacement_against_the_refreshed_table() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        let refreshed = append(&table, "test/concurrent.parquet", &catalog).await;
        let (tx, staged) = replace_with_new_contents(&table);

        let mut mock = MockCatalog::new();
        let loads = AtomicU32::new(0);
        let (first, second) = (table.clone(), refreshed.clone());
        mock.expect_load_table().times(2).returning_st(move |_| {
            let loaded = if loads.fetch_add(1, Ordering::SeqCst) == 0 {
                first.clone()
            } else {
                second.clone()
            };
            Box::pin(async move { Ok(loaded) })
        });
        let removed_refs = Arc::new(Mutex::new(Vec::new()));
        let recorded = removed_refs.clone();
        let commits = AtomicU32::new(0);
        mock.expect_update_table()
            .times(2)
            .returning_st(move |mut commit| {
                if commits.fetch_add(1, Ordering::SeqCst) == 0 {
                    return Box::pin(async {
                        Err(Error::new(
                            ErrorKind::Commit(CommitErrorKind::Conflict),
                            "Commit conflict",
                        )
                        .with_retryable(true))
                    });
                }
                let updates = commit.take_updates();
                recorded.lock().unwrap().extend(
                    updates
                        .iter()
                        .filter(|update| matches!(update, TableUpdate::RemoveSnapshotRef { .. }))
                        .cloned(),
                );
                let committed = TableCommit::builder()
                    .ident(commit.identifier().clone())
                    .updates(updates)
                    .requirements(commit.take_requirements())
                    .build()
                    .apply(refreshed.clone());
                Box::pin(async move { UpdateTableResult::from_table(&committed?) })
            });
        let replaced = tx.commit(&mock).await.unwrap();

        let metadata = replaced.metadata();
        assert_eq!(*removed_refs.lock().unwrap(), vec![
            TableUpdate::RemoveSnapshotRef {
                ref_name: MAIN_BRANCH.to_string(),
            }
        ]);
        assert_eq!(
            metadata.current_snapshot().unwrap().parent_snapshot_id(),
            None
        );
        assert_eq!(
            metadata.current_schema().as_struct(),
            staged.metadata().current_schema().as_struct()
        );
        assert_eq!(
            metadata.default_partition_spec(),
            staged.metadata().default_partition_spec()
        );
        assert_eq!(
            metadata.default_sort_order(),
            staged.metadata().default_sort_order()
        );
    }

    #[tokio::test]
    async fn test_replace_table_commits_after_a_concurrent_append() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;

        let (tx, _) = replace_with_new_contents(&table);
        append(&table, "test/concurrent.parquet", &catalog).await;
        let replaced = tx.commit(&catalog).await.unwrap();

        let metadata = replaced.metadata();
        let current = metadata.current_snapshot().unwrap();
        assert_eq!(current.parent_snapshot_id(), None);
        assert_eq!(metadata.snapshots().count(), 2);
        assert_eq!(
            current.summary().additional_properties["total-data-files"],
            "1"
        );
    }

    #[tokio::test]
    async fn test_replace_table_fails_when_a_concurrent_change_assigns_new_field_ids() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;

        let (tx, _) = replace_with_new_contents(&table);
        let concurrent = Transaction::new(&table);
        concurrent
            .update_schema()
            .add_column(AddColumn::optional(
                "v",
                Type::Primitive(PrimitiveType::Int),
            ))
            .apply(concurrent)
            .unwrap()
            .commit(&catalog)
            .await
            .unwrap();
        let err = tx.commit(&catalog).await.unwrap_err();

        assert_eq!(err.kind(), ErrorKind::PreconditionFailed);
        assert_eq!(
            err.message(),
            "Cannot replace table: a concurrent change assigned new column or partition field ids"
        );
        assert!(!err.retryable());
    }

    /// Replaces a table that has an unused column `v` with `schema` while `v` is dropped
    /// concurrently, returning the staged and the replaced table.
    async fn replace_while_dropping_an_unused_column(
        schema: impl FnOnce(&Table) -> Schema,
    ) -> (Table, Table) {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        let tx = Transaction::new(&table);
        let table = tx
            .update_schema()
            .add_column(AddColumn::optional(
                "v",
                Type::Primitive(PrimitiveType::Int),
            ))
            .apply(tx)
            .unwrap()
            .commit(&catalog)
            .await
            .unwrap();

        let tx = Transaction::new(&table);
        let replace = tx.replace_table(schema(&table));
        let staged = replace.staged_table().unwrap();
        let tx = replace.apply(tx).unwrap();
        let tx = tx
            .fast_append()
            .add_data_files(vec![data_file(&staged, "test/new.parquet")])
            .apply(tx)
            .unwrap();

        let concurrent = Transaction::new(&table);
        concurrent
            .update_schema()
            .delete_column("v")
            .apply(concurrent)
            .unwrap()
            .commit(&catalog)
            .await
            .unwrap();
        (staged, tx.commit(&catalog).await.unwrap())
    }

    #[tokio::test]
    async fn test_replace_table_keeps_the_staged_ids_of_a_concurrently_dropped_column() {
        let (staged, replaced) = replace_while_dropping_an_unused_column(|_| {
            Schema::builder()
                .with_fields(vec![
                    NestedField::required(1, "x", Type::Primitive(PrimitiveType::Long)).into(),
                    NestedField::optional(2, "v", Type::Primitive(PrimitiveType::Int)).into(),
                ])
                .build()
                .unwrap()
        })
        .await;

        assert_eq!(
            replaced.metadata().current_schema().as_struct(),
            staged.metadata().current_schema().as_struct()
        );
    }

    #[tokio::test]
    async fn test_replace_table_restores_its_unchanged_schema_over_a_concurrent_schema_change() {
        let (staged, replaced) = replace_while_dropping_an_unused_column(|table| {
            (**table.metadata().current_schema()).clone()
        })
        .await;

        assert_eq!(
            replaced.metadata().current_schema().as_struct(),
            staged.metadata().current_schema().as_struct()
        );
    }

    /// Stages a replacement that keeps the table's schema, partition spec and sort order, after
    /// `add` gives the table a second spec or sort order. Commits it after `switch` makes that
    /// the default concurrently, returning the staged and the replaced table.
    async fn replace_with_unchanged_layout_while_switching(
        add: TableUpdate,
        switch: TableUpdate,
    ) -> (Table, Table) {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        let commit = |update: TableUpdate| {
            TableCommit::builder()
                .ident(table.identifier().clone())
                .updates(vec![update])
                .requirements(vec![])
                .build()
        };
        catalog.update_table(commit(add)).await.unwrap();
        let table = catalog.load_table(table.identifier()).await.unwrap();

        let metadata = table.metadata();
        let tx = Transaction::new(&table);
        let replace = tx
            .replace_table((**metadata.current_schema()).clone())
            .set_partition_spec((**metadata.default_partition_spec()).clone())
            .set_sort_order((**metadata.default_sort_order()).clone());
        let staged = replace.staged_table().unwrap();
        let tx = replace.apply(tx).unwrap();
        let tx = tx
            .fast_append()
            .add_data_files(vec![data_file(&staged, "test/new.parquet")])
            .apply(tx)
            .unwrap();

        catalog.update_table(commit(switch)).await.unwrap();
        (staged, tx.commit(&catalog).await.unwrap())
    }

    #[tokio::test]
    async fn test_replace_table_restores_its_unchanged_spec_over_a_concurrent_change() {
        let (staged, replaced) = replace_with_unchanged_layout_while_switching(
            TableUpdate::AddSpec {
                spec: UnboundPartitionSpec::builder().build(),
            },
            TableUpdate::SetDefaultSpec { spec_id: 1 },
        )
        .await;

        assert_eq!(
            replaced.metadata().default_partition_spec(),
            staged.metadata().default_partition_spec()
        );
    }

    #[tokio::test]
    async fn test_replace_table_restores_its_unchanged_sort_order_over_a_concurrent_change() {
        let (staged, replaced) = replace_with_unchanged_layout_while_switching(
            TableUpdate::AddSortOrder {
                sort_order: SortOrder::unsorted_order(),
            },
            TableUpdate::SetDefaultSortOrder { sort_order_id: 0 },
        )
        .await;

        assert_eq!(
            replaced.metadata().default_sort_order(),
            staged.metadata().default_sort_order()
        );
    }

    #[tokio::test]
    async fn test_replace_table_fails_when_the_catalog_would_renumber_its_spec() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;

        let (tx, _) = replace_with_new_contents(&table);
        catalog
            .update_table(
                TableCommit::builder()
                    .ident(table.identifier().clone())
                    .updates(vec![TableUpdate::AddSpec {
                        spec: UnboundPartitionSpec::builder()
                            .add_partition_field(
                                UnboundPartitionField::builder()
                                    .source_ids(vec![1])
                                    .name("x_part")
                                    .transform(Transform::Identity)
                                    .build()
                                    .unwrap(),
                            )
                            .unwrap()
                            .build(),
                    }])
                    .requirements(vec![])
                    .build(),
            )
            .await
            .unwrap();
        let err = tx.commit(&catalog).await.unwrap_err();

        assert_eq!(err.kind(), ErrorKind::PreconditionFailed);
        assert_eq!(
            err.message(),
            "Cannot replace table: a concurrent change would give the replacement different ids than its staged table"
        );
        assert!(!err.retryable());
    }

    #[tokio::test]
    async fn test_replace_table_fails_when_the_table_was_recreated() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;

        let (tx, _) = replace_with_new_contents(&table);
        let metadata = table.metadata();
        catalog.drop_table(table.identifier()).await.unwrap();
        catalog
            .create_table(
                table.identifier().namespace(),
                TableCreation::builder()
                    .name(table.identifier().name().to_string())
                    .schema((**metadata.current_schema()).clone())
                    .partition_spec((**metadata.default_partition_spec()).clone())
                    .sort_order((**metadata.default_sort_order()).clone())
                    .format_version(FormatVersion::V3)
                    .build(),
            )
            .await
            .unwrap();
        let err = tx.commit(&catalog).await.unwrap_err();

        assert_eq!(err.kind(), ErrorKind::PreconditionFailed);
        assert_eq!(
            err.message(),
            "Cannot replace table: it was recreated since the transaction started"
        );
        assert!(!err.retryable());
    }

    #[test]
    fn test_replace_table_must_be_the_first_action() {
        let table = make_v2_table();
        let tx = Transaction::new(&table);
        let tx = tx
            .update_table_properties()
            .set("key".to_string(), "value".to_string())
            .apply(tx)
            .unwrap();

        let err = tx
            .replace_table(replacement_schema())
            .apply(tx)
            .err()
            .unwrap();

        assert_eq!(err.kind(), ErrorKind::PreconditionFailed);
        assert_eq!(
            err.message(),
            "Cannot replace table: it must be the first action in its transaction"
        );
    }

    /// Returns the `RemoveSnapshotRef` updates that replacing `table` commits against it.
    async fn removed_refs(table: &Table) -> Vec<TableUpdate> {
        let tx = Transaction::new(table);
        let mut commit =
            commit_with_fresh_state(ReplaceTable(tx.replace_table(replacement_schema())), table)
                .await
                .unwrap();
        commit
            .take_updates()
            .into_iter()
            .filter(|update| matches!(update, TableUpdate::RemoveSnapshotRef { .. }))
            .collect()
    }

    #[tokio::test]
    async fn test_replace_table_without_main_removes_no_ref() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;

        assert_eq!(removed_refs(&table).await, vec![]);
    }

    #[tokio::test]
    async fn test_replace_table_removes_main_once() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        let table = append(&table, "test/old.parquet", &catalog).await;

        assert_eq!(removed_refs(&table).await, vec![
            TableUpdate::RemoveSnapshotRef {
                ref_name: MAIN_BRANCH.to_string(),
            }
        ]);
    }

    #[tokio::test]
    async fn test_replace_table_requires_the_base_it_replaced() {
        let table = make_v2_table();
        let tx = Transaction::new(&table);
        let mut commit =
            commit_with_fresh_state(ReplaceTable(tx.replace_table(replacement_schema())), &table)
                .await
                .unwrap();

        let base = table.metadata();
        assert_eq!(commit.take_requirements(), vec![
            TableRequirement::UuidMatch { uuid: base.uuid() },
            TableRequirement::RefSnapshotIdMatch {
                r#ref: MAIN_BRANCH.to_string(),
                snapshot_id: base.current_snapshot_id(),
            },
            TableRequirement::LastAssignedFieldIdMatch {
                last_assigned_field_id: base.last_column_id(),
            },
            TableRequirement::CurrentSchemaIdMatch {
                current_schema_id: base.current_schema_id(),
            },
            TableRequirement::LastAssignedPartitionIdMatch {
                last_assigned_partition_id: base.last_partition_id(),
            },
            TableRequirement::DefaultSpecIdMatch {
                default_spec_id: base.default_partition_spec_id(),
            },
            TableRequirement::DefaultSortOrderIdMatch {
                default_sort_order_id: base.default_sort_order_id(),
            },
        ]);
    }

    #[test]
    fn test_staged_table_applies_the_location_format_version_and_properties() {
        let table = make_v2_table();
        let staged = Transaction::new(&table)
            .replace_table(replacement_schema())
            .set_location("s3://bucket/moved".to_string())
            .set_format_version(FormatVersion::V3)
            .set_properties(HashMap::from([("key".to_string(), "value".to_string())]))
            .staged_table()
            .unwrap();

        let metadata = staged.metadata();
        assert_eq!(metadata.location(), "s3://bucket/moved");
        assert_eq!(metadata.format_version(), FormatVersion::V3);
        assert_eq!(metadata.properties()["key"], "value");
        assert_eq!(metadata.current_snapshot_id(), None);
    }
}
