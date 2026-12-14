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

use async_trait::async_trait;

use crate::Result;
use crate::TableUpdate::UpgradeFormatVersion;
use crate::error::invalid_data;
use crate::spec::FormatVersion;
use crate::table::Table;
use crate::transaction::action::{ActionCommit, StatelessAction};

/// A transaction action to upgrade a table's format version.
///
/// This action is used within a transaction to indicate that the
/// table's format version should be upgraded to a specified version.
/// Data cannot be written to a table after upgrading it to [`FormatVersion::V4`], because writing v4
/// manifests is not supported, and an upgrade cannot be reverted.
/// The location remains optional until explicitly set via [`UpgradeFormatVersionAction::set_format_version`].
#[derive(Clone)]
pub struct UpgradeFormatVersionAction {
    format_version: Option<FormatVersion>,
}

impl UpgradeFormatVersionAction {
    /// Creates a new `UpgradeFormatVersionAction` with no version set.
    pub(crate) fn new() -> Self {
        UpgradeFormatVersionAction {
            format_version: None,
        }
    }

    /// Sets the target format version for the upgrade.
    ///
    /// # Arguments
    ///
    /// * `format_version` - The version to upgrade the table format to.
    ///
    /// # Returns
    ///
    /// Returns the updated `UpgradeFormatVersionAction` with the format version set.
    pub fn set_format_version(mut self, format_version: FormatVersion) -> Self {
        self.format_version = Some(format_version);
        self
    }
}

#[async_trait]
impl StatelessAction for UpgradeFormatVersionAction {
    async fn commit(&self, _table: &Table) -> Result<ActionCommit> {
        let format_version = self.format_version.ok_or_else(|| {
            invalid_data!("FormatVersion is not set for UpgradeFormatVersionAction!")
        })?;

        Ok(ActionCommit::new(
            vec![UpgradeFormatVersion { format_version }],
            vec![],
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use as_any::Downcast;
    use futures::TryStreamExt;

    use crate::arrow::ArrowReaderOptions;
    use crate::spec::FormatVersion;
    use crate::table::Table;
    use crate::test_utils::scan::TableTestFixture;
    use crate::transaction::Transaction;
    use crate::transaction::action::{ActionEntry, ApplyTransactionAction, StatelessAction};
    use crate::transaction::upgrade_format_version::UpgradeFormatVersionAction;

    #[test]
    fn test_upgrade_format_version() {
        let table = crate::transaction::tests::make_v1_table();
        let tx = Transaction::new(&table);
        let tx = tx
            .upgrade_table_version()
            .set_format_version(FormatVersion::V2)
            .apply(tx)
            .unwrap();

        assert_eq!(tx.actions.len(), 1);

        let action = (*tx.actions[0])
            .downcast_ref::<ActionEntry<UpgradeFormatVersionAction>>()
            .unwrap()
            .action();

        assert_eq!(action.format_version, Some(FormatVersion::V2));
    }

    #[tokio::test]
    async fn test_upgrade_to_v4_keeps_v3_snapshots_readable() {
        async fn scan(table: &Table) -> Vec<arrow_array::RecordBatch> {
            let stream = table
                .scan()
                .build()
                .unwrap()
                .to_arrow(ArrowReaderOptions::default())
                .await
                .unwrap();
            stream.try_collect().await.unwrap()
        }

        let mut fixture = TableTestFixture::new();
        fixture.setup_v3_manifest_files().await;
        let mut v3_metadata = fixture.table.metadata().clone();
        v3_metadata.next_row_id = 100;
        let v3_table = fixture
            .table
            .with_metadata(Arc::new(v3_metadata.clone()))
            .unwrap();
        let v3_batches = scan(&v3_table).await;
        assert!(!v3_batches.is_empty());

        let updates = Transaction::new(&v3_table)
            .upgrade_table_version()
            .set_format_version(FormatVersion::V4)
            .commit(&v3_table)
            .await
            .unwrap()
            .take_updates();
        let v4_table = Transaction::update_table_metadata(v3_table, &updates).unwrap();

        let mut expected = v3_metadata;
        expected.format_version = FormatVersion::V4;
        expected.last_updated_ms = v4_table.metadata().last_updated_ms;
        assert_eq!(v4_table.metadata(), &expected);
        assert_eq!(scan(&v4_table).await, v3_batches);
    }
}
