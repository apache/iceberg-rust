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
use std::sync::Arc;

use uuid::Uuid;

use super::schema::assign_fresh_ids;
use super::{
    DEFAULT_PARTITION_SPEC_ID, DEFAULT_SCHEMA_ID, FormatVersion, MAIN_BRANCH, MetadataLog,
    ONE_MINUTE_MS, PartitionField, PartitionSpec, PartitionSpecBuilder, PartitionStatisticsFile,
    Schema, SchemaId, SchemaRef, Snapshot, SnapshotLog, SnapshotReference, SnapshotRetention,
    SortOrder, SortOrderRef, StatisticsFile, StructType, TableMetadata, TableProperties, Transform,
    UNPARTITIONED_LAST_ASSIGNED_ID, UnboundPartitionField, UnboundPartitionSpec,
};
use crate::error::{CommitErrorKind, Error, ErrorKind, Result, invalid_data};
use crate::spec::{EncryptedKey, INITIAL_ROW_ID, MAX_NEXT_ROW_ID, MIN_FORMAT_VERSION_ROW_LINEAGE};
use crate::{TableCreation, TableUpdate};

pub(crate) const FIRST_FIELD_ID: i32 = 1;
/// The spec reserves field ids above this for metadata columns.
const MAX_FIELD_ID: i32 = i32::MAX - 200;

/// Manipulating table metadata.
///
/// For this builder the order of called functions matters. Functions are applied in-order.
/// All operations applied to the `TableMetadata` are tracked in `changes` as  a chronologically
/// ordered vec of `TableUpdate`.
/// If an operation does not lead to a change of the `TableMetadata`, the corresponding update
/// is omitted from `changes`.
///
/// Unlike a typical builder pattern, the order of function calls matters.
/// Some basic rules:
/// - `add_schema` must be called before `set_current_schema`.
/// - If a new partition spec and schema are added, the schema should be added first.
#[derive(Debug, Clone)]
pub struct TableMetadataBuilder {
    metadata: TableMetadata,
    changes: Vec<TableUpdate>,
    last_added_schema_id: Option<SchemaId>,
    last_added_spec_id: Option<i32>,
    last_added_order_id: Option<i64>,
    // None if this is a new table (from_metadata) method not used
    previous_history_entry: Option<MetadataLog>,
    // `last-updated-ms` of the new metadata. `build` uses the current time if it is unset.
    last_updated_ms: Option<i64>,
}

#[derive(Debug, Clone, PartialEq)]
/// Result of modifying or creating a `TableMetadata`.
pub struct TableMetadataBuildResult {
    /// The new `TableMetadata`.
    pub metadata: TableMetadata,
    /// The changes that were applied to the metadata.
    pub changes: Vec<TableUpdate>,
    /// Expired metadata logs
    pub expired_metadata_logs: Vec<MetadataLog>,
}

impl TableMetadataBuilder {
    /// Proxy id for "last added" items, including schema, partition spec, sort order.
    pub const LAST_ADDED: i32 = -1;

    /// Create a `TableMetadata` object from scratch.
    ///
    /// This method re-assign ids of fields in the schema, schema.id, sort_order.id and
    /// spec.id. It should only be used to create new table metadata from scratch.
    pub fn new(
        schema: Schema,
        spec: impl Into<UnboundPartitionSpec>,
        sort_order: SortOrder,
        location: String,
        format_version: FormatVersion,
        properties: HashMap<String, String>,
    ) -> Result<Self> {
        // Re-assign field_ids, schema.id, sort_order.id and spec.id for a new table.
        let (fresh_schema, fresh_spec, fresh_sort_order) =
            Self::reassign_ids(schema, spec.into(), sort_order)?;
        let schema_id = fresh_schema.schema_id();

        let builder = Self {
            metadata: TableMetadata {
                format_version,
                table_uuid: Uuid::now_v7(),
                location: "".to_string(), // Overwritten immediately by set_location
                last_sequence_number: 0,
                last_updated_ms: 0,    // Overwritten by build() if not set before
                last_column_id: -1,    // Overwritten immediately by add_current_schema
                current_schema_id: -1, // Overwritten immediately by add_current_schema
                schemas: HashMap::new(),
                partition_specs: HashMap::new(),
                default_spec: Arc::new(
                    // The spec id (-1) is just a proxy value and can be any negative number.
                    // 0 would lead to wrong changes in the builder if the provided spec by the user is
                    // also unpartitioned.
                    // The `default_spec` value is always replaced at the end of this method by he `add_default_partition_spec`
                    // method.
                    PartitionSpec::unpartition_spec().with_spec_id(-1),
                ), // Overwritten immediately by add_default_partition_spec
                default_partition_type: StructType::new(vec![]),
                last_partition_id: UNPARTITIONED_LAST_ASSIGNED_ID,
                properties: HashMap::new(),
                current_snapshot_id: None,
                snapshots: HashMap::new(),
                snapshot_log: vec![],
                sort_orders: HashMap::new(),
                metadata_log: vec![],
                default_sort_order_id: -1, // Overwritten immediately by add_default_sort_order
                refs: HashMap::default(),
                statistics: HashMap::new(),
                partition_statistics: HashMap::new(),
                encryption_keys: HashMap::new(),
                next_row_id: INITIAL_ROW_ID,
            },
            last_updated_ms: None,
            changes: vec![],
            last_added_schema_id: Some(schema_id),
            last_added_spec_id: None,
            last_added_order_id: None,
            previous_history_entry: None,
        };

        builder
            .set_location(location)
            .add_current_schema(fresh_schema)?
            .add_default_partition_spec(fresh_spec.into_unbound())?
            .add_default_sort_order(fresh_sort_order)?
            .set_properties(properties)
    }

    /// Creates a new table metadata builder from the given metadata to modify it.
    /// `current_file_location` is the location where the current version
    /// of the metadata file is stored. This is used to update the metadata log.
    /// If `current_file_location` is `None`, the metadata log will not be updated.
    /// This should only be used to stage-create tables.
    #[must_use]
    pub fn new_from_metadata(
        previous: TableMetadata,
        current_file_location: Option<String>,
    ) -> Self {
        Self {
            previous_history_entry: current_file_location.map(|l| MetadataLog {
                metadata_file: l,
                timestamp_ms: previous.last_updated_ms,
            }),
            metadata: previous,
            changes: Vec::default(),
            last_added_schema_id: None,
            last_added_spec_id: None,
            last_added_order_id: None,
            last_updated_ms: None,
        }
    }

    /// Creates a new table metadata builder from the given table creation.
    pub fn from_table_creation(table_creation: TableCreation) -> Result<Self> {
        let TableCreation {
            name: _,
            location,
            schema,
            partition_spec,
            sort_order,
            properties,
            format_version,
        } = table_creation;

        let location =
            location.ok_or_else(|| invalid_data!("Can't create table without location"))?;
        let partition_spec = partition_spec.unwrap_or(UnboundPartitionSpec {
            spec_id: None,
            fields: vec![],
        });

        Self::new(
            schema,
            partition_spec,
            sort_order.unwrap_or(SortOrder::unsorted_order()),
            location,
            format_version,
            properties,
        )
    }

    /// Replaces the table's schema, partition spec and sort order, leaving it with no
    /// current snapshot. Backs `REPLACE TABLE`.
    ///
    /// The table keeps its uuid, properties and snapshots, so earlier snapshots stay readable.
    /// Only the `main` branch is removed; other branches and tags are kept.
    ///
    /// Columns are matched to the current schema by full name and keep their field ids, even
    /// when their type changes; new columns get ids above `last_column_id`, never a dropped
    /// column's id.
    ///
    /// Partition fields reuse the highest id an equivalent field has in any of the table's specs,
    /// and other fields get ids above `last_partition_id`.
    ///
    /// `location` moves the table, `None` leaves it in place. `format_version` upgrades the table,
    /// `None` keeps its version. `properties` are applied on top of the existing ones, so an
    /// existing `write.parquet.compression-codec` is kept.
    ///
    /// The caller adds the snapshot holding the new contents, if any, before building.
    ///
    /// # Errors
    /// - The table is format version 1, which is not supported.
    /// - `format_version` would downgrade the table.
    /// - The partition spec or sort order names a column missing from `schema`.
    /// - `schema` takes the name of a partition field in one of the table's specs without being
    ///   that field's source column.
    /// - `properties` contains a reserved property.
    pub(crate) fn build_replacement(
        self,
        schema: Schema,
        spec: impl Into<UnboundPartitionSpec>,
        sort_order: SortOrder,
        location: Option<String>,
        format_version: Option<FormatVersion>,
        properties: HashMap<String, String>,
    ) -> Result<Self> {
        if self.metadata.format_version == FormatVersion::V1 {
            return Err(Error::new(
                ErrorKind::FeatureUnsupported,
                "Table replacement is not supported for format version 1",
            ));
        }

        let format_version = format_version.unwrap_or(self.metadata.format_version);
        let spec = spec.into();

        let previous_id_to_name = schema.field_id_to_name_map().clone();
        let fresh_schema = assign_fresh_ids(
            schema,
            self.get_current_schema()?,
            self.metadata.last_column_id,
        )?;

        let (fresh_spec, fresh_sort_order) =
            Self::rebind_to_schema(&previous_id_to_name, &fresh_schema, spec, sort_order)?;
        let fresh_spec = self.reassign_partition_field_ids(fresh_spec, &fresh_schema)?;

        let mut builder = self.upgrade_format_version(format_version)?;
        if builder.metadata.refs.contains_key(MAIN_BRANCH) {
            builder = builder.remove_ref(MAIN_BRANCH);
        }

        let builder = builder
            .add_current_schema(fresh_schema)?
            .add_default_partition_spec(fresh_spec)?
            .add_default_sort_order(fresh_sort_order)?;

        let builder = match location {
            Some(location) => builder.set_location(location),
            None => builder,
        };

        builder.set_properties(properties)
    }

    /// Sets `last-updated-ms` of the new metadata, for example to a catalog's commit time.
    ///
    /// [`Self::build`] fails if the commit leaves `main` on a snapshot it added whose
    /// timestamp is more than a minute after this time.
    pub fn set_last_updated_ms(mut self, last_updated_ms: i64) -> Self {
        self.last_updated_ms = Some(last_updated_ms);
        self
    }

    /// Changes uuid of table metadata.
    pub fn assign_uuid(mut self, uuid: Uuid) -> Self {
        if self.metadata.table_uuid != uuid {
            self.metadata.table_uuid = uuid;
            self.changes.push(TableUpdate::AssignUuid { uuid });
        }

        self
    }

    /// Upgrade `FormatVersion`. Downgrades are not allowed.
    ///
    /// # Errors
    /// - Cannot downgrade to older format versions.
    pub fn upgrade_format_version(mut self, format_version: FormatVersion) -> Result<Self> {
        if format_version < self.metadata.format_version {
            return Err(invalid_data!(
                "Cannot downgrade FormatVersion from {} to {}",
                self.metadata.format_version,
                format_version
            ));
        }

        if format_version != self.metadata.format_version {
            match format_version {
                FormatVersion::V1 => {
                    // No changes needed for V1
                }
                FormatVersion::V2 => {
                    self.metadata.format_version = format_version;
                    self.changes
                        .push(TableUpdate::UpgradeFormatVersion { format_version });
                }
                FormatVersion::V3 => {
                    self.metadata.format_version = format_version;
                    // Set next-row-id to 0 when upgrading to v3 as per Iceberg spec
                    self.metadata.next_row_id = INITIAL_ROW_ID;
                    self.changes
                        .push(TableUpdate::UpgradeFormatVersion { format_version });
                }
            }
        }

        Ok(self)
    }

    /// Set properties. If a property already exists, it will be overwritten.
    ///
    /// If a reserved property is set, the corresponding action is performed and the property is not persisted.
    /// Currently the following reserved properties are supported:
    /// * format-version: Set the format version of the table.
    ///
    /// # Errors
    /// - If properties contains a reserved property
    pub fn set_properties(mut self, properties: HashMap<String, String>) -> Result<Self> {
        // List of specified properties that are RESERVED and should not be persisted.
        let reserved_properties = properties
            .keys()
            .filter(|key| TableProperties::RESERVED_PROPERTIES.contains(&key.as_str()))
            .map(ToString::to_string)
            .collect::<Vec<_>>();

        if !reserved_properties.is_empty() {
            return Err(invalid_data!(
                "Table properties should not contain reserved properties, but got: [{}]",
                reserved_properties.join(", ")
            ));
        }

        if properties.is_empty() {
            return Ok(self);
        }

        self.metadata.properties.extend(properties.clone());
        self.changes.push(TableUpdate::SetProperties {
            updates: properties,
        });

        Ok(self)
    }

    /// Remove properties from the table metadata.
    /// Does nothing if the key is not present.
    ///
    /// # Errors
    /// - If properties to remove contains a reserved property
    pub fn remove_properties(mut self, properties: &[String]) -> Result<Self> {
        // remove duplicates
        let properties = properties.iter().cloned().collect::<HashSet<_>>();

        // disallow removal of reserved properties
        let reserved_properties = properties
            .iter()
            .filter(|key| TableProperties::RESERVED_PROPERTIES.contains(&key.as_str()))
            .map(ToString::to_string)
            .collect::<Vec<_>>();

        if !reserved_properties.is_empty() {
            return Err(invalid_data!(
                "Table properties to remove contain reserved properties: [{}]",
                reserved_properties.join(", ")
            ));
        }

        for property in &properties {
            self.metadata.properties.remove(property);
        }

        if !properties.is_empty() {
            self.changes.push(TableUpdate::RemoveProperties {
                removals: properties.into_iter().collect(),
            });
        }

        Ok(self)
    }

    /// Set the location of the table, stripping any trailing slashes.
    pub fn set_location(mut self, location: String) -> Self {
        let location = location.trim_end_matches('/').to_string();
        if self.metadata.location != location {
            self.changes.push(TableUpdate::SetLocation {
                location: location.clone(),
            });
            self.metadata.location = location;
        }

        self
    }

    /// Add a snapshot to the table metadata.
    ///
    /// # Errors
    /// - Snapshot id already exists.
    /// - For format version > 1: the snapshot has a parent and its sequence number is not above the last sequence number.
    /// - The snapshot's timestamp is more than a minute before the last snapshot log entry.
    /// - For format version >= 3: the first-row-id of the snapshot is lower than the next-row-id of the table.
    /// - For format version >= 3: added-rows is null or first-row-id is null.
    /// - For format version >= 3: next-row-id plus added-rows is above `i64::MAX`.
    ///
    /// A sequence number or first-row-id behind the table means the snapshot was built on outdated
    /// table metadata. These two errors are a retryable [`CommitErrorKind::Conflict`].
    pub fn add_snapshot(mut self, snapshot: Snapshot) -> Result<Self> {
        if self
            .metadata
            .snapshots
            .contains_key(&snapshot.snapshot_id())
        {
            return Err(invalid_data!(
                "Snapshot already exists for: '{}'",
                snapshot.snapshot_id()
            ));
        }

        if self.metadata.format_version != FormatVersion::V1
            && snapshot.sequence_number() <= self.metadata.last_sequence_number
            && snapshot.parent_snapshot_id().is_some()
        {
            return Err(stale_snapshot(format!(
                "Cannot add snapshot with sequence number {} older than last sequence number {}",
                snapshot.sequence_number(),
                self.metadata.last_sequence_number
            )));
        }

        if let Some(last) = self.metadata.snapshot_log.last() {
            // commits can happen concurrently from different machines.
            // A tolerance helps us avoid failure for small clock skew
            if snapshot.timestamp_ms() - last.timestamp_ms < -ONE_MINUTE_MS {
                return Err(invalid_data!(
                    "Invalid snapshot timestamp {}: before last snapshot timestamp {}",
                    snapshot.timestamp_ms(),
                    last.timestamp_ms
                ));
            }
        }

        let mut added_rows = None;
        if self.metadata.format_version >= MIN_FORMAT_VERSION_ROW_LINEAGE {
            if let Some((first_row_id, added_rows_count)) = snapshot.row_range() {
                if first_row_id < self.metadata.next_row_id {
                    return Err(stale_snapshot(format!(
                        "Cannot add a snapshot, first-row-id is behind table next-row-id: {first_row_id} < {}",
                        self.metadata.next_row_id
                    )));
                }

                added_rows = Some(added_rows_count);
            } else {
                return Err(invalid_data!(
                    "Cannot add a snapshot: first-row-id is null. first-row-id must be set for format version >= {MIN_FORMAT_VERSION_ROW_LINEAGE}",
                ));
            }
        }

        if let Some(added_rows) = added_rows {
            self.metadata.next_row_id = self
                .metadata
                .next_row_id
                .checked_add(added_rows)
                .filter(|next_row_id| *next_row_id <= MAX_NEXT_ROW_ID)
                .ok_or_else(|| {
                    invalid_data!(
                        "Cannot add snapshot: the new next-row-id would exceed the maximum of the spec's long type"
                    )
                    .with_context("next_row_id", self.metadata.next_row_id.to_string())
                    .with_context("added_rows", added_rows.to_string())
                })?;
        }

        // Mutation happens in next line - must be infallible from here
        self.changes.push(TableUpdate::AddSnapshot {
            snapshot: snapshot.clone(),
        });

        self.metadata.last_sequence_number = snapshot.sequence_number();
        self.metadata
            .snapshots
            .insert(snapshot.snapshot_id(), snapshot.into());

        Ok(self)
    }

    /// Append a snapshot to the specified branch.
    /// Retention settings from the `branch` are re-used.
    ///
    /// # Errors
    /// - Any of the preconditions of `self.add_snapshot` are not met.
    pub fn set_branch_snapshot(self, snapshot: Snapshot, branch: &str) -> Result<Self> {
        let reference = self.metadata.refs.get(branch).cloned();

        let reference = if let Some(mut reference) = reference {
            if !reference.is_branch() {
                return Err(invalid_data!(
                    "Cannot append snapshot to non-branch reference '{branch}'",
                ));
            }

            reference.snapshot_id = snapshot.snapshot_id();
            reference
        } else {
            SnapshotReference {
                snapshot_id: snapshot.snapshot_id(),
                retention: SnapshotRetention::Branch {
                    min_snapshots_to_keep: None,
                    max_snapshot_age_ms: None,
                    max_ref_age_ms: None,
                },
            }
        };

        self.add_snapshot(snapshot)?.set_ref(branch, reference)
    }

    /// Remove snapshots by its ids from the table metadata.
    /// Does nothing if a snapshot id is not present.
    /// Records removed snapshot IDs once each, in the order they first appear
    /// in `snapshot_ids`.
    /// Refs pointing to a removed snapshot are removed as well, see [`Self::remove_ref`].
    pub fn remove_snapshots(mut self, snapshot_ids: &[i64]) -> Self {
        let mut removed_snapshots = Vec::with_capacity(snapshot_ids.len());

        for &snapshot_id in snapshot_ids {
            if self.metadata.snapshots.remove(&snapshot_id).is_some() {
                removed_snapshots.push(snapshot_id);
            }
        }

        if !removed_snapshots.is_empty() {
            self.changes.push(TableUpdate::RemoveSnapshots {
                snapshot_ids: removed_snapshots,
            });
        }

        for &snapshot_id in snapshot_ids {
            self = self
                .remove_statistics(snapshot_id)
                .remove_partition_statistics(snapshot_id);
        }

        // Remove refs that are no longer valid
        let mut dangling_refs: Vec<String> = self
            .metadata
            .refs
            .iter()
            .filter(|(_, v)| !self.metadata.snapshots.contains_key(&v.snapshot_id))
            .map(|(name, _)| name.clone())
            .collect();
        dangling_refs.sort();

        for ref_name in dangling_refs {
            self = self.remove_ref(&ref_name);
        }

        self
    }

    /// Set a reference to a snapshot.
    ///
    /// Setting `main` also sets the current snapshot; [`Self::build`] logs the snapshot `main` ends
    /// on.
    ///
    /// # Errors
    /// - The snapshot id is unknown.
    pub fn set_ref(mut self, ref_name: &str, reference: SnapshotReference) -> Result<Self> {
        if self
            .metadata
            .refs
            .get(ref_name)
            .is_some_and(|snap_ref| snap_ref.eq(&reference))
        {
            return Ok(self);
        }

        let Some(snapshot) = self.metadata.snapshots.get(&reference.snapshot_id) else {
            return Err(invalid_data!(
                "Cannot set '{ref_name}' to unknown snapshot: '{}'",
                reference.snapshot_id
            ));
        };

        // Current snapshot id is set only for the main branch
        if ref_name == MAIN_BRANCH {
            self.metadata.current_snapshot_id = Some(snapshot.snapshot_id());
        }

        self.changes.push(TableUpdate::SetSnapshotRef {
            ref_name: ref_name.to_string(),
            reference: reference.clone(),
        });
        self.metadata.refs.insert(ref_name.to_string(), reference);

        Ok(self)
    }

    /// Remove a reference
    ///
    /// If `ref_name='main'` the current snapshot id is set to `None`.
    pub fn remove_ref(mut self, ref_name: &str) -> Self {
        if ref_name == MAIN_BRANCH {
            self.metadata.current_snapshot_id = None;
        }

        if self.metadata.refs.remove(ref_name).is_some() || ref_name == MAIN_BRANCH {
            self.changes.push(TableUpdate::RemoveSnapshotRef {
                ref_name: ref_name.to_string(),
            });
        }

        self
    }

    /// Set statistics for a snapshot
    pub fn set_statistics(mut self, statistics: StatisticsFile) -> Self {
        self.metadata
            .statistics
            .insert(statistics.snapshot_id, statistics.clone());
        self.changes.push(TableUpdate::SetStatistics {
            statistics: statistics.clone(),
        });
        self
    }

    /// Remove statistics for a snapshot
    pub fn remove_statistics(mut self, snapshot_id: i64) -> Self {
        let previous = self.metadata.statistics.remove(&snapshot_id);
        if previous.is_some() {
            self.changes
                .push(TableUpdate::RemoveStatistics { snapshot_id });
        }
        self
    }

    /// Set partition statistics
    pub fn set_partition_statistics(
        mut self,
        partition_statistics_file: PartitionStatisticsFile,
    ) -> Self {
        self.metadata.partition_statistics.insert(
            partition_statistics_file.snapshot_id,
            partition_statistics_file.clone(),
        );
        self.changes.push(TableUpdate::SetPartitionStatistics {
            partition_statistics: partition_statistics_file,
        });
        self
    }

    /// Remove partition statistics
    pub fn remove_partition_statistics(mut self, snapshot_id: i64) -> Self {
        let previous = self.metadata.partition_statistics.remove(&snapshot_id);
        if previous.is_some() {
            self.changes
                .push(TableUpdate::RemovePartitionStatistics { snapshot_id });
        }
        self
    }

    /// Add a schema to the table metadata.
    ///
    /// The provided `schema.schema_id` may not be used.
    ///
    /// Important: Use this method with caution. The builder does not check
    /// if the added schema is compatible with the current schema.
    ///
    /// # Errors
    /// - A field id is above 2147483447 (`i32::MAX - 200`). The spec reserves higher ids for
    ///   metadata columns.
    pub fn add_schema(mut self, schema: Schema) -> Result<Self> {
        let highest_field_id = schema.highest_field_id();
        if highest_field_id > MAX_FIELD_ID {
            return Err(invalid_data!(
                "Cannot add schema: field '{}' has id {}, but field ids above {} are reserved \
                 for metadata columns",
                schema
                    .name_by_field_id(highest_field_id)
                    .unwrap_or_default(),
                highest_field_id,
                MAX_FIELD_ID
            ));
        }

        let new_schema_id = self.reuse_or_create_new_schema_id(&schema);
        let schema_found = self.metadata.schemas.contains_key(&new_schema_id);

        if schema_found {
            if self.last_added_schema_id != Some(new_schema_id) {
                self.changes.push(TableUpdate::AddSchema {
                    schema: schema.clone(),
                });
                self.last_added_schema_id = Some(new_schema_id);
            }

            return Ok(self);
        }

        // New schemas might contain only old columns. In this case last_column_id should not be
        // reduced.
        self.metadata.last_column_id =
            std::cmp::max(self.metadata.last_column_id, schema.highest_field_id());

        // Set schema-id
        let schema = match new_schema_id == schema.schema_id() {
            true => schema,
            false => schema.with_schema_id(new_schema_id),
        };

        self.metadata
            .schemas
            .insert(new_schema_id, schema.clone().into());

        self.changes.push(TableUpdate::AddSchema { schema });

        self.last_added_schema_id = Some(new_schema_id);

        Ok(self)
    }

    /// Set the current schema id.
    ///
    /// If `schema_id` is -1, the last added schema is set as the current schema.
    ///
    /// Errors:
    /// - provided `schema_id` is -1 but no schema has been added via `add_schema`.
    /// - No schema with the provided `schema_id` exists.
    /// - A field of the schema takes the name of a partition field it is not the source of.
    pub fn set_current_schema(mut self, mut schema_id: SchemaId) -> Result<Self> {
        if schema_id == Self::LAST_ADDED {
            schema_id = self.last_added_schema_id.ok_or_else(|| {
                invalid_data!(
                    "Cannot set current schema to last added schema: no schema has been added."
                )
            })?;
        };
        let schema_id = schema_id; // Make immutable

        if schema_id == self.metadata.current_schema_id {
            return Ok(self);
        }

        let schema = self.metadata.schemas.get(&schema_id).ok_or_else(|| {
            invalid_data!("Cannot set current schema to unknown schema with id: '{schema_id}'")
        })?;
        self.validate_schema_field_names(schema)?;

        // Old partition specs and sort-orders should be preserved even if they are not compatible with the new schema,
        // so that older metadata can still be interpreted.
        // Default partition spec and sort order are checked in the build() method
        // which allows other default partition specs and sort orders to be set before the build.

        self.metadata.current_schema_id = schema_id;

        if self.last_added_schema_id == Some(schema_id) {
            self.changes.push(TableUpdate::SetCurrentSchema {
                schema_id: Self::LAST_ADDED,
            });
        } else {
            self.changes
                .push(TableUpdate::SetCurrentSchema { schema_id });
        }

        Ok(self)
    }

    /// Add a schema and set it as the current schema.
    pub fn add_current_schema(self, schema: Schema) -> Result<Self> {
        self.add_schema(schema)?
            .set_current_schema(Self::LAST_ADDED)
    }

    /// Validate schema field names against the partition field names of every spec.
    ///
    /// A partition field whose source column is absent from `schema` is skipped: its spec is
    /// historical, kept only so old metadata can be interpreted, so the name is free to reuse.
    /// Otherwise the name may only be taken by the source column itself, which is the identity
    /// partition case that [`Self::validate_partition_field_names`] allows in the other direction.
    ///
    /// # Errors
    /// - A schema field takes the name of a partition field it is not the source of.
    fn validate_schema_field_names(&self, schema: &Schema) -> Result<()> {
        for (spec_id, spec) in &self.metadata.partition_specs {
            for partition_field in spec.fields() {
                if schema.field_by_id(partition_field.source_id).is_none() {
                    continue;
                }

                let Some(schema_field) = schema.field_by_name(&partition_field.name) else {
                    continue;
                };

                if schema_field.id != partition_field.source_id {
                    return Err(invalid_data!(
                        "Cannot set current schema {}: field '{}' with id {} conflicts with a \
                         partition field of that name in spec {} sourced from field id {}",
                        schema.schema_id(),
                        partition_field.name,
                        schema_field.id,
                        spec_id,
                        partition_field.source_id
                    ));
                }
            }
        }

        Ok(())
    }

    /// Validate partition field names against schema field names across all historical schemas.
    ///
    /// Due to Iceberg's multi-version property, partition fields can share names with schema fields
    /// if they meet specific requirements (identity or void transform + matching source field ID).
    /// This validation enforces those rules across all historical schema versions.
    ///
    /// # Errors
    /// - Partition field name conflicts with schema field name but doesn't use identity or void
    ///   transform.
    /// - Partition field uses identity or void transform but references wrong source field ID.
    fn validate_partition_field_names(&self, unbound_spec: &UnboundPartitionSpec) -> Result<()> {
        if self.metadata.schemas.is_empty() {
            return Ok(());
        }

        let current_schema = self.get_current_schema()?;
        for partition_field in unbound_spec.fields() {
            let exists_in_any_schema = self
                .metadata
                .name_exists_in_any_schema(partition_field.name());

            // Skip if partition field name doesn't conflict with any schema field
            if !exists_in_any_schema {
                continue;
            }

            // If name exists in schemas, validate against current schema rules
            if let Some(schema_field) = current_schema.field_by_name(partition_field.name()) {
                let has_matching_source_id = schema_field.id == partition_field.source_id()?;

                if !partition_field.transform().may_share_name_with_source() {
                    return Err(invalid_data!(
                        "Cannot create partition with name '{}' that conflicts with schema field and is not an identity or void transform.",
                        partition_field.name()
                    ));
                }

                if !has_matching_source_id {
                    return Err(invalid_data!(
                        "Cannot create identity or void partition sourced from different field in schema. \
                             Field name '{}' has id `{}` in schema but partition source id is `{}`",
                        partition_field.name(),
                        schema_field.id,
                        partition_field.source_id()?
                    ));
                }
            }
        }

        Ok(())
    }

    /// Add a partition spec to the table metadata.
    ///
    /// The spec is bound eagerly to the current schema.
    /// If a schema is added in the same set of changes, the schema should be added first.
    ///
    /// Even if `unbound_spec.spec_id` is provided as `Some`, it may not be used.
    ///
    /// # Errors
    /// - The partition spec cannot be bound to the current schema.
    /// - The partition spec has non-sequential field ids and the table format version is 1.
    pub fn add_partition_spec(mut self, unbound_spec: UnboundPartitionSpec) -> Result<Self> {
        let schema = self.get_current_schema()?.clone();

        // Check if partition field names conflict with schema field names across all schemas
        self.validate_partition_field_names(&unbound_spec)?;

        // Reuse field IDs for equivalent fields from existing partition specs
        let unbound_spec = self.reuse_partition_field_ids(unbound_spec)?;

        let spec = PartitionSpecBuilder::new_from_unbound(unbound_spec.clone(), schema)?
            .with_last_assigned_field_id(self.metadata.last_partition_id)
            .build()?;

        let new_spec_id = self.reuse_or_create_new_spec_id(&spec);
        let spec_found = self.metadata.partition_specs.contains_key(&new_spec_id);
        let spec = spec.with_spec_id(new_spec_id);
        let unbound_spec = unbound_spec.with_spec_id(new_spec_id);

        if spec_found {
            if self.last_added_spec_id != Some(new_spec_id) {
                self.changes
                    .push(TableUpdate::AddSpec { spec: unbound_spec });
                self.last_added_spec_id = Some(new_spec_id);
            }

            return Ok(self);
        }

        if self.metadata.format_version <= FormatVersion::V1 && !spec.has_sequential_ids() {
            return Err(invalid_data!(
                "Cannot add partition spec with non-sequential field ids to format version 1 table"
            ));
        }

        let highest_field_id = spec
            .highest_field_id()
            .unwrap_or(UNPARTITIONED_LAST_ASSIGNED_ID);
        self.metadata
            .partition_specs
            .insert(new_spec_id, Arc::new(spec));
        self.changes
            .push(TableUpdate::AddSpec { spec: unbound_spec });

        self.last_added_spec_id = Some(new_spec_id);
        self.metadata.last_partition_id =
            std::cmp::max(self.metadata.last_partition_id, highest_field_id);

        Ok(self)
    }

    /// Reuse partition field IDs for equivalent fields from existing partition specs.
    ///
    /// According to the Iceberg spec, partition field IDs must be reused if an existing
    /// partition spec contains an equivalent field (same source_id and transform).
    fn reuse_partition_field_ids(
        &self,
        unbound_spec: UnboundPartitionSpec,
    ) -> Result<UnboundPartitionSpec> {
        let equivalent_field_ids = Self::highest_equivalent_field_ids(
            self.metadata
                .partition_specs
                .values()
                .flat_map(|spec| spec.fields()),
        );

        // Create new fields with reused field IDs where possible
        let fields = unbound_spec
            .fields
            .into_iter()
            .map(|field| {
                if field.field_id().is_none()
                    && let Some(&existing_field_id) =
                        equivalent_field_ids.get(&(field.source_ids().to_vec(), field.transform()))
                {
                    field.with_field_id(existing_field_id)
                } else {
                    field
                }
            })
            .collect();

        Ok(UnboundPartitionSpec {
            spec_id: unbound_spec.spec_id,
            fields,
        })
    }

    /// Map each (source_ids, transform) pair to the highest field id assigned to it.
    ///
    /// Taking the highest keeps the result independent of the order `fields` arrive in, which for
    /// the specs of a `TableMetadata` is an arbitrary `HashMap` iteration order.
    fn highest_equivalent_field_ids<'a>(
        fields: impl Iterator<Item = &'a PartitionField>,
    ) -> HashMap<(Vec<i32>, Transform), i32> {
        let mut equivalent_field_ids = HashMap::new();
        for field in fields {
            equivalent_field_ids
                .entry((vec![field.source_id], field.transform))
                .and_modify(|id: &mut i32| *id = (*id).max(field.field_id))
                .or_insert(field.field_id);
        }
        equivalent_field_ids
    }

    /// Set the default partition spec.
    ///
    /// # Errors
    /// - spec_id is -1 but no spec has been added via `add_partition_spec`.
    /// - No partition spec with the provided `spec_id` exists.
    pub fn set_default_partition_spec(mut self, mut spec_id: i32) -> Result<Self> {
        if spec_id == Self::LAST_ADDED {
            spec_id = self.last_added_spec_id.ok_or_else(|| {
                invalid_data!(
                    "Cannot set default partition spec to last added spec: no spec has been added."
                )
            })?;
        }

        if self.metadata.default_spec.spec_id() == spec_id {
            return Ok(self);
        }

        if !self.metadata.partition_specs.contains_key(&spec_id) {
            return Err(invalid_data!(
                "Cannot set default partition spec to unknown spec with id: '{spec_id}'",
            ));
        }

        let schemaless_spec = self
            .metadata
            .partition_specs
            .get(&spec_id)
            .ok_or_else(|| {
                invalid_data!(
                    "Cannot set default partition spec to unknown spec with id: '{spec_id}'",
                )
            })?
            .clone();
        let spec = Arc::unwrap_or_clone(schemaless_spec);
        let spec_type = spec.partition_type(self.get_current_schema()?)?;
        self.metadata.default_spec = Arc::new(spec);
        self.metadata.default_partition_type = spec_type;

        if self.last_added_spec_id == Some(spec_id) {
            self.changes.push(TableUpdate::SetDefaultSpec {
                spec_id: Self::LAST_ADDED,
            });
        } else {
            self.changes.push(TableUpdate::SetDefaultSpec { spec_id });
        }

        Ok(self)
    }

    /// Add a partition spec and set it as the default
    pub fn add_default_partition_spec(self, unbound_spec: UnboundPartitionSpec) -> Result<Self> {
        self.add_partition_spec(unbound_spec)?
            .set_default_partition_spec(Self::LAST_ADDED)
    }

    /// Remove partition specs by their ids from the table metadata.
    /// Does nothing if a spec id is not present. Active partition specs
    /// should not be removed.
    ///
    /// # Errors
    /// - Cannot remove the default partition spec.
    pub fn remove_partition_specs(mut self, spec_ids: &[i32]) -> Result<Self> {
        if spec_ids.contains(&self.metadata.default_spec.spec_id()) {
            return Err(invalid_data!("Cannot remove default partition spec"));
        }

        let mut removed_specs = Vec::with_capacity(spec_ids.len());
        spec_ids.iter().for_each(|id| {
            if self.metadata.partition_specs.remove(id).is_some() {
                removed_specs.push(*id);
            }
        });

        if !removed_specs.is_empty() {
            self.changes.push(TableUpdate::RemovePartitionSpecs {
                spec_ids: removed_specs,
            });
        }

        Ok(self)
    }

    /// Add a sort order to the table metadata.
    ///
    /// The spec is bound eagerly to the current schema and must be valid for it.
    /// If a schema is added in the same set of changes, the schema should be added first.
    ///
    /// Even if `sort_order.order_id` is provided, it may not be used.
    ///
    /// # Errors
    /// - Sort order id to add already exists.
    /// - Sort order is incompatible with the current schema.
    pub fn add_sort_order(mut self, sort_order: SortOrder) -> Result<Self> {
        let new_order_id = self.reuse_or_create_new_sort_id(&sort_order);
        let sort_order_found = self.metadata.sort_orders.contains_key(&new_order_id);

        if sort_order_found {
            if self.last_added_order_id != Some(new_order_id) {
                self.changes.push(TableUpdate::AddSortOrder {
                    sort_order: sort_order.clone().with_order_id(new_order_id),
                });
                self.last_added_order_id = Some(new_order_id);
            }

            return Ok(self);
        }

        let schema = self.get_current_schema()?.clone().as_ref().clone();
        let sort_order = SortOrder::builder()
            .with_order_id(new_order_id)
            .with_fields(sort_order.fields)
            .build(&schema)
            .map_err(|e| {
                invalid_data!("Sort order to add is incompatible with current schema: {e}")
                    .with_source(e)
            })?;

        self.last_added_order_id = Some(new_order_id);
        self.metadata
            .sort_orders
            .insert(new_order_id, sort_order.clone().into());
        self.changes.push(TableUpdate::AddSortOrder { sort_order });

        Ok(self)
    }

    /// Set the default sort order. If `sort_order_id` is -1, the last added sort order is set as default.
    ///
    /// # Errors
    /// - sort_order_id is -1 but no sort order has been added via `add_sort_order`.
    /// - No sort order with the provided `sort_order_id` exists.
    pub fn set_default_sort_order(mut self, mut sort_order_id: i64) -> Result<Self> {
        if sort_order_id == Self::LAST_ADDED as i64 {
            sort_order_id = self.last_added_order_id.ok_or_else(|| {
                invalid_data!(
                    "Cannot set default sort order to last added order: no order has been added."
                )
            })?;
        }

        if self.metadata.default_sort_order_id == sort_order_id {
            return Ok(self);
        }

        if !self.metadata.sort_orders.contains_key(&sort_order_id) {
            return Err(invalid_data!(
                "Cannot set default sort order to unknown order with id: '{sort_order_id}'"
            ));
        }

        self.metadata.default_sort_order_id = sort_order_id;

        if self.last_added_order_id == Some(sort_order_id) {
            self.changes.push(TableUpdate::SetDefaultSortOrder {
                sort_order_id: Self::LAST_ADDED as i64,
            });
        } else {
            self.changes
                .push(TableUpdate::SetDefaultSortOrder { sort_order_id });
        }

        Ok(self)
    }

    /// Add a sort order and set it as the default
    fn add_default_sort_order(self, sort_order: SortOrder) -> Result<Self> {
        self.add_sort_order(sort_order)?
            .set_default_sort_order(Self::LAST_ADDED as i64)
    }

    /// Add an encryption key to the table metadata.
    pub fn add_encryption_key(mut self, key: EncryptedKey) -> Self {
        let key_id = key.key_id().to_string();
        if self.metadata.encryption_keys.contains_key(&key_id) {
            // already exists
            return self;
        }

        self.metadata.encryption_keys.insert(key_id, key.clone());
        self.changes.push(TableUpdate::AddEncryptionKey {
            encryption_key: key,
        });
        self
    }

    /// Remove an encryption key from the table metadata.
    pub fn remove_encryption_key(mut self, key_id: &str) -> Self {
        if self.metadata.encryption_keys.remove(key_id).is_some() {
            self.changes.push(TableUpdate::RemoveEncryptionKey {
                key_id: key_id.to_string(),
            });
        }
        self
    }

    /// Build the table metadata.
    ///
    /// `last-updated-ms` is the time given to [`Self::set_last_updated_ms`], or else the current
    /// time. If this builder set `main`, the snapshot log gets one entry for the snapshot `main`
    /// ends on: at the snapshot's timestamp if this builder added it, otherwise at
    /// `last-updated-ms`.
    ///
    /// # Errors
    /// - `last-updated-ms` is more than a minute before the last entry of the new snapshot log or
    ///   metadata log.
    /// - An entry of the new snapshot log is more than a minute older than the entry before it.
    pub fn build(mut self) -> Result<TableMetadataBuildResult> {
        self.metadata.last_updated_ms = self
            .last_updated_ms
            .unwrap_or_else(|| chrono::Utc::now().timestamp_millis());

        self.check_format_compatibility()?;

        // Check compatibility of the current schema to the default partition spec and sort order.
        // We use the `get_xxx` methods from the builder to avoid using the panicking
        // `TableMetadata.default_partition_spec` etc. methods.
        let schema = self.get_current_schema()?.clone();
        let sort_order = Arc::unwrap_or_clone(self.get_default_sort_order()?);

        self.metadata.default_spec = Arc::new(
            Arc::unwrap_or_clone(self.metadata.default_spec)
                .into_unbound()
                .bind(schema.clone())?,
        );
        self.metadata.default_partition_type =
            self.metadata.default_spec.partition_type(&schema)?;
        SortOrder::builder()
            .with_fields(sort_order.fields)
            .build(&schema)?;

        self.log_main_snapshot();
        self.update_snapshot_log()?;

        // Validate the metadata log with the entry for the previous file, as every reader does.
        if let Some(hist_entry) = self.previous_history_entry.take() {
            self.metadata.metadata_log.push(hist_entry);
        }
        let expired_metadata_logs = self.expire_metadata_log();
        self.metadata.try_normalize()?;

        Ok(TableMetadataBuildResult {
            metadata: self.metadata,
            changes: self.changes,
            expired_metadata_logs,
        })
    }

    fn expire_metadata_log(&mut self) -> Vec<MetadataLog> {
        let max_size = self
            .metadata
            .properties
            .get(TableProperties::PROPERTY_METADATA_PREVIOUS_VERSIONS_MAX)
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(TableProperties::PROPERTY_METADATA_PREVIOUS_VERSIONS_MAX_DEFAULT)
            .max(1);

        if self.metadata.metadata_log.len() > max_size {
            self.metadata
                .metadata_log
                .drain(0..self.metadata.metadata_log.len() - max_size)
                .collect()
        } else {
            Vec::new()
        }
    }

    /// Logs the snapshot `main` points at if this builder set `main`. Readers only see the
    /// metadata after a commit, so earlier positions of `main` within the commit get no entry.
    fn log_main_snapshot(&mut self) {
        let sets_main = self.changes.iter().any(|update| {
            matches!(update, TableUpdate::SetSnapshotRef { ref_name, .. } if ref_name == MAIN_BRANCH)
        });
        if !sets_main {
            return;
        }
        let Some(snapshot_id) = self.metadata.current_snapshot_id else {
            return;
        };
        let timestamp_ms = self
            .changes
            .iter()
            .find_map(|update| match update {
                TableUpdate::AddSnapshot { snapshot } if snapshot.snapshot_id() == snapshot_id => {
                    Some(snapshot.timestamp_ms())
                }
                _ => None,
            })
            .unwrap_or(self.metadata.last_updated_ms);
        self.metadata.snapshot_log.push(SnapshotLog {
            snapshot_id,
            timestamp_ms,
        });
    }

    fn update_snapshot_log(&mut self) -> Result<()> {
        let has_removed_snapshots = self
            .changes
            .iter()
            .any(|update| matches!(update, TableUpdate::RemoveSnapshots { .. }));

        if !has_removed_snapshots {
            return Ok(());
        }

        let mut new_snapshot_log = Vec::new();
        for log_entry in &self.metadata.snapshot_log {
            if self.metadata.snapshots.contains_key(&log_entry.snapshot_id) {
                new_snapshot_log.push(log_entry.clone());
            } else {
                // any invalid entry causes the history before it to be removed. otherwise, there could be
                // history gaps that cause time-travel queries to produce incorrect results. for example,
                // if history is [(t1, s1), (t2, s2), (t3, s3)] and s2 is removed, the history cannot be
                // [(t1, s1), (t3, s3)] because it appears that s3 was current during the time between t2
                // and t3 when in fact s2 was the current snapshot.
                new_snapshot_log.clear();
            }
        }

        if let Some(current_snapshot_id) = self.metadata.current_snapshot_id {
            let last_id = new_snapshot_log.last().map(|entry| entry.snapshot_id);
            if last_id != Some(current_snapshot_id) {
                return Err(invalid_data!(
                    "Cannot set invalid snapshot log: latest entry is not the current snapshot"
                ));
            }
        };

        self.metadata.snapshot_log = new_snapshot_log;
        Ok(())
    }

    /// Gives each field of `spec` the highest id an equivalent field has in the table's specs, or
    /// the next id above `last_partition_id`.
    fn reassign_partition_field_ids(
        &self,
        spec: PartitionSpec,
        schema: &Schema,
    ) -> Result<UnboundPartitionSpec> {
        let fields = spec
            .fields()
            .iter()
            .map(|field| {
                UnboundPartitionField::builder()
                    .source_ids(vec![field.source_id])
                    .name(field.name.clone())
                    .transform(field.transform)
                    .build()
            })
            .collect::<Result<Vec<_>>>()?;
        let spec = self.reuse_partition_field_ids(
            UnboundPartitionSpec::builder()
                .add_partition_fields(fields)?
                .build(),
        )?;

        Ok(
            PartitionSpecBuilder::new_from_unbound(spec, schema.clone())?
                .with_last_assigned_field_id(self.metadata.last_partition_id)
                .build()?
                .into_unbound(),
        )
    }

    fn reassign_ids(
        schema: Schema,
        spec: UnboundPartitionSpec,
        sort_order: SortOrder,
    ) -> Result<(Schema, PartitionSpec, SortOrder)> {
        // Re-assign field ids and schema ids for a new table.
        let previous_id_to_name = schema.field_id_to_name_map().clone();
        let fresh_schema = schema
            .into_builder()
            .with_schema_id(DEFAULT_SCHEMA_ID)
            .with_reassigned_field_ids(FIRST_FIELD_ID)
            .build()?;

        let (fresh_spec, fresh_sort_order) =
            Self::rebind_to_schema(&previous_id_to_name, &fresh_schema, spec, sort_order)?;

        Ok((fresh_schema, fresh_spec, fresh_sort_order))
    }

    /// Rebuilds `spec` and `sort_order` against `fresh_schema`, looking up each source column by
    /// the name `previous_id_to_name` gives for the field id they were built against.
    fn rebind_to_schema(
        previous_id_to_name: &HashMap<i32, String>,
        fresh_schema: &Schema,
        spec: UnboundPartitionSpec,
        sort_order: SortOrder,
    ) -> Result<(PartitionSpec, SortOrder)> {
        // Re-build partition spec with new ids
        let mut fresh_spec = PartitionSpecBuilder::new(fresh_schema.clone());
        for field in spec.fields() {
            let source_id = field.source_id()?;
            let source_field_name = previous_id_to_name.get(&source_id).ok_or_else(|| {
                invalid_data!(
                    "Cannot find source column with id {} for partition column {} in schema.",
                    source_id,
                    field.name()
                )
            })?;
            fresh_spec = fresh_spec.add_partition_field(
                source_field_name,
                field.name(),
                field.transform(),
            )?;
        }
        let fresh_spec = fresh_spec.build()?;

        // Re-build sort order with new ids
        let mut fresh_order = SortOrder::builder();
        for mut field in sort_order.fields {
            let source_field_name = previous_id_to_name.get(&field.source_id).ok_or_else(|| {
                invalid_data!(
                    "Cannot find source column with id {} for sort column in schema.",
                    field.source_id
                )
            })?;
            let new_field_id = fresh_schema
                       .field_by_name(source_field_name)
                       .ok_or_else(|| {
                           Error::new(
                               ErrorKind::Unexpected,
                               format!(
                                   "Cannot find source column with name {source_field_name} for sort column in re-assigned schema."
                               ),
                           )
                       })?.id;
            field.source_id = new_field_id;
            fresh_order.with_sort_field(field);
        }
        let fresh_sort_order = fresh_order.build(fresh_schema)?;

        Ok((fresh_spec, fresh_sort_order))
    }

    fn check_format_compatibility(&self) -> Result<()> {
        let format_version = self.metadata.format_version;
        if format_version < FormatVersion::V3 {
            let encryption_properties = [
                TableProperties::PROPERTY_ENCRYPTION_KEY_ID,
                TableProperties::PROPERTY_ENCRYPTION_DATA_KEY_LENGTH,
            ]
            .into_iter()
            .filter(|key| self.metadata.properties.contains_key(*key))
            .collect::<Vec<_>>();
            if !encryption_properties.is_empty() {
                return Err(invalid_data!(
                    "Invalid properties for {format_version}: [{}]",
                    encryption_properties.join(", ")
                ));
            }

            if !self.metadata.encryption_keys.is_empty() {
                return Err(invalid_data!(
                    "Encryption keys are not supported for {format_version} tables"
                ));
            }
        }

        Ok(())
    }

    fn reuse_or_create_new_schema_id(&self, new_schema: &Schema) -> SchemaId {
        self.metadata
            .schemas
            .iter()
            .find_map(|(id, schema)| new_schema.is_same_schema(schema).then_some(*id))
            .unwrap_or_else(|| self.get_highest_schema_id() + 1)
    }

    fn get_highest_schema_id(&self) -> SchemaId {
        *self
            .metadata
            .schemas
            .keys()
            .max()
            .unwrap_or(&self.metadata.current_schema_id)
    }

    fn get_current_schema(&self) -> Result<&SchemaRef> {
        self.metadata
            .schemas
            .get(&self.metadata.current_schema_id)
            .ok_or_else(|| {
                invalid_data!(
                    "Current schema with id '{}' not found in table metadata.",
                    self.metadata.current_schema_id
                )
            })
    }

    fn get_default_sort_order(&self) -> Result<SortOrderRef> {
        self.metadata
            .sort_orders
            .get(&self.metadata.default_sort_order_id)
            .cloned()
            .ok_or_else(|| {
                invalid_data!(
                    "Default sort order with id '{}' not found in table metadata.",
                    self.metadata.default_sort_order_id
                )
            })
    }

    /// If a compatible spec already exists, use the same ID. Otherwise, use 1 more than the highest ID.
    fn reuse_or_create_new_spec_id(&self, new_spec: &PartitionSpec) -> i32 {
        self.metadata
            .partition_specs
            .iter()
            .find_map(|(id, old_spec)| new_spec.is_compatible_with(old_spec).then_some(*id))
            .unwrap_or_else(|| {
                self.get_highest_spec_id()
                    .map(|id| id + 1)
                    .unwrap_or(DEFAULT_PARTITION_SPEC_ID)
            })
    }

    fn get_highest_spec_id(&self) -> Option<i32> {
        self.metadata.partition_specs.keys().max().copied()
    }

    /// If a compatible sort-order already exists, use the same ID. Otherwise, use 1 more than the highest ID.
    fn reuse_or_create_new_sort_id(&self, new_sort_order: &SortOrder) -> i64 {
        if new_sort_order.is_unsorted() {
            return SortOrder::unsorted_order().order_id;
        }

        self.metadata
            .sort_orders
            .iter()
            .find_map(|(id, sort_order)| {
                sort_order.fields.eq(&new_sort_order.fields).then_some(*id)
            })
            .unwrap_or_else(|| {
                self.highest_sort_order_id()
                    .unwrap_or(SortOrder::unsorted_order().order_id)
                    + 1
            })
    }

    fn highest_sort_order_id(&self) -> Option<i64> {
        self.metadata.sort_orders.keys().max().copied()
    }

    /// Remove schemas by their ids from the table metadata.
    /// Does nothing if a schema id is not present. Active schemas should not be removed.
    pub fn remove_schemas(mut self, schema_id_to_remove: &[SchemaId]) -> Result<Self> {
        if schema_id_to_remove.contains(&self.metadata.current_schema_id) {
            return Err(invalid_data!("Cannot remove current schema"));
        }

        if schema_id_to_remove.is_empty() {
            return Ok(self);
        }

        let mut removed_schemas = Vec::with_capacity(schema_id_to_remove.len());
        self.metadata.schemas.retain(|id, _schema| {
            if schema_id_to_remove.contains(id) {
                removed_schemas.push(*id);
                false
            } else {
                true
            }
        });

        self.changes.push(TableUpdate::RemoveSchemas {
            schema_ids: removed_schemas,
        });

        Ok(self)
    }
}

impl From<TableMetadataBuildResult> for TableMetadata {
    fn from(result: TableMetadataBuildResult) -> Self {
        result.metadata
    }
}

/// A snapshot built on outdated table metadata: the client can reload the table and retry.
fn stale_snapshot(message: String) -> Error {
    Error::new(ErrorKind::Commit(CommitErrorKind::Conflict), message).with_retryable(true)
}

#[cfg(test)]
mod tests {
    use std::fs::File;
    use std::io::BufReader;
    use std::thread::sleep;

    use super::*;
    use crate::TableIdent;
    use crate::io::FileIO;
    use crate::metadata_columns::RESERVED_FIELD_ID_FILE;
    use crate::spec::{
        BlobMetadata, NestedField, NullOrder, Operation, PartitionSpec, PrimitiveType, Schema,
        SnapshotRetention, SortDirection, SortField, StructType, Summary, TableProperties,
        Transform, Type, UnboundPartitionField,
    };
    use crate::table::Table;
    use crate::test_utils::scan::TableTestFixture;
    use crate::test_utils::test_runtime;
    use crate::util::snapshot::snapshot_id_as_of_time;

    const TEST_LOCATION: &str = "s3://bucket/test/location";
    const LAST_ASSIGNED_COLUMN_ID: i32 = 3;

    fn schema() -> Schema {
        Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "x", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::required(2, "y", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::required(3, "z", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .unwrap()
    }

    fn sort_order() -> SortOrder {
        let schema = schema();
        SortOrder::builder()
            .with_order_id(1)
            .with_sort_field(SortField {
                source_id: 3,
                transform: Transform::Bucket(4),
                direction: SortDirection::Descending,
                null_order: NullOrder::First,
            })
            .build(&schema)
            .unwrap()
    }

    fn partition_spec() -> UnboundPartitionSpec {
        UnboundPartitionSpec::builder()
            .with_spec_id(0)
            .add_partition_field(
                UnboundPartitionField::builder()
                    .source_ids(vec![2])
                    .name("y")
                    .transform(Transform::Identity)
                    .build()
                    .unwrap(),
            )
            .unwrap()
            .build()
    }

    fn metadata_without_changes(format_version: FormatVersion) -> TableMetadata {
        TableMetadataBuilder::new(
            schema(),
            partition_spec(),
            sort_order(),
            TEST_LOCATION.to_string(),
            format_version,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata
    }

    fn builder_without_changes(format_version: FormatVersion) -> TableMetadataBuilder {
        metadata_without_changes(format_version).into_builder(Some(
            "s3://bucket/test/location/metadata/metadata1.json".to_string(),
        ))
    }

    #[test]
    fn test_minimal_build() {
        let metadata = TableMetadataBuilder::new(
            schema(),
            partition_spec(),
            sort_order(),
            TEST_LOCATION.to_string(),
            FormatVersion::V1,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;

        assert_eq!(metadata.format_version, FormatVersion::V1);
        assert_eq!(metadata.location, TEST_LOCATION);
        assert_eq!(metadata.current_schema_id, 0);
        assert_eq!(metadata.default_spec.spec_id(), 0);
        assert_eq!(metadata.default_sort_order_id, 1);
        assert_eq!(metadata.last_partition_id, 1000);
        assert_eq!(metadata.last_column_id, 3);
        assert_eq!(metadata.snapshots.len(), 0);
        assert_eq!(metadata.current_snapshot_id, None);
        assert_eq!(metadata.refs.len(), 0);
        assert_eq!(metadata.properties.len(), 0);
        assert_eq!(metadata.metadata_log.len(), 0);
        assert_eq!(metadata.last_sequence_number, 0);
        assert_eq!(metadata.last_column_id, LAST_ASSIGNED_COLUMN_ID);

        // Test can serialize v1
        let _ = serde_json::to_string(&metadata).unwrap();

        // Test can serialize v2
        let metadata = metadata
            .into_builder(Some(
                "s3://bucket/test/location/metadata/metadata1.json".to_string(),
            ))
            .upgrade_format_version(FormatVersion::V2)
            .unwrap()
            .build()
            .unwrap()
            .metadata;

        assert_eq!(metadata.format_version, FormatVersion::V2);
        let _ = serde_json::to_string(&metadata).unwrap();
    }

    #[test]
    fn test_build_unpartitioned_unsorted() {
        let schema = Schema::builder().build().unwrap();
        let metadata = TableMetadataBuilder::new(
            schema.clone(),
            PartitionSpec::unpartition_spec(),
            SortOrder::unsorted_order(),
            TEST_LOCATION.to_string(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;

        assert_eq!(metadata.format_version, FormatVersion::V2);
        assert_eq!(metadata.location, TEST_LOCATION);
        assert_eq!(metadata.current_schema_id, 0);
        assert_eq!(metadata.default_spec.spec_id(), 0);
        assert_eq!(metadata.default_sort_order_id, 0);
        assert_eq!(metadata.last_partition_id, UNPARTITIONED_LAST_ASSIGNED_ID);
        assert_eq!(metadata.last_column_id, 0);
        assert_eq!(metadata.snapshots.len(), 0);
        assert_eq!(metadata.current_snapshot_id, None);
        assert_eq!(metadata.refs.len(), 0);
        assert_eq!(metadata.properties.len(), 0);
        assert_eq!(metadata.metadata_log.len(), 0);
        assert_eq!(metadata.last_sequence_number, 0);
    }

    #[test]
    fn test_reassigns_ids() {
        let schema = Schema::builder()
            .with_schema_id(10)
            .with_fields(vec![
                NestedField::required(11, "a", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::required(12, "b", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::required(
                    13,
                    "struct",
                    Type::Struct(StructType::new(vec![
                        NestedField::required(14, "nested", Type::Primitive(PrimitiveType::Long))
                            .into(),
                    ])),
                )
                .into(),
                NestedField::required(15, "c", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .unwrap();
        let spec = PartitionSpec::builder(schema.clone())
            .with_spec_id(20)
            .add_partition_field("a", "a", Transform::Identity)
            .unwrap()
            .add_partition_field("struct.nested", "nested_partition", Transform::Identity)
            .unwrap()
            .build()
            .unwrap();
        let sort_order = SortOrder::builder()
            .with_fields(vec![SortField {
                source_id: 11,
                transform: Transform::Identity,
                direction: SortDirection::Ascending,
                null_order: NullOrder::First,
            }])
            .with_order_id(10)
            .build(&schema)
            .unwrap();

        let (fresh_schema, fresh_spec, fresh_sort_order) =
            TableMetadataBuilder::reassign_ids(schema, spec.into_unbound(), sort_order).unwrap();

        let expected_schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "a", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::required(2, "b", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::required(
                    3,
                    "struct",
                    Type::Struct(StructType::new(vec![
                        NestedField::required(5, "nested", Type::Primitive(PrimitiveType::Long))
                            .into(),
                    ])),
                )
                .into(),
                NestedField::required(4, "c", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .unwrap();

        let expected_spec = PartitionSpec::builder(expected_schema.clone())
            .with_spec_id(0)
            .add_partition_field("a", "a", Transform::Identity)
            .unwrap()
            .add_partition_field("struct.nested", "nested_partition", Transform::Identity)
            .unwrap()
            .build()
            .unwrap();

        let expected_sort_order = SortOrder::builder()
            .with_fields(vec![SortField {
                source_id: 1,
                transform: Transform::Identity,
                direction: SortDirection::Ascending,
                null_order: NullOrder::First,
            }])
            .with_order_id(1)
            .build(&expected_schema)
            .unwrap();

        assert_eq!(fresh_schema, expected_schema);
        assert_eq!(fresh_spec, expected_spec);
        assert_eq!(fresh_sort_order, expected_sort_order);
    }

    #[test]
    fn test_ids_are_reassigned_for_new_metadata() {
        let schema = schema().into_builder().with_schema_id(10).build().unwrap();

        let metadata = TableMetadataBuilder::new(
            schema,
            partition_spec(),
            sort_order(),
            TEST_LOCATION.to_string(),
            FormatVersion::V1,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;

        assert_eq!(metadata.current_schema_id, 0);
        assert_eq!(metadata.current_schema().schema_id(), 0);
    }

    #[test]
    fn test_new_metadata_changes() {
        let changes = TableMetadataBuilder::new(
            schema(),
            partition_spec(),
            sort_order(),
            TEST_LOCATION.to_string(),
            FormatVersion::V1,
            HashMap::from_iter(vec![("property 1".to_string(), "value 1".to_string())]),
        )
        .unwrap()
        .build()
        .unwrap()
        .changes;

        pretty_assertions::assert_eq!(changes, vec![
            TableUpdate::SetLocation {
                location: TEST_LOCATION.to_string()
            },
            TableUpdate::AddSchema { schema: schema() },
            TableUpdate::SetCurrentSchema { schema_id: -1 },
            TableUpdate::AddSpec {
                // Because this is a new tables, field-ids are assigned
                // partition_spec() has None set for field-id
                spec: PartitionSpec::builder(schema())
                    .with_spec_id(0)
                    .add_unbound_field(
                        UnboundPartitionField::builder()
                            .source_ids(vec![2])
                            .field_id(1000)
                            .name("y".to_string())
                            .transform(Transform::Identity)
                            .build()
                            .unwrap()
                    )
                    .unwrap()
                    .build()
                    .unwrap()
                    .into_unbound(),
            },
            TableUpdate::SetDefaultSpec { spec_id: -1 },
            TableUpdate::AddSortOrder {
                sort_order: sort_order(),
            },
            TableUpdate::SetDefaultSortOrder { sort_order_id: -1 },
            TableUpdate::SetProperties {
                updates: HashMap::from_iter(vec![(
                    "property 1".to_string(),
                    "value 1".to_string()
                )]),
            }
        ]);
    }

    #[test]
    fn test_new_metadata_changes_unpartitioned_unsorted() {
        let schema = Schema::builder().build().unwrap();
        let changes = TableMetadataBuilder::new(
            schema.clone(),
            PartitionSpec::unpartition_spec().into_unbound(),
            SortOrder::unsorted_order(),
            TEST_LOCATION.to_string(),
            FormatVersion::V1,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .changes;

        pretty_assertions::assert_eq!(changes, vec![
            TableUpdate::SetLocation {
                location: TEST_LOCATION.to_string()
            },
            TableUpdate::AddSchema {
                schema: Schema::builder().build().unwrap(),
            },
            TableUpdate::SetCurrentSchema { schema_id: -1 },
            TableUpdate::AddSpec {
                // Because this is a new tables, field-ids are assigned
                // partition_spec() has None set for field-id
                spec: PartitionSpec::builder(schema)
                    .with_spec_id(0)
                    .build()
                    .unwrap()
                    .into_unbound(),
            },
            TableUpdate::SetDefaultSpec { spec_id: -1 },
            TableUpdate::AddSortOrder {
                sort_order: SortOrder::unsorted_order(),
            },
            TableUpdate::SetDefaultSortOrder { sort_order_id: -1 },
        ]);
    }

    #[test]
    fn test_add_partition_spec() {
        let builder = builder_without_changes(FormatVersion::V2);

        let added_spec = UnboundPartitionSpec::builder()
            .with_spec_id(10)
            .add_partition_fields(vec![
                // The previous field - has field_id set
                UnboundPartitionField::builder()
                    .source_ids(vec![2])
                    .field_id(1000)
                    .name("y".to_string())
                    .transform(Transform::Identity)
                    .build()
                    .unwrap(),
                // A new field without field id - should still be without field id in changes
                UnboundPartitionField::builder()
                    .source_ids(vec![3])
                    .name("z".to_string())
                    .transform(Transform::Identity)
                    .build()
                    .unwrap(),
            ])
            .unwrap()
            .build();

        let build_result = builder
            .add_partition_spec(added_spec.clone())
            .unwrap()
            .build()
            .unwrap();

        // Spec id should be re-assigned
        let expected_change = added_spec.with_spec_id(1);
        let expected_spec = PartitionSpec::builder(schema())
            .with_spec_id(1)
            .add_unbound_field(
                UnboundPartitionField::builder()
                    .source_ids(vec![2])
                    .field_id(1000)
                    .name("y".to_string())
                    .transform(Transform::Identity)
                    .build()
                    .unwrap(),
            )
            .unwrap()
            .add_unbound_field(
                UnboundPartitionField::builder()
                    .source_ids(vec![3])
                    .field_id(1001)
                    .name("z".to_string())
                    .transform(Transform::Identity)
                    .build()
                    .unwrap(),
            )
            .unwrap()
            .build()
            .unwrap();

        assert_eq!(build_result.changes.len(), 1);
        assert_eq!(
            build_result.metadata.partition_spec_by_id(1),
            Some(&Arc::new(expected_spec))
        );
        assert_eq!(build_result.metadata.default_spec.spec_id(), 0);
        assert_eq!(build_result.metadata.last_partition_id, 1001);
        pretty_assertions::assert_eq!(build_result.changes[0], TableUpdate::AddSpec {
            spec: expected_change
        });

        // Remove the spec
        let build_result = build_result
            .metadata
            .into_builder(Some(
                "s3://bucket/test/location/metadata/metadata1.json".to_string(),
            ))
            .remove_partition_specs(&[1])
            .unwrap()
            .build()
            .unwrap();

        assert_eq!(build_result.changes.len(), 1);
        assert_eq!(build_result.metadata.partition_specs.len(), 1);
        assert!(build_result.metadata.partition_spec_by_id(1).is_none());
    }

    #[test]
    fn test_set_default_partition_spec() {
        let builder = builder_without_changes(FormatVersion::V2);
        let schema = builder.get_current_schema().unwrap().clone();
        let added_spec = UnboundPartitionSpec::builder()
            .with_spec_id(10)
            .add_partition_field(
                UnboundPartitionField::builder()
                    .source_ids(vec![1])
                    .name("y_bucket[2]")
                    .transform(Transform::Bucket(2))
                    .build()
                    .unwrap(),
            )
            .unwrap()
            .build();

        let build_result = builder
            .add_partition_spec(added_spec.clone())
            .unwrap()
            .set_default_partition_spec(-1)
            .unwrap()
            .build()
            .unwrap();

        let expected_spec = PartitionSpec::builder(schema)
            .with_spec_id(1)
            .add_unbound_field(
                UnboundPartitionField::builder()
                    .source_ids(vec![1])
                    .field_id(1001)
                    .name("y_bucket[2]".to_string())
                    .transform(Transform::Bucket(2))
                    .build()
                    .unwrap(),
            )
            .unwrap()
            .build()
            .unwrap();

        assert_eq!(build_result.changes.len(), 2);
        assert_eq!(build_result.metadata.default_spec, Arc::new(expected_spec));
        assert_eq!(build_result.changes, vec![
            TableUpdate::AddSpec {
                // Should contain the actual ID that was used
                spec: added_spec.with_spec_id(1)
            },
            TableUpdate::SetDefaultSpec { spec_id: -1 }
        ]);
    }

    #[test]
    fn test_set_existing_default_partition_spec() {
        let builder = builder_without_changes(FormatVersion::V2);
        // Add and set an unbound spec as current
        let unbound_spec = UnboundPartitionSpec::builder().with_spec_id(1).build();
        let build_result = builder
            .add_partition_spec(unbound_spec.clone())
            .unwrap()
            .set_default_partition_spec(-1)
            .unwrap()
            .build()
            .unwrap();

        assert_eq!(build_result.changes.len(), 2);
        assert_eq!(build_result.changes[0], TableUpdate::AddSpec {
            spec: unbound_spec.clone()
        });
        assert_eq!(build_result.changes[1], TableUpdate::SetDefaultSpec {
            spec_id: -1
        });
        assert_eq!(
            build_result.metadata.default_spec,
            Arc::new(
                unbound_spec
                    .bind(build_result.metadata.current_schema().clone())
                    .unwrap()
            )
        );

        // Set old spec again
        let build_result = build_result
            .metadata
            .into_builder(Some(
                "s3://bucket/test/location/metadata/metadata1.json".to_string(),
            ))
            .set_default_partition_spec(0)
            .unwrap()
            .build()
            .unwrap();

        assert_eq!(build_result.changes.len(), 1);
        assert_eq!(build_result.changes[0], TableUpdate::SetDefaultSpec {
            spec_id: 0
        });
        assert_eq!(
            build_result.metadata.default_spec,
            Arc::new(
                partition_spec()
                    .bind(build_result.metadata.current_schema().clone())
                    .unwrap()
            )
        );
    }

    #[test]
    fn test_add_sort_order() {
        let builder = builder_without_changes(FormatVersion::V2);

        let added_sort_order = SortOrder::builder()
            .with_order_id(10)
            .with_fields(vec![SortField {
                source_id: 1,
                transform: Transform::Identity,
                direction: SortDirection::Ascending,
                null_order: NullOrder::First,
            }])
            .build(&schema())
            .unwrap();

        let build_result = builder
            .add_sort_order(added_sort_order.clone())
            .unwrap()
            .build()
            .unwrap();

        let expected_sort_order = added_sort_order.with_order_id(2);

        assert_eq!(build_result.changes.len(), 1);
        assert_eq!(build_result.metadata.sort_orders.keys().max(), Some(&2));
        pretty_assertions::assert_eq!(
            build_result.metadata.sort_order_by_id(2),
            Some(&Arc::new(expected_sort_order.clone()))
        );
        pretty_assertions::assert_eq!(build_result.changes[0], TableUpdate::AddSortOrder {
            sort_order: expected_sort_order
        });
    }

    #[test]
    fn test_add_compatible_schema() {
        let builder = builder_without_changes(FormatVersion::V2);

        let added_schema = Schema::builder()
            .with_schema_id(1)
            .with_fields(vec![
                NestedField::required(1, "x", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::required(2, "y", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::required(3, "z", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::required(4, "a", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .unwrap();

        let build_result = builder
            .add_current_schema(added_schema.clone())
            .unwrap()
            .build()
            .unwrap();

        assert_eq!(build_result.changes.len(), 2);
        assert_eq!(build_result.metadata.schemas.keys().max(), Some(&1));
        pretty_assertions::assert_eq!(
            build_result.metadata.schema_by_id(1),
            Some(&Arc::new(added_schema.clone()))
        );
        pretty_assertions::assert_eq!(build_result.changes[0], TableUpdate::AddSchema {
            schema: added_schema
        });
        assert_eq!(build_result.changes[1], TableUpdate::SetCurrentSchema {
            schema_id: -1
        });
    }

    #[test]
    fn test_set_current_schema_change_is_minus_one_if_schema_was_added_in_this_change() {
        let builder = builder_without_changes(FormatVersion::V2);

        let added_schema = Schema::builder()
            .with_schema_id(1)
            .with_fields(vec![
                NestedField::required(1, "x", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::required(2, "y", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::required(3, "z", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::required(4, "a", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .unwrap();

        let build_result = builder
            .add_schema(added_schema.clone())
            .unwrap()
            .set_current_schema(1)
            .unwrap()
            .build()
            .unwrap();

        assert_eq!(build_result.changes.len(), 2);
        assert_eq!(build_result.changes[1], TableUpdate::SetCurrentSchema {
            schema_id: -1
        });
    }

    #[test]
    fn test_add_schema_accepts_the_highest_unreserved_field_id() {
        let added_schema = Schema::builder()
            .with_schema_id(1)
            .with_fields(vec![
                NestedField::required(1, "x", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::required(2, "y", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::required(3, "z", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::optional(2147483447, "a", Type::Primitive(PrimitiveType::String))
                    .into(),
            ])
            .build()
            .unwrap();

        for format_version in [FormatVersion::V1, FormatVersion::V2, FormatVersion::V3] {
            let metadata = builder_without_changes(format_version)
                .add_current_schema(added_schema.clone())
                .unwrap()
                .build()
                .unwrap()
                .metadata;

            assert_eq!(metadata.current_schema(), &Arc::new(added_schema.clone()));
            assert_eq!(metadata.last_column_id, 2147483447);
        }
    }

    #[test]
    fn test_add_schema_rejects_field_ids_reserved_for_metadata_columns() {
        let reserved_top_level = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "x", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::optional(2147483448, "a", Type::Primitive(PrimitiveType::String))
                    .into(),
            ])
            .build()
            .unwrap();
        let reserved_nested = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "x", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::optional(
                    2,
                    "point",
                    Type::Struct(StructType::new(vec![
                        NestedField::optional(
                            RESERVED_FIELD_ID_FILE,
                            "y",
                            Type::Primitive(PrimitiveType::Double),
                        )
                        .into(),
                    ])),
                )
                .into(),
            ])
            .build()
            .unwrap();

        for format_version in [FormatVersion::V1, FormatVersion::V2, FormatVersion::V3] {
            for (schema, expected_message) in [
                (
                    &reserved_top_level,
                    "Cannot add schema: field 'a' has id 2147483448, but field ids above \
                     2147483447 are reserved for metadata columns",
                ),
                (
                    &reserved_nested,
                    "Cannot add schema: field 'point.y' has id 2147483646, but field ids above \
                     2147483447 are reserved for metadata columns",
                ),
            ] {
                let error = builder_without_changes(format_version)
                    .add_schema(schema.clone())
                    .unwrap_err();
                assert_eq!(error.kind(), ErrorKind::DataInvalid);
                assert_eq!(error.message(), expected_message);
            }
        }
    }

    #[test]
    fn test_no_metadata_log_for_create_table() {
        let build_result = TableMetadataBuilder::new(
            schema(),
            partition_spec(),
            sort_order(),
            TEST_LOCATION.to_string(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap();

        assert_eq!(build_result.metadata.metadata_log.len(), 0);
    }

    const KEY_ID: (&str, &str) = (TableProperties::PROPERTY_ENCRYPTION_KEY_ID, "master-1");
    const KEY_LENGTH: (&str, &str) = (TableProperties::PROPERTY_ENCRYPTION_DATA_KEY_LENGTH, "16");

    fn string_map(entries: &[(&str, &str)]) -> HashMap<String, String> {
        entries
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect()
    }

    fn build_error(builder: TableMetadataBuilder) -> (ErrorKind, String) {
        let err = builder.build().unwrap_err();
        (err.kind(), err.message().to_string())
    }

    #[test]
    fn test_build_rejects_encryption_properties_before_v3() {
        for version in [FormatVersion::V1, FormatVersion::V2] {
            for (properties, names) in [
                (vec![KEY_ID], "encryption.key-id"),
                (vec![KEY_LENGTH], "encryption.data-key-length"),
                (
                    vec![KEY_ID, KEY_LENGTH],
                    "encryption.key-id, encryption.data-key-length",
                ),
            ] {
                let builder = builder_without_changes(version)
                    .set_properties(string_map(&properties))
                    .unwrap();
                assert_eq!(
                    build_error(builder),
                    (
                        ErrorKind::DataInvalid,
                        format!("Invalid properties for {version}: [{names}]")
                    )
                );
            }
        }
    }

    #[test]
    fn test_build_rejects_encryption_keys_before_v3() {
        let key = EncryptedKey::builder()
            .key_id("key-1")
            .encrypted_key_metadata(vec![1, 2, 3, 4])
            .build();

        for version in [FormatVersion::V1, FormatVersion::V2] {
            let builder = builder_without_changes(version).add_encryption_key(key.clone());
            assert_eq!(
                build_error(builder),
                (
                    ErrorKind::DataInvalid,
                    format!("Encryption keys are not supported for {version} tables")
                )
            );
        }
    }

    #[test]
    fn test_build_accepts_encryption_properties_on_v3() {
        let properties = string_map(&[KEY_ID, KEY_LENGTH]);

        let metadata = builder_without_changes(FormatVersion::V3)
            .set_properties(properties.clone())
            .unwrap()
            .build()
            .unwrap()
            .metadata;

        assert_eq!(metadata.properties, properties);
    }

    #[test]
    fn test_pre_v3_encryption_property_blocks_updates_until_removed() {
        let legacy = || {
            let mut builder = builder_without_changes(FormatVersion::V2);
            builder.metadata.properties = string_map(&[KEY_ID]);
            builder
        };

        let other_update = legacy()
            .set_properties(string_map(&[("key", "value")]))
            .unwrap();
        assert_eq!(
            build_error(other_update),
            (
                ErrorKind::DataInvalid,
                "Invalid properties for v2: [encryption.key-id]".to_string()
            )
        );

        let repaired = legacy()
            .remove_properties(&[KEY_ID.0.to_string()])
            .unwrap()
            .build()
            .unwrap();
        assert_eq!(repaired.metadata.properties, HashMap::new());
    }

    #[test]
    fn test_table_properties_view_reflects_metadata_updates() {
        let property = TableProperties::PROPERTY_COMMIT_NUM_RETRIES.to_string();
        let metadata = builder_without_changes(FormatVersion::V2)
            .set_properties(HashMap::from([(property.clone(), "7".to_string())]))
            .unwrap()
            .build()
            .unwrap()
            .metadata;

        assert_eq!(metadata.table_properties().commit_num_retries().unwrap(), 7);

        let metadata = metadata
            .into_builder(None)
            .remove_properties(&[property])
            .unwrap()
            .build()
            .unwrap()
            .metadata;

        assert_eq!(
            metadata.table_properties().commit_num_retries().unwrap(),
            TableProperties::PROPERTY_COMMIT_NUM_RETRIES_DEFAULT
        );
    }

    #[test]
    fn test_no_metadata_log_entry_for_no_previous_location() {
        // Used for first commit after stage-creation of tables
        let metadata = builder_without_changes(FormatVersion::V2)
            .build()
            .unwrap()
            .metadata;
        assert_eq!(metadata.metadata_log.len(), 1);

        let build_result = metadata
            .into_builder(None)
            .set_properties(HashMap::from_iter(vec![(
                "foo".to_string(),
                "bar".to_string(),
            )]))
            .unwrap()
            .build()
            .unwrap();

        assert_eq!(build_result.metadata.metadata_log.len(), 1);
    }

    #[test]
    fn test_from_metadata_generates_metadata_log() {
        let metadata_path = "s3://bucket/test/location/metadata/metadata1.json";
        let builder = TableMetadataBuilder::new(
            schema(),
            partition_spec(),
            sort_order(),
            TEST_LOCATION.to_string(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata
        .into_builder(Some(metadata_path.to_string()));

        let builder = builder
            .add_default_sort_order(SortOrder::unsorted_order())
            .unwrap();

        let build_result = builder.build().unwrap();

        assert_eq!(build_result.metadata.metadata_log.len(), 1);
        assert_eq!(
            build_result.metadata.metadata_log[0].metadata_file,
            metadata_path
        );
    }

    #[test]
    fn test_set_ref() {
        let builder = builder_without_changes(FormatVersion::V2);

        let snapshot = Snapshot::builder()
            .with_snapshot_id(1)
            .with_timestamp_ms(builder.metadata.last_updated_ms + 1)
            .with_sequence_number(0)
            .with_schema_id(0)
            .with_manifest_list("/snap-1.avro")
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::from_iter(vec![
                    (
                        "spark.app.id".to_string(),
                        "local-1662532784305".to_string(),
                    ),
                    ("added-data-files".to_string(), "4".to_string()),
                    ("added-records".to_string(), "4".to_string()),
                    ("added-files-size".to_string(), "6001".to_string()),
                ]),
            })
            .build();

        let builder = builder.add_snapshot(snapshot.clone()).unwrap();

        assert!(
            builder
                .clone()
                .set_ref(MAIN_BRANCH, SnapshotReference {
                    snapshot_id: 10,
                    retention: SnapshotRetention::Branch {
                        min_snapshots_to_keep: Some(10),
                        max_snapshot_age_ms: None,
                        max_ref_age_ms: None,
                    },
                })
                .unwrap_err()
                .to_string()
                .contains("Cannot set 'main' to unknown snapshot: '10'")
        );

        let build_result = builder
            .set_ref(MAIN_BRANCH, SnapshotReference {
                snapshot_id: 1,
                retention: SnapshotRetention::Branch {
                    min_snapshots_to_keep: Some(10),
                    max_snapshot_age_ms: None,
                    max_ref_age_ms: None,
                },
            })
            .unwrap()
            .build()
            .unwrap();
        assert_eq!(build_result.metadata.snapshots.len(), 1);
        assert_eq!(
            build_result.metadata.snapshot_by_id(1),
            Some(&Arc::new(snapshot.clone()))
        );
        assert_eq!(build_result.metadata.snapshot_log, vec![SnapshotLog {
            snapshot_id: 1,
            timestamp_ms: snapshot.timestamp_ms()
        }])
    }

    #[test]
    fn test_snapshot_log_skips_intermediates() {
        let builder = builder_without_changes(FormatVersion::V2);

        let snapshot_1 = Snapshot::builder()
            .with_snapshot_id(1)
            .with_timestamp_ms(builder.metadata.last_updated_ms + 1)
            .with_sequence_number(0)
            .with_schema_id(0)
            .with_manifest_list("/snap-1.avro")
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::from_iter(vec![
                    (
                        "spark.app.id".to_string(),
                        "local-1662532784305".to_string(),
                    ),
                    ("added-data-files".to_string(), "4".to_string()),
                    ("added-records".to_string(), "4".to_string()),
                    ("added-files-size".to_string(), "6001".to_string()),
                ]),
            })
            .build();

        let snapshot_2 = Snapshot::builder()
            .with_snapshot_id(2)
            .with_timestamp_ms(builder.metadata.last_updated_ms + 1)
            .with_sequence_number(0)
            .with_schema_id(0)
            .with_manifest_list("/snap-1.avro")
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::from_iter(vec![
                    (
                        "spark.app.id".to_string(),
                        "local-1662532784305".to_string(),
                    ),
                    ("added-data-files".to_string(), "4".to_string()),
                    ("added-records".to_string(), "4".to_string()),
                    ("added-files-size".to_string(), "6001".to_string()),
                ]),
            })
            .build();

        let result = builder
            .add_snapshot(snapshot_1)
            .unwrap()
            .set_ref(MAIN_BRANCH, SnapshotReference {
                snapshot_id: 1,
                retention: SnapshotRetention::Branch {
                    min_snapshots_to_keep: Some(10),
                    max_snapshot_age_ms: None,
                    max_ref_age_ms: None,
                },
            })
            .unwrap()
            .set_branch_snapshot(snapshot_2.clone(), MAIN_BRANCH)
            .unwrap()
            .build()
            .unwrap();

        assert_eq!(result.metadata.snapshot_log, vec![SnapshotLog {
            snapshot_id: 2,
            timestamp_ms: snapshot_2.timestamp_ms()
        }]);
        assert_eq!(result.metadata.current_snapshot().unwrap().snapshot_id(), 2);
    }

    #[test]
    fn test_remove_main_ref_keeps_snapshot_log() {
        let builder = builder_without_changes(FormatVersion::V2);

        let snapshot = Snapshot::builder()
            .with_snapshot_id(1)
            .with_timestamp_ms(builder.metadata.last_updated_ms + 1)
            .with_sequence_number(0)
            .with_schema_id(0)
            .with_manifest_list("/snap-1.avro")
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::from_iter(vec![
                    (
                        "spark.app.id".to_string(),
                        "local-1662532784305".to_string(),
                    ),
                    ("added-data-files".to_string(), "4".to_string()),
                    ("added-records".to_string(), "4".to_string()),
                    ("added-files-size".to_string(), "6001".to_string()),
                ]),
            })
            .build();

        let result = builder
            .add_snapshot(snapshot.clone())
            .unwrap()
            .set_ref(MAIN_BRANCH, SnapshotReference {
                snapshot_id: 1,
                retention: SnapshotRetention::Branch {
                    min_snapshots_to_keep: Some(10),
                    max_snapshot_age_ms: None,
                    max_ref_age_ms: None,
                },
            })
            .unwrap()
            .build()
            .unwrap();

        // Verify snapshot log was created
        assert_eq!(result.metadata.snapshot_log.len(), 1);
        assert_eq!(result.metadata.snapshot_log[0].snapshot_id, 1);
        assert_eq!(result.metadata.current_snapshot_id, Some(1));

        // Remove the main ref
        let result_after_remove = result
            .metadata
            .into_builder(Some(
                "s3://bucket/test/location/metadata/metadata2.json".to_string(),
            ))
            .remove_ref(MAIN_BRANCH)
            .build()
            .unwrap();

        // Verify snapshot log is kept even after removing main ref
        assert_eq!(result_after_remove.metadata.snapshot_log.len(), 1);
        assert_eq!(result_after_remove.metadata.snapshot_log[0].snapshot_id, 1);
        assert_eq!(result_after_remove.metadata.current_snapshot_id, None);
        assert_eq!(result_after_remove.changes.len(), 1);
        assert_eq!(
            result_after_remove.changes[0],
            TableUpdate::RemoveSnapshotRef {
                ref_name: MAIN_BRANCH.to_string()
            }
        );
    }

    #[test]
    fn test_set_branch_snapshot_creates_branch_if_not_exists() {
        let builder = builder_without_changes(FormatVersion::V2);

        let snapshot = Snapshot::builder()
            .with_snapshot_id(2)
            .with_timestamp_ms(builder.metadata.last_updated_ms + 1)
            .with_sequence_number(0)
            .with_schema_id(0)
            .with_manifest_list("/snap-1.avro")
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::new(),
            })
            .build();

        let build_result = builder
            .set_branch_snapshot(snapshot.clone(), "new_branch")
            .unwrap()
            .build()
            .unwrap();

        let reference = SnapshotReference {
            snapshot_id: 2,
            retention: SnapshotRetention::Branch {
                min_snapshots_to_keep: None,
                max_snapshot_age_ms: None,
                max_ref_age_ms: None,
            },
        };

        assert_eq!(build_result.metadata.refs.len(), 1);
        assert_eq!(
            build_result.metadata.refs.get("new_branch"),
            Some(&reference)
        );
        assert_eq!(build_result.changes, vec![
            TableUpdate::AddSnapshot { snapshot },
            TableUpdate::SetSnapshotRef {
                ref_name: "new_branch".to_string(),
                reference
            }
        ]);
    }

    /// Builds metadata with one snapshot per id and the given refs, as committed metadata
    /// without pending changes.
    fn metadata_with_snapshots_and_refs(
        snapshot_ids: &[i64],
        refs: &[(&str, SnapshotReference)],
    ) -> TableMetadata {
        let mut builder = builder_without_changes(FormatVersion::V2);
        let timestamp_ms = builder.metadata.last_updated_ms + 1;
        for (i, snapshot_id) in snapshot_ids.iter().enumerate() {
            let snapshot = Snapshot::builder()
                .with_snapshot_id(*snapshot_id)
                .with_timestamp_ms(timestamp_ms + i as i64)
                .with_sequence_number(i as i64 + 1)
                .with_schema_id(0)
                .with_manifest_list(format!("/snap-{snapshot_id}.avro"))
                .with_summary(Summary {
                    operation: Operation::Append,
                    additional_properties: HashMap::new(),
                })
                .build();
            builder = builder.add_snapshot(snapshot).unwrap();
        }
        for (ref_name, reference) in refs {
            builder = builder.set_ref(ref_name, reference.clone()).unwrap();
        }
        builder.build().unwrap().metadata
    }

    fn branch_ref(snapshot_id: i64) -> SnapshotReference {
        SnapshotReference {
            snapshot_id,
            retention: SnapshotRetention::Branch {
                min_snapshots_to_keep: None,
                max_snapshot_age_ms: None,
                max_ref_age_ms: None,
            },
        }
    }

    fn tag_ref(snapshot_id: i64) -> SnapshotReference {
        SnapshotReference {
            snapshot_id,
            retention: SnapshotRetention::Tag {
                max_ref_age_ms: None,
            },
        }
    }

    #[test]
    fn test_remove_snapshots_records_removal_of_refs_to_removed_snapshots() {
        let metadata = metadata_with_snapshots_and_refs(&[1, 2], &[
            (MAIN_BRANCH, branch_ref(2)),
            ("branch-on-1", branch_ref(1)),
            ("tag-on-1", tag_ref(1)),
            ("branch-on-2", branch_ref(2)),
        ]);

        let result = metadata
            .into_builder(Some(
                "s3://bucket/test/location/metadata/metadata2.json".to_string(),
            ))
            .remove_snapshots(&[1])
            .build()
            .unwrap();

        assert_eq!(result.changes, vec![
            TableUpdate::RemoveSnapshots {
                snapshot_ids: vec![1]
            },
            TableUpdate::RemoveSnapshotRef {
                ref_name: "branch-on-1".to_string()
            },
            TableUpdate::RemoveSnapshotRef {
                ref_name: "tag-on-1".to_string()
            },
        ]);
        assert_eq!(
            result.metadata.refs,
            HashMap::from([
                (MAIN_BRANCH.to_string(), branch_ref(2)),
                ("branch-on-2".to_string(), branch_ref(2)),
            ])
        );
        assert_eq!(result.metadata.current_snapshot_id, Some(2));
    }

    #[test]
    fn test_remove_snapshots_removes_statistics() {
        let statistics_for = |snapshot_id: i64| StatisticsFile {
            snapshot_id,
            statistics_path: format!("s3://a/b/stats-{snapshot_id}.puffin"),
            file_size_in_bytes: 413,
            file_footer_size_in_bytes: 42,
            key_metadata: None,
            blob_metadata: vec![],
        };
        let partition_statistics_for = |snapshot_id: i64| PartitionStatisticsFile {
            snapshot_id,
            statistics_path: format!("s3://a/b/partition-stats-{snapshot_id}.parquet"),
            file_size_in_bytes: 43,
        };
        let metadata =
            metadata_with_snapshots_and_refs(&[1, 2, 3], &[(MAIN_BRANCH, branch_ref(2))])
                .into_builder(None)
                .set_statistics(statistics_for(1))
                .set_statistics(statistics_for(2))
                .set_statistics(statistics_for(3))
                .set_partition_statistics(partition_statistics_for(1))
                .set_partition_statistics(partition_statistics_for(2))
                // no partition statistics for snapshot 3
                .build()
                .unwrap()
                .metadata;

        let result = metadata
            .into_builder(None)
            .remove_snapshots(&[1, 3])
            .build()
            .unwrap();

        assert_eq!(
            result.metadata.statistics,
            HashMap::from([(2, statistics_for(2))])
        );
        assert_eq!(
            result.metadata.partition_statistics,
            HashMap::from([(2, partition_statistics_for(2))])
        );
        assert_eq!(result.changes, vec![
            TableUpdate::RemoveSnapshots {
                snapshot_ids: vec![1, 3]
            },
            TableUpdate::RemoveStatistics { snapshot_id: 1 },
            TableUpdate::RemovePartitionStatistics { snapshot_id: 1 },
            TableUpdate::RemoveStatistics { snapshot_id: 3 },
        ]);
    }

    #[test]
    fn test_remove_snapshots_clears_current_snapshot_when_main_snapshot_removed() {
        let metadata = metadata_with_snapshots_and_refs(&[1, 2], &[
            (MAIN_BRANCH, branch_ref(2)),
            ("branch-on-1", branch_ref(1)),
        ]);

        let result = metadata
            .into_builder(Some(
                "s3://bucket/test/location/metadata/metadata2.json".to_string(),
            ))
            .remove_snapshots(&[2])
            .build()
            .unwrap();

        assert_eq!(result.changes, vec![
            TableUpdate::RemoveSnapshots {
                snapshot_ids: vec![2]
            },
            TableUpdate::RemoveSnapshotRef {
                ref_name: MAIN_BRANCH.to_string()
            },
        ]);
        assert_eq!(result.metadata.current_snapshot_id, None);
        assert_eq!(
            result.metadata.refs,
            HashMap::from([("branch-on-1".to_string(), branch_ref(1))])
        );
        assert!(result.metadata.snapshot_log.is_empty());
    }

    #[test]
    fn test_remove_snapshots_keeps_refs_to_retained_snapshots() {
        let metadata = metadata_with_snapshots_and_refs(&[1, 2, 3], &[
            (MAIN_BRANCH, branch_ref(3)),
            ("branch-on-2", branch_ref(2)),
            ("tag-on-3", tag_ref(3)),
        ]);
        let refs_before = metadata.refs.clone();

        let result = metadata
            .into_builder(Some(
                "s3://bucket/test/location/metadata/metadata2.json".to_string(),
            ))
            .remove_snapshots(&[1])
            .build()
            .unwrap();

        assert_eq!(result.changes, vec![TableUpdate::RemoveSnapshots {
            snapshot_ids: vec![1]
        }]);
        assert_eq!(result.metadata.refs, refs_before);
        assert_eq!(result.metadata.current_snapshot_id, Some(3));
    }

    #[test]
    fn test_cannot_add_duplicate_snapshot_id() {
        let builder = builder_without_changes(FormatVersion::V2);

        let snapshot = Snapshot::builder()
            .with_snapshot_id(2)
            .with_timestamp_ms(builder.metadata.last_updated_ms + 1)
            .with_sequence_number(0)
            .with_schema_id(0)
            .with_manifest_list("/snap-1.avro")
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::from_iter(vec![
                    (
                        "spark.app.id".to_string(),
                        "local-1662532784305".to_string(),
                    ),
                    ("added-data-files".to_string(), "4".to_string()),
                    ("added-records".to_string(), "4".to_string()),
                    ("added-files-size".to_string(), "6001".to_string()),
                ]),
            })
            .build();

        let builder = builder.add_snapshot(snapshot.clone()).unwrap();
        builder.add_snapshot(snapshot).unwrap_err();
    }

    #[test]
    fn test_remove_snapshots_records_existing_ids_once() {
        let fixture = TableTestFixture::new_with_deep_history();
        let metadata = fixture.table.metadata().clone();
        let first_id = metadata.snapshot_log[0].snapshot_id;
        let third_id = metadata.snapshot_log[2].snapshot_id;
        let mut expected_metadata = metadata.clone();
        expected_metadata.snapshots = [
            3055729675574597004,
            3057729675574597004,
            3059729675574597004,
        ]
        .into_iter()
        .map(|id| (id, metadata.snapshot_by_id(id).unwrap().clone()))
        .collect();
        expected_metadata.snapshot_log = metadata.snapshot_log[3..].to_vec();
        let expected = TableMetadataBuildResult {
            metadata: expected_metadata,
            changes: vec![TableUpdate::RemoveSnapshots {
                snapshot_ids: vec![third_id, first_id],
            }],
            expired_metadata_logs: vec![],
        };
        let result = TableMetadataBuilder::new_from_metadata(metadata, None)
            .set_last_updated_ms(expected.metadata.last_updated_ms)
            .remove_snapshots(&[third_id, 0, first_id, third_id, 0, first_id])
            .build()
            .unwrap();

        assert_eq!(result, expected);
    }

    #[test]
    fn test_add_incompatible_current_schema_fails() {
        let builder = builder_without_changes(FormatVersion::V2);

        let added_schema = Schema::builder()
            .with_schema_id(1)
            .with_fields(vec![])
            .build()
            .unwrap();

        let err = builder
            .add_current_schema(added_schema)
            .unwrap()
            .build()
            .unwrap_err();

        assert!(
            err.to_string()
                .contains("Cannot find partition source field")
        );
    }

    #[test]
    fn test_add_partition_spec_for_v1_requires_sequential_ids() {
        let builder = builder_without_changes(FormatVersion::V1);

        let added_spec = UnboundPartitionSpec::builder()
            .with_spec_id(10)
            .add_partition_fields(vec![
                UnboundPartitionField::builder()
                    .source_ids(vec![2])
                    .field_id(1000)
                    .name("y".to_string())
                    .transform(Transform::Identity)
                    .build()
                    .unwrap(),
                UnboundPartitionField::builder()
                    .source_ids(vec![3])
                    .field_id(1002)
                    .name("z".to_string())
                    .transform(Transform::Identity)
                    .build()
                    .unwrap(),
            ])
            .unwrap()
            .build();

        let err = builder.add_partition_spec(added_spec).unwrap_err();
        assert!(err.to_string().contains(
            "Cannot add partition spec with non-sequential field ids to format version 1 table"
        ));
    }

    #[test]
    fn test_add_partition_spec_accepts_void_fields_of_removed_fields() {
        let builder = builder_without_changes(FormatVersion::V1);
        let void_field = |field_id: i32, name: &str| {
            UnboundPartitionField::builder()
                .source_ids(vec![2])
                .field_id(field_id)
                .name(name)
                .transform(Transform::Void)
                .build()
                .unwrap()
        };
        let added_spec = UnboundPartitionSpec {
            spec_id: None,
            fields: vec![void_field(1000, "y"), void_field(1001, "y_null")],
        };

        let metadata = builder
            .add_default_partition_spec(added_spec.clone())
            .unwrap()
            .build()
            .unwrap()
            .metadata;

        let expected = added_spec.with_spec_id(1).bind(schema()).unwrap();
        assert_eq!(metadata.default_partition_spec().as_ref(), &expected);
        assert_eq!(metadata.last_partition_id, 1001);
    }

    #[test]
    fn test_add_partition_spec_accepts_two_time_granularities_of_one_column() {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "ts", Type::Primitive(PrimitiveType::Timestamptz)).into(),
            ])
            .build()
            .unwrap();
        let time_field = |field_id: i32, name: &str, transform: Transform| {
            UnboundPartitionField::builder()
                .source_ids(vec![1])
                .field_id(field_id)
                .name(name)
                .transform(transform)
                .build()
                .unwrap()
        };
        let added_spec = UnboundPartitionSpec {
            spec_id: None,
            fields: vec![
                time_field(1000, "ts_day", Transform::Day),
                time_field(1001, "ts_hour", Transform::Hour),
            ],
        };
        let metadata = TableMetadataBuilder::new(
            schema.clone(),
            PartitionSpec::unpartition_spec(),
            SortOrder::unsorted_order(),
            TEST_LOCATION.to_string(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;

        let metadata = metadata
            .into_builder(None)
            .add_default_partition_spec(added_spec.clone())
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        // Every later commit re-validates the default spec.
        let metadata = metadata
            .into_builder(None)
            .set_properties(HashMap::from([("key".to_string(), "value".to_string())]))
            .unwrap()
            .build()
            .unwrap()
            .metadata;

        let expected = added_spec.with_spec_id(1).bind(schema).unwrap();
        assert_eq!(metadata.default_partition_spec().as_ref(), &expected);
    }

    /// A snapshot without parent, taken at `timestamp_ms`.
    fn snapshot_at(snapshot_id: i64, timestamp_ms: i64) -> Snapshot {
        Snapshot::builder()
            .with_snapshot_id(snapshot_id)
            .with_timestamp_ms(timestamp_ms)
            .with_sequence_number(1)
            .with_schema_id(0)
            .with_manifest_list(format!("/snap-{snapshot_id}.avro"))
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::new(),
            })
            .build()
    }

    #[test]
    fn test_fast_branch_snapshot_does_not_move_last_updated_ms() {
        // A writer whose clock is two hours ahead adds a snapshot to a branch.
        let metadata = metadata_without_changes(FormatVersion::V2);
        let commit_ms = metadata.last_updated_ms + 1_000;
        let metadata = TableMetadataBuilder::new_from_metadata(metadata, None)
            .set_last_updated_ms(commit_ms)
            .set_branch_snapshot(snapshot_at(2, commit_ms + 2 * 60 * 60_000), "b")
            .unwrap()
            .build()
            .unwrap()
            .metadata;

        assert_eq!(metadata.last_updated_ms, commit_ms);
    }

    #[test]
    fn test_snapshot_added_to_main_is_logged_at_its_timestamp() {
        let metadata = metadata_without_changes(FormatVersion::V2);
        let snapshot_ms = metadata.last_updated_ms + 1;
        let commit_ms = snapshot_ms + 1_000;
        let metadata = TableMetadataBuilder::new_from_metadata(metadata, None)
            .set_last_updated_ms(commit_ms)
            .set_branch_snapshot(snapshot_at(1, snapshot_ms), MAIN_BRANCH)
            .unwrap()
            .build()
            .unwrap()
            .metadata;

        assert_eq!(metadata.last_updated_ms, commit_ms);
        assert_eq!(metadata.snapshot_log, vec![SnapshotLog {
            snapshot_id: 1,
            timestamp_ms: snapshot_ms,
        }]);
    }

    #[test]
    fn test_main_set_to_existing_snapshot_is_logged_at_last_updated_ms() {
        let metadata = metadata_with_snapshots_and_refs(&[1, 2], &[(MAIN_BRANCH, branch_ref(2))]);
        let snapshot_2_ms = metadata.snapshot_by_id(2).unwrap().timestamp_ms();
        let commit_ms = metadata.last_updated_ms + 1_000;
        let metadata = TableMetadataBuilder::new_from_metadata(
            metadata,
            Some("s3://bucket/test/location/metadata/metadata2.json".to_string()),
        )
        .set_last_updated_ms(commit_ms)
        .set_ref(MAIN_BRANCH, branch_ref(1))
        .unwrap()
        .build()
        .unwrap()
        .metadata;

        assert_eq!(metadata.last_updated_ms, commit_ms);
        assert_eq!(metadata.snapshot_log, vec![
            SnapshotLog {
                snapshot_id: 2,
                timestamp_ms: snapshot_2_ms,
            },
            SnapshotLog {
                snapshot_id: 1,
                timestamp_ms: commit_ms,
            },
        ]);
    }

    /// On a table whose `main` is at snapshot 1, one commit at `commit_ms` adds snapshot 2 to
    /// `main`, sets `main` back to snapshot 1, then adds snapshot 3 to `main`. Snapshots 2 and 3
    /// are children of 1 taken at `snapshot_ms`.
    fn append_rollback_append(
        previous: TableMetadata,
        commit_ms: i64,
        snapshot_ms: i64,
    ) -> TableMetadata {
        let child_of_1 = |snapshot_id: i64, sequence_number: i64| {
            Snapshot::builder()
                .with_snapshot_id(snapshot_id)
                .with_parent_snapshot_id(Some(1))
                .with_timestamp_ms(snapshot_ms)
                .with_sequence_number(sequence_number)
                .with_schema_id(0)
                .with_manifest_list(format!("/snap-{snapshot_id}.avro"))
                .with_summary(Summary {
                    operation: Operation::Append,
                    additional_properties: HashMap::new(),
                })
                .build()
        };
        TableMetadataBuilder::new_from_metadata(previous, None)
            .set_last_updated_ms(commit_ms)
            .set_branch_snapshot(child_of_1(2, 2), MAIN_BRANCH)
            .unwrap()
            .set_ref(MAIN_BRANCH, branch_ref(1))
            .unwrap()
            .set_branch_snapshot(child_of_1(3, 3), MAIN_BRANCH)
            .unwrap()
            .build()
            .unwrap()
            .metadata
    }

    #[test]
    fn test_append_rollback_append_in_one_build_logs_only_the_final_snapshot() {
        let previous = metadata_with_snapshots_and_refs(&[1], &[(MAIN_BRANCH, branch_ref(1))]);
        let snapshot_1_ms = previous.snapshot_by_id(1).unwrap().timestamp_ms();
        let commit_ms = previous.last_updated_ms + 60_000;
        let snapshot_ms = commit_ms - 30_000;
        let metadata = append_rollback_append(previous, commit_ms, snapshot_ms);

        assert_eq!(metadata.snapshot_log, vec![
            SnapshotLog {
                snapshot_id: 1,
                timestamp_ms: snapshot_1_ms,
            },
            SnapshotLog {
                snapshot_id: 3,
                timestamp_ms: snapshot_ms,
            },
        ]);
        assert_eq!(
            snapshot_id_as_of_time(&Arc::new(metadata), commit_ms).unwrap(),
            3
        );
    }

    #[test]
    fn test_append_rollback_append_with_snapshots_two_minutes_before_commit_builds() {
        // The move back to snapshot 1 gets no log entry, so `add_snapshot` checks snapshot 3
        // against the entry for snapshot 1 from before the commit.
        let previous = metadata_with_snapshots_and_refs(&[1], &[(MAIN_BRANCH, branch_ref(1))]);
        let snapshot_1_ms = previous.snapshot_by_id(1).unwrap().timestamp_ms();
        let commit_ms = previous.last_updated_ms + 10 * 60_000;
        let snapshot_ms = commit_ms - 2 * 60_000;
        let metadata = append_rollback_append(previous, commit_ms, snapshot_ms);

        assert_eq!(metadata.snapshot_log, vec![
            SnapshotLog {
                snapshot_id: 1,
                timestamp_ms: snapshot_1_ms,
            },
            SnapshotLog {
                snapshot_id: 3,
                timestamp_ms: snapshot_ms,
            },
        ]);
    }

    #[test]
    fn test_two_rollbacks_in_one_build_log_only_the_last() {
        let previous =
            metadata_with_snapshots_and_refs(&[1, 2, 3], &[(MAIN_BRANCH, branch_ref(3))]);
        let snapshot_3_ms = previous.snapshot_by_id(3).unwrap().timestamp_ms();
        let commit_ms = previous.last_updated_ms + 1_000;
        let metadata = TableMetadataBuilder::new_from_metadata(previous, None)
            .set_last_updated_ms(commit_ms)
            .set_ref(MAIN_BRANCH, branch_ref(1))
            .unwrap()
            .set_ref(MAIN_BRANCH, branch_ref(2))
            .unwrap()
            .build()
            .unwrap()
            .metadata;

        assert_eq!(metadata.snapshot_log, vec![
            SnapshotLog {
                snapshot_id: 3,
                timestamp_ms: snapshot_3_ms,
            },
            SnapshotLog {
                snapshot_id: 2,
                timestamp_ms: commit_ms,
            },
        ]);
        assert_eq!(
            snapshot_id_as_of_time(&Arc::new(metadata), commit_ms).unwrap(),
            2
        );
    }

    /// Builds `metadata` with `last-updated-ms` at `previous_ms`, then returns a builder that
    /// changes a property of the result at `commit_ms`.
    fn property_change_after(
        metadata: TableMetadata,
        previous_ms: i64,
        commit_ms: i64,
    ) -> TableMetadataBuilder {
        let previous = TableMetadataBuilder::new_from_metadata(
            metadata,
            Some("s3://bucket/test/location/metadata/metadata1.json".to_string()),
        )
        .set_last_updated_ms(previous_ms)
        .build()
        .unwrap()
        .metadata;
        TableMetadataBuilder::new_from_metadata(
            previous,
            Some("s3://bucket/test/location/metadata/metadata2.json".to_string()),
        )
        .set_last_updated_ms(commit_ms)
        .set_properties(HashMap::from([("k".to_string(), "v".to_string())]))
        .unwrap()
    }

    #[test]
    fn test_last_updated_ms_two_hours_before_previous_metadata_is_refused_in_build() {
        let metadata = metadata_without_changes(FormatVersion::V2);
        let commit_ms = metadata.last_updated_ms + 1_000;
        let previous_ms = commit_ms + 2 * 60 * 60_000;
        let builder = property_change_after(metadata, previous_ms, commit_ms);

        assert_eq!(
            build_error(builder),
            (
                ErrorKind::DataInvalid,
                format!(
                    "Invalid update timestamp {commit_ms}: before last metadata log entry at {previous_ms}"
                )
            )
        );
    }

    #[test]
    fn test_last_updated_ms_30_seconds_before_previous_metadata_builds() {
        // 30 seconds of clock skew is within the one-minute tolerance.
        let metadata = metadata_without_changes(FormatVersion::V2);
        let commit_ms = metadata.last_updated_ms + 1_000;
        let previous_ms = commit_ms + 30_000;
        let metadata = property_change_after(metadata, previous_ms, commit_ms)
            .build()
            .unwrap()
            .metadata;

        assert_eq!(metadata.last_updated_ms, commit_ms);
        assert_eq!(
            metadata.metadata_log.last(),
            Some(&MetadataLog {
                metadata_file: "s3://bucket/test/location/metadata/metadata2.json".to_string(),
                timestamp_ms: previous_ms,
            })
        );
    }

    #[test]
    fn test_snapshot_on_main_two_hours_after_last_updated_ms_is_refused_in_build() {
        // A writer whose clock is two hours ahead adds a snapshot to main.
        let metadata = metadata_without_changes(FormatVersion::V2);
        let commit_ms = metadata.last_updated_ms + 1_000;
        let fast_ms = commit_ms + 2 * 60 * 60_000;
        let builder = TableMetadataBuilder::new_from_metadata(metadata, None)
            .set_last_updated_ms(commit_ms)
            .set_branch_snapshot(snapshot_at(1, fast_ms), MAIN_BRANCH)
            .unwrap();

        assert_eq!(
            build_error(builder),
            (
                ErrorKind::DataInvalid,
                format!(
                    "Invalid update timestamp {commit_ms}: before last snapshot log entry at {fast_ms}"
                )
            )
        );
    }

    #[test]
    fn test_snapshot_older_than_last_updated_ms_is_accepted() {
        // A writer whose clock is two hours behind adds a snapshot.
        let builder = builder_without_changes(FormatVersion::V2);
        let snapshot = snapshot_at(1, builder.metadata.last_updated_ms - 2 * 60 * 60_000);
        let metadata = builder
            .add_snapshot(snapshot.clone())
            .unwrap()
            .build()
            .unwrap()
            .metadata;

        assert_eq!(metadata.snapshot_by_id(1), Some(&Arc::new(snapshot)));
    }

    #[test]
    fn test_expire_metadata_log() {
        let builder = builder_without_changes(FormatVersion::V2);
        let metadata = builder
            .set_properties(HashMap::from_iter(vec![(
                TableProperties::PROPERTY_METADATA_PREVIOUS_VERSIONS_MAX.to_string(),
                "2".to_string(),
            )]))
            .unwrap()
            .build()
            .unwrap();
        assert_eq!(metadata.metadata.metadata_log.len(), 1);
        assert_eq!(metadata.expired_metadata_logs.len(), 0);

        let metadata = metadata
            .metadata
            .into_builder(Some("path2".to_string()))
            .set_properties(HashMap::from_iter(vec![(
                "change_nr".to_string(),
                "1".to_string(),
            )]))
            .unwrap()
            .build()
            .unwrap();

        assert_eq!(metadata.metadata.metadata_log.len(), 2);
        assert_eq!(metadata.expired_metadata_logs.len(), 0);

        let metadata = metadata
            .metadata
            .into_builder(Some("path2".to_string()))
            .set_properties(HashMap::from_iter(vec![(
                "change_nr".to_string(),
                "2".to_string(),
            )]))
            .unwrap()
            .build()
            .unwrap();
        assert_eq!(metadata.metadata.metadata_log.len(), 2);
        assert_eq!(metadata.expired_metadata_logs.len(), 1);
    }

    #[test]
    fn test_v2_sequence_number_cannot_decrease() {
        let builder = builder_without_changes(FormatVersion::V2);

        let snapshot = Snapshot::builder()
            .with_snapshot_id(1)
            .with_timestamp_ms(builder.metadata.last_updated_ms + 1)
            .with_sequence_number(1)
            .with_schema_id(0)
            .with_manifest_list("/snap-1")
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::new(),
            })
            .build();

        let builder = builder
            .add_snapshot(snapshot.clone())
            .unwrap()
            .set_ref(MAIN_BRANCH, SnapshotReference {
                snapshot_id: 1,
                retention: SnapshotRetention::Branch {
                    min_snapshots_to_keep: Some(10),
                    max_snapshot_age_ms: None,
                    max_ref_age_ms: None,
                },
            })
            .unwrap();

        let snapshot = Snapshot::builder()
            .with_snapshot_id(2)
            .with_timestamp_ms(builder.metadata.last_updated_ms + 1)
            .with_sequence_number(0)
            .with_schema_id(0)
            .with_manifest_list("/snap-0")
            .with_parent_snapshot_id(Some(1))
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::new(),
            })
            .build();

        let err = builder
            .set_branch_snapshot(snapshot, MAIN_BRANCH)
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("Cannot add snapshot with sequence number")
        );
    }

    #[test]
    fn test_sequence_number_taken_by_another_branch_is_retryable() {
        let builder = builder_without_changes(FormatVersion::V2);
        let timestamp_ms = builder.metadata.last_updated_ms + 1;
        let snapshot = |id: i64, parent: Option<i64>, sequence_number: i64| {
            Snapshot::builder()
                .with_snapshot_id(id)
                .with_timestamp_ms(timestamp_ms)
                .with_sequence_number(sequence_number)
                .with_schema_id(0)
                .with_manifest_list(format!("/snap-{id}"))
                .with_parent_snapshot_id(parent)
                .with_summary(Summary {
                    operation: Operation::Append,
                    additional_properties: HashMap::new(),
                })
                .build()
        };

        // A commit to another branch raises the table's last sequence number to 2.
        let builder = builder
            .set_branch_snapshot(snapshot(1, None, 1), MAIN_BRANCH)
            .unwrap()
            .set_branch_snapshot(snapshot(2, Some(1), 2), "branch")
            .unwrap();

        // A commit to main that was built before it also got sequence number 2.
        let err = builder
            .clone()
            .set_branch_snapshot(snapshot(3, Some(1), 2), MAIN_BRANCH)
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Commit(CommitErrorKind::Conflict));
        assert!(err.retryable());
        assert_eq!(
            err.message(),
            "Cannot add snapshot with sequence number 2 older than last sequence number 2"
        );

        // Rebuilt on the current metadata, it commits.
        let metadata = builder
            .set_branch_snapshot(snapshot(3, Some(1), 3), MAIN_BRANCH)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        assert_eq!(metadata.last_sequence_number(), 3);
        assert_eq!(metadata.current_snapshot_id(), Some(3));
    }

    #[test]
    fn test_default_spec_cannot_be_removed() {
        let builder = builder_without_changes(FormatVersion::V2);

        builder.remove_partition_specs(&[0]).unwrap_err();
    }

    #[test]
    fn test_statistics() {
        let builder = builder_without_changes(FormatVersion::V2);

        let statistics = StatisticsFile {
            snapshot_id: 3055729675574597004,
            statistics_path: "s3://a/b/stats.puffin".to_string(),
            file_size_in_bytes: 413,
            file_footer_size_in_bytes: 42,
            key_metadata: None,
            blob_metadata: vec![BlobMetadata {
                snapshot_id: 3055729675574597004,
                sequence_number: 1,
                fields: vec![1],
                r#type: "ndv".to_string(),
                properties: HashMap::new(),
            }],
        };
        let build_result = builder.set_statistics(statistics.clone()).build().unwrap();

        assert_eq!(
            build_result.metadata.statistics,
            HashMap::from_iter(vec![(3055729675574597004, statistics.clone())])
        );
        assert_eq!(build_result.changes, vec![TableUpdate::SetStatistics {
            statistics: statistics.clone()
        }]);

        // Remove
        let builder = build_result.metadata.into_builder(None);
        let build_result = builder
            .remove_statistics(statistics.snapshot_id)
            .build()
            .unwrap();

        assert_eq!(build_result.metadata.statistics.len(), 0);
        assert_eq!(build_result.changes, vec![TableUpdate::RemoveStatistics {
            snapshot_id: statistics.snapshot_id
        }]);

        // Remove again yields no changes
        let builder = build_result.metadata.into_builder(None);
        let build_result = builder
            .remove_statistics(statistics.snapshot_id)
            .build()
            .unwrap();
        assert_eq!(build_result.metadata.statistics.len(), 0);
        assert_eq!(build_result.changes.len(), 0);
    }

    #[test]
    fn test_add_partition_statistics() {
        let builder = builder_without_changes(FormatVersion::V2);

        let statistics = PartitionStatisticsFile {
            snapshot_id: 3055729675574597004,
            statistics_path: "s3://a/b/partition-stats.parquet".to_string(),
            file_size_in_bytes: 43,
        };

        let build_result = builder
            .set_partition_statistics(statistics.clone())
            .build()
            .unwrap();
        assert_eq!(
            build_result.metadata.partition_statistics,
            HashMap::from_iter(vec![(3055729675574597004, statistics.clone())])
        );
        assert_eq!(build_result.changes, vec![
            TableUpdate::SetPartitionStatistics {
                partition_statistics: statistics.clone()
            }
        ]);

        // Remove
        let builder = build_result.metadata.into_builder(None);
        let build_result = builder
            .remove_partition_statistics(statistics.snapshot_id)
            .build()
            .unwrap();
        assert_eq!(build_result.metadata.partition_statistics.len(), 0);
        assert_eq!(build_result.changes, vec![
            TableUpdate::RemovePartitionStatistics {
                snapshot_id: statistics.snapshot_id
            }
        ]);

        // Remove again yields no changes
        let builder = build_result.metadata.into_builder(None);
        let build_result = builder
            .remove_partition_statistics(statistics.snapshot_id)
            .build()
            .unwrap();
        assert_eq!(build_result.metadata.partition_statistics.len(), 0);
        assert_eq!(build_result.changes.len(), 0);
    }

    #[test]
    fn last_update_increased_for_property_only_update() {
        let builder = builder_without_changes(FormatVersion::V2);

        let metadata = builder.build().unwrap().metadata;
        let last_updated_ms = metadata.last_updated_ms;
        sleep(std::time::Duration::from_millis(2));

        let build_result = metadata
            .into_builder(Some(
                "s3://bucket/test/location/metadata/metadata1.json".to_string(),
            ))
            .set_properties(HashMap::from_iter(vec![(
                "foo".to_string(),
                "bar".to_string(),
            )]))
            .unwrap()
            .build()
            .unwrap();

        assert!(
            build_result.metadata.last_updated_ms > last_updated_ms,
            "{} > {}",
            build_result.metadata.last_updated_ms,
            last_updated_ms
        );
    }

    #[test]
    fn test_construct_default_main_branch() {
        // Load the table without ref
        let file = File::open(format!(
            "{}/testdata/table_metadata/{}",
            env!("CARGO_MANIFEST_DIR"),
            "TableMetadataV2Valid.json"
        ))
        .unwrap();
        let reader = BufReader::new(file);
        let resp = serde_json::from_reader::<_, TableMetadata>(reader).unwrap();

        let table = Table::builder()
            .metadata(resp)
            .metadata_location("s3://bucket/test/location/metadata/v1.json")
            .identifier(TableIdent::from_strs(["ns1", "test1"]).unwrap())
            .file_io(FileIO::new_with_memory())
            .runtime(test_runtime())
            .build()
            .unwrap();

        assert_eq!(
            table.metadata().refs.get(MAIN_BRANCH).unwrap().snapshot_id,
            table.metadata().current_snapshot_id().unwrap()
        );
    }

    #[test]
    fn test_active_schema_cannot_be_removed() {
        let builder = builder_without_changes(FormatVersion::V2);
        builder.remove_schemas(&[0]).unwrap_err();
    }

    #[test]
    fn test_remove_schemas() {
        let file = File::open(format!(
            "{}/testdata/table_metadata/{}",
            env!("CARGO_MANIFEST_DIR"),
            "TableMetadataV2Valid.json"
        ))
        .unwrap();
        let reader = BufReader::new(file);
        let resp = serde_json::from_reader::<_, TableMetadata>(reader).unwrap();

        let table = Table::builder()
            .metadata(resp)
            .metadata_location("s3://bucket/test/location/metadata/v1.json")
            .identifier(TableIdent::from_strs(["ns1", "test1"]).unwrap())
            .file_io(FileIO::new_with_memory())
            .runtime(test_runtime())
            .build()
            .unwrap();

        assert_eq!(2, table.metadata().schemas.len());

        {
            // can not remove active schema
            let meta_data_builder = table.metadata().clone().into_builder(None);
            meta_data_builder.remove_schemas(&[1]).unwrap_err();
        }

        let mut meta_data_builder = table.metadata().clone().into_builder(None);
        meta_data_builder = meta_data_builder.remove_schemas(&[0]).unwrap();
        let build_result = meta_data_builder.build().unwrap();
        assert_eq!(1, build_result.metadata.schemas.len());
        assert_eq!(1, build_result.metadata.current_schema_id);
        assert_eq!(1, build_result.metadata.current_schema().schema_id());
        assert_eq!(1, build_result.changes.len());

        let remove_schema_ids =
            if let TableUpdate::RemoveSchemas { schema_ids } = &build_result.changes[0] {
                schema_ids
            } else {
                unreachable!("Expected RemoveSchema change")
            };
        assert_eq!(remove_schema_ids, &[0]);
    }

    #[test]
    fn test_schema_evolution_now_correctly_validates_partition_field_name_conflicts() {
        let initial_schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "data", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .unwrap();

        let partition_spec_with_bucket = UnboundPartitionSpec::builder()
            .with_spec_id(0)
            .add_partition_field(
                UnboundPartitionField::builder()
                    .source_ids(vec![1])
                    .name("bucket_data")
                    .transform(Transform::Bucket(16))
                    .build()
                    .unwrap(),
            )
            .unwrap()
            .build();

        let metadata = TableMetadataBuilder::new(
            initial_schema,
            partition_spec_with_bucket,
            SortOrder::unsorted_order(),
            TEST_LOCATION.to_string(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;

        let partition_field_names: Vec<String> = metadata
            .default_partition_spec()
            .fields()
            .iter()
            .map(|f| f.name.clone())
            .collect();
        assert!(partition_field_names.contains(&"bucket_data".to_string()));

        let evolved_schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "data", Type::Primitive(PrimitiveType::String)).into(),
                // Adding a schema field with the same name as an existing partition field
                NestedField::required(2, "bucket_data", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()
            .unwrap();

        let builder = metadata.into_builder(Some(
            "s3://bucket/test/location/metadata/metadata1.json".to_string(),
        ));

        // Try to add the evolved schema - this should now fail immediately with a clear error
        let result = builder.add_current_schema(evolved_schema);

        assert!(result.is_err());
        let error = result.unwrap_err();
        let error_message = error.message();
        assert!(error_message.contains("Cannot set current schema"));
        assert!(error_message.contains("sourced from field id 1"));
    }

    #[test]
    fn test_schema_evolution_should_validate_on_schema_add_not_metadata_build() {
        let initial_schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "data", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .unwrap();

        let partition_spec = UnboundPartitionSpec::builder()
            .with_spec_id(0)
            .add_partition_field(
                UnboundPartitionField::builder()
                    .source_ids(vec![1])
                    .name("partition_col")
                    .transform(Transform::Bucket(16))
                    .build()
                    .unwrap(),
            )
            .unwrap()
            .build();

        let metadata = TableMetadataBuilder::new(
            initial_schema,
            partition_spec,
            SortOrder::unsorted_order(),
            TEST_LOCATION.to_string(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;

        let non_conflicting_schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "data", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::required(2, "new_field", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()
            .unwrap();

        // This should succeed since there's no name conflict
        let result = metadata
            .clone()
            .into_builder(Some("test_location".to_string()))
            .add_current_schema(non_conflicting_schema)
            .unwrap()
            .build();

        assert!(result.is_ok());
    }

    #[test]
    fn test_partition_spec_evolution_validates_schema_field_name_conflicts() {
        let initial_schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "data", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::required(2, "existing_field", Type::Primitive(PrimitiveType::Int))
                    .into(),
            ])
            .build()
            .unwrap();

        let partition_spec = UnboundPartitionSpec::builder()
            .with_spec_id(0)
            .add_partition_field(
                UnboundPartitionField::builder()
                    .source_ids(vec![1])
                    .name("data_bucket")
                    .transform(Transform::Bucket(16))
                    .build()
                    .unwrap(),
            )
            .unwrap()
            .build();

        let metadata = TableMetadataBuilder::new(
            initial_schema,
            partition_spec,
            SortOrder::unsorted_order(),
            TEST_LOCATION.to_string(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;

        let builder = metadata.into_builder(Some(
            "s3://bucket/test/location/metadata/metadata1.json".to_string(),
        ));

        let conflicting_partition_spec = UnboundPartitionSpec::builder()
            .with_spec_id(1)
            .add_partition_field(
                UnboundPartitionField::builder()
                    .source_ids(vec![1])
                    .name("existing_field")
                    .transform(Transform::Bucket(8))
                    .build()
                    .unwrap(),
            )
            .unwrap()
            .build();

        let result = builder.add_partition_spec(conflicting_partition_spec);

        assert!(result.is_err());
        let error = result.unwrap_err();
        let error_message = error.message();
        // The error comes from our multi-version validation
        assert!(error_message.contains(
            "Cannot create partition with name 'existing_field' that conflicts with schema field"
        ));
        assert!(error_message.contains("and is not an identity or void transform"));
    }

    #[test]
    fn test_schema_evolution_validates_against_all_historical_schemas() {
        // Create a table with an initial schema that has a field "existing_field"
        let initial_schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "data", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::required(2, "existing_field", Type::Primitive(PrimitiveType::Int))
                    .into(),
            ])
            .build()
            .unwrap();

        let partition_spec = UnboundPartitionSpec::builder()
            .with_spec_id(0)
            .add_partition_field(
                UnboundPartitionField::builder()
                    .source_ids(vec![1])
                    .name("bucket_data")
                    .transform(Transform::Bucket(16))
                    .build()
                    .unwrap(),
            )
            .unwrap()
            .build();

        let metadata = TableMetadataBuilder::new(
            initial_schema,
            partition_spec,
            SortOrder::unsorted_order(),
            TEST_LOCATION.to_string(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;

        // Add a second schema that removes the existing_field but keeps the data field
        let second_schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "data", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::required(3, "new_field", Type::Primitive(PrimitiveType::String))
                    .into(),
            ])
            .build()
            .unwrap();

        let metadata = metadata
            .into_builder(Some("test_location".to_string()))
            .add_current_schema(second_schema)
            .unwrap()
            .build()
            .unwrap()
            .metadata;

        // Now try to add a third schema that reintroduces "existing_field"
        // This should succeed because "existing_field" exists in a historical schema,
        // even though there's a partition field named "bucket_data"
        let third_schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "data", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::required(3, "new_field", Type::Primitive(PrimitiveType::String))
                    .into(),
                NestedField::required(4, "existing_field", Type::Primitive(PrimitiveType::Int))
                    .into(),
            ])
            .build()
            .unwrap();

        let builder = metadata
            .clone()
            .into_builder(Some("test_location".to_string()));

        // This should succeed because "existing_field" exists in a historical schema
        let result = builder.add_current_schema(third_schema);
        assert!(result.is_ok());

        // However, trying to add a schema field that conflicts with the partition field
        // and doesn't exist in any historical schema should fail
        let conflicting_schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "data", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::required(3, "new_field", Type::Primitive(PrimitiveType::String))
                    .into(),
                NestedField::required(4, "existing_field", Type::Primitive(PrimitiveType::Int))
                    .into(),
                NestedField::required(5, "bucket_data", Type::Primitive(PrimitiveType::String))
                    .into(), // conflicts with partition field
            ])
            .build()
            .unwrap();

        let builder2 = metadata.into_builder(Some("test_location".to_string()));
        let result2 = builder2.add_current_schema(conflicting_schema);

        // This should fail because "bucket_data" takes the name of a partition field whose
        // source column `data` is still in the schema
        assert!(result2.is_err());
        let error = result2.unwrap_err();
        assert!(error.message().contains("Cannot set current schema"));
        assert!(error.message().contains("sourced from field id 1"));
    }

    #[test]
    fn test_schema_evolution_allows_existing_partition_field_if_exists_in_historical_schema() {
        // Create initial schema with a field
        let initial_schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "data", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::required(2, "partition_data", Type::Primitive(PrimitiveType::Int))
                    .into(),
            ])
            .build()
            .unwrap();

        let partition_spec = UnboundPartitionSpec::builder()
            .with_spec_id(0)
            .add_partition_field(
                UnboundPartitionField::builder()
                    .source_ids(vec![2])
                    .name("partition_data")
                    .transform(Transform::Identity)
                    .build()
                    .unwrap(),
            )
            .unwrap()
            .build();

        let metadata = TableMetadataBuilder::new(
            initial_schema,
            partition_spec,
            SortOrder::unsorted_order(),
            TEST_LOCATION.to_string(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;

        // Add a new schema that still contains the partition_data field
        let evolved_schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "data", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::required(2, "partition_data", Type::Primitive(PrimitiveType::Int))
                    .into(),
                NestedField::required(3, "new_field", Type::Primitive(PrimitiveType::String))
                    .into(),
            ])
            .build()
            .unwrap();

        // This should succeed because partition_data exists in historical schemas
        let result = metadata
            .into_builder(Some("test_location".to_string()))
            .add_current_schema(evolved_schema);

        assert!(result.is_ok());
    }

    /// A v2 table of `data: string` partitioned by `bucket(data, 16)` as `bucket_data`.
    fn bucket_partitioned_metadata() -> TableMetadata {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "data", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .unwrap();
        let spec = UnboundPartitionSpec::builder()
            .with_spec_id(0)
            .add_partition_field(
                UnboundPartitionField::builder()
                    .source_ids(vec![1])
                    .name("bucket_data")
                    .transform(Transform::Bucket(16))
                    .build()
                    .unwrap(),
            )
            .unwrap()
            .build();

        TableMetadataBuilder::new(
            schema,
            spec,
            SortOrder::unsorted_order(),
            TEST_LOCATION.to_string(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata
    }

    /// Replaces the default spec with an unpartitioned one. Spec 0 is retained but superseded.
    fn unpartition(metadata: TableMetadata, file: &str) -> TableMetadata {
        let metadata = metadata
            .into_builder(Some(file.to_string()))
            .add_default_partition_spec(UnboundPartitionSpec::builder().build())
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        assert_ne!(metadata.default_partition_spec().spec_id(), 0);
        assert!(metadata.partition_specs.contains_key(&0));
        metadata
    }

    #[test]
    fn test_schema_evolution_allows_a_superseded_partition_field_name_once_its_source_is_dropped() {
        // `data`, the source of spec 0's `bucket_data`, is gone, so spec 0 can only be historical
        // and its names are free. Iceberg Java skips its name check for exactly this case.
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(2, "bucket_data", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()
            .unwrap();

        let metadata = unpartition(
            bucket_partitioned_metadata(),
            "s3://bucket/t/metadata/m1.json",
        )
        .into_builder(Some("s3://bucket/t/metadata/m2.json".to_string()))
        .add_current_schema(schema.clone())
        .unwrap()
        .build()
        .unwrap()
        .metadata;

        assert_eq!(metadata.current_schema().as_struct(), schema.as_struct());
        assert!(metadata.current_schema().field_by_name("data").is_none());
        // Spec 0 is kept so the snapshots written under it stay interpretable.
        assert_eq!(
            metadata.partition_spec_by_id(0).unwrap().fields()[0].name,
            "bucket_data"
        );
    }

    #[test]
    fn test_build_keeps_a_default_void_field_whose_source_is_dropped() {
        // Written by Iceberg Java 1.12.0: a v1 table partitioned by identity(cat), then
        // `updateSpec().removeField("cat")`, which leaves a void field on v1, then
        // `updateSchema().deleteColumn("cat")`. Java keeps committing to this table.
        let metadata: TableMetadata = serde_json::from_str(
            &std::fs::read_to_string(
                "testdata/table_metadata/TableMetadataV1VoidFieldDroppedSource.json",
            )
            .unwrap(),
        )
        .unwrap();
        let spec = metadata.default_partition_spec().clone();
        assert_eq!(spec.fields()[0].transform, Transform::Void);
        assert!(
            metadata
                .current_schema()
                .field_by_id(spec.fields()[0].source_id)
                .is_none()
        );

        let rebuilt = metadata
            .into_builder(Some("/ns/t/metadata/00003.metadata.json".to_string()))
            .set_properties(HashMap::from([("a".to_string(), "b".to_string())]))
            .unwrap()
            .build()
            .unwrap()
            .metadata;

        assert_eq!(rebuilt.default_partition_spec(), &spec);
        // Java reports `struct<1000: cat: optional unknown>` for this spec.
        assert_eq!(
            rebuilt.default_partition_type(),
            &StructType::new(vec![
                NestedField::optional(1000, "cat", PrimitiveType::Unknown).into()
            ])
        );
    }

    #[test]
    fn test_schema_evolution_rejects_a_partition_field_name_while_its_source_remains() {
        // `data` is still here, so `bucket_data` would be ambiguous. Iceberg Java rejects this
        // whether or not spec 0 is still the default, because it rebuilds every spec.
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "data", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::required(2, "bucket_data", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()
            .unwrap();

        let error = bucket_partitioned_metadata()
            .into_builder(Some("s3://bucket/t/metadata/m1.json".to_string()))
            .add_current_schema(schema.clone())
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::DataInvalid);
        assert!(
            error.message().contains("sourced from field id 1"),
            "{error}"
        );

        let error = unpartition(
            bucket_partitioned_metadata(),
            "s3://bucket/t/metadata/m1.json",
        )
        .into_builder(Some("s3://bucket/t/metadata/m2.json".to_string()))
        .add_current_schema(schema)
        .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::DataInvalid);
        assert!(
            error.message().contains("sourced from field id 1"),
            "{error}"
        );
    }

    #[test]
    fn test_schema_evolution_partition_name_check_is_order_independent() {
        // Dropping the source column and dropping the partitioning in one set of changes must
        // behave the same either way round.
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(2, "bucket_data", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()
            .unwrap();
        let unpartitioned = UnboundPartitionSpec::builder().build();

        let schema_first = bucket_partitioned_metadata()
            .into_builder(Some("s3://bucket/t/metadata/m1.json".to_string()))
            .add_current_schema(schema.clone())
            .and_then(|b| b.add_default_partition_spec(unpartitioned.clone()))
            .and_then(|b| b.build());
        let spec_first = bucket_partitioned_metadata()
            .into_builder(Some("s3://bucket/t/metadata/m1.json".to_string()))
            .add_default_partition_spec(unpartitioned)
            .and_then(|b| b.add_current_schema(schema))
            .and_then(|b| b.build());

        assert!(schema_first.is_ok(), "{:?}", schema_first.err());
        assert!(spec_first.is_ok(), "{:?}", spec_first.err());
    }

    #[test]
    fn test_set_current_schema_rejects_a_partition_field_name_from_a_spec_added_after_the_schema() {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "data", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .unwrap();
        let conflicting_schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "data", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::required(2, "bucket_data", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()
            .unwrap();
        let spec = UnboundPartitionSpec::builder()
            .add_partition_field(
                UnboundPartitionField::builder()
                    .source_ids(vec![1])
                    .name("bucket_data")
                    .transform(Transform::Bucket(16))
                    .build()
                    .unwrap(),
            )
            .unwrap()
            .build();

        let error = TableMetadataBuilder::new(
            schema,
            UnboundPartitionSpec::builder().build(),
            SortOrder::unsorted_order(),
            TEST_LOCATION.to_string(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .add_schema(conflicting_schema)
        .and_then(|b| b.add_partition_spec(spec))
        .and_then(|b| b.set_current_schema(TableMetadataBuilder::LAST_ADDED))
        .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::DataInvalid);
        assert!(
            error.message().contains("sourced from field id 1"),
            "{error}"
        );
    }

    #[test]
    fn test_schema_with_a_conflicting_partition_field_name_can_be_added_but_not_made_current() {
        let conflicting_schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "data", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::required(2, "bucket_data", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()
            .unwrap();

        let metadata = bucket_partitioned_metadata()
            .into_builder(Some("s3://bucket/t/metadata/m1.json".to_string()))
            .add_schema(conflicting_schema.clone())
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        assert_eq!(metadata.current_schema_id(), 0);
        assert_eq!(
            metadata.schema_by_id(1).unwrap().as_struct(),
            conflicting_schema.as_struct()
        );

        let error = metadata
            .into_builder(Some("s3://bucket/t/metadata/m2.json".to_string()))
            .set_current_schema(1)
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::DataInvalid);
        assert!(
            error.message().contains("sourced from field id 1"),
            "{error}"
        );
    }

    #[test]
    fn test_schema_evolution_prevents_new_field_conflicting_with_partition_field() {
        // Create initial schema WITHOUT the conflicting field
        let initial_schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "data", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .unwrap();

        let partition_spec = UnboundPartitionSpec::builder()
            .with_spec_id(0)
            .add_partition_field(
                UnboundPartitionField::builder()
                    .source_ids(vec![1])
                    .name("bucket_data")
                    .transform(Transform::Bucket(16))
                    .build()
                    .unwrap(),
            )
            .unwrap()
            .build();

        let metadata = TableMetadataBuilder::new(
            initial_schema,
            partition_spec,
            SortOrder::unsorted_order(),
            TEST_LOCATION.to_string(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;

        // Try to add a schema with a field that conflicts with partition field name
        let conflicting_schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "data", Type::Primitive(PrimitiveType::String)).into(),
                // This field name conflicts with the partition field "bucket_data"
                NestedField::required(2, "bucket_data", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()
            .unwrap();

        let builder = metadata.into_builder(Some("test_location".to_string()));
        let result = builder.add_current_schema(conflicting_schema);

        // This should fail because "bucket_data" takes the name of a partition field whose
        // source column `data` is still in the schema
        assert!(result.is_err());
        let error = result.unwrap_err();
        assert!(error.message().contains("Cannot set current schema"));
        assert!(error.message().contains("sourced from field id 1"));
    }

    #[test]
    fn test_partition_spec_evolution_allows_non_conflicting_names() {
        let initial_schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "data", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::required(2, "existing_field", Type::Primitive(PrimitiveType::Int))
                    .into(),
            ])
            .build()
            .unwrap();

        let partition_spec = UnboundPartitionSpec::builder()
            .with_spec_id(0)
            .add_partition_field(
                UnboundPartitionField::builder()
                    .source_ids(vec![1])
                    .name("data_bucket")
                    .transform(Transform::Bucket(16))
                    .build()
                    .unwrap(),
            )
            .unwrap()
            .build();

        let metadata = TableMetadataBuilder::new(
            initial_schema,
            partition_spec,
            SortOrder::unsorted_order(),
            TEST_LOCATION.to_string(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;

        let builder = metadata.into_builder(Some(
            "s3://bucket/test/location/metadata/metadata1.json".to_string(),
        ));

        // Try to add a partition spec with a field name that does NOT conflict with existing schema fields
        let non_conflicting_partition_spec = UnboundPartitionSpec::builder()
            .with_spec_id(1)
            .add_partition_field(
                UnboundPartitionField::builder()
                    .source_ids(vec![2])
                    .name("new_partition_field")
                    .transform(Transform::Bucket(8))
                    .build()
                    .unwrap(),
            )
            .unwrap()
            .build();

        let result = builder.add_partition_spec(non_conflicting_partition_spec);

        assert!(result.is_ok());
    }

    #[test]
    fn test_row_lineage_addition() {
        let new_rows = 30;
        let base = builder_without_changes(FormatVersion::V3)
            .build()
            .unwrap()
            .metadata;
        let add_rows = Snapshot::builder()
            .with_snapshot_id(0)
            .with_timestamp_ms(base.last_updated_ms + 1)
            .with_sequence_number(0)
            .with_schema_id(0)
            .with_manifest_list("foo")
            .with_parent_snapshot_id(None)
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::new(),
            })
            .with_row_range(base.next_row_id(), new_rows)
            .build();

        let first_addition = base
            .into_builder(None)
            .add_snapshot(add_rows.clone())
            .unwrap()
            .build()
            .unwrap()
            .metadata;

        assert_eq!(first_addition.next_row_id(), new_rows);

        let add_more_rows = Snapshot::builder()
            .with_snapshot_id(1)
            .with_timestamp_ms(first_addition.last_updated_ms + 1)
            .with_sequence_number(1)
            .with_schema_id(0)
            .with_manifest_list("foo")
            .with_parent_snapshot_id(Some(0))
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::new(),
            })
            .with_row_range(first_addition.next_row_id(), new_rows)
            .build();

        let second_addition = first_addition
            .into_builder(None)
            .add_snapshot(add_more_rows)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        assert_eq!(second_addition.next_row_id(), new_rows * 2);
    }

    #[test]
    fn test_row_lineage_invalid_snapshot() {
        let new_rows = 30;
        let base = builder_without_changes(FormatVersion::V3)
            .build()
            .unwrap()
            .metadata;

        // add rows to check TableMetadata validation; Snapshot rejects negative next-row-id
        let add_rows = Snapshot::builder()
            .with_snapshot_id(0)
            .with_timestamp_ms(base.last_updated_ms + 1)
            .with_sequence_number(0)
            .with_schema_id(0)
            .with_manifest_list("foo")
            .with_parent_snapshot_id(None)
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::new(),
            })
            .with_row_range(base.next_row_id(), new_rows)
            .build();

        let added = base
            .into_builder(None)
            .add_snapshot(add_rows)
            .unwrap()
            .build()
            .unwrap()
            .metadata;

        let invalid_new_rows = Snapshot::builder()
            .with_snapshot_id(1)
            .with_timestamp_ms(added.last_updated_ms + 1)
            .with_sequence_number(1)
            .with_schema_id(0)
            .with_manifest_list("foo")
            .with_parent_snapshot_id(Some(0))
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::new(),
            })
            // first_row_id is behind table next_row_id
            .with_row_range(added.next_row_id() - 1, 10)
            .build();

        let err = added
            .into_builder(None)
            .add_snapshot(invalid_new_rows)
            .unwrap_err();
        assert!(
            err.to_string().contains(
                "Cannot add a snapshot, first-row-id is behind table next-row-id: 29 < 30"
            )
        );
        assert_eq!(err.kind(), ErrorKind::Commit(CommitErrorKind::Conflict));
        assert!(err.retryable());
    }

    #[test]
    fn test_row_lineage_next_row_id_stays_in_long_range() {
        let mut base = builder_without_changes(FormatVersion::V3)
            .build()
            .unwrap()
            .metadata;
        base.next_row_id = i64::MAX as u64 - 10;
        let add_snapshot = |added_rows| {
            let snapshot = Snapshot::builder()
                .with_snapshot_id(0)
                .with_timestamp_ms(base.last_updated_ms + 1)
                .with_sequence_number(0)
                .with_schema_id(0)
                .with_manifest_list("foo")
                .with_parent_snapshot_id(None)
                .with_summary(Summary {
                    operation: Operation::Append,
                    additional_properties: HashMap::new(),
                })
                .with_row_range(base.next_row_id(), added_rows)
                .build();
            base.clone().into_builder(None).add_snapshot(snapshot)
        };

        let at_max = add_snapshot(10).unwrap().build().unwrap().metadata;
        assert_eq!(at_max.next_row_id(), i64::MAX as u64);

        let err = add_snapshot(11).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert_eq!(
            err.message(),
            "Cannot add snapshot: the new next-row-id would exceed the maximum of the spec's long type"
        );
    }

    #[test]
    fn test_row_lineage_append_branch() {
        // Appends to a branch should still change last-row-id even if not on main, these changes
        // should also affect commits to main

        let branch = "some_branch";

        // Start with V3 metadata to support row lineage
        let base = builder_without_changes(FormatVersion::V3)
            .build()
            .unwrap()
            .metadata;

        // Initial next_row_id should be 0
        assert_eq!(base.next_row_id(), 0);

        // Write to Branch - append 30 rows
        let branch_snapshot_1 = Snapshot::builder()
            .with_snapshot_id(1)
            .with_timestamp_ms(base.last_updated_ms + 1)
            .with_sequence_number(0)
            .with_schema_id(0)
            .with_manifest_list("foo")
            .with_parent_snapshot_id(None)
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::new(),
            })
            .with_row_range(base.next_row_id(), 30)
            .build();

        let table_after_branch_1 = base
            .into_builder(None)
            .set_branch_snapshot(branch_snapshot_1.clone(), branch)
            .unwrap()
            .build()
            .unwrap()
            .metadata;

        // Current snapshot should be null (no main branch snapshot yet)
        assert!(table_after_branch_1.current_snapshot().is_none());

        // Branch snapshot should have first_row_id = 0
        let branch_ref = table_after_branch_1.refs.get(branch).unwrap();
        let branch_snap_1 = table_after_branch_1
            .snapshots
            .get(&branch_ref.snapshot_id)
            .unwrap();
        assert_eq!(branch_snap_1.first_row_id(), Some(0));

        // Next row id should be 30
        assert_eq!(table_after_branch_1.next_row_id(), 30);

        // Write to Main - append 28 rows
        let main_snapshot = Snapshot::builder()
            .with_snapshot_id(2)
            .with_timestamp_ms(table_after_branch_1.last_updated_ms + 1)
            .with_sequence_number(1)
            .with_schema_id(0)
            .with_manifest_list("bar")
            .with_parent_snapshot_id(None)
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::new(),
            })
            .with_row_range(table_after_branch_1.next_row_id(), 28)
            .build();

        let table_after_main = table_after_branch_1
            .into_builder(None)
            .add_snapshot(main_snapshot.clone())
            .unwrap()
            .set_ref(MAIN_BRANCH, SnapshotReference {
                snapshot_id: main_snapshot.snapshot_id(),
                retention: SnapshotRetention::Branch {
                    min_snapshots_to_keep: None,
                    max_snapshot_age_ms: None,
                    max_ref_age_ms: None,
                },
            })
            .unwrap()
            .build()
            .unwrap()
            .metadata;

        // Main snapshot should have first_row_id = 30
        let current_snapshot = table_after_main.current_snapshot().unwrap();
        assert_eq!(current_snapshot.first_row_id(), Some(30));

        // Next row id should be 58 (30 + 28)
        assert_eq!(table_after_main.next_row_id(), 58);

        // Write again to branch - append 21 rows
        let branch_snapshot_2 = Snapshot::builder()
            .with_snapshot_id(3)
            .with_timestamp_ms(table_after_main.last_updated_ms + 1)
            .with_sequence_number(2)
            .with_schema_id(0)
            .with_manifest_list("baz")
            .with_parent_snapshot_id(Some(branch_snapshot_1.snapshot_id()))
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::new(),
            })
            .with_row_range(table_after_main.next_row_id(), 21)
            .build();

        let table_after_branch_2 = table_after_main
            .into_builder(None)
            .set_branch_snapshot(branch_snapshot_2.clone(), branch)
            .unwrap()
            .build()
            .unwrap()
            .metadata;

        // Branch snapshot should have first_row_id = 58 (30 + 28)
        let branch_ref_2 = table_after_branch_2.refs.get(branch).unwrap();
        let branch_snap_2 = table_after_branch_2
            .snapshots
            .get(&branch_ref_2.snapshot_id)
            .unwrap();
        assert_eq!(branch_snap_2.first_row_id(), Some(58));

        // Next row id should be 79 (30 + 28 + 21)
        assert_eq!(table_after_branch_2.next_row_id(), 79);
    }

    #[test]
    fn test_encryption_keys() {
        let builder = builder_without_changes(FormatVersion::V3);

        // Create test encryption keys
        let encryption_key_1 = EncryptedKey::builder()
            .key_id("key-1")
            .encrypted_key_metadata(vec![1, 2, 3, 4])
            .encrypted_by_id("encryption-service-1")
            .properties(HashMap::from_iter(vec![(
                "algorithm".to_string(),
                "AES-256".to_string(),
            )]))
            .build();

        let encryption_key_2 = EncryptedKey::builder()
            .key_id("key-2")
            .encrypted_key_metadata(vec![5, 6, 7, 8])
            .encrypted_by_id("encryption-service-2")
            .properties(HashMap::new())
            .build();

        // Add first encryption key
        let build_result = builder
            .add_encryption_key(encryption_key_1.clone())
            .build()
            .unwrap();

        assert_eq!(build_result.changes.len(), 1);
        assert_eq!(build_result.metadata.encryption_keys.len(), 1);
        assert_eq!(
            build_result.metadata.encryption_key("key-1"),
            Some(&encryption_key_1)
        );
        assert_eq!(build_result.changes[0], TableUpdate::AddEncryptionKey {
            encryption_key: encryption_key_1.clone()
        });

        // Add second encryption key
        let build_result = build_result
            .metadata
            .into_builder(Some(
                "s3://bucket/test/location/metadata/metadata1.json".to_string(),
            ))
            .add_encryption_key(encryption_key_2.clone())
            .build()
            .unwrap();

        assert_eq!(build_result.changes.len(), 1);
        assert_eq!(build_result.metadata.encryption_keys.len(), 2);
        assert_eq!(
            build_result.metadata.encryption_key("key-1"),
            Some(&encryption_key_1)
        );
        assert_eq!(
            build_result.metadata.encryption_key("key-2"),
            Some(&encryption_key_2)
        );
        assert_eq!(build_result.changes[0], TableUpdate::AddEncryptionKey {
            encryption_key: encryption_key_2.clone()
        });

        // Try to add duplicate key - should not create a change
        let build_result = build_result
            .metadata
            .into_builder(Some(
                "s3://bucket/test/location/metadata/metadata2.json".to_string(),
            ))
            .add_encryption_key(encryption_key_1.clone())
            .build()
            .unwrap();

        assert_eq!(build_result.changes.len(), 0);
        assert_eq!(build_result.metadata.encryption_keys.len(), 2);

        // Remove first encryption key
        let build_result = build_result
            .metadata
            .into_builder(Some(
                "s3://bucket/test/location/metadata/metadata3.json".to_string(),
            ))
            .remove_encryption_key("key-1")
            .build()
            .unwrap();

        assert_eq!(build_result.changes.len(), 1);
        assert_eq!(build_result.metadata.encryption_keys.len(), 1);
        assert_eq!(build_result.metadata.encryption_key("key-1"), None);
        assert_eq!(
            build_result.metadata.encryption_key("key-2"),
            Some(&encryption_key_2)
        );
        assert_eq!(build_result.changes[0], TableUpdate::RemoveEncryptionKey {
            key_id: "key-1".to_string()
        });

        // Try to remove non-existent key - should not create a change
        let build_result = build_result
            .metadata
            .into_builder(Some(
                "s3://bucket/test/location/metadata/metadata4.json".to_string(),
            ))
            .remove_encryption_key("non-existent-key")
            .build()
            .unwrap();

        assert_eq!(build_result.changes.len(), 0);
        assert_eq!(build_result.metadata.encryption_keys.len(), 1);

        // Test encryption_keys_iter()
        let keys = build_result
            .metadata
            .encryption_keys_iter()
            .collect::<Vec<_>>();
        assert_eq!(keys.len(), 1);
        assert_eq!(keys[0], &encryption_key_2);

        // Remove last encryption key
        let build_result = build_result
            .metadata
            .into_builder(Some(
                "s3://bucket/test/location/metadata/metadata5.json".to_string(),
            ))
            .remove_encryption_key("key-2")
            .build()
            .unwrap();

        assert_eq!(build_result.changes.len(), 1);
        assert_eq!(build_result.metadata.encryption_keys.len(), 0);
        assert_eq!(build_result.metadata.encryption_key("key-2"), None);
        assert_eq!(build_result.changes[0], TableUpdate::RemoveEncryptionKey {
            key_id: "key-2".to_string()
        });

        // Verify empty encryption_keys_iter()
        let keys = build_result.metadata.encryption_keys_iter();
        assert_eq!(keys.len(), 0);
    }

    #[test]
    fn test_partition_field_id_reuse_across_specs() {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::required(2, "data", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::required(3, "timestamp", Type::Primitive(PrimitiveType::Timestamp))
                    .into(),
            ])
            .build()
            .unwrap();

        // Create initial table with spec 0: identity(id) -> field_id = 1000
        let initial_spec = UnboundPartitionSpec::builder()
            .add_partition_field(
                UnboundPartitionField::builder()
                    .source_ids(vec![1])
                    .name("id")
                    .transform(Transform::Identity)
                    .build()
                    .unwrap(),
            )
            .unwrap()
            .build();

        let mut metadata = TableMetadataBuilder::new(
            schema,
            initial_spec,
            SortOrder::unsorted_order(),
            "s3://bucket/table".to_string(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;

        // Add spec 1: bucket(data) -> field_id = 1001
        let spec1 = UnboundPartitionSpec::builder()
            .add_partition_field(
                UnboundPartitionField::builder()
                    .source_ids(vec![2])
                    .name("data_bucket")
                    .transform(Transform::Bucket(10))
                    .build()
                    .unwrap(),
            )
            .unwrap()
            .build();
        let builder = metadata.into_builder(Some("s3://bucket/table/metadata/v1.json".to_string()));
        let result = builder.add_partition_spec(spec1).unwrap().build().unwrap();
        metadata = result.metadata;

        // Add spec 2: identity(id) + bucket(data) + year(timestamp)
        // Should reuse field_id 1000 for identity(id) and 1001 for bucket(data)
        let spec2 = UnboundPartitionSpec::builder()
            .add_partition_field(
                UnboundPartitionField::builder()
                    .source_ids(vec![1])
                    .name("id")
                    .transform(Transform::Identity)
                    .build()
                    .unwrap(),
            ) // Should reuse 1000
            .unwrap()
            .add_partition_field(
                UnboundPartitionField::builder()
                    .source_ids(vec![2])
                    .name("data_bucket")
                    .transform(Transform::Bucket(10))
                    .build()
                    .unwrap(),
            ) // Should reuse 1001
            .unwrap()
            .add_partition_field(
                UnboundPartitionField::builder()
                    .source_ids(vec![3])
                    .name("year")
                    .transform(Transform::Year)
                    .build()
                    .unwrap(),
            ) // Should get new 1002
            .unwrap()
            .build();
        let builder = metadata.into_builder(Some("s3://bucket/table/metadata/v2.json".to_string()));
        let result = builder.add_partition_spec(spec2).unwrap().build().unwrap();

        // Verify field ID reuse: spec 2 should reuse IDs from specs 0 and 1, assign new ID for new field
        let spec2 = result.metadata.partition_spec_by_id(2).unwrap();
        let field_ids: Vec<i32> = spec2.fields().iter().map(|f| f.field_id).collect();
        assert_eq!(field_ids, vec![1000, 1001, 1002]); // Reused 1000, 1001; new 1002
    }

    fn unbound_field(source_id: i32, name: &str, transform: Transform) -> UnboundPartitionField {
        UnboundPartitionField::builder()
            .source_ids(vec![source_id])
            .name(name)
            .transform(transform)
            .build()
            .unwrap()
    }

    fn replacement_schema() -> Schema {
        // `z` and `x` already exist in the table, `w` is new, `y` is dropped.
        Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "z", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::required(2, "x", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::required(3, "w", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .unwrap()
    }

    fn partition_replacement_builder(format_version: FormatVersion) -> TableMetadataBuilder {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "x", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::required(2, "y", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .unwrap();
        let spec = UnboundPartitionSpec::builder()
            .add_partition_field(unbound_field(1, "x", Transform::Identity))
            .unwrap()
            .add_partition_field(unbound_field(2, "y", Transform::Identity))
            .unwrap()
            .build();

        TableMetadataBuilder::new(
            schema,
            spec,
            SortOrder::unsorted_order(),
            TEST_LOCATION.to_string(),
            format_version,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata
        .into_builder(Some(
            "s3://bucket/test/location/metadata/metadata1.json".to_string(),
        ))
    }

    fn populated_builder() -> TableMetadataBuilder {
        let builder = builder_without_changes(FormatVersion::V2);
        let snapshot = Snapshot::builder()
            .with_snapshot_id(1)
            .with_timestamp_ms(builder.metadata.last_updated_ms + 1)
            .with_sequence_number(0)
            .with_schema_id(0)
            .with_manifest_list("/snap-1.avro")
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::new(),
            })
            .build();

        builder
            .add_snapshot(snapshot)
            .unwrap()
            .set_ref(MAIN_BRANCH, SnapshotReference {
                snapshot_id: 1,
                retention: SnapshotRetention::branch(None, None, None),
            })
            .unwrap()
            .build()
            .unwrap()
            .metadata
            .into_builder(Some(
                "s3://bucket/test/location/metadata/metadata2.json".to_string(),
            ))
    }

    fn replaced_schema() -> Schema {
        Schema::builder()
            .with_schema_id(1)
            .with_fields(vec![
                NestedField::required(3, "z", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::required(1, "x", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::required(4, "w", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .unwrap()
    }

    #[test]
    fn test_build_replacement_keeps_existing_field_ids_and_assigns_new_ones_above_last_column_id() {
        let metadata = builder_without_changes(FormatVersion::V2)
            .build_replacement(
                replacement_schema(),
                UnboundPartitionSpec::builder().build(),
                SortOrder::unsorted_order(),
                None,
                None,
                HashMap::new(),
            )
            .unwrap()
            .build()
            .unwrap()
            .metadata;

        assert_eq!(metadata.current_schema().as_ref(), &replaced_schema());
        assert_eq!(metadata.last_column_id, 4);
    }

    #[test]
    fn test_build_replacement_does_not_reuse_the_id_of_a_dropped_column() {
        let without_y = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "x", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .unwrap();
        let replacement = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "x", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::required(2, "w", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .unwrap();

        let metadata = partition_replacement_builder(FormatVersion::V2)
            .add_current_schema(without_y)
            .unwrap()
            .build_replacement(
                replacement,
                UnboundPartitionSpec::builder().build(),
                SortOrder::unsorted_order(),
                None,
                None,
                HashMap::new(),
            )
            .unwrap()
            .build()
            .unwrap()
            .metadata;

        let expected = Schema::builder()
            .with_schema_id(2)
            .with_fields(vec![
                NestedField::required(1, "x", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::required(3, "w", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .unwrap();
        assert_eq!(metadata.current_schema().as_ref(), &expected);
        assert_eq!(metadata.last_column_id, 3);
    }

    #[test]
    fn test_build_replacement_resolves_spec_and_sort_order_source_ids_against_the_replacement_schema()
     {
        let spec = UnboundPartitionSpec::builder()
            .add_partition_field(unbound_field(3, "w", Transform::Identity))
            .unwrap()
            .build();
        let sort_field = SortField {
            source_id: 3,
            transform: Transform::Identity,
            direction: SortDirection::Ascending,
            null_order: NullOrder::First,
        };
        let sort_order = SortOrder::builder()
            .with_sort_field(sort_field.clone())
            .build(&replacement_schema())
            .unwrap();

        let metadata = builder_without_changes(FormatVersion::V2)
            .build_replacement(
                replacement_schema(),
                spec,
                sort_order,
                None,
                None,
                HashMap::new(),
            )
            .unwrap()
            .build()
            .unwrap()
            .metadata;

        let expected_spec = PartitionSpec::builder(replaced_schema())
            .with_spec_id(1)
            .add_unbound_field(unbound_field(4, "w", Transform::Identity).with_field_id(1001))
            .unwrap()
            .build()
            .unwrap();
        let expected_sort_order = SortOrder::builder()
            .with_order_id(2)
            .with_sort_field(SortField {
                source_id: 4,
                ..sort_field
            })
            .build(&replaced_schema())
            .unwrap();
        assert_eq!(metadata.default_partition_spec().as_ref(), &expected_spec);
        assert_eq!(metadata.default_sort_order().as_ref(), &expected_sort_order);
    }

    #[test]
    fn test_build_replacement_reassigns_partition_ids_for_v2() {
        let updated_schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "x", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::required(2, "z", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .unwrap();
        let updated_spec = UnboundPartitionSpec::builder()
            .add_partition_field(unbound_field(2, "z_bucket", Transform::Bucket(8)))
            .unwrap()
            .add_partition_field(unbound_field(1, "x", Transform::Identity))
            .unwrap()
            .build();

        let result = partition_replacement_builder(FormatVersion::V2)
            .build_replacement(
                updated_schema,
                updated_spec,
                SortOrder::unsorted_order(),
                None,
                None,
                HashMap::new(),
            )
            .unwrap()
            .build()
            .unwrap();
        let metadata = &result.metadata;

        let expected_spec = PartitionSpec::builder(metadata.current_schema().clone())
            .with_spec_id(1)
            .add_unbound_fields([
                unbound_field(3, "z_bucket", Transform::Bucket(8)).with_field_id(1002),
                unbound_field(1, "x", Transform::Identity).with_field_id(1000),
            ])
            .unwrap()
            .build()
            .unwrap();
        assert_eq!(metadata.default_partition_spec().as_ref(), &expected_spec);
        assert_eq!(metadata.last_partition_id, 1002);
        assert!(result.changes.contains(&TableUpdate::AddSpec {
            spec: expected_spec.into_unbound()
        }));
    }

    #[test]
    fn test_build_replacement_rejects_a_new_partition_field_when_no_partition_id_is_left() {
        let mut builder = partition_replacement_builder(FormatVersion::V2);
        builder.metadata.last_partition_id = i32::MAX;
        let updated_schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "x", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::required(2, "z", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .unwrap();
        let updated_spec = UnboundPartitionSpec::builder()
            .add_partition_field(unbound_field(2, "z_bucket", Transform::Bucket(8)))
            .unwrap()
            .build();

        let err = builder
            .build_replacement(
                updated_schema,
                updated_spec,
                SortOrder::unsorted_order(),
                None,
                None,
                HashMap::new(),
            )
            .unwrap_err();

        assert_eq!(
            (err.kind(), err.message()),
            (
                ErrorKind::DataInvalid,
                "Cannot assign more partition ids. Overflow."
            )
        );
    }

    #[test]
    fn test_build_replacement_keeps_the_table_and_its_snapshots_but_not_its_current_one() {
        let base = populated_builder();
        let previous = base.metadata.clone();

        let metadata = base
            .build_replacement(
                replacement_schema(),
                UnboundPartitionSpec::builder().build(),
                SortOrder::unsorted_order(),
                None,
                None,
                HashMap::new(),
            )
            .unwrap()
            .build()
            .unwrap()
            .metadata;

        assert_eq!(metadata.table_uuid, previous.table_uuid);
        assert_eq!(metadata.location, previous.location);
        assert_eq!(metadata.current_snapshot_id, None);
        assert_eq!(metadata.snapshots, previous.snapshots);
        assert_eq!(metadata.snapshot_log, previous.snapshot_log);
        assert_eq!(metadata.schema_by_id(0), previous.schema_by_id(0));
    }

    #[test]
    fn test_build_replacement_then_adding_a_snapshot_makes_it_current_on_main() {
        let builder = populated_builder()
            .build_replacement(
                replacement_schema(),
                UnboundPartitionSpec::builder().build(),
                SortOrder::unsorted_order(),
                None,
                None,
                HashMap::new(),
            )
            .unwrap();
        let snapshot = Snapshot::builder()
            .with_snapshot_id(2)
            .with_timestamp_ms(builder.metadata.last_updated_ms + 1)
            .with_sequence_number(builder.metadata.next_sequence_number())
            .with_schema_id(builder.metadata.current_schema_id)
            .with_manifest_list("/snap-2.avro")
            .with_summary(Summary {
                operation: Operation::Overwrite,
                additional_properties: HashMap::new(),
            })
            .build();
        let main = SnapshotReference {
            snapshot_id: 2,
            retention: SnapshotRetention::branch(None, None, None),
        };

        let metadata = builder
            .add_snapshot(snapshot.clone())
            .unwrap()
            .set_ref(MAIN_BRANCH, main.clone())
            .unwrap()
            .build()
            .unwrap()
            .metadata;

        assert_eq!(metadata.current_snapshot(), Some(&Arc::new(snapshot)));
        assert_eq!(
            metadata.refs,
            HashMap::from([(MAIN_BRANCH.to_string(), main)])
        );
    }

    #[test]
    fn test_build_replacement_changes_describe_the_replacement() {
        let changes = populated_builder()
            .build_replacement(
                replacement_schema(),
                UnboundPartitionSpec::builder().build(),
                SortOrder::unsorted_order(),
                None,
                None,
                HashMap::new(),
            )
            .unwrap()
            .build()
            .unwrap()
            .changes;

        assert_eq!(changes, vec![
            TableUpdate::RemoveSnapshotRef {
                ref_name: MAIN_BRANCH.to_string()
            },
            TableUpdate::AddSchema {
                schema: replaced_schema()
            },
            TableUpdate::SetCurrentSchema {
                schema_id: TableMetadataBuilder::LAST_ADDED
            },
            TableUpdate::AddSpec {
                spec: UnboundPartitionSpec::builder().with_spec_id(1).build()
            },
            TableUpdate::SetDefaultSpec {
                spec_id: TableMetadataBuilder::LAST_ADDED
            },
            TableUpdate::AddSortOrder {
                sort_order: SortOrder::unsorted_order()
            },
            TableUpdate::SetDefaultSortOrder {
                sort_order_id: TableMetadataBuilder::LAST_ADDED as i64
            },
        ]);
    }

    #[test]
    fn test_build_replacement_moves_the_table_when_given_a_location() {
        let metadata = builder_without_changes(FormatVersion::V2)
            .build_replacement(
                replacement_schema(),
                UnboundPartitionSpec::builder().build(),
                SortOrder::unsorted_order(),
                Some("s3://bucket/somewhere/else".to_string()),
                None,
                HashMap::new(),
            )
            .unwrap()
            .build()
            .unwrap()
            .metadata;

        assert_eq!(metadata.location, "s3://bucket/somewhere/else");
    }

    #[test]
    fn test_build_replacement_applies_format_version_and_properties() {
        let result = builder_without_changes(FormatVersion::V2)
            .set_properties(HashMap::from_iter([(
                "existing".to_string(),
                "value".to_string(),
            )]))
            .unwrap()
            .build_replacement(
                replacement_schema(),
                UnboundPartitionSpec::builder().build(),
                SortOrder::unsorted_order(),
                None,
                Some(FormatVersion::V3),
                HashMap::from_iter([("new".to_string(), "value".to_string())]),
            )
            .unwrap()
            .build()
            .unwrap();

        assert_eq!(result.metadata.format_version, FormatVersion::V3);
        assert_eq!(
            result.metadata.properties,
            HashMap::from_iter([
                ("existing".to_string(), "value".to_string()),
                ("new".to_string(), "value".to_string()),
            ])
        );
        assert!(result.changes.contains(&TableUpdate::UpgradeFormatVersion {
            format_version: FormatVersion::V3
        }));
        assert!(result.changes.contains(&TableUpdate::SetProperties {
            updates: HashMap::from_iter([("new".to_string(), "value".to_string())])
        }));
    }

    #[test]
    fn test_build_replacement_with_everything_unchanged_reuses_the_existing_ids() {
        let base = builder_without_changes(FormatVersion::V2)
            .build()
            .unwrap()
            .metadata;
        let schema = base.current_schema().as_ref().clone();
        let spec = base
            .default_partition_spec()
            .as_ref()
            .clone()
            .into_unbound();
        let sort_order = base.default_sort_order().as_ref().clone();

        let result = base
            .clone()
            .into_builder(Some(
                "s3://bucket/test/location/metadata/metadata2.json".to_string(),
            ))
            .build_replacement(
                schema.clone(),
                spec.clone(),
                sort_order.clone(),
                None,
                Some(FormatVersion::V3),
                HashMap::new(),
            )
            .unwrap()
            .build()
            .unwrap();

        let metadata = &result.metadata;
        assert_eq!(metadata.schemas, base.schemas);
        assert_eq!(metadata.current_schema_id, base.current_schema_id);
        assert_eq!(metadata.last_column_id, base.last_column_id);
        assert_eq!(metadata.partition_specs, base.partition_specs);
        assert_eq!(metadata.default_spec, base.default_spec);
        assert_eq!(metadata.last_partition_id, base.last_partition_id);
        assert_eq!(metadata.sort_orders, base.sort_orders);
        assert_eq!(metadata.default_sort_order_id, base.default_sort_order_id);
        assert_eq!(result.changes, vec![
            TableUpdate::UpgradeFormatVersion {
                format_version: FormatVersion::V3
            },
            TableUpdate::AddSchema { schema },
            TableUpdate::AddSpec { spec },
            TableUpdate::AddSortOrder { sort_order },
        ]);
    }

    #[test]
    fn test_build_replacement_rejects_v1() {
        let err = builder_without_changes(FormatVersion::V1)
            .build_replacement(
                replacement_schema(),
                UnboundPartitionSpec::builder().build(),
                SortOrder::unsorted_order(),
                None,
                None,
                HashMap::new(),
            )
            .unwrap_err();

        assert_eq!(
            (err.kind(), err.message()),
            (
                ErrorKind::FeatureUnsupported,
                "Table replacement is not supported for format version 1"
            )
        );
    }

    #[test]
    fn test_build_replacement_rejects_v1_with_format_upgrade() {
        let err = builder_without_changes(FormatVersion::V1)
            .build_replacement(
                replacement_schema(),
                UnboundPartitionSpec::builder().build(),
                SortOrder::unsorted_order(),
                None,
                Some(FormatVersion::V2),
                HashMap::new(),
            )
            .unwrap_err();

        assert_eq!(
            (err.kind(), err.message()),
            (
                ErrorKind::FeatureUnsupported,
                "Table replacement is not supported for format version 1"
            )
        );
    }

    #[test]
    fn test_build_replacement_rejects_reserved_properties() {
        let err = builder_without_changes(FormatVersion::V2)
            .build_replacement(
                replacement_schema(),
                UnboundPartitionSpec::builder().build(),
                SortOrder::unsorted_order(),
                None,
                None,
                HashMap::from_iter([(
                    TableProperties::PROPERTY_UUID.to_string(),
                    "ignored".to_string(),
                )]),
            )
            .unwrap_err();

        assert_eq!(
            (err.kind(), err.message()),
            (
                ErrorKind::DataInvalid,
                "Table properties should not contain reserved properties, but got: [uuid]"
            )
        );
    }

    #[test]
    fn test_build_replacement_rejects_a_spec_on_a_missing_column() {
        let err = builder_without_changes(FormatVersion::V2)
            .build_replacement(
                replacement_schema(),
                UnboundPartitionSpec::builder()
                    .add_partition_field(unbound_field(99, "nope", Transform::Identity))
                    .unwrap()
                    .build(),
                SortOrder::unsorted_order(),
                None,
                None,
                HashMap::new(),
            )
            .unwrap_err();

        assert_eq!(
            (err.kind(), err.message()),
            (
                ErrorKind::DataInvalid,
                "Cannot find source column with id 99 for partition column nope in schema."
            )
        );
    }

    #[test]
    fn test_build_replacement_rejects_a_format_version_downgrade() {
        let err = builder_without_changes(FormatVersion::V3)
            .build_replacement(
                replacement_schema(),
                UnboundPartitionSpec::builder().build(),
                SortOrder::unsorted_order(),
                None,
                Some(FormatVersion::V2),
                HashMap::new(),
            )
            .unwrap_err();

        assert_eq!(
            (err.kind(), err.message()),
            (
                ErrorKind::DataInvalid,
                "Cannot downgrade FormatVersion from v3 to v2"
            )
        );
    }

    #[test]
    fn test_build_replacement_rejects_a_sort_order_on_a_missing_column() {
        let sort_order = SortOrder::builder()
            .with_sort_field(SortField {
                source_id: 99,
                transform: Transform::Identity,
                direction: SortDirection::Ascending,
                null_order: NullOrder::First,
            })
            .build_unbound()
            .unwrap();

        let err = builder_without_changes(FormatVersion::V2)
            .build_replacement(
                replacement_schema(),
                UnboundPartitionSpec::builder().build(),
                sort_order,
                None,
                None,
                HashMap::new(),
            )
            .unwrap_err();

        assert_eq!(
            (err.kind(), err.message()),
            (
                ErrorKind::DataInvalid,
                "Cannot find source column with id 99 for sort column in schema."
            )
        );
    }

    #[test]
    fn test_build_replacement_rejects_a_column_named_after_a_partition_field() {
        let builder = TableMetadataBuilder::new(
            schema(),
            UnboundPartitionSpec::builder()
                .add_partition_field(unbound_field(1, "x_bucket", Transform::Bucket(8)))
                .unwrap()
                .build(),
            SortOrder::unsorted_order(),
            TEST_LOCATION.to_string(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata
        .into_builder(Some(
            "s3://bucket/test/location/metadata/metadata1.json".to_string(),
        ));
        let replacement = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "x", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::required(2, "x_bucket", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .unwrap();

        let err = builder
            .build_replacement(
                replacement,
                UnboundPartitionSpec::builder().build(),
                SortOrder::unsorted_order(),
                None,
                None,
                HashMap::new(),
            )
            .unwrap_err();

        assert_eq!(
            (err.kind(), err.message()),
            (
                ErrorKind::DataInvalid,
                "Cannot set current schema 1: field 'x_bucket' with id 4 conflicts with a \
                 partition field of that name in spec 0 sourced from field id 1"
            )
        );
    }

    #[test]
    fn test_build_replacement_keeps_refs_other_than_main() {
        let audit = SnapshotReference {
            snapshot_id: 1,
            retention: SnapshotRetention::branch(None, None, None),
        };
        let release = SnapshotReference {
            snapshot_id: 1,
            retention: SnapshotRetention::Tag {
                max_ref_age_ms: None,
            },
        };
        let builder = populated_builder()
            .set_ref("audit", audit.clone())
            .unwrap()
            .set_ref("release", release.clone())
            .unwrap();

        let metadata = builder
            .build_replacement(
                replacement_schema(),
                UnboundPartitionSpec::builder().build(),
                SortOrder::unsorted_order(),
                None,
                None,
                HashMap::new(),
            )
            .unwrap()
            .build()
            .unwrap()
            .metadata;

        assert_eq!(
            metadata.refs,
            HashMap::from_iter([
                ("audit".to_string(), audit),
                ("release".to_string(), release),
            ])
        );
        assert_eq!(metadata.current_snapshot_id, None);
    }

    #[test]
    fn test_build_replacement_keeps_the_id_of_a_column_whose_type_changes() {
        let replacement = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "x", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .unwrap();

        let metadata = builder_without_changes(FormatVersion::V2)
            .build_replacement(
                replacement,
                UnboundPartitionSpec::builder().build(),
                SortOrder::unsorted_order(),
                None,
                None,
                HashMap::new(),
            )
            .unwrap()
            .build()
            .unwrap()
            .metadata;

        let x = metadata.current_schema().field_by_name("x").unwrap();
        assert_eq!(x.id, 1);
        assert_eq!(*x.field_type, Type::Primitive(PrimitiveType::String));
    }

    #[test]
    fn test_build_replacement_keeps_the_existing_compression_codec() {
        let codec = HashMap::from_iter([(
            TableProperties::PROPERTY_PARQUET_COMPRESSION_CODEC.to_string(),
            "gzip".to_string(),
        )]);

        let metadata = builder_without_changes(FormatVersion::V2)
            .set_properties(codec.clone())
            .unwrap()
            .build_replacement(
                replacement_schema(),
                UnboundPartitionSpec::builder().build(),
                SortOrder::unsorted_order(),
                None,
                None,
                HashMap::new(),
            )
            .unwrap()
            .build()
            .unwrap()
            .metadata;

        assert_eq!(metadata.properties, codec);
    }

    #[test]
    fn test_highest_equivalent_field_ids_is_independent_of_field_order() {
        let field = |source_id, field_id, transform| PartitionField {
            source_id,
            field_id,
            name: format!("f{field_id}"),
            transform,
        };
        let fields = [
            field(1, 1000, Transform::Identity),
            field(2, 1003, Transform::Identity),
            field(1, 1006, Transform::Identity),
            field(1, 1005, Transform::Bucket(16)),
            field(2, 1001, Transform::Identity),
            field(1, 1002, Transform::Identity),
            field(1, 1004, Transform::Bucket(16)),
        ];
        let expected = HashMap::from([
            ((vec![1], Transform::Identity), 1006),
            ((vec![2], Transform::Identity), 1003),
            ((vec![1], Transform::Bucket(16)), 1005),
        ]);

        assert_eq!(
            TableMetadataBuilder::highest_equivalent_field_ids(fields.iter()),
            expected
        );
        assert_eq!(
            TableMetadataBuilder::highest_equivalent_field_ids(fields.iter().rev()),
            expected
        );
    }

    #[test]
    fn test_partition_field_id_reuse_picks_the_highest_of_several_candidates() {
        // These specs give identity(x) four different field ids, which a writer that does not
        // reuse ids can leave behind. `partition_specs` is a HashMap, so the id reused for a new
        // spec must not depend on which of them is visited first.
        let metadata: TableMetadata = serde_json::from_value(serde_json::json!({
            "format-version": 2,
            "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
            "location": "s3://bucket/test/location",
            "last-sequence-number": 0,
            "last-updated-ms": 1602638573590i64,
            "last-column-id": 2,
            "current-schema-id": 0,
            "schemas": [{
                "type": "struct",
                "schema-id": 0,
                "fields": [
                    {"id": 1, "name": "x", "required": true, "type": "long"},
                    {"id": 2, "name": "y", "required": true, "type": "long"},
                ],
            }],
            "default-spec-id": 3,
            "last-partition-id": 1006,
            "partition-specs": [
                {"spec-id": 0, "fields": [
                    {"name": "x", "transform": "identity", "source-id": 1, "field-id": 1000},
                ]},
                {"spec-id": 1, "fields": [
                    {"name": "x", "transform": "identity", "source-id": 1, "field-id": 1002},
                ]},
                {"spec-id": 2, "fields": [
                    {"name": "x", "transform": "identity", "source-id": 1, "field-id": 1004},
                ]},
                {"spec-id": 3, "fields": [
                    {"name": "x", "transform": "identity", "source-id": 1, "field-id": 1006},
                ]},
            ],
            "default-sort-order-id": 0,
            "sort-orders": [{"order-id": 0, "fields": []}],
        }))
        .unwrap();

        // Two fields, so this is not compatible with any existing spec and is added as a new
        // one rather than resolving to an existing spec id.
        let new_spec = UnboundPartitionSpec::builder()
            .add_partition_field(
                UnboundPartitionField::builder()
                    .source_ids(vec![1])
                    .name("x")
                    .transform(Transform::Identity)
                    .build()
                    .unwrap(),
            )
            .unwrap()
            .add_partition_field(
                UnboundPartitionField::builder()
                    .source_ids(vec![2])
                    .name("y")
                    .transform(Transform::Identity)
                    .build()
                    .unwrap(),
            )
            .unwrap()
            .build();

        let result = metadata
            .into_builder(Some(
                "s3://bucket/test/location/metadata/v1.json".to_string(),
            ))
            .add_partition_spec(new_spec)
            .unwrap()
            .build()
            .unwrap();

        let spec = result.metadata.partition_spec_by_id(4).unwrap();
        let fields: Vec<(i32, i32)> = spec
            .fields()
            .iter()
            .map(|f| (f.source_id, f.field_id))
            .collect();
        assert_eq!(fields, vec![(1, 1006), (2, 1007)]);
        assert_eq!(result.metadata.last_partition_id, 1007);
    }
}
