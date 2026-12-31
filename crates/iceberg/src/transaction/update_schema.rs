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

use async_trait::async_trait;
use typed_builder::TypedBuilder;

use crate::spec::{
    LIST_FIELD_NAME, ListType, Literal, MAP_KEY_FIELD_NAME, MAP_VALUE_FIELD_NAME, MapType,
    MappedField, NameMapping, NestedField, NestedFieldRef, SCHEMA_NAME_DELIMITER, Schema,
    StructType, TableProperties, Type,
};
use crate::table::Table;
use crate::transaction::action::{ActionCommit, StatelessAction};
use crate::{Error, ErrorKind, Result, TableRequirement, TableUpdate};

// Default ID for a new column. This will be re-assigned to a fresh ID at commit time.
const DEFAULT_FIELD_ID: i32 = 0;

/// Declarative specification for adding a column in an [`UpdateSchemaAction`].
///
/// Use helper constructors such as [`AddColumn::optional`] and [`AddColumn::required`],
/// optionally combined with the builder's `parent` and `doc` setters via
/// [`AddColumn::builder`], then pass the value to [`UpdateSchemaAction::add_column`].
#[derive(Clone, TypedBuilder)]
pub struct AddColumn {
    #[builder(default = None, setter(strip_option, into))]
    parent: Option<String>,
    #[builder(setter(into))]
    name: String,
    #[builder(default = false)]
    required: bool,
    field_type: Type,
    #[builder(default = None, setter(strip_option, into))]
    doc: Option<String>,
    #[builder(default = None, setter(strip_option))]
    initial_default: Option<Literal>,
    #[builder(default = None, setter(strip_option))]
    write_default: Option<Literal>,
}

impl AddColumn {
    /// Create a root-level optional column specification.
    pub fn optional(name: impl ToString, field_type: Type) -> Self {
        Self::builder()
            .name(name.to_string())
            .field_type(field_type)
            .required(false)
            .build()
    }

    /// Create a root-level required column specification.
    pub fn required(name: impl ToString, field_type: Type, initial_default: Literal) -> Self {
        Self::builder()
            .name(name.to_string())
            .field_type(field_type)
            .required(true)
            .initial_default(initial_default.clone())
            .write_default(initial_default)
            .build()
    }

    fn to_nested_field(&self) -> NestedFieldRef {
        let mut field = NestedField::new(
            DEFAULT_FIELD_ID,
            self.name.clone(),
            self.field_type.clone(),
            self.required,
        );

        field.doc = self.doc.clone();
        field.initial_default = self.initial_default.clone();
        field.write_default = self.write_default.clone();
        Arc::new(field)
    }
}

/// Schema evolution API modeled after the Java `SchemaUpdate` implementation.
///
/// This action accumulates schema modifications (column additions and deletions)
/// via builder methods. At commit time, it validates all operations against the
/// current table schema, auto-assigns field IDs from `table.metadata().last_column_id()`,
/// builds a new schema, and emits `AddSchema` + `SetCurrentSchema` updates with a
/// `CurrentSchemaIdMatch` requirement.
///
/// # Example
///
/// ```ignore
/// let tx = Transaction::new(&table);
/// let action = tx.update_schema()
///     .add_column(AddColumn::optional("new_col", Type::Primitive(PrimitiveType::Int)))
///     .add_column(
///         AddColumn::optional("email", Type::Primitive(PrimitiveType::String))
///             .with_parent("person")
///     )
///     .delete_column("old_col");
/// let tx = action.apply(tx).unwrap();
/// let table = tx.commit(&catalog).await.unwrap();
/// ```
#[derive(Clone)]
pub struct UpdateSchemaAction {
    additions: Vec<AddColumn>,
    deletes: Vec<String>,
}

impl UpdateSchemaAction {
    /// Creates a new empty `UpdateSchemaAction`.
    pub(crate) fn new() -> Self {
        Self {
            additions: Vec::new(),
            deletes: Vec::new(),
        }
    }

    // --- Root-level additions ---

    /// Add a column to the table schema.
    ///
    /// To add a root-level column, leave `AddColumn::parent` as `None`.
    /// For nested additions, set a parent path.
    /// If the parent resolves to a map/list, the column is added to map value/list element.
    /// The parent must not be a map key or nested inside one.
    pub fn add_column(mut self, add_column: AddColumn) -> Self {
        self.additions.push(add_column);
        self
    }

    // --- Other builder methods ---

    /// Record a column deletion by name.
    ///
    /// At commit time, the column must exist in the current schema.
    /// List elements, map keys, map values and fields inside map keys cannot be deleted.
    pub fn delete_column(mut self, name: impl ToString) -> Self {
        self.deletes.push(name.to_string());
        self
    }
}

// ---------------------------------------------------------------------------
// ID assignment helpers
// ---------------------------------------------------------------------------

/// Recursively assign fresh field IDs to a `NestedField` and all its nested sub-fields.
///
/// This follows the same recursive pattern as `ReassignFieldIds::reassign_ids_visit_type`
/// from `crate::spec::schema::id_reassigner`, but operates on new fields with placeholder
/// IDs rather than reassigning an existing schema. `ReassignFieldIds` cannot be used
/// directly here because it rejects duplicate old IDs (all new fields share placeholder
/// ID `DEFAULT_FIELD_ID`).
fn assign_fresh_ids(field: &NestedField, next_id: &mut i32) -> NestedFieldRef {
    *next_id += 1;
    let new_id = *next_id;
    let new_type = assign_fresh_ids_to_type(&field.field_type, next_id);

    Arc::new(NestedField {
        id: new_id,
        name: field.name.clone(),
        required: field.required,
        field_type: Box::new(new_type),
        doc: field.doc.clone(),
        initial_default: field.initial_default.clone(),
        write_default: field.write_default.clone(),
    })
}

/// Recursively assign fresh field IDs to all nested fields within a `Type`.
fn assign_fresh_ids_to_type(field_type: &Type, next_id: &mut i32) -> Type {
    match field_type {
        Type::Primitive(_) => field_type.clone(),
        // Variant carries no nested fields, so there is nothing to reassign
        // (matches id_reassigner.rs).
        Type::Variant(v) => Type::Variant(*v),
        Type::Struct(struct_type) => {
            let new_fields: Vec<NestedFieldRef> = struct_type
                .fields()
                .iter()
                .map(|f| assign_fresh_ids(f, next_id))
                .collect();
            Type::Struct(StructType::new(new_fields))
        }
        Type::List(list_type) => {
            let new_element = assign_fresh_ids(&list_type.element_field, next_id);
            Type::List(ListType {
                element_field: new_element,
            })
        }
        Type::Map(map_type) => {
            let new_key = assign_fresh_ids(&map_type.key_field, next_id);
            let new_value = assign_fresh_ids(&map_type.value_field, next_id);
            Type::Map(MapType {
                key_field: new_key,
                value_field: new_value,
            })
        }
    }
}

// ---------------------------------------------------------------------------
// Parent path resolution
// ---------------------------------------------------------------------------

/// Resolve a parent path to the target struct's parent field ID and a reference
/// to its `StructType`.
///
/// If the parent is a map, navigates to the value field. If a list, navigates to
/// the element field. The final target must be a struct type.
fn resolve_parent_target<'a>(
    base_schema: &'a Schema,
    parent: &str,
) -> Result<(i32, &'a StructType)> {
    base_schema
        .field_by_name(parent)
        .ok_or_else(|| {
            Error::new(
                ErrorKind::PreconditionFailed,
                format!("Cannot add column: parent '{parent}' not found"),
            )
        })
        .and_then(|parent_field| match parent_field.field_type.as_ref() {
            Type::Struct(s) => Ok((parent_field.id, s)),
            Type::Map(m) => match m.value_field.field_type.as_ref() {
                Type::Struct(s) => Ok((m.value_field.id, s)),
                _ => Err(Error::new(
                    ErrorKind::PreconditionFailed,
                    format!("Cannot add column: map value of '{parent}' is not a struct"),
                )),
            },
            Type::List(l) => match l.element_field.field_type.as_ref() {
                Type::Struct(s) => Ok((l.element_field.id, s)),
                _ => Err(Error::new(
                    ErrorKind::PreconditionFailed,
                    format!("Cannot add column: list element of '{parent}' is not a struct"),
                )),
            },
            _ => Err(Error::new(
                ErrorKind::PreconditionFailed,
                format!("Cannot add column: parent '{parent}' is not a struct, map, or list"),
            )),
        })
}

/// Insert the ID of `field` and of every field nested under it into `ids`.
fn collect_subtree_ids(field: &NestedField, ids: &mut HashSet<i32>) {
    ids.insert(field.id);
    match field.field_type.as_ref() {
        Type::Primitive(_) | Type::Variant(_) => {}
        Type::Struct(s) => s.fields().iter().for_each(|f| collect_subtree_ids(f, ids)),
        Type::List(l) => collect_subtree_ids(&l.element_field, ids),
        Type::Map(m) => {
            collect_subtree_ids(&m.key_field, ids);
            collect_subtree_ids(&m.value_field, ids);
        }
    }
}

/// Record, by field ID, why fields nested under `field` cannot be deleted, and why `field` and
/// those fields cannot be added to. `in_map_key` is set when `field` is a map key or inside one.
fn collect_change_errors(
    field: &NestedField,
    in_map_key: bool,
    delete_errors: &mut HashMap<i32, &'static str>,
    add_errors: &mut HashMap<i32, &'static str>,
) {
    const ALTER_KEY: &str = "Cannot alter map keys";

    if in_map_key {
        // A map key itself already has its own error, recorded by the map arm below.
        add_errors.entry(field.id).or_insert(ALTER_KEY);
    }
    match field.field_type.as_ref() {
        Type::Primitive(_) | Type::Variant(_) => {}
        Type::Struct(s) => {
            for f in s.fields() {
                if in_map_key {
                    delete_errors.insert(f.id, ALTER_KEY);
                }
                collect_change_errors(f, in_map_key, delete_errors, add_errors);
            }
        }
        Type::List(l) => {
            delete_errors.insert(l.element_field.id, "Cannot delete element type from list");
            collect_change_errors(&l.element_field, in_map_key, delete_errors, add_errors);
        }
        Type::Map(m) => {
            delete_errors.insert(m.key_field.id, "Cannot delete map keys");
            add_errors.insert(m.key_field.id, "Cannot add fields to map keys");
            collect_change_errors(&m.key_field, true, delete_errors, add_errors);

            delete_errors.insert(m.value_field.id, "Cannot delete value type from map");
            collect_change_errors(&m.value_field, in_map_key, delete_errors, add_errors);
        }
    }
}

// ---------------------------------------------------------------------------
// Schema tree rebuild
// ---------------------------------------------------------------------------

/// Rebuild a slice of fields, applying deletions and additions at every level,
/// plus any additions keyed by `parent_id` (`None` represents the table root).
fn rebuild_fields(
    fields: &[NestedFieldRef],
    adds: &HashMap<Option<i32>, Vec<NestedFieldRef>>,
    delete_ids: &HashSet<i32>,
    parent_id: Option<i32>,
) -> Vec<NestedFieldRef> {
    fields
        .iter()
        .filter(|f| !delete_ids.contains(&f.id))
        .map(|f| rebuild_field(f, adds, delete_ids))
        .chain(adds.get(&parent_id).into_iter().flatten().cloned())
        .collect()
}

/// Recursively rebuild a single field. If the field (or any descendant) is a struct
/// that has pending additions, those additions are appended to the struct's fields.
/// Fields whose IDs appear in `delete_ids` are filtered out at every struct level.
fn rebuild_field(
    field: &NestedFieldRef,
    adds: &HashMap<Option<i32>, Vec<NestedFieldRef>>,
    delete_ids: &HashSet<i32>,
) -> NestedFieldRef {
    match field.field_type.as_ref() {
        Type::Primitive(_) | Type::Variant(_) => field.clone(),
        Type::Struct(s) => {
            let new_fields = rebuild_fields(s.fields(), adds, delete_ids, Some(field.id));
            Arc::new(NestedField {
                id: field.id,
                name: field.name.clone(),
                required: field.required,
                field_type: Box::new(Type::Struct(StructType::new(new_fields))),
                doc: field.doc.clone(),
                initial_default: field.initial_default.clone(),
                write_default: field.write_default.clone(),
            })
        }
        Type::List(l) => {
            let new_element = rebuild_field(&l.element_field, adds, delete_ids);
            Arc::new(NestedField {
                id: field.id,
                name: field.name.clone(),
                required: field.required,
                field_type: Box::new(Type::List(ListType {
                    element_field: new_element,
                })),
                doc: field.doc.clone(),
                initial_default: field.initial_default.clone(),
                write_default: field.write_default.clone(),
            })
        }
        Type::Map(m) => {
            let new_key = rebuild_field(&m.key_field, adds, delete_ids);
            let new_value = rebuild_field(&m.value_field, adds, delete_ids);
            Arc::new(NestedField {
                id: field.id,
                name: field.name.clone(),
                required: field.required,
                field_type: Box::new(Type::Map(MapType {
                    key_field: new_key,
                    value_field: new_value,
                })),
                doc: field.doc.clone(),
                initial_default: field.initial_default.clone(),
                write_default: field.write_default.clone(),
            })
        }
    }
}

// ---------------------------------------------------------------------------
// Name mapping update
// ---------------------------------------------------------------------------

/// Add entries for added columns to a name mapping, as Java's `MappingUtil.update` does.
///
/// Each added field gets an entry, with entries for its nested fields, appended under its
/// parent's entry. An existing entry in the same struct loses the added name, so a dropped
/// column no longer claims it. Entries of deleted columns are kept.
fn add_columns_to_name_mapping(
    mapping: &NameMapping,
    adds: &HashMap<Option<i32>, Vec<NestedFieldRef>>,
) -> NameMapping {
    let root_adds = adds.get(&None).map_or(&[][..], Vec::as_slice);
    NameMapping::new(add_columns_to_mapped_fields(
        mapping.fields().iter(),
        root_adds,
        adds,
    ))
}

fn add_columns_to_mapped_fields<'a>(
    fields: impl Iterator<Item = &'a MappedField>,
    added: &[NestedFieldRef],
    adds: &HashMap<Option<i32>, Vec<NestedFieldRef>>,
) -> Vec<MappedField> {
    let added_ids: HashMap<&str, i32> = added
        .iter()
        .map(|add| (add.name.as_str(), add.id))
        .collect();
    fields
        .map(|field| {
            let nested_added = field
                .field_id()
                .and_then(|id| adds.get(&Some(id)))
                .map_or(&[][..], Vec::as_slice);
            let nested = add_columns_to_mapped_fields(
                field.fields().iter().map(Arc::as_ref),
                nested_added,
                adds,
            );
            let names = field
                .names()
                .iter()
                .filter(|name| {
                    added_ids
                        .get(name.as_str())
                        .is_none_or(|id| Some(*id) == field.field_id())
                })
                .cloned()
                .collect();
            MappedField::new(field.field_id(), names, nested)
        })
        .chain(added.iter().map(|add| create_mapped_field(add, &add.name)))
        .collect()
}

/// Create a mapping entry for a field and its nested fields, as Java's `MappingUtil.create`.
fn create_mapped_field(field: &NestedField, name: &str) -> MappedField {
    let nested = match field.field_type.as_ref() {
        Type::Primitive(_) | Type::Variant(_) => vec![],
        Type::Struct(s) => s
            .fields()
            .iter()
            .map(|f| create_mapped_field(f, &f.name))
            .collect(),
        Type::List(l) => vec![create_mapped_field(&l.element_field, LIST_FIELD_NAME)],
        Type::Map(m) => vec![
            create_mapped_field(&m.key_field, MAP_KEY_FIELD_NAME),
            create_mapped_field(&m.value_field, MAP_VALUE_FIELD_NAME),
        ],
    };
    MappedField::new(Some(field.id), vec![name.to_string()], nested)
}

// ---------------------------------------------------------------------------
// StatelessAction implementation
// ---------------------------------------------------------------------------

#[async_trait]
impl StatelessAction for UpdateSchemaAction {
    async fn commit(&self, table: &Table) -> Result<ActionCommit> {
        let base_schema = table.metadata().current_schema();
        let mut last_column_id = table.metadata().last_column_id();

        let mut delete_errors = HashMap::new();
        let mut add_errors = HashMap::new();
        for field in base_schema.as_struct().fields() {
            collect_change_errors(field, false, &mut delete_errors, &mut add_errors);
        }

        // --- 1. Validate deletes ---
        let delete_ids = self
            .deletes
            .iter()
            .map(|name: &String| {
                base_schema
                    .field_by_name(name)
                    .ok_or_else(|| {
                        Error::new(
                            ErrorKind::PreconditionFailed,
                            format!("Cannot delete missing column: {name}"),
                        )
                    })
                    .and_then(|field| {
                        if let Some(error) = delete_errors.get(&field.id) {
                            return Err(Error::new(
                                ErrorKind::PreconditionFailed,
                                format!("{error}: {name}"),
                            ));
                        }
                        match base_schema
                            .identifier_field_ids()
                            .find(|id| *id == field.id)
                        {
                            Some(_) => Err(Error::new(
                                ErrorKind::PreconditionFailed,
                                format!("Cannot delete identifier field: {name}"),
                            )),
                            None => Ok(field.id),
                        }
                    })
            })
            .collect::<Result<HashSet<i32>>>()?;

        let mut deleted_subtree_ids = HashSet::new();
        for id in &delete_ids {
            if let Some(field) = base_schema.field_by_id(*id) {
                collect_subtree_ids(field, &mut deleted_subtree_ids);
            }
        }

        // --- 2. Resolve parents, validate additions, assign IDs, and group by parent ID ---
        // We assign IDs inline (before grouping) to preserve the caller's insertion order,
        // since HashMap iteration order is non-deterministic.
        let mut additions_by_parent: HashMap<Option<i32>, Vec<NestedFieldRef>> = HashMap::new();

        for add in &self.additions {
            let pending_field = add.to_nested_field();

            // Check that name does not contain `SCHEMA_NAME_DELIMITER`.
            if pending_field.name.contains(SCHEMA_NAME_DELIMITER) {
                return Err(Error::new(
                    ErrorKind::PreconditionFailed,
                    format!(
                        "Cannot add column with ambiguous name: {}. Use `AddColumn::with_parent` to add a column to a nested struct.",
                        pending_field.name
                    ),
                ));
            }

            // Required columns without an initial default need allow_incompatible_changes.
            if pending_field.required && pending_field.initial_default.is_none() {
                return Err(Error::new(
                    ErrorKind::PreconditionFailed,
                    format!(
                        "Incompatible change: cannot add required column without an initial default: {}",
                        pending_field.name
                    ),
                ));
            }

            let parent_id = match &add.parent {
                None => {
                    // Root-level: check name conflict against root-level fields.
                    if let Some(existing) = base_schema.field_by_name(&pending_field.name)
                        && !delete_ids.contains(&existing.id)
                    {
                        return Err(Error::new(
                            ErrorKind::PreconditionFailed,
                            format!(
                                "Cannot add column, name already exists: {}",
                                pending_field.name
                            ),
                        ));
                    }
                    None
                }
                Some(parent_path) => {
                    // Nested: resolve parent, check name conflict within parent struct.
                    let (resolved_parent_id, parent_struct) =
                        resolve_parent_target(base_schema, parent_path)?;

                    if let Some(error) = add_errors.get(&resolved_parent_id) {
                        return Err(Error::new(
                            ErrorKind::PreconditionFailed,
                            format!("{error}: {parent_path}"),
                        ));
                    }

                    // Rejecting here also covers a deleted map or list whose value or
                    // element struct is the target; otherwise the addition would be dropped
                    // with the deleted subtree and its assigned ID lost.
                    if deleted_subtree_ids.contains(&resolved_parent_id) {
                        return Err(Error::new(
                            ErrorKind::PreconditionFailed,
                            format!("Cannot add to a column that will be deleted: {parent_path}"),
                        ));
                    }

                    if parent_struct
                        .fields()
                        .iter()
                        .any(|f| f.name == pending_field.name && !delete_ids.contains(&f.id))
                    {
                        return Err(Error::new(
                            ErrorKind::PreconditionFailed,
                            format!(
                                "Cannot add column, name already exists in '{}': {}",
                                parent_path, pending_field.name
                            ),
                        ));
                    }

                    Some(resolved_parent_id)
                }
            };

            // Assign fresh IDs immediately, preserving insertion order.
            let field = assign_fresh_ids(&pending_field, &mut last_column_id);

            additions_by_parent
                .entry(parent_id)
                .or_default()
                .push(field);
        }

        // --- 4. Rebuild the schema tree with additions and deletions ---
        let new_fields = rebuild_fields(
            base_schema.as_struct().fields(),
            &additions_by_parent,
            &delete_ids,
            None,
        );

        // --- 5. Build the new schema ---
        let schema = Schema::builder()
            .with_fields(new_fields)
            .with_identifier_field_ids(base_schema.identifier_field_ids())
            .build()?;

        let mut updates = vec![
            TableUpdate::AddSchema { schema },
            TableUpdate::SetCurrentSchema { schema_id: -1 },
        ];

        // --- 6. Add the new columns to the name mapping, if the table has one ---
        if !additions_by_parent.is_empty()
            && let Some(mapping_json) = table
                .metadata()
                .properties()
                .get(TableProperties::PROPERTY_DEFAULT_NAME_MAPPING)
        {
            // Like Java, a mapping that can't be updated is logged and does not fail the update.
            match mapping_json.parse::<NameMapping>().and_then(|mapping| {
                serde_json::to_string(&add_columns_to_name_mapping(&mapping, &additions_by_parent))
                    .map_err(Error::from)
            }) {
                Ok(updated_json) => updates.push(TableUpdate::SetProperties {
                    updates: HashMap::from([(
                        TableProperties::PROPERTY_DEFAULT_NAME_MAPPING.to_string(),
                        updated_json,
                    )]),
                }),
                Err(error) => {
                    tracing::warn!("Failed to update name mapping {mapping_json}: {error}")
                }
            }
        }

        let requirements = vec![TableRequirement::CurrentSchemaIdMatch {
            current_schema_id: base_schema.schema_id(),
        }];

        Ok(ActionCommit::new(updates, requirements))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::io::BufReader;

    use as_any::Downcast;

    use crate::spec::{
        DEFAULT_SCHEMA_ID, ListType, Literal, MapType, MappedField, NameMapping, NestedField,
        PrimitiveType, Schema, StructType, TableMetadata, TableProperties, Type, VariantType,
    };
    use crate::table::Table;
    use crate::test_utils::commit_with_fresh_state;
    use crate::transaction::Transaction;
    use crate::transaction::action::{ActionEntry, ApplyTransactionAction};
    use crate::transaction::tests::make_v2_table;
    use crate::transaction::update_schema::{AddColumn, DEFAULT_FIELD_ID, UpdateSchemaAction};
    use crate::{ErrorKind, TableIdent, TableRequirement, TableUpdate};

    // The V2 test table has:
    //   last_column_id: 3
    //   current schema (id=1): x(1, req, long), y(2, req, long), z(3, req, long)
    //   identifier_field_ids: [1, 2]

    /// Build a V2 test table that includes nested types:
    ///
    ///   last_column_id: 14
    ///   current schema (id=0):
    ///     x(1, req, long)           -- identifier
    ///     y(2, req, long)           -- identifier
    ///     z(3, req, long)
    ///     person(4, opt, struct)
    ///       name(5, opt, string)
    ///       age(6, req, int)
    ///     tags(7, opt, list<struct>)
    ///       element(8, req, struct)
    ///         key(9, opt, string)
    ///         value(10, opt, string)
    ///     props(11, opt, map<string, struct>)
    ///       key(12, req, string)
    ///       value(13, req, struct)
    ///         data(14, opt, string)
    fn make_v2_table_with_nested() -> Table {
        let json = r#"{
            "format-version": 2,
            "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c2",
            "location": "s3://bucket/test/location",
            "last-sequence-number": 0,
            "last-updated-ms": 1602638573590,
            "last-column-id": 14,
            "current-schema-id": 0,
            "schemas": [
                {
                    "type": "struct",
                    "schema-id": 0,
                    "identifier-field-ids": [1, 2],
                    "fields": [
                        {"id": 1, "name": "x", "required": true, "type": "long"},
                        {"id": 2, "name": "y", "required": true, "type": "long"},
                        {"id": 3, "name": "z", "required": true, "type": "long"},
                        {"id": 4, "name": "person", "required": false, "type": {
                            "type": "struct",
                            "fields": [
                                {"id": 5, "name": "name", "required": false, "type": "string"},
                                {"id": 6, "name": "age", "required": true, "type": "int"}
                            ]
                        }},
                        {"id": 7, "name": "tags", "required": false, "type": {
                            "type": "list",
                            "element-id": 8,
                            "element": {
                                "type": "struct",
                                "fields": [
                                    {"id": 9, "name": "key", "required": false, "type": "string"},
                                    {"id": 10, "name": "value", "required": false, "type": "string"}
                                ]
                            },
                            "element-required": true
                        }},
                        {"id": 11, "name": "props", "required": false, "type": {
                            "type": "map",
                            "key-id": 12,
                            "key": "string",
                            "value-id": 13,
                            "value": {
                                "type": "struct",
                                "fields": [
                                    {"id": 14, "name": "data", "required": false, "type": "string"}
                                ]
                            },
                            "value-required": true
                        }}
                    ]
                }
            ],
            "default-spec-id": 0,
            "partition-specs": [
                {"spec-id": 0, "fields": []}
            ],
            "last-partition-id": 999,
            "default-sort-order-id": 0,
            "sort-orders": [
                {"order-id": 0, "fields": []}
            ],
            "properties": {},
            "current-snapshot-id": -1,
            "snapshots": []
        }"#;

        let reader = BufReader::new(json.as_bytes());
        let metadata = serde_json::from_reader::<_, TableMetadata>(reader).unwrap();

        Table::builder()
            .metadata(metadata)
            .metadata_location("s3://bucket/test/location/metadata/v1.json".to_string())
            .identifier(TableIdent::from_strs(["ns1", "test1"]).unwrap())
            .file_io(crate::io::FileIO::new_with_memory())
            .runtime(crate::test_utils::test_runtime())
            .build()
            .unwrap()
    }

    /// Build the V2 test table plus a struct inside a struct, which
    /// `make_v2_table_with_nested` doesn't have:
    ///
    ///   outer(4, opt, struct)
    ///     inner(5, opt, struct)
    ///       leaf(6, opt, string)
    fn make_v2_table_with_struct_in_struct() -> Table {
        let table = make_v2_table();
        let outer = NestedField::optional(
            4,
            "outer",
            Type::Struct(StructType::new(vec![
                NestedField::optional(
                    5,
                    "inner",
                    Type::Struct(StructType::new(vec![
                        NestedField::optional(6, "leaf", Type::Primitive(PrimitiveType::String))
                            .into(),
                    ])),
                )
                .into(),
            ])),
        );
        let schema = table
            .metadata()
            .current_schema()
            .as_ref()
            .clone()
            .into_builder()
            .with_fields([outer.into()])
            .build()
            .unwrap();
        let metadata = table
            .metadata()
            .clone()
            .into_builder(None)
            .add_current_schema(schema)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        table.into_builder().metadata(metadata).build().unwrap()
    }

    /// Build the V2 test table plus maps with struct keys:
    ///
    ///   m(4, opt, map<struct, struct>)
    ///     key(5, req, struct)
    ///       x(6, opt, string)
    ///       inner(7, opt, struct)
    ///         leaf(8, opt, string)
    ///       km(9, opt, map<string, struct>)
    ///         key(10, req, string)
    ///         value(11, req, struct)
    ///           f(12, opt, string)
    ///       kl(24, opt, list<struct>)
    ///         element(25, req, struct)
    ///           g(26, opt, string)
    ///     value(13, req, struct)
    ///       v(14, opt, string)
    ///   wrap(15, opt, struct)
    ///     items(16, opt, list<map>)
    ///       element(17, req, map<struct, map>)
    ///         key(18, req, struct)
    ///           k(19, opt, string)
    ///         value(20, req, map<string, struct>)
    ///           key(21, req, string)
    ///           value(22, req, struct)
    ///             d(23, opt, string)
    fn make_v2_table_with_map_struct_key() -> Table {
        let table = make_v2_table();
        let string = || Type::Primitive(PrimitiveType::String);
        let m = NestedField::optional(
            4,
            "m",
            Type::Map(MapType::new(
                NestedField::map_key_element(
                    5,
                    Type::Struct(StructType::new(vec![
                        NestedField::optional(6, "x", string()).into(),
                        NestedField::optional(
                            7,
                            "inner",
                            Type::Struct(StructType::new(vec![
                                NestedField::optional(8, "leaf", string()).into(),
                            ])),
                        )
                        .into(),
                        NestedField::optional(
                            9,
                            "km",
                            Type::Map(MapType::new(
                                NestedField::map_key_element(10, string()).into(),
                                NestedField::map_value_element(
                                    11,
                                    Type::Struct(StructType::new(vec![
                                        NestedField::optional(12, "f", string()).into(),
                                    ])),
                                    true,
                                )
                                .into(),
                            )),
                        )
                        .into(),
                        NestedField::optional(
                            24,
                            "kl",
                            Type::List(ListType::new(
                                NestedField::list_element(
                                    25,
                                    Type::Struct(StructType::new(vec![
                                        NestedField::optional(26, "g", string()).into(),
                                    ])),
                                    true,
                                )
                                .into(),
                            )),
                        )
                        .into(),
                    ])),
                )
                .into(),
                NestedField::map_value_element(
                    13,
                    Type::Struct(StructType::new(vec![
                        NestedField::optional(14, "v", string()).into(),
                    ])),
                    true,
                )
                .into(),
            )),
        );
        let wrap = wrap_field(NestedField::optional(23, "d", string()));
        let schema = table
            .metadata()
            .current_schema()
            .as_ref()
            .clone()
            .into_builder()
            .with_fields([m.into(), wrap.into()])
            .build()
            .unwrap();
        let metadata = table
            .metadata()
            .clone()
            .into_builder(None)
            .add_current_schema(schema)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        table.into_builder().metadata(metadata).build().unwrap()
    }

    /// The `wrap` column of `make_v2_table_with_map_struct_key`, with `innermost` as the only
    /// field of its innermost map value struct.
    fn wrap_field(innermost: NestedField) -> NestedField {
        let string = || Type::Primitive(PrimitiveType::String);
        let element = Type::Map(MapType::new(
            NestedField::map_key_element(
                18,
                Type::Struct(StructType::new(vec![
                    NestedField::optional(19, "k", string()).into(),
                ])),
            )
            .into(),
            NestedField::map_value_element(
                20,
                Type::Map(MapType::new(
                    NestedField::map_key_element(21, string()).into(),
                    NestedField::map_value_element(
                        22,
                        Type::Struct(StructType::new(vec![innermost.into()])),
                        true,
                    )
                    .into(),
                )),
                true,
            )
            .into(),
        ));
        NestedField::optional(
            15,
            "wrap",
            Type::Struct(StructType::new(vec![
                NestedField::optional(
                    16,
                    "items",
                    Type::List(ListType::new(
                        NestedField::list_element(17, element, true).into(),
                    )),
                )
                .into(),
            ])),
        )
    }

    fn schema_without_column(table: &Table, name: &str) -> Schema {
        let base = table.metadata().current_schema();
        Schema::builder()
            .with_fields(
                base.as_struct()
                    .fields()
                    .iter()
                    .filter(|f| f.name != name)
                    .cloned(),
            )
            .with_identifier_field_ids(base.identifier_field_ids())
            .build()
            .unwrap()
    }

    async fn assert_precondition_failed(
        action: UpdateSchemaAction,
        table: &Table,
        expected_message: &str,
    ) {
        let err = match commit_with_fresh_state(action, table).await {
            Err(e) => e,
            Ok(_) => panic!("commit succeeded, expected error: {expected_message}"),
        };
        assert_eq!(
            (err.kind(), err.message()),
            (ErrorKind::PreconditionFailed, expected_message)
        );
    }

    // -----------------------------------------------------------------------
    // Existing root-level tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_assign_fresh_ids_variant() {
        // Variant carries no sub-fields, so fresh-id assignment only renames the field
        // itself and leaves the type untouched.
        let mut next_id = 10;
        let field = NestedField::optional(1, "data", Type::Variant(VariantType));
        let assigned = super::assign_fresh_ids(&field, &mut next_id);

        assert_eq!(assigned.id, 11);
        assert_eq!(*assigned.field_type, Type::Variant(VariantType));
        assert_eq!(next_id, 11);
    }

    #[tokio::test]
    async fn test_add_column() {
        let table = make_v2_table();
        let tx = Transaction::new(&table);

        let action = tx.update_schema().add_column(AddColumn::optional(
            "new_col",
            Type::Primitive(PrimitiveType::Int),
        ));

        let mut action_commit = commit_with_fresh_state(action, &table).await.unwrap();
        let updates = action_commit.take_updates();
        let requirements = action_commit.take_requirements();

        assert_eq!(updates.len(), 2);

        // Extract the new schema from the AddSchema update.
        let new_schema = match &updates[0] {
            TableUpdate::AddSchema { schema } => schema,
            other => panic!("expected AddSchema, got {other:?}"),
        };

        let expected_schema = table
            .metadata()
            .current_schema()
            .as_ref()
            .clone()
            .into_builder()
            .with_schema_id(DEFAULT_SCHEMA_ID)
            .with_fields([
                NestedField::optional(4, "new_col", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()
            .unwrap();
        assert_eq!(new_schema, &expected_schema);

        assert_eq!(updates[1], TableUpdate::SetCurrentSchema { schema_id: -1 });

        // Verify requirement.
        assert_eq!(requirements.len(), 1);
        assert_eq!(requirements[0], TableRequirement::CurrentSchemaIdMatch {
            current_schema_id: table.metadata().current_schema().schema_id()
        });
    }

    #[tokio::test]
    async fn test_add_column_with_doc() {
        let table = make_v2_table();
        let tx = Transaction::new(&table);

        let action = tx.update_schema().add_column(
            AddColumn::builder()
                .name("documented_col")
                .field_type(Type::Primitive(PrimitiveType::String))
                .doc("A documented column")
                .build(),
        );

        let mut action_commit = commit_with_fresh_state(action, &table).await.unwrap();
        let updates = action_commit.take_updates();

        let new_schema = match &updates[0] {
            TableUpdate::AddSchema { schema } => schema,
            other => panic!("expected AddSchema, got {other:?}"),
        };

        let field = new_schema
            .field_by_name("documented_col")
            .expect("documented_col should exist");
        assert_eq!(field.id, 4);
        assert!(!field.required);
        assert_eq!(field.doc.as_deref(), Some("A documented column"));
    }

    #[tokio::test]
    async fn test_add_required_column_with_initial_default() {
        let table = make_v2_table();
        let tx = Transaction::new(&table);

        let action = tx.update_schema().add_column(AddColumn::required(
            "req_col",
            Type::Primitive(PrimitiveType::Int),
            Literal::int(0),
        ));

        let mut action_commit = commit_with_fresh_state(action, &table).await.unwrap();
        let updates = action_commit.take_updates();

        let new_schema = match &updates[0] {
            TableUpdate::AddSchema { schema } => schema,
            other => panic!("expected AddSchema, got {other:?}"),
        };

        let field = new_schema
            .field_by_name("req_col")
            .expect("req_col should exist");
        assert_eq!(field.id, 4);
        assert!(field.required);
        assert_eq!(field.initial_default, Some(Literal::int(0)));
        assert_eq!(field.write_default, Some(Literal::int(0)));
    }

    #[tokio::test]
    async fn test_add_column_name_conflict_fails() {
        let table = make_v2_table();
        let tx = Transaction::new(&table);

        // "x" already exists in the V2 test schema.
        let action = tx.update_schema().add_column(AddColumn::optional(
            "x",
            Type::Primitive(PrimitiveType::Int),
        ));

        let result = commit_with_fresh_state(action, &table).await;
        let err = match result {
            Err(e) => e,
            Ok(_) => panic!("should reject adding a column with an existing name"),
        };
        assert_eq!(err.kind(), ErrorKind::PreconditionFailed);
        assert!(
            err.message().contains("already exists"),
            "error should mention name conflict, got: {}",
            err.message()
        );
    }

    #[tokio::test]
    async fn test_delete_column() {
        let table = make_v2_table();
        let tx = Transaction::new(&table);

        // z is not an identifier field, so we can delete it.
        let action = tx.update_schema().delete_column("z");

        let mut action_commit = commit_with_fresh_state(action, &table).await.unwrap();
        let updates = action_commit.take_updates();

        let new_schema = match &updates[0] {
            TableUpdate::AddSchema { schema } => schema,
            other => panic!("expected AddSchema, got {other:?}"),
        };

        assert!(
            new_schema.field_by_name("z").is_none(),
            "z should be deleted"
        );
        assert!(new_schema.field_by_name("x").is_some());
        assert!(new_schema.field_by_name("y").is_some());
    }

    #[tokio::test]
    async fn test_delete_missing_column_fails() {
        let table = make_v2_table();
        let tx = Transaction::new(&table);

        let action = tx.update_schema().delete_column("nonexistent");

        let result = commit_with_fresh_state(action, &table).await;
        let err = match result {
            Err(e) => e,
            Ok(_) => panic!("should reject deleting a non-existent column"),
        };
        assert_eq!(err.kind(), ErrorKind::PreconditionFailed);
        assert!(
            err.message().contains("nonexistent"),
            "error should mention the missing column, got: {}",
            err.message()
        );
    }

    #[tokio::test]
    async fn test_add_and_delete_combined() {
        let table = make_v2_table();
        let tx = Transaction::new(&table);

        // Delete z, add a new column.
        let action = tx
            .update_schema()
            .delete_column("z")
            .add_column(AddColumn::optional(
                "w",
                Type::Primitive(PrimitiveType::Boolean),
            ));

        let mut action_commit = commit_with_fresh_state(action, &table).await.unwrap();
        let updates = action_commit.take_updates();

        let new_schema = match &updates[0] {
            TableUpdate::AddSchema { schema } => schema,
            other => panic!("expected AddSchema, got {other:?}"),
        };

        assert!(
            new_schema.field_by_name("z").is_none(),
            "z should be deleted"
        );
        let w = new_schema.field_by_name("w").expect("w should exist");
        assert_eq!(w.id, 4);
        assert!(!w.required);
    }

    #[tokio::test]
    async fn test_delete_and_readd_same_name() {
        let table = make_v2_table();
        let tx = Transaction::new(&table);

        // Delete z, then add a new column named z -- should succeed.
        let action = tx
            .update_schema()
            .delete_column("z")
            .add_column(AddColumn::optional(
                "z",
                Type::Primitive(PrimitiveType::Boolean),
            ));

        let mut action_commit = commit_with_fresh_state(action, &table).await.unwrap();
        let updates = action_commit.take_updates();

        let new_schema = match &updates[0] {
            TableUpdate::AddSchema { schema } => schema,
            other => panic!("expected AddSchema, got {other:?}"),
        };

        let z = new_schema
            .field_by_name("z")
            .expect("z should exist with new type");
        assert_eq!(z.id, 4); // new ID, not the old 3
        assert_eq!(*z.field_type, Type::Primitive(PrimitiveType::Boolean));
    }

    #[test]
    fn test_apply() {
        let table = make_v2_table();
        let tx = Transaction::new(&table);

        let tx = tx
            .update_schema()
            .add_column(AddColumn::optional(
                "new_col",
                Type::Primitive(PrimitiveType::Int),
            ))
            .apply(tx)
            .unwrap();

        assert_eq!(tx.actions.len(), 1);
        (*tx.actions[0])
            .downcast_ref::<ActionEntry<UpdateSchemaAction>>()
            .expect("UpdateSchemaAction was not applied to Transaction!");
    }

    // -----------------------------------------------------------------------
    // Nested add tests
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn test_add_column_to_struct() {
        let table = make_v2_table_with_nested();
        let tx = Transaction::new(&table);

        // Add "email" to the "person" struct.
        let action = tx.update_schema().add_column(
            AddColumn::builder()
                .name("email")
                .field_type(Type::Primitive(PrimitiveType::String))
                .parent("person")
                .build(),
        );

        let mut action_commit = commit_with_fresh_state(action, &table).await.unwrap();
        let updates = action_commit.take_updates();

        let new_schema = match &updates[0] {
            TableUpdate::AddSchema { schema } => schema,
            other => panic!("expected AddSchema, got {other:?}"),
        };

        // "email" should be nested under "person" with ID = last_column_id + 1 = 15.
        let email = new_schema
            .field_by_name("person.email")
            .expect("person.email should exist");
        assert_eq!(email.id, 15);
        assert!(!email.required);
        assert_eq!(*email.field_type, Type::Primitive(PrimitiveType::String));

        // Original nested fields should still be there.
        assert!(new_schema.field_by_name("person.name").is_some());
        assert!(new_schema.field_by_name("person.age").is_some());
    }

    #[tokio::test]
    async fn test_add_column_to_struct_with_doc() {
        let table = make_v2_table_with_nested();
        let tx = Transaction::new(&table);

        let action = tx.update_schema().add_column(
            AddColumn::builder()
                .name("phone")
                .field_type(Type::Primitive(PrimitiveType::String))
                .parent("person")
                .doc("Phone number")
                .build(),
        );

        let mut action_commit = commit_with_fresh_state(action, &table).await.unwrap();
        let updates = action_commit.take_updates();

        let new_schema = match &updates[0] {
            TableUpdate::AddSchema { schema } => schema,
            other => panic!("expected AddSchema, got {other:?}"),
        };

        let phone = new_schema
            .field_by_name("person.phone")
            .expect("person.phone should exist");
        assert_eq!(phone.id, 15);
        assert_eq!(phone.doc.as_deref(), Some("Phone number"));
    }

    #[tokio::test]
    async fn test_add_column_to_list_element_struct() {
        let table = make_v2_table_with_nested();
        let tx = Transaction::new(&table);

        // "tags" is a list<struct{key, value}>. Adding to the list navigates to its
        // element struct automatically.
        let action = tx.update_schema().add_column(
            AddColumn::builder()
                .name("score")
                .field_type(Type::Primitive(PrimitiveType::Double))
                .parent("tags")
                .build(),
        );

        let mut action_commit = commit_with_fresh_state(action, &table).await.unwrap();
        let updates = action_commit.take_updates();

        let new_schema = match &updates[0] {
            TableUpdate::AddSchema { schema } => schema,
            other => panic!("expected AddSchema, got {other:?}"),
        };

        // The list element struct should now contain "score".
        let score = new_schema
            .field_by_name("tags.element.score")
            .expect("tags.element.score should exist");
        assert_eq!(score.id, 15);
        assert!(!score.required);

        // Existing fields preserved.
        assert!(new_schema.field_by_name("tags.element.key").is_some());
        assert!(new_schema.field_by_name("tags.element.value").is_some());
    }

    #[tokio::test]
    async fn test_add_column_to_map_value_struct() {
        let table = make_v2_table_with_nested();
        let tx = Transaction::new(&table);

        // "props" is a map<string, struct{data}>. Adding to the map navigates to its
        // value struct automatically.
        let action = tx.update_schema().add_column(
            AddColumn::builder()
                .name("version")
                .field_type(Type::Primitive(PrimitiveType::Int))
                .parent("props")
                .build(),
        );

        let mut action_commit = commit_with_fresh_state(action, &table).await.unwrap();
        let updates = action_commit.take_updates();

        let new_schema = match &updates[0] {
            TableUpdate::AddSchema { schema } => schema,
            other => panic!("expected AddSchema, got {other:?}"),
        };

        let version = new_schema
            .field_by_name("props.value.version")
            .expect("props.value.version should exist");
        assert_eq!(version.id, 15);

        // Existing map value fields preserved.
        assert!(new_schema.field_by_name("props.value.data").is_some());
    }

    #[tokio::test]
    async fn test_add_column_to_nonexistent_parent_fails() {
        let table = make_v2_table_with_nested();
        let tx = Transaction::new(&table);

        let action = tx.update_schema().add_column(
            AddColumn::builder()
                .name("col")
                .field_type(Type::Primitive(PrimitiveType::Int))
                .parent("nonexistent")
                .build(),
        );

        let err = match commit_with_fresh_state(action, &table).await {
            Err(e) => e,
            Ok(_) => panic!("should reject adding to a nonexistent parent"),
        };
        assert_eq!(err.kind(), ErrorKind::PreconditionFailed);
        assert!(
            err.message().contains("nonexistent"),
            "error should mention the missing parent, got: {}",
            err.message()
        );
    }

    #[tokio::test]
    async fn test_add_column_to_primitive_parent_fails() {
        let table = make_v2_table_with_nested();
        let tx = Transaction::new(&table);

        // "x" is a primitive (long), not a struct.
        let action = tx.update_schema().add_column(
            AddColumn::builder()
                .name("col")
                .field_type(Type::Primitive(PrimitiveType::Int))
                .parent("x")
                .build(),
        );

        let err = match commit_with_fresh_state(action, &table).await {
            Err(e) => e,
            Ok(_) => panic!("should reject adding to a primitive parent"),
        };
        assert_eq!(err.kind(), ErrorKind::PreconditionFailed);
        assert!(
            err.message().contains("not a struct"),
            "error should mention type mismatch, got: {}",
            err.message()
        );
    }

    #[tokio::test]
    async fn test_add_column_to_nested_name_conflict_fails() {
        let table = make_v2_table_with_nested();
        let tx = Transaction::new(&table);

        // "name" already exists in the "person" struct.
        let action = tx.update_schema().add_column(
            AddColumn::builder()
                .name("name")
                .field_type(Type::Primitive(PrimitiveType::String))
                .parent("person")
                .build(),
        );

        let err = match commit_with_fresh_state(action, &table).await {
            Err(e) => e,
            Ok(_) => panic!("should reject adding a column with conflicting name"),
        };
        assert_eq!(err.kind(), ErrorKind::PreconditionFailed);
        assert!(
            err.message().contains("already exists"),
            "error should mention name conflict, got: {}",
            err.message()
        );
    }

    #[tokio::test]
    async fn test_root_and_nested_add_combined() {
        let table = make_v2_table_with_nested();
        let tx = Transaction::new(&table);

        // Add a root column and a nested column in the same action.
        let action = tx
            .update_schema()
            .add_column(AddColumn::optional(
                "root_col",
                Type::Primitive(PrimitiveType::Boolean),
            ))
            .add_column(
                AddColumn::builder()
                    .name("email")
                    .field_type(Type::Primitive(PrimitiveType::String))
                    .parent("person")
                    .build(),
            );

        let mut action_commit = commit_with_fresh_state(action, &table).await.unwrap();
        let updates = action_commit.take_updates();

        let new_schema = match &updates[0] {
            TableUpdate::AddSchema { schema } => schema,
            other => panic!("expected AddSchema, got {other:?}"),
        };

        // Root column gets the first fresh ID.
        let root_col = new_schema
            .field_by_name("root_col")
            .expect("root_col should exist");
        assert_eq!(root_col.id, 15);

        // Nested column gets the next ID.
        let email = new_schema
            .field_by_name("person.email")
            .expect("person.email should exist");
        assert_eq!(email.id, 16);
    }

    #[tokio::test]
    async fn test_add_nested_struct_type_with_fresh_ids() {
        // Adding a new column whose TYPE contains nested fields (e.g. a struct column). All sub-fields must receive
        // fresh IDs, not placeholder `DEFAULT_FIELD_ID`.
        let table = make_v2_table();
        let tx = Transaction::new(&table);

        let action = tx.update_schema().add_column(AddColumn::optional(
            "address",
            Type::Struct(StructType::new(vec![
                NestedField::optional(
                    DEFAULT_FIELD_ID,
                    "street",
                    Type::Primitive(PrimitiveType::String),
                )
                .into(),
                NestedField::optional(
                    DEFAULT_FIELD_ID,
                    "city",
                    Type::Primitive(PrimitiveType::String),
                )
                .into(),
            ])),
        ));

        let mut action_commit = commit_with_fresh_state(action, &table).await.unwrap();
        let updates = action_commit.take_updates();

        let new_schema = match &updates[0] {
            TableUpdate::AddSchema { schema } => schema,
            other => panic!("expected AddSchema, got {other:?}"),
        };

        // "address" gets ID 4 (last_column_id=3, +1).
        let address = new_schema
            .field_by_name("address")
            .expect("address should exist");
        assert_eq!(address.id, 4);

        // Sub-fields get IDs 5 and 6.
        let street = new_schema
            .field_by_name("address.street")
            .expect("address.street should exist");
        assert_eq!(street.id, 5);

        let city = new_schema
            .field_by_name("address.city")
            .expect("address.city should exist");
        assert_eq!(city.id, 6);
    }

    // -----------------------------------------------------------------------
    // Name mapping tests
    // -----------------------------------------------------------------------

    fn with_name_mapping_property(table: Table, mapping_json: String) -> Table {
        let metadata = table
            .metadata()
            .clone()
            .into_builder(None)
            .set_properties(HashMap::from([(
                TableProperties::PROPERTY_DEFAULT_NAME_MAPPING.to_string(),
                mapping_json,
            )]))
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        table.into_builder().metadata(metadata).build().unwrap()
    }

    fn mapped(id: i32, name: &str, fields: Vec<MappedField>) -> MappedField {
        MappedField::new(Some(id), vec![name.to_string()], fields)
    }

    fn name_mapping_property_update(mapping: &NameMapping) -> TableUpdate {
        TableUpdate::SetProperties {
            updates: HashMap::from([(
                TableProperties::PROPERTY_DEFAULT_NAME_MAPPING.to_string(),
                serde_json::to_string(mapping).unwrap(),
            )]),
        }
    }

    fn v2_table_name_mapping() -> NameMapping {
        NameMapping::new(vec![
            mapped(1, "x", vec![]),
            mapped(2, "y", vec![]),
            mapped(3, "z", vec![]),
        ])
    }

    fn nested_table_name_mapping() -> NameMapping {
        NameMapping::new(vec![
            mapped(1, "x", vec![]),
            mapped(2, "y", vec![]),
            mapped(3, "z", vec![]),
            mapped(4, "person", vec![
                mapped(5, "name", vec![]),
                mapped(6, "age", vec![]),
            ]),
            mapped(7, "tags", vec![mapped(8, "element", vec![
                mapped(9, "key", vec![]),
                mapped(10, "value", vec![]),
            ])]),
            mapped(11, "props", vec![
                mapped(12, "key", vec![]),
                mapped(13, "value", vec![mapped(14, "data", vec![])]),
            ]),
        ])
    }

    #[tokio::test]
    async fn test_add_root_column_adds_name_mapping_entry() {
        let table = with_name_mapping_property(
            make_v2_table(),
            serde_json::to_string(&v2_table_name_mapping()).unwrap(),
        );
        let action = Transaction::new(&table)
            .update_schema()
            .add_column(AddColumn::optional(
                "new_col",
                Type::Primitive(PrimitiveType::Int),
            ));

        let updates = commit_with_fresh_state(action, &table)
            .await
            .unwrap()
            .take_updates();

        let expected = NameMapping::new(vec![
            mapped(1, "x", vec![]),
            mapped(2, "y", vec![]),
            mapped(3, "z", vec![]),
            mapped(4, "new_col", vec![]),
        ]);
        assert_eq!(updates[2..], [name_mapping_property_update(&expected)]);
    }

    #[tokio::test]
    async fn test_add_nested_columns_adds_name_mapping_entries_under_parents() {
        let mapping = nested_table_name_mapping();
        let table = with_name_mapping_property(
            make_v2_table_with_nested(),
            serde_json::to_string(&mapping).unwrap(),
        );
        let action = Transaction::new(&table)
            .update_schema()
            .add_column(
                AddColumn::builder()
                    .name("email")
                    .field_type(Type::Primitive(PrimitiveType::String))
                    .parent("person")
                    .build(),
            )
            .add_column(
                AddColumn::builder()
                    .name("version")
                    .field_type(Type::Primitive(PrimitiveType::Int))
                    .parent("props")
                    .build(),
            )
            .add_column(AddColumn::optional(
                "attrs",
                Type::Map(MapType::new(
                    NestedField::map_key_element(
                        DEFAULT_FIELD_ID,
                        Type::Primitive(PrimitiveType::String),
                    )
                    .into(),
                    NestedField::map_value_element(
                        DEFAULT_FIELD_ID,
                        Type::Primitive(PrimitiveType::Long),
                        false,
                    )
                    .into(),
                )),
            ))
            .add_column(AddColumn::optional(
                "points",
                Type::List(ListType::new(
                    NestedField::list_element(
                        DEFAULT_FIELD_ID,
                        Type::Struct(StructType::new(vec![
                            NestedField::optional(
                                DEFAULT_FIELD_ID,
                                "px",
                                Type::Primitive(PrimitiveType::Double),
                            )
                            .into(),
                        ])),
                        true,
                    )
                    .into(),
                )),
            ));

        let updates = commit_with_fresh_state(action, &table)
            .await
            .unwrap()
            .take_updates();

        let expected = NameMapping::new(vec![
            mapped(1, "x", vec![]),
            mapped(2, "y", vec![]),
            mapped(3, "z", vec![]),
            mapped(4, "person", vec![
                mapped(5, "name", vec![]),
                mapped(6, "age", vec![]),
                mapped(15, "email", vec![]),
            ]),
            mapped(7, "tags", vec![mapped(8, "element", vec![
                mapped(9, "key", vec![]),
                mapped(10, "value", vec![]),
            ])]),
            mapped(11, "props", vec![
                mapped(12, "key", vec![]),
                mapped(13, "value", vec![
                    mapped(14, "data", vec![]),
                    mapped(16, "version", vec![]),
                ]),
            ]),
            mapped(17, "attrs", vec![
                mapped(18, "key", vec![]),
                mapped(19, "value", vec![]),
            ]),
            mapped(20, "points", vec![mapped(21, "element", vec![mapped(
                22,
                "px",
                vec![],
            )])]),
        ]);
        assert_eq!(updates[2..], [name_mapping_property_update(&expected)]);
    }

    #[tokio::test]
    async fn test_readd_deleted_column_moves_name_to_new_name_mapping_entry() {
        let table = with_name_mapping_property(
            make_v2_table(),
            serde_json::to_string(&v2_table_name_mapping()).unwrap(),
        );
        let action = Transaction::new(&table)
            .update_schema()
            .delete_column("z")
            .add_column(AddColumn::optional(
                "z",
                Type::Primitive(PrimitiveType::Boolean),
            ));

        let updates = commit_with_fresh_state(action, &table)
            .await
            .unwrap()
            .take_updates();

        let expected = NameMapping::new(vec![
            mapped(1, "x", vec![]),
            mapped(2, "y", vec![]),
            MappedField::new(Some(3), vec![], vec![]),
            mapped(4, "z", vec![]),
        ]);
        assert_eq!(updates[2..], [name_mapping_property_update(&expected)]);
    }

    #[tokio::test]
    async fn test_delete_column_leaves_name_mapping_unchanged() {
        let table = with_name_mapping_property(
            make_v2_table(),
            serde_json::to_string(&v2_table_name_mapping()).unwrap(),
        );
        let action = Transaction::new(&table).update_schema().delete_column("z");

        let updates = commit_with_fresh_state(action, &table)
            .await
            .unwrap()
            .take_updates();

        assert_eq!(updates.len(), 2);
    }

    #[tokio::test]
    async fn test_add_column_with_invalid_name_mapping_leaves_it_unchanged() {
        let table = with_name_mapping_property(make_v2_table(), "not json".to_string());
        let action = Transaction::new(&table)
            .update_schema()
            .add_column(AddColumn::optional(
                "new_col",
                Type::Primitive(PrimitiveType::Int),
            ));

        let updates = commit_with_fresh_state(action, &table)
            .await
            .unwrap()
            .take_updates();

        assert_eq!(updates.len(), 2);
    }

    #[tokio::test]
    async fn test_add_column_to_deleted_struct_fails() {
        let table = make_v2_table_with_nested();
        let tx = Transaction::new(&table);

        let action = tx.update_schema().delete_column("person").add_column(
            AddColumn::builder()
                .name("email")
                .field_type(Type::Primitive(PrimitiveType::String))
                .parent("person")
                .build(),
        );

        let err = match commit_with_fresh_state(action, &table).await {
            Err(e) => e,
            Ok(_) => panic!("should reject adding to a deleted struct"),
        };
        assert_eq!(err.kind(), ErrorKind::PreconditionFailed);
        assert_eq!(
            err.message(),
            "Cannot add to a column that will be deleted: person"
        );
    }

    #[tokio::test]
    async fn test_add_column_under_deleted_list_or_map_fails() {
        let table = make_v2_table_with_nested();

        for parent in ["tags", "props"] {
            let tx = Transaction::new(&table);
            let action = tx.update_schema().delete_column(parent).add_column(
                AddColumn::builder()
                    .name("extra")
                    .field_type(Type::Primitive(PrimitiveType::Int))
                    .parent(parent)
                    .build(),
            );

            let err = match commit_with_fresh_state(action, &table).await {
                Err(e) => e,
                Ok(_) => panic!("should reject adding under deleted {parent}"),
            };
            assert_eq!(err.kind(), ErrorKind::PreconditionFailed);
            assert_eq!(
                err.message(),
                format!("Cannot add to a column that will be deleted: {parent}")
            );
        }
    }

    #[tokio::test]
    async fn test_add_column_under_deleted_ancestor_struct_fails() {
        let table = make_v2_table_with_struct_in_struct();
        let tx = Transaction::new(&table);

        let action = tx.update_schema().delete_column("outer").add_column(
            AddColumn::builder()
                .name("extra")
                .field_type(Type::Primitive(PrimitiveType::Int))
                .parent("outer.inner")
                .build(),
        );

        let err = match commit_with_fresh_state(action, &table).await {
            Err(e) => e,
            Ok(_) => panic!("should reject adding under a struct inside a deleted struct"),
        };
        assert_eq!(err.kind(), ErrorKind::PreconditionFailed);
        assert_eq!(
            err.message(),
            "Cannot add to a column that will be deleted: outer.inner"
        );
    }

    #[tokio::test]
    async fn test_delete_and_readd_nested_name() {
        let table = make_v2_table_with_nested();
        let tx = Transaction::new(&table);

        let action = tx.update_schema().delete_column("person.name").add_column(
            AddColumn::builder()
                .name("name")
                .field_type(Type::Primitive(PrimitiveType::Int))
                .parent("person")
                .build(),
        );

        let mut action_commit = commit_with_fresh_state(action, &table).await.unwrap();
        let updates = action_commit.take_updates();

        let new_schema = match &updates[0] {
            TableUpdate::AddSchema { schema } => schema,
            other => panic!("expected AddSchema, got {other:?}"),
        };

        let expected_person = NestedField::optional(
            4,
            "person",
            Type::Struct(StructType::new(vec![
                NestedField::required(6, "age", Type::Primitive(PrimitiveType::Int)).into(),
                NestedField::optional(15, "name", Type::Primitive(PrimitiveType::Int)).into(),
            ])),
        );
        assert_eq!(
            new_schema.field_by_name("person").unwrap().as_ref(),
            &expected_person
        );
    }

    #[tokio::test]
    async fn test_delete_list_element_or_map_key_or_value_fails() {
        let nested = make_v2_table_with_nested();
        let struct_key = make_v2_table_with_map_struct_key();

        for (table, name, message) in [
            (
                &nested,
                "tags.element",
                "Cannot delete element type from list: tags.element",
            ),
            (&nested, "props.key", "Cannot delete map keys: props.key"),
            (
                &nested,
                "props.value",
                "Cannot delete value type from map: props.value",
            ),
            (
                &struct_key,
                "wrap.items.element",
                "Cannot delete element type from list: wrap.items.element",
            ),
            (
                &struct_key,
                "wrap.items.element.value",
                "Cannot delete value type from map: wrap.items.element.value",
            ),
            (
                &struct_key,
                "wrap.items.element.value.key",
                "Cannot delete map keys: wrap.items.element.value.key",
            ),
            (
                &struct_key,
                "m.key.km.value",
                "Cannot delete value type from map: m.key.km.value",
            ),
            (
                &struct_key,
                "m.key.kl.element",
                "Cannot delete element type from list: m.key.kl.element",
            ),
        ] {
            let action = Transaction::new(table).update_schema().delete_column(name);
            assert_precondition_failed(action, table, message).await;
        }
    }

    #[tokio::test]
    async fn test_delete_field_in_map_key_fails() {
        let table = make_v2_table_with_map_struct_key();

        for (name, message) in [
            ("m.key.x", "Cannot alter map keys: m.key.x"),
            (
                "m.key.inner.leaf",
                "Cannot alter map keys: m.key.inner.leaf",
            ),
            (
                "m.key.km.value.f",
                "Cannot alter map keys: m.key.km.value.f",
            ),
            (
                "m.key.kl.element.g",
                "Cannot alter map keys: m.key.kl.element.g",
            ),
            (
                "wrap.items.element.key.k",
                "Cannot alter map keys: wrap.items.element.key.k",
            ),
        ] {
            let action = Transaction::new(&table).update_schema().delete_column(name);
            assert_precondition_failed(action, &table, message).await;
        }
    }

    #[tokio::test]
    async fn test_add_column_to_map_key_fails() {
        let table = make_v2_table_with_map_struct_key();

        for (parent, message) in [
            ("m.key", "Cannot add fields to map keys: m.key"),
            (
                "wrap.items.element.key",
                "Cannot add fields to map keys: wrap.items.element.key",
            ),
            ("m.key.inner", "Cannot alter map keys: m.key.inner"),
            ("m.key.km", "Cannot alter map keys: m.key.km"),
            ("m.key.kl", "Cannot alter map keys: m.key.kl"),
            (
                "m.key.kl.element",
                "Cannot alter map keys: m.key.kl.element",
            ),
        ] {
            let action = Transaction::new(&table).update_schema().add_column(
                AddColumn::builder()
                    .name("extra")
                    .field_type(Type::Primitive(PrimitiveType::Int))
                    .parent(parent)
                    .build(),
            );
            assert_precondition_failed(action, &table, message).await;
        }
    }

    #[tokio::test]
    async fn test_delete_list_element_with_addition_under_list_fails_on_delete() {
        let table = make_v2_table_with_nested();
        let action = Transaction::new(&table)
            .update_schema()
            .delete_column("tags.element")
            .add_column(
                AddColumn::builder()
                    .name("extra")
                    .field_type(Type::Primitive(PrimitiveType::Int))
                    .parent("tags")
                    .build(),
            );

        assert_precondition_failed(
            action,
            &table,
            "Cannot delete element type from list: tags.element",
        )
        .await;
    }

    #[tokio::test]
    async fn test_delete_column_and_its_list_element_or_map_key_field_fails() {
        for (table, column, nested, message) in [
            (
                make_v2_table_with_nested(),
                "tags",
                "tags.element",
                "Cannot delete element type from list: tags.element",
            ),
            (
                make_v2_table_with_map_struct_key(),
                "m",
                "m.key.x",
                "Cannot alter map keys: m.key.x",
            ),
        ] {
            let action = Transaction::new(&table)
                .update_schema()
                .delete_column(column)
                .delete_column(nested);
            assert_precondition_failed(action, &table, message).await;
        }
    }

    #[tokio::test]
    async fn test_add_column_to_key_of_deleted_map_fails_on_map_key() {
        let table = make_v2_table_with_map_struct_key();
        let action = Transaction::new(&table)
            .update_schema()
            .delete_column("m")
            .add_column(
                AddColumn::builder()
                    .name("extra")
                    .field_type(Type::Primitive(PrimitiveType::Int))
                    .parent("m.key")
                    .build(),
            );

        assert_precondition_failed(action, &table, "Cannot add fields to map keys: m.key").await;
    }

    #[tokio::test]
    async fn test_delete_list_or_map_column() {
        for (table, column) in [
            (make_v2_table_with_nested(), "tags"),
            (make_v2_table_with_map_struct_key(), "m"),
        ] {
            let action = Transaction::new(&table)
                .update_schema()
                .delete_column(column);

            let updates = commit_with_fresh_state(action, &table)
                .await
                .unwrap()
                .take_updates();

            assert_eq!(updates[0], TableUpdate::AddSchema {
                schema: schema_without_column(&table, column)
            });
        }
    }

    #[tokio::test]
    async fn test_delete_field_in_list_element_struct() {
        let table = make_v2_table_with_nested();
        let action = Transaction::new(&table)
            .update_schema()
            .delete_column("tags.element.key");

        let updates = commit_with_fresh_state(action, &table)
            .await
            .unwrap()
            .take_updates();
        let new_schema = match &updates[0] {
            TableUpdate::AddSchema { schema } => schema,
            other => panic!("expected AddSchema, got {other:?}"),
        };

        let expected_tags = NestedField::optional(
            7,
            "tags",
            Type::List(ListType::new(
                NestedField::list_element(
                    8,
                    Type::Struct(StructType::new(vec![
                        NestedField::optional(10, "value", Type::Primitive(PrimitiveType::String))
                            .into(),
                    ])),
                    true,
                )
                .into(),
            )),
        );
        assert_eq!(
            new_schema.field_by_name("tags").unwrap().as_ref(),
            &expected_tags
        );
    }

    #[tokio::test]
    async fn test_add_and_delete_in_nested_map_value_struct() {
        let table = make_v2_table_with_map_struct_key();
        let action = Transaction::new(&table)
            .update_schema()
            .delete_column("wrap.items.element.value.value.d")
            .add_column(
                AddColumn::builder()
                    .name("extra")
                    .field_type(Type::Primitive(PrimitiveType::Int))
                    .parent("wrap.items.element.value")
                    .build(),
            );

        let updates = commit_with_fresh_state(action, &table)
            .await
            .unwrap()
            .take_updates();
        let new_schema = match &updates[0] {
            TableUpdate::AddSchema { schema } => schema,
            other => panic!("expected AddSchema, got {other:?}"),
        };

        assert_eq!(
            new_schema.field_by_name("wrap").unwrap().as_ref(),
            &wrap_field(NestedField::optional(
                27,
                "extra",
                Type::Primitive(PrimitiveType::Int)
            ))
        );
    }
}
