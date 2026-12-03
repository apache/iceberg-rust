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

use std::collections::{BTreeMap, HashMap};

use chrono::Utc;
use hive_metastore::model::{Database, PrincipalType, SerDeInfo, StorageDescriptor, Table};
use iceberg::spec::Schema;
use iceberg::{Error, ErrorKind, Namespace, NamespaceIdent, Result};

use crate::schema::HiveSchemaBuilder;

/// hive.metastore.database.owner setting
const HMS_DB_OWNER: &str = "hive.metastore.database.owner";
/// hive.metastore.database.owner default setting
const HMS_DEFAULT_DB_OWNER: &str = "user.name";
/// hive.metastore.database.owner-type setting
const HMS_DB_OWNER_TYPE: &str = "hive.metastore.database.owner-type";
/// hive metatore `owner` property
const OWNER: &str = "owner";
/// hive metatore `description` property
const COMMENT: &str = "comment";
/// hive metatore `location` property
const LOCATION: &str = "location";
/// hive metatore `metadata_location` property
const METADATA_LOCATION: &str = "metadata_location";
/// hive metatore `external` property
const EXTERNAL: &str = "EXTERNAL";
/// hive metatore `external_table` property
const EXTERNAL_TABLE: &str = "EXTERNAL_TABLE";
/// hive metatore `table_type` property
const TABLE_TYPE: &str = "table_type";
/// hive metatore `SerDeInfo` serialization_lib parameter
const SERIALIZATION_LIB: &str = "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe";
/// hive metatore input format
const INPUT_FORMAT: &str = "org.apache.hadoop.mapred.FileInputFormat";
/// hive metatore output format
const OUTPUT_FORMAT: &str = "org.apache.hadoop.mapred.FileOutputFormat";

/// Returns a `Namespace` by extracting database name and properties
/// from `hive_metastore::model::Database`
pub(crate) fn convert_to_namespace(database: &Database) -> Result<Namespace> {
    let mut properties = HashMap::new();

    let name = &database.name;
    if name.is_empty() {
        return Err(Error::new(
            ErrorKind::DataInvalid,
            "Database name must be specified",
        ));
    }

    if let Some(description) = &database.description {
        properties.insert(COMMENT.to_string(), description.clone());
    };

    if !database.location_uri.is_empty() {
        properties.insert(LOCATION.to_string(), database.location_uri.clone());
    };

    if let Some(owner) = &database.owner_name {
        properties.insert(HMS_DB_OWNER.to_string(), owner.clone());
    };

    if let Some(owner_type) = database.owner_type {
        let value = match owner_type {
            PrincipalType::USER => Some("User"),
            PrincipalType::GROUP => Some("Group"),
            PrincipalType::ROLE => Some("Role"),
            _ => None,
        };
        if let Some(value) = value {
            properties.insert(HMS_DB_OWNER_TYPE.to_string(), value.to_string());
        }
    };

    for (key, value) in database.parameters.iter() {
        properties.insert(key.clone(), value.clone());
    }

    Ok(Namespace::with_properties(
        NamespaceIdent::new(name.clone()),
        properties,
    ))
}

/// Converts name and properties into `hive_metastore::model::Database`
/// after validating the `namespace` and `owner-settings`.
pub(crate) fn convert_to_database(
    namespace: &NamespaceIdent,
    properties: &HashMap<String, String>,
) -> Result<Database> {
    let name = validate_namespace(namespace)?;
    validate_owner_settings(properties)?;

    let mut db = Database::builder(name).build();

    for (key, value) in properties {
        match key.as_str() {
            COMMENT => db.description = Some(value.clone()),
            LOCATION => db.location_uri = format_location_uri(value.clone()),
            HMS_DB_OWNER => db.owner_name = Some(value.clone()),
            HMS_DB_OWNER_TYPE => {
                let owner_type = match value.to_lowercase().as_str() {
                    "user" => PrincipalType::USER,
                    "group" => PrincipalType::GROUP,
                    "role" => PrincipalType::ROLE,
                    _ => {
                        return Err(Error::new(
                            ErrorKind::DataInvalid,
                            format!("Invalid value for setting 'owner_type': {value}"),
                        ));
                    }
                };
                db.owner_type = Some(owner_type);
            }
            _ => {
                db.parameters.insert(key.clone(), value.clone());
            }
        }
    }

    // Set default owner, if none provided
    // https://github.com/apache/iceberg/blob/main/hive-metastore/src/main/java/org/apache/iceberg/hive/HiveHadoopUtil.java#L44
    if db.owner_name.is_none() {
        db.owner_name = Some(HMS_DEFAULT_DB_OWNER.to_string());
        db.owner_type = Some(PrincipalType::USER);
    }

    Ok(db)
}

/// Applies a full namespace property set to a database read from HMS.
///
/// `Catalog::update_namespace` receives the complete set of namespace
/// properties, so the database parameter map is replaced rather than merged:
/// custom properties the caller removed must not survive the write. Fields
/// that Iceberg does not manage keep the values returned by HMS, including
/// fields this client does not model.
///
/// Hive only applies `description` and `location_uri` when they are non-blank
/// and replaces `owner_name` and the parameter map unconditionally, so fields
/// missing from the property set keep the read-back values, except that a
/// missing owner is restored to the default owner used for creation.
pub(crate) fn apply_database_properties(
    database: &mut Database,
    properties: &HashMap<String, String>,
) -> Result<()> {
    validate_owner_settings(properties)?;

    database.parameters.clear();

    for (key, value) in properties {
        match key.as_str() {
            COMMENT => database.description = Some(value.clone()),
            LOCATION => database.location_uri = format_location_uri(value.clone()),
            HMS_DB_OWNER => database.owner_name = Some(value.clone()),
            HMS_DB_OWNER_TYPE => {
                let owner_type = match value.to_lowercase().as_str() {
                    "user" => PrincipalType::USER,
                    "group" => PrincipalType::GROUP,
                    "role" => PrincipalType::ROLE,
                    _ => {
                        return Err(Error::new(
                            ErrorKind::DataInvalid,
                            format!("Invalid value for setting 'owner_type': {value}"),
                        ));
                    }
                };
                database.owner_type = Some(owner_type);
            }
            _ => {
                database.parameters.insert(key.clone(), value.clone());
            }
        }
    }

    // Set default owner, if none provided, matching namespace creation.
    if !properties.contains_key(HMS_DB_OWNER) {
        database.owner_name = Some(HMS_DEFAULT_DB_OWNER.to_string());
        database.owner_type = Some(PrincipalType::USER);
    }

    Ok(())
}

pub(crate) fn convert_to_hive_table(
    db_name: String,
    schema: &Schema,
    table_name: String,
    location: String,
    metadata_location: String,
    properties: &HashMap<String, String>,
) -> Result<Table> {
    let mut serde_info = SerDeInfo::default();
    serde_info.serialization_lib = SERIALIZATION_LIB.to_string();

    let hive_schema = HiveSchemaBuilder::from_iceberg(schema)?.build();

    let storage_descriptor = StorageDescriptor::builder()
        .location(location)
        .columns(hive_schema)
        .input_format(INPUT_FORMAT)
        .output_format(OUTPUT_FORMAT)
        .serde_info(serde_info)
        .build();

    let parameters = BTreeMap::from([
        (EXTERNAL.to_string(), "TRUE".to_string()),
        (TABLE_TYPE.to_string(), "ICEBERG".to_string()),
        (METADATA_LOCATION.to_string(), metadata_location),
    ]);

    let current_time_ms = get_current_time()?;
    let owner = properties
        .get(OWNER)
        .cloned()
        .unwrap_or_else(|| HMS_DEFAULT_DB_OWNER.to_string());

    Ok(Table::builder(db_name, table_name)
        .table_type(EXTERNAL_TABLE)
        .owner(owner)
        .create_time(current_time_ms)
        .last_access_time(current_time_ms)
        .sd(storage_descriptor)
        .parameters(parameters)
        .build())
}

/// Checks if provided `NamespaceIdent` is valid.
pub(crate) fn validate_namespace(namespace: &NamespaceIdent) -> Result<String> {
    let name = namespace.as_ref();

    if name.len() != 1 {
        return Err(Error::new(
            ErrorKind::DataInvalid,
            format!(
                "Invalid database name: {namespace:?}, hierarchical namespaces are not supported"
            ),
        ));
    }

    let name = name[0].clone();

    if name.is_empty() {
        return Err(Error::new(
            ErrorKind::DataInvalid,
            "Invalid database, provided namespace is empty.",
        ));
    }

    Ok(name)
}

/// Get the default location for a database under the warehouse.
///
/// This mirrors Iceberg Java's `databaseLocation`: `<warehouse>/<name>.db`.
pub(crate) fn default_database_location(warehouse: &str, name: &str) -> String {
    format!("{}/{}.db", warehouse.trim_end_matches('/'), name)
}

/// Get default table location from `Namespace` properties
pub(crate) fn get_default_table_location(
    namespace: &Namespace,
    table_name: impl AsRef<str>,
    warehouse: impl AsRef<str>,
) -> String {
    let properties = namespace.properties();

    let location = match properties.get(LOCATION) {
        Some(location) => location,
        None => warehouse.as_ref(),
    };

    format!("{}/{}", location, table_name.as_ref())
}

/// Get metadata location from `Table` parameters
pub(crate) fn get_metadata_location(parameters: &BTreeMap<String, String>) -> Result<String> {
    match parameters.get(METADATA_LOCATION) {
        Some(location) => Ok(location.clone()),
        None => Err(Error::new(
            ErrorKind::DataInvalid,
            format!("No '{METADATA_LOCATION}' set on table"),
        )),
    }
}

/// Normalizes a location for storage in HMS.
///
/// Values that start with a URI scheme, such as `s3a://warehouse/hive` or
/// `file:/tmp/db`, are preserved byte-for-byte so a namespace location read
/// from HMS round-trips unchanged through a full property update. Bare paths
/// keep the historical `/`-prefixed form.
fn format_location_uri(location: String) -> String {
    if has_uri_scheme(&location) {
        return location;
    }

    let mut location = location;

    if !location.starts_with('/') {
        location = format!("/{location}");
    }

    if location.ends_with('/') && location.len() > 1 {
        location.pop();
    }

    location
}

/// Returns whether `location` starts with a URI scheme, as defined by RFC 3986.
fn has_uri_scheme(location: &str) -> bool {
    let Some((scheme, _)) = location.split_once(':') else {
        return false;
    };

    let mut characters = scheme.chars();
    match characters.next() {
        Some(first) if first.is_ascii_alphabetic() => {}
        _ => return false,
    }

    characters
        .all(|character| character.is_ascii_alphanumeric() || matches!(character, '+' | '-' | '.'))
}

/// Checks if `owner-settings` are valid.
/// If `owner_type` is set, then `owner` must also be set.
fn validate_owner_settings(properties: &HashMap<String, String>) -> Result<()> {
    let owner_is_set = properties.get(HMS_DB_OWNER).is_some();
    let owner_type_is_set = properties.get(HMS_DB_OWNER_TYPE).is_some();

    if owner_type_is_set && !owner_is_set {
        return Err(Error::new(
            ErrorKind::DataInvalid,
            format!(
                "Setting '{HMS_DB_OWNER_TYPE}' without setting '{HMS_DB_OWNER}' is not allowed"
            ),
        ));
    }

    Ok(())
}

fn get_current_time() -> Result<i32> {
    let now = Utc::now();
    now.timestamp().try_into().map_err(|_| {
        Error::new(
            ErrorKind::Unexpected,
            "Current time is out of range for i32",
        )
    })
}

#[cfg(test)]
mod tests {
    use iceberg::spec::{NestedField, PrimitiveType, TableMetadataBuilder, Type};
    use iceberg::{MetadataLocation, TableCreation};

    use super::*;

    #[test]
    fn test_get_metadata_location() -> Result<()> {
        let params_valid =
            BTreeMap::from([(METADATA_LOCATION.to_string(), "my_location".to_string())]);
        let params_missing_key =
            BTreeMap::from([("not_here".to_string(), "my_location".to_string())]);

        let result_valid = get_metadata_location(&params_valid)?;
        let result_missing_key = get_metadata_location(&params_missing_key);

        assert_eq!(result_valid, "my_location");
        assert!(result_missing_key.is_err());

        Ok(())
    }

    #[test]
    fn test_convert_to_hive_table() -> Result<()> {
        let db_name = "my_db".to_string();
        let table_name = "my_table".to_string();
        let location = "s3a://warehouse/hms".to_string();
        let properties = HashMap::new();
        let schema = Schema::builder()
            .with_schema_id(1)
            .with_fields(vec![
                NestedField::required(1, "foo", Type::Primitive(PrimitiveType::Int)).into(),
                NestedField::required(2, "bar", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()?;

        let table_creation = TableCreation::builder()
            .name(table_name.clone())
            .location(location.clone())
            .schema(schema.clone())
            .properties(properties.clone())
            .build();
        let metadata = TableMetadataBuilder::from_table_creation(table_creation)?
            .build()?
            .metadata;
        let metadata_location = MetadataLocation::try_new_with_metadata(&metadata)?.to_string();

        let result = convert_to_hive_table(
            db_name.clone(),
            &schema,
            table_name.clone(),
            location.clone(),
            metadata_location,
            &properties,
        )?;

        let mut serde_info = SerDeInfo::default();
        serde_info.serialization_lib = SERIALIZATION_LIB.to_string();

        let hive_schema = HiveSchemaBuilder::from_iceberg(&schema)?.build();

        let sd = StorageDescriptor::builder()
            .location(location)
            .columns(hive_schema)
            .input_format(INPUT_FORMAT)
            .output_format(OUTPUT_FORMAT)
            .serde_info(serde_info)
            .build();

        assert_eq!(result.db_name, db_name);
        assert_eq!(result.table_name, table_name);
        assert_eq!(result.table_type, EXTERNAL_TABLE);
        assert_eq!(result.owner, HMS_DEFAULT_DB_OWNER);
        assert_eq!(result.sd, sd);

        Ok(())
    }

    #[test]
    fn test_default_database_location() {
        assert_eq!(
            default_database_location("s3a://warehouse/hive", "analytics"),
            "s3a://warehouse/hive/analytics.db"
        );
        assert_eq!(
            default_database_location("s3a://warehouse/hive/", "analytics"),
            "s3a://warehouse/hive/analytics.db"
        );
    }

    #[test]
    fn test_get_default_table_location() -> Result<()> {
        let properties = HashMap::from([(LOCATION.to_string(), "db_location".to_string())]);

        let namespace =
            Namespace::with_properties(NamespaceIdent::new("default".into()), properties);
        let table_name = "my_table";

        let expected = "db_location/my_table";
        let result = get_default_table_location(&namespace, table_name, "warehouse_location");

        assert_eq!(expected, result);

        Ok(())
    }

    #[test]
    fn test_get_default_table_location_warehouse() -> Result<()> {
        let namespace = Namespace::new(NamespaceIdent::new("default".into()));
        let table_name = "my_table";

        let expected = "warehouse_location/my_table";
        let result = get_default_table_location(&namespace, table_name, "warehouse_location");

        assert_eq!(expected, result);

        Ok(())
    }

    #[test]
    fn test_convert_to_namespace() -> Result<()> {
        let properties = HashMap::from([
            (COMMENT.to_string(), "my_description".to_string()),
            (LOCATION.to_string(), "/my_location".to_string()),
            (HMS_DB_OWNER.to_string(), "apache".to_string()),
            (HMS_DB_OWNER_TYPE.to_string(), "User".to_string()),
            ("key1".to_string(), "value1".to_string()),
        ]);

        let ident = NamespaceIdent::new("my_namespace".into());
        let db = convert_to_database(&ident, &properties)?;

        let expected_ns = Namespace::with_properties(ident, properties);
        let result_ns = convert_to_namespace(&db)?;

        assert_eq!(expected_ns, result_ns);

        Ok(())
    }

    #[test]
    fn test_validate_owner_settings() {
        let valid = HashMap::from([
            (HMS_DB_OWNER.to_string(), "apache".to_string()),
            (HMS_DB_OWNER_TYPE.to_string(), "user".to_string()),
        ]);
        let invalid = HashMap::from([(HMS_DB_OWNER_TYPE.to_string(), "user".to_string())]);

        assert!(validate_owner_settings(&valid).is_ok());
        assert!(validate_owner_settings(&invalid).is_err());
    }

    #[test]
    fn test_convert_to_database() -> Result<()> {
        let ns = NamespaceIdent::new("my_namespace".into());
        let properties = HashMap::from([
            (COMMENT.to_string(), "my_description".to_string()),
            (LOCATION.to_string(), "my_location".to_string()),
            (HMS_DB_OWNER.to_string(), "apache".to_string()),
            (HMS_DB_OWNER_TYPE.to_string(), "user".to_string()),
            ("key1".to_string(), "value1".to_string()),
        ]);

        let db = convert_to_database(&ns, &properties)?;

        assert_eq!(db.name, "my_namespace");
        assert_eq!(db.description, Some("my_description".to_string()));
        assert_eq!(db.owner_name, Some("apache".to_string()));
        assert_eq!(db.owner_type, Some(PrincipalType::USER));

        assert_eq!(db.parameters.get("key1"), Some(&"value1".to_string()));

        Ok(())
    }

    #[test]
    fn test_convert_to_database_with_default_user() -> Result<()> {
        let ns = NamespaceIdent::new("my_namespace".into());
        let properties = HashMap::new();

        let db = convert_to_database(&ns, &properties)?;

        assert_eq!(db.name, "my_namespace");
        assert_eq!(db.owner_name, Some(HMS_DEFAULT_DB_OWNER.to_string()));
        assert_eq!(db.owner_type, Some(PrincipalType::USER));

        Ok(())
    }

    #[test]
    fn test_apply_database_properties_replaces_parameters() -> Result<()> {
        let mut db = Database::builder("my_namespace")
            .description("original description")
            .location_uri("s3a://warehouse/my_namespace")
            .owner_name("apache")
            .owner_type(PrincipalType::ROLE)
            .parameter("keep", "me")
            .build();

        // `update_namespace` receives the full property set, so the parameter
        // map is replaced instead of merged.
        let properties = HashMap::from([("changed".to_string(), "yes".to_string())]);
        apply_database_properties(&mut db, &properties)?;

        assert_eq!(db.description, Some("original description".to_string()));
        assert_eq!(db.location_uri, "s3a://warehouse/my_namespace");
        assert_eq!(db.parameters.get("changed"), Some(&"yes".to_string()));
        assert!(!db.parameters.contains_key("keep"));

        // A missing owner is restored to the default owner used for creation.
        assert_eq!(db.owner_name, Some(HMS_DEFAULT_DB_OWNER.to_string()));
        assert_eq!(db.owner_type, Some(PrincipalType::USER));

        Ok(())
    }

    #[test]
    fn test_apply_database_properties_updates_reserved_fields() -> Result<()> {
        let mut db = Database::builder("my_namespace")
            .description("old comment")
            .location_uri("file:/tmp/my_namespace")
            .owner_name("apache")
            .owner_type(PrincipalType::ROLE)
            .build();

        let properties = HashMap::from([
            (COMMENT.to_string(), "new comment".to_string()),
            (LOCATION.to_string(), "file:/tmp/other".to_string()),
            (HMS_DB_OWNER.to_string(), "public".to_string()),
            (HMS_DB_OWNER_TYPE.to_string(), "group".to_string()),
            ("custom".to_string(), "value".to_string()),
        ]);
        apply_database_properties(&mut db, &properties)?;

        assert_eq!(db.description, Some("new comment".to_string()));
        assert_eq!(db.location_uri, "file:/tmp/other");
        assert_eq!(db.owner_name, Some("public".to_string()));
        assert_eq!(db.owner_type, Some(PrincipalType::GROUP));
        assert_eq!(db.parameters.get("custom"), Some(&"value".to_string()));

        Ok(())
    }

    #[test]
    fn test_format_location_uri_preserves_qualified_uris() {
        assert_eq!(
            format_location_uri("s3a://warehouse/hive/db".to_string()),
            "s3a://warehouse/hive/db"
        );
        // Hadoop paths can use a single slash after the scheme.
        assert_eq!(
            format_location_uri("file:/tmp/db".to_string()),
            "file:/tmp/db"
        );
        assert_eq!(
            format_location_uri("/already/absolute".to_string()),
            "/already/absolute"
        );
        assert_eq!(
            format_location_uri("relative/path/".to_string()),
            "/relative/path"
        );
    }

    #[test]
    fn test_validate_namespace() {
        let valid_ns = Namespace::new(NamespaceIdent::new("ns".to_string()));
        let empty_ns = Namespace::new(NamespaceIdent::new("".to_string()));
        let hierarchical_ns = Namespace::new(
            NamespaceIdent::from_vec(vec!["level1".to_string(), "level2".to_string()]).unwrap(),
        );

        let valid = validate_namespace(valid_ns.name());
        let empty = validate_namespace(empty_ns.name());
        let hierarchical = validate_namespace(hierarchical_ns.name());

        assert!(valid.is_ok());
        assert!(empty.is_err());
        assert!(hierarchical.is_err());
    }

    #[test]
    fn test_format_location_uri() {
        let inputs = vec!["iceberg", "is/", "/nice/", "really/nice/", "/"];
        let outputs = vec!["/iceberg", "/is", "/nice", "/really/nice", "/"];

        inputs.into_iter().zip(outputs).for_each(|(inp, out)| {
            let location = format_location_uri(inp.to_string());
            assert_eq!(location, out);
        })
    }
}
