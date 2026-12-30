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

//! Request and response types for the Iceberg REST API.

use std::collections::HashMap;

use iceberg::io::StorageCredential;
use iceberg::spec::{Schema, SortOrder, TableMetadata, UnboundPartitionSpec};
use iceberg::{
    Error, ErrorKind, Labels, Namespace, NamespaceIdent, ReadRestrictions, TableIdent,
    TableRequirement, TableUpdate,
};
use serde_derive::{Deserialize, Serialize};

use crate::endpoint::Endpoint;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct CatalogConfig {
    pub(super) overrides: HashMap<String, String>,
    pub(super) defaults: HashMap<String, String>,
    /// Endpoints the server advertises support for; `None` when the field is
    /// absent.
    pub(super) endpoints: Option<Vec<Endpoint>>,
}

#[derive(Debug, Serialize, Deserialize)]
/// Wrapper for all non-2xx error responses from the REST API
pub struct ErrorResponse {
    error: ErrorModel,
}

impl From<ErrorResponse> for Error {
    fn from(resp: ErrorResponse) -> Error {
        resp.error.into()
    }
}

#[derive(Debug, Serialize, Deserialize)]
/// Error payload returned in a response with further details on the error
pub struct ErrorModel {
    /// Human-readable error message
    pub message: String,
    /// Internal type definition of the error
    pub r#type: String,
    /// HTTP response code
    pub code: u16,
    /// Optional error stack / context
    pub stack: Option<Vec<String>>,
}

impl From<ErrorModel> for Error {
    fn from(value: ErrorModel) -> Self {
        let mut error = Error::new(ErrorKind::DataInvalid, value.message)
            .with_context("type", value.r#type)
            .with_context("code", format!("{}", value.code));

        if let Some(stack) = value.stack {
            error = error.with_context("stack", stack.join("\n"));
        }

        error
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub(super) struct OAuthError {
    pub(super) error: String,
    pub(super) error_description: Option<String>,
    pub(super) error_uri: Option<String>,
}

impl From<OAuthError> for Error {
    fn from(value: OAuthError) -> Self {
        let mut error = Error::new(
            ErrorKind::DataInvalid,
            format!("OAuthError: {}", value.error),
        );

        if let Some(desc) = value.error_description {
            error = error.with_context("description", desc);
        }

        if let Some(uri) = value.error_uri {
            error = error.with_context("uri", uri);
        }

        error
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub(super) struct TokenResponse {
    pub(super) access_token: String,
    pub(super) token_type: String,
    pub(super) expires_in: Option<u64>,
    pub(super) issued_token_type: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
/// Namespace response
pub struct NamespaceResponse {
    /// Namespace identifier
    pub namespace: NamespaceIdent,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    /// Properties stored on the namespace, if supported by the server.
    pub properties: HashMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
/// Create namespace request
pub struct CreateNamespaceRequest {
    /// Name of the namespace to create
    pub namespace: NamespaceIdent,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    /// Properties to set on the namespace
    pub properties: HashMap<String, String>,
}

impl From<&Namespace> for NamespaceResponse {
    fn from(value: &Namespace) -> Self {
        Self {
            namespace: value.name().clone(),
            properties: value.properties().clone(),
        }
    }
}

impl From<NamespaceResponse> for Namespace {
    fn from(value: NamespaceResponse) -> Self {
        Namespace::with_properties(value.namespace, value.properties)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
/// Response containing a list of namespace identifiers, with optional pagination support.
pub struct ListNamespaceResponse {
    /// List of namespace identifiers returned by the server
    pub namespaces: Vec<NamespaceIdent>,
    /// Opaque token for pagination. If present, indicates there are more results available.
    /// Use this value in subsequent requests to retrieve the next page.
    pub next_page_token: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
/// Request to update properties on a namespace.
///
/// Properties that are not in the request are not modified or removed by this call.
/// Server implementations are not required to support namespace properties.
pub struct UpdateNamespacePropertiesRequest {
    /// List of property keys to remove from the namespace
    pub removals: Option<Vec<String>>,
    /// Map of property keys to values to set or update on the namespace
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub updates: HashMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
/// Response from updating namespace properties, indicating which properties were changed.
pub struct UpdateNamespacePropertiesResponse {
    /// List of property keys that were added or updated
    pub updated: Vec<String>,
    /// List of properties that were removed
    pub removed: Vec<String>,
    /// List of properties requested for removal that were not found in the namespace's properties.
    /// Represents a partial success response. Servers do not need to implement this.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub missing: Option<Vec<String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
/// Response containing a list of table identifiers, with optional pagination support.
pub struct ListTablesResponse {
    /// List of table identifiers under the requested namespace
    pub identifiers: Vec<TableIdent>,
    /// Opaque token for pagination. If present, indicates there are more results available.
    /// Use this value in subsequent requests to retrieve the next page.
    #[serde(default)]
    pub next_page_token: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
/// Request to rename a table from one identifier to another.
///
/// It's valid to move a table across namespaces, but the server implementation
/// is not required to support it.
pub struct RenameTableRequest {
    /// Current table identifier to rename
    pub source: TableIdent,
    /// New table identifier to rename to
    pub destination: TableIdent,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
/// Result returned when a table is successfully loaded or created.
///
/// The table metadata JSON is returned in the `metadata` field. The corresponding file location
/// of table metadata should be returned in the `metadata_location` field, unless the metadata
/// is not yet committed. For example, a create transaction may return metadata that is staged
/// but not committed.
///
/// The `config` map returns table-specific configuration for the table's resources, including
/// its HTTP client and FileIO. For example, config may contain a specific FileIO implementation
/// class for the table depending on its underlying storage.
pub struct LoadTableResult {
    /// May be null if the table is staged as part of a transaction
    pub metadata_location: Option<String>,
    /// The table's full metadata
    pub metadata: TableMetadata,
    /// Table-specific configuration overriding catalog configuration
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub config: HashMap<String, String>,
    /// Storage credentials for accessing table data. Clients should check this field
    /// before falling back to credentials in the `config` field.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub storage_credentials: Option<Vec<StorageCredential>>,
    /// Labels the catalog attaches to the table and its fields.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub labels: Option<Labels>,
    /// Restrictions the catalog requires readers to apply to this table.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub read_restrictions: Option<ReadRestrictions>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
/// Result returned when a table is successfully unregistered from a catalog.
pub(crate) struct UnregisterTableResult {
    /// The last committed metadata location for the table.
    pub(crate) metadata_location: String,
    /// The table's metadata at that location.
    pub(crate) metadata: TableMetadata,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
/// Request to create a new table in a namespace.
///
/// If `stage_create` is false, the table is created immediately.
/// If `stage_create` is true, the table is not created, but table metadata is initialized
/// and returned. The service should prepare as needed for a commit to the table commit
/// endpoint to complete the create transaction.
pub struct CreateTableRequest {
    /// Name of the table to create
    pub name: String,
    /// Optional table location. If not provided, the server will choose a location.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub location: Option<String>,
    /// Table schema
    pub schema: Schema,
    /// Optional partition specification. If not provided, the table will be unpartitioned.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partition_spec: Option<UnboundPartitionSpec>,
    /// Optional sort order for the table
    #[serde(skip_serializing_if = "Option::is_none")]
    pub write_order: Option<SortOrder>,
    /// Whether to stage the create for a transaction (true) or create immediately (false)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stage_create: Option<bool>,
    /// Optional properties to set on the table
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub properties: HashMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
/// Request to commit updates to a table.
///
/// Commits have two parts: requirements and updates. Requirements are assertions that will
/// be validated before attempting to make and commit changes. Updates are changes to make
/// to table metadata.
///
/// Create table transactions that are started by createTable with `stage-create` set to true
/// are committed using this request. Transactions should include all changes to the table,
/// including table initialization, like AddSchemaUpdate and SetCurrentSchemaUpdate.
pub struct CommitTableRequest {
    /// Table identifier to update; must be present for CommitTransactionRequest
    #[serde(skip_serializing_if = "Option::is_none")]
    pub identifier: Option<TableIdent>,
    /// List of requirements that must be satisfied before committing changes
    pub requirements: Vec<TableRequirement>,
    /// List of updates to apply to the table metadata
    pub updates: Vec<TableUpdate>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
/// Response returned when a table is successfully updated.
///
/// The table metadata JSON is returned in the metadata field. The corresponding file location
/// of table metadata must be returned in the metadata-location field. Clients can check whether
/// metadata has changed by comparing metadata locations.
pub struct CommitTableResponse {
    /// Location of the updated table metadata file
    pub metadata_location: String,
    /// The table's updated metadata
    pub metadata: TableMetadata,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
/// Request to register a table using an existing metadata file location.
pub struct RegisterTableRequest {
    /// Name of the table to register
    pub name: String,
    /// Location of the metadata file for the table
    pub metadata_location: String,
    /// Whether to overwrite table metadata if the table already exists
    pub overwrite: Option<bool>,
}

#[cfg(test)]
mod tests {
    use iceberg::FieldLabels;

    use super::*;

    #[test]
    fn test_unregister_table_result_serde() {
        let loaded: LoadTableResult =
            serde_json::from_str(include_str!("../testdata/load_table_response.json")).unwrap();
        let result = UnregisterTableResult {
            metadata_location: loaded.metadata_location.unwrap(),
            metadata: loaded.metadata,
        };
        let value = serde_json::to_value(&result).unwrap();
        assert_eq!(value["metadata-location"], result.metadata_location);
        assert_eq!(
            value["metadata"],
            serde_json::to_value(&result.metadata).unwrap()
        );
        assert_eq!(
            serde_json::from_value::<UnregisterTableResult>(value.clone()).unwrap(),
            result
        );

        let mut missing_location = value;
        missing_location
            .as_object_mut()
            .unwrap()
            .remove("metadata-location");
        assert!(serde_json::from_value::<UnregisterTableResult>(missing_location).is_err());
    }

    #[test]
    fn test_namespace_response_serde() {
        let json = serde_json::json!({
            "namespace": ["nested", "ns"],
            "properties": {
                "key1": "value1",
                "key2": "value2"
            }
        });
        let ns_response: NamespaceResponse =
            serde_json::from_value(json.clone()).expect("Deserialization failed");
        assert_eq!(ns_response, NamespaceResponse {
            namespace: NamespaceIdent::from_vec(vec!["nested".to_string(), "ns".to_string()])
                .unwrap(),
            properties: HashMap::from([
                ("key1".to_string(), "value1".to_string()),
                ("key2".to_string(), "value2".to_string()),
            ]),
        });
        assert_eq!(
            serde_json::to_value(&ns_response).expect("Serialization failed"),
            json
        );

        // Without properties
        let json_no_props = serde_json::json!({
            "namespace": ["db", "schema"]
        });
        let ns_response_no_props: NamespaceResponse =
            serde_json::from_value(json_no_props.clone()).expect("Deserialization failed");
        assert_eq!(ns_response_no_props, NamespaceResponse {
            namespace: NamespaceIdent::from_vec(vec!["db".to_string(), "schema".to_string()])
                .unwrap(),
            properties: HashMap::new(),
        });
        assert_eq!(
            serde_json::to_value(&ns_response_no_props).expect("Serialization failed"),
            json_no_props
        );
    }

    fn test_create_table_request_schema() -> Schema {
        serde_json::from_value(serde_json::json!({
            "type": "struct",
            "schema-id": 1,
            "fields": [
                {
                    "id": 1,
                    "name": "foo",
                    "required": false,
                    "type": "string"
                },
                {
                    "id": 2,
                    "name": "bar",
                    "required": true,
                    "type": "int"
                }
            ],
            "identifier-field-ids": [2]
        }))
        .expect("Failed to deserialize test schema")
    }

    #[test]
    fn test_create_table_request_minimal_serialization() {
        let request = CreateTableRequest {
            name: "tbl1".to_string(),
            location: None,
            schema: test_create_table_request_schema(),
            partition_spec: None,
            write_order: None,
            stage_create: None,
            properties: HashMap::new(),
        };

        let serialized = serde_json::to_value(&request).expect("Serialization failed");
        let object = serialized.as_object().expect("Expected a JSON object");
        assert!(object.contains_key("name"));
        assert!(object.contains_key("schema"));
        assert!(!object.contains_key("location"));
        assert!(!object.contains_key("partition-spec"));
        assert!(!object.contains_key("write-order"));
        assert!(!object.contains_key("stage-create"));
        assert!(!object.contains_key("properties"));
    }

    #[test]
    fn test_create_table_request_full_serialization() {
        let request: CreateTableRequest = serde_json::from_value(serde_json::json!({
            "name": "tbl1",
            "location": "s3://warehouse/tbl1",
            "schema": test_create_table_request_schema(),
            "partition-spec": {
                "spec-id": 1,
                "fields": [
                    {
                        "source-id": 2,
                        "field-id": 1000,
                        "name": "bar",
                        "transform": "identity"
                    }
                ]
            },
            "write-order": {
                "order-id": 1,
                "fields": [
                    {
                        "transform": "identity",
                        "source-id": 2,
                        "direction": "asc",
                        "null-order": "nulls-first"
                    }
                ]
            },
            "stage-create": true,
            "properties": {
                "owner": "test"
            }
        }))
        .expect("Deserialization failed");

        let serialized = serde_json::to_value(&request).expect("Serialization failed");
        let object = serialized.as_object().expect("Expected a JSON object");
        assert_eq!(
            object.get("location"),
            Some(&serde_json::json!("s3://warehouse/tbl1"))
        );
        assert!(object.contains_key("partition-spec"));
        assert!(object.contains_key("write-order"));
        assert_eq!(object.get("stage-create"), Some(&serde_json::json!(true)));
        assert!(object.contains_key("properties"));
    }

    #[test]
    fn test_create_table_request_deserialize_explicit_nulls() {
        let request: CreateTableRequest = serde_json::from_value(serde_json::json!({
            "name": "tbl1",
            "location": null,
            "schema": test_create_table_request_schema(),
            "partition-spec": null,
            "write-order": null,
            "stage-create": null
        }))
        .expect("Deserialization failed");

        assert_eq!(request.name, "tbl1");
        assert_eq!(request.location, None);
        assert_eq!(request.partition_spec, None);
        assert_eq!(request.write_order, None);
        assert_eq!(request.stage_create, None);
        assert!(request.properties.is_empty());
    }

    #[test]
    fn config_parses_advertised_endpoints() {
        let json = r#"{"overrides":{},"defaults":{},
            "endpoints":["GET /v1/{prefix}/namespaces","POST /v1/{prefix}/namespaces/{namespace}/tables"]}"#;
        let config: CatalogConfig = serde_json::from_str(json).unwrap();
        let endpoints = config.endpoints.expect("endpoints should be present");
        assert_eq!(endpoints.len(), 2);
        assert!(endpoints.contains(&"GET /v1/{prefix}/namespaces".parse().unwrap()));
    }

    #[test]
    fn config_without_endpoints_field_deserializes_to_none() {
        // `Option<Vec<Endpoint>>` defaults to `None` for a missing field without
        // an explicit `#[serde(default)]`.
        let config: CatalogConfig =
            serde_json::from_str(r#"{"overrides":{},"defaults":{}}"#).unwrap();
        assert!(config.endpoints.is_none());
    }

    #[test]
    fn malformed_endpoint_fails_config_parse() {
        // A single malformed endpoint string fails the whole config parse,
        // matching the Java reference (`ConfigResponseParser` rejects it rather
        // than silently dropping it).
        let json = r#"{"overrides":{},"defaults":{},"endpoints":["GET_v1/namespaces"]}"#;
        assert!(serde_json::from_str::<CatalogConfig>(json).is_err());
    }

    fn load_table_result_json() -> serde_json::Value {
        serde_json::from_str(include_str!("../testdata/load_table_response.json")).unwrap()
    }

    #[test]
    fn load_table_result_round_trips_labels() {
        let labels_json = serde_json::json!({
            "object-labels": {"owner": "finance"},
            "fields": [{"field-id": 1, "labels": {"classification": "pii"}}]
        });
        let mut json = load_table_result_json();
        json["labels"] = labels_json.clone();

        let result: LoadTableResult = serde_json::from_value(json).unwrap();
        assert_eq!(
            result.labels,
            Some(Labels {
                object_labels: HashMap::from([("owner".to_string(), "finance".to_string())]),
                fields: vec![FieldLabels {
                    field_id: 1,
                    labels: HashMap::from([("classification".to_string(), "pii".to_string())]),
                }],
            })
        );
        assert_eq!(
            serde_json::to_value(&result).unwrap()["labels"],
            labels_json
        );
    }

    #[test]
    fn load_table_result_omits_absent_labels_and_read_restrictions() {
        let mut null_labels = load_table_result_json();
        null_labels["labels"] = serde_json::Value::Null;
        let mut null_restrictions = load_table_result_json();
        null_restrictions["read-restrictions"] = serde_json::Value::Null;

        for json in [load_table_result_json(), null_labels, null_restrictions] {
            let result: LoadTableResult = serde_json::from_value(json).unwrap();
            assert_eq!(result.labels, None);
            assert_eq!(result.read_restrictions, None);
            let serialized = serde_json::to_value(&result)
                .unwrap()
                .as_object()
                .unwrap()
                .clone();
            assert!(!serialized.contains_key("labels"));
            assert!(!serialized.contains_key("read-restrictions"));
        }
    }
}
