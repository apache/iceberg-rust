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
use std::fmt::Debug;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use anyhow::anyhow;
use async_trait::async_trait;
use aws_sdk_glue::config::interceptors::BeforeTransmitInterceptorContextRef;
use aws_sdk_glue::config::{ConfigBag, Intercept, RuntimeComponents};
use aws_sdk_glue::error::SdkError;
use aws_sdk_glue::operation::create_table::CreateTableError;
use aws_sdk_glue::operation::update_table::UpdateTableError;
use aws_sdk_glue::types::TableInput;
use iceberg::encryption::kms::{KeyManagementClient, KmsClientFactory};
use iceberg::io::{
    FileIO, FileIOBuilder, S3_ACCESS_KEY_ID, S3_ENDPOINT, S3_REGION, S3_SECRET_ACCESS_KEY,
    S3_SESSION_TOKEN, StorageFactory,
};
use iceberg::spec::{TableMetadata, TableMetadataBuilder};
use iceberg::table::Table;
use iceberg::{
    Catalog, CatalogBuilder, Error, ErrorKind, MetadataLocation, Namespace, NamespaceIdent, Result,
    Runtime, TableCommit, TableCreation, TableIdent, delete_removed_metadata_files,
};
use iceberg_property_macro::Properties;
use iceberg_storage_opendal::OpenDalStorageFactory;

use crate::error::{from_aws_build_error, from_aws_sdk_error};
use crate::utils::{
    convert_to_database, convert_to_glue_table, convert_to_namespace, create_sdk_config,
    get_default_table_location, get_metadata_location, is_iceberg_table, validate_namespace,
};
use crate::{
    AWS_ACCESS_KEY_ID, AWS_REGION_NAME, AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN, with_catalog_id,
};

/// Glue catalog URI
pub const GLUE_CATALOG_PROP_URI: &str = "uri";
/// Glue catalog id
pub const GLUE_CATALOG_PROP_CATALOG_ID: &str = "catalog_id";
/// Glue catalog warehouse location
pub const GLUE_CATALOG_PROP_WAREHOUSE: &str = "warehouse";

/// Builder for [`GlueCatalog`].
#[derive(Debug, Default)]
pub struct GlueCatalogBuilder {
    storage_factory: Option<Arc<dyn StorageFactory>>,
    kms_client_factory: Option<Arc<dyn KmsClientFactory>>,
    runtime: Option<Runtime>,
}

impl CatalogBuilder for GlueCatalogBuilder {
    type C = GlueCatalog;

    fn with_storage_factory(mut self, storage_factory: Arc<dyn StorageFactory>) -> Self {
        self.storage_factory = Some(storage_factory);
        self
    }

    fn with_kms_client_factory(mut self, kms_client_factory: Arc<dyn KmsClientFactory>) -> Self {
        self.kms_client_factory = Some(kms_client_factory);
        self
    }

    fn with_runtime(mut self, runtime: Runtime) -> Self {
        self.runtime = Some(runtime);
        self
    }

    fn load(
        self,
        name: impl Into<String>,
        props: HashMap<String, String>,
    ) -> impl Future<Output = Result<Self::C>> + Send {
        let name = name.into();

        async move {
            let catalog_properties = GlueCatalogProperties::from_properties(&props)?;
            if catalog_properties.warehouse.is_empty() {
                return Err(Error::new(
                    ErrorKind::DataInvalid,
                    "Catalog warehouse is required",
                ));
            }

            let runtime = match self.runtime {
                Some(rt) => rt,
                None => Runtime::try_current()?,
            };
            let kms_client = match self.kms_client_factory {
                Some(factory) => Some(factory.create_kms_client(&props).await?),
                None => None,
            };
            GlueCatalog::new(
                name,
                catalog_properties,
                props,
                self.storage_factory,
                runtime,
                kms_client,
            )
            .await
        }
    }
}

/// Glue catalog properties parsed from the `load` property map.
#[derive(Debug, Properties)]
pub(crate) struct GlueCatalogProperties {
    #[property(key = GLUE_CATALOG_PROP_URI, default = None)]
    uri: Option<String>,
    #[property(key = GLUE_CATALOG_PROP_CATALOG_ID, default = None)]
    catalog_id: Option<String>,
    #[property(key = GLUE_CATALOG_PROP_WAREHOUSE, default = "")]
    warehouse: String,
}

struct GlueClient(aws_sdk_glue::Client);

/// Glue Catalog
pub struct GlueCatalog {
    name: String,
    properties: GlueCatalogProperties,
    client: GlueClient,
    file_io: FileIO,
    runtime: Runtime,
    kms_client: Option<Arc<dyn KeyManagementClient>>,
}

impl Debug for GlueCatalog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GlueCatalog")
            .field("name", &self.name)
            .field("properties", &self.properties)
            .finish_non_exhaustive()
    }
}

impl GlueCatalog {
    /// Create a new glue catalog
    async fn new(
        name: String,
        properties: GlueCatalogProperties,
        props: HashMap<String, String>,
        storage_factory: Option<Arc<dyn StorageFactory>>,
        runtime: Runtime,
        kms_client: Option<Arc<dyn KeyManagementClient>>,
    ) -> Result<Self> {
        let sdk_config = create_sdk_config(&props, properties.uri.as_ref()).await;
        let mut file_io_props = props;
        if !file_io_props.contains_key(S3_ACCESS_KEY_ID)
            && let Some(access_key_id) = file_io_props.get(AWS_ACCESS_KEY_ID)
        {
            file_io_props.insert(S3_ACCESS_KEY_ID.to_string(), access_key_id.to_string());
        }
        if !file_io_props.contains_key(S3_SECRET_ACCESS_KEY)
            && let Some(secret_access_key) = file_io_props.get(AWS_SECRET_ACCESS_KEY)
        {
            file_io_props.insert(
                S3_SECRET_ACCESS_KEY.to_string(),
                secret_access_key.to_string(),
            );
        }
        if !file_io_props.contains_key(S3_REGION)
            && let Some(region) = file_io_props.get(AWS_REGION_NAME)
        {
            file_io_props.insert(S3_REGION.to_string(), region.to_string());
        }
        if !file_io_props.contains_key(S3_SESSION_TOKEN)
            && let Some(session_token) = file_io_props.get(AWS_SESSION_TOKEN)
        {
            file_io_props.insert(S3_SESSION_TOKEN.to_string(), session_token.to_string());
        }
        if !file_io_props.contains_key(S3_ENDPOINT)
            && let Some(aws_endpoint) = properties.uri.as_ref()
        {
            file_io_props.insert(S3_ENDPOINT.to_string(), aws_endpoint.to_string());
        }

        let client = aws_sdk_glue::Client::new(&sdk_config);

        // Use provided factory or default to OpenDalStorageFactory::S3
        let factory = storage_factory.unwrap_or_else(|| {
            Arc::new(OpenDalStorageFactory::S3 {
                customized_credential_load: None,
            })
        });
        let file_io = FileIOBuilder::new(factory)
            .with_props(file_io_props)
            .build();

        Ok(GlueCatalog {
            name,
            properties,
            client: GlueClient(client),
            file_io,
            runtime,
            kms_client,
        })
    }
    /// Get the catalogs `FileIO`
    pub fn file_io(&self) -> FileIO {
        self.file_io.clone()
    }

    /// Loads a table from the Glue Catalog along with its version_id for optimistic locking.
    ///
    /// # Returns
    /// A `Result` wrapping a tuple of (`Table`, `Option<String>`) where the String is the version_id
    /// from Glue that should be used for optimistic concurrency control when updating the table.
    ///
    /// # Errors
    /// This function may return an error in several scenarios, including:
    /// - Failure to validate the namespace.
    /// - Failure to retrieve the table from the Glue Catalog.
    /// - Absence of metadata location information in the table's properties.
    /// - Issues reading or deserializing the table's metadata file.
    async fn load_table_with_version_id(
        &self,
        table: &TableIdent,
    ) -> Result<(Table, Option<String>)> {
        let db_name = validate_namespace(table.namespace())?;
        let table_name = table.name();

        let builder = self
            .client
            .0
            .get_table()
            .database_name(&db_name)
            .name(table_name);
        let builder = with_catalog_id!(builder, self.properties);

        let glue_table_output = builder.send().await.map_err(from_aws_sdk_error)?;

        let glue_table = glue_table_output.table().ok_or_else(|| {
            Error::new(
                ErrorKind::TableNotFound,
                format!(
                    "Table object for database: {db_name} and table: {table_name} does not exist"
                ),
            )
        })?;

        let version_id = glue_table.version_id.clone();
        let metadata_location = get_metadata_location(&glue_table.parameters)?;

        let metadata = TableMetadata::read_from(&self.file_io, &metadata_location).await?;

        let mut builder = Table::builder()
            .file_io(self.file_io())
            .metadata_location(metadata_location)
            .metadata(metadata)
            .identifier(TableIdent::new(
                NamespaceIdent::new(db_name),
                table_name.to_owned(),
            ))
            .runtime(self.runtime.clone());
        if let Some(kms_client) = self.kms_client.clone() {
            builder = builder.kms_client(kms_client);
        }
        let table = builder.build()?;

        Ok((table, version_id))
    }

    /// Whether Glue applied the update that set the metadata location to
    /// `metadata_location`: the table's current metadata file is that one, or
    /// an earlier one recorded in the metadata log of a later commit.
    ///
    /// This is Iceberg Java's `checkCommitStatus` with a single check; the
    /// load itself uses the SDK's retries.
    async fn commit_status(&self, table: &TableIdent, metadata_location: &str) -> Result<bool> {
        let (table, _) = self.load_table_with_version_id(table).await?;
        Ok(table.metadata_location() == Some(metadata_location)
            || table
                .metadata()
                .metadata_log()
                .iter()
                .any(|entry| entry.metadata_file == metadata_location))
    }
}

/// Counts the attempts the SDK makes for one request, including its retries.
#[derive(Clone, Debug, Default)]
struct AttemptCounter(Arc<AtomicU32>);

impl AttemptCounter {
    fn get(&self) -> u32 {
        self.0.load(Ordering::SeqCst)
    }
}

impl Intercept for AttemptCounter {
    fn name(&self) -> &'static str {
        "IcebergGlueAttemptCounter"
    }

    fn read_before_attempt(
        &self,
        _context: &BeforeTransmitInterceptorContextRef<'_>,
        _runtime_components: &RuntimeComponents,
        _cfg: &mut ConfigBag,
    ) -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

/// How a Glue `UpdateTable` request failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum UpdateFailure {
    /// Glue rejected the request because the table changed since it was read.
    ConcurrentModification,
    /// Glue rejected the request because the table does not exist.
    EntityNotFound,
    /// Glue answered with another error.
    OtherServiceError,
    /// The SDK failed to build the request, so nothing was sent.
    NotSent,
    /// The request failed without an answer from Glue: it timed out, the
    /// connection failed, or the response could not be read.
    NoAnswer,
}

/// What a failure says about whether the update was applied.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Classified {
    /// Glue answered after a single attempt, so its answer is final: no
    /// check of the table follows. Whether the error is cleanable depends on
    /// the answer; see [`UpdateFailure::error`].
    Rejected,
    /// The update may have been applied; check the table to find out.
    CheckCommitStatus,
}

impl UpdateFailure {
    fn from_sdk_error(error: &SdkError<UpdateTableError>) -> Self {
        match error {
            SdkError::ConstructionFailure(_) => Self::NotSent,
            SdkError::ServiceError(service_error) => match service_error.err() {
                UpdateTableError::ConcurrentModificationException(_) => {
                    Self::ConcurrentModification
                }
                UpdateTableError::EntityNotFoundException(_) => Self::EntityNotFound,
                _ => Self::OtherServiceError,
            },
            _ => Self::NoAnswer,
        }
    }

    /// Classifies the failure of a request the SDK sent `attempts` times.
    ///
    /// The SDK retries timeouts and server errors. A retry of an update that
    /// was applied fails with a concurrent modification, because the table's
    /// version moved, so a rejection proves that nothing was applied only
    /// when the SDK made a single attempt. This is Iceberg Java's
    /// `GlueTableOperations` behavior, which uses a `RetryDetector`.
    fn classify(self, attempts: u32) -> Classified {
        match self {
            Self::NotSent => Classified::Rejected,
            Self::ConcurrentModification | Self::EntityNotFound if attempts <= 1 => {
                Classified::Rejected
            }
            // Another service error after one attempt is not checked: the
            // update is treated as possibly applied (see `error`), so its
            // files are kept. Iceberg Java deletes them for some of these
            // (AccessDenied, ValidationException, a 5xx it retries).
            Self::OtherServiceError if attempts <= 1 => Classified::Rejected,
            _ => Classified::CheckCommitStatus,
        }
    }

    /// The error for a failure classified as [`Classified::Rejected`], or one
    /// whose check found that the update was not applied.
    fn error(self, table: &TableIdent, cleanable: bool) -> Error {
        match self {
            Self::ConcurrentModification => Error::new(
                ErrorKind::CatalogCommitConflicts,
                format!("Commit failed for table: {table}"),
            )
            .with_retryable(true)
            .with_cleanable(cleanable),
            Self::EntityNotFound => Error::new(
                ErrorKind::TableNotFound,
                format!("Table {table} is not found"),
            )
            .with_cleanable(cleanable),
            Self::NotSent => Error::new(
                ErrorKind::Unexpected,
                format!("Operation failed for table: {table} for hitting aws sdk error"),
            )
            .with_cleanable(true),
            Self::OtherServiceError | Self::NoAnswer => Error::new(
                ErrorKind::Unexpected,
                format!("Operation failed for table: {table} for hitting aws sdk error"),
            ),
        }
    }

    /// The error after a check found that the table does not have the update.
    ///
    /// A retry of the request may still be in flight, so the update is not
    /// known to have failed and the error is not cleanable. A conflict stays
    /// retryable: every try of the request carries the same `VersionId`, which
    /// a conflict shows is stale, so none of them can be applied later, and a
    /// new commit is safe.
    fn error_after_status_check(self, table: &TableIdent) -> Error {
        match self {
            Self::ConcurrentModification | Self::EntityNotFound => self.error(table, false),
            _ => Error::new(
                ErrorKind::CommitStateUnknown,
                format!(
                    "Commit to table {table} failed without an answer from Glue, and the table \
                     does not have it yet; the commit state is unknown"
                ),
            ),
        }
    }
}

#[async_trait]
impl Catalog for GlueCatalog {
    /// List namespaces from glue catalog.
    ///
    /// Glue doesn't support nested namespaces.
    /// We will return an empty list if parent is some.
    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> Result<Vec<NamespaceIdent>> {
        if parent.is_some() {
            return Ok(vec![]);
        }

        let mut database_list: Vec<NamespaceIdent> = Vec::new();
        let mut next_token: Option<String> = None;

        loop {
            let builder = match &next_token {
                Some(token) => self.client.0.get_databases().next_token(token),
                None => self.client.0.get_databases(),
            };
            let builder = with_catalog_id!(builder, self.properties);
            let resp = builder.send().await.map_err(from_aws_sdk_error)?;

            let dbs: Vec<NamespaceIdent> = resp
                .database_list()
                .iter()
                .map(|db| NamespaceIdent::new(db.name().to_string()))
                .collect();

            database_list.extend(dbs);

            next_token = resp.next_token().map(ToOwned::to_owned);
            if next_token.is_none() {
                break;
            }
        }

        Ok(database_list)
    }

    /// Creates a new namespace with the given identifier and properties.
    ///
    /// Attempts to create a namespace defined by the `namespace`
    /// parameter and configured with the specified `properties`.
    ///
    /// This function can return an error in the following situations:
    ///
    /// - Errors from `validate_namespace` if the namespace identifier does not
    /// meet validation criteria.
    /// - Errors from `convert_to_database` if the properties cannot be
    /// successfully converted into a database configuration.
    /// - Errors from the underlying database creation process, converted using
    /// `from_sdk_error`.
    async fn create_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> Result<Namespace> {
        if self.namespace_exists(namespace).await? {
            return Err(Error::new(
                ErrorKind::NamespaceAlreadyExists,
                format!("Namespace {namespace:?} already exists"),
            ));
        }

        let db_input = convert_to_database(namespace, &properties)?;

        let builder = self.client.0.create_database().database_input(db_input);
        let builder = with_catalog_id!(builder, self.properties);

        builder.send().await.map_err(from_aws_sdk_error)?;

        Ok(Namespace::with_properties(namespace.clone(), properties))
    }

    /// Retrieves a namespace by its identifier.
    ///
    /// Validates the given namespace identifier and then queries the
    /// underlying database client to fetch the corresponding namespace data.
    /// Constructs a `Namespace` object with the retrieved data and returns it.
    ///
    /// This function can return an error in any of the following situations:
    /// - If the provided namespace identifier fails validation checks
    /// - If there is an error querying the database, returned by
    /// `from_sdk_error`.
    async fn get_namespace(&self, namespace: &NamespaceIdent) -> Result<Namespace> {
        let db_name = validate_namespace(namespace)?;

        let builder = self.client.0.get_database().name(&db_name);
        let builder = with_catalog_id!(builder, self.properties);

        let resp = builder.send().await.map_err(|err| {
            if err
                .as_service_error()
                .map(|e| e.is_entity_not_found_exception())
                == Some(true)
            {
                return Error::new(
                    ErrorKind::NamespaceNotFound,
                    format!("Namespace {namespace:?} does not exist"),
                );
            }
            from_aws_sdk_error(err)
        })?;

        match resp.database() {
            Some(db) => {
                let namespace = convert_to_namespace(db);
                Ok(namespace)
            }
            None => Err(Error::new(
                ErrorKind::NamespaceNotFound,
                format!("Database with name: {db_name} does not exist"),
            )),
        }
    }

    /// Checks if a namespace exists within the Glue Catalog.
    ///
    /// Validates the namespace identifier by querying the Glue Catalog
    /// to determine if the specified namespace (database) exists.
    ///
    /// # Returns
    /// A `Result<bool>` indicating the outcome of the check:
    /// - `Ok(true)` if the namespace exists.
    /// - `Ok(false)` if the namespace does not exist, identified by a specific
    /// `EntityNotFoundException` variant.
    /// - `Err(...)` if an error occurs during validation or the Glue Catalog
    /// query, with the error encapsulating the issue.
    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> Result<bool> {
        let db_name = validate_namespace(namespace)?;

        let builder = self.client.0.get_database().name(&db_name);
        let builder = with_catalog_id!(builder, self.properties);

        let resp = builder.send().await;

        match resp {
            Ok(_) => Ok(true),
            Err(err) => {
                if err
                    .as_service_error()
                    .map(|e| e.is_entity_not_found_exception())
                    == Some(true)
                {
                    return Ok(false);
                }
                Err(from_aws_sdk_error(err))
            }
        }
    }

    /// Asynchronously updates properties of an existing namespace.
    ///
    /// Converts the given namespace identifier and properties into a database
    /// representation and then attempts to update the corresponding namespace
    /// in the Glue Catalog.
    ///
    /// # Returns
    /// Returns `Ok(())` if the namespace update is successful. If the
    /// namespace cannot be updated due to missing information or an error
    /// during the update process, an `Err(...)` is returned.
    async fn update_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> Result<()> {
        if !self.namespace_exists(namespace).await? {
            return Err(Error::new(
                ErrorKind::NamespaceNotFound,
                format!("Namespace {namespace:?} does not exist"),
            ));
        }

        let db_name = validate_namespace(namespace)?;
        let db_input = convert_to_database(namespace, &properties)?;

        let builder = self
            .client
            .0
            .update_database()
            .name(&db_name)
            .database_input(db_input);
        let builder = with_catalog_id!(builder, self.properties);

        builder.send().await.map_err(from_aws_sdk_error)?;

        Ok(())
    }

    /// Asynchronously drops a namespace from the Glue Catalog.
    ///
    /// Checks if the namespace is empty. If it still contains tables the
    /// namespace will not be dropped, but an error is returned instead.
    ///
    /// # Returns
    /// A `Result<()>` indicating the outcome:
    /// - `Ok(())` signifies successful namespace deletion.
    /// - `Err(...)` signifies failure to drop the namespace due to validation
    /// errors, connectivity issues, or Glue Catalog constraints.
    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> Result<()> {
        if !self.namespace_exists(namespace).await? {
            return Err(Error::new(
                ErrorKind::NamespaceNotFound,
                format!("Namespace {namespace:?} does not exist"),
            ));
        }

        let db_name = validate_namespace(namespace)?;

        // Check for ANY Glue table in the database, not just Iceberg tables.
        // Glue's `delete_database` will fail if any table (Iceberg or not) is
        // still present, and `list_tables` only returns Iceberg tables, so we
        // query Glue directly here.
        let builder = self
            .client
            .0
            .get_tables()
            .database_name(&db_name)
            .max_results(1);
        let builder = with_catalog_id!(builder, self.properties);
        let resp = builder.send().await.map_err(from_aws_sdk_error)?;

        if !resp.table_list().is_empty() {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                format!("Database with name: {} is not empty", db_name),
            ));
        }

        let builder = self.client.0.delete_database().name(db_name);
        let builder = with_catalog_id!(builder, self.properties);

        builder.send().await.map_err(from_aws_sdk_error)?;

        Ok(())
    }

    /// Asynchronously lists all Iceberg tables within a specified namespace.
    ///
    /// Glue databases may contain a mix of Iceberg and non-Iceberg tables
    /// (e.g. plain Hive tables). Only tables whose `table_type` parameter is
    /// set to `ICEBERG` (case-insensitive) are returned
    ///
    /// # Returns
    /// A `Result<Vec<TableIdent>>`, which is:
    /// - `Ok(vec![...])` containing a vector of `TableIdent` instances, each
    /// representing an Iceberg table within the specified namespace.
    /// - `Err(...)` if an error occurs during namespace validation or while
    /// querying the database.
    async fn list_tables(&self, namespace: &NamespaceIdent) -> Result<Vec<TableIdent>> {
        let db_name = validate_namespace(namespace)?;

        let mut table_list: Vec<TableIdent> = Vec::new();
        let mut next_token: Option<String> = None;

        loop {
            let builder = match &next_token {
                Some(token) => self
                    .client
                    .0
                    .get_tables()
                    .database_name(&db_name)
                    .next_token(token),
                None => self.client.0.get_tables().database_name(&db_name),
            };
            let builder = with_catalog_id!(builder, self.properties);
            let resp = builder.send().await.map_err(from_aws_sdk_error)?;

            let tables: Vec<_> = resp
                .table_list()
                .iter()
                .filter(|tbl| is_iceberg_table(&tbl.parameters))
                .map(|tbl| TableIdent::new(namespace.clone(), tbl.name().to_string()))
                .collect();

            table_list.extend(tables);

            next_token = resp.next_token().map(ToOwned::to_owned);
            if next_token.is_none() {
                break;
            }
        }

        Ok(table_list)
    }

    /// Creates a new table within a specified namespace using the provided
    /// table creation settings.
    ///
    /// # Returns
    /// A `Result` wrapping a `Table` object representing the newly created
    /// table.
    ///
    /// # Errors
    /// This function may return an error in several cases, including invalid
    /// namespace identifiers, failure to determine a default storage location,
    /// issues generating or writing table metadata, and errors communicating
    /// with the Glue Catalog.
    async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        mut creation: TableCreation,
    ) -> Result<Table> {
        let db_name = validate_namespace(namespace)?;
        let table_name = creation.name.clone();

        if creation.location.is_none() {
            let ns = self.get_namespace(namespace).await?;
            let location =
                get_default_table_location(&ns, &db_name, &table_name, &self.properties.warehouse);
            creation.location = Some(location);
        }
        let metadata = TableMetadataBuilder::from_table_creation(creation)?
            .build()?
            .metadata;
        let metadata_location = MetadataLocation::try_new_with_metadata(&metadata)?;

        metadata.write_to(&self.file_io, &metadata_location).await?;

        let metadata_location_str = metadata_location.to_string();
        let glue_table = convert_to_glue_table(
            &table_name,
            metadata_location_str.clone(),
            &metadata,
            metadata.properties(),
            None,
        )?;

        let builder = self
            .client
            .0
            .create_table()
            .database_name(&db_name)
            .table_input(glue_table);
        let builder = with_catalog_id!(builder, self.properties);

        builder.send().await.map_err(from_aws_sdk_error)?;

        let mut builder = Table::builder()
            .file_io(self.file_io())
            .metadata_location(metadata_location_str)
            .metadata(metadata)
            .identifier(TableIdent::new(NamespaceIdent::new(db_name), table_name))
            .runtime(self.runtime.clone());
        if let Some(kms_client) = self.kms_client.clone() {
            builder = builder.kms_client(kms_client);
        }
        builder.build()
    }

    /// Loads a table from the Glue Catalog and constructs a `Table` object
    /// based on its metadata.
    ///
    /// # Returns
    /// A `Result` wrapping a `Table` object that represents the loaded table.
    ///
    /// # Errors
    /// This function may return an error in several scenarios, including:
    /// - Failure to validate the namespace.
    /// - Failure to retrieve the table from the Glue Catalog.
    /// - Absence of metadata location information in the table's properties.
    /// - Issues reading or deserializing the table's metadata file.
    async fn load_table(&self, table: &TableIdent) -> Result<Table> {
        let (table, _) = self.load_table_with_version_id(table).await?;
        Ok(table)
    }

    /// Asynchronously drops a table from the database.
    ///
    /// # Errors
    /// Returns an error if:
    /// - The namespace provided in `table` cannot be validated
    /// or does not exist.
    /// - The underlying database client encounters an error while
    /// attempting to drop the table. This includes scenarios where
    /// the table does not exist.
    /// - Any network or communication error occurs with the database backend.
    async fn drop_table(&self, table: &TableIdent) -> Result<()> {
        let db_name = validate_namespace(table.namespace())?;
        let table_name = table.name();

        let builder = self
            .client
            .0
            .delete_table()
            .database_name(&db_name)
            .name(table_name);
        let builder = with_catalog_id!(builder, self.properties);

        builder.send().await.map_err(from_aws_sdk_error)?;

        Ok(())
    }

    async fn purge_table(&self, table: &TableIdent) -> Result<()> {
        let table_info = self.load_table(table).await?;
        self.drop_table(table).await?;
        iceberg::drop_table_data(&table_info).await
    }

    /// Asynchronously checks the existence of a specified table
    /// in the database.
    ///
    /// # Returns
    /// - `Ok(true)` if the table exists in the database.
    /// - `Ok(false)` if the table does not exist in the database.
    /// - `Err(...)` if an error occurs during the process
    async fn table_exists(&self, table: &TableIdent) -> Result<bool> {
        let db_name = validate_namespace(table.namespace())?;
        let table_name = table.name();

        let builder = self
            .client
            .0
            .get_table()
            .database_name(&db_name)
            .name(table_name);
        let builder = with_catalog_id!(builder, self.properties);

        let resp = builder.send().await;

        match resp {
            Ok(_) => Ok(true),
            Err(err) => {
                if err
                    .as_service_error()
                    .map(|e| e.is_entity_not_found_exception())
                    == Some(true)
                {
                    return Ok(false);
                }
                Err(from_aws_sdk_error(err))
            }
        }
    }

    /// Asynchronously renames a table within the database
    /// or moves it between namespaces (databases).
    ///
    /// # Returns
    /// - `Ok(())` on successful rename or move of the table.
    /// - `Err(...)` if an error occurs during the process.
    async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> Result<()> {
        let src_db_name = validate_namespace(src.namespace())?;
        let dest_db_name = validate_namespace(dest.namespace())?;

        let src_table_name = src.name();
        let dest_table_name = dest.name();

        let builder = self
            .client
            .0
            .get_table()
            .database_name(&src_db_name)
            .name(src_table_name);
        let builder = with_catalog_id!(builder, self.properties);

        let glue_table_output = builder.send().await.map_err(from_aws_sdk_error)?;

        match glue_table_output.table() {
            None => Err(Error::new(
                ErrorKind::TableNotFound,
                format!(
                    "'Table' object for database: {src_db_name} and table: {src_table_name} does not exist"
                ),
            )),
            Some(table) => {
                let rename_table_input = TableInput::builder()
                    .name(dest_table_name)
                    .set_parameters(table.parameters.clone())
                    .set_storage_descriptor(table.storage_descriptor.clone())
                    .set_table_type(table.table_type.clone())
                    .set_description(table.description.clone())
                    .build()
                    .map_err(from_aws_build_error)?;

                let builder = self
                    .client
                    .0
                    .create_table()
                    .database_name(&dest_db_name)
                    .table_input(rename_table_input);
                let builder = with_catalog_id!(builder, self.properties);

                builder.send().await.map_err(from_aws_sdk_error)?;

                let drop_src_table_result = self.drop_table(src).await;

                match drop_src_table_result {
                    Ok(_) => Ok(()),
                    Err(_) => {
                        let err_msg_src_table =
                            format!("Failed to drop old table {src_db_name}.{src_table_name}.");

                        let drop_dest_table_result = self.drop_table(dest).await;

                        match drop_dest_table_result {
                            Ok(_) => Err(Error::new(
                                ErrorKind::Unexpected,
                                format!(
                                    "{err_msg_src_table} Rolled back table creation for {dest_db_name}.{dest_table_name}."
                                ),
                            )),
                            Err(_) => Err(Error::new(
                                ErrorKind::Unexpected,
                                format!(
                                    "{err_msg_src_table} Failed to roll back table creation for {dest_db_name}.{dest_table_name}. Please clean up manually."
                                ),
                            )),
                        }
                    }
                }
            }
        }
    }

    /// registers an existing table into the Glue Catalog.
    ///
    /// Converts the provided table identifier and metadata location into a
    /// Glue-compatible table representation, and attempts to create the
    /// corresponding table in the Glue Catalog.
    ///
    /// # Returns
    /// Returns `Ok(Table)` if the table is successfully registered and loaded.
    /// If the registration fails due to validation issues, existing table conflicts,
    /// metadata problems, or errors during the registration or loading process,
    /// an `Err(...)` is returned.
    async fn register_table(
        &self,
        table_ident: &TableIdent,
        metadata_location: String,
    ) -> Result<Table> {
        let db_name = validate_namespace(table_ident.namespace())?;
        let table_name = table_ident.name();
        let metadata = TableMetadata::read_from(&self.file_io, &metadata_location).await?;

        let table_input = convert_to_glue_table(
            table_name,
            metadata_location.clone(),
            &metadata,
            metadata.properties(),
            None,
        )?;

        let builder = self
            .client
            .0
            .create_table()
            .database_name(&db_name)
            .table_input(table_input);
        let builder = with_catalog_id!(builder, self.properties);

        builder.send().await.map_err(|e| {
            let error = e.into_service_error();
            match error {
                CreateTableError::EntityNotFoundException(_) => Error::new(
                    ErrorKind::NamespaceNotFound,
                    format!("Database {db_name} does not exist"),
                ),
                CreateTableError::AlreadyExistsException(_) => Error::new(
                    ErrorKind::TableAlreadyExists,
                    format!("Table {table_ident} already exists"),
                ),
                _ => Error::new(
                    ErrorKind::Unexpected,
                    format!("Failed to register table {table_ident} due to AWS SDK error"),
                ),
            }
            .with_source(anyhow!("aws sdk error: {error:?}"))
        })?;

        let mut builder = Table::builder()
            .identifier(table_ident.clone())
            .metadata_location(metadata_location)
            .metadata(metadata)
            .file_io(self.file_io())
            .runtime(self.runtime.clone());
        if let Some(kms_client) = self.kms_client.clone() {
            builder = builder.kms_client(kms_client);
        }
        Ok(builder.build()?)
    }

    async fn update_table(&self, commit: TableCommit) -> Result<Table> {
        let table_ident = commit.identifier().clone();
        // Nothing changes in Glue until the update below, so an error up to it
        // means the commit was not applied.
        let (builder, base_metadata, staged_table, staged_metadata_location) = async {
            let table_namespace = validate_namespace(table_ident.namespace())?;

            let (current_table, current_version_id) =
                self.load_table_with_version_id(&table_ident).await?;
            let current_metadata_location = current_table.metadata_location_result()?.to_string();
            let base_metadata = current_table.metadata_ref();

            let staged_table = commit.apply(current_table)?;
            let staged_metadata_location =
                MetadataLocation::from_str(staged_table.metadata_location_result()?)?;

            // Write new metadata
            staged_table
                .metadata()
                .write_to(staged_table.file_io(), &staged_metadata_location)
                .await?;

            // Persist staged table to Glue with optimistic locking
            let mut builder = self
                .client
                .0
                .update_table()
                .database_name(table_namespace)
                .set_skip_archive(Some(true)) // todo make this configurable
                .table_input(convert_to_glue_table(
                    table_ident.name(),
                    staged_metadata_location.to_string(),
                    staged_table.metadata(),
                    staged_table.metadata().properties(),
                    Some(current_metadata_location),
                )?);

            // Add VersionId for optimistic locking
            if let Some(version_id) = current_version_id {
                builder = builder.version_id(version_id);
            }

            let builder = with_catalog_id!(builder, self.properties);
            Ok::<_, Error>((
                builder,
                base_metadata,
                staged_table,
                staged_metadata_location.to_string(),
            ))
        }
        .await
        .map_err(|error| error.with_cleanable(true))?;

        let attempts = AttemptCounter::default();
        if let Err(error) = builder
            .customize()
            .interceptor(attempts.clone())
            .send()
            .await
        {
            let failure = UpdateFailure::from_sdk_error(&error);
            let source = anyhow!("aws sdk error: {:?}", error.into_service_error());
            let error = match failure.classify(attempts.get()) {
                Classified::Rejected => failure.error(&table_ident, true),
                Classified::CheckCommitStatus => {
                    match self
                        .commit_status(&table_ident, &staged_metadata_location)
                        .await
                    {
                        Ok(true) => {
                            tracing::warn!(
                                table = %table_ident,
                                "Glue update failed after the SDK retried it, but it was applied"
                            );
                            delete_removed_metadata_files(
                                staged_table.file_io(),
                                &base_metadata,
                                staged_table.metadata(),
                            )
                            .await;
                            return Ok(staged_table);
                        }
                        Ok(false) => failure.error_after_status_check(&table_ident),
                        Err(check_error) => Error::new(
                            ErrorKind::CommitStateUnknown,
                            format!(
                                "Commit to table {table_ident} failed, and checking whether it \
                                 was applied failed too: {check_error}"
                            ),
                        ),
                    }
                }
            };
            return Err(error.with_source(source));
        }

        delete_removed_metadata_files(
            staged_table.file_io(),
            &base_metadata,
            staged_table.metadata(),
        )
        .await;

        Ok(staged_table)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;

    #[test]
    fn test_update_failure_classification() {
        use Classified::{CheckCommitStatus, Rejected};
        use UpdateFailure::*;

        for (failure, attempts, expected) in [
            (NotSent, 0, Rejected),
            (ConcurrentModification, 1, Rejected),
            (EntityNotFound, 1, Rejected),
            (OtherServiceError, 1, Rejected),
            (NoAnswer, 1, CheckCommitStatus),
            // After an SDK retry, a rejection may answer a retry of an update
            // that the first attempt applied.
            (ConcurrentModification, 2, CheckCommitStatus),
            (EntityNotFound, 3, CheckCommitStatus),
            (OtherServiceError, 2, CheckCommitStatus),
            (NoAnswer, 3, CheckCommitStatus),
        ] {
            assert_eq!(
                failure.classify(attempts),
                expected,
                "{failure:?} after {attempts} attempts"
            );
        }
    }

    #[test]
    fn test_update_failure_errors() {
        use UpdateFailure::*;
        let table = TableIdent::from_strs(["db", "t"]).unwrap();
        let flags = |error: Error| (error.kind(), error.retryable(), error.cleanable());

        // Rejected after one attempt.
        assert_eq!(
            flags(ConcurrentModification.error(&table, true)),
            (ErrorKind::CatalogCommitConflicts, true, true)
        );
        assert_eq!(
            flags(EntityNotFound.error(&table, true)),
            (ErrorKind::TableNotFound, false, true)
        );
        assert_eq!(
            flags(NotSent.error(&table, true)),
            (ErrorKind::Unexpected, false, true)
        );
        assert_eq!(
            flags(OtherServiceError.error(&table, true)),
            (ErrorKind::Unexpected, false, false)
        );

        // The table does not have the update after a retried or unanswered
        // request: nothing is cleanable, and a conflict is still retryable.
        assert_eq!(
            flags(ConcurrentModification.error_after_status_check(&table)),
            (ErrorKind::CatalogCommitConflicts, true, false)
        );
        assert_eq!(
            flags(EntityNotFound.error_after_status_check(&table)),
            (ErrorKind::TableNotFound, false, false)
        );
        for failure in [OtherServiceError, NoAnswer] {
            assert_eq!(
                flags(failure.error_after_status_check(&table)),
                (ErrorKind::CommitStateUnknown, false, false)
            );
        }
    }

    /// The counter sees the SDK's own retries: a request to an endpoint that
    /// does not answer is attempted as many times as the retry config allows.
    #[tokio::test]
    async fn test_attempt_counter_counts_sdk_retries() {
        use aws_sdk_glue::config::retry::RetryConfig;
        use aws_sdk_glue::config::timeout::TimeoutConfig;
        use aws_sdk_glue::config::{BehaviorVersion, Credentials, Region};

        let config = aws_sdk_glue::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .credentials_provider(Credentials::new("id", "secret", None, None, "test"))
            // Nothing listens on this port, so every attempt fails to connect.
            .endpoint_url("http://127.0.0.1:1")
            .retry_config(
                RetryConfig::standard()
                    .with_max_attempts(3)
                    .with_initial_backoff(std::time::Duration::from_millis(1)),
            )
            .timeout_config(
                TimeoutConfig::builder()
                    .connect_timeout(std::time::Duration::from_millis(200))
                    .build(),
            )
            .build();
        let client = aws_sdk_glue::Client::from_conf(config);

        let attempts = AttemptCounter::default();
        let error = client
            .update_table()
            .database_name("db")
            .table_input(TableInput::builder().name("t").build().unwrap())
            .customize()
            .interceptor(attempts.clone())
            .send()
            .await
            .unwrap_err();

        assert_eq!(
            UpdateFailure::from_sdk_error(&error),
            UpdateFailure::NoAnswer
        );
        assert_eq!(attempts.get(), 3);
    }

    #[test]
    fn test_catalog_properties() {
        let properties = GlueCatalogProperties::from_properties(&HashMap::from([
            (
                GLUE_CATALOG_PROP_URI.to_string(),
                "http://localhost".to_string(),
            ),
            (
                GLUE_CATALOG_PROP_CATALOG_ID.to_string(),
                "catalog".to_string(),
            ),
            (
                GLUE_CATALOG_PROP_WAREHOUSE.to_string(),
                "s3://warehouse".to_string(),
            ),
        ]))
        .unwrap();

        assert_eq!(properties.uri.as_deref(), Some("http://localhost"));
        assert_eq!(properties.catalog_id.as_deref(), Some("catalog"));
        assert_eq!(properties.warehouse, "s3://warehouse");
    }

    #[test]
    fn test_catalog_properties_defaults() {
        let properties = GlueCatalogProperties::from_properties(&HashMap::new()).unwrap();

        assert_eq!(properties.uri, None);
        assert_eq!(properties.catalog_id, None);
        assert_eq!(properties.warehouse, "");
    }

    #[tokio::test]
    async fn test_load_rejects_missing_or_empty_warehouse() {
        for (case, props) in [
            ("missing", HashMap::new()),
            (
                "empty",
                HashMap::from([(GLUE_CATALOG_PROP_WAREHOUSE.to_string(), String::new())]),
            ),
        ] {
            let error = GlueCatalogBuilder::default()
                .load("glue", props)
                .await
                .unwrap_err();

            assert_eq!(
                (error.kind(), error.message()),
                (ErrorKind::DataInvalid, "Catalog warehouse is required"),
                "{case}"
            );
        }
    }

    #[tokio::test]
    async fn test_load_forwards_all_properties_to_kms_factory() {
        #[derive(Debug, Default)]
        struct RecordingKmsClientFactory(Mutex<HashMap<String, String>>);

        #[async_trait]
        impl KmsClientFactory for RecordingKmsClientFactory {
            async fn create_kms_client(
                &self,
                properties: &HashMap<String, String>,
            ) -> Result<Arc<dyn KeyManagementClient>> {
                *self.0.lock().unwrap() = properties.clone();
                Err(Error::new(
                    ErrorKind::Unexpected,
                    "KMS initialization failed",
                ))
            }
        }

        let properties = HashMap::from([
            (
                GLUE_CATALOG_PROP_URI.to_string(),
                "http://localhost".to_string(),
            ),
            (
                GLUE_CATALOG_PROP_CATALOG_ID.to_string(),
                "catalog".to_string(),
            ),
            (
                GLUE_CATALOG_PROP_WAREHOUSE.to_string(),
                "s3://warehouse".to_string(),
            ),
            (AWS_REGION_NAME.to_string(), "us-east-1".to_string()),
            ("custom.property".to_string(), "value".to_string()),
        ]);
        let factory = Arc::new(RecordingKmsClientFactory::default());
        let error = GlueCatalogBuilder::default()
            .with_kms_client_factory(factory.clone())
            .load("glue", properties.clone())
            .await
            .unwrap_err();

        assert_eq!(*factory.0.lock().unwrap(), properties);
        assert_eq!(
            (error.kind(), error.message()),
            (ErrorKind::Unexpected, "KMS initialization failed")
        );
    }
}
