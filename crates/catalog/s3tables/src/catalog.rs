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
use std::future::Future;
use std::str::FromStr;
use std::sync::Arc;

use async_trait::async_trait;
use aws_sdk_s3tables::operation::create_table::CreateTableOutput;
use aws_sdk_s3tables::operation::get_namespace::GetNamespaceOutput;
use aws_sdk_s3tables::operation::get_table::{GetTableError, GetTableOutput};
use aws_sdk_s3tables::operation::list_tables::ListTablesOutput;
use aws_sdk_s3tables::operation::update_table_metadata_location::UpdateTableMetadataLocationError;
use aws_sdk_s3tables::types::OpenTableFormat;
use iceberg::encryption::kms::{KeyManagementClient, KmsClientFactory};
use iceberg::io::{FileIO, FileIOBuilder, StorageFactory};
use iceberg::spec::{TableMetadata, TableMetadataBuilder};
use iceberg::table::Table;
use iceberg::{
    Catalog, CatalogBuilder, Error, ErrorKind, MetadataLocation, Namespace, NamespaceIdent, Result,
    Runtime, TableCommit, TableCreation, TableIdent, UpdateTableResult,
};
use iceberg_property_macro::Properties;
use iceberg_storage_opendal::OpenDalStorageFactory;

use crate::utils::{AttemptTracker, create_sdk_config, has_metadata_location};

/// S3Tables table bucket ARN property
pub const S3TABLES_CATALOG_PROP_TABLE_BUCKET_ARN: &str = "table_bucket_arn";
/// S3Tables endpoint URL property
pub const S3TABLES_CATALOG_PROP_ENDPOINT_URL: &str = "endpoint_url";

/// Builder for [`S3TablesCatalog`].
#[derive(Debug, Default)]
pub struct S3TablesCatalogBuilder {
    props: HashMap<String, String>,
    client: Option<aws_sdk_s3tables::Client>,
    storage_factory: Option<Arc<dyn StorageFactory>>,
    kms_client_factory: Option<Arc<dyn KmsClientFactory>>,
    runtime: Option<Runtime>,
}

/// Builder methods for [`S3TablesCatalog`].
impl S3TablesCatalogBuilder {
    /// Configure the catalog with a custom endpoint URL (useful for local testing/mocking).
    ///
    /// # Behavior with Properties
    ///
    /// If both this method and the `endpoint_url` property are provided during catalog loading,
    /// the property value will take precedence and overwrite the value set by this method.
    /// This follows the general pattern where properties specified in the `load()` method
    /// have higher priority than builder method configurations.
    pub fn with_endpoint_url(mut self, endpoint_url: impl Into<String>) -> Self {
        self.props.insert(
            S3TABLES_CATALOG_PROP_ENDPOINT_URL.to_string(),
            endpoint_url.into(),
        );
        self
    }

    /// Configure the catalog with a pre-built AWS SDK client.
    pub fn with_client(mut self, client: aws_sdk_s3tables::Client) -> Self {
        self.client = Some(client);
        self
    }

    /// Configure the catalog with a table bucket ARN.
    ///
    /// # Behavior with Properties
    ///
    /// If both this method and the `table_bucket_arn` property are provided during catalog loading,
    /// the property value will take precedence and overwrite the value set by this method.
    /// This follows the general pattern where properties specified in the `load()` method
    /// have higher priority than builder method configurations.
    pub fn with_table_bucket_arn(mut self, table_bucket_arn: impl Into<String>) -> Self {
        self.props.insert(
            S3TABLES_CATALOG_PROP_TABLE_BUCKET_ARN.to_string(),
            table_bucket_arn.into(),
        );
        self
    }
}

impl CatalogBuilder for S3TablesCatalogBuilder {
    type C = S3TablesCatalog;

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
        let catalog_name = name.into();

        async move {
            if catalog_name.trim().is_empty() {
                return Err(Error::new(
                    ErrorKind::DataInvalid,
                    "Catalog name cannot be empty",
                ));
            }

            let mut merged_props = self.props;
            merged_props.extend(props);
            let catalog_properties = S3TablesCatalogProperties::from_properties(&merged_props)?;

            let runtime = match self.runtime {
                Some(rt) => rt,
                None => Runtime::try_current()?,
            };
            let kms_client = match self.kms_client_factory {
                Some(factory) => Some(factory.create_kms_client(&merged_props).await?),
                None => None,
            };
            S3TablesCatalog::new(
                catalog_name,
                catalog_properties,
                merged_props,
                self.client,
                self.storage_factory,
                runtime,
                kms_client,
            )
            .await
        }
    }
}

fn parse_table_bucket_arn(value: &str) -> Result<String> {
    if value.is_empty() {
        return Err(Error::new(
            ErrorKind::DataInvalid,
            "Table bucket ARN is required",
        ));
    }
    Ok(value.to_string())
}

/// S3Tables catalog properties parsed from the builder and `load` property maps.
#[derive(Debug, Properties)]
pub(crate) struct S3TablesCatalogProperties {
    #[property(
        key = S3TABLES_CATALOG_PROP_TABLE_BUCKET_ARN,
        required,
        parse_with = parse_table_bucket_arn
    )]
    table_bucket_arn: String,
    #[property(key = S3TABLES_CATALOG_PROP_ENDPOINT_URL, default = None)]
    endpoint_url: Option<String>,
}

/// S3Tables catalog implementation.
pub struct S3TablesCatalog {
    name: String,
    properties: S3TablesCatalogProperties,
    s3tables_client: aws_sdk_s3tables::Client,
    file_io: FileIO,
    runtime: Runtime,
    kms_client: Option<Arc<dyn KeyManagementClient>>,
}

impl std::fmt::Debug for S3TablesCatalog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3TablesCatalog")
            .field("name", &self.name)
            .field("properties", &self.properties)
            .finish_non_exhaustive()
    }
}

impl S3TablesCatalog {
    /// Creates a new S3Tables catalog.
    async fn new(
        name: String,
        properties: S3TablesCatalogProperties,
        props: HashMap<String, String>,
        client: Option<aws_sdk_s3tables::Client>,
        storage_factory: Option<Arc<dyn StorageFactory>>,
        runtime: Runtime,
        kms_client: Option<Arc<dyn KeyManagementClient>>,
    ) -> Result<Self> {
        let s3tables_client = if let Some(client) = client {
            client
        } else {
            let aws_config = create_sdk_config(&props, properties.endpoint_url.clone()).await;
            aws_sdk_s3tables::Client::new(&aws_config)
        };

        // Use provided factory or default to OpenDalStorageFactory::S3
        let factory = storage_factory.unwrap_or_else(|| {
            Arc::new(OpenDalStorageFactory::S3 {
                customized_credential_load: None,
            })
        });
        let file_io = FileIOBuilder::new(factory).with_props(props).build();

        Ok(Self {
            name,
            properties,
            s3tables_client,
            file_io,
            runtime,
            kms_client,
        })
    }

    async fn load_table_with_version_token(
        &self,
        table_ident: &TableIdent,
    ) -> Result<(Table, String)> {
        let req = self
            .s3tables_client
            .get_table()
            .table_bucket_arn(self.properties.table_bucket_arn.clone())
            .namespace(table_ident.namespace().to_url_string())
            .name(table_ident.name());

        let resp = req.send().await.map_err(|err| {
            if err
                .as_service_error()
                .is_some_and(GetTableError::is_not_found_exception)
            {
                // S3 Tables GetTable API only reports that the resource was not found, and does not distinguish between namespaces and tables.
                // https://docs.aws.amazon.com/AmazonS3/latest/API/API_s3Buckets_GetTable.html#API_s3Buckets_GetTable_Errors
                Error::new(
                    ErrorKind::TableNotFound,
                    format!("Table {table_ident} is not found, either because the namespace or table did not exist"),
                )
                .with_source(err)
            } else {
                from_aws_sdk_error(err)
            }
        })?;

        // when a table is created, it's possible that the metadata location is not set.
        let metadata_location = resp.metadata_location().ok_or_else(|| {
            Error::new(
                ErrorKind::Unexpected,
                format!(
                    "Table {} does not have metadata location",
                    table_ident.name()
                ),
            )
        })?;
        let metadata = TableMetadata::read_from(&self.file_io, metadata_location).await?;

        let mut builder = Table::builder()
            .identifier(table_ident.clone())
            .metadata(metadata)
            .metadata_location(metadata_location)
            .file_io(self.file_io.clone())
            .runtime(self.runtime.clone());
        if let Some(kms_client) = self.kms_client.clone() {
            builder = builder.kms_client(kms_client);
        }
        let table = builder.build()?;
        Ok((table, resp.version_token))
    }
}

#[async_trait]
impl Catalog for S3TablesCatalog {
    /// List namespaces from s3tables catalog.
    ///
    /// S3Tables doesn't support nested namespaces. If parent is provided, it will
    /// return an empty list.
    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> Result<Vec<NamespaceIdent>> {
        if parent.is_some() {
            return Ok(vec![]);
        }

        let mut result = Vec::new();
        let mut continuation_token = None;
        loop {
            let mut req = self
                .s3tables_client
                .list_namespaces()
                .table_bucket_arn(self.properties.table_bucket_arn.clone());
            if let Some(token) = continuation_token {
                req = req.continuation_token(token);
            }
            let resp = req.send().await.map_err(from_aws_sdk_error)?;
            for ns in resp.namespaces() {
                result.push(NamespaceIdent::from_vec(ns.namespace().to_vec())?);
            }
            continuation_token = resp.continuation_token().map(|s| s.to_string());
            if continuation_token.is_none() {
                break;
            }
        }
        Ok(result)
    }

    /// Creates a new namespace with the given identifier and properties.
    ///
    /// Attempts to create a namespace defined by the `namespace`. The `properties`
    /// parameter is ignored.
    ///
    /// The following naming rules apply to namespaces:
    ///
    /// - Names must be between 3 (min) and 63 (max) characters long.
    /// - Names can consist only of lowercase letters, numbers, and underscores (_).
    /// - Names must begin and end with a letter or number.
    /// - Names must not contain hyphens (-) or periods (.).
    ///
    /// This function can return an error in the following situations:
    ///
    /// - Errors from the underlying database creation process, converted using
    /// `from_aws_sdk_error`.
    async fn create_namespace(
        &self,
        namespace: &NamespaceIdent,
        _properties: HashMap<String, String>,
    ) -> Result<Namespace> {
        if self.namespace_exists(namespace).await? {
            return Err(Error::new(
                ErrorKind::NamespaceAlreadyExists,
                format!("Namespace {namespace:?} already exists"),
            ));
        }

        let req = self
            .s3tables_client
            .create_namespace()
            .table_bucket_arn(self.properties.table_bucket_arn.clone())
            .namespace(namespace.to_url_string());
        req.send().await.map_err(from_aws_sdk_error)?;
        Ok(Namespace::with_properties(
            namespace.clone(),
            HashMap::new(),
        ))
    }

    /// Retrieves a namespace by its identifier.
    ///
    /// Validates the given namespace identifier and then queries the
    /// underlying database client to fetch the corresponding namespace data.
    /// Constructs a `Namespace` object with the retrieved data and returns it.
    ///
    /// This function can return an error in any of the following situations:
    /// - If there is an error querying the database, returned by
    /// `from_aws_sdk_error`.
    async fn get_namespace(&self, namespace: &NamespaceIdent) -> Result<Namespace> {
        if !self.namespace_exists(namespace).await? {
            return Err(Error::new(
                ErrorKind::NamespaceNotFound,
                format!("Namespace {namespace:?} does not exist"),
            ));
        }

        let req = self
            .s3tables_client
            .get_namespace()
            .table_bucket_arn(self.properties.table_bucket_arn.clone())
            .namespace(namespace.to_url_string());
        let resp: GetNamespaceOutput = req.send().await.map_err(from_aws_sdk_error)?;
        let properties = HashMap::new();
        Ok(Namespace::with_properties(
            NamespaceIdent::from_vec(resp.namespace().to_vec())?,
            properties,
        ))
    }

    /// Checks if a namespace exists within the s3tables catalog.
    ///
    /// Validates the namespace identifier by querying the s3tables catalog
    /// to determine if the specified namespace exists.
    ///
    /// # Returns
    /// A `Result<bool>` indicating the outcome of the check:
    /// - `Ok(true)` if the namespace exists.
    /// - `Ok(false)` if the namespace does not exist, identified by a specific
    /// `IsNotFoundException` variant.
    /// - `Err(...)` if an error occurs during validation or the s3tables catalog
    /// query, with the error encapsulating the issue.
    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> Result<bool> {
        let req = self
            .s3tables_client
            .get_namespace()
            .table_bucket_arn(self.properties.table_bucket_arn.clone())
            .namespace(namespace.to_url_string());
        match req.send().await {
            Ok(_) => Ok(true),
            Err(err) => {
                if err.as_service_error().map(|e| e.is_not_found_exception()) == Some(true) {
                    Ok(false)
                } else {
                    Err(from_aws_sdk_error(err))
                }
            }
        }
    }

    /// Updates the properties of an existing namespace.
    ///
    /// S3Tables doesn't support updating namespace properties, so this function
    /// will always return an error.
    async fn update_namespace(
        &self,
        _namespace: &NamespaceIdent,
        _properties: HashMap<String, String>,
    ) -> Result<()> {
        Err(Error::new(
            ErrorKind::FeatureUnsupported,
            "Update namespace is not supported for s3tables catalog",
        ))
    }

    /// Drops an existing namespace from the s3tables catalog.
    ///
    /// Validates the namespace identifier and then deletes the corresponding
    /// namespace from the s3tables catalog.
    ///
    /// This function can return an error in the following situations:
    /// - Errors from the underlying database deletion process, converted using
    /// `from_aws_sdk_error`.
    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> Result<()> {
        if !self.namespace_exists(namespace).await? {
            return Err(Error::new(
                ErrorKind::NamespaceNotFound,
                format!("Namespace {namespace:?} does not exist"),
            ));
        }

        let req = self
            .s3tables_client
            .delete_namespace()
            .table_bucket_arn(self.properties.table_bucket_arn.clone())
            .namespace(namespace.to_url_string());
        req.send().await.map_err(from_aws_sdk_error)?;
        Ok(())
    }

    /// Lists all tables within a given namespace.
    ///
    /// Retrieves all tables associated with the specified namespace and returns
    /// their identifiers.
    ///
    /// This function can return an error in the following situations:
    /// - Errors from the underlying database query process, converted using
    /// `from_aws_sdk_error`.
    async fn list_tables(&self, namespace: &NamespaceIdent) -> Result<Vec<TableIdent>> {
        let mut result = Vec::new();
        let mut continuation_token = None;
        loop {
            let mut req = self
                .s3tables_client
                .list_tables()
                .table_bucket_arn(self.properties.table_bucket_arn.clone())
                .namespace(namespace.to_url_string());
            if let Some(token) = continuation_token {
                req = req.continuation_token(token);
            }
            let resp: ListTablesOutput = req.send().await.map_err(from_aws_sdk_error)?;
            for table in resp.tables() {
                result.push(TableIdent::new(
                    NamespaceIdent::from_vec(table.namespace().to_vec())?,
                    table.name().to_string(),
                ));
            }
            continuation_token = resp.continuation_token().map(|s| s.to_string());
            if continuation_token.is_none() {
                break;
            }
        }
        Ok(result)
    }

    /// Creates a new table within a specified namespace.
    ///
    /// Attempts to create a table defined by the `creation` parameter. The metadata
    /// location is generated by the s3tables catalog, looks like:
    ///
    /// s3://{RANDOM WAREHOUSE LOCATION}/metadata/{VERSION}-{UUID}.metadata.json
    ///
    /// We have to get this random warehouse location after the table is created.
    ///
    /// This function can return an error in the following situations:
    /// - If the location of the table is set by user, identified by a specific
    /// `DataInvalid` variant.
    /// - Errors from the underlying database creation process, converted using
    /// `from_aws_sdk_error`.
    async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        mut creation: TableCreation,
    ) -> Result<Table> {
        // Reject before the service creates anything: a table created and then abandoned here
        // has no metadata location and would block every retry with "already exists".
        if creation.location.is_some() {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                "The location of the table is generated by s3tables catalog, can't be set by user.",
            ));
        }

        let table_ident = TableIdent::new(namespace.clone(), creation.name.clone());

        // create table
        let create_resp: CreateTableOutput = self
            .s3tables_client
            .create_table()
            .table_bucket_arn(self.properties.table_bucket_arn.clone())
            .namespace(namespace.to_url_string())
            .format(OpenTableFormat::Iceberg)
            .name(table_ident.name())
            .send()
            .await
            .map_err(from_aws_sdk_error)?;

        // prepare table location. the warehouse location is generated by s3tables catalog,
        // which looks like: s3://e6c9bf20-991a-46fb-kni5xs1q2yxi3xxdyxzjzigdeop1quse2b--table-s3
        let get_resp: GetTableOutput = self
            .s3tables_client
            .get_table()
            .table_bucket_arn(self.properties.table_bucket_arn.clone())
            .namespace(namespace.to_url_string())
            .name(table_ident.name())
            .send()
            .await
            .map_err(from_aws_sdk_error)?;
        let table_location = get_resp.warehouse_location().to_string();

        // write metadata to file
        creation.location = Some(table_location.clone());
        let metadata = TableMetadataBuilder::from_table_creation(creation)?
            .build()?
            .metadata;
        let metadata_location = MetadataLocation::try_new_with_metadata(&metadata)?;
        metadata.write_to(&self.file_io, &metadata_location).await?;

        // update metadata location
        let metadata_location_str = metadata_location.to_string();
        self.s3tables_client
            .update_table_metadata_location()
            .table_bucket_arn(self.properties.table_bucket_arn.clone())
            .namespace(namespace.to_url_string())
            .name(table_ident.name())
            .metadata_location(metadata_location_str.clone())
            .version_token(create_resp.version_token())
            .send()
            .await
            .map_err(from_aws_sdk_error)?;

        let mut builder = Table::builder()
            .identifier(table_ident)
            .metadata_location(metadata_location_str)
            .metadata(metadata)
            .file_io(self.file_io.clone())
            .runtime(self.runtime.clone());
        if let Some(kms_client) = self.kms_client.clone() {
            builder = builder.kms_client(kms_client);
        }
        let table = builder.build()?;
        Ok(table)
    }

    /// Loads an existing table from the s3tables catalog.
    ///
    /// Retrieves the metadata location of the specified table and constructs a
    /// `Table` object with the retrieved metadata.
    ///
    /// This function can return an error in the following situations:
    /// - If the table does not have a metadata location, identified by a specific
    /// `Unexpected` variant.
    /// - Errors from the underlying database query process, converted using
    /// `from_aws_sdk_error`.
    async fn load_table(&self, table_ident: &TableIdent) -> Result<Table> {
        Ok(self.load_table_with_version_token(table_ident).await?.0)
    }

    /// Not supported for S3Tables. Use `purge_table` instead.
    ///
    /// S3 Tables doesn't support soft delete, so dropping a table will permanently remove it from the catalog.
    async fn drop_table(&self, _table: &TableIdent) -> Result<()> {
        Err(Error::new(
            ErrorKind::FeatureUnsupported,
            "drop_table is not supported for S3Tables; use purge_table instead",
        ))
    }

    /// Purge a table from the S3 Tables catalog.
    async fn purge_table(&self, table: &TableIdent) -> Result<()> {
        let req = self
            .s3tables_client
            .delete_table()
            .table_bucket_arn(self.properties.table_bucket_arn.clone())
            .namespace(table.namespace().to_url_string())
            .name(table.name());
        req.send().await.map_err(from_aws_sdk_error)?;
        Ok(())
    }

    /// Checks if a table exists within the s3tables catalog.
    ///
    /// Validates the table identifier by querying the s3tables catalog
    /// to determine if the specified table exists.
    ///
    /// # Returns
    /// A `Result<bool>` indicating the outcome of the check:
    /// - `Ok(true)` if the table exists.
    /// - `Ok(false)` if the table does not exist, identified by a specific
    /// `IsNotFoundException` variant.
    /// - `Err(...)` if an error occurs during validation or the s3tables catalog
    /// query, with the error encapsulating the issue.
    async fn table_exists(&self, table_ident: &TableIdent) -> Result<bool> {
        let req = self
            .s3tables_client
            .get_table()
            .table_bucket_arn(self.properties.table_bucket_arn.clone())
            .namespace(table_ident.namespace().to_url_string())
            .name(table_ident.name());
        match req.send().await {
            Ok(_) => Ok(true),
            Err(err) => {
                if err.as_service_error().map(|e| e.is_not_found_exception()) == Some(true) {
                    Ok(false)
                } else {
                    Err(from_aws_sdk_error(err))
                }
            }
        }
    }

    /// Renames an existing table within the s3tables catalog.
    ///
    /// Validates the source and destination table identifiers and then renames
    /// the source table to the destination table.
    ///
    /// This function can return an error in the following situations:
    /// - Errors from the underlying database renaming process, converted using
    /// `from_aws_sdk_error`.
    async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> Result<()> {
        let req = self
            .s3tables_client
            .rename_table()
            .table_bucket_arn(self.properties.table_bucket_arn.clone())
            .namespace(src.namespace().to_url_string())
            .name(src.name())
            .new_namespace_name(dest.namespace().to_url_string())
            .new_name(dest.name());
        req.send().await.map_err(from_aws_sdk_error)?;
        Ok(())
    }

    async fn register_table(
        &self,
        _table_ident: &TableIdent,
        _metadata_location: String,
    ) -> Result<Table> {
        Err(Error::new(
            ErrorKind::FeatureUnsupported,
            "Registering a table is not supported yet",
        ))
    }

    async fn unregister_table(&self, _table_ident: &TableIdent) -> Result<Table> {
        Err(Error::new(
            ErrorKind::FeatureUnsupported,
            "Unregistering a table is not supported yet",
        ))
    }

    /// Updates an existing table within the s3tables catalog.
    async fn update_table(&self, commit: TableCommit) -> Result<UpdateTableResult> {
        let table_ident = commit.identifier().clone();
        let table_namespace = table_ident.namespace();
        let (current_table, version_token) =
            self.load_table_with_version_token(&table_ident).await?;

        let staged_table = commit.apply(current_table)?;
        let staged_metadata_location_str = staged_table.metadata_location_result()?;
        let staged_metadata_location = MetadataLocation::from_str(staged_metadata_location_str)?;

        staged_table
            .metadata()
            .write_to(staged_table.file_io(), &staged_metadata_location)
            .await?;

        let builder = self
            .s3tables_client
            .update_table_metadata_location()
            .table_bucket_arn(&self.properties.table_bucket_arn)
            .namespace(table_namespace.to_url_string())
            .name(table_ident.name())
            .version_token(version_token)
            .metadata_location(staged_metadata_location_str);

        let attempts = AttemptTracker::default();
        if let Err(e) = builder
            .customize()
            .interceptor(attempts.clone())
            .send()
            .await
        {
            if attempts.all_rejected() {
                return Err(match e.as_service_error() {
                    Some(UpdateTableMetadataLocationError::ConflictException(_)) => Error::new(
                        ErrorKind::CatalogCommitConflicts,
                        format!("Commit conflicted for table: {table_ident}"),
                    )
                    .with_retryable(true)
                    .with_source(e),
                    Some(UpdateTableMetadataLocationError::NotFoundException(_)) => Error::new(
                        ErrorKind::TableNotFound,
                        format!("Table {table_ident} is not found"),
                    )
                    .with_source(e),
                    _ => from_aws_sdk_error(e),
                });
            }

            // S3 Tables may have applied an attempt it did not reject. The
            // SDK's retry of an applied update fails as a conflict, so the
            // error does not say whether the commit went through.
            let committed = self
                .load_table(&table_ident)
                .await
                .is_ok_and(|table| has_metadata_location(&table, staged_metadata_location_str));
            if !committed {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    format!(
                        "Commit to table {table_ident} failed and could not be confirmed; the \
                         commit state is unknown"
                    ),
                )
                .with_source(e));
            }
        }

        Ok(UpdateTableResult::builder()
            .metadata_location(staged_metadata_location_str)
            .metadata(staged_table.metadata_ref())
            .build())
    }
}

/// Format AWS SDK error into iceberg error
pub(crate) fn from_aws_sdk_error<T>(error: aws_sdk_s3tables::error::SdkError<T>) -> Error
where T: std::error::Error + Send + Sync + 'static {
    Error::new(
        ErrorKind::Unexpected,
        format!("Operation failed for hitting aws sdk error: {error:?}"),
    )
    .with_source(error)
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;
    use std::sync::Mutex;
    use std::time::Duration;

    use aws_sdk_s3tables::config::retry::RetryConfig;
    use aws_sdk_s3tables::config::{BehaviorVersion, Credentials, Region};
    use futures::TryStreamExt;
    use iceberg::spec::{NestedField, PrimitiveType, Schema, TableProperties, Type};
    use iceberg::transaction::{ApplyTransactionAction, Transaction};

    use super::*;

    const CONFLICT: (usize, &str) = (409, "ConflictException");
    const THROTTLED: (usize, &str) = (429, "TooManyRequestsException");
    const SERVER_ERROR: (usize, &str) = (500, "InternalServerErrorException");

    /// Commits a property update to a table in an S3 Tables that answers
    /// `UpdateTableMetadataLocation` with each of `responses` in turn. With
    /// `applies_first`, S3 Tables applies the first request whatever it
    /// answers.
    async fn commit_with_update_responses(
        responses: &[(usize, &str)],
        applies_first: bool,
    ) -> Result<Table> {
        let file_io = FileIO::new_with_memory();
        let creation = TableCreation::builder()
            .name("t".to_string())
            .location("memory://warehouse/db/t".to_string())
            .schema(Schema::builder().build()?)
            .properties(HashMap::from([(
                TableProperties::PROPERTY_COMMIT_NUM_RETRIES.to_string(),
                "0".to_string(),
            )]))
            .build();
        let metadata = TableMetadataBuilder::from_table_creation(creation)?
            .build()?
            .metadata;
        let metadata_location = MetadataLocation::try_new_with_metadata(&metadata)?;
        metadata.write_to(&file_io, &metadata_location).await?;

        let mut server = mockito::Server::new_async().await;
        let current_location = Arc::new(Mutex::new(metadata_location.to_string()));
        let get_table_location = current_location.clone();
        server
            .mock("GET", mockito::Matcher::Regex("^/get-table".to_string()))
            .with_body_from_request(move |_| {
                serde_json::json!({
                    "name": "t",
                    "namespace": ["db"],
                    "versionToken": "1",
                    "metadataLocation": *get_table_location.lock().unwrap(),
                })
                .to_string()
                .into()
            })
            .create_async()
            .await;
        for (attempt, (status, error_type)) in responses.iter().enumerate() {
            let error = format!(r#"{{"__type": "{error_type}"}}"#);
            let applied_location =
                (applies_first && attempt == 0).then(|| current_location.clone());
            server
                .mock(
                    "PUT",
                    mockito::Matcher::Regex("/metadata-location$".to_string()),
                )
                .with_status(*status)
                .with_body_from_request(move |request| {
                    if let Some(location) = &applied_location {
                        let input: serde_json::Value =
                            serde_json::from_slice(request.body().unwrap()).unwrap();
                        *location.lock().unwrap() =
                            input["metadataLocation"].as_str().unwrap().to_string();
                    }
                    error.clone().into()
                })
                .expect(1)
                .create_async()
                .await;
        }

        let config = aws_sdk_s3tables::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .credentials_provider(Credentials::new("id", "secret", None, None, "test"))
            .endpoint_url(server.url())
            .retry_config(RetryConfig::standard().with_initial_backoff(Duration::from_millis(1)))
            .build();
        let catalog = S3TablesCatalog {
            name: "s3tables".to_string(),
            properties: S3TablesCatalogProperties {
                table_bucket_arn: "arn:aws:s3tables:us-east-1:123456789012:bucket/test".to_string(),
                endpoint_url: None,
            },
            s3tables_client: aws_sdk_s3tables::Client::from_conf(config),
            file_io,
            runtime: Runtime::current(),
            kms_client: None,
        };

        let table = catalog
            .load_table(&TableIdent::from_strs(["db", "t"])?)
            .await?;
        let tx = Transaction::new(&table);
        tx.update_table_properties()
            .set("key".to_string(), "value".to_string())
            .apply(tx)?
            .commit(&catalog)
            .await
    }

    #[tokio::test]
    async fn test_update_table_returns_error_when_every_attempt_was_rejected() {
        for responses in [vec![CONFLICT], vec![THROTTLED, CONFLICT]] {
            let error = commit_with_update_responses(&responses, false)
                .await
                .unwrap_err();

            assert_eq!(
                (error.kind(), error.retryable()),
                (ErrorKind::CatalogCommitConflicts, true),
                "{responses:?}"
            );
        }
    }

    #[tokio::test]
    async fn test_update_table_succeeds_when_unrejected_attempt_was_applied() {
        for responses in [vec![SERVER_ERROR, CONFLICT], vec![
            SERVER_ERROR,
            SERVER_ERROR,
            SERVER_ERROR,
        ]] {
            let table = commit_with_update_responses(&responses, true)
                .await
                .unwrap();

            assert_eq!(
                table.metadata().properties().get("key"),
                Some(&"value".to_string()),
                "{responses:?}"
            );
        }
    }

    #[tokio::test]
    async fn test_update_table_state_is_unknown_when_unrejected_attempt_is_not_visible() {
        for responses in [vec![SERVER_ERROR, CONFLICT], vec![
            SERVER_ERROR,
            SERVER_ERROR,
            SERVER_ERROR,
        ]] {
            let error = commit_with_update_responses(&responses, false)
                .await
                .unwrap_err();

            assert_eq!(
                (error.kind(), error.retryable(), error.message()),
                (
                    ErrorKind::Unexpected,
                    false,
                    "Commit to table db.t failed and could not be confirmed; the commit state \
                     is unknown"
                ),
                "{responses:?}"
            );
        }
    }

    #[test]
    fn test_catalog_properties() {
        let properties = S3TablesCatalogProperties::from_properties(&HashMap::from([
            (
                S3TABLES_CATALOG_PROP_TABLE_BUCKET_ARN.to_string(),
                "arn:aws:s3tables:us-east-1:123456789012:bucket/test".to_string(),
            ),
            (
                S3TABLES_CATALOG_PROP_ENDPOINT_URL.to_string(),
                "http://localhost".to_string(),
            ),
        ]))
        .unwrap();

        assert_eq!(
            properties.table_bucket_arn,
            "arn:aws:s3tables:us-east-1:123456789012:bucket/test"
        );
        assert_eq!(properties.endpoint_url.as_deref(), Some("http://localhost"));
    }

    #[test]
    fn test_catalog_properties_defaults() {
        let properties = S3TablesCatalogProperties::from_properties(&HashMap::from([(
            S3TABLES_CATALOG_PROP_TABLE_BUCKET_ARN.to_string(),
            "arn:aws:s3tables:us-east-1:123456789012:bucket/test".to_string(),
        )]))
        .unwrap();

        assert_eq!(
            properties.table_bucket_arn,
            "arn:aws:s3tables:us-east-1:123456789012:bucket/test"
        );
        assert_eq!(properties.endpoint_url, None);
    }

    #[tokio::test]
    async fn test_catalog_forwards_builder_and_load_properties_to_file_io() {
        let table_bucket_arn = "arn:aws:s3tables:us-east-1:123456789012:bucket/property-forwarding";
        let catalog = S3TablesCatalogBuilder::default()
            .with_endpoint_url("http://localhost:4566")
            .with_storage_factory(Arc::new(iceberg::io::MemoryStorageFactory))
            .load(
                "s3tables",
                HashMap::from([
                    (
                        S3TABLES_CATALOG_PROP_TABLE_BUCKET_ARN.to_string(),
                        table_bucket_arn.to_string(),
                    ),
                    ("custom.property".to_string(), "value".to_string()),
                ]),
            )
            .await
            .unwrap();

        assert_eq!(
            catalog.file_io.config().props(),
            &HashMap::from([
                (
                    S3TABLES_CATALOG_PROP_TABLE_BUCKET_ARN.to_string(),
                    table_bucket_arn.to_string(),
                ),
                (
                    S3TABLES_CATALOG_PROP_ENDPOINT_URL.to_string(),
                    "http://localhost:4566".to_string(),
                ),
                ("custom.property".to_string(), "value".to_string()),
            ])
        );
    }

    #[tokio::test]
    async fn test_load_forwards_builder_and_load_properties_to_kms_factory() {
        #[derive(Debug, Default)]
        struct RecordingKmsClientFactory(Mutex<Option<HashMap<String, String>>>);

        #[async_trait]
        impl KmsClientFactory for RecordingKmsClientFactory {
            async fn create_kms_client(
                &self,
                properties: &HashMap<String, String>,
            ) -> Result<Arc<dyn KeyManagementClient>> {
                *self.0.lock().unwrap() = Some(properties.clone());
                Err(Error::new(
                    ErrorKind::Unexpected,
                    "KMS initialization failed",
                ))
            }
        }

        let builder_arn = "arn:aws:s3tables:us-west-2:123456789012:bucket/builder-bucket";
        let factory = Arc::new(RecordingKmsClientFactory::default());
        let error = S3TablesCatalogBuilder::default()
            .with_table_bucket_arn(builder_arn)
            .with_kms_client_factory(factory.clone())
            .load(
                "s3tables",
                HashMap::from([
                    (
                        S3TABLES_CATALOG_PROP_ENDPOINT_URL.to_string(),
                        "http://localhost:8080".to_string(),
                    ),
                    ("custom.property".to_string(), "value".to_string()),
                ]),
            )
            .await
            .unwrap_err();

        assert_eq!(
            *factory.0.lock().unwrap(),
            Some(HashMap::from([
                (
                    S3TABLES_CATALOG_PROP_TABLE_BUCKET_ARN.to_string(),
                    builder_arn.to_string(),
                ),
                (
                    S3TABLES_CATALOG_PROP_ENDPOINT_URL.to_string(),
                    "http://localhost:8080".to_string(),
                ),
                ("custom.property".to_string(), "value".to_string()),
            ]))
        );
        assert_eq!(
            (error.kind(), error.message()),
            (ErrorKind::Unexpected, "KMS initialization failed")
        );
    }

    #[test]
    fn test_from_aws_sdk_error_keeps_sdk_error_as_source() {
        let err = from_aws_sdk_error(
            aws_sdk_s3tables::error::SdkError::<GetTableError>::construction_failure("boom"),
        );

        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(
            err.source()
                .and_then(|source| source
                    .downcast_ref::<aws_sdk_s3tables::error::SdkError<GetTableError>>())
                .is_some()
        );
    }

    async fn load_s3tables_catalog_from_env() -> Result<Option<S3TablesCatalog>> {
        let table_bucket_arn = match std::env::var("TABLE_BUCKET_ARN").ok() {
            Some(table_bucket_arn) => table_bucket_arn,
            None => return Ok(None),
        };

        let properties = S3TablesCatalogProperties {
            table_bucket_arn,
            endpoint_url: None,
        };

        Ok(Some(
            S3TablesCatalog::new(
                "s3tables".to_string(),
                properties,
                HashMap::new(),
                None,
                None,
                Runtime::current(),
                None,
            )
            .await?,
        ))
    }

    #[tokio::test]
    async fn test_s3tables_list_namespace() {
        let catalog = match load_s3tables_catalog_from_env().await {
            Ok(Some(catalog)) => catalog,
            Ok(None) => return,
            Err(e) => panic!("Error loading catalog: {e}"),
        };

        let namespaces = catalog.list_namespaces(None).await.unwrap();
        assert!(!namespaces.is_empty());
    }

    #[tokio::test]
    async fn test_s3tables_list_tables() {
        let catalog = match load_s3tables_catalog_from_env().await {
            Ok(Some(catalog)) => catalog,
            Ok(None) => return,
            Err(e) => panic!("Error loading catalog: {e}"),
        };

        let tables = catalog
            .list_tables(&NamespaceIdent::new("aws_s3_metadata".to_string()))
            .await
            .unwrap();
        assert!(!tables.is_empty());
    }

    #[tokio::test]
    async fn test_s3tables_load_table() {
        let catalog = match load_s3tables_catalog_from_env().await {
            Ok(Some(catalog)) => catalog,
            Ok(None) => return,
            Err(e) => panic!("Error loading catalog: {e}"),
        };

        let _table = catalog
            .load_table(&TableIdent::new(
                NamespaceIdent::new("aws_s3_metadata".to_string()),
                "query_storage_metadata".to_string(),
            ))
            .await
            .expect("table that exists should be loaded");

        let load_table_err = catalog
            .load_table(&TableIdent::new(
                NamespaceIdent::new("not_a_namespace".to_string()),
                "not_a_table_name".to_string(),
            ))
            .await
            .expect_err("loading a table that does not exist should fail");
        assert_eq!(
            load_table_err.kind(),
            ErrorKind::TableNotFound,
            "must return table not found error for non-existent table"
        );
    }

    #[tokio::test]
    async fn test_s3tables_create_delete_namespace() {
        let catalog = match load_s3tables_catalog_from_env().await {
            Ok(Some(catalog)) => catalog,
            Ok(None) => return,
            Err(e) => panic!("Error loading catalog: {e}"),
        };

        let namespace = NamespaceIdent::new("test_s3tables_create_delete_namespace".to_string());
        catalog
            .create_namespace(&namespace, HashMap::new())
            .await
            .unwrap();
        assert!(catalog.namespace_exists(&namespace).await.unwrap());
        catalog.drop_namespace(&namespace).await.unwrap();
        assert!(!catalog.namespace_exists(&namespace).await.unwrap());
    }

    #[tokio::test]
    async fn test_s3tables_create_delete_table() {
        let catalog = match load_s3tables_catalog_from_env().await {
            Ok(Some(catalog)) => catalog,
            Ok(None) => return,
            Err(e) => panic!("Error loading catalog: {e}"),
        };

        let creation = {
            let schema = Schema::builder()
                .with_schema_id(0)
                .with_fields(vec![
                    NestedField::required(1, "foo", Type::Primitive(PrimitiveType::Int)).into(),
                    NestedField::required(2, "bar", Type::Primitive(PrimitiveType::String)).into(),
                ])
                .build()
                .unwrap();
            TableCreation::builder()
                .name("test_s3tables_create_delete_table".to_string())
                .properties(HashMap::new())
                .schema(schema)
                .build()
        };

        let namespace = NamespaceIdent::new("test_s3tables_create_delete_table".to_string());
        let table_ident = TableIdent::new(
            namespace.clone(),
            "test_s3tables_create_delete_table".to_string(),
        );
        catalog.drop_namespace(&namespace).await.ok();
        catalog.drop_table(&table_ident).await.ok();

        catalog
            .create_namespace(&namespace, HashMap::new())
            .await
            .unwrap();
        catalog.create_table(&namespace, creation).await.unwrap();
        assert!(catalog.table_exists(&table_ident).await.unwrap());
        catalog.drop_table(&table_ident).await.unwrap();
        assert!(!catalog.table_exists(&table_ident).await.unwrap());
        catalog.drop_namespace(&namespace).await.unwrap();
    }

    #[tokio::test]
    async fn test_s3tables_update_table() {
        let catalog = match load_s3tables_catalog_from_env().await {
            Ok(Some(catalog)) => catalog,
            Ok(None) => return,
            Err(e) => panic!("Error loading catalog: {e}"),
        };

        // Create a test namespace and table
        let namespace = NamespaceIdent::new("test_s3tables_update_table".to_string());
        let table_ident =
            TableIdent::new(namespace.clone(), "test_s3tables_update_table".to_string());

        // Clean up any existing resources from previous test runs
        catalog.drop_table(&table_ident).await.ok();
        catalog.drop_namespace(&namespace).await.ok();

        // Create namespace and table
        catalog
            .create_namespace(&namespace, HashMap::new())
            .await
            .unwrap();

        let creation = {
            let schema = Schema::builder()
                .with_schema_id(0)
                .with_fields(vec![
                    NestedField::required(1, "foo", Type::Primitive(PrimitiveType::Int)).into(),
                    NestedField::required(2, "bar", Type::Primitive(PrimitiveType::String)).into(),
                ])
                .build()
                .unwrap();
            TableCreation::builder()
                .name(table_ident.name().to_string())
                .properties(HashMap::new())
                .schema(schema)
                .build()
        };

        let table = catalog.create_table(&namespace, creation).await.unwrap();

        // Create a transaction to update the table
        let tx = Transaction::new(&table);

        // Store the original metadata location for comparison
        let original_metadata_location = table.metadata_location();

        // Update table properties using the transaction
        let tx = tx
            .update_table_properties()
            .set("test_property".to_string(), "test_value".to_string())
            .apply(tx)
            .unwrap();

        // Commit the transaction to the catalog
        let updated_table = tx.commit(&catalog).await.unwrap();

        // Verify the update was successful
        assert_eq!(
            updated_table.metadata().properties().get("test_property"),
            Some(&"test_value".to_string())
        );

        // Verify the metadata location has been updated
        assert_ne!(
            updated_table.metadata_location(),
            original_metadata_location,
            "Metadata location should be updated after commit"
        );

        // Load the table again from the catalog to verify changes were persisted
        let reloaded_table = catalog.load_table(&table_ident).await.unwrap();

        // Verify the reloaded table matches the updated table
        assert_eq!(
            reloaded_table.metadata().properties().get("test_property"),
            Some(&"test_value".to_string())
        );
        assert_eq!(
            reloaded_table.metadata_location(),
            updated_table.metadata_location(),
            "Reloaded table should have the same metadata location as the updated table"
        );
    }

    #[tokio::test]
    async fn test_builder_load_missing_bucket_arn() {
        let builder = S3TablesCatalogBuilder::default();
        let result = builder.load("s3tables", HashMap::new()).await;

        assert!(result.is_err());
        if let Err(err) = result {
            assert_eq!(err.kind(), ErrorKind::DataInvalid);
            assert_eq!(err.message(), "Missing required property: table_bucket_arn");
        }
    }

    #[tokio::test]
    async fn test_builder_with_endpoint_url_ok() {
        let builder = S3TablesCatalogBuilder::default().with_endpoint_url("http://localhost:4566");

        let result = builder
            .load(
                "s3tables",
                HashMap::from([
                    (
                        S3TABLES_CATALOG_PROP_TABLE_BUCKET_ARN.to_string(),
                        "arn:aws:s3tables:us-east-1:123456789012:bucket/test".to_string(),
                    ),
                    ("some_prop".to_string(), "some_value".to_string()),
                ]),
            )
            .await;

        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_builder_with_client_ok() {
        use aws_config::BehaviorVersion;

        let sdk_config = aws_config::defaults(BehaviorVersion::latest()).load().await;
        let client = aws_sdk_s3tables::Client::new(&sdk_config);

        let builder = S3TablesCatalogBuilder::default().with_client(client);
        let result = builder
            .load(
                "s3tables",
                HashMap::from([(
                    S3TABLES_CATALOG_PROP_TABLE_BUCKET_ARN.to_string(),
                    "arn:aws:s3tables:us-east-1:123456789012:bucket/test".to_string(),
                )]),
            )
            .await;

        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_builder_with_table_bucket_arn() {
        let test_arn = "arn:aws:s3tables:us-west-2:123456789012:bucket/test-bucket";
        let builder = S3TablesCatalogBuilder::default().with_table_bucket_arn(test_arn);

        let result = builder.load("s3tables", HashMap::new()).await;

        assert!(result.is_ok());
        let catalog = result.unwrap();
        assert_eq!(catalog.properties.table_bucket_arn, test_arn);
    }

    #[tokio::test]
    async fn test_builder_empty_table_bucket_arn_edge_cases() {
        let mut props = HashMap::new();
        props.insert(
            S3TABLES_CATALOG_PROP_TABLE_BUCKET_ARN.to_string(),
            "".to_string(),
        );

        let builder = S3TablesCatalogBuilder::default();
        let result = builder.load("s3tables", props).await;

        assert!(result.is_err());
        if let Err(err) = result {
            assert_eq!(err.kind(), ErrorKind::DataInvalid);
            assert_eq!(err.message(), "Table bucket ARN is required");
        }
    }

    #[tokio::test]
    async fn test_endpoint_url_property_overrides_builder_method() {
        let test_arn = "arn:aws:s3tables:us-west-2:123456789012:bucket/test-bucket";
        let builder_endpoint = "http://localhost:4566";
        let property_endpoint = "http://localhost:8080";

        let builder = S3TablesCatalogBuilder::default()
            .with_table_bucket_arn(test_arn)
            .with_endpoint_url(builder_endpoint);

        let mut props = HashMap::new();
        props.insert(
            S3TABLES_CATALOG_PROP_ENDPOINT_URL.to_string(),
            property_endpoint.to_string(),
        );

        let result = builder.load("s3tables", props).await;

        assert!(result.is_ok());
        let catalog = result.unwrap();

        // Property value should override builder method value
        assert_eq!(
            catalog.properties.endpoint_url,
            Some(property_endpoint.to_string())
        );
        assert_ne!(
            catalog.properties.endpoint_url,
            Some(builder_endpoint.to_string())
        );
    }

    #[tokio::test]
    async fn test_endpoint_url_builder_method_only() {
        let test_arn = "arn:aws:s3tables:us-west-2:123456789012:bucket/test-bucket";
        let builder_endpoint = "http://localhost:4566";

        let builder = S3TablesCatalogBuilder::default()
            .with_table_bucket_arn(test_arn)
            .with_endpoint_url(builder_endpoint);

        let result = builder.load("s3tables", HashMap::new()).await;

        assert!(result.is_ok());
        let catalog = result.unwrap();

        assert_eq!(
            catalog.properties.endpoint_url,
            Some(builder_endpoint.to_string())
        );
    }

    #[tokio::test]
    async fn test_endpoint_url_property_only() {
        let test_arn = "arn:aws:s3tables:us-west-2:123456789012:bucket/test-bucket";
        let property_endpoint = "http://localhost:8080";

        let builder = S3TablesCatalogBuilder::default().with_table_bucket_arn(test_arn);

        let mut props = HashMap::new();
        props.insert(
            S3TABLES_CATALOG_PROP_ENDPOINT_URL.to_string(),
            property_endpoint.to_string(),
        );

        let result = builder.load("s3tables", props).await;

        assert!(result.is_ok());
        let catalog = result.unwrap();

        assert_eq!(
            catalog.properties.endpoint_url,
            Some(property_endpoint.to_string())
        );
    }

    #[tokio::test]
    async fn test_table_bucket_arn_property_overrides_builder_method() {
        let builder_arn = "arn:aws:s3tables:us-west-2:123456789012:bucket/builder-bucket";
        let property_arn = "arn:aws:s3tables:us-east-1:987654321098:bucket/property-bucket";

        let builder = S3TablesCatalogBuilder::default().with_table_bucket_arn(builder_arn);

        let mut props = HashMap::new();
        props.insert(
            S3TABLES_CATALOG_PROP_TABLE_BUCKET_ARN.to_string(),
            property_arn.to_string(),
        );

        let result = builder.load("s3tables", props).await;

        assert!(result.is_ok());
        let catalog = result.unwrap();

        assert_eq!(catalog.properties.table_bucket_arn, property_arn);
        assert_ne!(catalog.properties.table_bucket_arn, builder_arn);
    }

    #[tokio::test]
    async fn test_table_bucket_arn_builder_method_only() {
        let builder_arn = "arn:aws:s3tables:us-west-2:123456789012:bucket/builder-bucket";

        let builder = S3TablesCatalogBuilder::default().with_table_bucket_arn(builder_arn);

        let result = builder.load("s3tables", HashMap::new()).await;

        assert!(result.is_ok());
        let catalog = result.unwrap();

        assert_eq!(catalog.properties.table_bucket_arn, builder_arn);
    }

    #[tokio::test]
    async fn test_table_bucket_arn_property_only() {
        let property_arn = "arn:aws:s3tables:us-east-1:987654321098:bucket/property-bucket";

        let builder = S3TablesCatalogBuilder::default();

        let mut props = HashMap::new();
        props.insert(
            S3TABLES_CATALOG_PROP_TABLE_BUCKET_ARN.to_string(),
            property_arn.to_string(),
        );

        let result = builder.load("s3tables", props).await;

        assert!(result.is_ok());
        let catalog = result.unwrap();

        assert_eq!(catalog.properties.table_bucket_arn, property_arn);
    }

    #[tokio::test]
    async fn test_builder_empty_name_validation() {
        let test_arn = "arn:aws:s3tables:us-west-2:123456789012:bucket/test-bucket";
        let builder = S3TablesCatalogBuilder::default().with_table_bucket_arn(test_arn);

        let result = builder.load("", HashMap::new()).await;

        assert!(result.is_err());
        if let Err(err) = result {
            assert_eq!(err.kind(), ErrorKind::DataInvalid);
            assert_eq!(err.message(), "Catalog name cannot be empty");
        }
    }

    #[tokio::test]
    async fn test_builder_whitespace_only_name_validation() {
        let test_arn = "arn:aws:s3tables:us-west-2:123456789012:bucket/test-bucket";
        let builder = S3TablesCatalogBuilder::default().with_table_bucket_arn(test_arn);

        let result = builder.load("   \t\n  ", HashMap::new()).await;

        assert!(result.is_err());
        if let Err(err) = result {
            assert_eq!(err.kind(), ErrorKind::DataInvalid);
            assert_eq!(err.message(), "Catalog name cannot be empty");
        }
    }

    #[tokio::test]
    async fn test_builder_name_validation_with_missing_arn() {
        let builder = S3TablesCatalogBuilder::default();

        let result = builder.load("", HashMap::new()).await;

        assert!(result.is_err());
        if let Err(err) = result {
            assert_eq!(err.kind(), ErrorKind::DataInvalid);
            assert_eq!(err.message(), "Catalog name cannot be empty");
        }
    }

    /// Verify that an S3 Table catalog can create a table, write data, load the same table, and read from it.
    #[tokio::test]
    async fn test_s3tables_create_table_write_load_table_read() {
        use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
        use iceberg::writer::file_writer::ParquetWriterBuilder;
        use iceberg::writer::file_writer::location_generator::{
            DefaultFileNameGenerator, DefaultLocationGenerator,
        };
        use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
        use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};

        let catalog = match load_s3tables_catalog_from_env().await {
            Ok(Some(c)) => c,
            Ok(None) => return,
            Err(e) => panic!("Error loading catalog: {e}"),
        };

        let ns = NamespaceIdent::new(format!("test_rw_{}", uuid::Uuid::new_v4().simple()));
        catalog.create_namespace(&ns, HashMap::new()).await.unwrap();

        let table_name = String::from("table");

        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()
            .unwrap();
        let creation = TableCreation::builder()
            .name(table_name.clone())
            .schema(schema)
            .build();

        let table = catalog.create_table(&ns, creation).await.unwrap();

        // Write one row.
        let arrow_schema: Arc<arrow_schema::Schema> = Arc::new(
            table
                .metadata()
                .current_schema()
                .as_ref()
                .try_into()
                .unwrap(),
        );
        let batch = arrow_array::RecordBatch::try_new(arrow_schema, vec![Arc::new(
            arrow_array::Int32Array::from(vec![42]),
        )])
        .unwrap();

        // Locations will be generated based on the table metadata, which will be using `s3://` for Amazon S3 Tables.
        let location_generator = DefaultLocationGenerator::new(table.metadata()).unwrap();
        let file_name_generator = DefaultFileNameGenerator::new(
            "test".to_string(),
            None,
            iceberg::spec::DataFileFormat::Parquet,
        );
        let parquet_writer_builder = ParquetWriterBuilder::new(
            parquet::file::properties::WriterProperties::default(),
            table.metadata().current_schema().clone(),
        );
        let rw = RollingFileWriterBuilder::new_with_default_file_size(
            parquet_writer_builder,
            table.file_io().clone(),
            location_generator,
            file_name_generator,
        );
        let mut writer = DataFileWriterBuilder::new(rw).build(None).await.unwrap();
        writer.write(batch.clone()).await.unwrap();
        let data_files = writer.close().await.unwrap();

        let tx = Transaction::new(&table);
        let tx = tx
            .fast_append()
            .add_data_files(data_files)
            .apply(tx)
            .unwrap();
        tx.commit(&catalog).await.unwrap();

        // Reload from catalog and read back.
        let table_ident = TableIdent::new(ns.clone(), table_name.clone());
        let reloaded = catalog.load_table(&table_ident).await.unwrap();
        let batches: Vec<arrow_array::RecordBatch> = reloaded
            .scan()
            .select_all()
            .build()
            .expect("scan to be valid (snapshot exists, schema is OK)")
            .to_arrow(Default::default())
            .await
            .expect("scan tasks should be OK")
            .try_collect()
            .await
            .expect("scan should complete successfully");

        assert_eq!(batches.len(), 1);
        assert_eq!(
            batches[0], batch,
            "read records should match records written earlier"
        );

        // Clean up.
        catalog.purge_table(&table_ident).await.ok();
        catalog.drop_namespace(&ns).await.ok();
    }

    #[tokio::test]
    async fn test_create_table_rejects_location_before_calling_s3tables() {
        // Nothing listens on this port, so any call to S3 Tables fails with a connection error.
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let catalog = S3TablesCatalogBuilder::default()
            .with_endpoint_url(format!("http://127.0.0.1:{port}"))
            .load(
                "s3tables",
                HashMap::from([
                    (
                        S3TABLES_CATALOG_PROP_TABLE_BUCKET_ARN.to_string(),
                        "arn:aws:s3tables:us-east-1:123456789012:bucket/test".to_string(),
                    ),
                    ("aws_access_key_id".to_string(), "ak".to_string()),
                    ("aws_secret_access_key".to_string(), "sk".to_string()),
                    ("region_name".to_string(), "us-east-1".to_string()),
                ]),
            )
            .await
            .unwrap();
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()
            .unwrap();
        let creation = TableCreation::builder()
            .name("tbl".to_string())
            .location("s3://bucket/custom".to_string())
            .schema(schema)
            .build();

        let err = catalog
            .create_table(&NamespaceIdent::new("ns".to_string()), creation)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::DataInvalid, "{err}");
    }
}
