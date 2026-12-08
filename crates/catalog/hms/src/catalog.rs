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
use std::fmt::{Debug, Formatter};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use hive_metastore::transport::Framing;
use hive_metastore::{Client, DropDatabaseOptions, Error as HmsError};
use iceberg::encryption::kms::{KeyManagementClient, KmsClientFactory};
use iceberg::io::{FileIO, FileIOBuilder, StorageFactory};
use iceberg::spec::{TableMetadata, TableMetadataBuilder};
use iceberg::table::Table;
use iceberg::{
    Catalog, CatalogBuilder, Error, ErrorKind, MetadataLocation, Namespace, NamespaceIdent, Result,
    Runtime, TableCommit, TableCreation, TableIdent,
};
use iceberg_property_macro::Properties;
use tracing::warn;

use super::utils::*;
use crate::error::from_hms_error;

/// HMS catalog address
pub const HMS_CATALOG_PROP_URI: &str = "uri";

/// HMS Catalog thrift transport
pub const HMS_CATALOG_PROP_THRIFT_TRANSPORT: &str = "thrift_transport";
/// HMS Catalog framed thrift transport
pub const THRIFT_TRANSPORT_FRAMED: &str = "framed";
/// HMS Catalog buffered thrift transport
pub const THRIFT_TRANSPORT_BUFFERED: &str = "buffered";

/// HMS Catalog warehouse location
pub const HMS_CATALOG_PROP_WAREHOUSE: &str = "warehouse";

/// Timeout in seconds for establishing a connection to HMS.
///
/// When unset, the HMS client keeps its native default.
pub const HMS_CATALOG_PROP_CONNECT_TIMEOUT: &str = "connect_timeout";

/// Timeout in seconds for one HMS request attempt, covering the request write
/// and the reply read.
///
/// When unset, the HMS client keeps its native default.
pub const HMS_CATALOG_PROP_ATTEMPT_TIMEOUT: &str = "attempt_timeout";

/// Overall timeout in seconds for one logical HMS call, including failover
/// attempts.
///
/// When unset, the HMS client keeps its native default.
pub const HMS_CATALOG_PROP_REQUEST_TIMEOUT: &str = "request_timeout";

/// Builder for [`HmsCatalog`].
#[derive(Debug, Default)]
pub struct HmsCatalogBuilder {
    storage_factory: Option<Arc<dyn StorageFactory>>,
    kms_client_factory: Option<Arc<dyn KmsClientFactory>>,
    runtime: Option<Runtime>,
}

impl CatalogBuilder for HmsCatalogBuilder {
    type C = HmsCatalog;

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
            let catalog_properties = HmsCatalogProperties::from_properties(&props)?;
            let runtime = match self.runtime {
                Some(rt) => rt,
                None => Runtime::try_current()?,
            };
            let kms_client = match self.kms_client_factory {
                Some(factory) => Some(factory.create_kms_client(&props).await?),
                None => None,
            };
            HmsCatalog::new(
                name,
                catalog_properties,
                props,
                self.storage_factory,
                runtime,
                kms_client,
            )
        }
    }
}

fn parse_address(value: &str) -> Result<String> {
    if value.is_empty() {
        return Err(Error::new(
            ErrorKind::DataInvalid,
            "Catalog address is required",
        ));
    }
    Ok(value.to_string())
}

fn parse_warehouse(value: &str) -> Result<String> {
    if value.is_empty() {
        return Err(Error::new(
            ErrorKind::DataInvalid,
            "Catalog warehouse is required",
        ));
    }
    Ok(value.to_string())
}

fn parse_thrift_transport(value: &str) -> Result<HmsThriftTransport> {
    Ok(if value.eq_ignore_ascii_case(THRIFT_TRANSPORT_FRAMED) {
        HmsThriftTransport::Framed
    } else if value.eq_ignore_ascii_case(THRIFT_TRANSPORT_BUFFERED) {
        HmsThriftTransport::Buffered
    } else {
        HmsThriftTransport::default()
    })
}

fn parse_timeout_secs(value: &str) -> Result<Duration> {
    let seconds = value.parse::<u64>().map_err(|error| {
        Error::new(
            ErrorKind::DataInvalid,
            format!("Invalid timeout in seconds: {value}"),
        )
        .with_source(error)
    })?;
    if seconds == 0 {
        return Err(Error::new(
            ErrorKind::DataInvalid,
            "Timeout must be greater than zero seconds",
        ));
    }
    Ok(Duration::from_secs(seconds))
}

fn namespace_already_exists_error(namespace: &NamespaceIdent, error: HmsError) -> Error {
    Error::new(
        ErrorKind::NamespaceAlreadyExists,
        format!("Namespace {namespace:?} already exists"),
    )
    .with_source(error)
}

fn map_create_namespace_error(namespace: &NamespaceIdent, error: HmsError) -> Error {
    if error.is_already_exists() {
        namespace_already_exists_error(namespace, error)
    } else {
        from_hms_error(error)
    }
}

fn map_create_table_error(table: &TableIdent, error: HmsError) -> Error {
    if error.is_already_exists() {
        Error::new(
            ErrorKind::TableAlreadyExists,
            format!("Table {table:?} already exists"),
        )
        .with_source(error)
    } else {
        from_hms_error(error)
    }
}

/// Whether an HMS create failure definitely means the table was not
/// registered, so the metadata written for this attempt may be removed.
///
/// Only a typed duplicate is treated as a confirmed rejection. A generic
/// server exception (for example `MetaException`), a timeout, or a transport
/// failure does not prove the create did not apply, and its metadata must be
/// preserved.
fn should_delete_metadata_after_create_error(error: &HmsError) -> bool {
    error.is_already_exists()
}

fn map_table_not_found(table: &TableIdent) -> Error {
    Error::new(
        ErrorKind::TableNotFound,
        format!("Table {table:?} does not exist"),
    )
}

/// Rejects a metadata path that already has an object before this create
/// attempt writes anything.
///
/// This prevents overwriting an object observed at the generated path. It is
/// not an atomic conditional create: FileIO has no put-if-absent operation, so
/// an object appearing between this check and the write is not protected. The
/// metadata path itself contains a fresh random UUID per attempt, which makes
/// that window independent rather than a shared table path.
async fn ensure_metadata_location_absent(file_io: &FileIO, metadata_location: &str) -> Result<()> {
    if file_io.exists(metadata_location).await? {
        return Err(Error::new(
            ErrorKind::Unexpected,
            format!(
                "Metadata location {metadata_location} already exists; refusing to overwrite it"
            ),
        ));
    }
    Ok(())
}

/// HMS catalog properties parsed from the `load` property map.
#[derive(Debug, Properties)]
pub(crate) struct HmsCatalogProperties {
    #[property(key = HMS_CATALOG_PROP_URI, required, parse_with = parse_address)]
    address: String,
    #[property(
        key = HMS_CATALOG_PROP_THRIFT_TRANSPORT,
        default = HmsThriftTransport::default(),
        parse_with = parse_thrift_transport
    )]
    thrift_transport: HmsThriftTransport,
    #[property(key = HMS_CATALOG_PROP_WAREHOUSE, required, parse_with = parse_warehouse)]
    warehouse: String,
    #[property(
        key = HMS_CATALOG_PROP_CONNECT_TIMEOUT,
        default = None,
        parse_with = parse_timeout_secs
    )]
    connect_timeout: Option<Duration>,
    #[property(
        key = HMS_CATALOG_PROP_ATTEMPT_TIMEOUT,
        default = None,
        parse_with = parse_timeout_secs
    )]
    attempt_timeout: Option<Duration>,
    #[property(
        key = HMS_CATALOG_PROP_REQUEST_TIMEOUT,
        default = None,
        parse_with = parse_timeout_secs
    )]
    request_timeout: Option<Duration>,
}

/// Which variant of the thrift transport to communicate with HMS
/// See: <https://github.com/apache/thrift/blob/master/doc/specs/thrift-rpc.md#framed-vs-unframed-transport>
#[derive(Debug, Default)]
pub enum HmsThriftTransport {
    /// Use the framed transport
    Framed,
    /// Use the buffered transport (default)
    #[default]
    Buffered,
}

/// Hive metastore Catalog.
pub struct HmsCatalog {
    name: String,
    properties: HmsCatalogProperties,
    client: Client,
    file_io: FileIO,
    runtime: Runtime,
    kms_client: Option<Arc<dyn KeyManagementClient>>,
}

impl Debug for HmsCatalog {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HmsCatalog")
            .field("name", &self.name)
            .field("properties", &self.properties)
            .finish_non_exhaustive()
    }
}

impl HmsCatalog {
    /// Create a new hms catalog.
    fn new(
        name: String,
        properties: HmsCatalogProperties,
        props: HashMap<String, String>,
        storage_factory: Option<Arc<dyn StorageFactory>>,
        runtime: Runtime,
        kms_client: Option<Arc<dyn KeyManagementClient>>,
    ) -> Result<Self> {
        // `uri` accepts both the historical `host:port` form and an explicit
        // `thrift://host:port` URI.
        let uri = if properties.address.contains("://") {
            properties.address.clone()
        } else {
            format!("thrift://{}", properties.address)
        };
        let framing = match properties.thrift_transport {
            HmsThriftTransport::Framed => Framing::Framed,
            HmsThriftTransport::Buffered => Framing::Buffered,
        };
        let mut builder = Client::builder().uri(uri).framing(framing);
        // Only override deadlines the caller configured, so the HMS client's
        // own defaults stay in effect otherwise.
        if let Some(connect_timeout) = properties.connect_timeout {
            builder = builder.connect_timeout(connect_timeout);
        }
        if let Some(attempt_timeout) = properties.attempt_timeout {
            builder = builder.attempt_timeout(attempt_timeout);
        }
        if let Some(request_timeout) = properties.request_timeout {
            builder = builder.request_timeout(request_timeout);
        }
        let client = builder.build().map_err(from_hms_error)?;

        let factory = storage_factory.ok_or_else(|| {
            Error::new(
                ErrorKind::Unexpected,
                "StorageFactory must be provided for HmsCatalog. Use `with_storage_factory` to configure it.",
            )
        })?;
        let file_io = FileIOBuilder::new(factory).with_props(props).build();

        Ok(Self {
            name,
            properties,
            client,
            file_io,
            runtime,
            kms_client,
        })
    }
    /// Get the catalogs `FileIO`
    pub fn file_io(&self) -> FileIO {
        self.file_io.clone()
    }

    /// Deletes a metadata object written by this create attempt, keeping the
    /// original create error as the caller's result.
    ///
    /// The caller must only use this for an object the current attempt wrote;
    /// an object already observed before the write is rejected instead.
    async fn delete_metadata_written_for_failed_create(&self, metadata_location: &str) {
        if let Err(error) = self.file_io.delete(metadata_location).await {
            warn!(
                metadata_location,
                error = %error,
                "failed to delete metadata written for a failed table creation"
            );
        }
    }
}

#[async_trait]
impl Catalog for HmsCatalog {
    /// HMS doesn't support nested namespaces.
    ///
    /// We will return empty list if parent is some.
    ///
    /// Align with java implementation: <https://github.com/apache/iceberg/blob/9bd62f79f8cd973c39d14e89163cb1c707470ed2/hive-metastore/src/main/java/org/apache/iceberg/hive/HiveCatalog.java#L305C26-L330>
    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> Result<Vec<NamespaceIdent>> {
        let dbs = if parent.is_some() {
            return Ok(vec![]);
        } else {
            self.client
                .get_all_databases()
                .await
                .map_err(from_hms_error)?
        };

        Ok(dbs.into_iter().map(NamespaceIdent::new).collect())
    }

    /// Creates a new namespace with the given identifier and properties.
    ///
    /// Attempts to create a namespace defined by the `namespace`
    /// parameter and configured with the specified `properties`.
    ///
    /// This function can return an error in the following situations:
    ///
    /// - If `hive.metastore.database.owner-type` is specified without
    /// `hive.metastore.database.owner`,
    /// - Errors from `validate_namespace` if the namespace identifier does not
    /// meet validation criteria.
    /// - Errors from `convert_to_database` if the properties cannot be
    /// successfully converted into a database configuration.
    /// - Errors from the underlying database creation process, converted using
    /// `from_hms_error`.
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
        let database = convert_to_database(namespace, &properties)?;

        if let Err(error) = self.client.create_database(&database).await {
            return Err(map_create_namespace_error(namespace, error));
        }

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
    /// `from_hms_error`.
    async fn get_namespace(&self, namespace: &NamespaceIdent) -> Result<Namespace> {
        let name = validate_namespace(namespace)?;

        let db = match self.client.get_database(&name).await {
            Ok(db) => db,
            Err(error) if error.is_not_found() => {
                return Err(Error::new(
                    ErrorKind::NamespaceNotFound,
                    format!("Namespace {namespace:?} not found"),
                ));
            }
            Err(error) => return Err(from_hms_error(error)),
        };

        let ns = convert_to_namespace(&db)?;

        Ok(ns)
    }

    /// Checks if a namespace exists within the Hive Metastore.
    ///
    /// Validates the namespace identifier by querying the Hive Metastore
    /// to determine if the specified namespace (database) exists.
    ///
    /// # Returns
    /// A `Result<bool>` indicating the outcome of the check:
    /// - `Ok(true)` if the namespace exists.
    /// - `Ok(false)` if the namespace does not exist, identified by a specific
    /// `UserException` variant.
    /// - `Err(...)` if an error occurs during validation or the Hive Metastore
    /// query, with the error encapsulating the issue.
    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> Result<bool> {
        let name = validate_namespace(namespace)?;

        match self.client.get_database(&name).await {
            Ok(_) => Ok(true),
            Err(error) if error.is_not_found() => Ok(false),
            Err(error) => Err(from_hms_error(error)),
        }
    }

    /// Asynchronously updates properties of an existing namespace.
    ///
    /// Converts the given namespace identifier and properties into a database
    /// representation and then attempts to update the corresponding namespace
    /// in the Hive Metastore.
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
        let name = validate_namespace(namespace)?;

        // Read the database and mutate it in place. Rebuilding a Database from
        // the caller's properties drops fields the caller did not mention,
        // including real HMS metadata and fields this client does not model.
        let mut db = match self.client.get_database(&name).await {
            Ok(db) => db,
            Err(error) if error.is_not_found() => {
                return Err(Error::new(
                    ErrorKind::NamespaceNotFound,
                    format!("Namespace {namespace:?} does not exist"),
                ));
            }
            Err(error) => return Err(from_hms_error(error)),
        };

        apply_database_properties(&mut db, &properties)?;

        self.client
            .alter_database(&name, &db)
            .await
            .map_err(from_hms_error)?;

        Ok(())
    }

    /// Asynchronously drops a namespace from the Hive Metastore.
    ///
    /// # Returns
    /// A `Result<()>` indicating the outcome:
    /// - `Ok(())` signifies successful namespace deletion.
    /// - `Err(...)` signifies failure to drop the namespace due to validation
    /// errors, connectivity issues, or Hive Metastore constraints.
    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> Result<()> {
        let name = validate_namespace(namespace)?;

        if !self.namespace_exists(namespace).await? {
            return Err(Error::new(
                ErrorKind::NamespaceNotFound,
                format!("Namespace {namespace:?} does not exist"),
            ));
        }

        self.client
            .drop_database(&name, DropDatabaseOptions::new())
            .await
            .map_err(from_hms_error)?;

        Ok(())
    }

    /// Asynchronously lists all tables within a specified namespace.
    ///
    /// # Returns
    ///
    /// A `Result<Vec<TableIdent>>`, which is:
    /// - `Ok(vec![...])` containing a vector of `TableIdent` instances, each
    /// representing a table within the specified namespace.
    /// - `Err(...)` if an error occurs during namespace validation or while
    /// querying the database.
    async fn list_tables(&self, namespace: &NamespaceIdent) -> Result<Vec<TableIdent>> {
        let name = validate_namespace(namespace)?;
        if !self.namespace_exists(namespace).await? {
            return Err(Error::new(
                ErrorKind::NamespaceNotFound,
                format!("Namespace {namespace:?} does not exist"),
            ));
        }

        let tables = self
            .client
            .get_all_tables(&name)
            .await
            .map_err(from_hms_error)?;

        let tables = tables
            .iter()
            .map(|table| TableIdent::new(namespace.clone(), table.to_string()))
            .collect();

        Ok(tables)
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
    /// with the Hive Metastore.
    async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        mut creation: TableCreation,
    ) -> Result<Table> {
        let db_name = validate_namespace(namespace)?;
        let table_name = creation.name.clone();

        let location = match &creation.location {
            Some(location) => location.clone(),
            None => {
                let ns = self.get_namespace(namespace).await?;
                let location =
                    get_default_table_location(&ns, &table_name, &self.properties.warehouse);
                creation.location = Some(location.clone());
                location
            }
        };
        let metadata = TableMetadataBuilder::from_table_creation(creation)?
            .build()?
            .metadata;

        let metadata_location = MetadataLocation::try_new_with_metadata(&metadata)?;
        let metadata_location_str = metadata_location.to_string();
        let table_ident = TableIdent::new(NamespaceIdent::new(db_name.clone()), table_name.clone());
        let hive_table = convert_to_hive_table(
            db_name,
            metadata.current_schema(),
            table_name,
            location,
            metadata_location_str.clone(),
            metadata.properties(),
        )?;

        // Only a typed duplicate confirms HMS rejected the create without
        // registering: any other application or server outcome may have
        // applied the write, so its metadata must stay.
        ensure_metadata_location_absent(&self.file_io, &metadata_location_str).await?;
        if let Err(error) = metadata.write_to(&self.file_io, &metadata_location).await {
            self.delete_metadata_written_for_failed_create(&metadata_location_str)
                .await;
            return Err(error);
        }

        if let Err(error) = self.client.create_table(&hive_table).await {
            if should_delete_metadata_after_create_error(&error) {
                self.delete_metadata_written_for_failed_create(&metadata_location_str)
                    .await;
            }
            return Err(map_create_table_error(&table_ident, error));
        }

        let mut builder = Table::builder()
            .file_io(self.file_io())
            .metadata_location(metadata_location_str)
            .metadata(metadata)
            .identifier(table_ident)
            .runtime(self.runtime.clone());
        if let Some(kms_client) = self.kms_client.clone() {
            builder = builder.kms_client(kms_client);
        }
        builder.build()
    }

    /// Loads a table from the Hive Metastore and constructs a `Table` object
    /// based on its metadata.
    ///
    /// # Returns
    /// A `Result` wrapping a `Table` object that represents the loaded table.
    ///
    /// # Errors
    /// This function may return an error in several scenarios, including:
    /// - Failure to validate the namespace.
    /// - Failure to retrieve the table from the Hive Metastore.
    /// - Absence of metadata location information in the table's properties.
    /// - Issues reading or deserializing the table's metadata file.
    async fn load_table(&self, table: &TableIdent) -> Result<Table> {
        let db_name = validate_namespace(table.namespace())?;

        let hive_table = match self.client.get_table(&db_name, &table.name).await {
            Ok(hive_table) => hive_table,
            Err(error) if error.is_not_found() => return Err(map_table_not_found(table)),
            Err(error) => return Err(from_hms_error(error)),
        };

        let metadata_location = get_metadata_location(&hive_table.parameters)?;

        let metadata = TableMetadata::read_from(&self.file_io, &metadata_location).await?;

        let mut builder = Table::builder()
            .file_io(self.file_io())
            .metadata_location(metadata_location)
            .metadata(metadata)
            .identifier(TableIdent::new(
                NamespaceIdent::new(db_name),
                table.name.clone(),
            ))
            .runtime(self.runtime.clone());
        if let Some(kms_client) = self.kms_client.clone() {
            builder = builder.kms_client(kms_client);
        }
        builder.build()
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
        if !self.namespace_exists(table.namespace()).await? {
            return Err(Error::new(
                ErrorKind::NamespaceNotFound,
                format!("Namespace {:?} does not exist", table.namespace()),
            ));
        }
        if !self.table_exists(table).await? {
            return Err(Error::new(
                ErrorKind::TableNotFound,
                format!("Table {table:?} does not exist"),
            ));
        }

        self.client
            .drop_table(&db_name, &table.name, false)
            .await
            .map_err(from_hms_error)?;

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
        let table_name = table.name.clone();

        match self.client.get_table(&db_name, &table_name).await {
            Ok(_) => Ok(true),
            Err(error) if error.is_not_found() => Ok(false),
            Err(error) => Err(from_hms_error(error)),
        }
    }

    /// Asynchronously renames a table within the database
    /// or moves it between namespaces (databases).
    ///
    /// # Returns
    /// - `Ok(())` on successful rename or move of the table.
    /// - `Err(...)` if an error occurs during the process.
    async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> Result<()> {
        let src_dbname = validate_namespace(src.namespace())?;
        let dest_dbname = validate_namespace(dest.namespace())?;
        if self.table_exists(dest).await? {
            return Err(Error::new(
                ErrorKind::TableAlreadyExists,
                format!("Destination table {dest:?} already exists"),
            ));
        }

        let src_tbl_name = src.name.clone();
        let dest_tbl_name = dest.name.clone();

        let mut tbl = match self.client.get_table(&src_dbname, &src_tbl_name).await {
            Ok(tbl) => tbl,
            Err(error) if error.is_not_found() => return Err(map_table_not_found(src)),
            Err(error) => return Err(from_hms_error(error)),
        };

        tbl.db_name = dest_dbname;
        tbl.table_name = dest_tbl_name;

        self.client
            .alter_table(&src_dbname, &src_tbl_name, &tbl)
            .await
            .map_err(from_hms_error)?;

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

    async fn update_table(&self, _commit: TableCommit) -> Result<Table> {
        Err(Error::new(
            ErrorKind::FeatureUnsupported,
            "Updating a table is not supported yet",
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;
    use std::mem::discriminant;
    use std::sync::Mutex;

    use hive_metastore::error::ServerError;
    use iceberg::TableCreation;
    use iceberg::io::{LocalFsStorageFactory, MemoryStorageFactory};
    use iceberg::spec::{NestedField, PrimitiveType, Schema, TableMetadataBuilder, Type};
    use rstest::rstest;

    use super::*;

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

    #[test]
    fn test_catalog_properties() {
        let properties = HmsCatalogProperties::from_properties(&HashMap::from([
            (
                HMS_CATALOG_PROP_URI.to_string(),
                "127.0.0.1:9083".to_string(),
            ),
            (
                HMS_CATALOG_PROP_THRIFT_TRANSPORT.to_string(),
                "FRAMED".to_string(),
            ),
            (
                HMS_CATALOG_PROP_WAREHOUSE.to_string(),
                "s3://warehouse".to_string(),
            ),
        ]))
        .unwrap();

        assert_eq!(properties.address, "127.0.0.1:9083");
        assert_eq!(
            discriminant(&properties.thrift_transport),
            discriminant(&HmsThriftTransport::Framed)
        );
        assert_eq!(properties.warehouse, "s3://warehouse");
    }

    #[test]
    fn test_catalog_properties_defaults() {
        let properties = HmsCatalogProperties::from_properties(&HashMap::from([
            (
                HMS_CATALOG_PROP_URI.to_string(),
                "127.0.0.1:9083".to_string(),
            ),
            (
                HMS_CATALOG_PROP_WAREHOUSE.to_string(),
                "s3://warehouse".to_string(),
            ),
        ]))
        .unwrap();

        assert_eq!(properties.address, "127.0.0.1:9083");
        assert_eq!(
            discriminant(&properties.thrift_transport),
            discriminant(&HmsThriftTransport::Buffered)
        );
        assert_eq!(properties.warehouse, "s3://warehouse");
        assert_eq!(properties.connect_timeout, None);
        assert_eq!(properties.attempt_timeout, None);
        assert_eq!(properties.request_timeout, None);
    }

    #[test]
    fn test_catalog_timeout_properties() {
        let properties = HmsCatalogProperties::from_properties(&HashMap::from([
            (
                HMS_CATALOG_PROP_URI.to_string(),
                "127.0.0.1:9083".to_string(),
            ),
            (
                HMS_CATALOG_PROP_WAREHOUSE.to_string(),
                "s3://warehouse".to_string(),
            ),
            (
                HMS_CATALOG_PROP_CONNECT_TIMEOUT.to_string(),
                "5".to_string(),
            ),
            (
                HMS_CATALOG_PROP_ATTEMPT_TIMEOUT.to_string(),
                "20".to_string(),
            ),
            (
                HMS_CATALOG_PROP_REQUEST_TIMEOUT.to_string(),
                "45".to_string(),
            ),
        ]))
        .unwrap();

        assert_eq!(properties.connect_timeout, Some(Duration::from_secs(5)));
        assert_eq!(properties.attempt_timeout, Some(Duration::from_secs(20)));
        assert_eq!(properties.request_timeout, Some(Duration::from_secs(45)));
    }

    #[rstest]
    #[case::invalid(HMS_CATALOG_PROP_CONNECT_TIMEOUT, "ten")]
    #[case::zero(HMS_CATALOG_PROP_ATTEMPT_TIMEOUT, "0")]
    #[case::negative(HMS_CATALOG_PROP_REQUEST_TIMEOUT, "-1")]
    fn test_catalog_rejects_invalid_timeout(#[case] key: &str, #[case] value: &str) {
        let error = HmsCatalogProperties::from_properties(&HashMap::from([
            (
                HMS_CATALOG_PROP_URI.to_string(),
                "127.0.0.1:9083".to_string(),
            ),
            (
                HMS_CATALOG_PROP_WAREHOUSE.to_string(),
                "s3://warehouse".to_string(),
            ),
            (key.to_string(), value.to_string()),
        ]))
        .unwrap_err();

        assert_eq!(error.kind(), ErrorKind::DataInvalid);
        assert!(
            error.to_string().contains(key),
            "the error must name the invalid property: {error}"
        );
    }

    #[test]
    fn test_create_namespace_already_exists_keeps_typed_source() {
        let namespace = NamespaceIdent::new("existing".to_string());
        let hms_error = HmsError::from(ServerError::AlreadyExistsException {
            message: "Database existing already exists".to_string(),
        });
        let error = map_create_namespace_error(&namespace, hms_error);

        assert_eq!(error.kind(), ErrorKind::NamespaceAlreadyExists);
        let source = error
            .source()
            .and_then(|source| source.downcast_ref::<HmsError>())
            .expect("the typed HMS error must remain the source");
        assert!(source.is_already_exists());
    }

    #[test]
    fn test_create_table_already_exists_keeps_typed_source() {
        let table = TableIdent::new(NamespaceIdent::new("db".to_string()), "tbl".to_string());
        let hms_error = HmsError::from(ServerError::AlreadyExistsException {
            message: "Table db.tbl already exists".to_string(),
        });
        let error = map_create_table_error(&table, hms_error);

        assert_eq!(error.kind(), ErrorKind::TableAlreadyExists);
        let source = error
            .source()
            .and_then(|source| source.downcast_ref::<HmsError>())
            .expect("the typed HMS error must remain the source");
        assert!(source.is_already_exists());
    }

    #[test]
    fn test_metadata_deletion_disposition_is_confirmed_duplicate_only() {
        let duplicate = HmsError::from(ServerError::AlreadyExistsException {
            message: "Table db.tbl already exists".to_string(),
        });
        assert!(should_delete_metadata_after_create_error(&duplicate));

        for error in [
            ServerError::MetaException {
                message: "generic application error".to_string(),
            },
            ServerError::NoSuchObjectException {
                message: "db does not exist".to_string(),
            },
            ServerError::InvalidOperationException {
                message: "cannot create".to_string(),
            },
        ] {
            let error = HmsError::from(error);
            assert!(
                !should_delete_metadata_after_create_error(&error),
                "a non-duplicate server rejection must keep the metadata: {error:?}"
            );
        }
    }

    #[tokio::test]
    async fn test_observed_existing_metadata_path_is_not_overwritten() -> Result<()> {
        let tempdir = tempfile::tempdir().unwrap();
        let metadata_path = tempdir.path().join("00000-known.metadata.json");
        let original = b"original metadata";
        std::fs::write(&metadata_path, original).unwrap();
        let metadata_location = metadata_path.display().to_string();
        let file_io = FileIOBuilder::new(Arc::new(LocalFsStorageFactory)).build();

        let error = ensure_metadata_location_absent(&file_io, &metadata_location)
            .await
            .expect_err("an observed metadata object must be rejected");
        assert_eq!(error.kind(), ErrorKind::Unexpected);
        assert!(
            error.message().contains(&metadata_location),
            "the error must name the protected path: {error}"
        );
        assert_eq!(
            std::fs::read(&metadata_path).unwrap(),
            original,
            "the observed metadata object must not be modified"
        );
        Ok(())
    }

    #[test]
    fn test_metadata_location_is_unique_per_create() -> Result<()> {
        let schema = Schema::builder()
            .with_schema_id(1)
            .with_fields(vec![
                NestedField::required(1, "foo", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()?;
        let creation = TableCreation::builder()
            .name("t".to_string())
            .location("s3a://bucket/t".to_string())
            .schema(schema)
            .properties(HashMap::new())
            .build();
        let metadata = TableMetadataBuilder::from_table_creation(creation)?
            .build()?
            .metadata;

        let first = MetadataLocation::try_new_with_metadata(&metadata)?.to_string();
        let second = MetadataLocation::try_new_with_metadata(&metadata)?.to_string();
        assert_ne!(
            first, second,
            "each create attempt must target a fresh metadata object"
        );
        Ok(())
    }

    #[rstest]
    #[case::framed_lower("framed", HmsThriftTransport::Framed)]
    #[case::framed_upper("FRAMED", HmsThriftTransport::Framed)]
    #[case::buffered_lower("buffered", HmsThriftTransport::Buffered)]
    #[case::buffered_mixed("Buffered", HmsThriftTransport::Buffered)]
    #[case::unknown_fallback("unknown", HmsThriftTransport::Buffered)]
    #[case::empty_fallback("", HmsThriftTransport::Buffered)]
    fn test_thrift_transport_parsing(#[case] raw: &str, #[case] expected: HmsThriftTransport) {
        let properties = HmsCatalogProperties::from_properties(&HashMap::from([
            (
                HMS_CATALOG_PROP_URI.to_string(),
                "127.0.0.1:9083".to_string(),
            ),
            (
                HMS_CATALOG_PROP_THRIFT_TRANSPORT.to_string(),
                raw.to_string(),
            ),
            (
                HMS_CATALOG_PROP_WAREHOUSE.to_string(),
                "s3://warehouse".to_string(),
            ),
        ]))
        .unwrap();

        assert_eq!(
            discriminant(&properties.thrift_transport),
            discriminant(&expected)
        );
    }

    #[rstest]
    #[case::missing_address(
        &[(HMS_CATALOG_PROP_WAREHOUSE, "memory:///warehouse")],
        "Missing required property: uri"
    )]
    #[case::empty_address(
        &[
            (HMS_CATALOG_PROP_URI, ""),
            (HMS_CATALOG_PROP_WAREHOUSE, "memory:///warehouse"),
        ],
        "Catalog address is required"
    )]
    #[case::missing_warehouse(
        &[(HMS_CATALOG_PROP_URI, "127.0.0.1:9083")],
        "Missing required property: warehouse"
    )]
    #[case::empty_warehouse(
        &[
            (HMS_CATALOG_PROP_URI, "127.0.0.1:9083"),
            (HMS_CATALOG_PROP_WAREHOUSE, ""),
        ],
        "Catalog warehouse is required"
    )]
    #[tokio::test]
    async fn test_load_rejects_missing_or_empty_required_properties(
        #[case] props: &[(&str, &str)],
        #[case] expected_message: &str,
    ) {
        let kms_factory = Arc::new(RecordingKmsClientFactory::default());
        let props = props
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        let error = HmsCatalogBuilder::default()
            .with_kms_client_factory(kms_factory.clone())
            .load("hms", props)
            .await
            .unwrap_err();

        assert_eq!(
            (error.kind(), error.message()),
            (ErrorKind::DataInvalid, expected_message)
        );
        assert_eq!(*kms_factory.0.lock().unwrap(), None);
    }

    #[tokio::test]
    async fn test_catalog_forwards_all_properties_to_file_io_and_hides_raw_props_in_debug() {
        let props = HashMap::from([
            (
                HMS_CATALOG_PROP_URI.to_string(),
                "127.0.0.1:9083".to_string(),
            ),
            (
                HMS_CATALOG_PROP_THRIFT_TRANSPORT.to_string(),
                THRIFT_TRANSPORT_FRAMED.to_string(),
            ),
            (
                HMS_CATALOG_PROP_WAREHOUSE.to_string(),
                "memory:///warehouse".to_string(),
            ),
            (
                "s3.secret-access-key".to_string(),
                "super-secret".to_string(),
            ),
            ("custom.property".to_string(), "value".to_string()),
        ]);
        let catalog = HmsCatalogBuilder::default()
            .with_storage_factory(Arc::new(MemoryStorageFactory))
            .load("hms", props.clone())
            .await
            .unwrap();

        assert_eq!(catalog.file_io().config().props(), &props);
        let debug = format!("{catalog:?}");
        assert!(debug.contains("hms"));
        assert!(debug.contains("127.0.0.1:9083"));
        assert!(debug.contains("memory:///warehouse"));
        assert!(!debug.contains("super-secret"));
    }

    #[tokio::test]
    async fn test_load_forwards_all_properties_to_kms_factory() {
        let props = HashMap::from([
            (
                HMS_CATALOG_PROP_URI.to_string(),
                "127.0.0.1:9083".to_string(),
            ),
            (
                HMS_CATALOG_PROP_THRIFT_TRANSPORT.to_string(),
                THRIFT_TRANSPORT_FRAMED.to_string(),
            ),
            (
                HMS_CATALOG_PROP_WAREHOUSE.to_string(),
                "memory:///warehouse".to_string(),
            ),
            ("custom.property".to_string(), "value".to_string()),
        ]);
        let kms_factory = Arc::new(RecordingKmsClientFactory::default());
        let error = HmsCatalogBuilder::default()
            .with_kms_client_factory(kms_factory.clone())
            .load("hms", props.clone())
            .await
            .unwrap_err();

        assert_eq!(*kms_factory.0.lock().unwrap(), Some(props));
        assert_eq!(
            (error.kind(), error.message()),
            (ErrorKind::Unexpected, "KMS initialization failed")
        );
    }
}
