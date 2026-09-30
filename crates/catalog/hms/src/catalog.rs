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
use std::net::ToSocketAddrs;
use std::sync::Arc;

use anyhow::anyhow;
use async_trait::async_trait;
use hive_metastore::{
    GetTableRequest, ThriftHiveMetastoreClient, ThriftHiveMetastoreClientBuilder,
    ThriftHiveMetastoreGetDatabaseException, ThriftHiveMetastoreGetTableReqException,
};
use iceberg::encryption::kms::{KeyManagementClient, KmsClientFactory};
use iceberg::io::{FileIO, FileIOBuilder, StorageFactory};
use iceberg::spec::{TableMetadata, TableMetadataBuilder};
use iceberg::table::Table;
use iceberg::{
    Catalog, CatalogBuilder, Error, ErrorKind, MetadataLocation, Namespace, NamespaceIdent, Result,
    Runtime, TableCommit, TableCreation, TableIdent, UpdateTableResult,
};
use iceberg_property_macro::Properties;
use volo_thrift::MaybeException;

use super::utils::*;
use crate::error::{from_io_error, from_thrift_error, from_thrift_exception};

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

struct HmsClient(ThriftHiveMetastoreClient);

/// Hive metastore Catalog.
pub struct HmsCatalog {
    name: String,
    properties: HmsCatalogProperties,
    client: HmsClient,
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
        let address = properties
            .address
            .as_str()
            .to_socket_addrs()
            .map_err(from_io_error)?
            .next()
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::Unexpected,
                    format!("invalid address: {}", properties.address),
                )
            })?;

        let builder = ThriftHiveMetastoreClientBuilder::new("hms").address(address);

        let client = match &properties.thrift_transport {
            HmsThriftTransport::Framed => builder
                .make_codec(volo_thrift::codec::default::DefaultMakeCodec::framed())
                .build(),
            HmsThriftTransport::Buffered => builder
                .make_codec(volo_thrift::codec::default::DefaultMakeCodec::buffered())
                .build(),
        };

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
            client: HmsClient(client),
            file_io,
            runtime,
            kms_client,
        })
    }
    /// Get the catalogs `FileIO`
    pub fn file_io(&self) -> FileIO {
        self.file_io.clone()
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
                .0
                .get_all_databases()
                .await
                .map(from_thrift_exception)
                .map_err(from_thrift_error)??
        };

        Ok(dbs
            .into_iter()
            .map(|v| NamespaceIdent::new(v.into()))
            .collect())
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
    /// `from_thrift_error`.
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

        self.client
            .0
            .create_database(database)
            .await
            .map_err(from_thrift_error)?;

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
    /// `from_thrift_error`.
    async fn get_namespace(&self, namespace: &NamespaceIdent) -> Result<Namespace> {
        let name = validate_namespace(namespace)?;

        let resp = self
            .client
            .0
            .get_database(name.into())
            .await
            .map_err(from_thrift_error)?;

        let db = match resp {
            MaybeException::Ok(db) => db,
            MaybeException::Exception(ThriftHiveMetastoreGetDatabaseException::O1(_)) => {
                return Err(Error::new(
                    ErrorKind::NamespaceNotFound,
                    format!("Namespace {namespace:?} not found"),
                ));
            }
            MaybeException::Exception(exception) => {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "Operation failed for hitting thrift error".to_string(),
                )
                .with_source(anyhow!("thrift error: {exception:?}")));
            }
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

        let resp = self.client.0.get_database(name.into()).await;

        match resp {
            Ok(MaybeException::Ok(_)) => Ok(true),
            Ok(MaybeException::Exception(ThriftHiveMetastoreGetDatabaseException::O1(_))) => {
                Ok(false)
            }
            Ok(MaybeException::Exception(exception)) => Err(Error::new(
                ErrorKind::Unexpected,
                "Operation failed for hitting thrift error".to_string(),
            )
            .with_source(anyhow!("thrift error: {exception:?}"))),
            Err(err) => Err(from_thrift_error(err)),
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
        if !self.namespace_exists(namespace).await? {
            return Err(Error::new(
                ErrorKind::NamespaceNotFound,
                format!("Namespace {namespace:?} does not exist"),
            ));
        }
        let db = convert_to_database(namespace, &properties)?;

        let name = match &db.name {
            Some(name) => name,
            None => {
                return Err(Error::new(
                    ErrorKind::DataInvalid,
                    "Database name must be specified",
                ));
            }
        };

        self.client
            .0
            .alter_database(name.clone(), db)
            .await
            .map_err(from_thrift_error)?;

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
            .0
            .drop_database(name.into(), false, false)
            .await
            .map_err(from_thrift_error)?;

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
            .0
            .get_all_tables(name.into())
            .await
            .map(from_thrift_exception)
            .map_err(from_thrift_error)??;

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

        metadata.write_to(&self.file_io, &metadata_location).await?;

        let metadata_location_str = metadata_location.to_string();
        let hive_table = convert_to_hive_table(
            db_name.clone(),
            metadata.current_schema(),
            table_name.clone(),
            location,
            metadata_location_str.clone(),
            metadata.properties(),
        )?;

        self.client
            .0
            .create_table(hive_table)
            .await
            .map_err(from_thrift_error)?;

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

        let hive_table = self
            .client
            .0
            .get_table_req(GetTableRequest {
                db_name: db_name.clone().into(),
                tbl_name: table.name.clone().into(),
                ..Default::default()
            })
            .await
            .map(from_thrift_exception)
            .map_err(from_thrift_error)??
            .table;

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
            .0
            .drop_table(db_name.into(), table.name.clone().into(), false)
            .await
            .map_err(from_thrift_error)?;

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

        let resp = self
            .client
            .0
            .get_table_req(GetTableRequest {
                db_name: db_name.into(),
                tbl_name: table_name.into(),
                ..Default::default()
            })
            .await;

        match resp {
            Ok(MaybeException::Ok(_)) => Ok(true),
            Ok(MaybeException::Exception(ThriftHiveMetastoreGetTableReqException::O2(_))) => {
                Ok(false)
            }
            Ok(MaybeException::Exception(exception)) => Err(Error::new(
                ErrorKind::Unexpected,
                "Operation failed for hitting thrift error".to_string(),
            )
            .with_source(anyhow!("thrift error: {exception:?}"))),
            Err(err) => Err(from_thrift_error(err)),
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

        let mut tbl = self
            .client
            .0
            .get_table_req(GetTableRequest {
                db_name: src_dbname.clone().into(),
                tbl_name: src_tbl_name.clone().into(),
                ..Default::default()
            })
            .await
            .map(from_thrift_exception)
            .map_err(from_thrift_error)??
            .table;

        tbl.db_name = Some(dest_dbname.into());
        tbl.table_name = Some(dest_tbl_name.into());

        self.client
            .0
            .alter_table(src_dbname.into(), src_tbl_name.into(), tbl)
            .await
            .map_err(from_thrift_error)?;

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

    async fn update_table(&self, _commit: TableCommit) -> Result<UpdateTableResult> {
        Err(Error::new(
            ErrorKind::FeatureUnsupported,
            "Updating a table is not supported yet",
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::mem::discriminant;
    use std::sync::Mutex;

    use iceberg::io::MemoryStorageFactory;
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
