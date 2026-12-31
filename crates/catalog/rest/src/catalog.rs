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

//! This module contains the iceberg REST catalog implementation.

use std::collections::{HashMap, HashSet};
use std::fmt::{Debug, Formatter};
use std::future::Future;
use std::sync::Arc;

use async_trait::async_trait;
use iceberg::encryption::kms::{KeyManagementClient, KmsClientFactory};
use iceberg::io::{
    ADLS_SAS_TOKEN, FileIO, FileIOBuilder, GCS_TOKEN, S3_SESSION_TOKEN, StorageConfig,
    StorageCredential, StorageFactory,
};
use iceberg::table::Table;
use iceberg::{
    Catalog, CatalogBuilder, CommitErrorKind, Error, ErrorKind, Namespace, NamespaceIdent, Result,
    Runtime, SessionCatalog, SessionContext, TableCommit, TableCreation, TableIdent,
    UpdateTableResult,
};
use itertools::Itertools;
use reqwest::{Client, Method, StatusCode, Url, header};

#[cfg(feature = "sigv4")]
use crate::auth::{AUTH_TYPE_NONE, SigV4AuthManager};
use crate::auth::{
    AUTH_TYPE_OAUTH2, AUTH_TYPE_SIGV4, AuthManager, AuthSession, NoopAuthManager, OAuth2Manager,
};
use crate::client::{
    HttpClient, deserialize_catalog_response, deserialize_unexpected_catalog_error,
};
use crate::endpoint::{Endpoint, V1_NAMESPACE_EXISTS, V1_TABLE_EXISTS, V1_UNREGISTER_TABLE};
#[cfg(feature = "sigv4")]
use crate::properties::REST_CATALOG_PROP_SIGV4_DELEGATE_AUTH_TYPE;
use crate::properties::{
    AuthType, REST_CATALOG_PROP_AUTH_TYPE, REST_CATALOG_PROP_SIGV4_ENABLED, REST_CATALOG_PROP_URI,
    RestCatalogProperties,
};
use crate::request::HttpRequest;
use crate::response::HttpResponse;
use crate::types::{
    CatalogConfig, CommitTableRequest, CommitTableResponse, CreateNamespaceRequest,
    CreateTableRequest, ListNamespaceResponse, ListTablesResponse, LoadTableResult,
    NamespaceResponse, RegisterTableRequest, RenameTableRequest, UnregisterTableResult,
};

/// Tables loaded with an `ETag`, keyed by session id and identifier. Loads that
/// vend short-lived storage credentials are not cached, since a `304` cannot
/// refresh them.
type TableCache = moka::sync::Cache<(String, TableIdent), (String, Table)>;

/// Whether a `loadTable` config key carries a short-lived storage credential.
fn is_short_lived_credential(key: &str) -> bool {
    let key = key.to_ascii_lowercase();
    key == S3_SESSION_TOKEN || key == GCS_TOKEN || key.starts_with(ADLS_SAS_TOKEN)
}

/// Which snapshots a REST server returns when loading a table, sent as the
/// `snapshots` query parameter of `loadTable`.
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub enum SnapshotLoadingMode {
    /// Every snapshot.
    All,
    /// Only the snapshots referenced by a branch or tag.
    ///
    /// The loaded table has no other snapshots, so time travel to an
    /// unreferenced snapshot and the full `history` and `snapshots` metadata
    /// tables do not see them.
    Refs,
}

impl SnapshotLoadingMode {
    fn as_str(&self) -> &'static str {
        match self {
            SnapshotLoadingMode::All => "all",
            SnapshotLoadingMode::Refs => "refs",
        }
    }
}

/// Builder for [`RestCatalog`], the [`Catalog`]-compatible façade over a
/// [`RestSessionCatalog`].
///
/// The resulting catalog binds one [`SessionContext`] to every operation. Use
/// [`RestSessionCatalogBuilder`] when the caller supplies a context per operation.
#[derive(Debug, Default)]
pub struct RestCatalogBuilder {
    session_context: Option<SessionContext>,
    inner: RestSessionCatalogBuilder,
}

impl CatalogBuilder for RestCatalogBuilder {
    type C = RestCatalog;

    fn with_storage_factory(mut self, storage_factory: Arc<dyn StorageFactory>) -> Self {
        self.inner = self.inner.with_storage_factory(storage_factory);
        self
    }

    fn with_kms_client_factory(mut self, kms_client_factory: Arc<dyn KmsClientFactory>) -> Self {
        self.inner = self.inner.with_kms_client_factory(kms_client_factory);
        self
    }

    fn with_runtime(mut self, runtime: Runtime) -> Self {
        self.inner = self.inner.with_runtime(runtime);
        self
    }

    fn load(
        self,
        name: impl Into<String>,
        props: HashMap<String, String>,
    ) -> impl Future<Output = Result<Self::C>> + Send {
        let name = name.into();
        async move {
            let context = self.session_context.unwrap_or_else(SessionContext::empty);
            let session_catalog = Arc::new(self.inner.load(name, props).await?);

            Ok(RestCatalog::from_session_catalog(context, session_catalog))
        }
    }
}

impl RestCatalogBuilder {
    /// Configures the catalog with a custom HTTP client.
    ///
    /// With SigV4 signing, the client must not follow redirects.
    pub fn with_client(mut self, client: Client) -> Self {
        self.inner = self.inner.with_client(client);
        self
    }

    /// Binds the session context forwarded with every catalog operation.
    ///
    /// If this is not called, [`load`](CatalogBuilder::load) creates a fresh
    /// [`SessionContext::empty`] context.
    pub fn with_session_context(mut self, context: SessionContext) -> Self {
        self.session_context = Some(context);
        self
    }

    /// Sets a custom auth manager, overriding the `rest.auth.type` configuration.
    ///
    /// The builder takes ownership of the manager. The loaded catalog shares it
    /// across authentication sessions and requests.
    pub fn with_auth_manager<M>(mut self, auth_manager: M) -> Self
    where M: AuthManager + 'static {
        self.inner = self.inner.with_auth_manager(auth_manager);
        self
    }
}

struct RestEndpoints {
    base: String,
    namespaces: String,
    rename_table: String,
}

impl RestEndpoints {
    fn new(config: &RestCatalogProperties) -> Self {
        let base = [config.uri().as_str(), "v1"]
            .into_iter()
            .chain(config.prefix().as_deref())
            .join("/");
        Self {
            namespaces: format!("{base}/namespaces"),
            rename_table: format!("{base}/tables/rename"),
            base,
        }
    }
}

struct RestCatalogClient {
    /// The manager that created `catalog_session`; retained so each request can
    /// derive authentication for its [`SessionContext`].
    auth_manager: Arc<dyn AuthManager>,
    /// The catalog-wide session passed to [`AuthManager::contextual_session`].
    catalog_session: Arc<dyn AuthSession>,
    /// Shared HTTP transport and configuration. It remains unauthenticated;
    /// request-time clones attach the contextual session.
    http_client: HttpClient,
    /// Runtime config is fetched from rest server and stored here.
    ///
    /// It could be different from the user config.
    config: RestCatalogProperties,
    props: HashMap<String, String>,
    /// Capabilities the server advertises (see [`RestSessionCatalog::supports_endpoint`]).
    endpoints: HashSet<Endpoint>,
    /// Tables reused when the server answers a load with `304 Not Modified`.
    table_cache: Option<TableCache>,
    urls: RestEndpoints,
}

impl Debug for RestCatalogClient {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        // Auth managers and sessions may contain secrets, so keep them out of
        // the catalog's derived Debug output just as HttpClient does.
        f.debug_struct("RestCatalogClient")
            .field("http_client", &self.http_client)
            .field("config", &self.config)
            .field("endpoints", &self.endpoints)
            .finish_non_exhaustive()
    }
}

impl RestCatalogClient {
    /// Resolves the auth manager: a `with_auth_manager` override wins,
    /// otherwise one is built from the `rest.auth.type` configuration.
    fn resolve_auth_manager(
        config: &RestCatalogProperties,
        props: &HashMap<String, String>,
        auth_manager_override: Option<Arc<dyn AuthManager>>,
    ) -> Result<Arc<dyn AuthManager>> {
        if let Some(auth_manager) = auth_manager_override {
            return Ok(auth_manager);
        }
        let mut auth_type = config.auth_type();
        if props.contains_key(REST_CATALOG_PROP_SIGV4_ENABLED) {
            tracing::warn!(
                "'{REST_CATALOG_PROP_SIGV4_ENABLED}' is deprecated; set \
                 '{REST_CATALOG_PROP_AUTH_TYPE}={AUTH_TYPE_SIGV4}' instead"
            );
        }
        if props
            .get(REST_CATALOG_PROP_SIGV4_ENABLED)
            .is_some_and(|value| value.eq_ignore_ascii_case("true"))
        {
            auth_type = &AuthType::SigV4;
        } else if !props.contains_key(REST_CATALOG_PROP_AUTH_TYPE)
            && OAuth2Manager::is_configured(props)
        {
            // Java parity (`AuthManagers`): make the inference visible so users
            // configure the type explicitly.
            auth_type = &AuthType::OAuth2;
            tracing::warn!(
                "Inferring {REST_CATALOG_PROP_AUTH_TYPE}={AUTH_TYPE_OAUTH2} from the configured \
                 OAuth properties; set it explicitly to avoid this warning"
            );
        }
        match auth_type {
            AuthType::None => Ok(Arc::new(NoopAuthManager)),
            AuthType::OAuth2 => Ok(Arc::new(OAuth2Manager::from_properties(props)?)),
            #[cfg(feature = "sigv4")]
            AuthType::SigV4 => {
                let delegate_type = props
                    .get(REST_CATALOG_PROP_SIGV4_DELEGATE_AUTH_TYPE)
                    .map(|value| value.to_ascii_lowercase());
                // OAuth2 even without a token: `/v1/config` may supply one.
                let delegate: Arc<dyn AuthManager> = match delegate_type.as_deref() {
                    Some(AUTH_TYPE_NONE) => Arc::new(NoopAuthManager),
                    Some(AUTH_TYPE_OAUTH2) | None => {
                        Arc::new(OAuth2Manager::from_properties(props)?)
                    }
                    Some(other) => {
                        return Err(Error::new(
                            ErrorKind::DataInvalid,
                            format!("Cannot delegate a SigV4 auth manager to {other} auth manager"),
                        ));
                    }
                };
                Ok(Arc::new(SigV4AuthManager::new(delegate)))
            }
            #[cfg(not(feature = "sigv4"))]
            AuthType::SigV4 => Err(Error::new(
                ErrorKind::FeatureUnsupported,
                "SigV4 authentication requires the `sigv4` feature of `iceberg-catalog-rest`",
            )),
            AuthType::Custom(other) => Err(Error::new(
                ErrorKind::DataInvalid,
                format!(
                    "unknown '{REST_CATALOG_PROP_AUTH_TYPE}': {other}; use \
                     `RestSessionCatalogBuilder::with_auth_manager` or \
                     `RestCatalogBuilder::with_auth_manager` to inject a custom auth manager"
                ),
            )),
        }
    }

    fn url_prefixed(&self, parts: &[&str]) -> String {
        std::iter::once(self.urls.base.as_str())
            .chain(parts.iter().copied())
            .join("/")
    }

    fn namespaces_endpoint(&self) -> &str {
        &self.urls.namespaces
    }

    fn namespace_endpoint(&self, ns: &NamespaceIdent) -> String {
        self.url_prefixed(&["namespaces", &ns.to_url_string()])
    }

    fn tables_endpoint(&self, ns: &NamespaceIdent) -> String {
        self.url_prefixed(&["namespaces", &ns.to_url_string(), "tables"])
    }

    fn rename_table_endpoint(&self) -> &str {
        &self.urls.rename_table
    }

    fn register_table_endpoint(&self, ns: &NamespaceIdent) -> String {
        self.url_prefixed(&["namespaces", &ns.to_url_string(), "register"])
    }

    fn unregister_table_endpoint(&self, table: &TableIdent) -> String {
        self.url_prefixed(&[
            "namespaces",
            &table.namespace.to_url_string(),
            "tables",
            &table.name,
            "unregister",
        ])
    }

    fn table_endpoint(&self, table: &TableIdent) -> String {
        self.url_prefixed(&[
            "namespaces",
            &table.namespace.to_url_string(),
            "tables",
            &table.name,
        ])
    }

    /// Initializes the runtime config, advertised endpoints, auth manager, and
    /// catalog authentication session shared by one REST catalog instance.
    async fn init(
        user_props: &HashMap<String, String>,
        client: Option<Client>,
        auth_manager_override: Option<Arc<dyn AuthManager>>,
    ) -> Result<Self> {
        let user_config = RestCatalogProperties::for_handshake(user_props)?;
        let auth_manager =
            Self::resolve_auth_manager(&user_config, user_props, auth_manager_override)?;
        let signs_requests = auth_manager.signs_requests();
        let client = match client {
            Some(client) => {
                if signs_requests {
                    tracing::warn!(
                        "Requests are signed, so the injected HTTP client must not follow redirects: \
                         a redirect to another host would carry the request's credentials"
                    );
                }
                client
            }
            None if signs_requests => Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .build()?,
            None => Client::default(),
        };
        let http_client =
            HttpClient::new(client, &user_config).with_signed_requests(signs_requests);
        // The init session lives only for the config handshake, so a
        // manager whose session guards a one-shot resource can release
        // it before deriving the catalog session.
        let catalog_config = {
            let init_session = auth_manager.init_session(&http_client, user_props).await?;
            Self::load_config(&http_client, init_session.as_ref(), &user_config).await?
        };
        // Use the advertised endpoints as-is, falling back to
        // `DEFAULT_ENDPOINTS` when absent or empty.
        let endpoints = match &catalog_config.endpoints {
            Some(advertised) if !advertised.is_empty() => advertised.iter().cloned().collect(),
            _ => crate::endpoint::DEFAULT_ENDPOINTS.clone(),
        };
        let mut props = catalog_config.defaults;
        props.extend(user_props.clone());
        props.extend(catalog_config.overrides);
        let config = RestCatalogProperties::from_properties(&props)?;
        let http_client = http_client.update_with(&config);
        // The manager is handed an unauthenticated client: its own
        // requests must not be signed by the session it is deriving.
        let catalog_session = auth_manager.catalog_session(&http_client, &props).await?;

        let table_cache = (config.table_cache_max_entries() > 0).then(|| {
            TableCache::builder()
                .max_capacity(config.table_cache_max_entries())
                .time_to_live(*config.table_cache_expire_after_write())
                .build()
        });

        Ok(Self {
            auth_manager,
            catalog_session,
            table_cache,
            urls: RestEndpoints::new(&config),
            config,
            props,
            http_client,
            endpoints,
        })
    }

    fn invalidate_table(&self, context: &SessionContext, table: &TableIdent) {
        if let Some(cache) = &self.table_cache {
            cache.invalidate(&(context.session_id().to_string(), table.clone()));
        }
    }

    /// Testing only: the bearer token the catalog session would attach.
    #[cfg(test)]
    async fn token(&self) -> Option<String> {
        self.http_client.token(self.catalog_session.as_ref()).await
    }

    /// Sends `request` with the authentication derived for `context`.
    async fn query_catalog(
        &self,
        context: &SessionContext,
        request: HttpRequest,
    ) -> Result<HttpResponse> {
        let session = self
            .auth_manager
            .contextual_session(context, Arc::clone(&self.catalog_session))
            .await?;
        self.http_client
            .query_catalog(session.as_ref(), request)
            .await
    }

    /// Loads the runtime config from the server using `user_config`.
    ///
    /// It's required for a REST catalog to update its config after creation.
    async fn load_config(
        http_client: &HttpClient,
        auth_session: &dyn AuthSession,
        user_config: &RestCatalogProperties,
    ) -> Result<CatalogConfig> {
        let mut request_builder =
            http_client.request(Method::GET, format!("{}/v1/config", user_config.uri()));

        if let Some(warehouse_location) = user_config.warehouse() {
            request_builder = request_builder.query(&[("warehouse", warehouse_location)]);
        }

        let request = HttpRequest::build(request_builder)?;

        let http_response = http_client.query_catalog(auth_session, request).await?;

        match http_response.status() {
            StatusCode::OK => deserialize_catalog_response(http_response),
            _ => Err(deserialize_unexpected_catalog_error(
                http_response,
                http_client.disable_header_redaction(),
            )),
        }
    }
}

/// A [`Catalog`]-compatible façade over [`RestSessionCatalog`].
///
/// Every operation is forwarded with the single [`SessionContext`] selected by
/// [`RestCatalogBuilder`]. Use [`RestSessionCatalog`] when the caller needs to
/// provide a context per operation.
#[derive(Debug)]
pub struct RestCatalog {
    session_context: SessionContext,
    inner: Arc<RestSessionCatalog>,
}

impl RestCatalog {
    #[cfg(test)]
    async fn new(
        context: SessionContext,
        config: RestCatalogTestFixture,
        auth_manager: Option<Box<dyn AuthManager>>,
        storage_factory: Option<Arc<dyn StorageFactory>>,
        runtime: Runtime,
        kms_client: Option<Arc<dyn KeyManagementClient>>,
    ) -> Result<Self> {
        let session_catalog = Arc::new(
            RestSessionCatalog::new(config, auth_manager, storage_factory, runtime, kms_client)
                .await?,
        );

        Ok(Self::from_session_catalog(context, session_catalog))
    }

    fn from_session_catalog(context: SessionContext, inner: Arc<RestSessionCatalog>) -> Self {
        Self {
            session_context: context,
            inner,
        }
    }

    /// Loads a table, asking the server for only the snapshots `snapshots` selects.
    ///
    /// See [`RestSessionCatalog::load_table_with_snapshots`].
    pub async fn load_table_with_snapshots(
        &self,
        table_ident: &TableIdent,
        snapshots: SnapshotLoadingMode,
    ) -> Result<Table> {
        self.inner
            .load_table_with_snapshots(&self.session_context, table_ident, snapshots)
            .await
    }

    #[cfg(test)]
    fn client(&self) -> &RestCatalogClient {
        &self.inner.client
    }
}

/// Every operation forwards to its [`RestSessionCatalog`] equivalent with the
/// bound [`SessionContext`]; see that implementation for the REST-specific
/// behavior.
#[async_trait]
impl Catalog for RestCatalog {
    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> Result<Vec<NamespaceIdent>> {
        self.inner
            .list_namespaces(&self.session_context, parent)
            .await
    }

    async fn create_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> Result<Namespace> {
        self.inner
            .create_namespace(&self.session_context, namespace, properties)
            .await
    }

    async fn get_namespace(&self, namespace: &NamespaceIdent) -> Result<Namespace> {
        self.inner
            .get_namespace(&self.session_context, namespace)
            .await
    }

    async fn namespace_exists(&self, ns: &NamespaceIdent) -> Result<bool> {
        self.inner.namespace_exists(&self.session_context, ns).await
    }

    async fn update_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> Result<()> {
        self.inner
            .update_namespace(&self.session_context, namespace, properties)
            .await
    }

    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> Result<()> {
        self.inner
            .drop_namespace(&self.session_context, namespace)
            .await
    }

    async fn list_tables(&self, namespace: &NamespaceIdent) -> Result<Vec<TableIdent>> {
        self.inner
            .list_tables(&self.session_context, namespace)
            .await
    }

    async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        creation: TableCreation,
    ) -> Result<Table> {
        self.inner
            .create_table(&self.session_context, namespace, creation)
            .await
    }

    async fn load_table(&self, table_ident: &TableIdent) -> Result<Table> {
        self.inner
            .load_table(&self.session_context, table_ident)
            .await
    }

    async fn drop_table(&self, table: &TableIdent) -> Result<()> {
        self.inner.drop_table(&self.session_context, table).await
    }

    async fn purge_table(&self, table: &TableIdent) -> Result<()> {
        self.inner.purge_table(&self.session_context, table).await
    }

    async fn table_exists(&self, table: &TableIdent) -> Result<bool> {
        self.inner.table_exists(&self.session_context, table).await
    }

    async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> Result<()> {
        self.inner
            .rename_table(&self.session_context, src, dest)
            .await
    }

    async fn register_table(
        &self,
        table_ident: &TableIdent,
        metadata_location: String,
    ) -> Result<Table> {
        self.inner
            .register_table(&self.session_context, table_ident, metadata_location)
            .await
    }

    async fn unregister_table(&self, table_ident: &TableIdent) -> Result<Table> {
        self.inner
            .unregister_table(&self.session_context, table_ident)
            .await
    }

    async fn update_table(&self, commit: TableCommit) -> Result<UpdateTableResult> {
        self.inner.update_table(&self.session_context, commit).await
    }
}

/// REST catalog implementation of [`SessionCatalog`].
///
/// Each operation accepts a [`SessionContext`]. REST configuration, the auth manager, the catalog
/// authentication session, and HTTP client are initialized during
/// [`RestSessionCatalogBuilder::load`]. Each REST request uses the contextual authentication
/// session returned by the manager.
pub struct RestSessionCatalog {
    name: String,
    client: RestCatalogClient,
    /// Storage factory for creating FileIO instances.
    storage_factory: Option<Arc<dyn StorageFactory>>,
    runtime: Runtime,
    /// Optional KMS client for encrypted tables.
    kms_client: Option<Arc<dyn KeyManagementClient>>,
}

impl Debug for RestSessionCatalog {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RestSessionCatalog")
            .field("name", &self.name)
            .field("client", &self.client)
            .finish_non_exhaustive()
    }
}

impl RestSessionCatalog {
    #[cfg(test)]
    async fn new(
        config: RestCatalogTestFixture,
        auth_manager_override: Option<Box<dyn AuthManager>>,
        storage_factory: Option<Arc<dyn StorageFactory>>,
        runtime: Runtime,
        kms_client: Option<Arc<dyn KeyManagementClient>>,
    ) -> Result<Self> {
        let props = config.into_props();
        let client =
            RestCatalogClient::init(&props, None, auth_manager_override.map(Arc::from)).await?;
        Ok(Self {
            name: "test".to_string(),
            client,
            storage_factory,
            runtime,
            kms_client,
        })
    }

    /// Sends a DELETE request for the given table, optionally requesting purge.
    async fn delete_table(
        &self,
        context: &SessionContext,
        table: &TableIdent,
        purge: bool,
    ) -> Result<()> {
        let client = &self.client;

        let mut request_builder = client
            .http_client
            .request(Method::DELETE, client.table_endpoint(table));

        if purge {
            request_builder = request_builder.query(&[("purgeRequested", "true")]);
        }

        let request = HttpRequest::build(request_builder)?;
        client.invalidate_table(context, table);
        let http_response = client.query_catalog(context, request).await?;

        match http_response.status() {
            StatusCode::NO_CONTENT | StatusCode::OK => Ok(()),
            StatusCode::NOT_FOUND => Err(Error::new(
                ErrorKind::TableNotFound,
                "Tried to drop a table that does not exist",
            )),
            _ => Err(deserialize_unexpected_catalog_error(
                http_response,
                client.http_client.disable_header_redaction(),
            )),
        }
    }

    #[cfg(test)]
    fn client(&self) -> &RestCatalogClient {
        &self.client
    }

    /// Returns whether the server supports `endpoint`, per the `endpoints` it
    /// advertised in `GET /v1/config` (or a default base set when it advertised
    /// none).
    pub(crate) async fn supports_endpoint(&self, endpoint: &Endpoint) -> Result<bool> {
        Ok(self.client.endpoints.contains(endpoint))
    }

    /// Issue a `HEAD` request to `url` and interpret it as an existence check:
    /// `2xx` means it exists, `404` means it doesn't.
    async fn check_exists_via_head(
        &self,
        context: &SessionContext,
        client: &RestCatalogClient,
        url: String,
    ) -> Result<bool> {
        let request = HttpRequest::build(client.http_client.request(Method::HEAD, url))?;
        let http_response = client.query_catalog(context, request).await?;

        match http_response.status() {
            StatusCode::NO_CONTENT | StatusCode::OK => Ok(true),
            StatusCode::NOT_FOUND => Ok(false),
            _ => Err(deserialize_unexpected_catalog_error(
                http_response,
                client.http_client.disable_header_redaction(),
            )),
        }
    }

    async fn load_file_io(
        &self,
        metadata_location: Option<&str>,
        extra_config: Option<HashMap<String, String>>,
        storage_credentials: Option<Vec<StorageCredential>>,
    ) -> Result<FileIO> {
        let mut props = self.client.props.clone();
        if let Some(config) = extra_config {
            props.extend(config);
        }

        // If the warehouse is a logical identifier instead of a URL we don't want
        // to raise an exception
        let warehouse_path = match self.client.config.warehouse().as_deref() {
            Some(url) if Url::parse(url).is_ok() => Some(url),
            Some(_) => None,
            None => None,
        };

        if metadata_location.or(warehouse_path).is_none() {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "Unable to load file io, neither warehouse nor metadata location is set!",
            ));
        }

        // Require a StorageFactory to be provided
        let factory = self
            .storage_factory
            .clone()
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::Unexpected,
                    "StorageFactory must be provided for REST catalog table operations. Use `with_storage_factory` to configure it.",
                )
            })?;

        let config = StorageConfig::builder()
            .props(props)
            .storage_credentials(storage_credentials.unwrap_or_default())
            .build();
        let file_io = FileIOBuilder::new(factory).with_config(config).build();

        Ok(file_io)
    }

    /// Loads a table, asking the server for only the snapshots `snapshots` selects.
    ///
    /// [`SessionCatalog::load_table`] omits the `snapshots` query parameter, so the
    /// server applies its default of [`SnapshotLoadingMode::All`].
    pub async fn load_table_with_snapshots(
        &self,
        context: &SessionContext,
        table_ident: &TableIdent,
        snapshots: SnapshotLoadingMode,
    ) -> Result<Table> {
        self.load_table_inner(context, table_ident, Some(snapshots))
            .await
    }

    /// Table-vended FileIO properties take precedence over resolved catalog properties.
    async fn load_table_inner(
        &self,
        context: &SessionContext,
        table_ident: &TableIdent,
        snapshots: Option<SnapshotLoadingMode>,
    ) -> Result<Table> {
        let client = &self.client;
        // A refs-only table must not be served to a load that expects every snapshot.
        let cache = client
            .table_cache
            .as_ref()
            .filter(|_| !matches!(snapshots, Some(SnapshotLoadingMode::Refs)))
            .map(|cache| {
                let key = (context.session_id().to_string(), table_ident.clone());
                (cache, key)
            });
        let cached = cache.as_ref().and_then(|(cache, key)| cache.get(key));

        let mut request_builder = client
            .http_client
            .request(Method::GET, client.table_endpoint(table_ident));
        if let Some(snapshots) = snapshots {
            request_builder = request_builder.query(&[("snapshots", snapshots.as_str())]);
        }
        if let Some((etag, _)) = &cached {
            request_builder = request_builder.header(header::IF_NONE_MATCH, etag);
        }
        let request = HttpRequest::build(request_builder)?;

        let http_response = client.query_catalog(context, request).await?;

        let (response, etag) = match http_response.status() {
            StatusCode::OK => {
                let etag = http_response
                    .headers()
                    .get(header::ETAG)
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_string);
                (
                    deserialize_catalog_response::<LoadTableResult>(http_response)?,
                    etag,
                )
            }
            StatusCode::NOT_MODIFIED => {
                return cached.map(|(_, table)| table).ok_or_else(|| {
                    Error::new(
                        ErrorKind::Unexpected,
                        "Received 304 Not Modified for a table load without If-None-Match",
                    )
                });
            }
            StatusCode::NOT_FOUND => {
                client.invalidate_table(context, table_ident);
                return Err(Error::new(
                    ErrorKind::TableNotFound,
                    "Tried to load a table that does not exist",
                ));
            }
            _ => {
                return Err(deserialize_unexpected_catalog_error(
                    http_response,
                    client.http_client.disable_header_redaction(),
                ));
            }
        };

        let vends_credentials = response
            .storage_credentials
            .as_ref()
            .is_some_and(|credentials| !credentials.is_empty())
            || response
                .config
                .keys()
                .any(|key| is_short_lived_credential(key));

        let file_io = self
            .load_file_io(
                response.metadata_location.as_deref(),
                Some(response.config),
                response.storage_credentials,
            )
            .await?;

        let mut table_builder = Table::builder()
            .identifier(table_ident.clone())
            .file_io(file_io)
            .metadata(response.metadata)
            .runtime(self.runtime.clone());
        if let Some(kms_client) = self.kms_client.clone() {
            table_builder = table_builder.kms_client(kms_client);
        }
        if let Some(labels) = response.labels {
            table_builder = table_builder.labels(labels);
        }

        let table = if let Some(metadata_location) = response.metadata_location {
            table_builder.metadata_location(metadata_location).build()
        } else {
            table_builder.build()
        }?;

        // A load racing a change to this table may cache the pre-change table;
        // the next load's `If-None-Match` check replaces it.
        if let Some((cache, key)) = cache {
            match etag {
                Some(etag) if !vends_credentials => cache.insert(key, (etag, table.clone())),
                _ => cache.invalidate(&key),
            }
        }
        Ok(table)
    }
}

/// All requests and expected responses are derived from the REST catalog API spec:
/// <https://github.com/apache/iceberg/blob/main/open-api/rest-catalog-open-api.yaml>
#[async_trait]
impl SessionCatalog for RestSessionCatalog {
    async fn list_namespaces(
        &self,
        context: &SessionContext,
        parent: Option<&NamespaceIdent>,
    ) -> Result<Vec<NamespaceIdent>> {
        let client = &self.client;
        let endpoint = client.namespaces_endpoint();
        let mut namespaces = Vec::new();
        // An empty initial token explicitly opts in to pagination.
        let mut next_token = client.config.page_size().map(|_| String::new());

        loop {
            let mut request = client.http_client.request(Method::GET, endpoint);

            if let Some(page_size) = client.config.page_size() {
                request = request.query(&[("pageSize", page_size)]);
            }

            // Filter on `parent={namespace}` if a parent namespace exists.
            if let Some(ns) = parent {
                request = request.query(&[("parent", ns.to_url_string())]);
            }

            if let Some(token) = next_token {
                request = request.query(&[("pageToken", token)]);
            }

            let http_response = client
                .query_catalog(context, HttpRequest::build(request)?)
                .await?;

            match http_response.status() {
                StatusCode::OK => {
                    let response =
                        deserialize_catalog_response::<ListNamespaceResponse>(http_response)?;

                    namespaces.extend(response.namespaces);

                    match response.next_page_token {
                        Some(token) => next_token = Some(token),
                        None => break,
                    }
                }
                StatusCode::NOT_FOUND => {
                    return Err(Error::new(
                        ErrorKind::NamespaceNotFound,
                        "The parent parameter of the namespace provided does not exist",
                    ));
                }
                _ => {
                    return Err(deserialize_unexpected_catalog_error(
                        http_response,
                        client.http_client.disable_header_redaction(),
                    ));
                }
            }
        }

        Ok(namespaces)
    }

    async fn create_namespace(
        &self,
        context: &SessionContext,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> Result<Namespace> {
        let client = &self.client;

        let request = HttpRequest::build(
            client
                .http_client
                .request(Method::POST, client.namespaces_endpoint())
                .json(&CreateNamespaceRequest {
                    namespace: namespace.clone(),
                    properties,
                }),
        )?;

        let http_response = client.query_catalog(context, request).await?;

        match http_response.status() {
            StatusCode::OK => {
                let response = deserialize_catalog_response::<NamespaceResponse>(http_response)?;
                Ok(Namespace::from(response))
            }
            StatusCode::CONFLICT => Err(Error::new(
                ErrorKind::NamespaceAlreadyExists,
                "Tried to create a namespace that already exists",
            )),
            _ => Err(deserialize_unexpected_catalog_error(
                http_response,
                client.http_client.disable_header_redaction(),
            )),
        }
    }

    async fn get_namespace(
        &self,
        context: &SessionContext,
        namespace: &NamespaceIdent,
    ) -> Result<Namespace> {
        let client = &self.client;

        let request = HttpRequest::build(
            client
                .http_client
                .request(Method::GET, client.namespace_endpoint(namespace)),
        )?;

        let http_response = client.query_catalog(context, request).await?;

        match http_response.status() {
            StatusCode::OK => {
                let response = deserialize_catalog_response::<NamespaceResponse>(http_response)?;
                Ok(Namespace::from(response))
            }
            StatusCode::NOT_FOUND => Err(Error::new(
                ErrorKind::NamespaceNotFound,
                "Tried to get a namespace that does not exist",
            )),
            _ => Err(deserialize_unexpected_catalog_error(
                http_response,
                client.http_client.disable_header_redaction(),
            )),
        }
    }

    async fn namespace_exists(
        &self,
        context: &SessionContext,
        ns: &NamespaceIdent,
    ) -> Result<bool> {
        // Prefer a cheap HEAD when the server advertises it; otherwise fall back
        // to loading the namespace (GET) and treating a missing namespace as
        // `false`, so this still works against servers that don't advertise the
        // HEAD route.
        if !self.supports_endpoint(&V1_NAMESPACE_EXISTS).await? {
            return match self.get_namespace(context, ns).await {
                Ok(_) => Ok(true),
                Err(e) if e.kind() == ErrorKind::NamespaceNotFound => Ok(false),
                Err(e) => Err(e),
            };
        }

        let client = &self.client;
        self.check_exists_via_head(context, client, client.namespace_endpoint(ns))
            .await
    }

    async fn update_namespace(
        &self,
        _context: &SessionContext,
        _namespace: &NamespaceIdent,
        _properties: HashMap<String, String>,
    ) -> Result<()> {
        Err(Error::new(
            ErrorKind::FeatureUnsupported,
            "Updating namespace not supported yet!",
        ))
    }

    async fn drop_namespace(
        &self,
        context: &SessionContext,
        namespace: &NamespaceIdent,
    ) -> Result<()> {
        let client = &self.client;

        let request = HttpRequest::build(
            client
                .http_client
                .request(Method::DELETE, client.namespace_endpoint(namespace)),
        )?;

        let http_response = client.query_catalog(context, request).await?;

        match http_response.status() {
            StatusCode::NO_CONTENT | StatusCode::OK => Ok(()),
            StatusCode::NOT_FOUND => Err(Error::new(
                ErrorKind::NamespaceNotFound,
                "Tried to drop a namespace that does not exist",
            )),
            _ => Err(deserialize_unexpected_catalog_error(
                http_response,
                client.http_client.disable_header_redaction(),
            )),
        }
    }

    async fn list_tables(
        &self,
        context: &SessionContext,
        namespace: &NamespaceIdent,
    ) -> Result<Vec<TableIdent>> {
        let client = &self.client;
        let endpoint = client.tables_endpoint(namespace);
        let mut identifiers = Vec::new();
        // An empty initial token explicitly opts in to pagination.
        let mut next_token = client.config.page_size().map(|_| String::new());

        loop {
            let mut request = client.http_client.request(Method::GET, endpoint.clone());

            if let Some(page_size) = client.config.page_size() {
                request = request.query(&[("pageSize", page_size)]);
            }

            if let Some(token) = next_token {
                request = request.query(&[("pageToken", token)]);
            }

            let http_response = client
                .query_catalog(context, HttpRequest::build(request)?)
                .await?;

            match http_response.status() {
                StatusCode::OK => {
                    let response =
                        deserialize_catalog_response::<ListTablesResponse>(http_response)?;

                    identifiers.extend(response.identifiers);

                    match response.next_page_token {
                        Some(token) => next_token = Some(token),
                        None => break,
                    }
                }
                StatusCode::NOT_FOUND => {
                    return Err(Error::new(
                        ErrorKind::NamespaceNotFound,
                        "Tried to list tables of a namespace that does not exist",
                    ));
                }
                _ => {
                    return Err(deserialize_unexpected_catalog_error(
                        http_response,
                        client.http_client.disable_header_redaction(),
                    ));
                }
            }
        }

        Ok(identifiers)
    }

    /// Create a new table inside the namespace.
    ///
    /// Table-vended FileIO properties take precedence over resolved catalog properties.
    async fn create_table(
        &self,
        context: &SessionContext,
        namespace: &NamespaceIdent,
        creation: TableCreation,
    ) -> Result<Table> {
        let client = &self.client;

        let table_ident = TableIdent::new(namespace.clone(), creation.name.clone());

        let request = HttpRequest::build(
            client
                .http_client
                .request(Method::POST, client.tables_endpoint(namespace))
                .json(&CreateTableRequest {
                    name: creation.name,
                    location: creation.location,
                    schema: creation.schema,
                    // Servers that parse the request with Iceberg Java's
                    // `PartitionSpecParser` (e.g. Polaris) require `spec-id`, and
                    // reject the request when it is omitted. A new table's first
                    // spec always has id 0, which is what the Java client sends.
                    partition_spec: creation.partition_spec.map(|spec| {
                        if spec.spec_id().is_some() {
                            spec
                        } else {
                            spec.with_spec_id(0)
                        }
                    }),
                    write_order: creation.sort_order,
                    stage_create: Some(false),
                    properties: creation.properties,
                }),
        )?;

        let http_response = client.query_catalog(context, request).await?;

        let response = match http_response.status() {
            StatusCode::OK => deserialize_catalog_response::<LoadTableResult>(http_response)?,
            StatusCode::NOT_FOUND => {
                return Err(Error::new(
                    ErrorKind::NamespaceNotFound,
                    "Tried to create a table under a namespace that does not exist",
                ));
            }
            StatusCode::CONFLICT => {
                return Err(Error::new(
                    ErrorKind::TableAlreadyExists,
                    "The table already exists",
                ));
            }
            _ => {
                return Err(deserialize_unexpected_catalog_error(
                    http_response,
                    client.http_client.disable_header_redaction(),
                ));
            }
        };

        let metadata_location = response.metadata_location.as_ref().ok_or(Error::new(
            ErrorKind::DataInvalid,
            "Metadata location missing in `create_table` response!",
        ))?;

        let file_io = self
            .load_file_io(
                Some(metadata_location),
                Some(response.config),
                response.storage_credentials,
            )
            .await?;

        let mut table_builder = Table::builder()
            .identifier(table_ident.clone())
            .file_io(file_io)
            .metadata(response.metadata)
            .runtime(self.runtime.clone());
        if let Some(kms_client) = self.kms_client.clone() {
            table_builder = table_builder.kms_client(kms_client);
        }
        if let Some(labels) = response.labels {
            table_builder = table_builder.labels(labels);
        }

        if let Some(metadata_location) = response.metadata_location {
            table_builder.metadata_location(metadata_location).build()
        } else {
            table_builder.build()
        }
    }

    async fn load_table(
        &self,
        context: &SessionContext,
        table_ident: &TableIdent,
    ) -> Result<Table> {
        self.load_table_inner(context, table_ident, None).await
    }

    /// Drop a table from the catalog.
    async fn drop_table(&self, context: &SessionContext, table: &TableIdent) -> Result<()> {
        self.delete_table(context, table, false).await
    }

    /// Drop a table from the catalog and purge its data by sending
    /// `purgeRequested=true` to the REST server.
    async fn purge_table(&self, context: &SessionContext, table: &TableIdent) -> Result<()> {
        self.delete_table(context, table, true).await
    }

    /// Check if a table exists in the catalog.
    async fn table_exists(&self, context: &SessionContext, table: &TableIdent) -> Result<bool> {
        // Prefer a cheap HEAD when the server advertises it; otherwise fall back
        // to loading the table (GET) and treating a missing table as `false`, so
        // this still works against servers that don't advertise the HEAD route.
        if !self.supports_endpoint(&V1_TABLE_EXISTS).await? {
            return match self.load_table(context, table).await {
                Ok(_) => Ok(true),
                Err(e) if e.kind() == ErrorKind::TableNotFound => Ok(false),
                Err(e) => Err(e),
            };
        }

        let client = &self.client;
        self.check_exists_via_head(context, client, client.table_endpoint(table))
            .await
    }

    /// Rename a table in the catalog.
    async fn rename_table(
        &self,
        context: &SessionContext,
        src: &TableIdent,
        dest: &TableIdent,
    ) -> Result<()> {
        let client = &self.client;

        let request = HttpRequest::build(
            client
                .http_client
                .request(Method::POST, client.rename_table_endpoint())
                .json(&RenameTableRequest {
                    source: src.clone(),
                    destination: dest.clone(),
                }),
        )?;

        client.invalidate_table(context, src);
        let http_response = client.query_catalog(context, request).await?;

        match http_response.status() {
            StatusCode::NO_CONTENT | StatusCode::OK => Ok(()),
            StatusCode::NOT_FOUND => Err(Error::new(
                ErrorKind::TableNotFound,
                "Tried to rename a table that does not exist (is the namespace correct?)",
            )),
            StatusCode::CONFLICT => Err(Error::new(
                ErrorKind::TableAlreadyExists,
                "Tried to rename a table to a name that already exists",
            )),
            _ => Err(deserialize_unexpected_catalog_error(
                http_response,
                client.http_client.disable_header_redaction(),
            )),
        }
    }

    async fn register_table(
        &self,
        context: &SessionContext,
        table_ident: &TableIdent,
        metadata_location: String,
    ) -> Result<Table> {
        let client = &self.client;

        let request = HttpRequest::build(
            client
                .http_client
                .request(
                    Method::POST,
                    client.register_table_endpoint(table_ident.namespace()),
                )
                .json(&RegisterTableRequest {
                    name: table_ident.name.clone(),
                    metadata_location: metadata_location.clone(),
                    overwrite: Some(false),
                }),
        )?;

        client.invalidate_table(context, table_ident);
        let http_response = client.query_catalog(context, request).await?;

        let response: LoadTableResult = match http_response.status() {
            StatusCode::OK => deserialize_catalog_response::<LoadTableResult>(http_response)?,
            StatusCode::NOT_FOUND => {
                return Err(Error::new(
                    ErrorKind::NamespaceNotFound,
                    "The namespace specified does not exist.",
                ));
            }
            StatusCode::CONFLICT => {
                return Err(Error::new(
                    ErrorKind::TableAlreadyExists,
                    "The given table already exists.",
                ));
            }
            _ => {
                return Err(deserialize_unexpected_catalog_error(
                    http_response,
                    client.http_client.disable_header_redaction(),
                ));
            }
        };

        let metadata_location = response.metadata_location.as_ref().ok_or(Error::new(
            ErrorKind::DataInvalid,
            "Metadata location missing in `register_table` response!",
        ))?;

        let file_io = self
            .load_file_io(
                Some(metadata_location),
                Some(response.config),
                response.storage_credentials,
            )
            .await?;

        let mut table_builder = Table::builder()
            .identifier(table_ident.clone())
            .file_io(file_io)
            .metadata(response.metadata)
            .metadata_location(metadata_location.clone())
            .runtime(self.runtime.clone());
        if let Some(kms_client) = self.kms_client.clone() {
            table_builder = table_builder.kms_client(kms_client);
        }
        if let Some(labels) = response.labels {
            table_builder = table_builder.labels(labels);
        }
        table_builder.build()
    }

    async fn unregister_table(
        &self,
        context: &SessionContext,
        table_ident: &TableIdent,
    ) -> Result<Table> {
        if !self.supports_endpoint(&V1_UNREGISTER_TABLE).await? {
            return Err(Error::new(
                ErrorKind::FeatureUnsupported,
                "The catalog does not support unregistering tables",
            ));
        }

        let client = &self.client;
        let request = HttpRequest::build(
            client
                .http_client
                .request(Method::POST, client.unregister_table_endpoint(table_ident)),
        )?;

        client.invalidate_table(context, table_ident);
        let http_response = client.query_catalog(context, request).await?;

        let response: UnregisterTableResult = match http_response.status() {
            StatusCode::OK => deserialize_catalog_response(http_response).map_err(|error| {
                Error::new(ErrorKind::DataInvalid, "Invalid unregister table response")
                    .with_source(error)
            })?,
            StatusCode::NOT_FOUND => {
                return Err(Error::new(
                    ErrorKind::TableNotFound,
                    "Tried to unregister a table that does not exist",
                ));
            }
            _ => {
                return Err(deserialize_unexpected_catalog_error(
                    http_response,
                    client.http_client.disable_header_redaction(),
                ));
            }
        };

        let file_io = self
            .load_file_io(Some(&response.metadata_location), None, None)
            .await?;
        let mut builder = Table::builder()
            .identifier(table_ident.clone())
            .metadata(response.metadata)
            .metadata_location(response.metadata_location)
            .file_io(file_io)
            .runtime(self.runtime.clone())
            .readonly(true);
        if let Some(kms_client) = self.kms_client.clone() {
            builder = builder.kms_client(kms_client);
        }
        builder.build()
    }

    async fn update_table(
        &self,
        context: &SessionContext,
        mut commit: TableCommit,
    ) -> Result<UpdateTableResult> {
        let client = &self.client;

        let request = HttpRequest::build(
            client
                .http_client
                .request(Method::POST, client.table_endpoint(commit.identifier()))
                .json(&CommitTableRequest {
                    identifier: Some(commit.identifier().clone()),
                    requirements: commit.take_requirements(),
                    updates: commit.take_updates(),
                }),
        )?;

        client.invalidate_table(context, commit.identifier());
        let http_response = client.query_catalog(context, request).await?;

        let response: CommitTableResponse = match http_response.status() {
            StatusCode::OK => deserialize_catalog_response(http_response)?,
            StatusCode::NOT_FOUND => {
                return Err(Error::new(
                    ErrorKind::TableNotFound,
                    "Tried to update a table that does not exist",
                ));
            }
            StatusCode::CONFLICT => {
                return Err(Error::new(
                    ErrorKind::Commit(CommitErrorKind::Conflict),
                    "Commit conflict, one or more requirements failed. The client may retry.",
                )
                .with_retryable(true));
            }
            StatusCode::INTERNAL_SERVER_ERROR
            | StatusCode::BAD_GATEWAY
            | StatusCode::SERVICE_UNAVAILABLE
            | StatusCode::GATEWAY_TIMEOUT => {
                return Err(Error::new(
                    ErrorKind::Commit(CommitErrorKind::StateUnknown),
                    "The catalog failed with a server error; the commit state is unknown.",
                )
                .with_source(deserialize_unexpected_catalog_error(
                    http_response,
                    client.http_client.disable_header_redaction(),
                )));
            }
            _ => {
                return Err(deserialize_unexpected_catalog_error(
                    http_response,
                    client.http_client.disable_header_redaction(),
                ));
            }
        };

        Ok(UpdateTableResult::builder()
            .metadata_location(response.metadata_location)
            .metadata(response.metadata)
            .build())
    }
}

/// Builder for an unbound [`RestSessionCatalog`].
///
/// Unlike [`RestCatalogBuilder`], the resulting catalog accepts a
/// [`SessionContext`] with each [`SessionCatalog`] operation.
#[derive(Debug, Default)]
pub struct RestSessionCatalogBuilder {
    client: Option<Client>,
    auth_manager: Option<Box<dyn AuthManager>>,
    storage_factory: Option<Arc<dyn StorageFactory>>,
    kms_client_factory: Option<Arc<dyn KmsClientFactory>>,
    runtime: Option<Runtime>,
}

impl RestSessionCatalogBuilder {
    /// Configures the catalog with a custom HTTP client.
    ///
    /// With SigV4 signing, the client must not follow redirects.
    pub fn with_client(mut self, client: Client) -> Self {
        self.client = Some(client);
        self
    }

    /// Sets a custom auth manager, overriding the `rest.auth.type` configuration.
    ///
    /// The builder takes ownership of the manager. The loaded catalog shares it
    /// across authentication sessions and requests.
    pub fn with_auth_manager<M>(mut self, auth_manager: M) -> Self
    where M: AuthManager + 'static {
        self.auth_manager = Some(Box::new(auth_manager));
        self
    }

    /// Set a custom StorageFactory to use for storage operations.
    ///
    /// When a StorageFactory is provided, the catalog will use it to build FileIO
    /// instances for all storage operations instead of using the default factory.
    ///
    /// # Arguments
    ///
    /// * `storage_factory` - The StorageFactory to use for creating storage instances
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// use iceberg::io::StorageFactory;
    /// use iceberg_catalog_rest::RestSessionCatalogBuilder;
    /// use iceberg_storage_opendal::OpenDalStorageFactory;
    /// use std::sync::Arc;
    ///
    /// let catalog = RestSessionCatalogBuilder::default()
    ///     .with_storage_factory(Arc::new(OpenDalStorageFactory::S3 {
    ///         customized_credential_load: None,
    ///     }))
    ///     .load("my_catalog", props)
    ///     .await?;
    /// ```
    pub fn with_storage_factory(mut self, storage_factory: Arc<dyn StorageFactory>) -> Self {
        self.storage_factory = Some(storage_factory);
        self
    }

    /// Set a [`KmsClientFactory`] to enable table encryption.
    ///
    /// When provided, the catalog calls the factory once during
    /// [`load`](Self::load) with the catalog properties to create a shared
    /// [`KeyManagementClient`].
    /// That client is then passed to each table's `TableBuilder` so tables
    /// with `encryption.key-id` set can construct an `EncryptionManager`.
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// use iceberg::encryption::kms::KmsClientFactory;
    /// use iceberg_catalog_rest::RestSessionCatalogBuilder;
    /// use std::sync::Arc;
    ///
    /// let catalog = RestSessionCatalogBuilder::default()
    ///     .with_kms_client_factory(Arc::new(MyKmsClientFactory))
    ///     .load("my_catalog", props)
    ///     .await?;
    /// ```
    pub fn with_kms_client_factory(
        mut self,
        kms_client_factory: Arc<dyn KmsClientFactory>,
    ) -> Self {
        self.kms_client_factory = Some(kms_client_factory);
        self
    }

    /// Set a custom tokio Runtime to use for spawning async tasks.
    ///
    /// When a Runtime is provided, the catalog will propagate it to all tables
    /// it creates. Tasks such as scan planning and delete file processing
    /// will be spawned on this runtime.
    pub fn with_runtime(mut self, runtime: Runtime) -> Self {
        self.runtime = Some(runtime);
        self
    }

    /// Creates a new session catalog instance.
    ///
    /// Completes the server configuration handshake and initializes authentication.
    ///
    /// # Errors
    /// Returns an error if configuration, authentication, or the server handshake fails.
    pub fn load(
        self,
        name: impl Into<String>,
        props: HashMap<String, String>,
    ) -> impl Future<Output = Result<RestSessionCatalog>> + Send {
        let name = name.into();
        async move {
            if name.trim().is_empty() {
                return Err(Error::new(
                    ErrorKind::DataInvalid,
                    "Catalog name is required",
                ));
            }
            if props
                .get(REST_CATALOG_PROP_URI)
                .is_none_or(String::is_empty)
            {
                return Err(Error::new(
                    ErrorKind::DataInvalid,
                    "Catalog uri is required",
                ));
            }

            let runtime = self.runtime.unwrap_or_else(Runtime::current);
            let kms_client = match self.kms_client_factory {
                Some(factory) => Some(factory.create_kms_client(&props).await?),
                None => None,
            };
            let client =
                RestCatalogClient::init(&props, self.client, self.auth_manager.map(Arc::from))
                    .await?;
            Ok(RestSessionCatalog {
                name,
                client,
                storage_factory: self.storage_factory,
                runtime,
                kms_client,
            })
        }
    }
}

#[cfg(test)]
pub(crate) use tests::RestCatalogTestFixture;

#[cfg(test)]
mod tests {
    use std::fs::File;
    use std::io::{BufReader, Write};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use chrono::{TimeZone, Utc};
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use iceberg::io::LocalFsStorageFactory;
    use iceberg::spec::{
        FormatVersion, NestedField, NullOrder, Operation, PrimitiveType, Schema, Snapshot,
        SnapshotLog, SortDirection, SortField, SortOrder, Summary, Transform, Type,
        UnboundPartitionField, UnboundPartitionSpec,
    };
    use iceberg::transaction::{ApplyTransactionAction, Transaction};
    use iceberg::{FieldLabels, Labels};
    use iceberg_test_utils::test_runtime;
    use mockito::{Matcher, Mock, Server, ServerGuard};
    use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
    use rstest::rstest;
    use serde_json::json;
    use typed_builder::TypedBuilder;
    use uuid::uuid;

    use super::*;
    use crate::auth::AuthSession;
    use crate::properties::{
        REST_CATALOG_PROP_PAGE_SIZE, REST_CATALOG_PROP_TABLE_CACHE_EXPIRE_AFTER_WRITE_MS,
        REST_CATALOG_PROP_TABLE_CACHE_MAX_ENTRIES, REST_CATALOG_PROP_WAREHOUSE,
    };
    use crate::request::HttpRequest;

    #[derive(TypedBuilder)]
    pub(crate) struct RestCatalogTestFixture {
        uri: String,
        #[builder(default, setter(strip_option))]
        warehouse: Option<String>,
        #[builder(default)]
        props: HashMap<String, String>,
    }

    impl RestCatalogTestFixture {
        pub(super) fn into_props(mut self) -> HashMap<String, String> {
            self.props
                .insert(REST_CATALOG_PROP_URI.to_string(), self.uri);
            if let Some(warehouse) = self.warehouse {
                self.props
                    .insert(REST_CATALOG_PROP_WAREHOUSE.to_string(), warehouse);
            }
            self.props
        }

        pub(crate) fn properties(self) -> Result<RestCatalogProperties> {
            RestCatalogProperties::from_properties(&self.into_props())
        }

        fn auth_manager(
            self,
            auth_manager_override: Option<Arc<dyn AuthManager>>,
        ) -> Result<Arc<dyn AuthManager>> {
            let props = self.into_props();
            let config = RestCatalogProperties::for_handshake(&props)?;
            RestCatalogClient::resolve_auth_manager(&config, &props, auth_manager_override)
        }

        pub(crate) fn http_client(self) -> Result<HttpClient> {
            Ok(HttpClient::new(Client::default(), &self.properties()?))
        }
    }

    #[tokio::test]
    async fn test_endpoints_use_resolved_properties() {
        let mut server = Server::new_async().await;
        let config_mock = server.mock("GET", "/v1/config")
            .with_status(200)
            .with_body(r#"{"defaults": {}, "overrides": {"uri": "http://localhost:8181", "prefix": "catalog"}}"#)
            .create_async().await;
        let catalog = session_catalog(
            RestCatalogTestFixture::builder()
                .uri(server.url())
                .props(HashMap::from([(
                    "prefix".to_string(),
                    "original".to_string(),
                )]))
                .build(),
        )
        .await;
        let client = catalog.client();
        let properties = client.config.clone();
        assert_eq!(
            (
                client.urls.base.as_str(),
                client.namespaces_endpoint(),
                client.rename_table_endpoint()
            ),
            (
                "http://localhost:8181/v1/catalog",
                "http://localhost:8181/v1/catalog/namespaces",
                "http://localhost:8181/v1/catalog/tables/rename"
            ),
        );
        assert_eq!(client.config, properties);
        config_mock.assert_async().await;
    }

    #[rstest]
    #[case::server_default("10", None, None, 10)]
    #[case::client_replaces_invalid_default("invalid", Some("20"), None, 20)]
    #[case::server_replaces_invalid_client("10", Some("invalid"), Some("30"), 30)]
    #[tokio::test]
    async fn test_cache_property_precedence(
        #[case] default: &str,
        #[case] client: Option<&str>,
        #[case] override_value: Option<&str>,
        #[case] expected: u64,
    ) {
        let mut server = Server::new_async().await;
        let cache_props = |value: &str| {
            HashMap::from([
                (
                    REST_CATALOG_PROP_TABLE_CACHE_MAX_ENTRIES.to_string(),
                    value.to_string(),
                ),
                (
                    REST_CATALOG_PROP_TABLE_CACHE_EXPIRE_AFTER_WRITE_MS.to_string(),
                    value.to_string(),
                ),
            ])
        };
        let config_mock = server
            .mock("GET", "/v1/config")
            .with_status(200)
            .with_body(
                json!({
                    "defaults": cache_props(default),
                    "overrides": override_value.map(cache_props).unwrap_or_default(),
                })
                .to_string(),
            )
            .create_async()
            .await;
        let mut props = client.map(cache_props).unwrap_or_default();
        props.insert(REST_CATALOG_PROP_URI.to_string(), server.url());
        let catalog = RestSessionCatalogBuilder::default()
            .load("test", props)
            .await
            .unwrap();
        let config = &catalog.client().config;
        assert_eq!(
            (
                config.table_cache_max_entries(),
                *config.table_cache_expire_after_write()
            ),
            (expected, Duration::from_millis(expected)),
        );
        config_mock.assert_async().await;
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
                REST_CATALOG_PROP_URI.to_string(),
                "http://localhost".to_string(),
            ),
            (
                REST_CATALOG_PROP_WAREHOUSE.to_string(),
                "s3://warehouse".to_string(),
            ),
            ("token".to_string(), "secret".to_string()),
            ("custom.property".to_string(), "value".to_string()),
            (REST_CATALOG_PROP_PAGE_SIZE.to_string(), "20".to_string()),
        ]);
        let factory = Arc::new(RecordingKmsClientFactory::default());
        let error = RestSessionCatalogBuilder::default()
            .with_kms_client_factory(factory.clone())
            .load("rest", properties.clone())
            .await
            .unwrap_err();

        assert_eq!(*factory.0.lock().unwrap(), properties);
        assert_eq!(
            (error.kind(), error.message()),
            (ErrorKind::Unexpected, "KMS initialization failed")
        );
    }

    #[rstest]
    #[case::create("create")]
    #[case::load("load")]
    #[case::register("register")]
    #[tokio::test]
    async fn test_table_file_io_property_precedence(#[case] operation: &str) {
        let mut config_server = Server::new_async().await;
        let mut table_server = Server::new_async().await;
        let config_mock = config_server
            .mock("GET", "/v1/config")
            .match_query(Matcher::UrlEncoded(
                "warehouse".to_string(),
                "client-logical".to_string(),
            ))
            .with_status(200)
            .with_body(
                json!({
                    "defaults": {
                        "warehouse": "s3://default",
                        "custom.property": "default",
                        "default.only": "default",
                    },
                    "overrides": {
                        "uri": table_server.url(),
                        "warehouse": "s3://iceberg-catalog",
                        "s3.region": "us-east-2",
                        "s3.session-token": "catalog-token",
                    },
                })
                .to_string(),
            )
            .create_async()
            .await;
        let mut body = load_table_body("v1");
        body["config"] = json!({
            "s3.session-token": "table-token",
            "table.only": "table",
        });
        let (method, path) = match operation {
            "create" => ("POST", "/v1/namespaces/ns1/tables"),
            "load" => ("GET", "/v1/namespaces/ns1/tables/test1"),
            "register" => ("POST", "/v1/namespaces/ns1/register"),
            _ => unreachable!(),
        };
        let table_mock = table_server
            .mock(method, path)
            .with_status(200)
            .with_body(body.to_string())
            .create_async()
            .await;
        let props = HashMap::from([
            (REST_CATALOG_PROP_URI.to_string(), config_server.url()),
            (
                REST_CATALOG_PROP_WAREHOUSE.to_string(),
                "client-logical".to_string(),
            ),
            ("custom.property".to_string(), "client".to_string()),
            ("s3.region".to_string(), "us-east-1".to_string()),
            ("s3.session-token".to_string(), "client-token".to_string()),
        ]);
        let catalog = RestSessionCatalogBuilder::default()
            .with_storage_factory(Arc::new(LocalFsStorageFactory))
            .load("rest", props)
            .await
            .unwrap();
        let context = SessionContext::empty();
        let ident = test_table_ident();
        let table = match operation {
            "create" => {
                let creation = TableCreation::builder()
                    .name(ident.name.clone())
                    .schema(serde_json::from_value(body["metadata"]["schema"].clone()).unwrap())
                    .build();
                catalog
                    .create_table(&context, ident.namespace(), creation)
                    .await
            }
            "load" => catalog.load_table(&context, &ident).await,
            "register" => {
                catalog
                    .register_table(
                        &context,
                        &ident,
                        "s3://warehouse/v1.metadata.json".to_string(),
                    )
                    .await
            }
            _ => unreachable!(),
        }
        .unwrap();
        let expected = HashMap::from([
            (REST_CATALOG_PROP_URI.to_string(), table_server.url()),
            (
                REST_CATALOG_PROP_WAREHOUSE.to_string(),
                "s3://iceberg-catalog".to_string(),
            ),
            ("custom.property".to_string(), "client".to_string()),
            ("default.only".to_string(), "default".to_string()),
            ("s3.region".to_string(), "us-east-2".to_string()),
            ("s3.session-token".to_string(), "table-token".to_string()),
            ("table.only".to_string(), "table".to_string()),
        ]);
        assert_eq!(table.file_io().config().props(), &expected);
        config_mock.assert_async().await;
        table_mock.assert_async().await;
    }

    #[derive(Debug, Clone)]
    struct PlainContextSession;

    #[async_trait]
    impl AuthSession for PlainContextSession {
        async fn authenticate(&self, _request: &mut HttpRequest) -> Result<()> {
            Ok(())
        }
    }

    #[derive(Debug)]
    struct ContextSession(String);

    #[async_trait]
    impl AuthSession for ContextSession {
        async fn authenticate(&self, request: &mut HttpRequest) -> Result<()> {
            request.headers_mut().insert(
                "x-session-id",
                HeaderValue::from_str(&self.0).expect("valid test session ID"),
            );
            Ok(())
        }
    }

    #[derive(Debug)]
    struct ContextManager {
        catalog_session: Arc<dyn AuthSession>,
        seen_session_ids: Arc<Mutex<Vec<String>>>,
        fail_contextual_session: bool,
    }

    #[async_trait]
    impl AuthManager for ContextManager {
        async fn init_session(
            &self,
            _client: &HttpClient,
            _props: &HashMap<String, String>,
        ) -> Result<Box<dyn AuthSession>> {
            Ok(Box::new(PlainContextSession))
        }

        async fn catalog_session(
            &self,
            _client: &HttpClient,
            _props: &HashMap<String, String>,
        ) -> Result<Arc<dyn AuthSession>> {
            Ok(self.catalog_session.clone())
        }

        async fn contextual_session(
            &self,
            context: &SessionContext,
            catalog_session: Arc<dyn AuthSession>,
        ) -> Result<Arc<dyn AuthSession>> {
            assert!(Arc::ptr_eq(&catalog_session, &self.catalog_session));
            self.seen_session_ids
                .lock()
                .unwrap()
                .push(context.session_id().to_string());
            if self.fail_contextual_session {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "contextual session failure",
                ));
            }
            Ok(Arc::new(ContextSession(context.session_id().to_string())))
        }
    }

    #[cfg(feature = "sigv4")]
    fn test_sigv4_manager() -> SigV4AuthManager {
        test_sigv4_manager_over(Arc::new(NoopAuthManager))
    }

    #[cfg(feature = "sigv4")]
    fn test_sigv4_manager_over(delegate: Arc<dyn AuthManager>) -> SigV4AuthManager {
        use aws_credential_types::provider::SharedCredentialsProvider;

        use crate::auth::SigV4AuthManager;

        SigV4AuthManager::new(delegate).with_credentials_provider(SharedCredentialsProvider::new(
            aws_credential_types::Credentials::new("ak", "sk", None::<String>, None, "test"),
        ))
    }

    /// `pairs` plus a signing region.
    #[cfg(feature = "sigv4")]
    fn sigv4_test_props<const N: usize>(pairs: [(&str, &str); N]) -> HashMap<String, String> {
        pairs
            .into_iter()
            .chain([(crate::auth::REST_CATALOG_PROP_SIGNING_REGION, "us-east-1")])
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    async fn test_catalog_with<M>(
        config: RestCatalogTestFixture,
        auth_manager: M,
    ) -> RestSessionCatalog
    where
        M: AuthManager + 'static,
    {
        RestSessionCatalog::new(
            config,
            Some(Box::new(auth_manager)),
            None,
            Runtime::current(),
            None,
        )
        .await
        .unwrap()
    }

    async fn context_catalog(
        config: RestCatalogTestFixture,
        fail_contextual_session: bool,
    ) -> (RestSessionCatalog, Arc<Mutex<Vec<String>>>) {
        let seen_session_ids = Arc::new(Mutex::new(Vec::new()));
        let catalog_session: Arc<dyn AuthSession> = Arc::new(PlainContextSession);
        let catalog = test_catalog_with(config, ContextManager {
            catalog_session,
            seen_session_ids: seen_session_ids.clone(),
            fail_contextual_session,
        })
        .await;
        (catalog, seen_session_ids)
    }

    fn test_client() -> HttpClient {
        RestCatalogTestFixture::builder()
            .uri("http://localhost".to_string())
            .build()
            .http_client()
            .unwrap()
    }

    /// Builds a [`RestSessionCatalog`] with the default test storage factory and runtime.
    async fn session_catalog(config: RestCatalogTestFixture) -> RestSessionCatalog {
        RestSessionCatalog::new(
            config,
            None,
            Some(Arc::new(LocalFsStorageFactory)),
            Runtime::current(),
            None,
        )
        .await
        .unwrap()
    }

    #[rstest]
    #[case::server_default(Some("10"), None, None, 10)]
    #[case::client_property(Some("10"), Some("30"), None, 30)]
    #[case::server_override(Some("10"), Some("30"), Some("40"), 40)]
    #[case::server_override_without_client(None, None, Some("40"), 40)]
    #[case::minimum_page_size(None, Some("1"), None, 1)]
    #[case::maximum_page_size(None, Some("2147483647"), None, i32::MAX as u32)]
    #[case::client_replaces_invalid_default(Some("invalid"), Some("20"), None, 20)]
    #[case::server_replaces_zero(None, Some("0"), Some("40"), 40)]
    #[case::server_replaces_out_of_range(None, Some("4294967295"), Some("40"), 40)]
    #[tokio::test]
    async fn test_page_size_precedence(
        #[case] default: Option<&str>,
        #[case] property: Option<&str>,
        #[case] override_value: Option<&str>,
        #[case] expected: u32,
    ) {
        let mut server = Server::new_async().await;
        let page_size_props = |value: Option<&str>| -> HashMap<String, String> {
            value
                .map(|value| (REST_CATALOG_PROP_PAGE_SIZE.to_string(), value.to_string()))
                .into_iter()
                .collect()
        };
        let config_mock = server
            .mock("GET", "/v1/config")
            .with_status(200)
            .with_body(
                json!({
                    "defaults": page_size_props(default),
                    "overrides": page_size_props(override_value),
                })
                .to_string(),
            )
            .create_async()
            .await;
        let list_mock = server
            .mock("GET", "/v1/namespaces")
            .match_query(Matcher::UrlEncoded("pageSize".into(), expected.to_string()))
            .with_status(200)
            .with_body(r#"{"namespaces": []}"#)
            .expect(1)
            .create_async()
            .await;

        let mut props = page_size_props(property);
        props.insert(REST_CATALOG_PROP_URI.to_string(), server.url());
        let catalog = RestCatalogBuilder::default()
            .load("test", props)
            .await
            .unwrap();

        catalog.list_namespaces(None).await.unwrap_or_else(|err| {
            panic!(
                "default={default:?}, property={property:?}, \
                 override={override_value:?}, expected={expected}: {err}"
            )
        });
        config_mock.assert_async().await;
        list_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_page_size_pagination() {
        let mut server = Server::new_async().await;
        let config_mock = create_config_mock(&mut server).await;
        let catalog = RestCatalogBuilder::default()
            .load(
                "test",
                HashMap::from([
                    (REST_CATALOG_PROP_URI.to_string(), server.url()),
                    (REST_CATALOG_PROP_PAGE_SIZE.to_string(), "1".to_string()),
                ]),
            )
            .await
            .unwrap();

        let mut mocks = Vec::new();
        for (endpoint, parent, first_body, empty_body, last_body) in [
            (
                "/v1/namespaces",
                Some("parent\u{1f}child"),
                json!({"namespaces": [["ns1"]], "next-page-token": "next/+"}),
                json!({"namespaces": [], "next-page-token": "last"}),
                json!({"namespaces": [["ns2"]], "next-page-token": null}),
            ),
            (
                "/v1/namespaces/ns1/tables",
                None,
                json!({"identifiers": [{"namespace": ["ns1"], "name": "t1"}], "next-page-token": "next/+"}),
                json!({"identifiers": [], "next-page-token": "last"}),
                json!({"identifiers": [{"namespace": ["ns1"], "name": "t2"}]}),
            ),
        ] {
            // Page 1 opts in with an empty token. Later tokens and the multipart
            // parent must survive URL encoding, independent of query parameter order.
            // The empty middle page must not terminate pagination.
            for (token, body) in [
                ("", first_body),
                ("next/+", empty_body),
                ("last", last_body),
            ] {
                let mut query = vec![
                    Matcher::UrlEncoded("pageSize".into(), "1".into()),
                    Matcher::UrlEncoded("pageToken".into(), token.into()),
                ];
                if let Some(parent) = parent {
                    query.push(Matcher::UrlEncoded("parent".into(), parent.into()));
                }
                mocks.push(
                    server
                        .mock("GET", endpoint)
                        .match_query(Matcher::AllOf(query))
                        .with_status(200)
                        .with_body(body.to_string())
                        .expect(1)
                        .create_async()
                        .await,
                );
            }
        }

        let parent = NamespaceIdent::from_vec(vec!["parent".into(), "child".into()]).unwrap();
        assert_eq!(catalog.list_namespaces(Some(&parent)).await.unwrap(), vec![
            NamespaceIdent::new("ns1".into()),
            NamespaceIdent::new("ns2".into())
        ]);
        let namespace = NamespaceIdent::new("ns1".into());
        assert_eq!(catalog.list_tables(&namespace).await.unwrap(), vec![
            TableIdent::new(namespace.clone(), "t1".into()),
            TableIdent::new(namespace, "t2".into())
        ]);
        config_mock.assert_async().await;
        for mock in mocks {
            mock.assert_async().await;
        }
    }

    #[tokio::test]
    async fn test_page_size_is_not_a_result_limit() {
        let mut server = Server::new_async().await;
        let config_mock = create_config_mock(&mut server).await;
        let catalog = RestCatalogBuilder::default()
            .load(
                "test",
                HashMap::from([
                    (REST_CATALOG_PROP_URI.to_string(), server.url()),
                    (REST_CATALOG_PROP_PAGE_SIZE.to_string(), "1".to_string()),
                ]),
            )
            .await
            .unwrap();

        // A server may ignore pageSize and return all results without a next token.
        let mut mocks = Vec::new();
        for (endpoint, body) in [
            ("/v1/namespaces", json!({"namespaces": [["ns1"], ["ns2"]]})),
            (
                "/v1/namespaces/ns1/tables",
                json!({"identifiers": [
                    {"namespace": ["ns1"], "name": "t1"},
                    {"namespace": ["ns1"], "name": "t2"},
                ]}),
            ),
        ] {
            mocks.push(
                server
                    .mock("GET", endpoint)
                    .match_query(Matcher::AllOf(vec![
                        Matcher::UrlEncoded("pageSize".into(), "1".into()),
                        Matcher::UrlEncoded("pageToken".into(), "".into()),
                    ]))
                    .with_status(200)
                    .with_body(body.to_string())
                    .expect(1)
                    .create_async()
                    .await,
            );
        }

        assert_eq!(catalog.list_namespaces(None).await.unwrap(), vec![
            NamespaceIdent::new("ns1".into()),
            NamespaceIdent::new("ns2".into())
        ]);
        let namespace = NamespaceIdent::new("ns1".into());
        assert_eq!(catalog.list_tables(&namespace).await.unwrap(), vec![
            TableIdent::new(namespace.clone(), "t1".into()),
            TableIdent::new(namespace, "t2".into())
        ]);
        config_mock.assert_async().await;
        for mock in mocks {
            mock.assert_async().await;
        }
    }

    #[tokio::test]
    async fn test_page_size_absent() {
        let mut server = Server::new_async().await;
        let config_mock = create_config_mock(&mut server).await;
        let namespaces_mock = server
            .mock("GET", "/v1/namespaces")
            .match_query(Matcher::Missing)
            .with_status(200)
            .with_body(r#"{"namespaces": []}"#)
            .create_async()
            .await;
        let tables_mock = server
            .mock("GET", "/v1/namespaces/ns1/tables")
            .match_query(Matcher::Missing)
            .with_status(200)
            .with_body(r#"{"identifiers": []}"#)
            .create_async()
            .await;
        let catalog = RestCatalogBuilder::default()
            .load(
                "test",
                HashMap::from([(REST_CATALOG_PROP_URI.to_string(), server.url())]),
            )
            .await
            .unwrap();

        assert!(catalog.list_namespaces(None).await.unwrap().is_empty());
        assert!(
            catalog
                .list_tables(&NamespaceIdent::new("ns1".into()))
                .await
                .unwrap()
                .is_empty()
        );
        config_mock.assert_async().await;
        namespaces_mock.assert_async().await;
        tables_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_invalid_page_size() {
        for value in [
            "",
            "0",
            "-1",
            "abc",
            "1.5",
            "2147483648",
            "4294967295",
            "4294967296",
        ] {
            for source in ["defaults", "client", "overrides"] {
                let mut server = Server::new_async().await;
                let mut config = json!({"defaults": {}, "overrides": {}});
                let mut props = HashMap::from([(REST_CATALOG_PROP_URI.to_string(), server.url())]);
                if source == "client" {
                    // Invalid client values must not fall back to a valid server default.
                    config["defaults"][REST_CATALOG_PROP_PAGE_SIZE] = json!("1000");
                    props.insert(REST_CATALOG_PROP_PAGE_SIZE.to_string(), value.to_string());
                } else {
                    config[source][REST_CATALOG_PROP_PAGE_SIZE] = json!(value);
                }
                let config_mock = server
                    .mock("GET", "/v1/config")
                    .with_status(200)
                    .with_body(config.to_string())
                    .create_async()
                    .await;
                let err = RestCatalogBuilder::default()
                    .load("test", props)
                    .await
                    .unwrap_err();
                assert_eq!(err.kind(), ErrorKind::DataInvalid);
                assert!(err.message().contains(REST_CATALOG_PROP_PAGE_SIZE));
                assert!(err.message().contains(value));
                config_mock.assert_async().await;
            }
        }
    }

    #[tokio::test]
    async fn test_update_config() {
        let mut server = Server::new_async().await;

        let config_mock = server
            .mock("GET", "/v1/config")
            .with_status(200)
            .with_body(
                r#"{
                "overrides": {
                    "warehouse": "s3://iceberg-catalog"
                },
                "defaults": {}
            }"#,
            )
            .create_async()
            .await;

        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;

        assert_eq!(
            catalog.client().props.get("warehouse"),
            Some(&"s3://iceberg-catalog".to_string())
        );

        config_mock.assert_async().await;
    }

    async fn create_config_mock(server: &mut ServerGuard) -> Mock {
        server
            .mock("GET", "/v1/config")
            .with_status(200)
            .with_body(
                r#"{
                "overrides": {
                    "warehouse": "s3://iceberg-catalog"
                },
                "defaults": {}
            }"#,
            )
            .create_async()
            .await
    }

    async fn create_unregister_config_mock(server: &mut ServerGuard) -> Mock {
        server
            .mock("GET", "/v1/config")
            .with_status(200)
            .with_body(
                r#"{
                "overrides": { "warehouse": "s3://iceberg-catalog" },
                "defaults": {},
                "endpoints": ["POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/unregister"]
            }"#,
            )
            .create_async()
            .await
    }

    /// Config mock that advertises the HEAD table/namespace-exists endpoints, so
    /// `{table,namespace}_exists` take the HEAD path rather than the GET fallback.
    async fn create_config_mock_with_exists_endpoints(server: &mut ServerGuard) -> Mock {
        server
            .mock("GET", "/v1/config")
            .with_status(200)
            .with_body(
                r#"{
                "overrides": { "warehouse": "s3://iceberg-catalog" },
                "defaults": {},
                "endpoints": [
                    "HEAD /v1/{prefix}/namespaces/{namespace}",
                    "HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}"
                ]
            }"#,
            )
            .create_async()
            .await
    }

    #[tokio::test]
    async fn test_config_advertised_endpoints() {
        let mut server = Server::new_async().await;

        let config_mock = server
            .mock("GET", "/v1/config")
            .with_status(200)
            .with_body(
                r#"{
                "overrides": {},
                "defaults": {},
                "endpoints": [
                    "GET /v1/{prefix}/namespaces",
                    "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan"
                ]
            }"#,
            )
            .create_async()
            .await;

        let catalog = RestCatalog::new(
            SessionContext::empty(),
            RestCatalogTestFixture::builder().uri(server.url()).build(),
            None,
            Some(Arc::new(LocalFsStorageFactory)),
            Runtime::current(),
            None,
        )
        .await
        .unwrap();

        let plan = "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan"
            .parse::<Endpoint>()
            .unwrap();
        assert!(catalog.inner.supports_endpoint(&plan).await.unwrap());
        // Advertised list is present but does not include this route.
        let delete_ns = "DELETE /v1/{prefix}/namespaces/{namespace}"
            .parse::<Endpoint>()
            .unwrap();
        assert!(!catalog.inner.supports_endpoint(&delete_ns).await.unwrap());

        config_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_config_without_endpoints_falls_back_to_default_set() {
        let mut server = Server::new_async().await;

        let config_mock = server
            .mock("GET", "/v1/config")
            .with_status(200)
            .with_body(r#"{ "overrides": {}, "defaults": {} }"#)
            .create_async()
            .await;

        let catalog = RestCatalog::new(
            SessionContext::empty(),
            RestCatalogTestFixture::builder().uri(server.url()).build(),
            None,
            Some(Arc::new(LocalFsStorageFactory)),
            Runtime::current(),
            None,
        )
        .await
        .unwrap();

        // A server that omits the `endpoints` field is assumed to support the
        // standard base operations.
        let load_table = "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}"
            .parse::<Endpoint>()
            .unwrap();
        assert!(catalog.inner.supports_endpoint(&load_table).await.unwrap());
        // But not an optional endpoint that must be advertised.
        let plan = "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan"
            .parse::<Endpoint>()
            .unwrap();
        assert!(!catalog.inner.supports_endpoint(&plan).await.unwrap());

        config_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_config_with_empty_endpoints_falls_back_to_default_set() {
        let mut server = Server::new_async().await;

        // An explicit empty list is treated the same as an absent field: fall
        // back to the standard base set.
        let config_mock = server
            .mock("GET", "/v1/config")
            .with_status(200)
            .with_body(r#"{ "overrides": {}, "defaults": {}, "endpoints": [] }"#)
            .create_async()
            .await;

        let catalog = RestCatalog::new(
            SessionContext::empty(),
            RestCatalogTestFixture::builder().uri(server.url()).build(),
            None,
            Some(Arc::new(LocalFsStorageFactory)),
            Runtime::current(),
            None,
        )
        .await
        .unwrap();

        let load_table = "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}"
            .parse::<Endpoint>()
            .unwrap();
        assert!(catalog.inner.supports_endpoint(&load_table).await.unwrap());

        config_mock.assert_async().await;
    }

    async fn create_oauth_mock(server: &mut ServerGuard) -> Mock {
        create_oauth_mock_with_path(server, "/v1/oauth/tokens", "ey000000000000", 200).await
    }

    async fn create_oauth_mock_with_path(
        server: &mut ServerGuard,
        path: &str,
        token: &str,
        status: usize,
    ) -> Mock {
        let body = format!(
            r#"{{
                "access_token": "{token}",
                "token_type": "Bearer",
                "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
                "expires_in": 86400
            }}"#
        );
        server
            .mock("POST", path)
            .with_status(status)
            .with_body(body)
            .expect(1)
            .create_async()
            .await
    }

    #[tokio::test]
    async fn test_oauth() {
        let mut server = Server::new_async().await;
        let oauth_mock = create_oauth_mock(&mut server).await;
        let config_mock = create_config_mock(&mut server).await;

        let mut props = HashMap::new();
        props.insert("credential".to_string(), "client1:secret1".to_string());

        let catalog = session_catalog(
            RestCatalogTestFixture::builder()
                .uri(server.url())
                .props(props)
                .build(),
        )
        .await;

        let token = catalog.client().token().await;
        oauth_mock.assert_async().await;
        config_mock.assert_async().await;
        assert_eq!(token, Some("ey000000000000".to_string()));
    }

    #[tokio::test]
    async fn test_oauth_with_optional_param() {
        let mut props = HashMap::new();
        props.insert("credential".to_string(), "client1:secret1".to_string());
        props.insert("scope".to_string(), "custom_scope".to_string());
        props.insert("audience".to_string(), "custom_audience".to_string());
        props.insert("resource".to_string(), "custom_resource".to_string());

        let mut server = Server::new_async().await;
        let oauth_mock = server
            .mock("POST", "/v1/oauth/tokens")
            .match_body(Matcher::Regex("scope=custom_scope".to_string()))
            .match_body(Matcher::Regex("audience=custom_audience".to_string()))
            .match_body(Matcher::Regex("resource=custom_resource".to_string()))
            .with_status(200)
            .with_body(
                r#"{
                "access_token": "ey000000000000",
                "token_type": "Bearer",
                "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
                "expires_in": 86400
                }"#,
            )
            .expect(1)
            .create_async()
            .await;

        let config_mock = create_config_mock(&mut server).await;

        let catalog = session_catalog(
            RestCatalogTestFixture::builder()
                .uri(server.url())
                .props(props)
                .build(),
        )
        .await;

        let token = catalog.client().token().await;

        oauth_mock.assert_async().await;
        config_mock.assert_async().await;
        assert_eq!(token, Some("ey000000000000".to_string()));
    }

    #[tokio::test]
    async fn test_oauth_with_oauth2_server_uri() {
        let mut server = Server::new_async().await;
        let config_mock = create_config_mock(&mut server).await;

        let mut auth_server = Server::new_async().await;
        let auth_server_path = "/some/path";
        let oauth_mock =
            create_oauth_mock_with_path(&mut auth_server, auth_server_path, "ey000000000000", 200)
                .await;

        let mut props = HashMap::new();
        props.insert("credential".to_string(), "client1:secret1".to_string());
        props.insert(
            "oauth2-server-uri".to_string(),
            format!("{}{}", auth_server.url(), auth_server_path).to_string(),
        );

        let catalog = session_catalog(
            RestCatalogTestFixture::builder()
                .uri(server.url())
                .props(props)
                .build(),
        )
        .await;

        let token = catalog.client().token().await;

        oauth_mock.assert_async().await;
        config_mock.assert_async().await;
        assert_eq!(token, Some("ey000000000000".to_string()));
    }

    #[tokio::test]
    async fn test_config_override() {
        let mut server = Server::new_async().await;
        let mut redirect_server = Server::new_async().await;
        let new_uri = redirect_server.url();

        let config_mock = server
            .mock("GET", "/v1/config")
            .with_status(200)
            .with_body(
                json!(
                    {
                        "overrides": {
                            "uri": new_uri,
                            "warehouse": "s3://iceberg-catalog",
                            "prefix": "ice/warehouses/my"
                        },
                        "defaults": {},
                    }
                )
                .to_string(),
            )
            .create_async()
            .await;

        let list_ns_mock = redirect_server
            .mock("GET", "/v1/ice/warehouses/my/namespaces")
            .with_body(
                r#"{
                    "namespaces": []
                }"#,
            )
            .create_async()
            .await;

        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;

        let _namespaces = catalog
            .list_namespaces(&SessionContext::empty(), None)
            .await
            .unwrap();

        config_mock.assert_async().await;
        list_ns_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_list_namespace() {
        let mut server = Server::new_async().await;

        let config_mock = create_config_mock(&mut server).await;

        let list_ns_mock = server
            .mock("GET", "/v1/namespaces")
            .with_body(
                r#"{
                "namespaces": [
                    ["ns1", "ns11"],
                    ["ns2"]
                ]
            }"#,
            )
            .create_async()
            .await;

        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;

        let namespaces = catalog
            .list_namespaces(&SessionContext::empty(), None)
            .await
            .unwrap();

        let expected_ns = vec![
            NamespaceIdent::from_vec(vec!["ns1".to_string(), "ns11".to_string()]).unwrap(),
            NamespaceIdent::from_vec(vec!["ns2".to_string()]).unwrap(),
        ];

        assert_eq!(expected_ns, namespaces);

        config_mock.assert_async().await;
        list_ns_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_list_namespace_with_gzip_response() {
        let mut server = Server::new_async().await;

        let config_mock = create_config_mock(&mut server).await;

        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder
            .write_all(br#"{"namespaces": [["ns1", "ns11"], ["ns2"]]}"#)
            .unwrap();
        let list_ns_mock = server
            .mock("GET", "/v1/namespaces")
            .match_header("accept-encoding", Matcher::Regex("gzip".to_string()))
            .with_header("content-encoding", "gzip")
            .with_body(encoder.finish().unwrap())
            .create_async()
            .await;

        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;

        let namespaces = catalog
            .list_namespaces(&SessionContext::empty(), None)
            .await
            .unwrap();

        let expected_ns = vec![
            NamespaceIdent::from_vec(vec!["ns1".to_string(), "ns11".to_string()]).unwrap(),
            NamespaceIdent::from_vec(vec!["ns2".to_string()]).unwrap(),
        ];

        assert_eq!(expected_ns, namespaces);

        config_mock.assert_async().await;
        list_ns_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_namespace_exists_with_gzip_header_and_empty_body() {
        let mut server = Server::new_async().await;
        let config_mock = create_config_mock_with_exists_endpoints(&mut server).await;
        let exists_mock = server
            .mock("HEAD", "/v1/namespaces/ns1")
            .with_header("content-encoding", "gzip")
            .create_async()
            .await;

        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;

        assert!(
            catalog
                .namespace_exists(
                    &SessionContext::empty(),
                    &NamespaceIdent::new("ns1".to_string())
                )
                .await
                .unwrap()
        );

        config_mock.assert_async().await;
        exists_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_auth_type_none_disables_auth() {
        // An explicit `rest.auth.type=none` wins over a configured token.
        let props = HashMap::from([
            (REST_CATALOG_PROP_AUTH_TYPE.to_string(), "none".to_string()),
            ("token".to_string(), "some-oauth-token".to_string()),
        ]);
        let config = RestCatalogTestFixture::builder()
            .uri("http://localhost".to_string())
            .props(props)
            .build();

        let session = config
            .auth_manager(None)
            .unwrap()
            .init_session(&test_client(), &HashMap::new())
            .await
            .unwrap();
        let mut req = HttpRequest::new(
            Client::new()
                .get("https://rest.example.com/v1/config")
                .build()
                .unwrap(),
        );
        session.authenticate(&mut req).await.unwrap();
        assert!(req.headers().get("authorization").is_none());
    }

    #[tokio::test]
    async fn test_header_prop_overrides_token_on_the_wire() {
        // Pre-AuthManager behavior, preserved: extra headers are applied after
        // authentication, so a user-configured `header.authorization` wins
        // over a configured token.
        let mut server = Server::new_async().await;
        let config_mock = create_config_mock(&mut server).await;
        let list_ns_mock = server
            .mock("GET", "/v1/namespaces")
            .match_header("authorization", "Basic xyz")
            .with_body(r#"{"namespaces": []}"#)
            .create_async()
            .await;

        let props = HashMap::from([
            ("token".to_string(), "some-oauth-token".to_string()),
            ("header.authorization".to_string(), "Basic xyz".to_string()),
        ]);
        let catalog = RestCatalog::new(
            SessionContext::empty(),
            RestCatalogTestFixture::builder()
                .uri(server.url())
                .props(props)
                .build(),
            None,
            Some(Arc::new(LocalFsStorageFactory)),
            Runtime::current(),
            None,
        )
        .await
        .unwrap();

        catalog.list_namespaces(None).await.unwrap();
        config_mock.assert_async().await;
        list_ns_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_token_overrides_basic_auth_from_the_uri() {
        let mut server = Server::new_async().await;
        let bearer = "Bearer some-oauth-token";
        let config_mock = server
            .mock("GET", "/v1/config")
            .match_header("authorization", bearer)
            .with_body(r#"{"overrides": {}, "defaults": {}}"#)
            .create_async()
            .await;
        let list_ns_mock = server
            .mock("GET", "/v1/namespaces")
            .match_header("authorization", bearer)
            .with_body(r#"{"namespaces": []}"#)
            .create_async()
            .await;

        let catalog = RestCatalog::new(
            SessionContext::empty(),
            RestCatalogTestFixture::builder()
                .uri(server.url().replace("http://", "http://user:pw@"))
                .props(HashMap::from([(
                    "token".to_string(),
                    "some-oauth-token".to_string(),
                )]))
                .build(),
            None,
            Some(Arc::new(LocalFsStorageFactory)),
            Runtime::current(),
            None,
        )
        .await
        .unwrap();

        catalog.list_namespaces(None).await.unwrap();
        config_mock.assert_async().await;
        list_ns_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_builtin_oauth_endpoint_follows_uri_override() {
        // When `/v1/config` overrides `uri` (and no explicit `oauth2-server-uri`
        // is set), the built-in manager's default token endpoint must follow
        // the merged URI.
        let mut bootstrap = Server::new_async().await;
        let overridden = Server::new_async().await;

        let config_mock = bootstrap
            .mock("GET", "/v1/config")
            .with_status(200)
            .with_body(format!(
                r#"{{"overrides": {{"uri": "{}"}}, "defaults": {{}}}}"#,
                overridden.url()
            ))
            .create_async()
            .await;
        // Handshake exchange still uses the bootstrap-derived default.
        let bootstrap_oauth_mock =
            create_oauth_mock_with_path(&mut bootstrap, "/v1/oauth/tokens", "tok-boot", 200).await;

        let props = HashMap::from([("credential".to_string(), "client1:secret1".to_string())]);
        let catalog = RestCatalog::new(
            SessionContext::empty(),
            RestCatalogTestFixture::builder()
                .uri(bootstrap.url())
                .props(props)
                .build(),
            None,
            Some(Arc::new(LocalFsStorageFactory)),
            Runtime::current(),
            None,
        )
        .await
        .unwrap();

        let client = catalog.client();
        config_mock.assert_async().await;
        bootstrap_oauth_mock.assert_async().await;
        // The catalog session's endpoint follows the overridden URI (visible
        // via the session's Debug, which prints its token endpoint).
        let session_debug = format!("{:?}", client.catalog_session);
        assert!(session_debug.contains(&format!("{}/v1/oauth/tokens", overridden.url())));
    }

    #[tokio::test]
    async fn test_concurrent_authenticate_single_token_exchange() {
        // Concurrent requests that all find no cached token must trigger ONE
        // credential exchange (the lock is held across it), not one each.
        let mut server = Server::new_async().await;
        // create_oauth_mock_with_path expects exactly 1 hit.
        let oauth_mock =
            create_oauth_mock_with_path(&mut server, "/v1/oauth/tokens", "tok-once", 200).await;

        let manager = OAuth2Manager::new(format!("{}/v1/oauth/tokens", server.url()))
            .with_credential(Some("client1".to_string()), "secret1".to_string());
        let session: Arc<dyn AuthSession> = Arc::from(
            manager
                .init_session(&test_client(), &HashMap::new())
                .await
                .unwrap(),
        );

        let client = Client::new();
        let attempts = (0..8).map(|_| {
            let session = session.clone();
            let client = client.clone();
            async move {
                let mut req = HttpRequest::new(
                    client
                        .get("https://rest.example.com/v1/config")
                        .build()
                        .unwrap(),
                );
                session.authenticate(&mut req).await.unwrap();
                req.headers()
                    .get("authorization")
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .to_string()
            }
        });
        let bearers = futures::future::join_all(attempts).await;

        oauth_mock.assert_async().await;
        assert!(bearers.iter().all(|b| b == "Bearer tok-once"));
    }

    #[tokio::test]
    async fn test_seeded_token_takes_precedence_over_credential() {
        // token + credential: the seeded token is attached without any
        // credential exchange.
        let mut server = Server::new_async().await;
        let oauth_mock = server
            .mock("POST", "/v1/oauth/tokens")
            .expect(0)
            .create_async()
            .await;

        let manager = OAuth2Manager::new(format!("{}/v1/oauth/tokens", server.url()))
            .with_token("tok-seed")
            .with_credential(Some("client1".to_string()), "secret1".to_string());
        let session = manager
            .init_session(&test_client(), &HashMap::new())
            .await
            .unwrap();

        let mut req = HttpRequest::new(
            Client::new()
                .get("https://rest.example.com/v1/config")
                .build()
                .unwrap(),
        );
        session.authenticate(&mut req).await.unwrap();
        assert_eq!(
            req.headers().get("authorization").unwrap(),
            "Bearer tok-seed"
        );

        oauth_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_injected_oauth_manager_keeps_endpoint_and_options() {
        // An injected OAuth2Manager must keep its own token endpoint, extra
        // headers and OAuth params across the config handshake: only explicit
        // properties may override them, never synthesized defaults.
        let mut server = Server::new_async().await;
        // The server vends the credential, so the exchange runs through the
        // post-handshake catalog session (exercising its property merging).
        let config_mock = server
            .mock("GET", "/v1/config")
            .with_status(200)
            .with_body(r#"{"defaults": {"credential": "client1:secret1"}, "overrides": {}}"#)
            .create_async()
            .await;

        // The catalog-host default endpoint must never see the credential.
        let default_endpoint_mock = server
            .mock("POST", "/v1/oauth/tokens")
            .expect(0)
            .create_async()
            .await;
        // The exchange hits the injected endpoint, carrying the injected
        // header and OAuth param.
        let custom_endpoint_mock = server
            .mock("POST", "/custom/oauth/tokens")
            .match_header("x-tenant", "t1")
            .match_header("user-agent", "injected-agent")
            .match_header("x-client-version", "custom-version")
            // The default catalog scope must survive alongside the injected
            // audience (with_extra_oauth_params merges onto the defaults).
            .match_body(Matcher::AllOf(vec![
                Matcher::Regex("scope=catalog".to_string()),
                Matcher::Regex("audience=aud-1".to_string()),
            ]))
            .with_status(200)
            .with_body(
                r#"{
                "access_token": "ey000000000000",
                "token_type": "Bearer",
                "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
                "expires_in": 86400
                }"#,
            )
            .create_async()
            .await;
        let ns_mock = server
            .mock("GET", "/v1/namespaces")
            .match_header("authorization", "Bearer ey000000000000")
            .with_body(r#"{"namespaces": []}"#)
            .create_async()
            .await;

        let manager = OAuth2Manager::new(format!("{}/custom/oauth/tokens", server.url()))
            .with_extra_headers(HeaderMap::from_iter([
                (
                    HeaderName::from_static("x-tenant"),
                    HeaderValue::from_static("t1"),
                ),
                (
                    header::USER_AGENT,
                    HeaderValue::from_static("injected-agent"),
                ),
                (
                    HeaderName::from_static("x-client-version"),
                    HeaderValue::from_static("custom-version"),
                ),
            ]))
            .with_extra_oauth_params(HashMap::from([(
                "audience".to_string(),
                "aud-1".to_string(),
            )]));
        let catalog = RestCatalog::new(
            SessionContext::empty(),
            RestCatalogTestFixture::builder().uri(server.url()).build(),
            Some(Box::new(manager)),
            Some(Arc::new(LocalFsStorageFactory)),
            Runtime::current(),
            None,
        )
        .await
        .unwrap();

        catalog.list_namespaces(None).await.unwrap();

        config_mock.assert_async().await;
        custom_endpoint_mock.assert_async().await;
        default_endpoint_mock.assert_async().await;
        ns_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_props_token_takes_precedence_over_props_credential() {
        // Both arriving through the properties rather than the builder.
        let mut server = Server::new_async().await;
        let oauth_mock = server
            .mock("POST", "/v1/oauth/tokens")
            .expect(0)
            .create_async()
            .await;

        let manager = OAuth2Manager::new(format!("{}/v1/oauth/tokens", server.url()));
        let session = manager
            .init_session(
                &test_client(),
                &HashMap::from([
                    ("token".to_string(), "tok-props".to_string()),
                    ("credential".to_string(), "client1:secret1".to_string()),
                ]),
            )
            .await
            .unwrap();

        let mut req = HttpRequest::new(
            Client::new()
                .get("https://rest.example.com/v1/config")
                .build()
                .unwrap(),
        );
        session.authenticate(&mut req).await.unwrap();
        assert_eq!(
            req.headers().get("authorization").unwrap(),
            "Bearer tok-props"
        );
        oauth_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_manager_exchanges_over_the_catalog_client() {
        // The manager exchanges the credential over the client it is handed,
        // sharing the catalog's connection pool. Its own extra headers go on
        // the token request; the catalog's do not.
        let mut server = Server::new_async().await;
        let token_mock = server
            .mock("POST", "/v1/oauth/tokens")
            .match_header("x-from", "manager")
            .match_header("x-catalog-only", Matcher::Missing)
            .with_status(200)
            .with_body(r#"{"access_token": "tok", "token_type": "Bearer"}"#)
            .create_async()
            .await;

        let catalog_client = RestCatalogTestFixture::builder()
            .uri(server.url())
            .props(HashMap::from([(
                "header.x-catalog-only".to_string(),
                "not-on-token-requests".to_string(),
            )]))
            .build()
            .http_client()
            .unwrap();

        let manager = OAuth2Manager::new(format!("{}/v1/oauth/tokens", server.url()))
            .with_credential(Some("client1".to_string()), "secret1".to_string())
            .with_extra_headers(HeaderMap::from_iter([(
                HeaderName::from_static("x-from"),
                HeaderValue::from_static("manager"),
            )]));
        let session = manager
            .init_session(&catalog_client, &HashMap::new())
            .await
            .unwrap();

        let mut req = HttpRequest::new(
            Client::new()
                .get("https://rest.example.com/v1/namespaces")
                .build()
                .unwrap(),
        );
        session.authenticate(&mut req).await.unwrap();
        token_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_handshake_is_authenticated_by_the_init_session() {
        // `/v1/config` goes out with the init session's authentication, not
        // unauthenticated and not with a later one.
        let mut server = Server::new_async().await;
        let config_mock = server
            .mock("GET", "/v1/config")
            .match_header("authorization", "Bearer tok-init")
            .with_status(200)
            .with_body(r#"{"defaults": {}, "overrides": {}}"#)
            .create_async()
            .await;

        let _catalog = RestCatalog::new(
            SessionContext::empty(),
            RestCatalogTestFixture::builder()
                .uri(server.url())
                .props(HashMap::from([(
                    "token".to_string(),
                    "tok-init".to_string(),
                )]))
                .build(),
            None,
            Some(Arc::new(LocalFsStorageFactory)),
            Runtime::current(),
            None,
        )
        .await
        .unwrap();

        config_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_init_session_receives_user_props() {
        use tokio::sync::Mutex as AsyncMutex;

        // A custom manager initializes from the user configuration: the
        // props carry the catalog `uri` and the user's credentials.
        #[derive(Debug)]
        struct PlainSession;
        #[async_trait]
        impl AuthSession for PlainSession {
            async fn authenticate(&self, _request: &mut HttpRequest) -> Result<()> {
                Ok(())
            }
        }

        #[derive(Debug)]
        struct CapturingManager(Arc<AsyncMutex<Option<HashMap<String, String>>>>);
        #[async_trait]
        impl AuthManager for CapturingManager {
            async fn init_session(
                &self,
                _client: &HttpClient,
                props: &HashMap<String, String>,
            ) -> Result<Box<dyn AuthSession>> {
                *self.0.lock().await = Some(props.clone());
                Ok(Box::new(PlainSession))
            }
            async fn catalog_session(
                &self,
                _client: &HttpClient,
                _props: &HashMap<String, String>,
            ) -> Result<Arc<dyn AuthSession>> {
                Ok(Arc::new(PlainSession))
            }
        }

        let mut server = Server::new_async().await;
        let config_mock = create_config_mock(&mut server).await;
        let captured = Arc::new(AsyncMutex::new(None));
        let _catalog = RestCatalog::new(
            SessionContext::empty(),
            RestCatalogTestFixture::builder()
                .uri(server.url())
                .props(HashMap::from([(
                    "token".to_string(),
                    "tok-user".to_string(),
                )]))
                .build(),
            Some(Box::new(CapturingManager(captured.clone()))),
            Some(Arc::new(LocalFsStorageFactory)),
            Runtime::current(),
            None,
        )
        .await
        .unwrap();

        config_mock.assert_async().await;
        let props = captured.lock().await.clone().unwrap();
        assert_eq!(props.get("token").map(String::as_str), Some("tok-user"));
        assert_eq!(
            props.get(REST_CATALOG_PROP_URI).map(String::as_str),
            Some(server.url().as_str())
        );
    }

    #[tokio::test]
    async fn test_catalog_session_receives_resolved_warehouse() {
        use tokio::sync::Mutex as AsyncMutex;

        // A custom manager must receive the resolved warehouse in the props
        // handed to `catalog_session`, with the standard precedence:
        // server default < client-side warehouse < server override.
        #[derive(Debug)]
        struct PlainSession;
        #[async_trait]
        impl AuthSession for PlainSession {
            async fn authenticate(&self, _request: &mut HttpRequest) -> Result<()> {
                Ok(())
            }
        }

        #[derive(Debug)]
        struct CapturingManager(Arc<AsyncMutex<Option<HashMap<String, String>>>>);
        #[async_trait]
        impl AuthManager for CapturingManager {
            async fn init_session(
                &self,
                _client: &HttpClient,
                _props: &HashMap<String, String>,
            ) -> Result<Box<dyn AuthSession>> {
                Ok(Box::new(PlainSession))
            }
            async fn catalog_session(
                &self,
                _client: &HttpClient,
                props: &HashMap<String, String>,
            ) -> Result<Arc<dyn AuthSession>> {
                *self.0.lock().await = Some(props.clone());
                Ok(Arc::new(PlainSession))
            }
        }

        // Client warehouse wins over a server default.
        let mut server = Server::new_async().await;
        let config_mock = server
            .mock("GET", "/v1/config")
            .match_query(Matcher::UrlEncoded(
                "warehouse".to_string(),
                "client-wh".to_string(),
            ))
            .with_status(200)
            .with_body(r#"{"defaults": {"warehouse": "default-wh"}, "overrides": {}}"#)
            .create_async()
            .await;
        let captured = Arc::new(AsyncMutex::new(None));
        let catalog = RestCatalog::new(
            SessionContext::empty(),
            RestCatalogTestFixture::builder()
                .uri(server.url())
                .warehouse("client-wh".to_string())
                .build(),
            Some(Box::new(CapturingManager(captured.clone()))),
            Some(Arc::new(LocalFsStorageFactory)),
            Runtime::current(),
            None,
        )
        .await
        .unwrap();
        let client = catalog.client();
        assert_eq!(client.config.warehouse().as_deref(), Some("client-wh"));
        config_mock.assert_async().await;
        let props = captured.lock().await.clone().unwrap();
        assert_eq!(
            props.get("warehouse").map(String::as_str),
            Some("client-wh")
        );

        // A server override wins over the client warehouse.
        let mut server = Server::new_async().await;
        let config_mock = server
            .mock("GET", "/v1/config")
            .match_query(Matcher::UrlEncoded(
                "warehouse".to_string(),
                "client-wh".to_string(),
            ))
            .with_status(200)
            .with_body(r#"{"defaults": {}, "overrides": {"warehouse": "override-wh"}}"#)
            .create_async()
            .await;
        let captured = Arc::new(AsyncMutex::new(None));
        let catalog = RestCatalog::new(
            SessionContext::empty(),
            RestCatalogTestFixture::builder()
                .uri(server.url())
                .warehouse("client-wh".to_string())
                .build(),
            Some(Box::new(CapturingManager(captured.clone()))),
            Some(Arc::new(LocalFsStorageFactory)),
            Runtime::current(),
            None,
        )
        .await
        .unwrap();
        let client = catalog.client();
        assert_eq!(client.config.warehouse().as_deref(), Some("override-wh"));
        config_mock.assert_async().await;
        let props = captured.lock().await.clone().unwrap();
        assert_eq!(
            props.get("warehouse").map(String::as_str),
            Some("override-wh")
        );
    }

    #[tokio::test]
    async fn test_init_session_dropped_before_catalog_session() {
        use std::sync::atomic::{AtomicBool, Ordering};

        // A manager whose init session guards a one-shot resource (released on
        // drop) must see it released before `catalog_session` is invoked.
        #[derive(Debug)]
        struct GuardSession(Arc<AtomicBool>);
        impl Drop for GuardSession {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        #[async_trait]
        impl AuthSession for GuardSession {
            async fn authenticate(&self, _request: &mut HttpRequest) -> Result<()> {
                Ok(())
            }
        }

        #[derive(Debug)]
        struct PlainSession;
        #[async_trait]
        impl AuthSession for PlainSession {
            async fn authenticate(&self, _request: &mut HttpRequest) -> Result<()> {
                Ok(())
            }
        }

        #[derive(Debug)]
        struct GuardManager(Arc<AtomicBool>);
        #[async_trait]
        impl AuthManager for GuardManager {
            async fn init_session(
                &self,
                _client: &HttpClient,
                _props: &HashMap<String, String>,
            ) -> Result<Box<dyn AuthSession>> {
                Ok(Box::new(GuardSession(self.0.clone())))
            }
            async fn catalog_session(
                &self,
                _client: &HttpClient,
                _props: &HashMap<String, String>,
            ) -> Result<Arc<dyn AuthSession>> {
                if !self.0.load(Ordering::SeqCst) {
                    return Err(Error::new(
                        ErrorKind::Unexpected,
                        "init session must be dropped before catalog_session",
                    ));
                }
                Ok(Arc::new(PlainSession))
            }
        }

        let mut server = Server::new_async().await;
        let config_mock = create_config_mock(&mut server).await;

        let dropped = Arc::new(AtomicBool::new(false));
        let _catalog = RestCatalog::new(
            SessionContext::empty(),
            RestCatalogTestFixture::builder().uri(server.url()).build(),
            Some(Box::new(GuardManager(dropped.clone()))),
            Some(Arc::new(LocalFsStorageFactory)),
            Runtime::current(),
            None,
        )
        .await
        .unwrap();

        config_mock.assert_async().await;
        assert!(dropped.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn test_contextual_session_authenticates_each_catalog_request() {
        let mut server = Server::new_async().await;
        let config_mock = create_config_mock(&mut server).await;
        let first_page = server
            .mock("GET", "/v1/namespaces")
            .match_header("x-session-id", "session-123")
            .with_body(r#"{"namespaces": [["ns1"]], "next-page-token": "next"}"#)
            .create_async()
            .await;
        let second_page = server
            .mock("GET", "/v1/namespaces?pageToken=next")
            .match_header("x-session-id", "session-123")
            .with_body(r#"{"namespaces": [["ns2"]]}"#)
            .create_async()
            .await;

        let (catalog, seen_session_ids) = context_catalog(
            RestCatalogTestFixture::builder().uri(server.url()).build(),
            false,
        )
        .await;
        let context = SessionContext::builder()
            .session_id("session-123".to_string())
            .build();

        let namespaces = catalog.list_namespaces(&context, None).await.unwrap();

        assert_eq!(namespaces, vec![
            NamespaceIdent::new("ns1".to_string()),
            NamespaceIdent::new("ns2".to_string()),
        ]);
        assert_eq!(*seen_session_ids.lock().unwrap(), vec![
            "session-123",
            "session-123"
        ]);
        config_mock.assert_async().await;
        first_page.assert_async().await;
        second_page.assert_async().await;
    }

    #[tokio::test]
    async fn test_contextual_session_authenticates_namespace_exists_head() {
        let mut server = Server::new_async().await;
        let config_mock = create_config_mock_with_exists_endpoints(&mut server).await;
        let exists_mock = server
            .mock("HEAD", "/v1/namespaces/ns1")
            .match_header("x-session-id", "namespace-session")
            .with_status(204)
            .create_async()
            .await;
        let (catalog, seen_session_ids) = context_catalog(
            RestCatalogTestFixture::builder().uri(server.url()).build(),
            false,
        )
        .await;
        let context = SessionContext::builder()
            .session_id("namespace-session".to_string())
            .build();

        assert!(
            catalog
                .namespace_exists(&context, &NamespaceIdent::new("ns1".to_string()))
                .await
                .unwrap()
        );
        assert_eq!(*seen_session_ids.lock().unwrap(), vec!["namespace-session"]);
        config_mock.assert_async().await;
        exists_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_contextual_session_authenticates_table_exists_head() {
        let mut server = Server::new_async().await;
        let config_mock = create_config_mock_with_exists_endpoints(&mut server).await;
        let exists_mock = server
            .mock("HEAD", "/v1/namespaces/ns1/tables/table1")
            .match_header("x-session-id", "table-session")
            .with_status(204)
            .create_async()
            .await;
        let (catalog, seen_session_ids) = context_catalog(
            RestCatalogTestFixture::builder().uri(server.url()).build(),
            false,
        )
        .await;
        let context = SessionContext::builder()
            .session_id("table-session".to_string())
            .build();

        assert!(
            catalog
                .table_exists(
                    &context,
                    &TableIdent::new(NamespaceIdent::new("ns1".to_string()), "table1".to_string(),),
                )
                .await
                .unwrap()
        );
        assert_eq!(*seen_session_ids.lock().unwrap(), vec!["table-session"]);
        config_mock.assert_async().await;
        exists_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_contextual_session_authenticates_write_operation() {
        let mut server = Server::new_async().await;
        let config_mock = create_config_mock(&mut server).await;
        let drop_mock = server
            .mock("DELETE", "/v1/namespaces/ns1")
            .match_header("x-session-id", "write-session")
            .with_status(204)
            .create_async()
            .await;
        let (catalog, seen_session_ids) = context_catalog(
            RestCatalogTestFixture::builder().uri(server.url()).build(),
            false,
        )
        .await;
        let context = SessionContext::builder()
            .session_id("write-session".to_string())
            .build();

        catalog
            .drop_namespace(&context, &NamespaceIdent::new("ns1".to_string()))
            .await
            .unwrap();
        assert_eq!(*seen_session_ids.lock().unwrap(), vec!["write-session"]);
        config_mock.assert_async().await;
        drop_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_contextual_session_error_prevents_operation_request() {
        let mut server = Server::new_async().await;
        let config_mock = create_config_mock(&mut server).await;
        let list_mock = server
            .mock("GET", "/v1/namespaces")
            .expect(0)
            .create_async()
            .await;
        let (catalog, seen_session_ids) = context_catalog(
            RestCatalogTestFixture::builder().uri(server.url()).build(),
            true,
        )
        .await;
        let context = SessionContext::builder()
            .session_id("failing-session".to_string())
            .build();

        let error = catalog.list_namespaces(&context, None).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Unexpected);
        assert_eq!(error.message(), "contextual session failure");
        assert_eq!(*seen_session_ids.lock().unwrap(), vec!["failing-session"]);
        config_mock.assert_async().await;
        list_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_config_debug_redacts_secrets() {
        let mut server = Server::new_async().await;
        let config_mock = server
            .mock("GET", "/v1/config")
            .match_query(Matcher::Any)
            .with_status(200)
            .with_body(r#"{"defaults": {}, "overrides": {}}"#)
            .create_async()
            .await;
        let config = RestCatalogTestFixture::builder()
            .uri(server.url())
            .props(HashMap::from([
                ("token".to_string(), "tok-secret".to_string()),
                ("credential".to_string(), "id:cred-secret".to_string()),
                ("header.authorization".to_string(), "Basic xyz".to_string()),
                ("adls.account-key".to_string(), "adls-secret".to_string()),
                ("s3.sse.key".to_string(), "sse-secret".to_string()),
                (
                    "adls.connection-string".to_string(),
                    "cs-secret".to_string(),
                ),
                ("warehouse".to_string(), "wh1".to_string()),
            ]))
            .build();

        let props = config.into_props();
        let typed = RestCatalogProperties::from_properties(&props).unwrap();
        let out = format!("{typed:?}");
        assert!(out.contains("[REDACTED]"));
        assert!(out.contains("wh1"));
        let catalog = RestSessionCatalogBuilder::default()
            .with_auth_manager(NoopAuthManager)
            .load("rest", props)
            .await
            .unwrap();
        for output in [out, format!("{catalog:?}")] {
            for secret in [
                "tok-secret",
                "cred-secret",
                "Basic xyz",
                "adls-secret",
                "sse-secret",
                "cs-secret",
            ] {
                assert!(!output.contains(secret));
            }
        }
        config_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_auth_type_defaults() {
        // Unset `rest.auth.type`: `oauth2` when any OAuth material is
        // configured (existing setups keep working), `none` otherwise.
        let bare = RestCatalogTestFixture::builder()
            .uri("http://localhost".to_string())
            .build();
        assert!(format!("{:?}", bare.auth_manager(None).unwrap()).contains("NoopAuthManager"));

        let with_token = RestCatalogTestFixture::builder()
            .uri("http://localhost".to_string())
            .props(HashMap::from([("token".to_string(), "tok".to_string())]))
            .build();
        assert!(format!("{:?}", with_token.auth_manager(None).unwrap()).contains("OAuth2Manager"));

        // An explicit type is matched case-insensitively.
        let mixed_case = RestCatalogTestFixture::builder()
            .uri("http://localhost".to_string())
            .props(HashMap::from([(
                REST_CATALOG_PROP_AUTH_TYPE.to_string(),
                "OAuth2".to_string(),
            )]))
            .build();
        assert!(format!("{:?}", mixed_case.auth_manager(None).unwrap()).contains("OAuth2Manager"));

        // An explicit OAuth endpoint is oauth2 intent too: the manager can
        // still pick up a server-supplied token from `/v1/config`.
        let with_endpoint = RestCatalogTestFixture::builder()
            .uri("http://localhost".to_string())
            .props(HashMap::from([(
                "oauth2-server-uri".to_string(),
                "http://auth.example.com/tokens".to_string(),
            )]))
            .build();
        assert!(
            format!("{:?}", with_endpoint.auth_manager(None).unwrap()).contains("OAuth2Manager")
        );
    }

    #[tokio::test]
    async fn test_unknown_auth_type_is_rejected() {
        let props = HashMap::from([(
            REST_CATALOG_PROP_AUTH_TYPE.to_string(),
            "kerberos".to_string(),
        )]);
        let config = RestCatalogTestFixture::builder()
            .uri("http://localhost".to_string())
            .props(props)
            .build();

        let err = RestSessionCatalogBuilder::default()
            .load("test", config.into_props())
            .await
            .unwrap_err();
        assert!(err.message().contains(REST_CATALOG_PROP_AUTH_TYPE));
    }

    #[cfg(feature = "sigv4")]
    fn sigv4_props() -> HashMap<String, String> {
        HashMap::from([
            (REST_CATALOG_PROP_AUTH_TYPE.into(), "SiGv4".into()),
            (
                crate::REST_CATALOG_PROP_SIGNING_REGION.into(),
                "us-east-1".into(),
            ),
            (
                crate::REST_CATALOG_PROP_ACCESS_KEY_ID.into(),
                "CATALOG".into(),
            ),
            (
                crate::REST_CATALOG_PROP_SECRET_ACCESS_KEY.into(),
                "catalog-secret".into(),
            ),
        ])
    }

    #[cfg(feature = "sigv4")]
    #[tokio::test]
    async fn test_configured_sigv4_signs_handshake_catalog_and_context_requests() {
        use mockito::Matcher;

        let mut server = Server::new_async().await;
        let config = server
            .mock("GET", "/v1/config")
            .match_header(
                "authorization",
                Matcher::Regex(
                    r"^AWS4-HMAC-SHA256 Credential=CATALOG/\d{8}/us-east-1/execute-api/".into(),
                ),
            )
            .match_header("original-authorization", Matcher::Missing)
            .with_status(200)
            .with_body(
                r#"{"defaults":{},"overrides":{
                "rest.signing-region":"eu-west-1",
                "rest.access-key-id":"SERVER",
                "rest.secret-access-key":"server-secret",
                "token":"server-token"
            }}"#,
            )
            .create_async()
            .await;
        let catalog_request = server
            .mock("GET", "/v1/namespaces")
            .match_header(
                "authorization",
                Matcher::Regex(
                    r"^AWS4-HMAC-SHA256 Credential=SERVER/\d{8}/eu-west-1/execute-api/".into(),
                ),
            )
            .match_header("original-authorization", "Bearer server-token")
            .with_status(200)
            .with_body(r#"{"namespaces":[]}"#)
            .create_async()
            .await;
        let context_request = server
            .mock("GET", "/v1/namespaces")
            .match_header(
                "authorization",
                Matcher::Regex(
                    r"^AWS4-HMAC-SHA256 Credential=CONTEXT/\d{8}/ap-south-1/execute-api/".into(),
                ),
            )
            .match_header("original-authorization", "Bearer server-token")
            .match_header("x-amz-security-token", "context-token")
            .with_status(200)
            .with_body(r#"{"namespaces":[]}"#)
            .create_async()
            .await;
        let catalog = RestSessionCatalog::new(
            RestCatalogTestFixture::builder()
                .uri(server.url())
                .props(sigv4_props())
                .build(),
            None,
            None,
            Runtime::current(),
            None,
        )
        .await
        .unwrap();
        catalog
            .list_namespaces(&SessionContext::empty(), None)
            .await
            .unwrap();
        let context = SessionContext::builder()
            .properties(HashMap::from([(
                crate::REST_CATALOG_PROP_SIGNING_REGION.into(),
                "ap-south-1".into(),
            )]))
            .credentials(HashMap::from([
                (
                    crate::REST_CATALOG_PROP_ACCESS_KEY_ID.into(),
                    "CONTEXT".to_string().into(),
                ),
                (
                    crate::REST_CATALOG_PROP_SECRET_ACCESS_KEY.into(),
                    "context-secret".to_string().into(),
                ),
                (
                    crate::REST_CATALOG_PROP_SESSION_TOKEN.into(),
                    "context-token".to_string().into(),
                ),
            ]))
            .build();
        catalog.list_namespaces(&context, None).await.unwrap();
        config.assert_async().await;
        catalog_request.assert_async().await;
        context_request.assert_async().await;
    }

    #[cfg(feature = "sigv4")]
    #[tokio::test]
    async fn test_configured_sigv4_delegate_modes() {
        for delegate in [None, Some("OAuth2"), Some("none")] {
            let mut props = sigv4_props();
            props.insert("token".into(), "delegate-token".into());
            if let Some(delegate) = delegate {
                props.insert(
                    REST_CATALOG_PROP_SIGV4_DELEGATE_AUTH_TYPE.into(),
                    delegate.into(),
                );
            }
            let manager = RestCatalogTestFixture::builder()
                .uri("http://localhost".into())
                .props(props.clone())
                .build()
                .auth_manager(None)
                .unwrap();
            let session = manager.init_session(&test_client(), &props).await.unwrap();
            let mut request = HttpRequest::new(
                Client::new()
                    .get("https://rest.example.com/v1/config")
                    .build()
                    .unwrap(),
            );
            session.authenticate(&mut request).await.unwrap();
            assert!(
                request
                    .headers()
                    .get("authorization")
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .starts_with("AWS4-HMAC-SHA256 ")
            );
            if delegate == Some("none") {
                assert!(!request.headers().contains_key("original-authorization"));
            } else {
                assert_eq!(
                    request.headers().get("original-authorization").unwrap(),
                    "Bearer delegate-token"
                );
            }
        }
        let mut props = sigv4_props();
        props.insert(
            REST_CATALOG_PROP_SIGV4_DELEGATE_AUTH_TYPE.into(),
            "sigv4".into(),
        );
        let err = RestCatalogTestFixture::builder()
            .uri("http://localhost".into())
            .props(props)
            .build()
            .auth_manager(None)
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert_eq!(
            err.message(),
            "Cannot delegate a SigV4 auth manager to sigv4 auth manager"
        );
    }

    #[tokio::test]
    async fn test_legacy_sigv4_switch_and_injected_manager_precedence() {
        let config = |enabled: &str| {
            RestCatalogTestFixture::builder()
                .uri("http://localhost".into())
                .props(HashMap::from([
                    (REST_CATALOG_PROP_AUTH_TYPE.into(), "none".into()),
                    (REST_CATALOG_PROP_SIGV4_ENABLED.into(), enabled.into()),
                ]))
                .build()
        };
        #[cfg(feature = "sigv4")]
        assert!(config("TRUE").auth_manager(None).unwrap().signs_requests());
        assert!(!config("false").auth_manager(None).unwrap().signs_requests());
        let manager = config("TRUE")
            .auth_manager(Some(Arc::new(NoopAuthManager)))
            .unwrap();
        assert!(!manager.signs_requests());
    }

    #[cfg(not(feature = "sigv4"))]
    #[tokio::test]
    async fn test_configured_sigv4_requires_the_feature() {
        for (key, value) in [
            (REST_CATALOG_PROP_AUTH_TYPE, AUTH_TYPE_SIGV4),
            (REST_CATALOG_PROP_SIGV4_ENABLED, "true"),
        ] {
            let err = RestCatalogTestFixture::builder()
                .uri("http://localhost".into())
                .props(HashMap::from([(key.into(), value.into())]))
                .build()
                .auth_manager(None)
                .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::FeatureUnsupported);
            assert!(err.message().contains("`sigv4` feature"));
        }
    }

    #[cfg(feature = "sigv4")]
    #[tokio::test]
    async fn test_a_signing_manager_does_not_follow_redirects() {
        let mut server = Server::new_async().await;
        let redirect = server
            .mock("GET", "/v1/config")
            .with_status(307)
            .with_header("location", "https://elsewhere.example.com/v1/config")
            .create_async()
            .await;

        let config = RestCatalogTestFixture::builder()
            .uri(server.url())
            .props(sigv4_test_props([]))
            .build();
        let manager = Box::new(test_sigv4_manager());
        let err = RestSessionCatalog::new(config, Some(manager), None, Runtime::current(), None)
            .await
            .unwrap_err();

        assert!(err.to_string().contains("307"), "{err}");
        redirect.assert_async().await;
    }

    #[tokio::test]
    async fn test_a_non_signing_manager_still_follows_redirects() {
        let mut server = Server::new_async().await;
        let redirect = server
            .mock("GET", "/v1/config")
            .with_status(307)
            .with_header("location", "/v1/config-final")
            .create_async()
            .await;
        let final_config = server
            .mock("GET", "/v1/config-final")
            .with_status(200)
            .with_body(r#"{"overrides": {}, "defaults": {}}"#)
            .create_async()
            .await;
        let namespaces = server
            .mock("GET", "/v1/namespaces")
            .with_status(200)
            .with_body(r#"{"namespaces": []}"#)
            .create_async()
            .await;

        let config = RestCatalogTestFixture::builder().uri(server.url()).build();
        test_catalog_with(config, NoopAuthManager)
            .await
            .list_namespaces(&SessionContext::empty(), None)
            .await
            .unwrap();

        redirect.assert_async().await;
        final_config.assert_async().await;
        namespaces.assert_async().await;
    }

    /// Hands out copies of `session`, which it says sign if `signs`.
    #[derive(Debug)]
    struct StubManager<S> {
        session: S,
        signs: bool,
    }

    #[async_trait]
    impl<S: AuthSession + Clone> AuthManager for StubManager<S> {
        async fn init_session(
            &self,
            _: &HttpClient,
            _: &HashMap<String, String>,
        ) -> Result<Box<dyn AuthSession>> {
            Ok(Box::new(self.session.clone()))
        }

        async fn catalog_session(
            &self,
            _: &HttpClient,
            _: &HashMap<String, String>,
        ) -> Result<Arc<dyn AuthSession>> {
            Ok(Arc::new(self.session.clone()))
        }

        fn signs_requests(&self) -> bool {
            self.signs
        }
    }

    #[tokio::test]
    async fn test_a_signing_manager_warns_about_an_injected_client() {
        let mut server = Server::new_async().await;
        let _config = create_config_mock(&mut server).await;
        let mut warned = Vec::new();
        for client in [None, Some(Client::new())] {
            let log = crate::test_utils::CapturedLog::default();
            let _guard = tracing::subscriber::set_default(log.clone());
            let mut builder = RestSessionCatalogBuilder::default().with_auth_manager(StubManager {
                session: PlainContextSession,
                signs: true,
            });
            if let Some(client) = client {
                builder = builder.with_client(client);
            }
            let props = RestCatalogTestFixture::builder()
                .uri(server.url())
                .build()
                .into_props();
            builder.load("test", props).await.unwrap();
            warned.push(log.0.lock().unwrap().contains("must not follow redirects"));
        }

        assert_eq!(warned, [false, true]);
    }

    #[tokio::test]
    async fn test_header_prop_overrides_a_header_the_session_sets() {
        #[derive(Debug, Clone)]
        struct BearerSession;

        #[async_trait]
        impl AuthSession for BearerSession {
            async fn authenticate(&self, request: &mut HttpRequest) -> Result<()> {
                request
                    .headers_mut()
                    .insert("authorization", HeaderValue::from_static("Bearer session"));
                Ok(())
            }
        }

        let mut server = Server::new_async().await;
        let config_mock = server
            .mock("GET", "/v1/config")
            .match_header("authorization", "Basic xyz")
            .with_body(r#"{"overrides": {}, "defaults": {}}"#)
            .create_async()
            .await;
        let namespaces_mock = server
            .mock("GET", "/v1/namespaces")
            .match_header("authorization", "Basic xyz")
            .with_body(r#"{"namespaces": []}"#)
            .create_async()
            .await;
        let config = RestCatalogTestFixture::builder()
            .uri(server.url())
            .props(HashMap::from([(
                "header.authorization".to_string(),
                "Basic xyz".to_string(),
            )]))
            .build();

        let manager = StubManager {
            session: BearerSession,
            signs: false,
        };
        test_catalog_with(config, manager)
            .await
            .list_namespaces(&SessionContext::empty(), None)
            .await
            .unwrap();

        config_mock.assert_async().await;
        namespaces_mock.assert_async().await;
    }

    #[cfg(feature = "sigv4")]
    #[tokio::test]
    async fn test_configured_authorization_header_overrides_the_token_but_not_the_signature() {
        use mockito::{Matcher, Mock};

        let mut server = Server::new_async().await;
        let signed = |m: Mock| {
            m.match_header("authorization", Matcher::Regex("^AWS4-HMAC-SHA256 ".into()))
                .match_header("original-authorization", "Bearer configured")
        };
        let config_mock = signed(server.mock("GET", "/v1/config"))
            .with_status(200)
            .with_body(r#"{"overrides": {}, "defaults": {}}"#)
            .create_async()
            .await;
        let namespaces_mock = signed(server.mock("GET", "/v1/namespaces"))
            .with_status(200)
            .with_body(r#"{"namespaces": []}"#)
            .create_async()
            .await;

        let config = RestCatalogTestFixture::builder()
            .uri(server.url())
            .props(sigv4_test_props([(
                "header.authorization",
                "Bearer configured",
            )]))
            .build();
        let token = OAuth2Manager::new("http://localhost/unused").with_token("some-oauth-token");
        let catalog = test_catalog_with(config, test_sigv4_manager_over(Arc::new(token))).await;

        catalog
            .list_namespaces(&SessionContext::empty(), None)
            .await
            .unwrap();

        config_mock.assert_async().await;
        namespaces_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_with_auth_manager_overrides_config() {
        // A custom auth manager takes precedence over `rest.auth.type`.
        #[derive(Debug)]
        struct StubAuthManager;
        #[async_trait]
        impl AuthManager for StubAuthManager {
            async fn init_session(
                &self,
                _client: &HttpClient,
                _props: &HashMap<String, String>,
            ) -> Result<Box<dyn AuthSession>> {
                unimplemented!()
            }
            async fn catalog_session(
                &self,
                _client: &HttpClient,
                _props: &HashMap<String, String>,
            ) -> Result<Arc<dyn AuthSession>> {
                unimplemented!()
            }
        }

        let config = RestCatalogTestFixture::builder()
            .uri("http://localhost".to_string())
            .props(HashMap::from([(
                REST_CATALOG_PROP_AUTH_TYPE.to_string(),
                "kerberos".to_string(),
            )]))
            .build();

        // The unknown auth type is never consulted.
        assert!(config.auth_manager(Some(Arc::new(StubAuthManager))).is_ok());
    }

    #[tokio::test]
    async fn test_list_namespace_with_pagination() {
        let mut server = Server::new_async().await;

        let config_mock = create_config_mock(&mut server).await;

        let list_ns_mock_page1 = server
            .mock("GET", "/v1/namespaces")
            .with_body(
                r#"{
                "namespaces": [
                    ["ns1", "ns11"],
                    ["ns2"]
                ],
                "next-page-token": "token123"
            }"#,
            )
            .create_async()
            .await;

        let list_ns_mock_page2 = server
            .mock("GET", "/v1/namespaces?pageToken=token123")
            .with_body(
                r#"{
                "namespaces": [
                    ["ns3"],
                    ["ns4", "ns41"]
                ]
            }"#,
            )
            .create_async()
            .await;

        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;

        let namespaces = catalog
            .list_namespaces(&SessionContext::empty(), None)
            .await
            .unwrap();

        let expected_ns = vec![
            NamespaceIdent::from_vec(vec!["ns1".to_string(), "ns11".to_string()]).unwrap(),
            NamespaceIdent::from_vec(vec!["ns2".to_string()]).unwrap(),
            NamespaceIdent::from_vec(vec!["ns3".to_string()]).unwrap(),
            NamespaceIdent::from_vec(vec!["ns4".to_string(), "ns41".to_string()]).unwrap(),
        ];

        assert_eq!(expected_ns, namespaces);

        config_mock.assert_async().await;
        list_ns_mock_page1.assert_async().await;
        list_ns_mock_page2.assert_async().await;
    }

    #[tokio::test]
    async fn test_list_namespace_with_multiple_pages() {
        let mut server = Server::new_async().await;

        let config_mock = create_config_mock(&mut server).await;

        // Page 1
        let list_ns_mock_page1 = server
            .mock("GET", "/v1/namespaces")
            .with_body(
                r#"{
                "namespaces": [
                    ["ns1", "ns11"],
                    ["ns2"]
                ],
                "next-page-token": "page2"
            }"#,
            )
            .create_async()
            .await;

        // Page 2
        let list_ns_mock_page2 = server
            .mock("GET", "/v1/namespaces?pageToken=page2")
            .with_body(
                r#"{
                "namespaces": [
                    ["ns3"],
                    ["ns4", "ns41"]
                ],
                "next-page-token": "page3"
            }"#,
            )
            .create_async()
            .await;

        // Page 3
        let list_ns_mock_page3 = server
            .mock("GET", "/v1/namespaces?pageToken=page3")
            .with_body(
                r#"{
                "namespaces": [
                    ["ns5", "ns51", "ns511"]
                ],
                "next-page-token": "page4"
            }"#,
            )
            .create_async()
            .await;

        // Page 4
        let list_ns_mock_page4 = server
            .mock("GET", "/v1/namespaces?pageToken=page4")
            .with_body(
                r#"{
                "namespaces": [
                    ["ns6"],
                    ["ns7"]
                ],
                "next-page-token": "page5"
            }"#,
            )
            .create_async()
            .await;

        // Page 5 (final page)
        let list_ns_mock_page5 = server
            .mock("GET", "/v1/namespaces?pageToken=page5")
            .with_body(
                r#"{
                "namespaces": [
                    ["ns8", "ns81"]
                ]
            }"#,
            )
            .create_async()
            .await;

        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;

        let namespaces = catalog
            .list_namespaces(&SessionContext::empty(), None)
            .await
            .unwrap();

        let expected_ns = vec![
            NamespaceIdent::from_vec(vec!["ns1".to_string(), "ns11".to_string()]).unwrap(),
            NamespaceIdent::from_vec(vec!["ns2".to_string()]).unwrap(),
            NamespaceIdent::from_vec(vec!["ns3".to_string()]).unwrap(),
            NamespaceIdent::from_vec(vec!["ns4".to_string(), "ns41".to_string()]).unwrap(),
            NamespaceIdent::from_vec(vec![
                "ns5".to_string(),
                "ns51".to_string(),
                "ns511".to_string(),
            ])
            .unwrap(),
            NamespaceIdent::from_vec(vec!["ns6".to_string()]).unwrap(),
            NamespaceIdent::from_vec(vec!["ns7".to_string()]).unwrap(),
            NamespaceIdent::from_vec(vec!["ns8".to_string(), "ns81".to_string()]).unwrap(),
        ];

        assert_eq!(expected_ns, namespaces);

        // Verify all page requests were made
        config_mock.assert_async().await;
        list_ns_mock_page1.assert_async().await;
        list_ns_mock_page2.assert_async().await;
        list_ns_mock_page3.assert_async().await;
        list_ns_mock_page4.assert_async().await;
        list_ns_mock_page5.assert_async().await;
    }

    #[tokio::test]
    async fn test_create_namespace() {
        let mut server = Server::new_async().await;

        let config_mock = create_config_mock(&mut server).await;

        let create_ns_mock = server
            .mock("POST", "/v1/namespaces")
            .with_body(
                r#"{
                "namespace": [ "ns1", "ns11"],
                "properties" : {
                    "key1": "value1"
                }
            }"#,
            )
            .create_async()
            .await;

        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;

        let namespaces = catalog
            .create_namespace(
                &SessionContext::empty(),
                &NamespaceIdent::from_vec(vec!["ns1".to_string(), "ns11".to_string()]).unwrap(),
                HashMap::from([("key1".to_string(), "value1".to_string())]),
            )
            .await
            .unwrap();

        let expected_ns = Namespace::with_properties(
            NamespaceIdent::from_vec(vec!["ns1".to_string(), "ns11".to_string()]).unwrap(),
            HashMap::from([("key1".to_string(), "value1".to_string())]),
        );

        assert_eq!(expected_ns, namespaces);

        config_mock.assert_async().await;
        create_ns_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_get_namespace() {
        let mut server = Server::new_async().await;

        let config_mock = create_config_mock(&mut server).await;

        let get_ns_mock = server
            .mock("GET", "/v1/namespaces/ns1")
            .with_body(
                r#"{
                "namespace": [ "ns1"],
                "properties" : {
                    "key1": "value1"
                }
            }"#,
            )
            .create_async()
            .await;

        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;

        let namespaces = catalog
            .get_namespace(
                &SessionContext::empty(),
                &NamespaceIdent::new("ns1".to_string()),
            )
            .await
            .unwrap();

        let expected_ns = Namespace::with_properties(
            NamespaceIdent::new("ns1".to_string()),
            HashMap::from([("key1".to_string(), "value1".to_string())]),
        );

        assert_eq!(expected_ns, namespaces);

        config_mock.assert_async().await;
        get_ns_mock.assert_async().await;
    }

    #[tokio::test]
    async fn check_namespace_exists() {
        let mut server = Server::new_async().await;

        let config_mock = create_config_mock_with_exists_endpoints(&mut server).await;

        let get_ns_mock = server
            .mock("HEAD", "/v1/namespaces/ns1")
            .with_status(204)
            .create_async()
            .await;

        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;

        assert!(
            catalog
                .namespace_exists(
                    &SessionContext::empty(),
                    &NamespaceIdent::new("ns1".to_string())
                )
                .await
                .unwrap()
        );

        config_mock.assert_async().await;
        get_ns_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_namespace_exists_falls_back_to_get_when_head_not_advertised() {
        let mut server = Server::new_async().await;

        // No `endpoints` advertised, and the default set has no HEAD namespace
        // route, so `namespace_exists` falls back to a GET load-namespace.
        let config_mock = create_config_mock(&mut server).await;
        let get_ns_mock = server
            .mock("GET", "/v1/namespaces/ns1")
            .with_status(200)
            .with_body(
                r#"{
                "namespace": ["ns1"],
                "properties": {}
            }"#,
            )
            .create_async()
            .await;

        let catalog = RestCatalog::new(
            SessionContext::empty(),
            RestCatalogTestFixture::builder().uri(server.url()).build(),
            None,
            Some(Arc::new(LocalFsStorageFactory)),
            Runtime::current(),
            None,
        )
        .await
        .unwrap();

        assert!(
            catalog
                .namespace_exists(&NamespaceIdent::new("ns1".to_string()))
                .await
                .unwrap()
        );

        config_mock.assert_async().await;
        get_ns_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_drop_namespace() {
        let mut server = Server::new_async().await;

        let config_mock = create_config_mock(&mut server).await;

        let drop_ns_mock = server
            .mock("DELETE", "/v1/namespaces/ns1")
            .with_status(204)
            .create_async()
            .await;

        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;

        catalog
            .drop_namespace(
                &SessionContext::empty(),
                &NamespaceIdent::new("ns1".to_string()),
            )
            .await
            .unwrap();

        config_mock.assert_async().await;
        drop_ns_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_list_tables() {
        let mut server = Server::new_async().await;

        let config_mock = create_config_mock(&mut server).await;

        let list_tables_mock = server
            .mock("GET", "/v1/namespaces/ns1/tables")
            .with_status(200)
            .with_body(
                r#"{
                "identifiers": [
                    {
                        "namespace": ["ns1"],
                        "name": "table1"
                    },
                    {
                        "namespace": ["ns1"],
                        "name": "table2"
                    }
                ]
            }"#,
            )
            .create_async()
            .await;

        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;

        let tables = catalog
            .list_tables(
                &SessionContext::empty(),
                &NamespaceIdent::new("ns1".to_string()),
            )
            .await
            .unwrap();

        let expected_tables = vec![
            TableIdent::new(NamespaceIdent::new("ns1".to_string()), "table1".to_string()),
            TableIdent::new(NamespaceIdent::new("ns1".to_string()), "table2".to_string()),
        ];

        assert_eq!(tables, expected_tables);

        config_mock.assert_async().await;
        list_tables_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_list_tables_with_pagination() {
        let mut server = Server::new_async().await;

        let config_mock = create_config_mock(&mut server).await;

        let list_tables_mock_page1 = server
            .mock("GET", "/v1/namespaces/ns1/tables")
            .with_status(200)
            .with_body(
                r#"{
                "identifiers": [
                    {
                        "namespace": ["ns1"],
                        "name": "table1"
                    },
                    {
                        "namespace": ["ns1"],
                        "name": "table2"
                    }
                ],
                "next-page-token": "token456"
            }"#,
            )
            .create_async()
            .await;

        let list_tables_mock_page2 = server
            .mock("GET", "/v1/namespaces/ns1/tables?pageToken=token456")
            .with_status(200)
            .with_body(
                r#"{
                "identifiers": [
                    {
                        "namespace": ["ns1"],
                        "name": "table3"
                    },
                    {
                        "namespace": ["ns1"],
                        "name": "table4"
                    }
                ]
            }"#,
            )
            .create_async()
            .await;

        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;

        let tables = catalog
            .list_tables(
                &SessionContext::empty(),
                &NamespaceIdent::new("ns1".to_string()),
            )
            .await
            .unwrap();

        let expected_tables = vec![
            TableIdent::new(NamespaceIdent::new("ns1".to_string()), "table1".to_string()),
            TableIdent::new(NamespaceIdent::new("ns1".to_string()), "table2".to_string()),
            TableIdent::new(NamespaceIdent::new("ns1".to_string()), "table3".to_string()),
            TableIdent::new(NamespaceIdent::new("ns1".to_string()), "table4".to_string()),
        ];

        assert_eq!(tables, expected_tables);

        config_mock.assert_async().await;
        list_tables_mock_page1.assert_async().await;
        list_tables_mock_page2.assert_async().await;
    }

    #[tokio::test]
    async fn test_list_tables_with_multiple_pages() {
        let mut server = Server::new_async().await;

        let config_mock = create_config_mock(&mut server).await;

        // Page 1
        let list_tables_mock_page1 = server
            .mock("GET", "/v1/namespaces/ns1/tables")
            .with_status(200)
            .with_body(
                r#"{
                "identifiers": [
                    {
                        "namespace": ["ns1"],
                        "name": "table1"
                    },
                    {
                        "namespace": ["ns1"],
                        "name": "table2"
                    }
                ],
                "next-page-token": "page2"
            }"#,
            )
            .create_async()
            .await;

        // Page 2
        let list_tables_mock_page2 = server
            .mock("GET", "/v1/namespaces/ns1/tables?pageToken=page2")
            .with_status(200)
            .with_body(
                r#"{
                "identifiers": [
                    {
                        "namespace": ["ns1"],
                        "name": "table3"
                    },
                    {
                        "namespace": ["ns1"],
                        "name": "table4"
                    }
                ],
                "next-page-token": "page3"
            }"#,
            )
            .create_async()
            .await;

        // Page 3
        let list_tables_mock_page3 = server
            .mock("GET", "/v1/namespaces/ns1/tables?pageToken=page3")
            .with_status(200)
            .with_body(
                r#"{
                "identifiers": [
                    {
                        "namespace": ["ns1"],
                        "name": "table5"
                    }
                ],
                "next-page-token": "page4"
            }"#,
            )
            .create_async()
            .await;

        // Page 4
        let list_tables_mock_page4 = server
            .mock("GET", "/v1/namespaces/ns1/tables?pageToken=page4")
            .with_status(200)
            .with_body(
                r#"{
                "identifiers": [
                    {
                        "namespace": ["ns1"],
                        "name": "table6"
                    },
                    {
                        "namespace": ["ns1"],
                        "name": "table7"
                    }
                ],
                "next-page-token": "page5"
            }"#,
            )
            .create_async()
            .await;

        // Page 5 (final page)
        let list_tables_mock_page5 = server
            .mock("GET", "/v1/namespaces/ns1/tables?pageToken=page5")
            .with_status(200)
            .with_body(
                r#"{
                "identifiers": [
                    {
                        "namespace": ["ns1"],
                        "name": "table8"
                    }
                ]
            }"#,
            )
            .create_async()
            .await;

        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;

        let tables = catalog
            .list_tables(
                &SessionContext::empty(),
                &NamespaceIdent::new("ns1".to_string()),
            )
            .await
            .unwrap();

        let expected_tables = vec![
            TableIdent::new(NamespaceIdent::new("ns1".to_string()), "table1".to_string()),
            TableIdent::new(NamespaceIdent::new("ns1".to_string()), "table2".to_string()),
            TableIdent::new(NamespaceIdent::new("ns1".to_string()), "table3".to_string()),
            TableIdent::new(NamespaceIdent::new("ns1".to_string()), "table4".to_string()),
            TableIdent::new(NamespaceIdent::new("ns1".to_string()), "table5".to_string()),
            TableIdent::new(NamespaceIdent::new("ns1".to_string()), "table6".to_string()),
            TableIdent::new(NamespaceIdent::new("ns1".to_string()), "table7".to_string()),
            TableIdent::new(NamespaceIdent::new("ns1".to_string()), "table8".to_string()),
        ];

        assert_eq!(tables, expected_tables);

        // Verify all page requests were made
        config_mock.assert_async().await;
        list_tables_mock_page1.assert_async().await;
        list_tables_mock_page2.assert_async().await;
        list_tables_mock_page3.assert_async().await;
        list_tables_mock_page4.assert_async().await;
        list_tables_mock_page5.assert_async().await;
    }

    #[tokio::test]
    async fn test_drop_tables() {
        let mut server = Server::new_async().await;

        let config_mock = create_config_mock(&mut server).await;

        let delete_table_mock = server
            .mock("DELETE", "/v1/namespaces/ns1/tables/table1")
            .with_status(204)
            .create_async()
            .await;

        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;

        catalog
            .drop_table(
                &SessionContext::empty(),
                &TableIdent::new(NamespaceIdent::new("ns1".to_string()), "table1".to_string()),
            )
            .await
            .unwrap();

        config_mock.assert_async().await;
        delete_table_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_check_table_exists() {
        let mut server = Server::new_async().await;

        let config_mock = create_config_mock_with_exists_endpoints(&mut server).await;

        let check_table_exists_mock = server
            .mock("HEAD", "/v1/namespaces/ns1/tables/table1")
            .with_status(204)
            .create_async()
            .await;

        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;

        assert!(
            catalog
                .table_exists(
                    &SessionContext::empty(),
                    &TableIdent::new(NamespaceIdent::new("ns1".to_string()), "table1".to_string(),),
                )
                .await
                .unwrap()
        );

        config_mock.assert_async().await;
        check_table_exists_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_table_exists_falls_back_to_load_when_head_not_advertised() {
        let mut server = Server::new_async().await;

        // No `endpoints` advertised, and the default set has no HEAD table
        // route, so `table_exists` falls back to a GET load-table.
        let config_mock = create_config_mock(&mut server).await;
        let load_table_mock = server
            .mock("GET", "/v1/namespaces/ns1/tables/table1")
            .with_status(200)
            .with_body_from_file(format!(
                "{}/testdata/{}",
                env!("CARGO_MANIFEST_DIR"),
                "load_table_response.json"
            ))
            .create_async()
            .await;

        let catalog = RestCatalog::new(
            SessionContext::empty(),
            RestCatalogTestFixture::builder().uri(server.url()).build(),
            None,
            Some(Arc::new(LocalFsStorageFactory)),
            Runtime::current(),
            None,
        )
        .await
        .unwrap();

        assert!(
            catalog
                .table_exists(&TableIdent::new(
                    NamespaceIdent::new("ns1".to_string()),
                    "table1".to_string(),
                ))
                .await
                .unwrap()
        );

        config_mock.assert_async().await;
        load_table_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_rename_table() {
        let mut server = Server::new_async().await;

        let config_mock = create_config_mock(&mut server).await;

        let rename_table_mock = server
            .mock("POST", "/v1/tables/rename")
            .with_status(204)
            .create_async()
            .await;

        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;

        catalog
            .rename_table(
                &SessionContext::empty(),
                &TableIdent::new(NamespaceIdent::new("ns1".to_string()), "table1".to_string()),
                &TableIdent::new(NamespaceIdent::new("ns1".to_string()), "table2".to_string()),
            )
            .await
            .unwrap();

        config_mock.assert_async().await;
        rename_table_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_load_table() {
        let mut server = Server::new_async().await;

        let config_mock = create_config_mock(&mut server).await;

        let rename_table_mock = server
            .mock("GET", "/v1/namespaces/ns1/tables/test1")
            .with_status(200)
            .with_body_from_file(format!(
                "{}/testdata/{}",
                env!("CARGO_MANIFEST_DIR"),
                "load_table_response.json"
            ))
            .create_async()
            .await;

        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;

        let table = catalog
            .load_table(
                &SessionContext::empty(),
                &TableIdent::new(NamespaceIdent::new("ns1".to_string()), "test1".to_string()),
            )
            .await
            .unwrap();

        assert_eq!(
            &TableIdent::from_strs(vec!["ns1", "test1"]).unwrap(),
            table.identifier()
        );
        assert_eq!(
            "s3://warehouse/database/table/metadata/00001-5f2f8166-244c-4eae-ac36-384ecdec81fc.gz.metadata.json",
            table.metadata_location().unwrap()
        );
        assert_eq!(FormatVersion::V1, table.metadata().format_version());
        assert_eq!("s3://warehouse/database/table", table.metadata().location());
        assert_eq!(
            uuid!("b55d9dda-6561-423a-8bfc-787980ce421f"),
            table.metadata().uuid()
        );
        assert_eq!(
            Utc.timestamp_millis_opt(1646787054459).unwrap(),
            table.metadata().last_updated_timestamp().unwrap()
        );
        assert_eq!(
            vec![&Arc::new(
                Schema::builder()
                    .with_fields(vec![
                        NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                        NestedField::optional(2, "data", Type::Primitive(PrimitiveType::String))
                            .into(),
                    ])
                    .build()
                    .unwrap()
            )],
            table.metadata().schemas_iter().collect::<Vec<_>>()
        );
        assert_eq!(
            &HashMap::from([
                ("owner".to_string(), "bryan".to_string()),
                (
                    "write.metadata.compression-codec".to_string(),
                    "gzip".to_string()
                )
            ]),
            table.metadata().properties()
        );
        assert_eq!(vec![&Arc::new(Snapshot::builder()
            .with_snapshot_id(3497810964824022504)
            .with_timestamp_ms(1646787054459)
            .with_manifest_list("s3://warehouse/database/table/metadata/snap-3497810964824022504-1-c4f68204-666b-4e50-a9df-b10c34bf6b82.avro")
            .with_sequence_number(0)
            .with_schema_id(0)
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::from_iter([
                    ("spark.app.id", "local-1646787004168"),
                    ("added-data-files", "1"),
                    ("added-records", "1"),
                    ("added-files-size", "697"),
                    ("changed-partition-count", "1"),
                    ("total-records", "1"),
                    ("total-files-size", "697"),
                    ("total-data-files", "1"),
                    ("total-delete-files", "0"),
                    ("total-position-deletes", "0"),
                    ("total-equality-deletes", "0")
                ].iter().map(|p| (p.0.to_string(), p.1.to_string()))),
            }).build()
        )], table.metadata().snapshots().collect::<Vec<_>>());
        assert_eq!(
            &[SnapshotLog {
                timestamp_ms: 1646787054459,
                snapshot_id: 3497810964824022504,
            }],
            table.metadata().history()
        );
        assert_eq!(
            vec![&Arc::new(SortOrder {
                order_id: 0,
                fields: vec![],
            })],
            table.metadata().sort_orders_iter().collect::<Vec<_>>()
        );

        config_mock.assert_async().await;
        rename_table_mock.assert_async().await;
    }

    /// A `loadTable` body for `ns1.test1` whose `metadata-location` names `tag`.
    fn load_table_body(tag: &str) -> serde_json::Value {
        let file = File::open(format!(
            "{}/testdata/load_table_response.json",
            env!("CARGO_MANIFEST_DIR")
        ))
        .unwrap();
        let mut body: serde_json::Value = serde_json::from_reader(BufReader::new(file)).unwrap();
        body["metadata-location"] = json!(format!("s3://warehouse/{tag}.metadata.json"));
        body
    }

    /// Mocks one `loadTable` of `ns1.test1` that expects `if_none_match` and
    /// answers `status`, carrying `etag` if given.
    async fn load_table_mock(
        server: &mut ServerGuard,
        if_none_match: Matcher,
        status: usize,
        etag: Option<&str>,
    ) -> Mock {
        let mut mock = server
            .mock("GET", "/v1/namespaces/ns1/tables/test1")
            .match_header("if-none-match", if_none_match)
            .with_status(status);
        if let Some(etag) = etag {
            mock = mock.with_header("etag", etag);
            if status == 200 {
                mock = mock.with_body(load_table_body(etag.trim_matches('"')).to_string());
            }
        }
        mock.create_async().await
    }

    fn test_table_ident() -> TableIdent {
        TableIdent::from_strs(["ns1", "test1"]).unwrap()
    }

    #[tokio::test]
    async fn test_load_table_revalidates_cached_table_with_etag() {
        let mut server = Server::new_async().await;
        let _config = create_config_mock(&mut server).await;
        let _v1 = load_table_mock(&mut server, Matcher::Missing, 200, Some("\"v1\"")).await;
        let reuse_v1 = load_table_mock(&mut server, "\"v1\"".into(), 304, None).await;
        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;
        let context = SessionContext::empty();
        let location = |table: Table| table.metadata_location().unwrap().to_string();

        let v1 = "s3://warehouse/v1.metadata.json";
        let v2 = "s3://warehouse/v2.metadata.json";
        let ident = test_table_ident();
        let load = || catalog.load_table(&context, &ident);
        assert_eq!(location(load().await.unwrap()), v1);
        assert_eq!(location(load().await.unwrap()), v1);

        reuse_v1.remove_async().await;
        let _v2 = load_table_mock(&mut server, "\"v1\"".into(), 200, Some("\"v2\"")).await;
        let reuse_v2 = load_table_mock(&mut server, "\"v2\"".into(), 304, None).await;
        assert_eq!(location(load().await.unwrap()), v2);
        assert_eq!(location(load().await.unwrap()), v2);
        reuse_v2.assert_async().await;
    }

    #[tokio::test]
    async fn test_load_table_not_modified_without_cached_table() {
        let mut server = Server::new_async().await;
        let _config = create_config_mock(&mut server).await;
        let _load = load_table_mock(&mut server, Matcher::Missing, 304, None).await;
        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;

        let err = catalog
            .load_table(&SessionContext::empty(), &test_table_ident())
            .await
            .unwrap_err();

        assert_eq!(err.kind(), ErrorKind::Unexpected);
    }

    #[tokio::test]
    async fn test_table_cache_is_per_session() {
        let mut server = Server::new_async().await;
        let _config = create_config_mock(&mut server).await;
        let miss = load_table_mock(&mut server, Matcher::Missing, 200, Some("\"v1\""))
            .await
            .expect(2);
        let hit = load_table_mock(&mut server, "\"v1\"".into(), 304, None).await;
        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;
        let session = |id: &str| SessionContext::builder().session_id(id.to_string()).build();

        for id in ["a", "b", "a"] {
            catalog
                .load_table(&session(id), &test_table_ident())
                .await
                .unwrap();
        }

        miss.assert_async().await;
        hit.assert_async().await;
    }

    /// Mocks one `loadTable` of `ns1.test1` that expects the `snapshots` query
    /// and `if_none_match`, and answers `status` with `etag`.
    async fn load_table_snapshots_mock(
        server: &mut ServerGuard,
        snapshots: Option<&str>,
        if_none_match: Matcher,
        status: usize,
        etag: &str,
    ) -> Mock {
        let query = match snapshots {
            Some(snapshots) => Matcher::UrlEncoded("snapshots".to_string(), snapshots.to_string()),
            None => Matcher::Missing,
        };
        let mut mock = server
            .mock("GET", "/v1/namespaces/ns1/tables/test1")
            .match_query(query)
            .match_header("if-none-match", if_none_match)
            .with_status(status)
            .with_header("etag", etag);
        if status == 200 {
            mock = mock.with_body(load_table_body(etag.trim_matches('"')).to_string());
        }
        mock.create_async().await
    }

    #[tokio::test]
    async fn test_load_table_omits_snapshots_query() {
        let mut server = Server::new_async().await;
        let _config = create_config_mock(&mut server).await;
        let load =
            load_table_snapshots_mock(&mut server, None, Matcher::Missing, 200, "\"v1\"").await;
        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;

        catalog
            .load_table(&SessionContext::empty(), &test_table_ident())
            .await
            .unwrap();

        load.assert_async().await;
    }

    #[rstest]
    #[case::all(SnapshotLoadingMode::All, "all")]
    #[case::refs(SnapshotLoadingMode::Refs, "refs")]
    #[tokio::test]
    async fn test_load_table_with_snapshots_sends_snapshots_query(
        #[case] snapshots: SnapshotLoadingMode,
        #[case] expected: &str,
    ) {
        let mut server = Server::new_async().await;
        let _config = create_config_mock(&mut server).await;
        let load =
            load_table_snapshots_mock(&mut server, Some(expected), Matcher::Missing, 200, "\"v1\"")
                .await;
        let catalog = RestCatalog::new(
            SessionContext::empty(),
            RestCatalogTestFixture::builder().uri(server.url()).build(),
            None,
            Some(Arc::new(LocalFsStorageFactory)),
            Runtime::current(),
            None,
        )
        .await
        .unwrap();

        catalog
            .load_table_with_snapshots(&test_table_ident(), snapshots)
            .await
            .unwrap();

        load.assert_async().await;
    }

    #[tokio::test]
    async fn test_refs_load_bypasses_table_cache() {
        let mut server = Server::new_async().await;
        let _config = create_config_mock(&mut server).await;
        let full_miss =
            load_table_snapshots_mock(&mut server, None, Matcher::Missing, 200, "\"v1\"").await;
        let refs =
            load_table_snapshots_mock(&mut server, Some("refs"), Matcher::Missing, 200, "\"r1\"")
                .await
                .expect(2);
        let full_hit =
            load_table_snapshots_mock(&mut server, None, "\"v1\"".into(), 304, "\"v1\"").await;
        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;
        let context = SessionContext::empty();
        let ident = test_table_ident();

        catalog.load_table(&context, &ident).await.unwrap();
        for _ in 0..2 {
            catalog
                .load_table_with_snapshots(&context, &ident, SnapshotLoadingMode::Refs)
                .await
                .unwrap();
        }
        let table = catalog.load_table(&context, &ident).await.unwrap();

        assert_eq!(
            table.metadata_location(),
            Some("s3://warehouse/v1.metadata.json")
        );
        full_miss.assert_async().await;
        refs.assert_async().await;
        full_hit.assert_async().await;
    }

    /// A `loadTable` body with `main` at snapshot 3 and an expired tag at
    /// snapshot 1, holding only `snapshot_ids` of the chain 1 <- 2 <- 3.
    fn expired_tag_load_table_body(snapshot_ids: &[i64]) -> serde_json::Value {
        let mut body = load_table_body("v1");
        let metadata = &mut body["metadata"];
        metadata["snapshots"] = snapshot_ids
            .iter()
            .map(|id| {
                let mut snapshot = json!({
                    "snapshot-id": id,
                    "timestamp-ms": 1000 * id,
                    "summary": {"operation": "append"},
                    "manifest-list": format!("s3://warehouse/database/table/metadata/snap-{id}.avro"),
                    "schema-id": 0,
                });
                if *id > 1 {
                    snapshot["parent-snapshot-id"] = json!(id - 1);
                }
                snapshot
            })
            .collect();
        metadata["current-snapshot-id"] = json!(3);
        metadata["refs"] = json!({
            "main": {"snapshot-id": 3, "type": "branch"},
            "old-tag": {"snapshot-id": 1, "type": "tag", "max-ref-age-ms": 1},
        });
        metadata["snapshot-log"] = json!([
            {"snapshot-id": 1, "timestamp-ms": 1000},
            {"snapshot-id": 2, "timestamp-ms": 2000},
            {"snapshot-id": 3, "timestamp-ms": 3000},
        ]);
        body
    }

    /// Expiring from a refs-only table must see the full history: without
    /// snapshot 2, snapshot 1 would not count as an ancestor of `main` and
    /// would be removed despite `retain_last(3)`.
    #[tokio::test]
    async fn test_expire_snapshots_on_refs_loaded_table_keeps_unreferenced_ancestors() {
        let mut server = Server::new_async().await;
        let _config = create_config_mock(&mut server).await;
        let path = "/v1/namespaces/ns1/tables/test1";
        let refs = server
            .mock("GET", path)
            .match_query(Matcher::UrlEncoded("snapshots".into(), "refs".into()))
            .with_status(200)
            .with_body(expired_tag_load_table_body(&[1, 3]).to_string())
            .create_async()
            .await;
        let all = server
            .mock("GET", path)
            .match_query(Matcher::Missing)
            .with_status(200)
            .with_body(expired_tag_load_table_body(&[1, 2, 3]).to_string())
            .create_async()
            .await;
        let commit_body = Arc::new(Mutex::new(None));
        let captured = commit_body.clone();
        let commit = server
            .mock("POST", path)
            .with_status(200)
            .with_body_from_request(move |request| {
                let body: serde_json::Value =
                    serde_json::from_slice(request.body().unwrap()).unwrap();
                *captured.lock().unwrap() = Some(body);
                expired_tag_load_table_body(&[1, 2, 3])
                    .to_string()
                    .into_bytes()
            })
            .create_async()
            .await;
        let catalog = RestCatalog::new(
            SessionContext::empty(),
            RestCatalogTestFixture::builder().uri(server.url()).build(),
            None,
            Some(Arc::new(LocalFsStorageFactory)),
            Runtime::current(),
            None,
        )
        .await
        .unwrap();

        let table = catalog
            .load_table_with_snapshots(&test_table_ident(), SnapshotLoadingMode::Refs)
            .await
            .unwrap();
        let tx = Transaction::new(&table);
        tx.expire_snapshots()
            .retain_last(3)
            .expire_older_than_ms(i64::MAX)
            .apply(tx)
            .unwrap()
            .commit(&catalog)
            .await
            .unwrap();

        let commit_body = commit_body.lock().unwrap().take().unwrap();
        assert_eq!(
            commit_body["updates"],
            json!([{"action": "remove-snapshot-ref", "ref-name": "old-tag"}])
        );
        refs.assert_async().await;
        all.assert_async().await;
        commit.assert_async().await;
    }

    #[tokio::test]
    async fn test_table_cache_disabled_with_zero_max_entries() {
        let mut server = Server::new_async().await;
        let _config = create_config_mock(&mut server).await;
        let load = load_table_mock(&mut server, Matcher::Missing, 200, Some("\"v1\""))
            .await
            .expect(2);
        let catalog = session_catalog(
            RestCatalogTestFixture::builder()
                .uri(server.url())
                .props(HashMap::from([(
                    REST_CATALOG_PROP_TABLE_CACHE_MAX_ENTRIES.to_string(),
                    "0".to_string(),
                )]))
                .build(),
        )
        .await;
        let context = SessionContext::empty();

        catalog
            .load_table(&context, &test_table_ident())
            .await
            .unwrap();
        catalog
            .load_table(&context, &test_table_ident())
            .await
            .unwrap();

        load.assert_async().await;
    }

    #[tokio::test]
    async fn test_table_changes_invalidate_cached_table() {
        let mut server = Server::new_async().await;
        let _config = create_config_mock(&mut server).await;
        let miss = load_table_mock(&mut server, Matcher::Missing, 200, Some("\"v1\""))
            .await
            .expect(5);
        let hit = load_table_mock(&mut server, "\"v1\"".into(), 304, None).await;
        let _drop = server
            .mock("DELETE", "/v1/namespaces/ns1/tables/test1")
            .with_status(204)
            .create_async()
            .await;
        let _rename = server
            .mock("POST", "/v1/tables/rename")
            .with_status(204)
            .create_async()
            .await;
        let _register = server
            .mock("POST", "/v1/namespaces/ns1/register")
            .with_status(200)
            .with_body(load_table_body("v1").to_string())
            .create_async()
            .await;
        let _commit = server
            .mock("POST", "/v1/namespaces/ns1/tables/test1")
            .with_status(200)
            .with_body_from_file(format!(
                "{}/testdata/update_table_response.json",
                env!("CARGO_MANIFEST_DIR")
            ))
            .create_async()
            .await;
        let catalog = RestCatalog::new(
            SessionContext::empty(),
            RestCatalogTestFixture::builder().uri(server.url()).build(),
            None,
            Some(Arc::new(LocalFsStorageFactory)),
            Runtime::current(),
            None,
        )
        .await
        .unwrap();
        let ident = test_table_ident();

        // After each change the next load must miss the cache; only the
        // commit's own refresh is answered from it.
        catalog.load_table(&ident).await.unwrap();
        catalog.drop_table(&ident).await.unwrap();
        catalog.load_table(&ident).await.unwrap();
        let dest = TableIdent::from_strs(["ns1", "test2"]).unwrap();
        catalog.rename_table(&ident, &dest).await.unwrap();
        catalog.load_table(&ident).await.unwrap();
        let location = "s3://warehouse/v1.metadata.json".to_string();
        catalog.register_table(&ident, location).await.unwrap();
        let table = catalog.load_table(&ident).await.unwrap();
        let tx = Transaction::new(&table);
        tx.update_table_properties()
            .set("k".to_string(), "v".to_string())
            .apply(tx)
            .unwrap()
            .commit(&catalog)
            .await
            .unwrap();
        catalog.load_table(&ident).await.unwrap();

        miss.assert_async().await;
        hit.assert_async().await;
    }

    #[tokio::test]
    async fn test_load_table_404_invalidates_cached_table() {
        let mut server = Server::new_async().await;
        let _config = create_config_mock(&mut server).await;
        let miss = load_table_mock(&mut server, Matcher::Missing, 200, Some("\"v1\""))
            .await
            .expect(2);
        let _gone = load_table_mock(&mut server, "\"v1\"".into(), 404, None).await;
        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;
        let context = SessionContext::empty();
        let ident = test_table_ident();

        catalog.load_table(&context, &ident).await.unwrap();
        let err = catalog.load_table(&context, &ident).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::TableNotFound);
        catalog.load_table(&context, &ident).await.unwrap();

        miss.assert_async().await;
    }

    #[tokio::test]
    async fn test_load_table_vending_credentials_evicts_cached_table() {
        let mut server = Server::new_async().await;
        let _config = create_config_mock(&mut server).await;
        let miss = load_table_mock(&mut server, Matcher::Missing, 200, Some("\"v1\""))
            .await
            .expect(2);
        let mut body = load_table_body("v2");
        body["storage-credentials"] = json!([{
            "prefix": "s3://warehouse/",
            "config": { "s3.session-token": "token" },
        }]);
        let _vended = server
            .mock("GET", "/v1/namespaces/ns1/tables/test1")
            .match_header("if-none-match", "\"v1\"")
            .with_status(200)
            .with_header("etag", "\"v2\"")
            .with_body(body.to_string())
            .create_async()
            .await;
        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;
        let context = SessionContext::empty();

        for _ in 0..3 {
            catalog
                .load_table(&context, &test_table_ident())
                .await
                .unwrap();
        }

        miss.assert_async().await;
    }

    #[tokio::test]
    async fn test_load_table_with_vended_credentials_is_not_cached() {
        let mut server = Server::new_async().await;
        let _config = create_config_mock(&mut server).await;
        let mut body = load_table_body("v1");
        body["config"] = json!({ "s3.session-token": "token" });
        let load = server
            .mock("GET", "/v1/namespaces/ns1/tables/test1")
            .match_header("if-none-match", Matcher::Missing)
            .with_status(200)
            .with_header("etag", "\"v1\"")
            .with_body(body.to_string())
            .expect(2)
            .create_async()
            .await;
        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;
        let context = SessionContext::empty();

        catalog
            .load_table(&context, &test_table_ident())
            .await
            .unwrap();
        catalog
            .load_table(&context, &test_table_ident())
            .await
            .unwrap();

        load.assert_async().await;
    }

    /// A `loadTable` body vending a storage credential, and that credential.
    fn load_table_body_with_credential() -> (serde_json::Value, StorageCredential) {
        let credential = StorageCredential::new(
            "s3://warehouse/database/table",
            HashMap::from([("s3.access-key-id".to_string(), "vended".to_string())]),
        )
        .unwrap();
        let mut body = load_table_body("v1");
        body["storage-credentials"] =
            json!([{ "prefix": credential.prefix(), "config": credential.config() }]);
        (body, credential)
    }

    #[tokio::test]
    async fn test_load_table_passes_vended_credentials_to_file_io() {
        let mut server = Server::new_async().await;
        let _config = create_config_mock(&mut server).await;
        let (body, credential) = load_table_body_with_credential();
        let load = server
            .mock("GET", "/v1/namespaces/ns1/tables/test1")
            .match_header("x-iceberg-access-delegation", "vended-credentials")
            .with_status(200)
            .with_body(body.to_string())
            .create_async()
            .await;
        let catalog = session_catalog(
            RestCatalogTestFixture::builder()
                .uri(server.url())
                .props(HashMap::from([(
                    "header.X-Iceberg-Access-Delegation".to_string(),
                    "vended-credentials".to_string(),
                )]))
                .build(),
        )
        .await;

        let table = catalog
            .load_table(&SessionContext::empty(), &test_table_ident())
            .await
            .unwrap();

        assert_eq!(table.file_io().config().storage_credentials(), [credential]);
        load.assert_async().await;
    }

    #[tokio::test]
    async fn test_load_table_parse_error_does_not_expose_vended_credentials() {
        let mut server = Server::new_async().await;
        let _config = create_config_mock(&mut server).await;
        let mut body = load_table_body("v1");
        body["metadata"]["format-version"] = json!(4);
        body["config"] = json!({"s3.secret-access-key": "vended-secret-key"});
        body["storage-credentials"] = json!([{
            "prefix": "s3://warehouse/database/table",
            "config": {"s3.session-token": "vended-session-token"}
        }]);
        let load = server
            .mock("GET", "/v1/namespaces/ns1/tables/test1")
            .with_status(200)
            .with_body(body.to_string())
            .create_async()
            .await;
        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;

        let err = catalog
            .load_table(&SessionContext::empty(), &test_table_ident())
            .await
            .unwrap_err();

        assert_eq!(
            (err.kind(), err.message()),
            (
                ErrorKind::Unexpected,
                "Failed to parse response from rest catalog server; the body is omitted because it may contain credentials"
            )
        );
        for text in [err.to_string(), format!("{err:?}")] {
            assert!(!text.contains("vended-secret-key"), "{text}");
            assert!(!text.contains("vended-session-token"), "{text}");
        }
        load.assert_async().await;
    }

    #[test]
    fn test_is_short_lived_credential() {
        for key in [
            "S3.Session-Token",
            "gcs.oauth2.token",
            "adls.sas-token.account",
        ] {
            assert!(is_short_lived_credential(key), "{key}");
        }
        for key in ["s3.sse.key", "s3.access-key-id", "encryption.key-id"] {
            assert!(!is_short_lived_credential(key), "{key}");
        }
    }

    #[tokio::test]
    async fn test_failed_drop_still_invalidates_cached_table() {
        let mut server = Server::new_async().await;
        let _config = create_config_mock(&mut server).await;
        let load = load_table_mock(&mut server, Matcher::Missing, 200, Some("\"v1\""))
            .await
            .expect(2);
        // Cut the connection mid-response so the drop fails inside `query_catalog`.
        let _drop = server
            .mock("DELETE", "/v1/namespaces/ns1/tables/test1")
            .with_chunked_body(|_| Err(std::io::Error::other("connection reset")))
            .create_async()
            .await;
        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;
        let context = SessionContext::empty();
        let ident = test_table_ident();

        catalog.load_table(&context, &ident).await.unwrap();
        catalog.drop_table(&context, &ident).await.unwrap_err();
        catalog.load_table(&context, &ident).await.unwrap();

        load.assert_async().await;
    }

    #[tokio::test]
    async fn test_load_table_404() {
        let mut server = Server::new_async().await;

        let config_mock = create_config_mock(&mut server).await;

        let rename_table_mock = server
            .mock("GET", "/v1/namespaces/ns1/tables/test1")
            .with_status(404)
            .with_body(r#"
{
    "error": {
        "message": "Table does not exist: ns1.test1 in warehouse 8bcb0838-50fc-472d-9ddb-8feb89ef5f1e",
        "type": "NoSuchNamespaceErrorException",
        "code": 404
    }
}
            "#)
            .create_async()
            .await;

        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;

        let table = catalog
            .load_table(
                &SessionContext::empty(),
                &TableIdent::new(NamespaceIdent::new("ns1".to_string()), "test1".to_string()),
            )
            .await;

        assert!(table.is_err());
        assert!(table.err().unwrap().message().contains("does not exist"));

        config_mock.assert_async().await;
        rename_table_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_create_table_keeps_explicit_partition_spec_id() {
        let mut server = Server::new_async().await;

        let config_mock = create_config_mock(&mut server).await;

        let create_table_mock = server
            .mock("POST", "/v1/namespaces/ns1/tables")
            .match_body(Matcher::PartialJson(json!({
                "partition-spec": {"spec-id": 3}
            })))
            .with_status(200)
            .with_body_from_file(format!(
                "{}/testdata/{}",
                env!("CARGO_MANIFEST_DIR"),
                "create_table_response.json"
            ))
            .create_async()
            .await;

        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;

        let table_creation = TableCreation::builder()
            .name("test1".to_string())
            .schema(
                Schema::builder()
                    .with_fields(vec![
                        NestedField::optional(1, "foo", Type::Primitive(PrimitiveType::String))
                            .into(),
                    ])
                    .build()
                    .unwrap(),
            )
            .partition_spec(UnboundPartitionSpec::builder().with_spec_id(3).build())
            .build();

        catalog
            .create_table(
                &SessionContext::empty(),
                &NamespaceIdent::from_strs(["ns1"]).unwrap(),
                table_creation,
            )
            .await
            .unwrap();

        config_mock.assert_async().await;
        create_table_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_create_table() {
        let mut server = Server::new_async().await;

        let config_mock = create_config_mock(&mut server).await;

        let create_table_mock = server
            .mock("POST", "/v1/namespaces/ns1/tables")
            .match_body(Matcher::PartialJson(json!({
                "partition-spec": {"spec-id": 0}
            })))
            .with_status(200)
            .with_body_from_file(format!(
                "{}/testdata/{}",
                env!("CARGO_MANIFEST_DIR"),
                "create_table_response.json"
            ))
            .create_async()
            .await;

        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;

        let table_creation = TableCreation::builder()
            .name("test1".to_string())
            .schema(
                Schema::builder()
                    .with_fields(vec![
                        NestedField::optional(1, "foo", Type::Primitive(PrimitiveType::String))
                            .into(),
                        NestedField::required(2, "bar", Type::Primitive(PrimitiveType::Int)).into(),
                        NestedField::optional(3, "baz", Type::Primitive(PrimitiveType::Boolean))
                            .into(),
                    ])
                    .with_schema_id(1)
                    .with_identifier_field_ids(vec![2])
                    .build()
                    .unwrap(),
            )
            .properties(HashMap::from([("owner".to_string(), "testx".to_string())]))
            .partition_spec(
                UnboundPartitionSpec::builder()
                    .add_partition_field(
                        UnboundPartitionField::builder()
                            .source_ids(vec![1])
                            .name("id")
                            .transform(Transform::Truncate(3))
                            .build()
                            .unwrap(),
                    )
                    .unwrap()
                    .build(),
            )
            .sort_order(
                SortOrder::builder()
                    .with_sort_field(
                        SortField::builder()
                            .source_id(2)
                            .transform(Transform::Identity)
                            .direction(SortDirection::Ascending)
                            .null_order(NullOrder::First)
                            .build(),
                    )
                    .build_unbound()
                    .unwrap(),
            )
            .build();

        let table = catalog
            .create_table(
                &SessionContext::empty(),
                &NamespaceIdent::from_strs(["ns1"]).unwrap(),
                table_creation,
            )
            .await
            .unwrap();

        assert_eq!(
            &TableIdent::from_strs(vec!["ns1", "test1"]).unwrap(),
            table.identifier()
        );
        assert_eq!(
            "s3://warehouse/database/table/metadata.json",
            table.metadata_location().unwrap()
        );
        assert_eq!(FormatVersion::V1, table.metadata().format_version());
        assert_eq!("s3://warehouse/database/table", table.metadata().location());
        assert_eq!(
            uuid!("bf289591-dcc0-4234-ad4f-5c3eed811a29"),
            table.metadata().uuid()
        );
        assert_eq!(
            1657810967051,
            table
                .metadata()
                .last_updated_timestamp()
                .unwrap()
                .timestamp_millis()
        );
        assert_eq!(
            vec![&Arc::new(
                Schema::builder()
                    .with_fields(vec![
                        NestedField::optional(1, "foo", Type::Primitive(PrimitiveType::String))
                            .into(),
                        NestedField::required(2, "bar", Type::Primitive(PrimitiveType::Int)).into(),
                        NestedField::optional(3, "baz", Type::Primitive(PrimitiveType::Boolean))
                            .into(),
                    ])
                    .with_schema_id(0)
                    .with_identifier_field_ids(vec![2])
                    .build()
                    .unwrap()
            )],
            table.metadata().schemas_iter().collect::<Vec<_>>()
        );
        assert_eq!(
            &HashMap::from([
                (
                    "write.delete.parquet.compression-codec".to_string(),
                    "zstd".to_string()
                ),
                (
                    "write.metadata.compression-codec".to_string(),
                    "gzip".to_string()
                ),
                (
                    "write.summary.partition-limit".to_string(),
                    "100".to_string()
                ),
                (
                    "write.parquet.compression-codec".to_string(),
                    "zstd".to_string()
                ),
            ]),
            table.metadata().properties()
        );
        assert!(table.metadata().current_snapshot().is_none());
        assert!(table.metadata().history().is_empty());
        assert_eq!(
            vec![&Arc::new(SortOrder {
                order_id: 0,
                fields: vec![],
            })],
            table.metadata().sort_orders_iter().collect::<Vec<_>>()
        );

        config_mock.assert_async().await;
        create_table_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_create_table_409() {
        let mut server = Server::new_async().await;

        let config_mock = create_config_mock(&mut server).await;

        let create_table_mock = server
            .mock("POST", "/v1/namespaces/ns1/tables")
            .with_status(409)
            .with_body(r#"
{
    "error": {
        "message": "Table already exists: ns1.test1 in warehouse 8bcb0838-50fc-472d-9ddb-8feb89ef5f1e",
        "type": "AlreadyExistsException",
        "code": 409
    }
}
            "#)
            .create_async()
            .await;

        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;

        let table_creation = TableCreation::builder()
            .name("test1".to_string())
            .schema(
                Schema::builder()
                    .with_fields(vec![
                        NestedField::optional(1, "foo", Type::Primitive(PrimitiveType::String))
                            .into(),
                        NestedField::required(2, "bar", Type::Primitive(PrimitiveType::Int)).into(),
                        NestedField::optional(3, "baz", Type::Primitive(PrimitiveType::Boolean))
                            .into(),
                    ])
                    .with_schema_id(1)
                    .with_identifier_field_ids(vec![2])
                    .build()
                    .unwrap(),
            )
            .properties(HashMap::from([("owner".to_string(), "testx".to_string())]))
            .build();

        let table_result = catalog
            .create_table(
                &SessionContext::empty(),
                &NamespaceIdent::from_strs(["ns1"]).unwrap(),
                table_creation,
            )
            .await;

        assert!(table_result.is_err());
        assert!(
            table_result
                .err()
                .unwrap()
                .message()
                .contains("already exists")
        );

        config_mock.assert_async().await;
        create_table_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_update_table() {
        let mut server = Server::new_async().await;

        let config_mock = create_config_mock(&mut server).await;

        let load_table_mock = server
            .mock("GET", "/v1/namespaces/ns1/tables/test1")
            .with_status(200)
            .with_body_from_file(format!(
                "{}/testdata/{}",
                env!("CARGO_MANIFEST_DIR"),
                "load_table_response.json"
            ))
            .create_async()
            .await;

        let update_table_mock = server
            .mock("POST", "/v1/namespaces/ns1/tables/test1")
            .with_status(200)
            .with_body_from_file(format!(
                "{}/testdata/{}",
                env!("CARGO_MANIFEST_DIR"),
                "update_table_response.json"
            ))
            .create_async()
            .await;

        let catalog = RestCatalog::new(
            SessionContext::empty(),
            RestCatalogTestFixture::builder().uri(server.url()).build(),
            None,
            Some(Arc::new(LocalFsStorageFactory)),
            Runtime::current(),
            None,
        )
        .await
        .unwrap();

        let table1 = {
            let file = File::open(format!(
                "{}/testdata/{}",
                env!("CARGO_MANIFEST_DIR"),
                "create_table_response.json"
            ))
            .unwrap();
            let reader = BufReader::new(file);
            let resp = serde_json::from_reader::<_, LoadTableResult>(reader).unwrap();

            Table::builder()
                .metadata(resp.metadata)
                .metadata_location(resp.metadata_location.unwrap())
                .identifier(TableIdent::from_strs(["ns1", "test1"]).unwrap())
                .file_io(FileIO::new_with_fs())
                .runtime(test_runtime())
                .build()
                .unwrap()
        };

        let tx = Transaction::new(&table1);
        let table = tx
            .upgrade_table_version()
            .set_format_version(FormatVersion::V2)
            .apply(tx)
            .unwrap()
            .commit(&catalog)
            .await
            .unwrap();

        assert_eq!(
            &TableIdent::from_strs(vec!["ns1", "test1"]).unwrap(),
            table.identifier()
        );
        assert_eq!(
            "s3://warehouse/database/table/metadata.json",
            table.metadata_location().unwrap()
        );
        assert_eq!(FormatVersion::V2, table.metadata().format_version());
        assert_eq!("s3://warehouse/database/table", table.metadata().location());
        assert_eq!(
            uuid!("bf289591-dcc0-4234-ad4f-5c3eed811a29"),
            table.metadata().uuid()
        );
        assert_eq!(
            1657810967051,
            table
                .metadata()
                .last_updated_timestamp()
                .unwrap()
                .timestamp_millis()
        );
        assert_eq!(
            vec![&Arc::new(
                Schema::builder()
                    .with_fields(vec![
                        NestedField::optional(1, "foo", Type::Primitive(PrimitiveType::String))
                            .into(),
                        NestedField::required(2, "bar", Type::Primitive(PrimitiveType::Int)).into(),
                        NestedField::optional(3, "baz", Type::Primitive(PrimitiveType::Boolean))
                            .into(),
                    ])
                    .with_schema_id(0)
                    .with_identifier_field_ids(vec![2])
                    .build()
                    .unwrap()
            )],
            table.metadata().schemas_iter().collect::<Vec<_>>()
        );
        assert_eq!(
            &HashMap::from([
                (
                    "write.delete.parquet.compression-codec".to_string(),
                    "zstd".to_string()
                ),
                (
                    "write.metadata.compression-codec".to_string(),
                    "gzip".to_string()
                ),
                (
                    "write.summary.partition-limit".to_string(),
                    "100".to_string()
                ),
                (
                    "write.parquet.compression-codec".to_string(),
                    "zstd".to_string()
                ),
            ]),
            table.metadata().properties()
        );
        assert!(table.metadata().current_snapshot().is_none());
        assert!(table.metadata().history().is_empty());
        assert_eq!(
            vec![&Arc::new(SortOrder {
                order_id: 0,
                fields: vec![],
            })],
            table.metadata().sort_orders_iter().collect::<Vec<_>>()
        );

        config_mock.assert_async().await;
        update_table_mock.assert_async().await;
        load_table_mock.assert_async().await
    }

    #[tokio::test]
    async fn test_update_table_404() {
        let mut server = Server::new_async().await;

        let config_mock = create_config_mock(&mut server).await;

        let load_table_mock = server
            .mock("GET", "/v1/namespaces/ns1/tables/test1")
            .with_status(200)
            .with_body_from_file(format!(
                "{}/testdata/{}",
                env!("CARGO_MANIFEST_DIR"),
                "load_table_response.json"
            ))
            .create_async()
            .await;

        let update_table_mock = server
            .mock("POST", "/v1/namespaces/ns1/tables/test1")
            .with_status(404)
            .with_body(
                r#"
{
    "error": {
        "message": "The given table does not exist",
        "type": "NoSuchTableException",
        "code": 404
    }
}
            "#,
            )
            .create_async()
            .await;

        let catalog = RestCatalog::new(
            SessionContext::empty(),
            RestCatalogTestFixture::builder().uri(server.url()).build(),
            None,
            Some(Arc::new(LocalFsStorageFactory)),
            Runtime::current(),
            None,
        )
        .await
        .unwrap();

        let table1 = {
            let file = File::open(format!(
                "{}/testdata/{}",
                env!("CARGO_MANIFEST_DIR"),
                "create_table_response.json"
            ))
            .unwrap();
            let reader = BufReader::new(file);
            let resp = serde_json::from_reader::<_, LoadTableResult>(reader).unwrap();

            Table::builder()
                .metadata(resp.metadata)
                .metadata_location(resp.metadata_location.unwrap())
                .identifier(TableIdent::from_strs(["ns1", "test1"]).unwrap())
                .file_io(FileIO::new_with_fs())
                .runtime(test_runtime())
                .build()
                .unwrap()
        };

        let tx = Transaction::new(&table1);
        let table_result = tx
            .upgrade_table_version()
            .set_format_version(FormatVersion::V2)
            .apply(tx)
            .unwrap()
            .commit(&catalog)
            .await;

        assert!(table_result.is_err());
        assert!(
            table_result
                .err()
                .unwrap()
                .message()
                .contains("does not exist")
        );

        config_mock.assert_async().await;
        update_table_mock.assert_async().await;
        load_table_mock.assert_async().await;
    }

    #[rstest]
    #[case(500)]
    #[case(502)]
    #[case(503)]
    #[case(504)]
    #[tokio::test]
    async fn test_update_table_server_error_is_commit_state_unknown(#[case] status: usize) {
        let mut server = Server::new_async().await;
        let config_mock = create_config_mock(&mut server).await;
        let _load_table_mock = server
            .mock("GET", "/v1/namespaces/ns1/tables/test1")
            .with_status(200)
            .with_body_from_file(format!(
                "{}/testdata/{}",
                env!("CARGO_MANIFEST_DIR"),
                "load_table_response.json"
            ))
            .create_async()
            .await;
        let update_table_mock = server
            .mock("POST", "/v1/namespaces/ns1/tables/test1")
            .with_status(status)
            .with_body("server body")
            .create_async()
            .await;
        let catalog = RestCatalog::new(
            SessionContext::empty(),
            RestCatalogTestFixture::builder().uri(server.url()).build(),
            None,
            Some(Arc::new(LocalFsStorageFactory)),
            Runtime::current(),
            None,
        )
        .await
        .unwrap();
        let table = catalog
            .load_table(&TableIdent::from_strs(["ns1", "test1"]).unwrap())
            .await
            .unwrap();
        let tx = Transaction::new(&table);

        let error = tx
            .update_table_properties()
            .set("key".to_string(), "value".to_string())
            .apply(tx)
            .unwrap()
            .commit(&catalog)
            .await
            .unwrap_err();

        assert_eq!(
            (
                error.kind(),
                error.retryable(),
                format!("{error:?}").contains("server body")
            ),
            (
                ErrorKind::Commit(CommitErrorKind::StateUnknown),
                false,
                true
            )
        );
        config_mock.assert_async().await;
        update_table_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_register_table() {
        let mut server = Server::new_async().await;

        let config_mock = create_config_mock(&mut server).await;

        let register_table_mock = server
            .mock("POST", "/v1/namespaces/ns1/register")
            .with_status(200)
            .with_body_from_file(format!(
                "{}/testdata/{}",
                env!("CARGO_MANIFEST_DIR"),
                "load_table_response.json"
            ))
            .create_async()
            .await;

        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;
        let table_ident =
            TableIdent::new(NamespaceIdent::new("ns1".to_string()), "test1".to_string());
        let metadata_location = String::from(
            "s3://warehouse/database/table/metadata/00001-5f2f8166-244c-4eae-ac36-384ecdec81fc.gz.metadata.json",
        );

        let table = catalog
            .register_table(&SessionContext::empty(), &table_ident, metadata_location)
            .await
            .unwrap();

        assert_eq!(
            &TableIdent::from_strs(vec!["ns1", "test1"]).unwrap(),
            table.identifier()
        );
        assert_eq!(
            "s3://warehouse/database/table/metadata/00001-5f2f8166-244c-4eae-ac36-384ecdec81fc.gz.metadata.json",
            table.metadata_location().unwrap()
        );

        assert_eq!(table.labels(), None);

        config_mock.assert_async().await;
        register_table_mock.assert_async().await;
    }

    fn testdata_with_labels(file_name: &str) -> String {
        let file = File::open(format!(
            "{}/testdata/{file_name}",
            env!("CARGO_MANIFEST_DIR")
        ))
        .unwrap();
        let mut body: serde_json::Value = serde_json::from_reader(BufReader::new(file)).unwrap();
        body["labels"] = json!({
            "object-labels": {"owner": "finance"},
            "fields": [{"field-id": 1, "labels": {"classification": "pii"}}]
        });
        body.to_string()
    }

    fn expected_labels() -> Labels {
        Labels {
            object_labels: HashMap::from([("owner".to_string(), "finance".to_string())]),
            fields: vec![FieldLabels {
                field_id: 1,
                labels: HashMap::from([("classification".to_string(), "pii".to_string())]),
            }],
        }
    }

    #[tokio::test]
    async fn test_load_table_with_labels() {
        let mut server = Server::new_async().await;
        let _config = create_config_mock(&mut server).await;
        let load = server
            .mock("GET", "/v1/namespaces/ns1/tables/test1")
            .with_status(200)
            .with_body(testdata_with_labels("load_table_response.json"))
            .create_async()
            .await;
        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;

        let table = catalog
            .load_table(&SessionContext::empty(), &test_table_ident())
            .await
            .unwrap();

        assert_eq!(table.labels(), Some(&expected_labels()));
        load.assert_async().await;
    }

    #[tokio::test]
    async fn test_create_table_with_labels() {
        let mut server = Server::new_async().await;
        let _config = create_config_mock(&mut server).await;
        let create = server
            .mock("POST", "/v1/namespaces/ns1/tables")
            .with_status(200)
            .with_body(testdata_with_labels("create_table_response.json"))
            .create_async()
            .await;
        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;
        let creation = TableCreation::builder()
            .name("test1".to_string())
            .schema(Schema::builder().build().unwrap())
            .build();

        let table = catalog
            .create_table(
                &SessionContext::empty(),
                &NamespaceIdent::from_strs(["ns1"]).unwrap(),
                creation,
            )
            .await
            .unwrap();

        assert_eq!(table.labels(), Some(&expected_labels()));
        create.assert_async().await;
    }

    #[tokio::test]
    async fn test_register_table_with_labels() {
        let mut server = Server::new_async().await;
        let _config = create_config_mock(&mut server).await;
        let register = server
            .mock("POST", "/v1/namespaces/ns1/register")
            .with_status(200)
            .with_body(testdata_with_labels("load_table_response.json"))
            .create_async()
            .await;
        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;

        let table = catalog
            .register_table(
                &SessionContext::empty(),
                &test_table_ident(),
                "s3://warehouse/database/table/metadata/00001-5f2f8166-244c-4eae-ac36-384ecdec81fc.gz.metadata.json".to_string(),
            )
            .await
            .unwrap();

        assert_eq!(table.labels(), Some(&expected_labels()));
        register.assert_async().await;
    }

    #[tokio::test]
    async fn test_register_table_passes_vended_config_and_credentials_to_file_io() {
        let mut server = Server::new_async().await;
        let _config = create_config_mock(&mut server).await;
        let (body, credential) = load_table_body_with_credential();
        let register = server
            .mock("POST", "/v1/namespaces/ns1/register")
            .with_status(200)
            .with_body(body.to_string())
            .create_async()
            .await;
        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;

        let table = catalog
            .register_table(
                &SessionContext::empty(),
                &test_table_ident(),
                "s3://warehouse/v1.metadata.json".to_string(),
            )
            .await
            .unwrap();

        let config = table.file_io().config();
        assert_eq!(config.get("region").map(String::as_str), Some("us-west-2"));
        assert_eq!(config.storage_credentials(), [credential]);
        register.assert_async().await;
    }

    #[tokio::test]
    async fn test_update_table_keeps_labels() {
        let mut server = Server::new_async().await;
        let _config = create_config_mock(&mut server).await;
        let load = server
            .mock("GET", "/v1/namespaces/ns1/tables/test1")
            .expect(2)
            .with_status(200)
            .with_body(testdata_with_labels("load_table_response.json"))
            .create_async()
            .await;
        let update = server
            .mock("POST", "/v1/namespaces/ns1/tables/test1")
            .with_status(200)
            .with_body_from_file(format!(
                "{}/testdata/{}",
                env!("CARGO_MANIFEST_DIR"),
                "update_table_response.json"
            ))
            .create_async()
            .await;
        let catalog = RestCatalog::new(
            SessionContext::empty(),
            RestCatalogTestFixture::builder().uri(server.url()).build(),
            None,
            Some(Arc::new(LocalFsStorageFactory)),
            Runtime::current(),
            None,
        )
        .await
        .unwrap();
        let table = catalog.load_table(&test_table_ident()).await.unwrap();

        let tx = Transaction::new(&table);
        let table = tx
            .update_table_properties()
            .set("test.key".to_string(), "test.value".to_string())
            .apply(tx)
            .unwrap()
            .commit(&catalog)
            .await
            .unwrap();

        assert_eq!(table.labels(), Some(&expected_labels()));

        load.assert_async().await;
        update.assert_async().await;
    }

    #[tokio::test]
    async fn test_register_table_404() {
        let mut server = Server::new_async().await;

        let config_mock = create_config_mock(&mut server).await;

        let register_table_mock = server
            .mock("POST", "/v1/namespaces/ns1/register")
            .with_status(404)
            .with_body(
                r#"
{
    "error": {
        "message": "The namespace specified does not exist",
        "type": "NoSuchNamespaceErrorException",
        "code": 404
    }
}
            "#,
            )
            .create_async()
            .await;

        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;

        let table_ident =
            TableIdent::new(NamespaceIdent::new("ns1".to_string()), "test1".to_string());
        let metadata_location = String::from(
            "s3://warehouse/database/table/metadata/00001-5f2f8166-244c-4eae-ac36-384ecdec81fc.gz.metadata.json",
        );
        let table = catalog
            .register_table(&SessionContext::empty(), &table_ident, metadata_location)
            .await;

        assert!(table.is_err());
        assert!(table.err().unwrap().message().contains("does not exist"));

        config_mock.assert_async().await;
        register_table_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_unregister_table() {
        let mut server = Server::new_async().await;
        let config_mock = create_unregister_config_mock(&mut server).await;
        let loaded: LoadTableResult =
            serde_json::from_str(include_str!("../testdata/load_table_response.json")).unwrap();
        let response = UnregisterTableResult {
            metadata_location: loaded.metadata_location.unwrap(),
            metadata: loaded.metadata,
        };
        let unregister_mock = server
            .mock("POST", "/v1/namespaces/ns1/tables/test1/unregister")
            .with_status(200)
            .with_body(serde_json::to_string(&response).unwrap())
            .create_async()
            .await;

        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;
        let ident = TableIdent::from_strs(["ns1", "test1"]).unwrap();
        let table = catalog
            .unregister_table(&SessionContext::empty(), &ident)
            .await
            .unwrap();
        assert_eq!(table.identifier(), &ident);
        assert_eq!(
            table.metadata_location(),
            Some(response.metadata_location.as_str())
        );
        assert_eq!(table.metadata(), &response.metadata);
        assert!(table.readonly());

        config_mock.assert_async().await;
        unregister_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_unregister_table_404() {
        let mut server = Server::new_async().await;
        let config_mock = create_unregister_config_mock(&mut server).await;
        let unregister_mock = server
            .mock("POST", "/v1/namespaces/ns1/tables/missing/unregister")
            .with_status(404)
            .create_async()
            .await;

        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;
        let ident = TableIdent::from_strs(["ns1", "missing"]).unwrap();
        let err = catalog
            .unregister_table(&SessionContext::empty(), &ident)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::TableNotFound);

        config_mock.assert_async().await;
        unregister_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_unregister_table_requires_metadata_location() {
        let mut server = Server::new_async().await;
        let config_mock = create_unregister_config_mock(&mut server).await;
        let loaded: LoadTableResult =
            serde_json::from_str(include_str!("../testdata/load_table_response.json")).unwrap();
        let unregister_mock = server
            .mock("POST", "/v1/namespaces/ns1/tables/test1/unregister")
            .with_status(200)
            .with_body(
                serde_json::to_string(&serde_json::json!({ "metadata": loaded.metadata })).unwrap(),
            )
            .create_async()
            .await;

        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;
        let ident = TableIdent::from_strs(["ns1", "test1"]).unwrap();
        let err = catalog
            .unregister_table(&SessionContext::empty(), &ident)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::DataInvalid);

        config_mock.assert_async().await;
        unregister_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_unregister_table_unsupported_without_advertised_endpoint() {
        let mut server = Server::new_async().await;
        let config_mock = create_config_mock(&mut server).await;
        let catalog =
            session_catalog(RestCatalogTestFixture::builder().uri(server.url()).build()).await;
        let ident = TableIdent::from_strs(["ns1", "test1"]).unwrap();

        let err = catalog
            .unregister_table(&SessionContext::empty(), &ident)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::FeatureUnsupported);
        config_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_create_rest_catalog() {
        let mut server = Server::new_async().await;
        let config_mock = server
            .mock("GET", "/v1/config")
            .match_query(Matcher::Any)
            .match_header("x-injected", "shared-client")
            .with_status(200)
            .with_body(r#"{"defaults": {}, "overrides": {}}"#)
            .create_async()
            .await;
        let client = Client::builder()
            .default_headers(HeaderMap::from_iter([(
                HeaderName::from_static("x-injected"),
                HeaderValue::from_static("shared-client"),
            )]))
            .build()
            .unwrap();
        let builder = RestCatalogBuilder::default().with_client(client);

        let catalog = builder
            .load(
                "test",
                HashMap::from([
                    (REST_CATALOG_PROP_URI.to_string(), server.url()),
                    (
                        REST_CATALOG_PROP_WAREHOUSE.to_string(),
                        "s3://warehouse".to_string(),
                    ),
                    ("a".to_string(), "b".to_string()),
                ]),
            )
            .await;

        assert!(catalog.is_ok());

        let catalog = catalog.unwrap();
        let expected_props = HashMap::from([
            (REST_CATALOG_PROP_URI.to_string(), server.url()),
            (
                REST_CATALOG_PROP_WAREHOUSE.to_string(),
                "s3://warehouse".to_string(),
            ),
            ("a".to_string(), "b".to_string()),
        ]);
        assert_eq!(catalog.inner.name, "test");
        assert_eq!(catalog.client().props, expected_props);
        config_mock.assert_async().await;
    }

    #[rstest]
    #[case(
        503,
        "service unavailable",
        "Received response with unexpected status code"
    )]
    #[case(
        200,
        "invalid json",
        "Failed to parse response from rest catalog server; the body is omitted because it may contain credentials"
    )]
    #[tokio::test]
    async fn test_load_reports_handshake_failure(
        #[case] status: usize,
        #[case] body: &str,
        #[case] message: &str,
    ) {
        let mut server = Server::new_async().await;
        let config_mock = server
            .mock("GET", "/v1/config")
            .with_status(status)
            .with_body(body)
            .create_async()
            .await;
        let error = RestCatalogBuilder::default()
            .load(
                "test",
                HashMap::from([(REST_CATALOG_PROP_URI.to_string(), server.url())]),
            )
            .await
            .unwrap_err();
        assert_eq!(
            (error.kind(), error.message()),
            (ErrorKind::Unexpected, message)
        );
        config_mock.assert_async().await;
    }

    #[rstest]
    #[case(true)]
    #[case(false)]
    #[tokio::test]
    async fn test_load_reports_auth_session_failure(#[case] fail_init: bool) {
        #[derive(Debug)]
        struct FailingManager(bool);
        #[async_trait]
        impl AuthManager for FailingManager {
            async fn init_session(
                &self,
                _client: &HttpClient,
                _props: &HashMap<String, String>,
            ) -> Result<Box<dyn AuthSession>> {
                if self.0 {
                    return Err(Error::new(ErrorKind::Unexpected, "init session failed"));
                }
                Ok(Box::new(PlainContextSession))
            }
            async fn catalog_session(
                &self,
                _client: &HttpClient,
                _props: &HashMap<String, String>,
            ) -> Result<Arc<dyn AuthSession>> {
                Err(Error::new(ErrorKind::Unexpected, "catalog session failed"))
            }
        }
        let mut server = Server::new_async().await;
        let config_mock = server
            .mock("GET", "/v1/config")
            .with_status(200)
            .with_body(r#"{"defaults": {}, "overrides": {}}"#)
            .expect(usize::from(!fail_init))
            .create_async()
            .await;
        let error = RestSessionCatalogBuilder::default()
            .with_auth_manager(FailingManager(fail_init))
            .load(
                "test",
                HashMap::from([(REST_CATALOG_PROP_URI.to_string(), server.url())]),
            )
            .await
            .unwrap_err();
        let message = if fail_init {
            "init session failed"
        } else {
            "catalog session failed"
        };
        assert_eq!(
            (error.kind(), error.message()),
            (ErrorKind::Unexpected, message)
        );
        config_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_create_rest_catalog_no_uri() {
        let builder = RestCatalogBuilder::default();

        let catalog = builder
            .load(
                "test",
                HashMap::from([(
                    REST_CATALOG_PROP_WAREHOUSE.to_string(),
                    "s3://warehouse".to_string(),
                )]),
            )
            .await;

        assert!(catalog.is_err());
        if let Err(err) = catalog {
            assert_eq!(err.kind(), ErrorKind::DataInvalid);
            assert_eq!(err.message(), "Catalog uri is required");
        }
    }

    #[tokio::test]
    async fn test_create_rest_catalog_empty_name() {
        let error = RestCatalogBuilder::default()
            .load(
                "",
                HashMap::from([(
                    REST_CATALOG_PROP_URI.to_string(),
                    "http://localhost:8080".to_string(),
                )]),
            )
            .await
            .unwrap_err();

        assert_eq!(error.kind(), ErrorKind::DataInvalid);
        assert_eq!(error.message(), "Catalog name is required");
    }

    #[tokio::test]
    async fn test_create_session_catalog() {
        let mut server = Server::new_async().await;
        let config_mock = server
            .mock("GET", "/v1/config")
            .with_status(200)
            .with_body(r#"{"defaults": {}, "overrides": {}}"#)
            .create_async()
            .await;
        let builder = RestSessionCatalogBuilder::default();

        let result = builder
            .load(
                "test",
                HashMap::from([
                    (REST_CATALOG_PROP_URI.to_string(), server.url()),
                    ("a".to_string(), "b".to_string()),
                ]),
            )
            .await;

        assert!(result.is_ok());

        let catalog = result.unwrap();

        let expected_props = HashMap::from([
            (REST_CATALOG_PROP_URI.to_string(), server.url()),
            ("a".to_string(), "b".to_string()),
        ]);
        assert_eq!(catalog.name, "test");
        assert_eq!(catalog.client().props, expected_props);
        config_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_create_rest_catalog_with_session() {
        let mut server = Server::new_async().await;
        let config_mock = server
            .mock("GET", "/v1/config")
            .with_status(200)
            .with_body(r#"{"defaults": {}, "overrides": {}}"#)
            .create_async()
            .await;
        let context = SessionContext::builder()
            .session_id("test-id".to_string())
            .build();

        let result = RestCatalogBuilder::default()
            .with_session_context(context)
            .load(
                "test",
                HashMap::from([(REST_CATALOG_PROP_URI.to_string(), server.url())]),
            )
            .await;

        assert!(result.is_ok());

        // The context passed to `with_session_context` is the one the catalog is bound to.
        let catalog = result.unwrap();
        assert_eq!(catalog.session_context.session_id(), "test-id");
        config_mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_create_rest_catalog_default_session() {
        let mut server = Server::new_async().await;
        let config_mock = server
            .mock("GET", "/v1/config")
            .with_status(200)
            .with_body(r#"{"defaults": {}, "overrides": {}}"#)
            .create_async()
            .await;
        let result = RestCatalogBuilder::default()
            .load(
                "test",
                HashMap::from([(REST_CATALOG_PROP_URI.to_string(), server.url())]),
            )
            .await;

        assert!(result.is_ok());

        // Without `with_session_context`, the catalog falls back to `SessionContext::empty()`,
        // which assigns a fresh v4 UUID.
        let catalog = result.unwrap();
        assert!(uuid::Uuid::parse_str(catalog.session_context.session_id()).is_ok());
        config_mock.assert_async().await;
    }

    /// Smoke test: a [`Catalog`] trait method delegates through the façade to `RestSessionCatalog`.
    #[tokio::test]
    async fn test_rest_catalog_delegates() {
        let mut server = Server::new_async().await;
        let config_mock = create_config_mock(&mut server).await;
        let list_ns_mock = server
            .mock("GET", "/v1/namespaces")
            .with_body(
                r#"{
                "namespaces": [["ns1"]]
            }"#,
            )
            .create_async()
            .await;

        let catalog = RestCatalog::new(
            SessionContext::empty(),
            RestCatalogTestFixture::builder().uri(server.url()).build(),
            None,
            Some(Arc::new(LocalFsStorageFactory)),
            Runtime::current(),
            None,
        )
        .await
        .unwrap();

        let namespaces = catalog.list_namespaces(None).await.unwrap();

        assert_eq!(namespaces, vec![
            NamespaceIdent::from_vec(vec!["ns1".to_string()]).unwrap()
        ]);

        config_mock.assert_async().await;
        list_ns_mock.assert_async().await;
    }
}
