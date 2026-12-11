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
use std::str::FromStr;
use std::sync::Arc;

use async_trait::async_trait;
use http::StatusCode;
use iceberg::sensitive::SensitiveString;
use iceberg::{Error, ErrorKind, Result};
use iceberg_property_macro::Properties;
use reqwest::header::HeaderMap;
use tokio::sync::Mutex;

use super::{AuthManager, AuthSession, HttpRequest, UnauthorizedAction};
use crate::client::{HttpClient, response_parse_error};
use crate::properties::{
    REST_CATALOG_PROP_AUDIENCE, REST_CATALOG_PROP_CREDENTIAL, REST_CATALOG_PROP_OAUTH2_SERVER_URI,
    REST_CATALOG_PROP_RESOURCE, REST_CATALOG_PROP_SCOPE, REST_CATALOG_PROP_TOKEN,
    REST_CATALOG_PROP_URI, RestHeaders,
};
use crate::response::HttpResponse;
use crate::types::{ErrorResponse, TokenResponse};

// PartialEq supports whole-configuration assertions in parsing tests.
#[derive(Debug, Properties, PartialEq)]
struct OAuth2Properties {
    #[property(key = REST_CATALOG_PROP_URI, default = "", getter)]
    uri: String,
    /// Configured bearer token.
    #[property(key = REST_CATALOG_PROP_TOKEN, default = None, getter)]
    token: Option<SensitiveString>,
    /// Configured OAuth2 client ID and secret.
    #[property(key = REST_CATALOG_PROP_CREDENTIAL, default = None, getter)]
    credential: Option<OAuth2Credential>,
    /// Explicit OAuth2 token endpoint.
    #[property(key = REST_CATALOG_PROP_OAUTH2_SERVER_URI, default = None, getter)]
    oauth2_server_uri: Option<String>,
    /// Explicit OAuth2 scope.
    #[property(key = REST_CATALOG_PROP_SCOPE, default = None, getter)]
    scope: Option<String>,
    /// OAuth2 audience.
    #[property(key = REST_CATALOG_PROP_AUDIENCE, default = None, getter)]
    audience: Option<String>,
    /// OAuth2 resource.
    #[property(key = REST_CATALOG_PROP_RESOURCE, default = None, getter)]
    resource: Option<String>,
}

impl OAuth2Properties {
    fn default_token_endpoint(&self) -> String {
        format!("{}/v1/oauth/tokens", self.uri())
    }

    fn extra_oauth_params(&self) -> HashMap<String, String> {
        let mut params = self.explicit_oauth_params();
        params
            .entry(REST_CATALOG_PROP_SCOPE.to_string())
            .or_insert_with(|| "catalog".to_string());
        params
    }

    fn explicit_oauth_params(&self) -> HashMap<String, String> {
        [
            (REST_CATALOG_PROP_SCOPE, self.scope()),
            (REST_CATALOG_PROP_AUDIENCE, self.audience()),
            (REST_CATALOG_PROP_RESOURCE, self.resource()),
        ]
        .into_iter()
        .filter_map(|(key, value)| value.as_ref().map(|value| (key.to_string(), value.clone())))
        .collect()
    }
}

/// OAuth2 client credentials.
// PartialEq supports comparing credentials in property parsing tests.
#[derive(Clone, Debug, PartialEq)]
struct OAuth2Credential {
    client_id: Option<String>,
    client_secret: SensitiveString,
}

impl OAuth2Credential {
    /// Creates a credential from a client ID and secret.
    fn new(client_id: Option<String>, client_secret: SensitiveString) -> Self {
        Self {
            client_id,
            client_secret,
        }
    }

    /// Returns the optional client ID.
    fn client_id(&self) -> Option<&str> {
        self.client_id.as_deref()
    }

    /// Returns the client secret.
    fn client_secret(&self) -> &SensitiveString {
        &self.client_secret
    }
}

impl FromStr for OAuth2Credential {
    type Err = std::convert::Infallible;

    fn from_str(value: &str) -> std::result::Result<Self, Self::Err> {
        Ok(match value.split_once(':') {
            Some((id, secret)) => Self::new(Some(id.to_string()), secret.to_string().into()),
            None => Self::new(None, value.to_string().into()),
        })
    }
}

/// The manager's own OAuth2 options, which properties are merged onto.
struct OAuth2Params {
    extra_headers: HeaderMap,
    token_endpoint: String,
    credential: Option<OAuth2Credential>,
    extra_oauth_params: HashMap<String, String>,
}

/// [`AuthManager`] implementing the OAuth2 client-credentials flow used by
/// Iceberg REST catalogs.
///
/// A configured `token` is used directly; otherwise `credential` is exchanged
/// for a token at the token endpoint and cached. The cached token is shared
/// across sessions so it survives the config handshake.
pub struct OAuth2Manager {
    token: Arc<Mutex<Option<SensitiveString>>>,
    init_params: OAuth2Params,
    /// True when the token endpoint was derived from the catalog URI (not
    /// explicitly configured): it is then recomputed from the merged URI in
    /// [`Self::catalog_session`], since `/v1/config` may override the URI.
    endpoint_is_default: bool,
}

impl OAuth2Manager {
    /// Creates a manager exchanging credentials at `token_endpoint`, with no
    /// token or credential configured. Combine with the `with_*` methods:
    ///
    /// ```rust,ignore
    /// let manager = OAuth2Manager::new("https://auth.example.com/v1/oauth/tokens")
    ///     .with_credential(Some("client-id".into()), "client-secret".into());
    /// ```
    pub fn new(token_endpoint: impl Into<String>) -> Self {
        Self {
            token: Arc::new(Mutex::new(None)),
            init_params: OAuth2Params {
                extra_headers: HeaderMap::new(),
                token_endpoint: token_endpoint.into(),
                credential: None,
                // Same default as the configuration path: the catalog scope.
                extra_oauth_params: HashMap::from([("scope".to_string(), "catalog".to_string())]),
            },
            endpoint_is_default: false,
        }
    }

    /// Sets a bearer token used directly (takes precedence over `credential`).
    pub fn with_token(mut self, token: impl Into<String>) -> Self {
        self.token = Arc::new(Mutex::new(Some(SensitiveString::from(token.into()))));
        self
    }

    /// Sets the client credential exchanged for a token at the token endpoint.
    pub fn with_credential(mut self, client_id: Option<String>, client_secret: String) -> Self {
        self.init_params.credential = Some(OAuth2Credential::new(client_id, client_secret.into()));
        self
    }

    /// Sets extra headers sent with token requests.
    pub fn with_extra_headers(mut self, headers: HeaderMap) -> Self {
        self.init_params.extra_headers = headers;
        self
    }

    /// Adds extra OAuth2 form parameters (e.g. `scope`, `audience`), merged
    /// onto the defaults: provide a `scope` entry to replace the default
    /// `catalog` scope.
    pub fn with_extra_oauth_params(mut self, params: HashMap<String, String>) -> Self {
        self.init_params.extra_oauth_params.extend(params);
        self
    }

    pub(crate) fn is_configured(props: &HashMap<String, String>) -> bool {
        [
            REST_CATALOG_PROP_TOKEN,
            REST_CATALOG_PROP_CREDENTIAL,
            REST_CATALOG_PROP_OAUTH2_SERVER_URI,
        ]
        .iter()
        .any(|key| props.contains_key(*key))
    }

    pub(crate) fn from_properties(props: &HashMap<String, String>) -> Result<Self> {
        let cfg = OAuth2Properties::from_properties(props)?;
        Ok(Self {
            token: Arc::new(Mutex::new(cfg.token().clone())),
            init_params: OAuth2Params {
                extra_headers: RestHeaders::from_properties(props)?.0,
                token_endpoint: cfg
                    .oauth2_server_uri()
                    .clone()
                    .unwrap_or_else(|| cfg.default_token_endpoint()),
                credential: cfg.credential().clone(),
                extra_oauth_params: cfg.extra_oauth_params(),
            },
            endpoint_is_default: cfg.oauth2_server_uri().is_none(),
        })
    }
}

impl Debug for OAuth2Manager {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OAuth2Manager")
            .field("token_endpoint", &self.init_params.token_endpoint)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl AuthManager for OAuth2Manager {
    async fn init_session(
        &self,
        client: &HttpClient,
        props: &HashMap<String, String>,
    ) -> Result<Box<dyn AuthSession>> {
        Ok(Box::new(self.session_from(client, props).await?))
    }

    async fn catalog_session(
        &self,
        client: &HttpClient,
        props: &HashMap<String, String>,
    ) -> Result<Arc<dyn AuthSession>> {
        Ok(Arc::new(self.session_from(client, props).await?))
    }
}

impl OAuth2Manager {
    /// Builds a session from the manager's options with `props` merged onto
    /// them, so an injected manager keeps whatever a property doesn't
    /// override. The manager's token cell is shared with every session it
    /// builds, so a token cached during the handshake survives it.
    async fn session_from(
        &self,
        client: &HttpClient,
        props: &HashMap<String, String>,
    ) -> Result<OAuth2Session> {
        let properties = OAuth2Properties::from_properties(props)?;
        // The properties may carry a new token (or restate the user's).
        if let Some(token) = properties.token() {
            *self.token.lock().await = Some(token.clone());
        }

        let mut extra_headers = self.init_params.extra_headers.clone();
        extra_headers.extend(RestHeaders::explicit_from_properties(props)?);

        let mut extra_oauth_params = self.init_params.extra_oauth_params.clone();
        extra_oauth_params.extend(properties.explicit_oauth_params());

        let token_endpoint = match properties.oauth2_server_uri() {
            Some(uri) if !uri.is_empty() => uri.clone(),
            // A default endpoint follows the merged catalog URI; an injected
            // manager keeps its explicit endpoint.
            _ if self.endpoint_is_default && props.contains_key(REST_CATALOG_PROP_URI) => {
                properties.default_token_endpoint()
            }
            _ => self.init_params.token_endpoint.clone(),
        };

        let credential = properties
            .credential()
            .clone()
            .or_else(|| self.init_params.credential.clone());

        Ok(OAuth2Session {
            token: self.token.clone(),
            // A configured token takes precedence over the credential: the
            // token cell is pre-seeded, and the credential only comes into
            // play once that token is gone.
            token_source: match credential {
                Some(credential) => {
                    TokenSource::ClientCredentials(Box::new(ClientCredentialsConfig {
                        client: client.clone(),
                        credential,
                        token_endpoint,
                        extra_headers,
                        extra_oauth_params,
                    }))
                }
                None => TokenSource::StaticToken,
            },
        })
    }
}

/// Attaches `token` as a `Authorization: Bearer <token>` header, marked
/// sensitive so `Debug`-formatted requests redact it.
fn attach_bearer(req: &mut HttpRequest, token: &SensitiveString) -> Result<()> {
    let mut value: http::HeaderValue =
        format!("Bearer {}", token.expose()).parse().map_err(|e| {
            Error::new(
                ErrorKind::DataInvalid,
                "Invalid token received from catalog server!",
            )
            .with_source(e)
        })?;
    value.set_sensitive(true);
    req.headers_mut().insert(http::header::AUTHORIZATION, value);
    Ok(())
}

/// [`AuthSession`] attaching an OAuth2 bearer token.
///
/// The token is a configured one (which replaces whatever the cell holds), a
/// token cached by an earlier session (the cell is shared with the owning
/// [`OAuth2Manager`]), or — with [`TokenSource::ClientCredentials`] — one
/// exchanged for the credential on demand. With a credential, a token the
/// catalog rejects is dropped from the cell, so the retried request exchanges
/// the credential for a new one.
///
/// # TODO: Refresh the token before it expires (`expires_in`).
struct OAuth2Session {
    token: Arc<Mutex<Option<SensitiveString>>>,
    token_source: TokenSource,
}

/// How an [`OAuth2Session`] obtains a token once none is cached.
enum TokenSource {
    /// Nothing to obtain: the session attaches the configured token, or no
    /// authentication at all when there is none.
    StaticToken,
    /// The credential is exchanged for a token at the token endpoint.
    ClientCredentials(Box<ClientCredentialsConfig>),
}

struct ClientCredentialsConfig {
    client: HttpClient,
    credential: OAuth2Credential,
    token_endpoint: String,
    extra_headers: HeaderMap,
    extra_oauth_params: HashMap<String, String>,
}

impl Debug for OAuth2Session {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let mut out = f.debug_struct("OAuth2Session");
        if let TokenSource::ClientCredentials(config) = &self.token_source {
            out.field("token_endpoint", &config.token_endpoint);
        }
        out.finish_non_exhaustive()
    }
}

impl ClientCredentialsConfig {
    async fn exchange_credential_for_token(&self) -> Result<String> {
        let mut params = HashMap::with_capacity(4);
        params.insert("grant_type", "client_credentials");
        if let Some(client_id) = self.credential.client_id() {
            params.insert("client_id", client_id);
        }
        params.insert("client_secret", self.credential.client_secret().expose());
        params.extend(
            self.extra_oauth_params
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str())),
        );

        let response = self
            .client
            .post_form(&self.token_endpoint, &self.extra_headers, &params)
            .await?;
        let status = response.status();
        let body = response.body();

        let auth_res: TokenResponse = if status == StatusCode::OK {
            Ok(serde_json::from_slice(body).map_err(|e| {
                response_parse_error(e)
                    .with_context("operation", "auth")
                    .with_context("url", self.token_endpoint.clone())
            })?)
        } else {
            let e: ErrorResponse = serde_json::from_slice(body).map_err(|e| {
                Error::new(ErrorKind::Unexpected, "Received unexpected response")
                    .with_context("code", status.to_string())
                    .with_context("operation", "auth")
                    .with_context("url", self.token_endpoint.clone())
                    .with_context("json", String::from_utf8_lossy(body))
                    .with_source(e)
            })?;
            Err(Error::from(e))
        }?;
        Ok(auth_res.access_token)
    }
}

#[async_trait]
impl AuthSession for OAuth2Session {
    /// Uses the cached token when present; otherwise exchanges the credential
    /// for one, caches it, then uses it. Without a credential and without a
    /// token, no authentication is attached.
    async fn authenticate(&self, req: &mut HttpRequest) -> Result<()> {
        // The lock is held across the exchange: waiters reuse a successful
        // result, and retry themselves after a failure.
        let token = {
            let mut token = self.token.lock().await;
            match (&*token, &self.token_source) {
                (Some(token), _) => Some(token.clone()),
                (None, TokenSource::StaticToken) => None,
                (None, TokenSource::ClientCredentials(config)) => {
                    let new_token =
                        SensitiveString::from(config.exchange_credential_for_token().await?);
                    *token = Some(new_token.clone());
                    Some(new_token)
                }
            }
        };

        match token {
            Some(token) => attach_bearer(req, &token),
            None => Ok(()),
        }
    }

    /// With a credential, drops the cached token if it is the rejected one
    /// and asks for the request to be sent again. A cached token that differs
    /// has already replaced the rejected one, so concurrent rejections lead
    /// to a single exchange. The rejection stands without a credential, or
    /// for a request that carries no bearer token (e.g. a configured
    /// `header.authorization: Basic ...` replaced it).
    async fn on_unauthorized(
        &self,
        request: &HttpRequest,
        _response: &HttpResponse,
    ) -> Result<UnauthorizedAction> {
        if matches!(self.token_source, TokenSource::StaticToken) {
            return Ok(UnauthorizedAction::Fail);
        }
        let Some(rejected) = request
            .headers()
            .get(http::header::AUTHORIZATION)
            .and_then(|value| value.as_bytes().strip_prefix(b"Bearer "))
        else {
            return Ok(UnauthorizedAction::Fail);
        };
        let mut token = self.token.lock().await;
        if token
            .as_ref()
            .is_some_and(|token| token.expose().as_bytes() == rejected)
        {
            *token = None;
        }
        Ok(UnauthorizedAction::Retry)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use reqwest::Client;

    use super::*;
    use crate::catalog::RestCatalogTestFixture;

    fn test_client() -> HttpClient {
        RestCatalogTestFixture::builder()
            .uri("http://localhost".to_string())
            .build()
            .http_client()
            .unwrap()
    }

    #[test]
    fn test_oauth_properties() {
        let properties = HashMap::from([
            (REST_CATALOG_PROP_URI, "http://localhost:8181"),
            (REST_CATALOG_PROP_TOKEN, "secret"),
            (REST_CATALOG_PROP_CREDENTIAL, "client:secret"),
            (
                REST_CATALOG_PROP_OAUTH2_SERVER_URI,
                "http://localhost:8181/token",
            ),
            (REST_CATALOG_PROP_SCOPE, "custom-scope"),
            (REST_CATALOG_PROP_AUDIENCE, "custom-audience"),
            (REST_CATALOG_PROP_RESOURCE, "custom-resource"),
        ])
        .into_iter()
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect();
        let expected = OAuth2Properties {
            uri: "http://localhost:8181".to_string(),
            token: Some("secret".to_string().into()),
            credential: Some(OAuth2Credential::new(
                Some("client".to_string()),
                "secret".to_string().into(),
            )),
            oauth2_server_uri: Some("http://localhost:8181/token".to_string()),
            scope: Some("custom-scope".to_string()),
            audience: Some("custom-audience".to_string()),
            resource: Some("custom-resource".to_string()),
        };
        assert_eq!(
            OAuth2Properties::from_properties(&properties).unwrap(),
            expected
        );
    }

    #[test]
    fn test_oauth_properties_defaults() {
        let expected = OAuth2Properties {
            uri: String::new(),
            token: None,
            credential: None,
            oauth2_server_uri: None,
            scope: None,
            audience: None,
            resource: None,
        };
        assert_eq!(
            OAuth2Properties::from_properties(&HashMap::new()).unwrap(),
            expected
        );
    }

    #[test]
    fn test_token_endpoint() {
        for (endpoint, expected) in [
            (None, "http://localhost:8181/v1/oauth/tokens"),
            (Some(""), ""),
            (
                Some("http://localhost:8181/token"),
                "http://localhost:8181/token",
            ),
        ] {
            let mut props = HashMap::from([(
                REST_CATALOG_PROP_URI.to_string(),
                "http://localhost:8181".to_string(),
            )]);
            if let Some(endpoint) = endpoint {
                props.insert(
                    REST_CATALOG_PROP_OAUTH2_SERVER_URI.to_string(),
                    endpoint.to_string(),
                );
            }
            let manager = OAuth2Manager::from_properties(&props).unwrap();
            assert_eq!(manager.init_params.token_endpoint, expected);
        }
    }

    #[test]
    fn test_credential_parsing() {
        for (value, client_id, secret) in [
            ("secret", None, "secret"),
            (
                "client:secret:with:colons",
                Some("client"),
                "secret:with:colons",
            ),
            (":secret", Some(""), "secret"),
            ("client:", Some("client"), ""),
            ("", None, ""),
        ] {
            let properties = OAuth2Properties::from_properties(&HashMap::from([(
                REST_CATALOG_PROP_CREDENTIAL.to_string(),
                value.to_string(),
            )]))
            .unwrap();
            let expected = Some(OAuth2Credential::new(
                client_id.map(str::to_string),
                secret.to_string().into(),
            ));
            assert_eq!(properties.credential(), &expected);
        }
    }

    #[tokio::test]
    async fn test_static_token_session_attaches_token() {
        // Token-only config: the token is attached as-is.
        let manager = OAuth2Manager::new("http://localhost/unused").with_token("tok-static");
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
            "Bearer tok-static"
        );
    }

    #[tokio::test]
    async fn test_token_response_parse_error_omits_body() {
        let mut server = mockito::Server::new_async().await;
        let mock = server
            .mock("POST", "/v1/oauth/tokens")
            .with_status(200)
            .with_body(
                r#"{"access_token": "tok-leaked", "token_type": "Bearer", "expires_in": "3599"}"#,
            )
            .create_async()
            .await;
        let manager = OAuth2Manager::new(format!("{}/v1/oauth/tokens", server.url()))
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

        let err = session.authenticate(&mut req).await.unwrap_err();

        assert_eq!(
            (err.kind(), err.message()),
            (
                ErrorKind::Unexpected,
                "Failed to parse response from rest catalog server; the body is omitted because it may contain credentials"
            )
        );
        for text in [err.to_string(), format!("{err:?}")] {
            assert!(!text.contains("tok-leaked"), "{text}");
        }
        mock.assert_async().await;
    }

    fn sent_with(authorization: &str) -> HttpRequest {
        HttpRequest::new(
            Client::new()
                .get("https://rest.example.com/v1/namespaces")
                .header(http::header::AUTHORIZATION, authorization)
                .build()
                .unwrap(),
        )
    }

    fn unauthorized() -> HttpResponse {
        HttpResponse::new(StatusCode::UNAUTHORIZED, HeaderMap::new(), vec![])
    }

    async fn credential_session(manager: &OAuth2Manager) -> Box<dyn AuthSession> {
        manager
            .init_session(&test_client(), &HashMap::new())
            .await
            .unwrap()
    }

    /// A manager with the cached token `tok-current` and a credential.
    fn credential_manager() -> OAuth2Manager {
        OAuth2Manager::new("http://localhost/unused")
            .with_token("tok-current")
            .with_credential(Some("client1".to_string()), "secret1".to_string())
    }

    async fn cached_token(manager: &OAuth2Manager) -> Option<String> {
        manager
            .token
            .lock()
            .await
            .as_ref()
            .map(|token| token.expose().to_string())
    }

    #[tokio::test]
    async fn test_on_unauthorized_drops_only_the_rejected_token() {
        let manager = credential_manager();
        let session = credential_session(&manager).await;

        // Sent with a token another request has already replaced.
        let action = session
            .on_unauthorized(&sent_with("Bearer tok-previous"), &unauthorized())
            .await
            .unwrap();
        assert_eq!(action, UnauthorizedAction::Retry);
        assert_eq!(
            cached_token(&manager).await,
            Some("tok-current".to_string())
        );

        let action = session
            .on_unauthorized(&sent_with("Bearer tok-current"), &unauthorized())
            .await
            .unwrap();
        assert_eq!(action, UnauthorizedAction::Retry);
        assert_eq!(cached_token(&manager).await, None);
    }

    #[tokio::test]
    async fn test_on_unauthorized_keeps_a_token_without_credential() {
        let manager = OAuth2Manager::new("http://localhost/unused").with_token("tok-static");
        let session = manager
            .init_session(&test_client(), &HashMap::new())
            .await
            .unwrap();

        let action = session
            .on_unauthorized(&sent_with("Bearer tok-static"), &unauthorized())
            .await
            .unwrap();

        assert_eq!(action, UnauthorizedAction::Fail);
        assert_eq!(cached_token(&manager).await, Some("tok-static".to_string()));
    }

    #[tokio::test]
    async fn test_on_unauthorized_fails_without_a_bearer_token() {
        // E.g. a signer wrapping this session moved the token aside.
        let manager = credential_manager();
        let session = credential_session(&manager).await;
        let mut request = sent_with("AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/signature");
        request.headers_mut().insert(
            "original-authorization",
            "Bearer tok-current".parse().unwrap(),
        );

        let action = session
            .on_unauthorized(&request, &unauthorized())
            .await
            .unwrap();

        assert_eq!(action, UnauthorizedAction::Fail);
        assert_eq!(
            cached_token(&manager).await,
            Some("tok-current".to_string())
        );
    }
}
