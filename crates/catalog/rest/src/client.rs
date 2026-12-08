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

use iceberg::{Error, ErrorKind, Result};
use reqwest::header::HeaderMap;
use reqwest::{Client, IntoUrl, Method, RequestBuilder};
use serde::de::DeserializeOwned;

use crate::RestCatalogConfig;
use crate::auth::{AuthSession, NoopSession};
use crate::request::HttpRequest;
use crate::response::HttpResponse;

/// The catalog's HTTP client, handed to an [`AuthManager`] so its own
/// requests share the catalog's connection pool and configuration.
///
/// [`AuthManager`]: crate::auth::AuthManager
#[derive(Clone)]
pub struct HttpClient {
    client: Client,

    /// Extra headers to be added to each request.
    extra_headers: HeaderMap,
    /// Whether to disable header redaction in error logs (defaults to false for security).
    disable_header_redaction: bool,
    /// Authenticates everything this client sends. A client handed to an
    /// [`AuthManager`] carries no authentication, since that is what the
    /// manager is about to create.
    ///
    /// [`AuthManager`]: crate::auth::AuthManager
    auth_session: Arc<dyn AuthSession>,
}

impl Debug for HttpClient {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        // The inner client is omitted: an injected one may carry secrets in
        // its default headers.
        f.debug_struct("HttpClient")
            .field(
                // `header.*` values may hold secrets (e.g. `authorization`).
                "extra_headers",
                &format_headers_redacted(&self.extra_headers, self.disable_header_redaction),
            )
            .finish_non_exhaustive()
    }
}

impl HttpClient {
    /// The same client authenticating with `auth_session` instead: a derived
    /// auth session reuses the connection pool and headers of the client it
    /// came from, carrying its own authentication.
    pub fn with_auth_session(&self, auth_session: Arc<dyn AuthSession>) -> Self {
        Self {
            auth_session,
            ..self.clone()
        }
    }

    /// The same client with no authentication, for the requests that must not
    /// carry it — a session refreshing its own token over the client it
    /// authenticates would otherwise recurse.
    pub fn without_auth_session(&self) -> Self {
        self.with_auth_session(Arc::new(NoopSession))
    }

    /// Sends a form-encoded POST and returns the response status and body,
    /// which is what an [`AuthManager`] needs to exchange a credential for a
    /// token. Only `headers` are sent; the catalog's own extra headers are
    /// not merged in.
    ///
    /// Like every request, it carries this client's session; call
    /// [`Self::without_auth_session`] first to send it unauthenticated.
    ///
    /// [`AuthManager`]: crate::auth::AuthManager
    pub async fn post_form(
        &self,
        url: &str,
        headers: &HeaderMap,
        form: &HashMap<&str, &str>,
    ) -> Result<HttpResponse> {
        let mut request = HttpRequest::build(
            self.client
                .request(Method::POST, url)
                .headers(headers.clone())
                .form(form),
        )?;
        // `headers` may carry a `content-type: application/json` that `form`
        // leaves in place.
        request.headers_mut().insert(
            reqwest::header::CONTENT_TYPE,
            reqwest::header::HeaderValue::from_static("application/x-www-form-urlencoded"),
        );
        self.auth_session.authenticate(&mut request).await?;
        let response = self.client.execute(request.into_inner()).await?;
        HttpResponse::read(response).await
    }

    /// Create a new http client.
    pub(crate) fn new(cfg: &RestCatalogConfig) -> Result<Self> {
        Ok(HttpClient {
            client: cfg.client(),
            extra_headers: cfg.extra_headers()?,
            disable_header_redaction: cfg.disable_header_redaction(),
            auth_session: Arc::new(NoopSession),
        })
    }

    /// Update the http client with new configuration.
    ///
    /// If cfg carries new value, we will use cfg instead.
    /// Otherwise, we will keep the old value.
    pub(crate) fn update_with(self, cfg: &RestCatalogConfig) -> Result<Self> {
        let extra_headers = (!cfg.extra_headers()?.is_empty())
            .then(|| cfg.extra_headers())
            .transpose()?
            .unwrap_or(self.extra_headers);
        Ok(HttpClient {
            // `cfg.client()` returns the same shared client.
            client: cfg.client(),
            extra_headers,
            disable_header_redaction: cfg.disable_header_redaction(),
            auth_session: self.auth_session,
        })
    }

    /// Testing only: the session authenticating this client's requests.
    #[cfg(test)]
    pub(crate) fn auth_session(&self) -> &Arc<dyn AuthSession> {
        &self.auth_session
    }

    /// Testing only: the bearer token `session` would attach.
    ///
    /// Authenticates a throwaway request (never sent) and reads the header
    /// back, so it works for any [`AuthSession`].
    #[cfg(test)]
    pub(crate) async fn token(&self) -> Option<String> {
        let mut request = HttpRequest::build(
            self.client
                .request(Method::GET, "http://localhost/token-probe"),
        )
        .ok()?;
        self.auth_session.authenticate(&mut request).await.ok()?;
        let request = request.into_inner();
        request
            .headers()
            .get(reqwest::header::AUTHORIZATION)?
            .to_str()
            .ok()?
            .strip_prefix("Bearer ")
            .map(str::to_string)
    }

    #[inline]
    pub(crate) fn request<U: IntoUrl>(&self, method: Method, url: U) -> RequestBuilder {
        self.client
            .request(method, url)
            .headers(self.extra_headers.clone())
    }

    /// Sends `request` to the Iceberg REST catalog, authenticated by this
    /// client's session.
    pub(crate) async fn query_catalog(&self, mut request: HttpRequest) -> Result<HttpResponse> {
        // Authenticate first, then apply extra headers, so a configured
        // `header.authorization` keeps overriding a token (unchanged behavior).
        self.auth_session.authenticate(&mut request).await?;
        let mut request = request.into_inner();
        request.headers_mut().extend(self.extra_headers.clone());
        HttpResponse::read(self.client.execute(request).await?).await
    }

    /// Returns whether header redaction is disabled for this client.
    pub(crate) fn disable_header_redaction(&self) -> bool {
        self.disable_header_redaction
    }
}

/// Deserializes a catalog response into the given [`DeserializeOwned`] type.
///
/// Returns an error if unable to parse the response bytes.
pub(crate) fn deserialize_catalog_response<R: DeserializeOwned>(
    response: HttpResponse,
) -> Result<R> {
    let bytes = response.body();

    serde_json::from_slice::<R>(bytes).map_err(|e| {
        let mut err = Error::new(
            ErrorKind::Unexpected,
            "Failed to parse response from rest catalog server",
        )
        .with_source(e);
        // A body that isn't JSON can't be redacted, so it's left out.
        if let Some(json) = redacted_json_body(bytes) {
            err = err.with_context("json", json);
        }
        err
    })
}

/// Returns the JSON in `bytes` with every value that may be a secret replaced
/// by `[REDACTED]`, or `None` if `bytes` is not JSON.
///
/// The values replaced are those under property maps, such as the `config`
/// that carries vended storage credentials, and under keys naming a token,
/// secret, password or credential. Keys and all other values are kept.
pub(crate) fn redacted_json_body(bytes: &[u8]) -> Option<String> {
    let mut value = serde_json::from_slice(bytes).ok()?;
    redact_json_value(&mut value, false);
    Some(value.to_string())
}

/// Returns an error response's body for an error context: redacted if it is
/// JSON, and as text otherwise so that an HTML or plain-text error page stays
/// readable.
pub(crate) fn error_response_body(bytes: &[u8]) -> String {
    redacted_json_body(bytes).unwrap_or_else(|| String::from_utf8_lossy(bytes).into_owned())
}

/// Returns true if the values under the JSON object key may be secrets.
fn is_sensitive_body_key(key: &str) -> bool {
    let key_lower = key.to_lowercase();
    matches!(
        key_lower.as_str(),
        "config" | "defaults" | "overrides" | "properties"
    ) || ["token", "secret", "password", "credential"]
        .iter()
        .any(|pattern| key_lower.contains(pattern))
}

fn redact_json_value(value: &mut serde_json::Value, redact: bool) {
    match value {
        serde_json::Value::Object(map) => {
            for (key, value) in map {
                redact_json_value(value, redact || is_sensitive_body_key(key));
            }
        }
        serde_json::Value::Array(values) => {
            for value in values {
                redact_json_value(value, redact);
            }
        }
        _ if redact => *value = serde_json::Value::String("[REDACTED]".to_string()),
        _ => {}
    }
}

/// Returns true if the header may carry a secret (matched by substring, so
/// e.g. `x-client-secret` is covered along with `authorization`).
fn is_sensitive_header(name: &str) -> bool {
    let name_lower = name.to_lowercase();
    [
        "auth",
        "token",
        "secret",
        "key",
        "password",
        "cookie",
        "credential",
    ]
    .iter()
    .any(|pattern| name_lower.contains(pattern))
}

/// Redacts sensitive headers and returns a debug-formatted string.
///
/// If `disable_redaction` is true, returns all headers without redaction.
/// Otherwise, replaces sensitive header values with `[REDACTED]`.
pub(crate) fn format_headers_redacted(headers: &HeaderMap, disable_redaction: bool) -> String {
    if disable_redaction {
        // Return all headers as-is without redaction
        let all: HashMap<&str, &str> = headers
            .iter()
            .filter_map(|(name, value)| value.to_str().ok().map(|v| (name.as_str(), v)))
            .collect();
        return format!("{all:?}");
    }

    // Redact sensitive headers by replacing their values with "[REDACTED]"
    let redacted: HashMap<&str, &str> = headers
        .iter()
        .filter_map(|(name, value)| {
            if is_sensitive_header(name.as_str()) {
                Some((name.as_str(), "[REDACTED]"))
            } else {
                value.to_str().ok().map(|v| (name.as_str(), v))
            }
        })
        .collect();
    format!("{redacted:?}")
}

/// Deserializes a unexpected catalog response into an error.
pub(crate) fn deserialize_unexpected_catalog_error(
    response: HttpResponse,
    disable_header_redaction: bool,
) -> Error {
    let err = Error::new(
        ErrorKind::Unexpected,
        "Received response with unexpected status code",
    )
    .with_context("status", response.status().to_string())
    .with_context(
        "headers",
        format_headers_redacted(response.headers(), disable_header_redaction),
    );

    let bytes = response.body();
    if bytes.is_empty() {
        return err;
    }
    err.with_context("json", error_response_body(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct StaticSession;

    #[async_trait::async_trait]
    impl AuthSession for StaticSession {
        async fn authenticate(&self, request: &mut HttpRequest) -> Result<()> {
            request
                .headers_mut()
                .insert("authorization", "Bearer tok".parse().unwrap());
            Ok(())
        }
    }

    #[tokio::test]
    async fn test_a_truncated_body_error_names_the_url() {
        // `bytes()` builds its error without a URL, so `read` attaches the one
        // the response came from; otherwise a failure can't be attributed to a
        // catalog. Needs a raw socket: the body has to be cut short.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut buf = [0u8; 1024];
            let _ = std::io::Read::read(&mut stream, &mut buf);
            // Promise more than is sent, then hang up.
            let _ = std::io::Write::write_all(
                &mut stream,
                b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nshort",
            );
        });

        let url = format!("http://{addr}/token");
        let err = HttpClient::new(&RestCatalogConfig::builder().uri(url.clone()).build())
            .unwrap()
            .post_form(&url, &HeaderMap::new(), &HashMap::new())
            .await
            .unwrap_err();

        assert!(format!("{err:?}").contains(&url), "{err:?}");
    }

    #[tokio::test]
    async fn test_reading_a_response_keeps_status_headers_and_body() {
        let mut server = mockito::Server::new_async().await;
        let mock = server
            .mock("POST", "/token")
            .with_status(418)
            .with_header("x-request-id", "abc123")
            .with_body("brewing")
            .create_async()
            .await;

        let response = HttpClient::new(&RestCatalogConfig::builder().uri(server.url()).build())
            .unwrap()
            .post_form(
                &format!("{}/token", server.url()),
                &HeaderMap::new(),
                &HashMap::new(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), 418);
        assert_eq!(response.headers().get("x-request-id").unwrap(), "abc123");
        assert_eq!(response.body(), b"brewing");
        mock.assert_async().await;
    }

    #[test]
    fn test_unexpected_error_carries_status_headers_and_body() {
        // Everything a user needs to diagnose an unexpected status, with the
        // sensitive headers held back.
        let mut headers = HeaderMap::new();
        headers.insert("authorization", "Bearer leaked".parse().unwrap());
        headers.insert("x-request-id", "abc123".parse().unwrap());
        let response = HttpResponse::new(
            http::StatusCode::IM_A_TEAPOT,
            headers,
            br#"{"error": "nope"}"#.to_vec(),
        );

        let err = format!(
            "{:?}",
            deserialize_unexpected_catalog_error(response, false)
        );

        assert!(err.contains("418"), "{err}");
        assert!(err.contains("x-request-id"), "{err}");
        assert!(err.contains("abc123"), "{err}");
        assert!(err.contains("nope"), "{err}");
        assert!(!err.contains("leaked"), "{err}");
    }

    #[test]
    fn test_unexpected_error_redacts_json_body_and_keeps_text_body() {
        for (body, expected) in [
            (
                r#"{"config": {"s3.secret-access-key": "vended-secret-key"}}"#,
                r#"{"config":{"s3.secret-access-key":"[REDACTED]"}}"#,
            ),
            (
                "<html>502 Bad Gateway</html>",
                "<html>502 Bad Gateway</html>",
            ),
        ] {
            let response = HttpResponse::new(
                http::StatusCode::CREATED,
                HeaderMap::new(),
                body.as_bytes().to_vec(),
            );

            let err = deserialize_unexpected_catalog_error(response, false).to_string();

            assert!(err.contains(&format!("json: {expected}")), "{err}");
        }
    }

    #[test]
    fn test_parse_error_omits_body_that_is_not_json() {
        let response = HttpResponse::new(
            http::StatusCode::OK,
            HeaderMap::new(),
            br#"{"config": {"s3.secret-access-key": "vended-secret-key""#.to_vec(),
        );

        let err =
            deserialize_catalog_response::<crate::types::LoadTableResult>(response).unwrap_err();

        for text in [err.to_string(), format!("{err:?}")] {
            assert!(!text.contains("vended-secret-key"), "{text}");
        }
    }

    #[test]
    fn test_redacted_json_body_redacts_values_that_may_be_secrets() {
        let body = serde_json::json!({
            "metadata-location": "s3://warehouse/ns/t/metadata/00000.metadata.json",
            "metadata": {
                "format-version": 4,
                "fields": [{"id": 1, "name": "m", "type": {
                    "type": "map", "key-id": 2, "key": "string", "value-id": 3, "value": "geometry"
                }}],
                "properties": {"owner": "alice"}
            },
            "config": {"s3.secret-access-key": "vended-secret-key"},
            "storage-credentials": [{
                "prefix": "s3://warehouse/ns/t",
                "config": {"gcs.oauth2.token": "vended-gcs-token"}
            }],
            "defaults": {"credential": "client:secret"},
            "overrides": {"rest-page-size": 100},
            "access_token": "tok",
            "Client-Secret": "secret",
            "password": ["hunter2"],
            "expires_in": 3599,
            "error": {"message": "Table does not exist", "type": "NoSuchTableException", "code": 404}
        });

        let redacted: serde_json::Value =
            serde_json::from_str(&redacted_json_body(body.to_string().as_bytes()).unwrap())
                .unwrap();

        assert_eq!(
            redacted,
            serde_json::json!({
                "metadata-location": "s3://warehouse/ns/t/metadata/00000.metadata.json",
                "metadata": {
                    "format-version": 4,
                    "fields": [{"id": 1, "name": "m", "type": {
                        "type": "map", "key-id": 2, "key": "string", "value-id": 3, "value": "geometry"
                    }}],
                    "properties": {"owner": "[REDACTED]"}
                },
                "config": {"s3.secret-access-key": "[REDACTED]"},
                "storage-credentials": [{
                    "prefix": "[REDACTED]",
                    "config": {"gcs.oauth2.token": "[REDACTED]"}
                }],
                "defaults": {"credential": "[REDACTED]"},
                "overrides": {"rest-page-size": "[REDACTED]"},
                "access_token": "[REDACTED]",
                "Client-Secret": "[REDACTED]",
                "password": ["[REDACTED]"],
                "expires_in": 3599,
                "error": {"message": "Table does not exist", "type": "NoSuchTableException", "code": 404}
            })
        );
    }

    #[tokio::test]
    async fn test_post_form_carries_the_session_until_it_is_removed() {
        // Every request a client sends carries its session; a caller that
        // needs an unauthenticated one removes the session first.
        let mut server = mockito::Server::new_async().await;
        let signed = server
            .mock("POST", "/token")
            .match_header("authorization", "Bearer tok")
            .with_status(200)
            .create_async()
            .await;
        let unsigned = server
            .mock("POST", "/token")
            .match_header("authorization", mockito::Matcher::Missing)
            .with_status(200)
            .create_async()
            .await;

        let client = HttpClient::new(&RestCatalogConfig::builder().uri(server.url()).build())
            .unwrap()
            .with_auth_session(Arc::new(StaticSession));
        let url = format!("{}/token", server.url());

        client
            .post_form(&url, &HeaderMap::new(), &HashMap::new())
            .await
            .unwrap();
        signed.assert_async().await;

        client
            .without_auth_session()
            .post_form(&url, &HeaderMap::new(), &HashMap::new())
            .await
            .unwrap();
        unsigned.assert_async().await;
    }

    #[test]
    fn test_format_headers_redacted_empty() {
        let headers = HeaderMap::new();
        let result = format_headers_redacted(&headers, false);
        assert_eq!(result, "{}");
    }

    #[test]
    fn test_format_headers_redacted_non_sensitive() {
        let mut headers = HeaderMap::new();
        headers.insert("content-type", "application/json".parse().unwrap());
        headers.insert("x-request-id", "abc123".parse().unwrap());

        let result = format_headers_redacted(&headers, false);

        assert!(result.contains("content-type"));
        assert!(result.contains("application/json"));
        assert!(result.contains("x-request-id"));
        assert!(result.contains("abc123"));
    }

    #[tokio::test]
    async fn test_http_client_debug_redacts_headers() {
        let config = RestCatalogConfig::builder()
            .uri("http://localhost".to_string())
            .props(HashMap::from([
                ("header.authorization".to_string(), "Basic xyz".to_string()),
                (
                    "header.x-client-secret".to_string(),
                    "shh-secret".to_string(),
                ),
                (
                    "header.x-client-credential".to_string(),
                    "cred-value".to_string(),
                ),
            ]))
            .build();
        let client = HttpClient::new(&config).unwrap();

        let out = format!("{client:?}");
        assert!(!out.contains("Basic xyz"));
        assert!(!out.contains("shh-secret"));
        assert!(!out.contains("cred-value"));
        assert!(out.contains("[REDACTED]"));
    }

    #[test]
    fn test_format_headers_redacted_filters_sensitive() {
        let mut headers = HeaderMap::new();
        headers.insert("authorization", "Bearer secret-token".parse().unwrap());
        headers.insert("content-type", "application/json".parse().unwrap());

        let result = format_headers_redacted(&headers, false);

        // Sensitive header should be present but with redacted value
        assert!(result.contains("authorization"));
        assert!(result.contains("[REDACTED]"));
        // Sensitive value should NOT be present
        assert!(!result.contains("secret-token"));
        // Non-sensitive header should be present with actual value
        assert!(result.contains("content-type"));
        assert!(result.contains("application/json"));
    }

    #[test]
    fn test_format_headers_redacted_filters_set_cookie() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "set-cookie",
            "CF_Authorization=sensitive-session-token; Path=/; Secure;"
                .parse()
                .unwrap(),
        );
        headers.insert("server", "cloudflare".parse().unwrap());

        let result = format_headers_redacted(&headers, false);

        // Sensitive header should be present but with redacted value
        assert!(result.contains("set-cookie"));
        assert!(result.contains("[REDACTED]"));
        // Sensitive value should NOT be present
        assert!(!result.contains("sensitive-session-token"));
        // Non-sensitive header should be present with actual value
        assert!(result.contains("server"));
        assert!(result.contains("cloudflare"));
    }

    #[test]
    fn test_format_headers_redacted_filters_all_sensitive() {
        let mut headers = HeaderMap::new();
        headers.insert("authorization", "Bearer token".parse().unwrap());
        headers.insert("proxy-authorization", "Basic creds".parse().unwrap());
        headers.insert("set-cookie", "session=abc".parse().unwrap());
        headers.insert("cookie", "session=abc".parse().unwrap());
        headers.insert("x-api-key", "api-key-123".parse().unwrap());
        headers.insert("x-auth-token", "auth-token-456".parse().unwrap());
        headers.insert("x-request-id", "req-123".parse().unwrap());

        let result = format_headers_redacted(&headers, false);

        // All sensitive headers should be present but with redacted values
        assert!(result.contains("authorization"));
        assert!(result.contains("proxy-authorization"));
        assert!(result.contains("set-cookie"));
        assert!(result.contains("cookie"));
        assert!(result.contains("x-api-key"));
        assert!(result.contains("x-auth-token"));
        assert!(result.contains("[REDACTED]"));

        // Ensure no sensitive values leaked
        assert!(!result.contains("Bearer token"));
        assert!(!result.contains("Basic creds"));
        assert!(!result.contains("session=abc"));
        assert!(!result.contains("api-key-123"));
        assert!(!result.contains("auth-token-456"));

        // Non-sensitive header should be present with actual value
        assert!(result.contains("x-request-id"));
        assert!(result.contains("req-123"));
    }

    #[test]
    fn test_format_headers_with_redaction_disabled() {
        let mut headers = HeaderMap::new();
        headers.insert("authorization", "Bearer secret-token".parse().unwrap());
        headers.insert("x-api-key", "api-key-123".parse().unwrap());
        headers.insert("content-type", "application/json".parse().unwrap());

        let result = format_headers_redacted(&headers, true);

        // When redaction is disabled, all headers and values should be present
        assert!(result.contains("authorization"));
        assert!(result.contains("Bearer secret-token"));
        assert!(result.contains("x-api-key"));
        assert!(result.contains("api-key-123"));
        assert!(result.contains("content-type"));
        assert!(result.contains("application/json"));
        // [REDACTED] should NOT be present when redaction is disabled
        assert!(!result.contains("[REDACTED]"));
    }
}
