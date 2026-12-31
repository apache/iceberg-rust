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
use std::time::Duration;

use backon::{BackoffBuilder, ExponentialBuilder};
use iceberg::{Error, ErrorKind, Result};
use reqwest::header::HeaderMap;
use reqwest::{Client, IntoUrl, Method, RequestBuilder, StatusCode};
use serde::de::DeserializeOwned;
use uuid::Uuid;

use crate::auth::AuthSession;
use crate::properties::RestCatalogProperties;
use crate::request::HttpRequest;
use crate::response::HttpResponse;

pub(crate) const IDEMPOTENCY_KEY: &str = "idempotency-key";

const RETRYABLE_STATUSES: [StatusCode; 5] = [
    StatusCode::TOO_MANY_REQUESTS,
    StatusCode::INTERNAL_SERVER_ERROR,
    StatusCode::BAD_GATEWAY,
    StatusCode::SERVICE_UNAVAILABLE,
    StatusCode::GATEWAY_TIMEOUT,
];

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
    /// Whether sessions sign requests.
    signs_requests: bool,
    /// Set when the server advertises idempotency keys; bounds retries of
    /// requests that carry one.
    idempotency_key_lifetime: Option<Duration>,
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
    /// Sends an unauthenticated form-encoded POST and returns the response,
    /// which is what an [`AuthManager`] needs to exchange a credential for a
    /// token.
    ///
    /// Only `headers` are sent: neither the catalog's extra headers nor
    /// any session's authentication is applied, so a token request carries
    /// exactly the credentials its caller puts into `headers` or `form`.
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
        accept_gzip(request.headers_mut());

        let response = self.client.execute(request.into_inner()).await?;
        HttpResponse::read(response).await
    }

    /// Creates an HTTP client with typed catalog settings.
    pub(crate) fn new(client: Client, cfg: &RestCatalogProperties) -> Self {
        HttpClient {
            client,
            extra_headers: cfg.extra_headers().clone(),
            disable_header_redaction: cfg.disable_header_redaction(),
            signs_requests: false,
            idempotency_key_lifetime: None,
        }
    }

    /// Sets whether sessions sign requests.
    pub(crate) fn with_signed_requests(mut self, signs_requests: bool) -> Self {
        self.signs_requests = signs_requests;
        self
    }

    /// Applies resolved catalog settings to the shared HTTP transport.
    pub(crate) fn update_with(self, cfg: &RestCatalogProperties) -> Self {
        HttpClient {
            client: self.client,
            extra_headers: cfg.extra_headers().clone(),
            disable_header_redaction: cfg.disable_header_redaction(),
            signs_requests: self.signs_requests,
            idempotency_key_lifetime: self.idempotency_key_lifetime,
        }
    }

    /// Applies the `idempotency-key-lifetime` advertised by the server, an
    /// ISO-8601 duration. An invalid value is ignored with a warning.
    pub(crate) fn with_idempotency_key_lifetime(mut self, lifetime: Option<&str>) -> Self {
        self.idempotency_key_lifetime = lifetime.and_then(|lifetime| {
            let parsed = parse_iso8601_duration(lifetime);
            if parsed.is_none() {
                tracing::warn!("Ignoring invalid idempotency-key-lifetime: {lifetime}");
            }
            parsed
        });
        self
    }

    /// Testing only: the bearer token `session` would attach.
    ///
    /// Authenticates a throwaway request (never sent) and reads the header
    /// back, so it works for any [`AuthSession`].
    #[cfg(test)]
    pub(crate) async fn token(&self, auth_session: &dyn AuthSession) -> Option<String> {
        let mut request = HttpRequest::build(
            self.client
                .request(Method::GET, "http://localhost/token-probe"),
        )
        .ok()?;
        auth_session.authenticate(&mut request).await.ok()?;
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

    /// Like [`Self::request`], adding an `Idempotency-Key` when the server
    /// advertises idempotency keys.
    pub(crate) fn mutation_request<U: IntoUrl>(&self, method: Method, url: U) -> RequestBuilder {
        let request = self.request(method, url);
        match self.idempotency_key_lifetime {
            Some(_) => request.header(IDEMPOTENCY_KEY, Uuid::now_v7().to_string()),
            None => request,
        }
    }

    /// Sends `request` to the Iceberg REST catalog, authenticated by this
    /// client's session.
    pub(crate) async fn query_catalog(
        &self,
        auth_session: &dyn AuthSession,
        mut request: HttpRequest,
    ) -> Result<HttpResponse> {
        // Configured headers are set in `request()`, before authentication.
        auth_session.authenticate(&mut request).await?;
        let mut request = request.into_inner();
        if !self.signs_requests {
            request.headers_mut().extend(self.extra_headers.clone());
        }
        accept_gzip(request.headers_mut());

        let Some(lifetime) = self
            .idempotency_key_lifetime
            .filter(|_| request.headers().contains_key(IDEMPOTENCY_KEY))
        else {
            return HttpResponse::read(self.client.execute(request).await?).await;
        };
        let mut delays = ExponentialBuilder::new()
            .with_min_delay(Duration::from_secs(1))
            .with_max_delay(Duration::from_secs(64))
            .with_max_times(5)
            .with_jitter()
            .with_total_delay(Some(lifetime))
            .build();
        loop {
            let attempt = request.try_clone().ok_or_else(|| {
                Error::new(
                    ErrorKind::Unexpected,
                    "Cannot retry a request with a streaming body",
                )
            })?;
            let result = self.client.execute(attempt).await;
            let retryable = match &result {
                Ok(response) => RETRYABLE_STATUSES.contains(&response.status()),
                Err(e) => e.is_connect() || e.is_timeout(),
            };
            match delays.next() {
                Some(delay) if retryable => tokio::time::sleep(delay).await,
                _ => return HttpResponse::read(result?).await,
            }
        }
    }

    /// Returns whether header redaction is disabled for this client.
    pub(crate) fn disable_header_redaction(&self) -> bool {
        self.disable_header_redaction
    }
}

/// Asks for a gzip-compressed response unless the caller already chose an encoding.
fn accept_gzip(headers: &mut HeaderMap) {
    headers
        .entry(reqwest::header::ACCEPT_ENCODING)
        .or_insert(reqwest::header::HeaderValue::from_static("gzip"));
}

/// Parses an ISO-8601 duration of days and time, e.g. `PT30M` or `P1DT12H`.
fn parse_iso8601_duration(s: &str) -> Option<Duration> {
    let s = s.strip_prefix('P')?;
    let (days, time) = s.split_once('T').unwrap_or((s, ""));
    let mut secs = 0.0;
    for (part, units) in [(days, "D"), (time, "HMS")] {
        let mut rest = part;
        for unit in units.chars() {
            if let Some((value, tail)) = rest.split_once(unit) {
                let scale = match unit {
                    'D' => 86_400.0,
                    'H' => 3_600.0,
                    'M' => 60.0,
                    _ => 1.0,
                };
                secs += value.parse::<f64>().ok()? * scale;
                rest = tail;
            }
        }
        if !rest.is_empty() {
            return None;
        }
    }
    Duration::try_from_secs_f64(secs)
        .ok()
        .filter(|d| !d.is_zero())
}

/// Deserializes a catalog response into the given [`DeserializeOwned`] type.
///
/// Returns an error if unable to parse the response bytes.
pub(crate) fn deserialize_catalog_response<R: DeserializeOwned>(
    response: HttpResponse,
) -> Result<R> {
    serde_json::from_slice::<R>(response.body()).map_err(response_parse_error)
}

/// Returns the error for a successful response whose body failed to parse.
///
/// The body is left out of the error because it may carry credentials, such
/// as the storage credentials a `loadTable` response vends or the token a
/// token endpoint issues, and redacting them by key name can't be made
/// complete.
pub(crate) fn response_parse_error(source: serde_json::Error) -> Error {
    Error::new(
        ErrorKind::Unexpected,
        "Failed to parse response from rest catalog server; the body is omitted because it may contain credentials",
    )
    .with_source(source)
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
    err.with_context("json", String::from_utf8_lossy(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::RestCatalogTestFixture;

    #[test]
    fn test_parse_iso8601_duration() {
        assert_eq!(
            parse_iso8601_duration("PT30M"),
            Some(Duration::from_secs(1_800))
        );
        assert_eq!(
            parse_iso8601_duration("P1DT2H0.5S"),
            Some(Duration::from_secs_f64(93_600.5))
        );
        for invalid in ["", "30M", "PT", "PT0S", "PT-5M", "P1W", "PT5X"] {
            assert_eq!(parse_iso8601_duration(invalid), None, "{invalid}");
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
        let err = RestCatalogTestFixture::builder()
            .uri(url.clone())
            .build()
            .http_client()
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

        let response = RestCatalogTestFixture::builder()
            .uri(server.url())
            .build()
            .http_client()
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
            StatusCode::IM_A_TEAPOT,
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

    #[tokio::test]
    async fn test_post_form_is_never_authenticated() {
        // A token request carries no authentication, not even a
        // user-configured `header.authorization` meant for the catalog.
        let mut server = mockito::Server::new_async().await;
        let mock = server
            .mock("POST", "/token")
            .match_header("authorization", mockito::Matcher::Missing)
            .with_status(200)
            .create_async()
            .await;

        RestCatalogTestFixture::builder()
            .uri(server.url())
            .props(HashMap::from([(
                "header.authorization".to_string(),
                "Basic xyz".to_string(),
            )]))
            .build()
            .http_client()
            .unwrap()
            .post_form(
                &format!("{}/token", server.url()),
                &HeaderMap::new(),
                &HashMap::new(),
            )
            .await
            .unwrap();

        mock.assert_async().await;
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
        let config = RestCatalogTestFixture::builder()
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
        let client = config.http_client().unwrap();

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
