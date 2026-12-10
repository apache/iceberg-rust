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

//! The response type REST catalog requests come back as.

use std::fmt::{Debug, Formatter};
use std::io::Read;

use flate2::read::GzDecoder;
use http::header::{CONTENT_ENCODING, CONTENT_LENGTH};
use http::{HeaderMap, StatusCode};
use iceberg::{Error, ErrorKind, Result};
use reqwest::Response;

use crate::client::format_headers_redacted;

/// A REST catalog response, read into memory.
///
/// The counterpart of [`HttpRequest`](crate::HttpRequest): it keeps the
/// concrete client type inside [`HttpClient`](crate::HttpClient) so callers
/// work with the stable `http` crate types instead. Catalog responses are
/// small JSON documents that every caller reads in full, so the body is
/// buffered rather than streamed.
#[derive(Clone)]
pub struct HttpResponse {
    status: StatusCode,
    headers: HeaderMap,
    body: Vec<u8>,
}

impl Debug for HttpResponse {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        // A token exchange answers with a credential in the body, and headers
        // may carry `set-cookie`, so both are held back.
        f.debug_struct("HttpResponse")
            .field("status", &self.status)
            // Always redacted: a response carries no config, and the
            // `disable-header-redaction` escape hatch is for the request side.
            .field("headers", &format_headers_redacted(&self.headers, false))
            .field("body", &format_args!("{} bytes", self.body.len()))
            .finish()
    }
}

impl HttpResponse {
    /// Reads `response` into memory, decompressing a `Content-Encoding: gzip`
    /// body and removing its `Content-Encoding` and `Content-Length` headers,
    /// as reqwest does when its `gzip` feature decodes the body first. Headers
    /// therefore describe the returned body in every build.
    pub(crate) async fn read(response: Response) -> Result<Self> {
        let status = response.status();
        let mut headers = response.headers().clone();
        // `bytes()` builds its error without a URL, so keep the one the
        // response came from.
        let url = response.url().clone();
        let bytes = response.bytes().await.map_err(|err| err.with_url(url))?;
        let body = if is_gzip(&headers) && !bytes.is_empty() {
            headers.remove(CONTENT_ENCODING);
            headers.remove(CONTENT_LENGTH);
            gunzip(&bytes)?
        } else {
            bytes.to_vec()
        };
        Ok(Self {
            status,
            headers,
            body,
        })
    }

    /// Builds a response, e.g. to unit-test code that consumes one.
    pub fn new(status: StatusCode, headers: HeaderMap, body: Vec<u8>) -> Self {
        Self {
            status,
            headers,
            body,
        }
    }

    /// The response status.
    pub fn status(&self) -> StatusCode {
        self.status
    }

    /// The response headers.
    pub fn headers(&self) -> &HeaderMap {
        &self.headers
    }

    /// The response body.
    pub fn body(&self) -> &[u8] {
        &self.body
    }
}

fn is_gzip(headers: &HeaderMap) -> bool {
    headers
        .get(CONTENT_ENCODING)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.trim().eq_ignore_ascii_case("gzip"))
}

fn gunzip(body: &[u8]) -> Result<Vec<u8>> {
    let mut decompressed = Vec::new();
    GzDecoder::new(body)
        .read_to_end(&mut decompressed)
        .map_err(|e| {
            Error::new(
                ErrorKind::Unexpected,
                "Failed to decompress gzip response from rest catalog server",
            )
            .with_source(e)
        })?;
    Ok(decompressed)
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use flate2::Compression;
    use flate2::write::GzEncoder;
    use http::header::CONTENT_TYPE;

    use super::*;

    #[test]
    fn test_debug_holds_back_secrets() {
        // The body of a token exchange is a credential, and `set-cookie` is
        // redacted everywhere else in this crate.
        let mut headers = HeaderMap::new();
        headers.insert("set-cookie", "session=secret".parse().unwrap());
        headers.insert("content-type", "application/json".parse().unwrap());
        let debug = format!(
            "{:?}",
            HttpResponse::new(
                StatusCode::OK,
                headers,
                br#"{"access_token": "tok"}"#.to_vec()
            )
        );

        assert!(!debug.contains("secret"), "{debug}");
        assert!(!debug.contains("tok"), "{debug}");
        assert!(debug.contains("content-type"), "{debug}");
        assert!(debug.contains("200"), "{debug}");
    }

    #[test]
    fn test_new_exposes_what_it_was_built_from() {
        let mut headers = HeaderMap::new();
        headers.insert("content-type", "application/json".parse().unwrap());
        let response = HttpResponse::new(StatusCode::OK, headers, "{}".as_bytes().to_vec());

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers().get("content-type").unwrap(),
            "application/json"
        );
        assert_eq!(response.body(), b"{}");
    }

    #[tokio::test]
    async fn test_read_decompresses_gzip_body_and_removes_encoding_headers() {
        let body = br#"{"namespaces": []}"#;
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(body).unwrap();
        let gzipped = encoder.finish().unwrap();
        let response = http::Response::builder()
            .header(CONTENT_TYPE, "application/json")
            .header(CONTENT_ENCODING, "gzip")
            .header(CONTENT_LENGTH, gzipped.len())
            .body(gzipped)
            .unwrap();

        let response = HttpResponse::read(response.into()).await.unwrap();

        let mut expected_headers = HeaderMap::new();
        expected_headers.insert(CONTENT_TYPE, "application/json".parse().unwrap());
        assert_eq!(response.headers(), &expected_headers);
        assert_eq!(response.body(), body);
    }

    #[tokio::test]
    async fn test_read_rejects_invalid_gzip_body() {
        let response = http::Response::builder()
            .header(CONTENT_ENCODING, "gzip")
            .body(br#"{"namespaces": []}"#.to_vec())
            .unwrap();

        let err = HttpResponse::read(response.into()).await.unwrap_err();

        assert_eq!(err.kind(), ErrorKind::Unexpected);
    }
}
