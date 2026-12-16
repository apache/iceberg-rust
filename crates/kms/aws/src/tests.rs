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

use aws_sdk_kms::config::retry::RetryConfig;
use aws_sdk_kms::config::{BehaviorVersion, Credentials, Region};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use mockito::{Matcher, Server};
use serde_json::json;

use super::*;

fn client(server: &Server) -> AwsKeyManagementClient {
    AwsKeyManagementClient::new(Client::from_conf(
        aws_sdk_kms::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .credentials_provider(Credentials::new(
                "access",
                "secret",
                Some("session".to_owned()),
                None,
                "test",
            ))
            .endpoint_url(server.url())
            .retry_config(RetryConfig::disabled())
            .build(),
    ))
}

#[tokio::test]
async fn wraps_unwraps_and_generates_keys() {
    let mut server = Server::new_async().await;
    let plaintext = [42; 32];
    let wrapped = b"ciphertext";
    let encrypt = server.mock("POST", "/")
        .match_header("x-amz-target", "TrentService.Encrypt")
        .match_header("x-amz-security-token", "session")
        .match_header("authorization", Matcher::Regex("^AWS4-HMAC-SHA256 ".into()))
        .match_body(Matcher::PartialJson(json!({
            "KeyId": "key", "EncryptionAlgorithm": "SYMMETRIC_DEFAULT", "Plaintext": STANDARD.encode(plaintext)
        })))
        .with_body(json!({"CiphertextBlob": STANDARD.encode(wrapped)}).to_string())
        .create_async().await;
    let decrypt = server.mock("POST", "/")
        .match_header("x-amz-target", "TrentService.Decrypt")
        .match_body(Matcher::PartialJson(json!({
            "KeyId": "key", "EncryptionAlgorithm": "SYMMETRIC_DEFAULT", "CiphertextBlob": STANDARD.encode(wrapped)
        })))
        .with_body(json!({"Plaintext": STANDARD.encode(plaintext)}).to_string())
        .create_async().await;
    let generate = server.mock("POST", "/")
        .match_header("x-amz-target", "TrentService.GenerateDataKey")
        .match_body(Matcher::PartialJson(json!({"KeyId": "key", "KeySpec": "AES_256"})))
        .with_body(json!({"Plaintext": STANDARD.encode(plaintext), "CiphertextBlob": STANDARD.encode(wrapped)}).to_string())
        .create_async().await;
    let client = client(&server);
    assert_eq!(client.wrap_key(&plaintext, "key").await.unwrap(), wrapped);
    assert_eq!(
        client.unwrap_key(wrapped, "key").await.unwrap().as_bytes(),
        plaintext
    );
    assert!(client.supports_key_generation());
    let generated = client.generate_key("key").await.unwrap();
    assert_eq!(
        (generated.key().as_bytes(), generated.wrapped_key()),
        (plaintext.as_slice(), wrapped.as_slice())
    );
    encrypt.assert_async().await;
    decrypt.assert_async().await;
    generate.assert_async().await;
}

#[tokio::test]
async fn rejects_missing_key_material() {
    let mut server = Server::new_async().await;
    let response = server
        .mock("POST", "/")
        .with_body("{}")
        .expect(3)
        .create_async()
        .await;
    let client = client(&server);
    assert!(client.wrap_key(&[42; 32], "key").await.is_err());
    assert!(client.unwrap_key(b"ciphertext", "key").await.is_err());
    assert!(client.generate_key("key").await.is_err());
    response.assert_async().await;
}

#[tokio::test]
async fn errors_do_not_expose_key_material() {
    let mut server = Server::new_async().await;
    let response = server
        .mock("POST", "/")
        .with_status(400)
        .with_header("x-amzn-errortype", "AccessDeniedException")
        .with_body(r#"{"message":"secret response"}"#)
        .create_async()
        .await;
    let error = client(&server)
        .unwrap_key(b"secret ciphertext", "secret key id")
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unexpected);
    assert!(!format!("{error:?}").contains("secret"));
    response.assert_async().await;
}
