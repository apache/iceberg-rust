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

#[tokio::test]
async fn factory_honors_algorithm_and_key_size_with_a_custom_sdk_client() {
    let mut server = Server::new_async().await;
    let decrypt = server
        .mock("POST", "/")
        .match_header("x-amz-target", "TrentService.Decrypt")
        .match_body(Matcher::PartialJson(
            json!({"EncryptionAlgorithm": "RSAES_OAEP_SHA_256"}),
        ))
        .with_body(json!({"Plaintext": STANDARD.encode([42; 16])}).to_string())
        .create_async()
        .await;
    let generate = server
        .mock("POST", "/")
        .match_header("x-amz-target", "TrentService.GenerateDataKey")
        .match_body(Matcher::PartialJson(json!({"KeySpec": "AES_128"})))
        .with_body(
            json!({"Plaintext": STANDARD.encode([42; 16]), "CiphertextBlob": "AQID"}).to_string(),
        )
        .create_async()
        .await;
    let factory = AwsKmsClientFactory::with_client(client(&server).client);
    let kms = factory
        .create_kms_client(&HashMap::from([
            (
                "kms.encryption-algorithm-spec".to_owned(),
                "RSAES_OAEP_SHA_256".to_owned(),
            ),
            ("kms.data-key-spec".to_owned(), "AES_128".to_owned()),
            // The supplied SDK client owns these settings, including credential selection.
            ("kms.endpoint".to_owned(), "http://unused".to_owned()),
            (
                "client.credentials-provider".to_owned(),
                "custom-java-provider".to_owned(),
            ),
        ]))
        .await
        .unwrap();
    assert_eq!(
        kms.unwrap_key(b"ciphertext", "key")
            .await
            .unwrap()
            .as_bytes(),
        &[42; 16]
    );
    let generated = kms.generate_key("key").await.unwrap();
    assert_eq!(
        (generated.key().as_bytes(), generated.wrapped_key()),
        ([42; 16].as_slice(), [1, 2, 3].as_slice())
    );
    decrypt.assert_async().await;
    generate.assert_async().await;
}

#[tokio::test]
async fn factory_rejects_invalid_properties() {
    for (property, value, kind) in [
        (
            "kms.encryption-algorithm-spec",
            "invalid",
            ErrorKind::DataInvalid,
        ),
        ("kms.data-key-spec", "invalid", ErrorKind::DataInvalid),
        (
            "client.factory",
            "custom-java-factory",
            ErrorKind::FeatureUnsupported,
        ),
        (
            "client.credentials-provider",
            "custom-java-provider",
            ErrorKind::FeatureUnsupported,
        ),
    ] {
        let error = AwsKmsClientFactory::default()
            .create_kms_client(&HashMap::from([(property.to_owned(), value.to_owned())]))
            .await
            .unwrap_err();
        assert_eq!(error.kind(), kind);
    }
}

#[test]
fn default_factory_uses_sdk_credentials_and_region_configuration() {
    let mut server = Server::new();
    let requests = ["us-east-1", "eu-west-1"].map(|region| {
        server
            .mock("POST", "/")
            .match_header("x-amz-target", "TrentService.Decrypt")
            .match_header("x-amz-security-token", "test-session")
            .match_header(
                "authorization",
                Matcher::Regex(format!(
                    "Credential=test-access/.*/{region}/kms/aws4_request"
                )),
            )
            .with_body(json!({"Plaintext": "AQID"}).to_string())
            .expect(1)
            .create()
    });
    // Isolate SDK environment configuration from the other tests and the invoking user's profile.
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "tests::default_factory_child",
            "--ignored",
            "--nocapture",
        ])
        .env("ICEBERG_TEST_KMS_ENDPOINT", server.url())
        .env("AWS_ACCESS_KEY_ID", "test-access")
        .env("AWS_SECRET_ACCESS_KEY", "test-secret")
        .env("AWS_SESSION_TOKEN", "test-session")
        .env("AWS_REGION", "us-east-1")
        .env("AWS_EC2_METADATA_DISABLED", "true")
        .env("AWS_CONFIG_FILE", "/nonexistent/iceberg-test-aws-config")
        .env(
            "AWS_SHARED_CREDENTIALS_FILE",
            "/nonexistent/iceberg-test-aws-credentials",
        )
        .env_remove("AWS_PROFILE")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    for request in requests {
        request.assert();
    }
}

#[tokio::test]
#[ignore = "invoked in an isolated process by default_factory_uses_sdk_credentials_and_region_configuration"]
async fn default_factory_child() {
    let endpoint = std::env::var("ICEBERG_TEST_KMS_ENDPOINT").unwrap();
    for region in [None, Some("eu-west-1")] {
        let mut properties = HashMap::from([("kms.endpoint".to_owned(), endpoint.clone())]);
        if let Some(region) = region {
            properties.insert("client.region".to_owned(), region.to_owned());
        }
        let kms = AwsKmsClientFactory::default()
            .create_kms_client(&properties)
            .await
            .unwrap();
        assert_eq!(
            kms.unwrap_key(b"wrapped", "key").await.unwrap().as_bytes(),
            &[1, 2, 3]
        );
    }
}
