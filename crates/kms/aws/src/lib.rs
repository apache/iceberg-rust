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

//! AWS KMS key management for encrypted Iceberg tables.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use aws_config::BehaviorVersion;
use aws_sdk_kms::Client;
use aws_sdk_kms::config::Region;
use aws_sdk_kms::primitives::Blob;
use aws_sdk_kms::types::{DataKeySpec, EncryptionAlgorithmSpec};
use iceberg::encryption::kms::KmsClientFactory;
use iceberg::encryption::{GeneratedKey, KeyManagementClient, SensitiveBytes};
use iceberg::{Error, ErrorKind, Result};

/// Manages Iceberg encryption keys using a configured AWS KMS client.
#[derive(Debug, Clone)]
pub struct AwsKeyManagementClient {
    client: Client,
    encryption_algorithm: EncryptionAlgorithmSpec,
    data_key_spec: DataKeySpec,
}

impl AwsKeyManagementClient {
    /// Uses the client's credentials, endpoint, transport, retries, and timeouts.
    pub fn new(client: Client) -> Self {
        Self {
            client,
            encryption_algorithm: EncryptionAlgorithmSpec::SymmetricDefault,
            data_key_spec: DataKeySpec::Aes256,
        }
    }
}

#[async_trait]
impl KeyManagementClient for AwsKeyManagementClient {
    async fn wrap_key(&self, key: &[u8], wrapping_key_id: &str) -> Result<Vec<u8>> {
        let result = self
            .client
            .encrypt()
            .key_id(wrapping_key_id)
            .encryption_algorithm(self.encryption_algorithm.clone())
            .plaintext(Blob::new(key))
            .send()
            .await
            .map_err(|_| Error::new(ErrorKind::Unexpected, "AWS KMS encryption failed"))?;
        result.ciphertext_blob.map(Blob::into_inner).ok_or_else(|| {
            Error::new(
                ErrorKind::DataInvalid,
                "AWS KMS response omitted ciphertext",
            )
        })
    }

    async fn unwrap_key(
        &self,
        wrapped_key: &[u8],
        wrapping_key_id: &str,
    ) -> Result<SensitiveBytes> {
        let result = self
            .client
            .decrypt()
            .key_id(wrapping_key_id)
            .encryption_algorithm(self.encryption_algorithm.clone())
            .ciphertext_blob(Blob::new(wrapped_key))
            .send()
            .await
            .map_err(|_| Error::new(ErrorKind::Unexpected, "AWS KMS decryption failed"))?;
        result
            .plaintext
            .map(|key| SensitiveBytes::new(key.into_inner()))
            .ok_or_else(|| Error::new(ErrorKind::DataInvalid, "AWS KMS response omitted plaintext"))
    }

    fn supports_key_generation(&self) -> bool {
        true
    }

    async fn generate_key(&self, wrapping_key_id: &str) -> Result<GeneratedKey> {
        let result = self
            .client
            .generate_data_key()
            .key_id(wrapping_key_id)
            .key_spec(self.data_key_spec.clone())
            .send()
            .await
            .map_err(|_| Error::new(ErrorKind::Unexpected, "AWS KMS key generation failed"))?;
        let plaintext = result
            .plaintext
            .map(|key| SensitiveBytes::new(key.into_inner()))
            .ok_or_else(|| {
                Error::new(ErrorKind::DataInvalid, "AWS KMS response omitted plaintext")
            })?;
        let ciphertext = result.ciphertext_blob.ok_or_else(|| {
            Error::new(
                ErrorKind::DataInvalid,
                "AWS KMS response omitted ciphertext",
            )
        })?;
        Ok(GeneratedKey::new(plaintext, ciphertext.into_inner()))
    }
}

/// Creates AWS KMS clients from Iceberg catalog properties and the SDK's default configuration.
#[derive(Debug, Clone, Default)]
pub struct AwsKmsClientFactory {
    client: Option<Client>,
}

impl AwsKmsClientFactory {
    /// Overrides SDK client configuration while retaining Iceberg's algorithm and key-size properties.
    pub fn with_client(client: Client) -> Self {
        Self {
            client: Some(client),
        }
    }
}

#[async_trait]
impl KmsClientFactory for AwsKmsClientFactory {
    async fn create_kms_client(
        &self,
        properties: &HashMap<String, String>,
    ) -> Result<Arc<dyn KeyManagementClient>> {
        let encryption_algorithm = EncryptionAlgorithmSpec::try_parse(
            properties
                .get("kms.encryption-algorithm-spec")
                .map(String::as_str)
                .unwrap_or("SYMMETRIC_DEFAULT"),
        )
        .map_err(|_| {
            Error::new(
                ErrorKind::DataInvalid,
                "Invalid kms.encryption-algorithm-spec",
            )
        })?;
        let data_key_spec = DataKeySpec::try_parse(
            properties
                .get("kms.data-key-spec")
                .map(String::as_str)
                .unwrap_or("AES_256"),
        )
        .map_err(|_| Error::new(ErrorKind::DataInvalid, "Invalid kms.data-key-spec"))?;
        let client = match &self.client {
            Some(client) => client.clone(),
            None => {
                if properties.contains_key("client.factory")
                    || properties.contains_key("client.credentials-provider")
                {
                    return Err(Error::new(
                        ErrorKind::FeatureUnsupported,
                        "Java AWS client factories and credential providers require a custom Rust AWS client",
                    ));
                }
                let mut loader = aws_config::defaults(BehaviorVersion::latest());
                if let Some(region) = properties.get("client.region") {
                    loader = loader.region(Region::new(region.clone()));
                }
                let mut builder = aws_sdk_kms::config::Builder::from(&loader.load().await);
                if let Some(endpoint) = properties.get("kms.endpoint") {
                    builder = builder.endpoint_url(endpoint);
                }
                Client::from_conf(builder.build())
            }
        };
        Ok(Arc::new(AwsKeyManagementClient {
            client,
            encryption_algorithm,
            data_key_spec,
        }))
    }
}

#[cfg(test)]
mod tests;
