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

use async_trait::async_trait;
use aws_sdk_kms::Client;
use aws_sdk_kms::primitives::Blob;
use aws_sdk_kms::types::{DataKeySpec, EncryptionAlgorithmSpec};
use iceberg::encryption::{GeneratedKey, KeyManagementClient, SensitiveBytes};
use iceberg::{Error, ErrorKind, Result};

/// Manages Iceberg encryption keys using a configured AWS KMS client.
#[derive(Debug, Clone)]
pub struct AwsKeyManagementClient {
    client: Client,
}

impl AwsKeyManagementClient {
    /// Uses the client's credentials, endpoint, transport, retries, and timeouts.
    pub fn new(client: Client) -> Self {
        Self { client }
    }
}

#[async_trait]
impl KeyManagementClient for AwsKeyManagementClient {
    async fn wrap_key(&self, key: &[u8], wrapping_key_id: &str) -> Result<Vec<u8>> {
        let result = self
            .client
            .encrypt()
            .key_id(wrapping_key_id)
            .encryption_algorithm(EncryptionAlgorithmSpec::SymmetricDefault)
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
            .encryption_algorithm(EncryptionAlgorithmSpec::SymmetricDefault)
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
            .key_spec(DataKeySpec::Aes256)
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

#[cfg(test)]
mod tests;
