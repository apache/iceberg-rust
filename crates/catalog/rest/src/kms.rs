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
use std::sync::Arc;

use iceberg::encryption::kms::{KeyManagementClient, KmsClientFactory};
use iceberg::{Error, ErrorKind, Result};

pub(crate) async fn create_client(
    factory: Option<&dyn KmsClientFactory>,
    properties: &HashMap<String, String>,
) -> Result<Option<Arc<dyn KeyManagementClient>>> {
    if let Some(factory) = factory {
        return factory.create_kms_client(properties).await.map(Some);
    }
    let kms_type = properties.get("encryption.kms-type");
    let kms_impl = properties.get("encryption.kms-impl");
    let provider = match (kms_type, kms_impl) {
        (None, None) => return Ok(None),
        (Some(_), Some(_)) => {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                "Cannot set both encryption.kms-type and encryption.kms-impl",
            ));
        }
        (Some(kms_type), None) => kms_type.to_ascii_lowercase(),
        (None, Some(kms_impl)) => match kms_impl.as_str() {
            "org.apache.iceberg.aws.AwsKeyManagementClient" => "aws".to_owned(),
            _ => {
                return Err(Error::new(
                    ErrorKind::FeatureUnsupported,
                    "Unsupported encryption.kms-impl; use with_kms_client_factory for a custom KMS client",
                ));
            }
        },
    };
    match provider.as_str() {
        #[cfg(feature = "aws-kms")]
        "aws" => iceberg_kms_aws::AwsKmsClientFactory::default()
            .create_kms_client(properties)
            .await
            .map(Some),
        #[cfg(not(feature = "aws-kms"))]
        "aws" => Err(Error::new(
            ErrorKind::FeatureUnsupported,
            "AWS KMS requires the aws-kms feature or a custom KMS client factory",
        )),
        _ => Err(Error::new(
            ErrorKind::FeatureUnsupported,
            "Unsupported encryption.kms-type; use with_kms_client_factory for a custom KMS client",
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn no_selector_leaves_kms_unconfigured() {
        assert!(
            create_client(None, &HashMap::new())
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn conflicting_selectors_are_rejected() {
        let error = create_client(
            None,
            &HashMap::from([
                ("encryption.kms-type".to_owned(), "aws".to_owned()),
                (
                    "encryption.kms-impl".to_owned(),
                    "org.apache.iceberg.aws.AwsKeyManagementClient".to_owned(),
                ),
            ]),
        )
        .await
        .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::DataInvalid);
    }

    #[tokio::test]
    async fn unsupported_providers_require_a_custom_factory() {
        for (property, value) in [
            ("encryption.kms-type", "azure"),
            ("encryption.kms-type", "gcp"),
            ("encryption.kms-impl", "custom.KmsClient"),
        ] {
            let error = create_client(
                None,
                &HashMap::from([(property.to_owned(), value.to_owned())]),
            )
            .await
            .unwrap_err();
            assert_eq!(error.kind(), ErrorKind::FeatureUnsupported);
        }
    }

    #[tokio::test]
    async fn aws_selection_requires_the_feature_or_custom_factory() {
        for (property, value) in [
            ("encryption.kms-type", "AWS"),
            (
                "encryption.kms-impl",
                "org.apache.iceberg.aws.AwsKeyManagementClient",
            ),
        ] {
            let result = create_client(
                None,
                &HashMap::from([
                    (property.to_owned(), value.to_owned()),
                    ("client.region".to_owned(), "us-east-1".to_owned()),
                ]),
            )
            .await;
            #[cfg(feature = "aws-kms")]
            assert!(result.unwrap().unwrap().supports_key_generation());
            #[cfg(not(feature = "aws-kms"))]
            assert_eq!(result.unwrap_err().kind(), ErrorKind::FeatureUnsupported);
        }
    }
}
