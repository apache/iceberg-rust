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
use std::sync::atomic::{AtomicUsize, Ordering};

use aws_config::{BehaviorVersion, Region, SdkConfig};
use aws_sdk_s3tables::config::interceptors::{
    BeforeTransmitInterceptorContextRef, FinalizerInterceptorContextRef,
};
use aws_sdk_s3tables::config::{ConfigBag, Credentials, Intercept, RuntimeComponents};
use aws_sdk_s3tables::error::BoxError;
use iceberg::table::Table;

/// Property aws profile name
pub const AWS_PROFILE_NAME: &str = "profile_name";
/// Property aws region
pub const AWS_REGION_NAME: &str = "region_name";
/// Property aws access key
pub const AWS_ACCESS_KEY_ID: &str = "aws_access_key_id";
/// Property aws secret access key
pub const AWS_SECRET_ACCESS_KEY: &str = "aws_secret_access_key";
/// Property aws session token
pub const AWS_SESSION_TOKEN: &str = "aws_session_token";

/// Creates an aws sdk configuration based on
/// provided properties and an optional endpoint URL.
pub(crate) async fn create_sdk_config(
    properties: &HashMap<String, String>,
    endpoint_url: Option<String>,
) -> SdkConfig {
    let mut config = aws_config::defaults(BehaviorVersion::latest());

    if let Some(endpoint_url) = endpoint_url {
        config = config.endpoint_url(endpoint_url);
    }

    if let (Some(access_key), Some(secret_key)) = (
        properties.get(AWS_ACCESS_KEY_ID),
        properties.get(AWS_SECRET_ACCESS_KEY),
    ) {
        let session_token = properties.get(AWS_SESSION_TOKEN).cloned();
        let credentials_provider =
            Credentials::new(access_key, secret_key, session_token, None, "properties");

        config = config.credentials_provider(credentials_provider)
    };

    if let Some(profile_name) = properties.get(AWS_PROFILE_NAME) {
        config = config.profile_name(profile_name);
    }

    if let Some(region_name) = properties.get(AWS_REGION_NAME) {
        let region = Region::new(region_name.clone());
        config = config.region(region);
    }

    config.load().await
}

/// Tracks whether the service rejected every attempt the SDK made for one
/// request.
///
/// A client error (4xx) proves an attempt was not applied. An attempt that
/// ended any other way, such as a timeout, a lost connection or a server
/// error, may have been applied.
#[derive(Clone, Debug, Default)]
pub(crate) struct AttemptTracker {
    unrejected: Arc<AtomicUsize>,
}

impl AttemptTracker {
    pub(crate) fn all_rejected(&self) -> bool {
        self.unrejected.load(Ordering::SeqCst) == 0
    }
}

impl Intercept for AttemptTracker {
    fn name(&self) -> &'static str {
        "IcebergS3TablesAttemptTracker"
    }

    fn read_before_attempt(
        &self,
        _context: &BeforeTransmitInterceptorContextRef<'_>,
        _runtime_components: &RuntimeComponents,
        _cfg: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        self.unrejected.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    // Not called for an attempt that times out, which leaves it unrejected.
    fn read_after_attempt(
        &self,
        context: &FinalizerInterceptorContextRef<'_>,
        _runtime_components: &RuntimeComponents,
        _cfg: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        if context
            .response()
            .is_some_and(|response| response.status().is_client_error())
        {
            self.unrejected.fetch_sub(1, Ordering::SeqCst);
        }
        Ok(())
    }
}

/// Whether `table` is at `metadata_location`, or was at it before a later
/// commit, according to its metadata log.
pub(crate) fn has_metadata_location(table: &Table, metadata_location: &str) -> bool {
    table.metadata_location() == Some(metadata_location)
        || table
            .metadata()
            .metadata_log()
            .iter()
            .any(|entry| entry.metadata_file == metadata_location)
}

#[cfg(test)]
mod tests {
    use iceberg::io::FileIO;
    use iceberg::spec::{Schema, TableMetadataBuilder};
    use iceberg::{MetadataLocation, Runtime, TableCreation, TableIdent};

    use super::*;

    #[tokio::test]
    async fn test_has_metadata_location() -> iceberg::Result<()> {
        let creation = TableCreation::builder()
            .name("my_table".to_string())
            .location("my_location".to_string())
            .schema(Schema::builder().build()?)
            .build();
        let metadata = TableMetadataBuilder::from_table_creation(creation)?
            .build()?
            .metadata;
        let previous = MetadataLocation::try_new_with_metadata(&metadata)?;
        let current = previous.with_next_version();
        let metadata =
            TableMetadataBuilder::new_from_metadata(metadata, Some(previous.to_string()))
                .set_properties(HashMap::from([("key".to_string(), "value".to_string())]))?
                .build()?
                .metadata;
        let table = Table::builder()
            .identifier(TableIdent::from_strs(["db", "my_table"])?)
            .metadata(metadata)
            .metadata_location(current.to_string())
            .file_io(FileIO::new_with_memory())
            .runtime(Runtime::current())
            .build()?;

        let found = [&current, &previous, &current.with_next_version()]
            .map(|location| has_metadata_location(&table, &location.to_string()));

        assert_eq!(found, [true, true, false]);
        Ok(())
    }

    #[tokio::test]
    async fn test_config_with_custom_endpoint() {
        let properties = HashMap::new();
        let endpoint_url = "http://localhost:5001";

        let sdk_config = create_sdk_config(&properties, Some(endpoint_url.to_string())).await;

        let result = sdk_config.endpoint_url().unwrap();

        assert_eq!(result, endpoint_url);
    }
}
