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
//! Google Cloud Storage properties

use std::collections::HashMap;

use iceberg::io::{
    GCS_ALLOW_ANONYMOUS, GCS_CREDENTIALS_JSON, GCS_DISABLE_CONFIG_LOAD, GCS_DISABLE_VM_METADATA,
    GCS_NO_AUTH, GCS_SERVICE_HOST, GCS_TOKEN, GCS_USER_PROJECT,
};
use iceberg::{Error, ErrorKind, Result};
use opendal::Operator;
use opendal::services::GcsConfig;
use url::Url;

use crate::utils::{from_opendal_error, is_truthy};

/// Parse iceberg properties to [`GcsConfig`].
pub(crate) fn gcs_config_parse(mut m: HashMap<String, String>) -> Result<GcsConfig> {
    let mut cfg = GcsConfig::default();
    cfg.user_project = m.remove(GCS_USER_PROJECT);

    if let Some(cred) = m.remove(GCS_CREDENTIALS_JSON) {
        cfg.credential = Some(cred);
    }

    if let Some(token) = m.remove(GCS_TOKEN) {
        cfg.token = Some(token);
    }

    if let Some(endpoint) = m.remove(GCS_SERVICE_HOST) {
        cfg.endpoint = Some(endpoint);
    }

    if m.remove(GCS_NO_AUTH).is_some() {
        cfg.skip_signature = true;
        cfg.disable_vm_metadata = true;
        cfg.disable_config_load = true;
    }

    if let Some(allow_anonymous) = m.remove(GCS_ALLOW_ANONYMOUS)
        && is_truthy(allow_anonymous.to_lowercase().as_str())
    {
        cfg.skip_signature = true;
    }
    if let Some(disable_ec2_metadata) = m.remove(GCS_DISABLE_VM_METADATA)
        && is_truthy(disable_ec2_metadata.to_lowercase().as_str())
    {
        cfg.disable_vm_metadata = true;
    };
    if let Some(disable_config_load) = m.remove(GCS_DISABLE_CONFIG_LOAD)
        && is_truthy(disable_config_load.to_lowercase().as_str())
    {
        cfg.disable_config_load = true;
    };

    Ok(cfg)
}

/// Build a new OpenDAL [`Operator`] based on a provided [`GcsConfig`].
pub(crate) fn gcs_config_build(cfg: &GcsConfig, path: &str) -> Result<Operator> {
    let url = Url::parse(path)?;
    let bucket = url.host_str().ok_or_else(|| {
        Error::new(
            ErrorKind::DataInvalid,
            format!("Invalid gcs url: {path}, bucket is required"),
        )
    })?;

    let mut cfg = cfg.clone();
    cfg.bucket = bucket.to_string();
    Operator::from_config(cfg).map_err(from_opendal_error)
}

#[cfg(test)]
mod tests {
    use iceberg::io::GCS_PROJECT_ID;
    use rstest::rstest;

    use super::*;

    #[rstest]
    #[case(None)]
    #[case(Some("billing-project"))]
    #[case(Some("123456789"))]
    fn test_user_project_config(#[case] user_project: Option<&str>) {
        let mut properties =
            HashMap::from([(GCS_PROJECT_ID.to_string(), "bucket-project".to_string())]);
        if let Some(project) = user_project {
            properties.insert(GCS_USER_PROJECT.to_string(), project.to_string());
        }
        let config = gcs_config_parse(properties).unwrap();
        let mut expected = GcsConfig::default();
        expected.user_project = user_project.map(str::to_string);
        assert_eq!(config, expected);
    }

    #[rstest]
    #[case("")]
    #[case(" \t\n")]
    fn test_user_project_rejects_blank_values(#[case] project: &str) {
        let config = gcs_config_parse(HashMap::from([
            (GCS_USER_PROJECT.to_string(), project.to_string()),
            (GCS_NO_AUTH.to_string(), "true".to_string()),
        ]))
        .unwrap();
        let error = gcs_config_build(&config, "gs://bucket/object").unwrap_err();
        let source = std::error::Error::source(&error)
            .unwrap()
            .downcast_ref::<opendal::Error>()
            .unwrap();
        assert_eq!(source.kind(), opendal::ErrorKind::ConfigInvalid);
    }

    #[test]
    fn test_gcs_config_without_user_project_deserializes() {
        let config: GcsConfig = serde_json::from_value(serde_json::json!({
            "bucket": "bucket"
        }))
        .unwrap();
        let mut expected = GcsConfig::default();
        expected.bucket = "bucket".to_string();
        assert_eq!(config, expected);
    }
}
