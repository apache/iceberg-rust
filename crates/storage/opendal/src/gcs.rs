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
    GCS_ALLOW_ANONYMOUS, GCS_CREDENTIALS_JSON, GCS_DELETE_BATCH_SIZE, GCS_DISABLE_CONFIG_LOAD,
    GCS_DISABLE_VM_METADATA, GCS_NO_AUTH, GCS_SERVICE_HOST, GCS_TOKEN,
};
use iceberg::{Error, ErrorKind, Result};
use opendal::Operator;
use opendal::services::GcsConfig;
use url::Url;

use crate::parse_delete_batch_size;
use crate::utils::{from_opendal_error, is_truthy};

/// Java reads this property as an `int`, so a larger value fails there.
const DELETE_BATCH_SIZE_MAX: usize = i32::MAX as usize;

/// Parse iceberg props to the most paths one GCS bulk delete carries.
pub(crate) fn gcs_delete_batch_size_parse(m: &HashMap<String, String>) -> Result<usize> {
    parse_delete_batch_size(m, GCS_DELETE_BATCH_SIZE, DELETE_BATCH_SIZE_MAX)
}

/// Parse iceberg properties to [`GcsConfig`].
pub(crate) fn gcs_config_parse(mut m: HashMap<String, String>) -> Result<GcsConfig> {
    let mut cfg = GcsConfig::default();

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
    use std::collections::HashMap;

    use iceberg::io::GCS_DELETE_BATCH_SIZE;

    use super::gcs_delete_batch_size_parse;

    #[test]
    fn gcs_delete_batch_size_parse_accepts_up_to_java_int_max() {
        let parse = |value: &str| {
            gcs_delete_batch_size_parse(&HashMap::from([(
                GCS_DELETE_BATCH_SIZE.to_string(),
                value.to_string(),
            )]))
        };

        assert_eq!(gcs_delete_batch_size_parse(&HashMap::new()).unwrap(), 1000);
        assert_eq!(parse("2000").unwrap(), 2000);
        assert_eq!(parse(&i32::MAX.to_string()).unwrap(), 2_147_483_647);
        for invalid in ["0", "2147483648", "abc"] {
            let err = parse(invalid).unwrap_err().to_string();
            assert!(
                err.contains(&format!("Invalid {GCS_DELETE_BATCH_SIZE}: {invalid}")),
                "{err}"
            );
        }
    }
}
