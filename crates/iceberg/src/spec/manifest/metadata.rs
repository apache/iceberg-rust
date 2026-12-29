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

use typed_builder::TypedBuilder;

use super::{FormatVersion, ManifestContentType, PartitionSpec, Schema};
use crate::error::{Result, invalid_data};
use crate::spec::{PartitionField, SchemaId, SchemaRef, UnboundPartitionSpec};

/// Meta data of a manifest that is stored in the key-value metadata of the Avro file
#[derive(Debug, PartialEq, Clone, Eq, TypedBuilder)]
pub struct ManifestMetadata {
    /// The table schema at the time the manifest
    /// was written
    pub schema: SchemaRef,
    /// ID of the schema used to write the manifest as a string
    pub schema_id: SchemaId,
    /// The partition spec used to write the manifest
    pub partition_spec: PartitionSpec,
    /// Table format version number of the manifest as a string
    pub format_version: FormatVersion,
    /// Type of content files tracked by the manifest: “data” or “deletes”
    pub content: ManifestContentType,
}

impl ManifestMetadata {
    /// Parse from metadata in avro file.
    pub fn parse(meta: &HashMap<String, Vec<u8>>) -> Result<Self> {
        let schema = Arc::new({
            let bs = meta.get("schema").ok_or_else(|| {
                invalid_data!("schema is required in manifest metadata but not found")
            })?;
            serde_json::from_slice::<Schema>(bs).map_err(|err| {
                invalid_data!("Fail to parse schema in manifest metadata").with_source(err)
            })?
        });
        let schema_id: SchemaId = meta
            .get("schema-id")
            .map(|bs| {
                String::from_utf8_lossy(bs).parse().map_err(|err| {
                    invalid_data!("Fail to parse schema id in manifest metadata").with_source(err)
                })
            })
            .transpose()?
            .unwrap_or(schema.schema_id());
        let partition_spec = {
            let fields = {
                let bs = meta.get("partition-spec").ok_or_else(|| {
                    invalid_data!("partition-spec is required in manifest metadata but not found")
                })?;
                serde_json::from_slice::<Vec<PartitionField>>(bs).map_err(|err| {
                    invalid_data!("Fail to parse partition spec in manifest metadata")
                        .with_source(err)
                })?
            };
            let spec_id = meta
                .get("partition-spec-id")
                .map(|bs| {
                    String::from_utf8_lossy(bs).parse().map_err(|err| {
                        invalid_data!("Fail to parse partition spec id in manifest metadata")
                            .with_source(err)
                    })
                })
                .transpose()?
                .unwrap_or(0);
            UnboundPartitionSpec {
                spec_id: Some(spec_id),
                fields: fields.into_iter().map(|f| f.into_unbound()).collect(),
            }
            .bind(schema.clone())?
        };
        let format_version = if let Some(bs) = meta.get("format-version") {
            serde_json::from_slice::<FormatVersion>(bs).map_err(|err| {
                invalid_data!("Fail to parse format version in manifest metadata").with_source(err)
            })?
        } else {
            FormatVersion::V1
        };
        let content = if let Some(v) = meta.get("content") {
            let v = String::from_utf8_lossy(v);
            v.parse()?
        } else {
            ManifestContentType::Data
        };
        Ok(ManifestMetadata {
            schema,
            schema_id,
            partition_spec,
            format_version,
            content,
        })
    }

    /// Get the schema of table at the time manifest was written
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// Get the ID of schema used to write the manifest
    pub fn schema_id(&self) -> SchemaId {
        self.schema_id
    }

    /// Get the partition spec used to write manifest
    pub fn partition_spec(&self) -> &PartitionSpec {
        &self.partition_spec
    }

    /// Get the table format version
    pub fn format_version(&self) -> &FormatVersion {
        &self.format_version
    }

    /// Get the type of content files tracked by manifest
    pub fn content(&self) -> &ManifestContentType {
        &self.content
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    fn metadata_without_schema_id() -> HashMap<String, Vec<u8>> {
        HashMap::from([
            (
                "schema".to_string(),
                br#"{"type":"struct","schema-id":3,"fields":[]}"#.to_vec(),
            ),
            ("partition-spec".to_string(), b"[]".to_vec()),
            ("partition-spec-id".to_string(), b"0".to_vec()),
            ("format-version".to_string(), b"2".to_vec()),
            ("content".to_string(), b"data".to_vec()),
        ])
    }

    #[test]
    fn test_parse_takes_schema_id_from_schema_when_key_is_missing() {
        let metadata = ManifestMetadata::parse(&metadata_without_schema_id()).unwrap();

        assert_eq!(metadata.schema_id(), 3);
    }

    #[test]
    fn test_parse_prefers_schema_id_key_over_schema() {
        let mut meta = metadata_without_schema_id();
        meta.insert("schema-id".to_string(), b"5".to_vec());

        assert_eq!(ManifestMetadata::parse(&meta).unwrap().schema_id(), 5);
    }

    #[rstest]
    #[case::two_time_granularities_of_one_column(
        r#"[{"name":"ts_day","transform":"day","source-id":1,"field-id":1000},
            {"name":"ts_hour","transform":"hour","source-id":1,"field-id":1001}]"#
    )]
    #[case::field_named_after_its_source_column(
        r#"[{"name":"id","transform":"bucket[4]","source-id":2,"field-id":1000}]"#
    )]
    fn test_parse_binds_partition_spec_produced_by_spec_evolution(#[case] fields: &str) {
        let schema = r#"{"type":"struct","schema-id":0,"fields":[
            {"id":1,"name":"ts","required":true,"type":"timestamptz"},
            {"id":2,"name":"id","required":true,"type":"long"}]}"#;
        let meta = HashMap::from([
            ("schema".to_string(), schema.as_bytes().to_vec()),
            ("partition-spec".to_string(), fields.as_bytes().to_vec()),
            ("partition-spec-id".to_string(), b"1".to_vec()),
            ("format-version".to_string(), b"2".to_vec()),
            ("content".to_string(), b"data".to_vec()),
        ]);

        let metadata = ManifestMetadata::parse(&meta).unwrap();

        let expected = ManifestMetadata {
            schema: Arc::new(serde_json::from_str(schema).unwrap()),
            schema_id: 0,
            partition_spec: serde_json::from_str(&format!(r#"{{"spec-id":1,"fields":{fields}}}"#))
                .unwrap(),
            format_version: FormatVersion::V2,
            content: ManifestContentType::Data,
        };
        assert_eq!(metadata, expected);
    }
}
