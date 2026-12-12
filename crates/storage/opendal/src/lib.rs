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

//! OpenDAL-based storage implementation for Apache Iceberg.
//!
//! This crate provides [`OpenDalStorage`] and [`OpenDalStorageFactory`],
//! which implement the [`Storage`] and
//! [`StorageFactory`] traits from the `iceberg` crate
//! using [OpenDAL](https://opendal.apache.org/) as the backend.

mod utils;

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use cfg_if::cfg_if;
use futures::StreamExt;
use futures::stream::BoxStream;
use iceberg::io::{
    FileMetadata, FileRead, FileWrite, InputFile, OutputFile, Storage, StorageConfig,
    StorageFactory,
};
use iceberg::{Error, ErrorKind, Result};
use iceberg_property_macro::Properties;
use opendal::Operator;
use opendal::layers::{RetryLayer, TimeoutLayer};
use opendal::options::WriteOptions;
use prefixed::{DELETE_BATCH_SIZE, PrefixedStorage};
use serde::{Deserialize, Serialize};
use utils::from_opendal_error;

cfg_if! {
    if #[cfg(feature = "opendal-azdls")] {
        mod azdls;
        use azdls::*;
        use opendal::services::AzdlsConfig;
    }
}

cfg_if! {
    if #[cfg(feature = "opendal-hf")] {
        mod hf;
        use hf::*;
        use opendal::services::HfConfig;
    }
}

cfg_if! {
    if #[cfg(feature = "opendal-fs")] {
        mod fs;
        use fs::*;
    }
}

cfg_if! {
    if #[cfg(feature = "opendal-gcs")] {
        mod gcs;
        use gcs::*;
        use opendal::services::GcsConfig;
    }
}

cfg_if! {
    if #[cfg(feature = "opendal-hdfs-native")] {
        mod hdfs_native;
        use hdfs_native::*;
        pub use hdfs_native::HdfsNativeStorage;
    }
}

cfg_if! {
    if #[cfg(feature = "opendal-memory")] {
        mod memory;
        use memory::*;
    }
}

cfg_if! {
    if #[cfg(feature = "opendal-oss")] {
        mod oss;
        use opendal::services::OssConfig;
        use oss::*;
    }
}

cfg_if! {
    if #[cfg(feature = "opendal-s3")] {
        mod s3;
        use opendal::services::S3Config;
        pub use s3::*;
    }
}

mod prefixed;
mod resolving;
pub use resolving::{OpenDalResolvingStorage, OpenDalResolvingStorageFactory};

/// Timeout in milliseconds for each IO call on a reader, writer, lister or deleter, applied per
/// retry attempt via OpenDAL's `TimeoutLayer::with_io_timeout`. Defaults to 10 seconds.
///
/// OpenDAL's separate `timeout`, which bounds whole control operations such as `stat`, is not
/// affected and stays at its 60-second default.
pub const OPENDAL_IO_TIMEOUT_MS: &str = "opendal.io-timeout-ms";

/// Number of times to retry a failed operation on any backend, `0` to disable retrying. Unset keeps
/// OpenDAL's default. For S3, [`S3_RETRY_NUM_RETRIES`](iceberg::io::S3_RETRY_NUM_RETRIES) takes precedence.
pub const OPENDAL_RETRY_NUM_RETRIES: &str = "opendal.retry.num-retries";

/// Minimum wait in milliseconds before retrying a failed operation on any backend. Unset keeps
/// OpenDAL's default. For S3, [`S3_RETRY_MIN_WAIT_MS`](iceberg::io::S3_RETRY_MIN_WAIT_MS) takes precedence.
pub const OPENDAL_RETRY_MIN_WAIT_MS: &str = "opendal.retry.min-wait-ms";

/// Maximum wait in milliseconds between two retries on any backend. Unset keeps OpenDAL's default.
/// For S3, [`S3_RETRY_MAX_WAIT_MS`](iceberg::io::S3_RETRY_MAX_WAIT_MS) takes precedence.
pub const OPENDAL_RETRY_MAX_WAIT_MS: &str = "opendal.retry.max-wait-ms";

/// Matches OpenDAL's `TimeoutLayer` default.
const DEFAULT_IO_TIMEOUT_MS: NonZeroU64 = NonZeroU64::new(10_000).unwrap();

/// Backend-independent client settings shared by every [`OpenDalStorage`] variant.
#[derive(Clone, Debug, Properties, Serialize, Deserialize)]
#[serde(default)]
pub struct OpenDalClientConfig {
    /// IO timeout in milliseconds.
    #[property(
        key = OPENDAL_IO_TIMEOUT_MS,
        default = DEFAULT_IO_TIMEOUT_MS,
        parse_with = parse_positive_ms
    )]
    io_timeout_ms: NonZeroU64,
    /// Retries on any backend.
    #[property(key = OPENDAL_RETRY_NUM_RETRIES, default = None)]
    retry_num_retries: Option<usize>,
    /// Delay before the first retry on any backend in milliseconds.
    #[property(
        key = OPENDAL_RETRY_MIN_WAIT_MS,
        default = None,
        parse_with = parse_positive_ms
    )]
    retry_min_wait_ms: Option<NonZeroU64>,
    /// Upper bound of the delay between two retries on any backend in milliseconds.
    #[property(
        key = OPENDAL_RETRY_MAX_WAIT_MS,
        default = None,
        parse_with = parse_positive_ms
    )]
    retry_max_wait_ms: Option<NonZeroU64>,
}

impl Default for OpenDalClientConfig {
    fn default() -> Self {
        Self {
            io_timeout_ms: DEFAULT_IO_TIMEOUT_MS,
            retry_num_retries: None,
            retry_min_wait_ms: None,
            retry_max_wait_ms: None,
        }
    }
}

impl OpenDalClientConfig {
    pub(crate) fn io_timeout(&self) -> Duration {
        Duration::from_millis(self.io_timeout_ms.get())
    }

    /// The retry policy, with jitter; OpenDAL's default when no key is set.
    pub(crate) fn retry_layer(&self) -> RetryLayer {
        let mut layer = RetryLayer::new();
        if self.retry_num_retries.is_none()
            && self.retry_min_wait_ms.is_none()
            && self.retry_max_wait_ms.is_none()
        {
            return layer;
        }
        if let Some(times) = self.retry_num_retries {
            layer = layer.with_max_times(times);
        }
        if let Some(ms) = self.retry_min_wait_ms {
            layer = layer.with_min_delay(Duration::from_millis(ms.get()));
        }
        if let Some(ms) = self.retry_max_wait_ms {
            layer = layer.with_max_delay(Duration::from_millis(ms.get()));
        }
        layer.with_jitter()
    }
}

fn parse_positive_ms(value: &str) -> Result<NonZeroU64> {
    value.parse().map_err(|error| {
        Error::new(
            ErrorKind::DataInvalid,
            "Expected a positive integer number of milliseconds",
        )
        .with_context("value", format!("{value:?}"))
        .with_source(error)
    })
}

/// Reads the delete batch size at `key`, from 1 to `max`, or the default when unset.
#[cfg(any(feature = "opendal-s3", feature = "opendal-gcs"))]
fn parse_delete_batch_size(
    props: &HashMap<String, String>,
    key: &str,
    max: usize,
) -> Result<usize> {
    let Some(value) = props.get(key) else {
        return Ok(DELETE_BATCH_SIZE);
    };
    value
        .parse()
        .ok()
        .filter(|size| (1..=max).contains(size))
        .ok_or_else(|| {
            Error::new(
                ErrorKind::DataInvalid,
                format!("Invalid {key}: {value}, expected an integer from 1 to {max}"),
            )
        })
}

#[cfg(any(feature = "opendal-s3", feature = "opendal-gcs"))]
fn default_delete_batch_size() -> usize {
    DELETE_BATCH_SIZE
}

/// OpenDAL-based storage factory.
///
/// Maps scheme to the corresponding OpenDalStorage storage variant.
/// Use this factory with `FileIOBuilder::new(factory)` to create FileIO instances.
///
/// Supports [storage credentials](iceberg::io::StorageConfig::storage_credentials).
///
/// # Serialization
///
/// The receiving binary must enable the feature corresponding to the serialized backend variant.
/// For example, deserializing `OpenDalStorageFactory::S3` requires the `opendal-s3` feature.
///
/// Serialization fails when the `OpenDalStorageFactory::S3` variant contains a custom AWS
/// credential loader because the loader holds process-local state that cannot be reconstructed in
/// another process. Construct the factory without a custom loader before serializing it.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum OpenDalStorageFactory {
    /// Memory storage factory.
    #[cfg(feature = "opendal-memory")]
    Memory,
    /// Local filesystem storage factory.
    #[cfg(feature = "opendal-fs")]
    Fs,
    /// S3 storage factory.
    #[cfg(feature = "opendal-s3")]
    S3 {
        /// Custom AWS credential loader.
        #[serde(
            skip_deserializing,
            skip_serializing_if = "Option::is_none",
            serialize_with = "serialize_custom_credential_loader"
        )]
        customized_credential_load: Option<CustomAwsCredentialLoader>,
    },
    /// GCS storage factory.
    #[cfg(feature = "opendal-gcs")]
    Gcs,
    /// HDFS storage factory.
    #[cfg(feature = "opendal-hdfs-native")]
    HdfsNative,
    /// OSS storage factory.
    #[cfg(feature = "opendal-oss")]
    Oss,
    /// Azure Data Lake Storage factory.
    #[cfg(feature = "opendal-azdls")]
    Azdls,
    /// HuggingFace Hub storage factory.
    #[cfg(feature = "opendal-hf")]
    Hf,
}

#[cfg(feature = "opendal-s3")]
pub(crate) fn serialize_custom_credential_loader<S>(
    _loader: &Option<CustomAwsCredentialLoader>,
    _serializer: S,
) -> std::result::Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    Err(serde::ser::Error::custom(
        "custom AWS credential loaders cannot be serialized",
    ))
}

#[typetag::serde(name = "OpenDalStorageFactory")]
impl StorageFactory for OpenDalStorageFactory {
    fn build(&self, config: &StorageConfig) -> Result<Arc<dyn Storage>> {
        PrefixedStorage::build(config, |config| self.build_storage(config))
    }
}

impl OpenDalStorageFactory {
    #[allow(unused_variables)]
    fn build_storage(&self, config: &StorageConfig) -> Result<OpenDalStorage> {
        let client_config = OpenDalClientConfig::from_properties(config.props())?;
        match self {
            #[cfg(feature = "opendal-memory")]
            OpenDalStorageFactory::Memory => Ok(OpenDalStorage::Memory {
                operator: memory_config_build()?,
                client_config,
            }),
            #[cfg(feature = "opendal-fs")]
            OpenDalStorageFactory::Fs => Ok(OpenDalStorage::LocalFs { client_config }),
            #[cfg(feature = "opendal-s3")]
            OpenDalStorageFactory::S3 {
                customized_credential_load,
            } => Ok(OpenDalStorage::S3 {
                config: s3_config_parse(config.props().clone())?.into(),
                multipart_part_size: s3_multipart_part_size_parse(config.props())?,
                delete_batch_size: s3_delete_batch_size_parse(config.props())?,
                customized_credential_load: customized_credential_load.clone(),
                client_config: s3_client_config(config.props(), client_config)?,
            }),
            #[cfg(feature = "opendal-gcs")]
            OpenDalStorageFactory::Gcs => Ok(OpenDalStorage::Gcs {
                config: gcs_config_parse(config.props().clone())?.into(),
                delete_batch_size: gcs_delete_batch_size_parse(config.props())?,
                client_config,
            }),
            #[cfg(feature = "opendal-hdfs-native")]
            OpenDalStorageFactory::HdfsNative => {
                Ok(OpenDalStorage::HdfsNative(HdfsNativeStorage::new(
                    hdfs_native_config_parse(config.props().clone())?,
                    client_config,
                )))
            }
            #[cfg(feature = "opendal-oss")]
            OpenDalStorageFactory::Oss => Ok(OpenDalStorage::Oss {
                config: oss_config_parse(config.props().clone())?.into(),
                client_config,
            }),
            #[cfg(feature = "opendal-azdls")]
            OpenDalStorageFactory::Azdls => Ok(OpenDalStorage::Azdls {
                config: azdls_config_parse(config.props().clone())?.into(),
                client_config,
            }),
            #[cfg(feature = "opendal-hf")]
            OpenDalStorageFactory::Hf => Ok(OpenDalStorage::Hf {
                config: hf_config_parse(config.props().clone())?.into(),
                client_config,
            }),
            #[cfg(all(
                not(feature = "opendal-memory"),
                not(feature = "opendal-fs"),
                not(feature = "opendal-s3"),
                not(feature = "opendal-gcs"),
                not(feature = "opendal-oss"),
                not(feature = "opendal-azdls"),
                not(feature = "opendal-hf"),
                not(feature = "opendal-hdfs-native"),
            ))]
            _ => Err(Error::new(
                ErrorKind::FeatureUnsupported,
                "No storage service has been enabled",
            )),
        }
    }
}

/// Default memory operator for serde deserialization.
#[cfg(feature = "opendal-memory")]
fn default_memory_operator() -> Operator {
    memory_config_build().expect("Failed to create default memory operator")
}

/// OpenDAL-based storage implementation.
///
/// The serialized representation is not a stable format and may change between crate versions.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum OpenDalStorage {
    /// Memory storage variant.
    #[cfg(feature = "opendal-memory")]
    Memory {
        /// Pre-built memory operator.
        #[serde(skip, default = "self::default_memory_operator")]
        operator: Operator,
        /// Backend-independent client settings.
        #[serde(default)]
        client_config: OpenDalClientConfig,
    },
    /// Local filesystem storage variant.
    #[cfg(feature = "opendal-fs")]
    LocalFs {
        /// Backend-independent client settings.
        #[serde(default)]
        client_config: OpenDalClientConfig,
    },
    /// S3 storage variant.
    ///
    /// Accepts any S3-family URL (`s3://`, `s3a://`, `s3n://`); the scheme is
    /// derived from the path at call time.
    #[cfg(feature = "opendal-s3")]
    #[non_exhaustive]
    S3 {
        /// S3 configuration.
        config: Arc<S3Config>,
        /// Bytes carried by one multipart upload request.
        #[serde(default = "default_multipart_part_size")]
        multipart_part_size: u64,
        /// Most paths one bulk delete carries.
        #[serde(default = "default_delete_batch_size")]
        delete_batch_size: usize,
        /// Custom AWS credential loader.
        #[serde(skip)]
        customized_credential_load: Option<CustomAwsCredentialLoader>,
        /// Backend-independent client settings.
        #[serde(default)]
        client_config: OpenDalClientConfig,
    },
    /// GCS storage variant.
    #[cfg(feature = "opendal-gcs")]
    #[non_exhaustive]
    Gcs {
        /// GCS configuration.
        config: Arc<GcsConfig>,
        /// Most paths one bulk delete carries.
        #[serde(default = "default_delete_batch_size")]
        delete_batch_size: usize,
        /// Backend-independent client settings.
        #[serde(default)]
        client_config: OpenDalClientConfig,
    },
    /// HDFS storage variant; see [`HdfsNativeStorage`].
    #[cfg(feature = "opendal-hdfs-native")]
    HdfsNative(HdfsNativeStorage),
    /// OSS storage variant.
    #[cfg(feature = "opendal-oss")]
    Oss {
        /// OSS configuration.
        config: Arc<OssConfig>,
        /// Backend-independent client settings.
        #[serde(default)]
        client_config: OpenDalClientConfig,
    },
    /// Azure Data Lake Storage variant.
    ///
    /// Accepts paths of the form
    /// `abfs[s]://<filesystem>@<account>.dfs.<endpoint-suffix>/<path>` or
    /// `wasb[s]://<container>@<account>.blob.<endpoint-suffix>/<path>`.
    /// The scheme is derived from the path at call time.
    #[cfg(feature = "opendal-azdls")]
    Azdls {
        /// Azure DLS configuration.
        config: Arc<AzdlsConfig>,
        /// Backend-independent client settings.
        #[serde(default)]
        client_config: OpenDalClientConfig,
    },
    /// HuggingFace Hub storage variant.
    ///
    /// Accepts paths of the form
    /// `hf://<repo_type>/<owner>/<repo>[@<revision>]/<path_in_repo>`,
    /// where `<repo_type>` must be one of `models`, `datasets`, `spaces`, or `buckets`.
    #[cfg(feature = "opendal-hf")]
    Hf {
        /// HuggingFace Hub configuration (token + endpoint).
        config: Arc<HfConfig>,
        /// Backend-independent client settings.
        #[serde(default)]
        client_config: OpenDalClientConfig,
    },
}

impl OpenDalStorage {
    /// Creates operator from path.
    ///
    /// # Arguments
    ///
    /// * path: It should be *absolute* path starting with scheme string used to construct [`FileIO`](iceberg::io::FileIO).
    ///
    /// # Returns
    ///
    /// The return value consists of two parts:
    ///
    /// * An [`opendal::Operator`] instance used to operate on file.
    /// * Relative path to the root uri of [`opendal::Operator`].
    #[allow(unreachable_code, unused_variables)]
    pub(crate) fn create_operator<'a>(
        &self,
        path: &'a impl AsRef<str>,
    ) -> Result<(Operator, &'a str)> {
        let path = path.as_ref();
        let (operator, relative_path): (Operator, &str) = match self {
            #[cfg(feature = "opendal-memory")]
            OpenDalStorage::Memory { operator: op, .. } => {
                if let Some(stripped) = path.strip_prefix("memory:/") {
                    (op.clone(), stripped)
                } else {
                    (op.clone(), &path[1..])
                }
            }
            #[cfg(feature = "opendal-fs")]
            OpenDalStorage::LocalFs { .. } => {
                let op = fs_config_build()?;
                if let Some(stripped) = path.strip_prefix("file:/") {
                    (op, stripped)
                } else {
                    (op, &path[1..])
                }
            }
            #[cfg(feature = "opendal-s3")]
            OpenDalStorage::S3 {
                config,
                customized_credential_load,
                ..
            } => {
                let op = s3_config_build(config, customized_credential_load, path)?;
                let op_info = op.info();

                // Use the URL scheme in the path for prefix matching. This enables
                // use of S3-compatible storage backends using custom schemes (e.g., `minio://`, `r2://`).
                let url = url::Url::parse(path).map_err(|e| {
                    Error::new(
                        ErrorKind::DataInvalid,
                        format!("Invalid s3 url: {path}: {e}"),
                    )
                })?;
                let prefix = format!("{}://{}/", url.scheme(), op_info.name());
                if path.starts_with(&prefix) {
                    (op, &path[prefix.len()..])
                } else {
                    return Err(Error::new(
                        ErrorKind::DataInvalid,
                        format!("Invalid s3 url: {path}, should start with {prefix}"),
                    ));
                }
            }
            #[cfg(feature = "opendal-gcs")]
            OpenDalStorage::Gcs { config, .. } => {
                let operator = gcs_config_build(config, path)?;
                let prefix = format!("gs://{}/", operator.info().name());
                if path.starts_with(&prefix) {
                    (operator, &path[prefix.len()..])
                } else {
                    return Err(Error::new(
                        ErrorKind::DataInvalid,
                        format!("Invalid gcs url: {path}, should start with {prefix}"),
                    ));
                }
            }
            #[cfg(feature = "opendal-hdfs-native")]
            OpenDalStorage::HdfsNative(storage) => {
                hdfs_native_create_operator(path, &storage.config, &storage.operators)?
            }
            #[cfg(feature = "opendal-oss")]
            OpenDalStorage::Oss { config, .. } => {
                let op = oss_config_build(config, path)?;
                let prefix = format!("oss://{}/", op.info().name());
                if path.starts_with(&prefix) {
                    (op, &path[prefix.len()..])
                } else {
                    return Err(Error::new(
                        ErrorKind::DataInvalid,
                        format!("Invalid oss url: {path}, should start with {prefix}"),
                    ));
                }
            }
            #[cfg(feature = "opendal-azdls")]
            OpenDalStorage::Azdls { config, .. } => azdls_create_operator(path, config)?,
            #[cfg(feature = "opendal-hf")]
            OpenDalStorage::Hf { config, .. } => hf_config_build(config, path)?,
            #[cfg(all(
                not(feature = "opendal-s3"),
                not(feature = "opendal-fs"),
                not(feature = "opendal-gcs"),
                not(feature = "opendal-oss"),
                not(feature = "opendal-azdls"),
                not(feature = "opendal-hf"),
                not(feature = "opendal-hdfs-native"),
            ))]
            _ => {
                return Err(Error::new(
                    ErrorKind::FeatureUnsupported,
                    "No storage service has been enabled",
                ));
            }
        };

        // Apply observability/resilience layers. TimeoutLayer must be
        // inside RetryLayer so each retry attempt is independently
        // bounded — without a per-attempt timeout, a future parked on a
        // silently dropped TCP connection never produces an `Err` and
        // RetryLayer cannot retry, leaving the caller hung indefinitely.
        // See: https://opendal.apache.org/docs/rust/opendal/layers/struct.TimeoutLayer.html
        //
        // Transient errors are common for object stores; we retry temporary
        // failures with exponential backoff. The retry behavior also
        // benefits non-object-store backends.
        let operator = operator
            .layer(TimeoutLayer::new().with_io_timeout(self.client_config().io_timeout()))
            .layer(self.client_config().retry_layer());
        Ok((operator, relative_path))
    }

    pub(crate) fn client_config(&self) -> &OpenDalClientConfig {
        match self {
            #[cfg(feature = "opendal-memory")]
            OpenDalStorage::Memory { client_config, .. } => client_config,
            #[cfg(feature = "opendal-fs")]
            OpenDalStorage::LocalFs { client_config } => client_config,
            #[cfg(feature = "opendal-s3")]
            OpenDalStorage::S3 { client_config, .. } => client_config,
            #[cfg(feature = "opendal-gcs")]
            OpenDalStorage::Gcs { client_config, .. } => client_config,
            #[cfg(feature = "opendal-oss")]
            OpenDalStorage::Oss { client_config, .. } => client_config,
            #[cfg(feature = "opendal-azdls")]
            OpenDalStorage::Azdls { client_config, .. } => client_config,
            #[cfg(feature = "opendal-hf")]
            OpenDalStorage::Hf { client_config, .. } => client_config,
            #[cfg(feature = "opendal-hdfs-native")]
            OpenDalStorage::HdfsNative(storage) => &storage.client_config,
            #[cfg(all(
                not(feature = "opendal-memory"),
                not(feature = "opendal-s3"),
                not(feature = "opendal-fs"),
                not(feature = "opendal-gcs"),
                not(feature = "opendal-oss"),
                not(feature = "opendal-azdls"),
                not(feature = "opendal-hf"),
                not(feature = "opendal-hdfs-native"),
            ))]
            _ => unreachable!(),
        }
    }

    /// Bounds the S3 request size. Without a chunk size OpenDAL turns each caller
    /// buffer into one request, and `ParquetWriter` hands over a whole row group
    /// at a time. Other backends keep OpenDAL's defaults.
    #[allow(unreachable_patterns)]
    fn write_options(&self) -> WriteOptions {
        match self {
            #[cfg(feature = "opendal-s3")]
            OpenDalStorage::S3 {
                multipart_part_size,
                ..
            } => WriteOptions {
                // The parser caps this at `i32::MAX`, so the cast can't fail for parsed values.
                chunk: Some(usize::try_from(*multipart_part_size).unwrap_or(usize::MAX)),
                ..WriteOptions::default()
            },
            _ => WriteOptions::default(),
        }
    }

    /// Most paths `delete_stream` passes to one bulk delete.
    #[allow(unreachable_patterns)]
    fn delete_batch_size(&self) -> usize {
        match self {
            #[cfg(feature = "opendal-s3")]
            OpenDalStorage::S3 {
                delete_batch_size, ..
            } => *delete_batch_size,
            #[cfg(feature = "opendal-gcs")]
            OpenDalStorage::Gcs {
                delete_batch_size, ..
            } => *delete_batch_size,
            _ => DELETE_BATCH_SIZE,
        }
    }

    /// Returns a cache key used by `delete_stream` to group paths by storage operator.
    ///
    /// For most backends the URL host (bucket name) is sufficient. For HF the host
    /// encodes the repo type, not the repo identity, so a more specific key is used.
    fn batch_key_for_path(&self, path: &str) -> String {
        match self {
            #[cfg(feature = "opendal-hf")]
            OpenDalStorage::Hf { .. } => hf_batch_key(path),
            // The URL host alone would merge distinct NameNodes that differ
            // only by port; key by the effective NameNode instead.
            #[cfg(feature = "opendal-hdfs-native")]
            OpenDalStorage::HdfsNative(storage) => hdfs_native_batch_key(&storage.config, path),
            _ => url::Url::parse(path)
                .ok()
                .and_then(|u| u.host_str().map(|s| s.to_string()))
                .unwrap_or_default(),
        }
    }

    /// Extracts the relative path from an absolute path without building an operator.
    ///
    /// This is a lightweight alternative to [`create_operator`](Self::create_operator) for cases
    /// where only the relative path is needed (e.g. bulk deletes where the operator is already
    /// available).
    #[allow(unreachable_code, unused_variables)]
    pub(crate) fn relativize_path<'a>(&self, path: &'a str) -> Result<&'a str> {
        match self {
            #[cfg(feature = "opendal-memory")]
            OpenDalStorage::Memory { .. } => {
                Ok(path.strip_prefix("memory:/").unwrap_or(&path[1..]))
            }
            #[cfg(feature = "opendal-fs")]
            OpenDalStorage::LocalFs { .. } => Ok(path.strip_prefix("file:/").unwrap_or(&path[1..])),
            #[cfg(feature = "opendal-s3")]
            OpenDalStorage::S3 { .. } => {
                let url = url::Url::parse(path)?;
                let bucket = url.host_str().ok_or_else(|| {
                    Error::new(
                        ErrorKind::DataInvalid,
                        format!("Invalid s3 url: {path}, missing bucket"),
                    )
                })?;
                let prefix = format!("{}://{}/", url.scheme(), bucket);
                if path.starts_with(&prefix) {
                    Ok(&path[prefix.len()..])
                } else {
                    Err(Error::new(
                        ErrorKind::DataInvalid,
                        format!("Invalid s3 url: {path}, should start with {prefix}"),
                    ))
                }
            }
            #[cfg(feature = "opendal-gcs")]
            OpenDalStorage::Gcs { .. } => {
                let url = url::Url::parse(path)?;
                let bucket = url.host_str().ok_or_else(|| {
                    Error::new(
                        ErrorKind::DataInvalid,
                        format!("Invalid gcs url: {path}, missing bucket"),
                    )
                })?;
                let prefix = format!("gs://{}/", bucket);
                if path.starts_with(&prefix) {
                    Ok(&path[prefix.len()..])
                } else {
                    Err(Error::new(
                        ErrorKind::DataInvalid,
                        format!("Invalid gcs url: {path}, should start with {prefix}"),
                    ))
                }
            }
            #[cfg(feature = "opendal-hdfs-native")]
            OpenDalStorage::HdfsNative(storage) => {
                let (_, relative_path) = hdfs_native_effective_name_node(&storage.config, path)?;
                Ok(relative_path)
            }
            #[cfg(feature = "opendal-oss")]
            OpenDalStorage::Oss { .. } => {
                let url = url::Url::parse(path)?;
                let bucket = url.host_str().ok_or_else(|| {
                    Error::new(
                        ErrorKind::DataInvalid,
                        format!("Invalid oss url: {path}, missing bucket"),
                    )
                })?;
                let prefix = format!("oss://{}/", bucket);
                if path.starts_with(&prefix) {
                    Ok(&path[prefix.len()..])
                } else {
                    Err(Error::new(
                        ErrorKind::DataInvalid,
                        format!("Invalid oss url: {path}, should start with {prefix}"),
                    ))
                }
            }
            #[cfg(feature = "opendal-azdls")]
            OpenDalStorage::Azdls { config, .. } => {
                let azure_path = path.parse::<AzureStoragePath>()?;
                match_path_with_config(&azure_path, config)?;
                Ok(azure_path.relative_path(path))
            }
            #[cfg(feature = "opendal-hf")]
            OpenDalStorage::Hf { .. } => {
                let parsed = HfUri::parse(path).ok_or_else(|| {
                    Error::new(ErrorKind::DataInvalid, format!("Invalid hf url: {path}"))
                })?;
                Ok(&path[path.len() - parsed.path.len()..])
            }
            #[cfg(all(
                not(feature = "opendal-s3"),
                not(feature = "opendal-fs"),
                not(feature = "opendal-gcs"),
                not(feature = "opendal-oss"),
                not(feature = "opendal-azdls"),
                not(feature = "opendal-hf"),
                not(feature = "opendal-hdfs-native"),
            ))]
            _ => Err(Error::new(
                ErrorKind::FeatureUnsupported,
                "No storage service has been enabled",
            )),
        }
    }
}

#[typetag::serde(name = "OpenDalStorage")]
#[async_trait]
impl Storage for OpenDalStorage {
    async fn exists(&self, path: &str) -> Result<bool> {
        let (op, relative_path) = self.create_operator(&path)?;
        Ok(op.exists(relative_path).await.map_err(from_opendal_error)?)
    }

    async fn metadata(&self, path: &str) -> Result<FileMetadata> {
        let (op, relative_path) = self.create_operator(&path)?;
        let meta = op.stat(relative_path).await.map_err(from_opendal_error)?;
        Ok(FileMetadata {
            size: meta.content_length(),
        })
    }

    async fn read(&self, path: &str) -> Result<Bytes> {
        let (op, relative_path) = self.create_operator(&path)?;
        Ok(op
            .read(relative_path)
            .await
            .map_err(from_opendal_error)?
            .to_bytes())
    }

    async fn reader(&self, path: &str) -> Result<Box<dyn FileRead>> {
        let (op, relative_path) = self.create_operator(&path)?;
        Ok(Box::new(OpenDalReader(
            op.reader(relative_path).await.map_err(from_opendal_error)?,
        )))
    }

    async fn write(&self, path: &str, bs: Bytes) -> Result<()> {
        let (op, relative_path) = self.create_operator(&path)?;
        op.write_options(relative_path, bs, self.write_options())
            .await
            .map_err(from_opendal_error)?;
        Ok(())
    }

    async fn writer(&self, path: &str) -> Result<Box<dyn FileWrite>> {
        let (op, relative_path) = self.create_operator(&path)?;
        Ok(Box::new(OpenDalWriter::new(
            op.writer_options(relative_path, self.write_options())
                .await
                .map_err(from_opendal_error)?,
        )))
    }

    async fn delete(&self, path: &str) -> Result<()> {
        let (op, relative_path) = self.create_operator(&path)?;
        Ok(op.delete(relative_path).await.map_err(from_opendal_error)?)
    }

    async fn delete_prefix(&self, path: &str) -> Result<()> {
        let (op, relative_path) = self.create_operator(&path)?;
        let path = if relative_path.ends_with('/') {
            relative_path.to_string()
        } else {
            format!("{relative_path}/")
        };
        Ok(op
            .delete_with(&path)
            .recursive(true)
            .await
            .map_err(from_opendal_error)?)
    }

    async fn delete_stream(&self, mut paths: BoxStream<'static, String>) -> Result<()> {
        let batch_size = self.delete_batch_size();
        let mut deleters: HashMap<String, (Operator, opendal::Deleter, usize)> = HashMap::new();

        while let Some(path) = paths.next().await {
            let bucket = self.batch_key_for_path(&path);

            let (relative_path, (op, deleter, queued)) = match deleters.entry(bucket) {
                Entry::Occupied(entry) => {
                    (self.relativize_path(&path)?.to_string(), entry.into_mut())
                }
                Entry::Vacant(entry) => {
                    let (op, rel) = self.create_operator(&path)?;
                    let rel = rel.to_string();
                    let deleter = op.deleter().await.map_err(from_opendal_error)?;
                    (rel, entry.insert((op, deleter, 0)))
                }
            };

            deleter
                .delete(relative_path)
                .await
                .map_err(from_opendal_error)?;
            *queued += 1;
            // Closing sends the batch, as `Deleter` has no flush.
            if *queued == batch_size {
                deleter.close().await.map_err(from_opendal_error)?;
                *deleter = op.deleter().await.map_err(from_opendal_error)?;
                *queued = 0;
            }
        }

        for (_, (_, mut deleter, _)) in deleters {
            deleter.close().await.map_err(from_opendal_error)?;
        }

        Ok(())
    }

    #[allow(unreachable_code, unused_variables)]
    fn new_input(&self, path: &str) -> Result<InputFile> {
        Ok(InputFile::new(Arc::new(self.clone()), path.to_string()))
    }

    #[allow(unreachable_code, unused_variables)]
    fn new_output(&self, path: &str) -> Result<OutputFile> {
        Ok(OutputFile::new(Arc::new(self.clone()), path.to_string()))
    }
}

// Newtype wrappers for opendal types to satisfy orphan rules.
// We can't implement iceberg's FileRead/FileWrite traits directly on opendal's
// Reader/Writer since neither trait nor type is defined in this crate.

/// Wrapper around `opendal::Reader` that implements `FileRead`.
pub(crate) struct OpenDalReader(pub(crate) opendal::Reader);

#[async_trait]
impl FileRead for OpenDalReader {
    async fn read(&self, range: std::ops::Range<u64>) -> Result<Bytes> {
        Ok(opendal::Reader::read(&self.0, range)
            .await
            .map_err(from_opendal_error)?
            .to_bytes())
    }
}

/// Wrapper around `opendal::Writer` that implements `FileWrite`.
pub(crate) struct OpenDalWriter {
    inner: opendal::Writer,
    bytes_written: u64,
}

impl OpenDalWriter {
    pub(crate) fn new(inner: opendal::Writer) -> Self {
        Self {
            inner,
            bytes_written: 0,
        }
    }
}

#[async_trait]
impl FileWrite for OpenDalWriter {
    async fn write(&mut self, bs: Bytes) -> Result<()> {
        let len = bs.len() as u64;
        opendal::Writer::write(&mut self.inner, bs)
            .await
            .map_err(from_opendal_error)?;
        self.bytes_written += len;
        Ok(())
    }

    async fn close(&mut self) -> Result<FileMetadata> {
        let metadata = opendal::Writer::close(&mut self.inner)
            .await
            .map_err(from_opendal_error)?;

        // Object stores may omit the size (reported as 0); validate only a reported nonzero size.
        let reported_size = metadata.content_length();
        if reported_size != 0 && reported_size != self.bytes_written {
            return Err(Error::new(
                ErrorKind::Unexpected,
                format!(
                    "Wrote {} bytes but storage reports {reported_size}",
                    self.bytes_written
                ),
            ));
        }

        Ok(FileMetadata {
            size: self.bytes_written,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn client_config(value: &str) -> Result<OpenDalClientConfig> {
        OpenDalClientConfig::from_properties(&HashMap::from([(
            OPENDAL_IO_TIMEOUT_MS.to_string(),
            value.to_string(),
        )]))
    }

    #[test]
    fn test_io_timeout_parsing() {
        let unset = OpenDalClientConfig::from_properties(&HashMap::new()).unwrap();
        assert_eq!(
            unset.io_timeout(),
            Duration::from_millis(DEFAULT_IO_TIMEOUT_MS.get())
        );

        let max = u64::MAX.to_string();
        for (valid, ms) in [("45000", 45_000), ("1", 1), (max.as_str(), u64::MAX)] {
            assert_eq!(
                client_config(valid).unwrap().io_timeout(),
                Duration::from_millis(ms),
                "{valid}"
            );
        }

        for invalid in ["0", "-1", "12.5", "abc", "", "18446744073709551616"] {
            let err = client_config(invalid).unwrap_err().to_string();
            assert!(err.contains(OPENDAL_IO_TIMEOUT_MS), "{invalid}");
            assert!(err.contains(&format!("value: {invalid:?}")), "{err}");
            let reason = invalid.parse::<NonZeroU64>().unwrap_err().to_string();
            assert!(err.contains(&reason), "{err}");
        }
    }

    #[test]
    fn test_default_timeouts_match_opendal() {
        // `TimeoutLayer` has no getters, so compare through `Debug`.
        let opendal_default = format!("{:?}", TimeoutLayer::new());
        let layer = |timeout, io_timeout| {
            format!(
                "{:?}",
                TimeoutLayer::new()
                    .with_timeout(timeout)
                    .with_io_timeout(io_timeout)
            )
        };
        let control = Duration::from_secs(60);
        let io = Duration::from_millis(DEFAULT_IO_TIMEOUT_MS.get());
        assert_eq!(opendal_default, layer(control, io));
        assert_ne!(opendal_default, layer(control + Duration::from_secs(1), io));
        assert_ne!(
            opendal_default,
            layer(control, io + Duration::from_millis(1))
        );
    }

    fn retry_config(props: &[(&str, &str)]) -> Result<OpenDalClientConfig> {
        OpenDalClientConfig::from_properties(
            &props
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect::<HashMap<_, _>>(),
        )
    }

    fn retry_layer_debug(props: &[(&str, &str)]) -> Result<String> {
        Ok(format!("{:?}", retry_config(props)?.retry_layer()))
    }

    #[test]
    fn test_retry_defaults_match_opendal() {
        // `RetryLayer` has no getters, so compare through `Debug`.
        assert_eq!(
            retry_layer_debug(&[]).unwrap(),
            format!("{:?}", RetryLayer::new())
        );
        assert_ne!(
            format!("{:?}", RetryLayer::new()),
            format!("{:?}", RetryLayer::new().with_jitter())
        );
    }

    #[test]
    fn test_retry_properties_reach_retry_layer() {
        let expected = RetryLayer::new()
            .with_max_times(5)
            .with_min_delay(Duration::from_millis(100))
            .with_max_delay(Duration::from_millis(200))
            .with_jitter();
        assert_eq!(
            retry_layer_debug(&[
                (OPENDAL_RETRY_NUM_RETRIES, "5"),
                (OPENDAL_RETRY_MIN_WAIT_MS, "100"),
                (OPENDAL_RETRY_MAX_WAIT_MS, "200"),
            ])
            .unwrap(),
            format!("{expected:?}")
        );

        // any one property switches jitter on and leaves the others at OpenDAL's defaults
        assert_eq!(
            retry_layer_debug(&[(OPENDAL_RETRY_NUM_RETRIES, "0")]).unwrap(),
            format!("{:?}", RetryLayer::new().with_max_times(0).with_jitter())
        );
    }

    #[test]
    fn test_retry_property_parsing_rejects_invalid_values() {
        for (key, invalid) in [
            (OPENDAL_RETRY_NUM_RETRIES, "-1"),
            (OPENDAL_RETRY_NUM_RETRIES, "abc"),
            (OPENDAL_RETRY_NUM_RETRIES, ""),
            (OPENDAL_RETRY_MIN_WAIT_MS, "0"),
            (OPENDAL_RETRY_MIN_WAIT_MS, "abc"),
            (OPENDAL_RETRY_MAX_WAIT_MS, "0"),
            (OPENDAL_RETRY_MAX_WAIT_MS, "12.5"),
        ] {
            let err = retry_config(&[(key, invalid)]).unwrap_err().to_string();
            assert!(err.contains(key), "{key}={invalid}: {err}");
        }
    }

    #[cfg(feature = "opendal-s3")]
    #[test]
    fn test_client_config_serde_round_trip() {
        let storage = OpenDalStorage::S3 {
            config: Arc::new(S3Config::default()),
            multipart_part_size: default_multipart_part_size(),
            delete_batch_size: default_delete_batch_size(),
            customized_credential_load: None,
            client_config: client_config("45000").unwrap(),
        };

        let mut value = serde_json::to_value(&storage).unwrap();
        let restored: OpenDalStorage = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(
            restored.client_config().io_timeout(),
            Duration::from_secs(45)
        );

        let mut zero = value.clone();
        zero["S3"]["client_config"]["io_timeout_ms"] = 0.into();
        assert!(serde_json::from_value::<OpenDalStorage>(zero).is_err());

        value["S3"].as_object_mut().unwrap().remove("client_config");
        let restored: OpenDalStorage = serde_json::from_value(value).unwrap();
        assert_eq!(
            restored.client_config().io_timeout(),
            Duration::from_millis(DEFAULT_IO_TIMEOUT_MS.get())
        );
    }

    #[cfg(all(feature = "opendal-fs", feature = "opendal-memory"))]
    #[test]
    fn test_old_unit_variant_forms_are_rejected() {
        for old in [r#""LocalFs""#, r#""Memory""#, r#"{"Memory":null}"#] {
            assert!(
                serde_json::from_str::<OpenDalStorage>(old).is_err(),
                "{old}"
            );
        }
    }

    #[cfg(feature = "opendal-memory")]
    #[test]
    fn test_factory_rejects_invalid_io_timeout() {
        let config = StorageConfig::new().with_prop(OPENDAL_IO_TIMEOUT_MS, "nope");

        let err = OpenDalStorageFactory::Memory.build(&config).unwrap_err();
        assert!(err.to_string().contains(OPENDAL_IO_TIMEOUT_MS));
    }

    #[test]
    fn test_factory_propagates_io_timeout() {
        let config = StorageConfig::new().with_prop(OPENDAL_IO_TIMEOUT_MS, "45000");
        let factories = [
            #[cfg(feature = "opendal-memory")]
            OpenDalStorageFactory::Memory,
            #[cfg(feature = "opendal-fs")]
            OpenDalStorageFactory::Fs,
            #[cfg(feature = "opendal-s3")]
            OpenDalStorageFactory::S3 {
                customized_credential_load: None,
            },
            #[cfg(feature = "opendal-gcs")]
            OpenDalStorageFactory::Gcs,
            #[cfg(feature = "opendal-oss")]
            OpenDalStorageFactory::Oss,
            #[cfg(feature = "opendal-azdls")]
            OpenDalStorageFactory::Azdls,
            #[cfg(feature = "opendal-hf")]
            OpenDalStorageFactory::Hf,
            #[cfg(feature = "opendal-hdfs-native")]
            OpenDalStorageFactory::HdfsNative,
        ];
        for factory in factories {
            // `build` returns `dyn Storage`, so read the config back from its serialized form.
            let storage = factory.build(&config).unwrap();
            let json = serde_json::to_value(&*storage).unwrap();
            let client_config = json
                .as_object()
                .unwrap()
                .values()
                .find_map(|variant| variant.get("client_config"))
                .unwrap_or_else(|| panic!("{json}"));
            assert_eq!(client_config["io_timeout_ms"], 45_000, "{factory:?}");
        }
    }

    #[cfg(feature = "opendal-memory")]
    #[tokio::test(start_paused = true)]
    async fn test_io_timeout_reaches_timeout_layer() {
        use opendal::layers::ConcurrentLimitLayer;

        // A zero concurrency limit stalls every IO call; paused time skips the waits.
        let storage = OpenDalStorage::Memory {
            operator: default_memory_operator().layer(ConcurrentLimitLayer::new(0)),
            client_config: client_config("45000").unwrap(),
        };

        let err = storage
            .read("memory:/stalled")
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("io operation timeout reached"), "{err}");
        assert!(err.contains("{ timeout: 45 }"), "{err}");
    }

    #[cfg(all(
        feature = "opendal-memory",
        feature = "opendal-s3",
        feature = "opendal-gcs"
    ))]
    #[test]
    fn test_each_backend_reads_only_its_own_delete_batch_size() {
        use iceberg::io::{GCS_DELETE_BATCH_SIZE, S3_DELETE_BATCH_SIZE};

        let config = StorageConfig::new()
            .with_prop(S3_DELETE_BATCH_SIZE, "700")
            .with_prop(GCS_DELETE_BATCH_SIZE, "50");
        let sizes = [
            OpenDalStorageFactory::S3 {
                customized_credential_load: None,
            },
            OpenDalStorageFactory::Gcs,
            OpenDalStorageFactory::Memory,
        ]
        .map(|factory| factory.build_storage(&config).unwrap().delete_batch_size());

        assert_eq!(sizes, [700, 50, DELETE_BATCH_SIZE]);
    }

    /// An S3 endpoint that accepts every delete and records how many keys each
    /// request carried. OpenDAL sends a batch of one key as a `DeleteObject`.
    #[cfg(feature = "opendal-s3")]
    fn fake_s3_delete_endpoint() -> (String, Arc<std::sync::Mutex<Vec<usize>>>) {
        use std::io::{BufRead, BufReader, Read, Write};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let batches = Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorded = batches.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { continue };
                let mut reader = BufReader::new(&stream);
                let mut request_line = String::new();
                reader.read_line(&mut request_line).unwrap();
                let mut content_length = 0;
                let mut line = String::new();
                while reader.read_line(&mut line).unwrap() > 0 && line != "\r\n" {
                    if let Some(len) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                        content_length = len.trim().parse().unwrap();
                    }
                    line.clear();
                }
                let mut body = vec![0; content_length];
                reader.read_exact(&mut body).unwrap();
                if request_line.starts_with("DELETE ") {
                    recorded.lock().unwrap().push(1);
                    write!(
                        &stream,
                        "HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n"
                    )
                    .unwrap();
                    continue;
                }
                let keys = String::from_utf8(body).unwrap().matches("<Key>").count();
                recorded.lock().unwrap().push(keys);
                let response = "<DeleteResult/>";
                write!(
                    &stream,
                    "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{response}",
                    response.len()
                )
                .unwrap();
            }
        });
        (endpoint, batches)
    }

    /// Deletes five paths through an S3 storage built from `config` and returns
    /// how many keys each request carried.
    #[cfg(feature = "opendal-s3")]
    async fn s3_delete_request_sizes(config: StorageConfig) -> Vec<usize> {
        use iceberg::io::{
            S3_ACCESS_KEY_ID, S3_ENDPOINT, S3_PATH_STYLE_ACCESS, S3_REGION, S3_SECRET_ACCESS_KEY,
        };

        let (endpoint, batches) = fake_s3_delete_endpoint();
        let config = config
            .with_prop(S3_ENDPOINT, endpoint)
            .with_prop(S3_PATH_STYLE_ACCESS, "true")
            .with_prop(S3_REGION, "us-east-1")
            .with_prop(S3_ACCESS_KEY_ID, "key")
            .with_prop(S3_SECRET_ACCESS_KEY, "secret");
        let storage = OpenDalStorageFactory::S3 {
            customized_credential_load: None,
        }
        .build(&config)
        .unwrap();
        let paths = (0..5).map(|i| format!("s3://bucket/{i}"));

        storage
            .delete_stream(futures::stream::iter(paths).boxed())
            .await
            .unwrap();

        batches.lock().unwrap().clone()
    }

    #[cfg(feature = "opendal-s3")]
    #[tokio::test]
    async fn test_delete_stream_caps_s3_requests_at_the_batch_size_of_a_prefix() {
        use iceberg::io::{S3_DELETE_BATCH_SIZE, StorageCredential};

        let credential = StorageCredential::new(
            "s3://bucket/",
            HashMap::from([(S3_DELETE_BATCH_SIZE.to_string(), "2".to_string())]),
        )
        .unwrap();
        let config = StorageConfig::builder()
            .storage_credentials(vec![credential])
            .build();

        assert_eq!(s3_delete_request_sizes(config).await, [2, 2, 1]);
    }

    #[cfg(feature = "opendal-s3")]
    #[tokio::test]
    async fn test_delete_stream_caps_s3_requests_at_the_batch_size() {
        use iceberg::io::S3_DELETE_BATCH_SIZE;

        let config = StorageConfig::new().with_prop(S3_DELETE_BATCH_SIZE, "2");

        assert_eq!(s3_delete_request_sizes(config).await, [2, 2, 1]);
    }

    #[cfg(feature = "opendal-s3")]
    #[derive(Debug)]
    struct EmptyCredentialLoader;

    #[cfg(feature = "opendal-s3")]
    impl ProvideCredential for EmptyCredentialLoader {
        type Credential = AwsCredential;

        async fn provide_credential(
            &self,
            _ctx: &reqsign_core::Context,
        ) -> reqsign_core::Result<Option<AwsCredential>> {
            Ok(None)
        }
    }

    #[cfg(feature = "opendal-s3")]
    #[test]
    fn test_s3_factory_custom_credential_loader_serialization_fails() {
        let file_io = iceberg::io::FileIOBuilder::new(Arc::new(OpenDalStorageFactory::S3 {
            customized_credential_load: Some(CustomAwsCredentialLoader::new(EmptyCredentialLoader)),
        }))
        .build();

        let err = file_io.serialize_all().unwrap_err();
        assert!(
            err.to_string()
                .contains("custom AWS credential loaders cannot be serialized")
        );
    }

    #[cfg(feature = "opendal-memory")]
    #[test]
    fn test_default_memory_operator() {
        let op = default_memory_operator();
        assert_eq!(op.info().scheme().to_string(), "memory");
    }

    #[cfg(feature = "opendal-memory")]
    #[tokio::test]
    async fn test_writer_close_returns_stored_size() {
        use iceberg::encryption::{EncryptedOutputFile, StandardKeyMetadata};

        // Note: the memory service does report a content length, so this only pins the happy
        // path. The counter in `OpenDalWriter` is what covers services that don't, such as S3.
        let storage = Arc::new(OpenDalStorage::Memory {
            operator: default_memory_operator(),
            client_config: OpenDalClientConfig::default(),
        });
        let path = "memory:///stored-size";
        for plaintext in [
            Bytes::new(),
            Bytes::from_static(b"test data"),
            Bytes::from(vec![7; 3 * 1024]),
        ] {
            let mut writer = storage.writer(path).await.unwrap();
            for chunk in plaintext.chunks(1024) {
                writer.write(Bytes::copy_from_slice(chunk)).await.unwrap();
            }
            let metadata = writer.close().await.unwrap();
            assert_eq!(metadata.size, plaintext.len() as u64);
            assert_eq!(metadata.size, storage.metadata(path).await.unwrap().size);

            let output = EncryptedOutputFile::new(
                OutputFile::new(storage.clone(), path.to_string()),
                StandardKeyMetadata::try_new(b"0123456789abcdef").unwrap(),
            );
            let metadata = output.write(plaintext.clone()).await.unwrap();
            assert!(metadata.size > plaintext.len() as u64);
            assert_eq!(metadata.size, storage.metadata(path).await.unwrap().size);
        }
    }

    #[cfg(feature = "opendal-memory")]
    #[test]
    fn test_relativize_path_memory() {
        let storage = OpenDalStorage::Memory {
            operator: default_memory_operator(),
            client_config: OpenDalClientConfig::default(),
        };

        assert_eq!(
            storage.relativize_path("memory:/path/to/file").unwrap(),
            "path/to/file"
        );
        // Without the scheme prefix, falls back to stripping the leading slash
        assert_eq!(
            storage.relativize_path("/path/to/file").unwrap(),
            "path/to/file"
        );
    }

    #[cfg(feature = "opendal-fs")]
    #[test]
    fn test_relativize_path_fs() {
        let storage = OpenDalStorage::LocalFs {
            client_config: OpenDalClientConfig::default(),
        };

        assert_eq!(
            storage
                .relativize_path("file:/tmp/data/file.parquet")
                .unwrap(),
            "tmp/data/file.parquet"
        );
        assert_eq!(
            storage.relativize_path("/tmp/data/file.parquet").unwrap(),
            "tmp/data/file.parquet"
        );
    }

    #[cfg(feature = "opendal-s3")]
    #[test]
    fn test_relativize_path_s3() {
        let storage = OpenDalStorage::S3 {
            config: Arc::new(S3Config::default()),
            multipart_part_size: default_multipart_part_size(),
            delete_batch_size: default_delete_batch_size(),
            customized_credential_load: None,
            client_config: OpenDalClientConfig::default(),
        };

        // All S3-family schemes are accepted by the same storage instance.
        // Custom schemes for S3-compatible stores (e.g., `minio://`) are also
        // accepted because the path's scheme is used as-is for prefix matching.
        for scheme in ["s3", "s3a", "s3n", "minio"] {
            assert_eq!(
                storage
                    .relativize_path(&format!("{scheme}://my-bucket/path/to/file.parquet"))
                    .unwrap(),
                "path/to/file.parquet"
            );
        }
    }

    #[cfg(feature = "opendal-gcs")]
    #[test]
    fn test_relativize_path_gcs() {
        let storage = OpenDalStorage::Gcs {
            config: Arc::new(GcsConfig::default()),
            delete_batch_size: default_delete_batch_size(),
            client_config: OpenDalClientConfig::default(),
        };

        assert_eq!(
            storage
                .relativize_path("gs://my-bucket/path/to/file.parquet")
                .unwrap(),
            "path/to/file.parquet"
        );
    }

    #[cfg(feature = "opendal-gcs")]
    #[test]
    fn test_relativize_path_gcs_invalid_scheme() {
        let storage = OpenDalStorage::Gcs {
            config: Arc::new(GcsConfig::default()),
            delete_batch_size: default_delete_batch_size(),
            client_config: OpenDalClientConfig::default(),
        };

        assert!(
            storage
                .relativize_path("s3://my-bucket/path/to/file.parquet")
                .is_err()
        );
    }

    #[cfg(feature = "opendal-oss")]
    #[test]
    fn test_relativize_path_oss() {
        let storage = OpenDalStorage::Oss {
            config: Arc::new(OssConfig::default()),
            client_config: OpenDalClientConfig::default(),
        };

        assert_eq!(
            storage
                .relativize_path("oss://my-bucket/path/to/file.parquet")
                .unwrap(),
            "path/to/file.parquet"
        );
    }

    #[cfg(feature = "opendal-oss")]
    #[test]
    fn test_relativize_path_oss_invalid_scheme() {
        let storage = OpenDalStorage::Oss {
            config: Arc::new(OssConfig::default()),
            client_config: OpenDalClientConfig::default(),
        };

        assert!(
            storage
                .relativize_path("s3://my-bucket/path/to/file.parquet")
                .is_err()
        );
    }

    #[cfg(feature = "opendal-azdls")]
    #[test]
    fn test_relativize_path_azdls() {
        let storage = OpenDalStorage::Azdls {
            config: Arc::new(AzdlsConfig {
                account_name: Some("myaccount".to_string()),
                endpoint: Some("https://myaccount.dfs.core.windows.net".to_string()),
                ..Default::default()
            }),
            client_config: OpenDalClientConfig::default(),
        };

        assert_eq!(
            storage
                .relativize_path("abfss://myfs@myaccount.dfs.core.windows.net/path/to/file.parquet")
                .unwrap(),
            "path/to/file.parquet"
        );
    }
}
