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

//! Iceberg Hive Metastore Catalog implementation.
//!
//! To build a hive metastore with configurations
//! # Example
//!
//! ```rust, no_run
//! use std::collections::HashMap;
//!
//! use iceberg::CatalogBuilder;
//! use iceberg_catalog_hms::{
//!     HMS_CATALOG_PROP_URI, HMS_CATALOG_PROP_WAREHOUSE, HmsCatalogBuilder,
//! };
//!
//! #[tokio::main]
//! async fn main() {
//!     let catalog = HmsCatalogBuilder::default()
//!         .load(
//!             "hms",
//!             HashMap::from([
//!                 (HMS_CATALOG_PROP_URI.to_string(), "127.0.0.1:1".to_string()),
//!                 (
//!                     HMS_CATALOG_PROP_WAREHOUSE.to_string(),
//!                     "s3://warehouse".to_string(),
//!                 ),
//!             ]),
//!         )
//!         .await
//!         .unwrap();
//! }
//! ```
//!
//! # Catalog properties
//!
//! The catalog accepts these properties, including when it is created through
//! `iceberg-catalog-loader` with the `hms` catalog type:
//!
//! - `uri` (required): HMS endpoint, as `host:port` or `thrift://host:port`.
//! - `warehouse` (required): default location for table metadata.
//! - `thrift_transport`: `buffered` (default) or `framed`.
//! - `connect_timeout`: seconds allowed for one connection attempt.
//! - `attempt_timeout`: seconds allowed for one request attempt, including the
//!   reply.
//! - `request_timeout`: overall seconds allowed for one logical call across
//!   failover attempts.
//!
//! The timeout values are positive whole seconds. When a timeout is unset, the
//! HMS client keeps its native default: 10 seconds to connect, 30 seconds per
//! attempt, and 60 seconds overall.

#![deny(missing_docs)]

mod catalog;
pub use catalog::*;

mod error;
mod schema;
mod utils;
