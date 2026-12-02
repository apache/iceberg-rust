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

use anyhow::anyhow;
use hive_metastore::Error as HmsError;
use hive_metastore::error::ServerError;
use iceberg::{Error, ErrorKind};

/// Format an HMS client error into an iceberg error.
///
/// Please only throw this error when you are sure that the error came from HMS.
pub fn from_hms_error(error: impl std::error::Error) -> Error {
    Error::new(
        ErrorKind::Unexpected,
        "Operation failed for hitting thrift error".to_string(),
    )
    .with_source(anyhow!("thrift error: {error}"))
}

/// Returns `true` when HMS reported that the requested object does not exist.
pub(crate) fn is_not_found(error: &HmsError) -> bool {
    matches!(
        error.server_error(),
        Some(
            ServerError::NoSuchObjectException { .. }
                | ServerError::UnknownDbException { .. }
                | ServerError::UnknownTableException { .. }
        )
    )
}
