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

use hive_metastore::Error as HmsError;
use hive_metastore::error::ServerError;
use iceberg::{Error, ErrorKind, NamespaceIdent, TableIdent};

/// Format an HMS client error into an iceberg error.
///
/// Please only throw this error when you are sure that the error came from HMS.
///
/// The original [`HmsError`] is attached as the source so callers can inspect
/// the typed failure, such as whether a write may have been applied.
pub(crate) fn from_hms_error(error: HmsError) -> Error {
    Error::new(
        ErrorKind::Unexpected,
        "Operation failed for hitting thrift error".to_string(),
    )
    .with_source(error)
}

/// Maps an HMS error from creating a namespace, keeping a duplicate typed.
pub(crate) fn map_create_namespace_error(namespace: &NamespaceIdent, error: HmsError) -> Error {
    if error.is_already_exists() {
        Error::new(
            ErrorKind::NamespaceAlreadyExists,
            format!("Namespace {namespace:?} already exists"),
        )
        .with_source(error)
    } else {
        from_hms_error(error)
    }
}

/// Maps an HMS error from creating a table, keeping a duplicate typed.
pub(crate) fn map_create_table_error(table: &TableIdent, error: HmsError) -> Error {
    if error.is_already_exists() {
        Error::new(
            ErrorKind::TableAlreadyExists,
            format!("Table {table:?} already exists"),
        )
        .with_source(error)
    } else {
        from_hms_error(error)
    }
}

/// Builds the error returned when HMS reports that a table does not exist.
pub(crate) fn map_table_not_found(table: &TableIdent) -> Error {
    Error::new(
        ErrorKind::TableNotFound,
        format!("Table {table:?} does not exist"),
    )
}

/// Whether an HMS create failure definitely means the table was not
/// registered, so the metadata written for this attempt may be removed.
///
/// A typed duplicate and an `InvalidObjectException` are confirmed rejections.
/// HMS raises the latter before the create can commit, including while
/// validating the request or resolving its database. A generic server
/// exception (for example `MetaException`), a timeout, or a transport failure
/// does not prove the create did not apply, and its metadata must be preserved.
pub(crate) fn is_confirmed_create_rejection(error: &HmsError) -> bool {
    error.is_already_exists()
        || matches!(
            error.server_error(),
            Some(ServerError::InvalidObjectException { .. })
        )
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;

    use super::*;

    #[test]
    fn test_create_namespace_already_exists_keeps_typed_source() {
        let namespace = NamespaceIdent::new("existing".to_string());
        let hms_error = HmsError::from(ServerError::AlreadyExistsException {
            message: "Database existing already exists".to_string(),
        });
        let error = map_create_namespace_error(&namespace, hms_error);

        assert_eq!(error.kind(), ErrorKind::NamespaceAlreadyExists);
        let source = error
            .source()
            .and_then(|source| source.downcast_ref::<HmsError>())
            .expect("the typed HMS error must remain the source");
        assert!(source.is_already_exists());
    }

    #[test]
    fn test_create_table_already_exists_keeps_typed_source() {
        let table = TableIdent::new(NamespaceIdent::new("db".to_string()), "tbl".to_string());
        let hms_error = HmsError::from(ServerError::AlreadyExistsException {
            message: "Table db.tbl already exists".to_string(),
        });
        let error = map_create_table_error(&table, hms_error);

        assert_eq!(error.kind(), ErrorKind::TableAlreadyExists);
        let source = error
            .source()
            .and_then(|source| source.downcast_ref::<HmsError>())
            .expect("the typed HMS error must remain the source");
        assert!(source.is_already_exists());
    }

    #[test]
    fn test_confirmed_create_rejection_is_duplicate_or_invalid_object() {
        for error in [
            ServerError::AlreadyExistsException {
                message: "Table db.tbl already exists".to_string(),
            },
            ServerError::InvalidObjectException {
                message: "Table name is not a valid object name".to_string(),
            },
        ] {
            let error = HmsError::from(error);
            assert!(
                is_confirmed_create_rejection(&error),
                "a confirmed create rejection must delete the metadata: {error:?}"
            );
        }

        for error in [
            ServerError::MetaException {
                message: "generic application error".to_string(),
            },
            ServerError::NoSuchObjectException {
                message: "db does not exist".to_string(),
            },
            ServerError::InvalidOperationException {
                message: "cannot create".to_string(),
            },
        ] {
            let error = HmsError::from(error);
            assert!(
                !is_confirmed_create_rejection(&error),
                "a server rejection that does not confirm failure must keep the metadata: {error:?}"
            );
        }
    }
}
