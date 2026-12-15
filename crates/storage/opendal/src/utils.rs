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

pub(crate) fn is_truthy(value: &str) -> bool {
    ["true", "t", "1", "on"].contains(&value.to_lowercase().as_str())
}

/// Convert an opendal error into an iceberg error.
pub(crate) fn from_opendal_error(e: opendal::Error) -> iceberg::Error {
    iceberg::Error::new(
        iceberg::ErrorKind::Unexpected,
        "Failure in doing io operation",
    )
    .with_source(e)
}

pub(crate) fn listing_paths(location: &str, relative: &str) -> (String, String) {
    let relative = relative.trim_start_matches('/');
    let origin = &location[..location.len() - relative.len()];
    let origin = if origin.is_empty() || origin.ends_with('/') {
        origin.to_owned()
    } else {
        format!("{origin}/")
    };
    let prefix = if relative.is_empty() {
        String::new()
    } else {
        format!("{}/", relative.trim_end_matches('/'))
    };
    (origin, prefix)
}

pub(crate) fn listed_location(origin: &str, relative: &str) -> String {
    format!("{origin}{relative}")
}

#[cfg(test)]
mod listing_tests {
    use super::{listed_location, listing_paths};

    #[test]
    fn listing_paths_preserve_uri_roots() {
        for (location, relative, origin, prefix) in [
            ("s3://bucket", "", "s3://bucket/", ""),
            ("s3a://bucket/table", "table", "s3a://bucket/", "table/"),
            ("file:/tmp/table", "/tmp/table", "file:/", "tmp/table/"),
            ("/tmp/table/", "/tmp/table/", "/", "tmp/table/"),
        ] {
            assert_eq!(
                listing_paths(location, relative),
                (origin.to_owned(), prefix.to_owned())
            );
            assert_eq!(listed_location(origin, "entry"), format!("{origin}entry"));
        }
    }
}
