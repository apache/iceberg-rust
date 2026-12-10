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

use std::sync::Arc;

use crate::io::FileIO;
use crate::io::object_cache::ObjectCache;
use crate::runtime::Runtime;
use crate::spec::ManifestReader;

/// Returns a [`ManifestReader`] with caching disabled, so every read runs the
/// reader's own fetch and parse.
pub(crate) fn uncached_manifest_reader(file_io: FileIO, runtime: Runtime) -> ManifestReader {
    ManifestReader::new(
        file_io,
        runtime,
        Arc::new(ObjectCache::with_disabled_cache()),
    )
}
