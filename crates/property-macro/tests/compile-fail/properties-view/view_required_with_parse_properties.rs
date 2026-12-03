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

use iceberg_property_macro::properties_view;

fn parse_value(
    _properties: &HashMap<String, String>,
    _key: &str,
    _additional_keys: &[&str],
    default: String,
) -> iceberg::Result<String> {
    Ok(default)
}

properties_view! {
    struct RequiredWithParseProperties {
        #[property(
            key = "value",
            additional_keys = ["legacy"],
            required,
            parse_properties_with = parse_value
        )]
        value: String,
    }
}

fn main() {}
