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

//! Per-column metrics modes selected with the `write.metadata.metrics.*` table properties.

use std::collections::HashMap;

use crate::metadata_columns::{
    RESERVED_FIELD_ID_DELETE_FILE_PATH, RESERVED_FIELD_ID_DELETE_FILE_POS,
};
use crate::spec::{Schema, TableProperties};

/// How much column metrics a data file records for a column, like Java's `MetricsModes`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MetricsMode {
    /// Record nothing: no column size, value count, null count, NaN count or bounds.
    None,
    /// Record the column size and the value, null and NaN counts, but no bounds.
    Counts,
    /// Record counts and bounds. The writer does not truncate the bounds yet, so this
    /// is the same as [`MetricsMode::Full`].
    Truncate,
    /// Record counts and bounds.
    Full,
}

impl MetricsMode {
    /// Parses `none`, `counts`, `full` or `truncate(N)`, ignoring case. Returns `None` for
    /// anything else.
    fn parse(value: &str) -> Option<Self> {
        let lowercase = value.to_lowercase();
        match lowercase.as_str() {
            "none" => Some(Self::None),
            "counts" => Some(Self::Counts),
            "full" => Some(Self::Full),
            _ => lowercase
                .strip_prefix("truncate(")
                .and_then(|rest| rest.strip_suffix(')'))
                .filter(|length| !length.is_empty() && length.bytes().all(|b| b.is_ascii_digit()))
                .and_then(|length| length.parse::<i32>().ok())
                .filter(|length| *length > 0)
                .map(|_| Self::Truncate),
        }
    }

    /// Whether the column's size and value, null and NaN counts are recorded.
    pub(crate) fn has_counts(self) -> bool {
        self != Self::None
    }

    /// Whether the column's lower and upper bounds are recorded.
    pub(crate) fn has_bounds(self) -> bool {
        matches!(self, Self::Truncate | Self::Full)
    }
}

/// The metrics mode of every column of a written file.
#[derive(Clone, Debug)]
pub(crate) struct MetricsModes {
    default_mode: MetricsMode,
    column_modes: HashMap<i32, MetricsMode>,
}

impl Default for MetricsModes {
    /// Records counts and bounds for every column.
    fn default() -> Self {
        Self {
            default_mode: MetricsMode::Full,
            column_modes: HashMap::new(),
        }
    }
}

impl MetricsModes {
    /// Like Java's `MetricsConfig.forPositionDelete`: full metrics for the `file_path` and
    /// `pos` columns and none for every other column, such as the optional `row`.
    pub(crate) fn for_position_delete() -> Self {
        Self {
            default_mode: MetricsMode::None,
            column_modes: HashMap::from([
                (RESERVED_FIELD_ID_DELETE_FILE_PATH, MetricsMode::Full),
                (RESERVED_FIELD_ID_DELETE_FILE_POS, MetricsMode::Full),
            ]),
        }
    }

    /// Reads `write.metadata.metrics.default` and `write.metadata.metrics.column.<name>`,
    /// resolving the column names against `schema`. Like Java's `MetricsConfig`, an invalid
    /// mode is ignored with a warning (the default stays `full`, a column keeps the default
    /// mode) and a column name that is not in the schema is ignored.
    pub(crate) fn new(table_props: &TableProperties<'_>, schema: &Schema) -> Self {
        let properties = table_props.raw();
        let mut modes = Self::default();
        if let Some(mode) = properties
            .get(TableProperties::PROPERTY_METRICS_DEFAULT)
            .and_then(|value| Self::parse_or_warn(value, "default"))
        {
            modes.default_mode = mode;
        }
        for (key, value) in properties {
            let Some(column) = key.strip_prefix(TableProperties::PROPERTY_METRICS_COLUMN_PREFIX)
            else {
                continue;
            };
            let Some(mode) = Self::parse_or_warn(value, &format!("column {column}")) else {
                continue;
            };
            if let Some(field_id) = schema.field_id_by_name(column) {
                modes.column_modes.insert(field_id, mode);
            }
        }
        modes
    }

    fn parse_or_warn(value: &str, what: &str) -> Option<MetricsMode> {
        let mode = MetricsMode::parse(value);
        if mode.is_none() {
            tracing::warn!("Ignoring invalid metrics mode for {what}: {value}");
        }
        mode
    }

    /// The mode of the column with the given field id.
    pub(crate) fn mode(&self, field_id: i32) -> MetricsMode {
        self.column_modes
            .get(&field_id)
            .copied()
            .unwrap_or(self.default_mode)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use crate::spec::{NestedField, PrimitiveType, Type};

    fn schema() -> Schema {
        Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::optional(2, "data", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .unwrap()
    }

    fn modes(properties: &[(&str, &str)]) -> MetricsModes {
        let properties: HashMap<String, String> = properties
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        MetricsModes::new(&TableProperties::new(&properties), &schema())
    }

    #[test]
    fn test_parse_modes() {
        assert_eq!(MetricsMode::parse("none"), Some(MetricsMode::None));
        assert_eq!(MetricsMode::parse("COUNTS"), Some(MetricsMode::Counts));
        assert_eq!(MetricsMode::parse("FULL"), Some(MetricsMode::Full));
        assert_eq!(
            MetricsMode::parse("truncate(16)"),
            Some(MetricsMode::Truncate)
        );
        for invalid in [
            "",
            "all",
            "truncate",
            "truncate()",
            "truncate(-1)",
            "truncate(0)",
            "truncate(x)",
            " none",
        ] {
            assert!(MetricsMode::parse(invalid).is_none(), "{invalid}");
        }
    }

    #[test]
    fn test_default_records_everything() {
        let modes = modes(&[]);
        for field_id in [1, 2, 99] {
            assert!(modes.mode(field_id).has_counts());
            assert!(modes.mode(field_id).has_bounds());
        }
    }

    #[test]
    fn test_default_and_column_override() {
        let modes = modes(&[
            ("write.metadata.metrics.default", "none"),
            ("write.metadata.metrics.column.data", "counts"),
            ("write.metadata.metrics.column.missing", "full"),
        ]);
        assert_eq!(modes.mode(1), MetricsMode::None);
        assert_eq!(modes.mode(2), MetricsMode::Counts);
        assert!(!modes.mode(1).has_counts());
        assert!(modes.mode(2).has_counts());
        assert!(!modes.mode(2).has_bounds());
    }

    #[test]
    fn test_invalid_default_falls_back_to_full() {
        let modes = modes(&[("write.metadata.metrics.default", "some")]);
        assert_eq!(modes.mode(1), MetricsMode::Full);
        assert_eq!(modes.mode(2), MetricsMode::Full);
    }

    #[test]
    fn test_invalid_column_mode_keeps_the_default_mode() {
        let modes = modes(&[
            ("write.metadata.metrics.default", "counts"),
            ("write.metadata.metrics.column.id", "some"),
            ("write.metadata.metrics.column.data", "none"),
        ]);
        assert_eq!(modes.mode(1), MetricsMode::Counts);
        assert_eq!(modes.mode(2), MetricsMode::None);
    }

    #[test]
    fn test_position_delete_modes() {
        let modes = MetricsModes::for_position_delete();
        assert_eq!(
            modes.mode(RESERVED_FIELD_ID_DELETE_FILE_PATH),
            MetricsMode::Full
        );
        assert_eq!(
            modes.mode(RESERVED_FIELD_ID_DELETE_FILE_POS),
            MetricsMode::Full
        );
        assert_eq!(modes.mode(2147483000), MetricsMode::None);
        assert_eq!(modes.mode(5), MetricsMode::None);
    }
}
