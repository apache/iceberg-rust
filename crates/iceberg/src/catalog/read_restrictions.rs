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

//! Catalog-provided read restrictions for tables.

use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// Restrictions a catalog applies when a table is read, such as masking column
/// values or filtering rows.
///
/// Read restrictions come from the catalog with each load and are not part of
/// the table metadata. A reader that cannot apply them must fail the read.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub struct ReadRestrictions {
    /// Columns whose values must be transformed before they are returned.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    required_column_projections: Vec<ColumnProjection>,
    /// The predicate limiting which rows a reader may return.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    required_row_filter: Option<serde_json::Value>,
}

impl ReadRestrictions {
    /// Returns the columns whose values must be transformed when read.
    pub fn required_column_projections(&self) -> &[ColumnProjection] {
        &self.required_column_projections
    }

    /// Returns true when the restrictions impose nothing on a read.
    pub fn is_empty(&self) -> bool {
        self.required_column_projections.is_empty() && self.required_row_filter.is_none()
    }
}

/// A column whose values must be transformed when the table is read.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub struct ColumnProjection {
    field_id: i32,
    action: ProjectionAction,
}

impl ColumnProjection {
    /// Returns the ID of the field the action applies to.
    pub fn field_id(&self) -> i32 {
        self.field_id
    }

    /// Returns the action a reader must apply to the field's values.
    pub fn action(&self) -> &ProjectionAction {
        &self.action
    }
}

/// The transformation a [`ColumnProjection`] requires for a column.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProjectionAction {
    /// Replaces digits with `n` and other characters with `x`, keeping `(`,
    /// `)`, `,`, `.`, `-` and `@`.
    MaskAlphanum,
    /// Replaces the value with a type-specific fixed value.
    MaskToFixedValue,
    /// Replaces the value with null.
    ReplaceWithNull,
    /// Keeps the first four characters and masks the rest as
    /// [`MaskAlphanum`](Self::MaskAlphanum) does.
    ShowFirst4,
    /// Keeps the last four characters and masks the rest as
    /// [`MaskAlphanum`](Self::MaskAlphanum) does.
    ShowLast4,
    /// Truncates the value to year precision.
    TruncateToYear,
    /// Truncates the value to year and month precision.
    TruncateToMonth,
    /// Applies a SHA-256 digest that is deterministic across queries and readers.
    Sha256Global,
    /// Applies a SHA-256 digest with a per-query salt, consistent within a query.
    Sha256QueryLocal,
    /// An action name this version does not know.
    Unknown(String),
}

impl ProjectionAction {
    fn spec_name(&self) -> &str {
        match self {
            Self::MaskAlphanum => "mask-alphanum",
            Self::MaskToFixedValue => "mask-to-fixed-value",
            Self::ReplaceWithNull => "replace-with-null",
            Self::ShowFirst4 => "show-first-4",
            Self::ShowLast4 => "show-last-4",
            Self::TruncateToYear => "truncate-to-year",
            Self::TruncateToMonth => "truncate-to-month",
            Self::Sha256Global => "sha-256-global",
            Self::Sha256QueryLocal => "sha-256-query-local",
            Self::Unknown(name) => name,
        }
    }
}

impl Serialize for ProjectionAction {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where S: Serializer {
        serializer.serialize_str(self.spec_name())
    }
}

impl<'de> Deserialize<'de> for ProjectionAction {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where D: Deserializer<'de> {
        let name = String::deserialize(deserializer)?;
        Ok(match name.as_str() {
            "mask-alphanum" => Self::MaskAlphanum,
            "mask-to-fixed-value" => Self::MaskToFixedValue,
            "replace-with-null" => Self::ReplaceWithNull,
            "show-first-4" => Self::ShowFirst4,
            "show-last-4" => Self::ShowLast4,
            "truncate-to-year" => Self::TruncateToYear,
            "truncate-to-month" => Self::TruncateToMonth,
            "sha-256-global" => Self::Sha256Global,
            "sha-256-query-local" => Self::Sha256QueryLocal,
            _ => Self::Unknown(name),
        })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn projection_actions_round_trip_through_json() {
        let names = [
            ("mask-alphanum", ProjectionAction::MaskAlphanum),
            ("mask-to-fixed-value", ProjectionAction::MaskToFixedValue),
            ("replace-with-null", ProjectionAction::ReplaceWithNull),
            ("show-first-4", ProjectionAction::ShowFirst4),
            ("show-last-4", ProjectionAction::ShowLast4),
            ("truncate-to-year", ProjectionAction::TruncateToYear),
            ("truncate-to-month", ProjectionAction::TruncateToMonth),
            ("sha-256-global", ProjectionAction::Sha256Global),
            ("sha-256-query-local", ProjectionAction::Sha256QueryLocal),
        ];
        for (name, expected) in names {
            let action: ProjectionAction = serde_json::from_value(json!(name)).unwrap();
            assert_eq!(action, expected);
            assert_eq!(serde_json::to_value(&action).unwrap(), json!(name));
        }
    }

    #[test]
    fn unknown_action_round_trips_through_json() {
        let action: ProjectionAction = serde_json::from_value(json!("some-future-action")).unwrap();

        assert_eq!(
            action,
            ProjectionAction::Unknown("some-future-action".to_string())
        );
        assert_eq!(
            serde_json::to_value(&action).unwrap(),
            json!("some-future-action")
        );
    }

    #[test]
    fn absent_or_null_restriction_parts_impose_nothing() {
        for json in [
            json!({}),
            json!({"required-column-projections": []}),
            json!({"required-row-filter": null}),
            json!({"required-column-projections": [], "required-row-filter": null}),
        ] {
            let restrictions: ReadRestrictions = serde_json::from_value(json).unwrap();

            assert_eq!(restrictions.required_column_projections(), []);
            assert!(restrictions.is_empty());
            assert_eq!(serde_json::to_value(&restrictions).unwrap(), json!({}));
        }
    }

    #[test]
    fn read_restrictions_round_trip_through_json() {
        let json = json!({
            "required-column-projections": [
                {"field-id": 4, "action": "show-last-4"},
                {"field-id": 6, "action": "replace-with-null"},
            ],
            "required-row-filter": {
                "type": "eq",
                "left": {"type": "reference", "id": 14},
                "right": {"type": "literal", "value": "US"},
            },
        });
        let expected = ReadRestrictions {
            required_column_projections: vec![
                ColumnProjection {
                    field_id: 4,
                    action: ProjectionAction::ShowLast4,
                },
                ColumnProjection {
                    field_id: 6,
                    action: ProjectionAction::ReplaceWithNull,
                },
            ],
            required_row_filter: Some(json!({
                "type": "eq",
                "left": {"type": "reference", "id": 14},
                "right": {"type": "literal", "value": "US"},
            })),
        };

        let restrictions: ReadRestrictions = serde_json::from_value(json.clone()).unwrap();

        assert_eq!(restrictions, expected);
        assert_eq!(serde_json::to_value(&restrictions).unwrap(), json);
    }

    #[test]
    fn read_restrictions_with_projections_or_filter_are_not_empty() {
        let named_action: ReadRestrictions = serde_json::from_value(json!({
            "required-column-projections": [{"field-id": 4, "action": "show-last-4"}],
        }))
        .unwrap();
        let unknown_action: ReadRestrictions = serde_json::from_value(json!({
            "required-column-projections": [{"field-id": 4, "action": "some-future-action"}],
        }))
        .unwrap();
        let empty_object_filter: ReadRestrictions = serde_json::from_value(json!({
            "required-row-filter": {},
        }))
        .unwrap();
        let row_filter: ReadRestrictions = serde_json::from_value(json!({
            "required-row-filter": {"type": "eq"},
        }))
        .unwrap();

        assert!(!named_action.is_empty());
        assert!(!unknown_action.is_empty());
        assert!(!empty_object_filter.is_empty());
        assert!(!row_filter.is_empty());
    }

    #[test]
    fn column_projection_ignores_unknown_fields() {
        let projection: ColumnProjection = serde_json::from_value(json!({
            "field-id": 4,
            "action": "mask-alphanum",
            "param": "x",
        }))
        .unwrap();

        assert_eq!(projection, ColumnProjection {
            field_id: 4,
            action: ProjectionAction::MaskAlphanum,
        });
        assert_eq!(projection.field_id(), 4);
        assert_eq!(projection.action(), &ProjectionAction::MaskAlphanum);
    }

    #[test]
    fn column_projection_requires_field_id_and_action() {
        for json in [json!({"action": "mask-alphanum"}), json!({"field-id": 4})] {
            assert!(
                serde_json::from_value::<ColumnProjection>(json.clone()).is_err(),
                "expected an error for {json}"
            );
        }
    }
}
