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

use serde::{Deserialize, Serialize};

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
    required_column_projections: Vec<RequiredColumnProjection>,
    /// The predicate limiting which rows a reader may return.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    required_row_filter: Option<serde_json::Value>,
}

impl ReadRestrictions {
    /// Returns the columns whose values must be transformed when read.
    pub fn required_column_projections(&self) -> &[RequiredColumnProjection] {
        &self.required_column_projections
    }

    /// Returns true when the restrictions impose nothing on a read.
    pub fn is_empty(&self) -> bool {
        self.required_column_projections.is_empty()
            && match &self.required_row_filter {
                None | Some(serde_json::Value::Bool(true)) => true,
                Some(serde_json::Value::Object(expression)) => {
                    expression.get("type").and_then(serde_json::Value::as_str) == Some("true")
                }
                _ => false,
            }
    }
}

/// A column whose values must be transformed when the table is read.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub struct RequiredColumnProjection {
    field_id: i32,
    action: String,
}

impl RequiredColumnProjection {
    /// Returns the ID of the field the action applies to.
    pub fn field_id(&self) -> i32 {
        self.field_id
    }

    /// Returns the name of the action a reader must apply to the field's values.
    pub fn action(&self) -> &str {
        &self.action
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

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
                {"field-id": 8, "action": "some-future-action"},
            ],
            "required-row-filter": {
                "type": "eq",
                "left": {"type": "reference", "id": 14},
                "right": {"type": "literal", "value": "US"},
            },
        });
        let expected = ReadRestrictions {
            required_column_projections: vec![
                RequiredColumnProjection {
                    field_id: 4,
                    action: "show-last-4".to_string(),
                },
                RequiredColumnProjection {
                    field_id: 6,
                    action: "replace-with-null".to_string(),
                },
                RequiredColumnProjection {
                    field_id: 8,
                    action: "some-future-action".to_string(),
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
    fn always_true_row_filter_imposes_nothing() {
        for filter in [
            json!(true),
            json!({"type": "true"}),
            json!({"type": "true", "extra": 1}),
        ] {
            let restrictions: ReadRestrictions = serde_json::from_value(json!({
                "required-row-filter": filter,
            }))
            .unwrap();
            assert!(restrictions.is_empty());
        }
    }

    #[test]
    fn false_row_filter_is_not_empty() {
        let restrictions: ReadRestrictions = serde_json::from_value(json!({
            "required-row-filter": false,
        }))
        .unwrap();
        assert!(!restrictions.is_empty());
    }

    #[test]
    fn projections_with_true_filter_are_not_empty() {
        for filter in [json!(true), json!({"type": "true"})] {
            let restrictions: ReadRestrictions = serde_json::from_value(json!({
                "required-column-projections": [{"field-id": 4, "action": "some-future-action"}],
                "required-row-filter": filter,
            }))
            .unwrap();
            assert!(!restrictions.is_empty());
        }
    }

    #[test]
    fn required_column_projection_ignores_unknown_fields() {
        let projection: RequiredColumnProjection = serde_json::from_value(json!({
            "field-id": 4,
            "action": "mask-alphanum",
            "param": "x",
        }))
        .unwrap();

        assert_eq!(projection, RequiredColumnProjection {
            field_id: 4,
            action: "mask-alphanum".to_string(),
        });
        assert_eq!(projection.field_id(), 4);
        assert_eq!(projection.action(), "mask-alphanum");
    }

    #[test]
    fn required_column_projection_requires_field_id_and_action() {
        for json in [json!({"action": "mask-alphanum"}), json!({"field-id": 4})] {
            assert!(
                serde_json::from_value::<RequiredColumnProjection>(json.clone()).is_err(),
                "expected an error for {json}"
            );
        }
    }
}
