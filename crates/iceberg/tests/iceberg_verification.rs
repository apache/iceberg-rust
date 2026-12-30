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

//! Shared Iceberg verification fixtures.
//!
//! This harness expects `apache/iceberg-verification` at commit
//! `1ef6b840ed5a967718b79f3c8e38403471d9da06`, the revision pinned by the
//! "Check out Iceberg verification fixtures" step in `.github/workflows/ci.yml`.
//! That repository publishes no tags, so the pin is a commit SHA.
//!
//! To run locally:
//!
//! ```text
//! git clone https://github.com/apache/iceberg-verification.git
//! git -C iceberg-verification checkout 1ef6b840ed5a967718b79f3c8e38403471d9da06
//! ICEBERG_VERIFICATION_DIR="$PWD/iceberg-verification" \
//!   cargo test --package iceberg --test iceberg_verification
//! ```
//!
//! Without `ICEBERG_VERIFICATION_DIR` the fixture tests skip, unless `CI` is
//! set, in which case a missing fixture directory is an error.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::path::{Path, PathBuf};

use iceberg::spec::{NestedField, NestedFieldRef, PrimitiveType, Schema, Type};
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum NormativeLevel {
    Must,
    Should,
}

#[derive(Deserialize)]
struct Case {
    id: String,
    valid: bool,
    input: Value,
    decoded: Option<Value>,
    canonical: Option<String>,
    normative_level: Option<NormativeLevel>,
}

#[derive(Deserialize)]
struct Cases {
    cases: Vec<Case>,
}

struct CaseRecorder<'a> {
    unused_skips: BTreeMap<&'a str, &'a str>,
    failures: Vec<String>,
}

impl<'a> CaseRecorder<'a> {
    fn new(skips: &BTreeMap<&'a str, &'a str>) -> Self {
        Self {
            unused_skips: skips.clone(),
            failures: Vec::new(),
        }
    }

    fn record(
        &mut self,
        key: &str,
        normative_level: Option<&NormativeLevel>,
        differences: Vec<String>,
    ) {
        let status = match (self.unused_skips.remove(key), differences.is_empty()) {
            (Some(reason), false) if !reason.trim().is_empty() => {
                println!("  skip reason: {reason}");
                "skip"
            }
            (Some(_), true) => {
                self.failures
                    .push(format!("{key}: now passes; remove it from the skip list"));
                "fail"
            }
            (Some(_), false) => {
                self.failures
                    .push(format!("{key}: skip entry must explain the difference"));
                "fail"
            }
            (None, true) => "pass",
            (None, false) if matches!(normative_level, Some(NormativeLevel::Should)) => {
                "advisory_fail"
            }
            (None, false) => {
                self.failures
                    .push(format!("{key}: {}", differences.join("; ")));
                "fail"
            }
        };
        println!("{status} {key}");
        for difference in differences {
            println!("  {difference}");
        }
    }

    fn finish(mut self) -> Result<(), String> {
        self.failures.extend(
            self.unused_skips
                .keys()
                .map(|key| format!("{key}: skip entry did not match a case")),
        );
        if self.failures.is_empty() {
            Ok(())
        } else {
            Err(self.failures.join("\n"))
        }
    }
}

fn run_surface(
    root: &Path,
    surface: &str,
    subdirectories: &[&str],
    skips: &BTreeMap<&str, &str>,
    mut compare: impl FnMut(&Case) -> Vec<String>,
) -> Result<(), String> {
    let mut recorder = CaseRecorder::new(skips);
    for subdirectory in subdirectories {
        let path = root.join(surface).join(subdirectory).join("cases.json");
        let file =
            std::fs::File::open(&path).map_err(|err| format!("{}: {err}", path.display()))?;
        let cases: Cases = serde_json::from_reader(std::io::BufReader::new(file))
            .map_err(|err| format!("{}: {err}", path.display()))?;
        if cases.cases.is_empty() {
            return Err(format!("{}: no cases", path.display()));
        }
        for case in cases.cases {
            let key = format!("{subdirectory}/{}", case.id);
            let differences = compare(&case);
            recorder.record(&key, case.normative_level.as_ref(), differences);
        }
    }
    recorder.finish()
}

fn diff_json(expected: &Value, actual: &Value, path: &str, differences: &mut Vec<String>) {
    match (expected, actual) {
        (Value::Object(expected_map), Value::Object(actual_map)) => {
            for (key, expected_value) in expected_map {
                let child = if path.is_empty() {
                    key.clone()
                } else {
                    format!("{path}.{key}")
                };
                match actual_map.get(key) {
                    Some(actual_value) => {
                        diff_json(expected_value, actual_value, &child, differences);
                    }
                    None => {
                        differences.push(format!("{child}: missing, expected {expected_value}"));
                    }
                }
            }
            for (key, actual_value) in actual_map {
                if !expected_map.contains_key(key) {
                    let child = if path.is_empty() {
                        key.clone()
                    } else {
                        format!("{path}.{key}")
                    };
                    differences.push(format!("{child}: unexpected {actual_value}"));
                }
            }
        }
        (Value::Array(expected_items), Value::Array(actual_items)) => {
            for (index, (expected_item, actual_item)) in
                expected_items.iter().zip(actual_items.iter()).enumerate()
            {
                diff_json(
                    expected_item,
                    actual_item,
                    &format!("{path}[{index}]"),
                    differences,
                );
            }
            if expected_items.len() != actual_items.len() {
                let label = if path.is_empty() { "length" } else { path };
                differences.push(format!(
                    "{label}: expected {} elements, got {}",
                    expected_items.len(),
                    actual_items.len()
                ));
            }
        }
        _ if expected != actual => {
            let label = if path.is_empty() { "value" } else { path };
            differences.push(format!("{label}: expected {expected}, got {actual}"));
        }
        _ => {}
    }
}

fn json_int_set(value: &Value) -> Option<BTreeSet<i64>> {
    value.as_array()?.iter().map(Value::as_i64).collect()
}

fn diff_schema_decoded(expected: &Value, actual: &Value, differences: &mut Vec<String>) {
    let (Some(expected_obj), Some(actual_obj)) = (expected.as_object(), actual.as_object()) else {
        diff_json(expected, actual, "decoded", differences);
        return;
    };
    for (key, expected_value) in expected_obj {
        match (key.as_str(), actual_obj.get(key)) {
            ("identifier-field-ids", Some(actual_value)) => {
                match (json_int_set(expected_value), json_int_set(actual_value)) {
                    (Some(exp), Some(act)) if exp == act => {}
                    (Some(exp), Some(act)) => differences.push(format!(
                        "identifier-field-ids: expected {}, got {}",
                        json!(exp),
                        json!(act)
                    )),
                    _ => diff_json(expected_value, actual_value, key, differences),
                }
            }
            (_, Some(actual_value)) => diff_json(expected_value, actual_value, key, differences),
            (_, None) => differences.push(format!("{key}: missing, expected {expected_value}")),
        }
    }
    for (key, actual_value) in actual_obj {
        if !expected_obj.contains_key(key) {
            differences.push(format!("{key}: unexpected {actual_value}"));
        }
    }
}

fn parameterized_primitive_to_decoded_json(primitive: &PrimitiveType) -> Option<Value> {
    match primitive {
        PrimitiveType::Decimal { precision, scale } => {
            Some(json!({"type": "decimal", "precision": precision, "scale": scale}))
        }
        PrimitiveType::Fixed(length) => Some(json!({"type": "fixed", "length": length})),
        PrimitiveType::Geometry(geometry) => {
            Some(json!({"type": "geometry", "crs": geometry.crs()}))
        }
        PrimitiveType::Geography(geography) => Some(json!({
            "type": "geography",
            "crs": geography.crs(),
            "algorithm": geography.algorithm(),
        })),
        _ => None,
    }
}

/// Maps a parsed [`Type`] to the fixture's `decoded` JSON shape.
///
/// The fixtures decode every type as an object, including primitives that
/// Iceberg serializes as a bare string, and spell out the parameters of
/// `decimal`, `fixed`, `geometry`, and `geography`.
fn type_to_decoded_json(ty: &Type) -> Value {
    match ty {
        Type::Primitive(primitive) => parameterized_primitive_to_decoded_json(primitive)
            .unwrap_or_else(|| json!({"type": primitive.to_string()})),
        Type::Struct(strukt) => json!({
            "type": "struct",
            "fields": strukt
                .fields()
                .iter()
                .map(|field| json!({
                    "id": field.id,
                    "name": field.name,
                    "required": field.required,
                    "type": type_to_decoded_json(&field.field_type),
                }))
                .collect::<Vec<_>>(),
        }),
        Type::List(list) => json!({
            "type": "list",
            "element-id": list.element_field.id,
            "element-required": list.element_field.required,
            "element": type_to_decoded_json(&list.element_field.field_type),
        }),
        Type::Map(map) => json!({
            "type": "map",
            "key-id": map.key_field.id,
            "key": type_to_decoded_json(&map.key_field.field_type),
            "value-id": map.value_field.id,
            "value-required": map.value_field.required,
            "value": type_to_decoded_json(&map.value_field.field_type),
        }),
        Type::Variant(_) => json!({"type": "variant"}),
    }
}

/// Maps a field's [`Type`] to the `table-spec/schema` `decoded.fields[*].type` shape.
///
/// Nested types become their bare container names (`struct`, `list`, `map`) because
/// their children are emitted as separate rows; parameterized primitives become
/// objects with their decoded parameters, and all other types become their bare names.
fn schema_field_type_to_decoded_json(ty: &Type) -> Value {
    match ty {
        Type::Primitive(primitive) => parameterized_primitive_to_decoded_json(primitive)
            .unwrap_or_else(|| json!(primitive.to_string())),
        Type::Struct(_) => json!("struct"),
        Type::List(_) => json!("list"),
        Type::Map(_) => json!("map"),
        Type::Variant(_) => json!("variant"),
    }
}

fn append_schema_field_row(field: &NestedField, parent: Option<i32>, rows: &mut Vec<Value>) {
    rows.push(json!({
        "id": field.id,
        "name": field.name,
        "parent": parent,
        "required": field.required,
        "type": schema_field_type_to_decoded_json(&field.field_type),
        "doc": field.doc,
    }));
    match field.field_type.as_ref() {
        Type::Struct(struct_type) => {
            append_schema_rows(struct_type.fields(), Some(field.id), rows);
        }
        Type::List(list_type) => {
            append_schema_field_row(&list_type.element_field, Some(field.id), rows);
        }
        Type::Map(map_type) => {
            append_schema_field_row(&map_type.key_field, Some(field.id), rows);
            append_schema_field_row(&map_type.value_field, Some(field.id), rows);
        }
        Type::Primitive(_) | Type::Variant(_) => {}
    }
}

fn append_schema_rows(fields: &[NestedFieldRef], parent: Option<i32>, rows: &mut Vec<Value>) {
    for field in fields {
        append_schema_field_row(field, parent, rows);
    }
}

/// Projects a parsed [`Schema`] to the `table-spec/schema` `decoded` shape using
/// public accessors only, preserving field document order.
fn schema_to_decoded_json(schema: &Schema) -> Value {
    let mut rows = Vec::new();
    append_schema_rows(schema.as_struct().fields(), None, &mut rows);
    let identifier_field_ids: BTreeSet<i32> = schema.identifier_field_ids().collect();
    json!({
        "schema-id": schema.schema_id(),
        "identifier-field-ids": identifier_field_ids,
        "fields": rows,
    })
}

fn compare_type_case(case: &Case) -> Vec<String> {
    match serde_json::from_value::<Type>(case.input.clone()) {
        Ok(parsed) if case.valid => {
            let mut differences = Vec::new();
            if let Some(canonical) = &case.canonical {
                match serde_json::to_value(&parsed) {
                    Ok(serialized) if serialized.as_str() == Some(canonical) => {}
                    Ok(serialized) => differences.push(format!(
                        "canonical: expected {}, got {serialized}",
                        json!(canonical)
                    )),
                    Err(err) => differences.push(format!("canonical: serialize failed: {err}")),
                }
            }
            let decoded = type_to_decoded_json(&parsed);
            match &case.decoded {
                Some(expected) => diff_json(expected, &decoded, "decoded", &mut differences),
                None => differences.push("decoded: missing in fixture".into()),
            }
            differences
        }
        Ok(parsed) => vec![format!("expected rejection, got {parsed}")],
        Err(err) if case.valid => vec![format!("expected a type, got {err}")],
        Err(_) => Vec::new(),
    }
}

fn compare_schema_case(case: &Case) -> Vec<String> {
    match serde_json::from_value::<Schema>(case.input.clone()) {
        Ok(parsed) if case.valid => {
            let mut differences = Vec::new();
            let decoded = schema_to_decoded_json(&parsed);
            match &case.decoded {
                Some(expected) => diff_schema_decoded(expected, &decoded, &mut differences),
                None => differences.push("decoded: missing in fixture".into()),
            }
            differences
        }
        Ok(parsed) => vec![format!(
            "expected rejection, got {}",
            schema_to_decoded_json(&parsed)
        )],
        Err(err) if case.valid => vec![format!("expected a schema, got {err}")],
        Err(_) => Vec::new(),
    }
}

/// Resolves the fixture directory, or decides whether a missing one is a skip.
///
/// Locally a missing `ICEBERG_VERIFICATION_DIR` skips the fixture test. In CI
/// (`CI` set) the public fixture repository is always checked out, so a missing
/// directory means the workflow is misconfigured and the test fails instead.
fn fixture_root(dir: Option<&OsStr>, in_ci: bool) -> Result<Option<&Path>, String> {
    match dir {
        Some(dir) => Ok(Some(Path::new(dir))),
        None if in_ci => Err(
            "ICEBERG_VERIFICATION_DIR is unset in CI; the verification fixtures must be checked out"
                .into(),
        ),
        None => {
            println!("skip: ICEBERG_VERIFICATION_DIR is unset");
            Ok(None)
        }
    }
}

fn env_fixture_root() -> Result<Option<PathBuf>, String> {
    let dir = std::env::var_os("ICEBERG_VERIFICATION_DIR");
    fixture_root(dir.as_deref(), std::env::var_os("CI").is_some())
        .map(|root| root.map(Path::to_path_buf))
}

#[test]
fn verifies_types_fixtures() -> Result<(), String> {
    let Some(root) = env_fixture_root()? else {
        return Ok(());
    };
    run_surface(
        &root,
        "table-spec/types",
        &["primitive", "nested", "variant", "geospatial"],
        &BTreeMap::new(),
        compare_type_case,
    )
}

#[test]
fn verifies_schema_fixtures() -> Result<(), String> {
    let Some(root) = env_fixture_root()? else {
        return Ok(());
    };
    run_surface(
        &root,
        "table-spec/schema",
        &["core", "unknown"],
        &BTreeMap::new(),
        compare_schema_case,
    )
}

#[test]
fn reports_differences_and_rejects_stale_skips() -> Result<(), Box<dyn std::error::Error>> {
    let temp = tempfile::tempdir()?;
    let surface = "table-spec/example";
    let subdir = "core";
    std::fs::create_dir_all(temp.path().join(surface).join(subdir))?;
    std::fs::write(
        temp.path().join(surface).join(subdir).join("cases.json"),
        r#"{"cases":[
            {"id":"must", "valid":true, "input":"int"},
            {"id":"should", "valid":true, "input":"int", "normative_level":"should"}
        ]}"#,
    )?;

    let mismatches = |_: &Case| vec!["first mismatch".into(), "second mismatch".into()];
    let skips = BTreeMap::from([("core/must", "unsupported in this test")]);
    assert_eq!(
        run_surface(temp.path(), surface, &[subdir], &skips, mismatches),
        Ok(())
    );
    assert_eq!(
        run_surface(
            temp.path(),
            surface,
            &[subdir],
            &BTreeMap::new(),
            mismatches
        ),
        Err("core/must: first mismatch; second mismatch".into()),
    );
    assert_eq!(
        run_surface(temp.path(), surface, &[subdir], &skips, |_| Vec::new()),
        Err("core/must: now passes; remove it from the skip list".into()),
    );
    let blank_skips = BTreeMap::from([("core/must", "")]);
    assert_eq!(
        run_surface(temp.path(), surface, &[subdir], &blank_skips, mismatches),
        Err("core/must: skip entry must explain the difference".into()),
    );
    Ok(())
}

#[test]
fn multi_subdir_surface_skip() -> Result<(), Box<dyn std::error::Error>> {
    let temp = tempfile::tempdir()?;
    let surface = temp.path().join("table-spec/schema");
    std::fs::create_dir_all(surface.join("core"))?;
    std::fs::create_dir_all(surface.join("unknown"))?;
    std::fs::write(
        surface.join("core/cases.json"),
        r#"{"cases":[{"id":"primitive","valid":true,"input":"int"}]}"#,
    )?;
    std::fs::write(
        surface.join("unknown/cases.json"),
        r#"{"cases":[{"id":"reject-unknown-required","valid":false,"input":"unknown"}]}"#,
    )?;

    let skips = BTreeMap::from([(
        "unknown/reject-unknown-required",
        "accepts required unknown field (#4012)",
    )]);

    assert_eq!(
        run_surface(
            temp.path(),
            "table-spec/schema",
            &["core", "unknown"],
            &skips,
            |case| {
                if case.id == "reject-unknown-required" {
                    vec!["expected rejection".into()]
                } else {
                    Vec::new()
                }
            },
        ),
        Ok(())
    );
    Ok(())
}

#[test]
fn case_recorder_tracks_skips_and_unused_entries() {
    let skips = BTreeMap::from([
        ("table-a/scan", "pending async support"),
        ("table-b/missing", "stale skip"),
    ]);
    let mut recorder = CaseRecorder::new(&skips);
    recorder.record("table-a/scan", Some(&NormativeLevel::Must), vec![
        "diff".into(),
    ]);
    recorder.record("table-c/ok", None, Vec::new());
    assert_eq!(
        recorder.finish(),
        Err("table-b/missing: skip entry did not match a case".into()),
    );
}

#[test]
fn missing_fixture_dir_fails_in_ci_and_skips_locally() {
    assert_eq!(
        fixture_root(Some(OsStr::new("/fixtures")), true),
        Ok(Some(Path::new("/fixtures")))
    );
    assert_eq!(
        fixture_root(Some(OsStr::new("/fixtures")), false),
        Ok(Some(Path::new("/fixtures")))
    );
    assert_eq!(fixture_root(None, false), Ok(None));
    assert_eq!(
        fixture_root(None, true),
        Err(
            "ICEBERG_VERIFICATION_DIR is unset in CI; the verification fixtures must be checked out"
                .into()
        ),
    );
}

#[test]
fn decoded_json_matches_fixture_shapes() -> Result<(), Box<dyn std::error::Error>> {
    let cases: Vec<(&str, Value)> = vec![
        ("boolean", json!({"type": "boolean"})),
        ("timestamp_ns", json!({"type": "timestamp_ns"})),
        ("unknown", json!({"type": "unknown"})),
        ("fixed[16]", json!({"type": "fixed", "length": 16})),
        (
            "decimal(9, 2)",
            json!({"type": "decimal", "precision": 9, "scale": 2}),
        ),
        (
            "geometry(srid:4326)",
            json!({"type": "geometry", "crs": "srid:4326"}),
        ),
        (
            "geography(OGC:CRS84, vincenty)",
            json!({"type": "geography", "crs": "OGC:CRS84", "algorithm": "vincenty"}),
        ),
        ("variant", json!({"type": "variant"})),
    ];
    for (input, expected) in cases {
        let parsed: Type = serde_json::from_value(json!(input))?;
        assert_eq!(type_to_decoded_json(&parsed), expected, "{input}");
    }

    let nested: Type = serde_json::from_value(json!({
        "type": "struct",
        "fields": [{
            "id": 1,
            "name": "tags",
            "required": true,
            "type": {
                "type": "list",
                "element-id": 2,
                "element-required": true,
                "element": "decimal(9, 2)"
            }
        }]
    }))?;
    assert_eq!(
        type_to_decoded_json(&nested),
        json!({
            "type": "struct",
            "fields": [{
                "id": 1,
                "name": "tags",
                "required": true,
                "type": {
                    "type": "list",
                    "element-id": 2,
                    "element-required": true,
                    "element": {"type": "decimal", "precision": 9, "scale": 2}
                }
            }]
        })
    );

    let map: Type = serde_json::from_value(json!({
        "type": "map",
        "key-id": 3,
        "key": "string",
        "value-id": 4,
        "value-required": false,
        "value": "fixed[4]"
    }))?;
    assert_eq!(
        type_to_decoded_json(&map),
        json!({
            "type": "map",
            "key-id": 3,
            "key": {"type": "string"},
            "value-id": 4,
            "value-required": false,
            "value": {"type": "fixed", "length": 4}
        })
    );
    Ok(())
}

#[test]
fn schema_decoded_json_projects_nested_fields_in_document_order()
-> Result<(), Box<dyn std::error::Error>> {
    let schema: Schema = serde_json::from_value(json!({
        "type": "struct",
        "schema-id": 7,
        "identifier-field-ids": [2, 1],
        "fields": [
            {"id": 2, "name": "k", "required": true, "type": "string", "doc": "key"},
            {"id": 1, "name": "id", "required": true, "type": "long"},
            {
                "id": 3,
                "name": "items",
                "required": false,
                "type": {
                    "type": "list",
                    "element-id": 4,
                    "element-required": true,
                    "element": {
                        "type": "struct",
                        "fields": [
                            {"id": 5, "name": "price", "required": true, "type": "decimal(9, 2)"},
                            {"id": 6, "name": "hash", "required": false, "type": "fixed[16]"}
                        ]
                    }
                }
            },
            {
                "id": 7,
                "name": "attrs",
                "required": false,
                "type": {
                    "type": "map",
                    "key-id": 8,
                    "key": "string",
                    "value-id": 9,
                    "value-required": false,
                    "value": "unknown"
                }
            }
        ]
    }))?;

    assert_eq!(
        schema_to_decoded_json(&schema),
        json!({
            "schema-id": 7,
            "identifier-field-ids": [1, 2],
            "fields": [
                {"id": 2, "name": "k", "parent": null, "required": true, "type": "string", "doc": "key"},
                {"id": 1, "name": "id", "parent": null, "required": true, "type": "long", "doc": null},
                {"id": 3, "name": "items", "parent": null, "required": false, "type": "list", "doc": null},
                {"id": 4, "name": "element", "parent": 3, "required": true, "type": "struct", "doc": null},
                {"id": 5, "name": "price", "parent": 4, "required": true, "type": {"type": "decimal", "precision": 9, "scale": 2}, "doc": null},
                {"id": 6, "name": "hash", "parent": 4, "required": false, "type": {"type": "fixed", "length": 16}, "doc": null},
                {"id": 7, "name": "attrs", "parent": null, "required": false, "type": "map", "doc": null},
                {"id": 8, "name": "key", "parent": 7, "required": true, "type": "string", "doc": null},
                {"id": 9, "name": "value", "parent": 7, "required": false, "type": "unknown", "doc": null}
            ]
        })
    );
    Ok(())
}

#[test]
fn schema_comparison_treats_identifier_ids_as_set_and_reports_all_diffs() {
    let input = json!({
        "type": "struct",
        "schema-id": 7,
        "identifier-field-ids": [1, 2],
        "fields": [
            {"id": 1, "name": "a", "required": true, "type": "long", "doc": "first"},
            {"id": 2, "name": "b", "required": true, "type": "string"},
            {
                "id": 3,
                "name": "tags",
                "required": false,
                "type": {"type": "list", "element-id": 4, "element-required": false, "element": "int"}
            }
        ]
    });

    let matching_reordered_ids = Case {
        id: "reordered-ids".into(),
        valid: true,
        input: input.clone(),
        decoded: Some(json!({
            "schema-id": 7,
            "identifier-field-ids": [2, 1],
            "fields": [
                {"id": 1, "name": "a", "parent": null, "required": true, "type": "long", "doc": "first"},
                {"id": 2, "name": "b", "parent": null, "required": true, "type": "string", "doc": null},
                {"id": 3, "name": "tags", "parent": null, "required": false, "type": "list", "doc": null},
                {"id": 4, "name": "element", "parent": 3, "required": false, "type": "int", "doc": null}
            ]
        })),
        canonical: None,
        normative_level: None,
    };
    assert_eq!(
        compare_schema_case(&matching_reordered_ids),
        Vec::<String>::new()
    );

    let reordered_rows = Case {
        id: "reordered-rows".into(),
        valid: true,
        input: input.clone(),
        decoded: Some(json!({
            "schema-id": 7,
            "identifier-field-ids": [1, 2],
            "fields": [
                {"id": 2, "name": "b", "parent": null, "required": true, "type": "string", "doc": null},
                {"id": 1, "name": "a", "parent": null, "required": true, "type": "long", "doc": "first"},
                {"id": 3, "name": "tags", "parent": null, "required": false, "type": "list", "doc": null},
                {"id": 4, "name": "element", "parent": 3, "required": false, "type": "int", "doc": null}
            ]
        })),
        canonical: None,
        normative_level: None,
    };
    assert!(!compare_schema_case(&reordered_rows).is_empty());

    let multi_diff = Case {
        id: "multi-diff".into(),
        valid: true,
        input: input.clone(),
        decoded: Some(json!({
            "fields": [
                {"id": 1, "name": "a", "parent": null, "required": true, "type": "long", "doc": null},
                {"id": 2, "name": "b", "parent": null, "required": true, "type": "string", "doc": null},
                {"id": 3, "name": "tags", "parent": null, "required": false, "type": "list", "doc": null},
                {"id": 4, "name": "element", "parent": 99, "required": false, "type": "int", "doc": null}
            ],
            "identifier-field-ids": [1],
            "schema-id": 9
        })),
        canonical: None,
        normative_level: None,
    };
    assert_eq!(compare_schema_case(&multi_diff), vec![
        "fields[0].doc: expected null, got \"first\"",
        "fields[3].parent: expected 99, got 3",
        "identifier-field-ids: expected [1], got [1,2]",
        "schema-id: expected 9, got 7",
    ]);

    let unexpected_accept = Case {
        id: "unexpected-accept".into(),
        valid: false,
        input,
        decoded: None,
        canonical: None,
        normative_level: None,
    };
    assert_eq!(compare_schema_case(&unexpected_accept), vec![format!(
        "expected rejection, got {}",
        json!({
            "schema-id": 7,
            "identifier-field-ids": [1, 2],
            "fields": [
                {"id": 1, "name": "a", "parent": null, "required": true, "type": "long", "doc": "first"},
                {"id": 2, "name": "b", "parent": null, "required": true, "type": "string", "doc": null},
                {"id": 3, "name": "tags", "parent": null, "required": false, "type": "list", "doc": null},
                {"id": 4, "name": "element", "parent": 3, "required": false, "type": "int", "doc": null}
            ]
        })
    )]);
}

#[test]
fn type_comparison_reports_canonical_and_decoded_differences() {
    let both_wrong = Case {
        id: "decimal-mismatch".into(),
        valid: true,
        input: json!("decimal(9,2)"),
        decoded: Some(json!({"type": "decimal", "precision": 9, "scale": 3})),
        canonical: Some("decimal(9,2)".into()),
        normative_level: None,
    };
    assert_eq!(compare_type_case(&both_wrong), vec![
        "canonical: expected \"decimal(9,2)\", got \"decimal(9, 2)\"",
        "decoded.scale: expected 3, got 2",
    ]);

    let unexpected_accept = Case {
        id: "unexpected-accept".into(),
        valid: false,
        input: json!("int"),
        decoded: None,
        canonical: None,
        normative_level: None,
    };
    assert_eq!(compare_type_case(&unexpected_accept), vec![
        "expected rejection, got int"
    ]);
}
