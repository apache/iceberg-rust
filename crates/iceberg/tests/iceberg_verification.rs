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
//! Without `ICEBERG_VERIFICATION_DIR` the fixture test skips, unless `CI` is
//! set, in which case a missing fixture directory is an error.

use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::path::Path;

use iceberg::spec::{PrimitiveType, Type};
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
    include: impl Fn(&Case) -> bool,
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
        let cases: Vec<_> = cases.cases.into_iter().filter(&include).collect();
        if cases.is_empty() {
            return Err(format!("{}: no cases", path.display()));
        }
        for case in cases {
            let key = format!("{subdirectory}/{}", case.id);
            let differences = compare(&case);
            recorder.record(&key, case.normative_level.as_ref(), differences);
        }
    }
    recorder.finish()
}

/// Maps a parsed [`Type`] to the fixture's `decoded` JSON shape.
///
/// The fixtures decode every type as an object, including primitives that
/// Iceberg serializes as a bare string, and spell out the parameters of
/// `decimal`, `fixed`, `geometry`, and `geography`.
fn type_to_decoded_json(ty: &Type) -> Value {
    match ty {
        Type::Primitive(primitive) => match primitive {
            PrimitiveType::Decimal { precision, scale } => {
                json!({"type": "decimal", "precision": precision, "scale": scale})
            }
            PrimitiveType::Fixed(length) => json!({"type": "fixed", "length": length}),
            PrimitiveType::Geometry(geometry) => {
                json!({"type": "geometry", "crs": geometry.crs()})
            }
            PrimitiveType::Geography(geography) => json!({
                "type": "geography",
                "crs": geography.crs(),
                "algorithm": geography.algorithm(),
            }),
            other => json!({"type": other.to_string()}),
        },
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

#[test]
fn verifies_shared_boolean_type_fixture() -> Result<(), String> {
    let dir = std::env::var_os("ICEBERG_VERIFICATION_DIR");
    let Some(root) = fixture_root(dir.as_deref(), std::env::var_os("CI").is_some())? else {
        return Ok(());
    };
    run_surface(
        Path::new(&root),
        "table-spec/types",
        &["primitive"],
        |case| case.id == "boolean",
        &BTreeMap::new(),
        |case| match serde_json::from_value::<Type>(case.input.clone()) {
            Ok(parsed) if case.valid => {
                let mut differences = Vec::new();
                let serialized = serde_json::to_value(&parsed).expect("serialize parsed type");
                if let Some(canonical) = &case.canonical
                    && serialized.as_str() != Some(canonical)
                {
                    differences.push(format!("canonical: expected {canonical}, got {serialized}"));
                }
                let decoded = type_to_decoded_json(&parsed);
                if case.decoded.as_ref() != Some(&decoded) {
                    differences.push(format!(
                        "decoded type: expected {}, got {decoded}",
                        json!(case.decoded)
                    ));
                }
                differences
            }
            Ok(parsed) => vec![format!("expected rejection, got {parsed}")],
            Err(err) if case.valid => vec![format!("expected a type, got {err}")],
            Err(_) => Vec::new(),
        },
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
        run_surface(
            temp.path(),
            surface,
            &[subdir],
            |_| true,
            &skips,
            mismatches
        ),
        Ok(())
    );
    assert_eq!(
        run_surface(
            temp.path(),
            surface,
            &[subdir],
            |_| true,
            &BTreeMap::new(),
            mismatches
        ),
        Err("core/must: first mismatch; second mismatch".into()),
    );
    assert_eq!(
        run_surface(
            temp.path(),
            surface,
            &[subdir],
            |_| true,
            &skips,
            |_| Vec::new()
        ),
        Err("core/must: now passes; remove it from the skip list".into()),
    );
    let blank_skips = BTreeMap::from([("core/must", "")]);
    assert_eq!(
        run_surface(
            temp.path(),
            surface,
            &[subdir],
            |_| true,
            &blank_skips,
            mismatches
        ),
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
            |_| true,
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
