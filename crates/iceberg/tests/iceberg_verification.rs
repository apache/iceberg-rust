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

use std::collections::BTreeMap;
use std::path::Path;

use iceberg::spec::Type;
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

#[test]
fn verifies_shared_boolean_type_fixture() -> Result<(), String> {
    let Some(root) = std::env::var_os("ICEBERG_VERIFICATION_DIR") else {
        println!("skip: ICEBERG_VERIFICATION_DIR is unset");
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
                let serialized = serde_json::to_value(parsed).expect("serialize parsed type");
                if let Some(canonical) = &case.canonical
                    && serialized.as_str() != Some(canonical)
                {
                    differences.push(format!("canonical: expected {canonical}, got {serialized}"));
                }
                let decoded = json!({ "type": serialized });
                if case.decoded.as_ref() != Some(&decoded) {
                    differences.push(format!(
                        "decoded type: expected {:?}, got {decoded}",
                        case.decoded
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
