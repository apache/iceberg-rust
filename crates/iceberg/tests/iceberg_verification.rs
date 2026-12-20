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

fn run_cases(
    root: &Path,
    directory: &str,
    include: impl Fn(&Case) -> bool,
    skips: &BTreeMap<&str, &str>,
    mut compare: impl FnMut(&Case) -> Vec<String>,
) -> Result<(), String> {
    let mut unused_skips = skips.clone();
    let mut failures = Vec::new();
    let path = root.join(directory).join("cases.json");
    let file = std::fs::File::open(&path).map_err(|err| format!("{}: {err}", path.display()))?;
    let cases: Cases = serde_json::from_reader(std::io::BufReader::new(file))
        .map_err(|err| format!("{}: {err}", path.display()))?;
    let cases: Vec<_> = cases.cases.into_iter().filter(include).collect();
    if cases.is_empty() {
        return Err(format!("{}: no cases", path.display()));
    }
    for case in cases {
        let key = format!("{directory}/{}", case.id);
        let differences = compare(&case);
        let status = match (unused_skips.remove(key.as_str()), differences.is_empty()) {
            (Some(reason), false) if !reason.trim().is_empty() => {
                println!("  skip reason: {reason}");
                "skip"
            }
            (Some(_), true) => {
                failures.push(format!("{key}: now passes; remove it from the skip list"));
                "fail"
            }
            (Some(_), false) => {
                failures.push(format!("{key}: skip entry must explain the difference"));
                "fail"
            }
            (None, true) => "pass",
            (None, false) if matches!(case.normative_level, Some(NormativeLevel::Should)) => {
                "advisory_fail"
            }
            (None, false) => {
                failures.push(format!("{key}: {}", differences.join("; ")));
                "fail"
            }
        };
        println!("{status} {key}");
        for difference in differences {
            println!("  {difference}");
        }
    }
    failures.extend(
        unused_skips
            .keys()
            .map(|key| format!("{key}: skip entry did not match a case")),
    );
    if failures.is_empty() {
        Ok(())
    } else {
        Err(failures.join("\n"))
    }
}

#[test]
fn verifies_shared_boolean_type_fixture() -> Result<(), String> {
    let Some(root) = std::env::var_os("ICEBERG_VERIFICATION_DIR") else {
        println!("skip: ICEBERG_VERIFICATION_DIR is unset");
        return Ok(());
    };
    run_cases(
        Path::new(&root),
        "table-spec/types/primitive",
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
    let directory = "test-cases";
    std::fs::create_dir(temp.path().join(directory))?;
    std::fs::write(
        temp.path().join(directory).join("cases.json"),
        r#"{"cases":[
            {"id":"must", "valid":true, "input":"int"},
            {"id":"should", "valid":true, "input":"int", "normative_level":"should"}
        ]}"#,
    )?;

    let mismatches = |_: &Case| vec!["first mismatch".into(), "second mismatch".into()];
    let skips = BTreeMap::from([("test-cases/must", "unsupported in this test")]);
    assert_eq!(
        run_cases(temp.path(), directory, |_| true, &skips, mismatches),
        Ok(())
    );
    assert_eq!(
        run_cases(
            temp.path(),
            directory,
            |_| true,
            &BTreeMap::new(),
            mismatches
        ),
        Err("test-cases/must: first mismatch; second mismatch".into()),
    );
    assert_eq!(
        run_cases(temp.path(), directory, |_| true, &skips, |_| Vec::new()),
        Err("test-cases/must: now passes; remove it from the skip list".into()),
    );
    Ok(())
}
