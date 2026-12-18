use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};
#[derive(Debug, Default, Serialize)]
pub struct Report {
    pub configs: usize,
    pub rpcs: usize,
    pub scenarios: usize,
    pub assessed: usize,
    pub passed: usize,
    pub unassessed: usize,
    pub errors: Vec<String>,
}
fn read(path: &Path) -> Result<Vec<Value>, String> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
    text.lines()
        .enumerate()
        .filter(|(_, s)| !s.trim().is_empty())
        .map(|(i, s)| {
            serde_json::from_str(s).map_err(|e| format!("{}:{}: {e}", path.display(), i + 1))
        })
        .collect()
}
fn string<'a>(v: &'a Value, k: &str) -> Result<&'a str, String> {
    v[k].as_str()
        .ok_or_else(|| format!("missing string field {k}"))
}
/// Validate stable IDs, source references and explicit evidence. Catalog entries alone
/// are never counted as implemented or passed.
pub fn check(directory: &Path, evidence: Option<&Path>) -> Result<Report, String> {
    let manifest: Value = serde_json::from_str(
        &std::fs::read_to_string(directory.join("manifest.json")).map_err(|e| e.to_string())?,
    )
    .map_err(|e| e.to_string())?;
    let sources = manifest["sources"]
        .as_object()
        .ok_or("manifest sources must be an object")?;
    let mut report = Report::default();
    let mut ids = BTreeSet::new();
    let mut occurrences = BTreeMap::<(String, String), u64>::new();
    for kind in ["config", "rpc"] {
        for entry in read(&directory.join(format!("{kind}.jsonl")))? {
            let id = string(&entry, "id")?;
            let file = string(&entry, "file")?;
            let name = string(&entry, "name")?;
            if !ids.insert(id.to_owned()) {
                report.errors.push(format!("duplicate id {id}"));
            }
            let Some(src) = sources.get(file) else {
                report.errors.push(format!("{id}: missing source {file}"));
                continue;
            };
            let path = string(src, "path")?;
            let blob = string(src, "blob")?;
            if blob.len() != 40 || !blob.bytes().all(|b| b.is_ascii_hexdigit()) {
                report.errors.push(format!("{id}: invalid source blob"));
            }
            let occurrence = if kind == "config" {
                let count = occurrences.entry((file.into(), name.into())).or_default();
                *count += 1;
                let actual = entry["occurrence"].as_u64().ok_or("missing occurrence")?;
                if actual != *count {
                    report
                        .errors
                        .push(format!("{id}: occurrence {actual} expected {count}"));
                }
                actual
            } else {
                1
            };
            let input = format!("hadoop|{kind}|{path}|{name}|{occurrence}");
            let digest = Sha256::digest(input.as_bytes());
            let expected = format!("hadoop-{digest:x}");
            let expected = &expected[..23];
            if id != expected {
                report.errors.push(format!("{id}: expected {expected}"));
            }
            if kind == "config" {
                report.configs += 1
            } else {
                report.rpcs += 1
            }
        }
    }
    let mut scenario_sources = BTreeMap::<String, String>::new();
    for scenario in read(&directory.join("scenarios.jsonl"))? {
        let id = string(&scenario, "id")?;
        if !ids.insert(id.to_owned()) {
            report.errors.push(format!("duplicate id {id}"));
        }
        let source = string(&scenario, "source")?;
        let blob = string(&scenario, "blob")?;
        if blob.len() != 40
            || !blob.bytes().all(|b| b.is_ascii_hexdigit())
            || source.starts_with('/')
            || source.contains("..")
            || !source.ends_with(".java")
        {
            report
                .errors
                .push(format!("{id}: invalid scenario source/blob reference"));
        }
        if scenario_sources
            .insert(source.into(), blob.into())
            .is_some_and(|old| old != blob)
        {
            report.errors.push(format!("{id}: conflicting source blob"));
        }
        if !scenario["methods"]
            .as_object()
            .is_some_and(|m| !m.is_empty() && m.values().all(|n| n.as_u64().is_some_and(|n| n > 0)))
        {
            report.errors.push(format!("{id}: invalid methods"));
        }
        report.scenarios += 1;
    }
    if let Some(path) = evidence {
        let mut seen = BTreeSet::new();
        for record in read(path)? {
            let id = string(&record, "id")?;
            if !ids.contains(id) {
                report.errors.push(format!("unknown evidence id {id}"));
                continue;
            }
            if !seen.insert(id.to_owned()) {
                report.errors.push(format!("duplicate evidence id {id}"));
                continue;
            }
            match string(&record, "status")? {
                "passed" => {
                    if !["test", "build", "implementation"].iter().all(|k| {
                        record[*k].as_str().is_some_and(|s| {
                            !s.trim().is_empty()
                                && path
                                    .parent()
                                    .unwrap_or(Path::new("."))
                                    .join(s)
                                    .metadata()
                                    .is_ok_and(|m| m.is_file() && m.len() > 0)
                        })
                    }) {
                        report.errors.push(format!(
                            "{id}: passed requires nonempty test, build, implementation evidence files (relative to evidence JSONL)"
                        ));
                    } else {
                        report.assessed += 1;
                        report.passed += 1
                    }
                }
                "failed" | "unsupported" => report.assessed += 1,
                "unassessed" => {}
                s => report.errors.push(format!("{id}: invalid status {s}")),
            }
        }
    }
    report.unassessed = ids.len() - report.assessed;
    Ok(report)
}
/// Production compatibility review requires the entire pinned source inventory.
/// This check deliberately does not infer any passes from test suite exit codes.
pub fn require_complete(directory: &Path, report: &mut Report) {
    for (file, hash) in [
        (
            "manifest.json",
            "7938d26d1551ccac40582db6ec1514ba5e3a3aa9907a175a42b2a785f2b0c32d",
        ),
        (
            "config.jsonl",
            "27725ab1a21cce80374e4343769a8dfaf48e4bb6d1b41c54c4823cb86e55b451",
        ),
        (
            "rpc.jsonl",
            "3bb59bdd1da9d9095232ffdd81e87a5158707c96666bd5d3ac1be96aedc497ec",
        ),
        (
            "scenarios.jsonl",
            "789e988ab627b6c360db0348dfb85fcd4f06667f7afb41cfb2e3d0425c3e5319",
        ),
    ] {
        if !std::fs::read(directory.join(file))
            .is_ok_and(|bytes| format!("{:x}", Sha256::digest(bytes)) == hash)
        {
            report
                .errors
                .push(format!("pinned Hadoop 3.5.0 catalog mismatch: {file}"));
        }
    }
    if report.passed != 2407 || report.unassessed != 0 || report.assessed != 2407 {
        report.errors.push(format!("incomplete compatibility evidence: {} of 2407 passed, {} unassessed, {} failed/unsupported",report.passed,report.unassessed,report.assessed.saturating_sub(report.passed)));
    }
}
/// Inspect runtime dependency names from a native binary using an available platform
/// tool. This checks direct binary imports and reports JVM dependencies explicitly;
/// it cannot prove the absence of dynamic plugin loading.
pub fn inspect_native_binary(path: &Path) -> Result<String, String> {
    let candidates: [(&str, Vec<String>); 3] = if cfg!(windows) {
        [
            ("objdump", vec!["-p".into()]),
            ("llvm-readobj", vec!["--coff-imports".into()]),
            ("dumpbin", vec!["/DEPENDENTS".into()]),
        ]
    } else {
        [
            ("readelf", vec!["-d".into()]),
            ("objdump", vec!["-p".into()]),
            ("otool", vec!["-L".into()]),
        ]
    };
    for (tool, args) in candidates {
        let result = std::process::Command::new(tool)
            .args(args)
            .arg(path)
            .output();
        if let Some(output) = result.ok().filter(|o| o.status.success()) {
            let text = String::from_utf8_lossy(&output.stdout).into_owned();
            if text.to_ascii_lowercase().lines().any(|s| {
                ["jvm.dll", "libjvm", "jli.dll", "libjli"]
                    .iter()
                    .any(|n| s.contains(n))
            }) {
                return Err(format!("JVM dependency found in {}", path.display()));
            }
            return Ok(format!(
                "{}: direct imports inspected with {tool}; no JVM library import found",
                path.display()
            ));
        }
    }
    Err("no successful binary dependency inspector available (objdump/llvm-readobj/dumpbin/readelf/otool)".into())
}

#[cfg(test)]
mod catalog_tests;
/// Execute an isolated local-image probe. Never pulls images, mounts host paths,
/// publishes ports or joins a network. Requires a shell in the target image.
pub fn inspect_docker_image(image: &str) -> Result<String, String> {
    if image.is_empty() || image.starts_with('-') {
        return Err("invalid Docker image reference".into());
    }
    let inspect = std::process::Command::new("docker")
        .args(["image", "inspect", "--format", "{{.Id}}", image])
        .output()
        .map_err(|e| format!("docker image inspect: {e}"))?;
    if !inspect.status.success() {
        return Err(format!(
            "local Docker image unavailable: {}",
            String::from_utf8_lossy(&inspect.stderr).trim()
        ));
    }
    let id = String::from_utf8_lossy(&inspect.stdout).trim().to_owned();
    if !id.starts_with("sha256:") || id.len() != 71 {
        return Err("Docker returned invalid image ID".into());
    }
    let probe = r#"command -v find >/dev/null || { echo 'find is required' >&2; exit 1; }
if command -v java || command -v javac; then echo 'JVM command found' >&2; exit 1; fi
for d in /usr /opt /lib; do
  if test -d "$d"; then
    found=$(find "$d" -iname '*jvm*' -o -name 'libjli.so' 2>/dev/null) || true
    if test -n "$found"; then echo "JVM candidate: $found" >&2; exit 1; fi
  fi
done
echo 'no Java command or JVM library candidate found'"#;
    let output = std::process::Command::new("docker")
        .args([
            "run",
            "--rm",
            "--pull=never",
            "--network=none",
            "--read-only",
            "--cap-drop=ALL",
            "--security-opt=no-new-privileges:true",
            "--pids-limit=64",
            "--memory=128m",
            "--cpus=1",
            "--user=65534:65534",
            "--entrypoint=sh",
            &id,
            "-eu",
            "-c",
            probe,
        ])
        .output()
        .map_err(|e| format!("docker probe: {e}"))?;
    if !output.status.success() {
        return Err(format!(
            "Docker JVM probe failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(format!(
        "{id}: isolated probe: {}",
        String::from_utf8_lossy(&output.stdout).trim()
    ))
}
