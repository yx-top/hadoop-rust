use std::process::Command;
#[test]
fn machine_readable_report_preserves_failure_details() {
    let root = std::env::temp_dir().join(format!(
        "compat-cli-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let catalog = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compat/3.5.0");
    let report = root.join("nested/report.json");
    let output = Command::new(env!("CARGO_BIN_EXE_compat-check"))
        .arg("--dir")
        .arg(catalog)
        .arg("--native-binary")
        .arg(root.join("missing-binary"))
        .arg("--report")
        .arg(&report)
        .output()
        .unwrap();
    assert!(!output.status.success());
    let file: serde_json::Value = serde_json::from_slice(&std::fs::read(&report).unwrap()).unwrap();
    let stdout: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(file, stdout);
    assert_eq!(file["passed"], 0);
    assert!(!file["errors"].as_array().unwrap().is_empty());
    std::fs::remove_dir_all(root).unwrap();
}
#[test]
fn docker_reference_validation_needs_no_daemon() {
    assert!(compat_check::inspect_docker_image("--privileged").is_err());
    assert!(compat_check::inspect_docker_image("").is_err());
}

#[test]
fn strict_check_fails_on_unassessed_inventory() {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compat/3.5.0");
    let output = Command::new(env!("CARGO_BIN_EXE_compat-check"))
        .arg("--dir")
        .arg(dir)
        .arg("--require-complete")
        .output()
        .unwrap();
    assert!(!output.status.success());
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["unassessed"], 2407);
    assert_eq!(report["errors"].as_array().unwrap().len(), 1);
    assert!(
        report["errors"][0]
            .as_str()
            .unwrap()
            .contains("incomplete compatibility evidence")
    );
}

#[test]
fn strict_check_rejects_wrong_inventory_and_nonpassing_evidence() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut report = compat_check::Report {
        passed: 2407,
        assessed: 2407,
        ..Default::default()
    };
    compat_check::require_complete(&root.join("../../compat/3.5.0"), &mut report);
    assert!(report.errors.is_empty());
    report.passed -= 1;
    compat_check::require_complete(&root.join("../../compat/3.5.0"), &mut report);
    assert_eq!(report.errors.len(), 1);
    report.passed += 1;
    report.errors.clear();
    compat_check::require_complete(root, &mut report);
    assert_eq!(report.errors.len(), 4);
}
