use std::path::Path;
#[test]
fn validates_real_catalog_without_claiming_progress() {
    let p = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compat/3.5.0");
    let r = crate::check(&p, None).unwrap();
    assert!(r.errors.is_empty(), "{:?}", r.errors);
    assert_eq!(r.configs, 2015);
    assert_eq!(r.rpcs, 366);
    assert_eq!(r.scenarios, 26);
    assert_eq!(r.assessed, 0);
    assert_eq!(r.passed, 0);
    assert_eq!(r.unassessed, 2407);
}
#[test]
fn absent_catalog_is_error() {
    assert!(crate::check(Path::new("___missing_compat_catalog___"), None).is_err());
}
#[test]
fn rejects_mutated_ids_and_missing_references() {
    let root = std::env::temp_dir().join(format!(
        "compat-check-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&root).unwrap();
    let original = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../compat/3.5.0");
    for file in [
        "manifest.json",
        "config.jsonl",
        "rpc.jsonl",
        "scenarios.jsonl",
    ] {
        std::fs::copy(original.join(file), root.join(file)).unwrap();
    }
    let mut row: serde_json::Value = serde_json::from_str(
        std::fs::read_to_string(root.join("config.jsonl"))
            .unwrap()
            .lines()
            .next()
            .unwrap(),
    )
    .unwrap();
    row["id"] = "invalid-id".into();
    row["file"] = "missing.xml".into();
    std::fs::write(root.join("config.jsonl"), format!("{row}\n{row}\n")).unwrap();
    let report = crate::check(&root, None).unwrap();
    assert!(report.errors.iter().any(|s| s.contains("missing source")));
    assert!(report.errors.iter().any(|s| s.contains("duplicate id")));
    std::fs::write(root.join("evidence.jsonl"),"{\"id\":\"C01\",\"status\":\"passed\",\"test\":\"invented\",\"build\":\"invented\",\"implementation\":\"invented\"}\n{\"id\":\"UNKNOWN\",\"status\":\"passed\"}").unwrap();
    let report = crate::check(&root, Some(&root.join("evidence.jsonl"))).unwrap();
    assert_eq!(report.passed, 0);
    assert!(report.errors.iter().any(|s| s.contains("nonempty")));
    assert!(report.errors.iter().any(|s| s.contains("unknown evidence")));
    std::fs::remove_dir_all(&root).unwrap();
}
