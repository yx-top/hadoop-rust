use anyhow::{Result, ensure};
use hadoop_jobs::{
    read_output,
    streaming::{Program, StreamingSpec, execute},
};
use std::{fs, path::PathBuf, process::Command, time::Duration};
#[test]
fn streaming_native_processes_shuffle_reduce_timeout_and_failure() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let source = dir.path().join("fixture.rs");
    fs::write(&source, include_str!("fixtures/stream.rs"))?;
    let executable = dir.path().join(if cfg!(windows) {
        "fixture.exe"
    } else {
        "fixture"
    });
    let compilation = Command::new("rustc")
        .arg("--edition=2024")
        .arg(&source)
        .arg("-o")
        .arg(&executable)
        .output()?;
    ensure!(
        compilation.status.success(),
        "fixture compilation failed: {}",
        String::from_utf8_lossy(&compilation.stderr)
    );
    let program = |arg: &str| Program {
        executable: executable.clone(),
        args: vec![arg.into()],
    };
    fs::write(dir.path().join("input"), "one two one\nthree two\n")?;
    let mut spec = StreamingSpec {
        input: dir.path().join("input"),
        output: dir.path().join("out"),
        mapper: program("map"),
        reducer: Some(program("reduce")),
        reducers: 3,
        timeout: Duration::from_secs(10),
        max_output_bytes: 1024 * 1024,
    };
    let counters = execute(&spec)?;
    assert_eq!(counters.map_records, 5);
    assert_eq!(counters.output_records, 3);
    let output = read_output(&spec.output)?;
    assert_eq!(output["one"], 2);
    assert_eq!(output["two"], 2);
    assert_eq!(output["three"], 1);
    spec.output = dir.path().join("fail");
    spec.reducer = Some(program("fail"));
    let error = execute(&spec).unwrap_err();
    assert!(error.to_string().contains("intentional fixture failure"));
    assert!(!spec.output.exists());
    spec.output = dir.path().join("timeout");
    spec.mapper = program("sleep");
    spec.timeout = Duration::from_millis(50);
    assert!(execute(&spec).unwrap_err().to_string().contains("timeout"));
    assert!(!spec.output.exists());
    spec.output = dir.path().join("quota");
    spec.mapper = program("flood");
    spec.timeout = Duration::from_secs(10);
    spec.max_output_bytes = 100;
    assert!(execute(&spec).unwrap_err().to_string().contains("quota"));
    assert!(!spec.output.exists());
    let staging = fs::read_dir(dir.path())?
        .map(|entry| entry.map(|entry| entry.path()))
        .collect::<std::io::Result<Vec<PathBuf>>>()?;
    assert!(
        !staging
            .iter()
            .any(|p| p.to_string_lossy().ends_with(".staging"))
    );
    Ok(())
}
