use std::path::PathBuf;
fn run() -> Result<(), String> {
    let mut args = std::env::args().skip(1);
    let mut directory = PathBuf::from("compat/3.5.0");
    let mut evidence = None;
    let mut strict = false;
    let mut binaries = Vec::new();
    let mut image = None;
    let mut report_path = None;
    while let Some(a) = args.next() {
        match a.as_str() {
            "--require-complete" => strict = true,
            "--dir" => directory = PathBuf::from(args.next().ok_or("--dir requires path")?),
            "--evidence" => {
                evidence = Some(PathBuf::from(
                    args.next().ok_or("--evidence requires path")?,
                ))
            }
            "--report" => {
                report_path = Some(PathBuf::from(args.next().ok_or("--report requires path")?))
            }
            "--native-binary" => binaries.push(PathBuf::from(
                args.next().ok_or("--native-binary requires path")?,
            )),
            "--docker-image" => {
                image = Some(
                    args.next()
                        .ok_or("--docker-image requires local image reference")?,
                )
            }
            "--help" | "-h" => {
                println!(
                    "compat-check [--require-complete] [--dir compat/3.5.0] [--evidence results.jsonl] [--native-binary PATH ...] [--docker-image LOCAL_IMAGE] [--report report.json]"
                );
                return Ok(());
            }
            _ => return Err(format!("unknown argument {a}")),
        }
    }
    let mut report = compat_check::check(&directory, evidence.as_deref())?;
    if strict {
        compat_check::require_complete(&directory, &mut report);
    }
    let mut binary_checks = Vec::new();
    for binary in binaries {
        match compat_check::inspect_native_binary(&binary) {
            Ok(result) => binary_checks.push(result),
            Err(error) => report.errors.push(error),
        }
    }
    let docker_check = image.map(|image| match compat_check::inspect_docker_image(&image) {
        Ok(result) => result,
        Err(error) => {
            report.errors.push(error.clone());
            error
        }
    });
    let mut value = serde_json::to_value(&report).map_err(|e| e.to_string())?;
    value["native_checks"] = serde_json::json!(binary_checks);
    value["docker_check"] = serde_json::json!(docker_check);
    let text = serde_json::to_string_pretty(&value).map_err(|e| e.to_string())?;
    if let Some(path) = report_path {
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
        }
        std::fs::write(path, format!("{text}\n")).map_err(|e| e.to_string())?;
    }
    println!("{text}");
    if report.errors.is_empty() {
        Ok(())
    } else {
        Err(format!("{} validation errors", report.errors.len()))
    }
}
fn main() {
    if let Err(e) = run() {
        eprintln!("compat-check: {e}");
        std::process::exit(1)
    }
}
