use hadoop_common::Configuration;
fn run() -> Result<(), Box<dyn std::error::Error>> {
    let mut config = Configuration::new();
    let mut args = std::env::args().skip(1);
    let mut key = None;
    let mut format = String::from("json");
    let mut raw = false;
    let mut redact = true;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--file" | "-f" => config.merge_file(args.next().ok_or("--file requires a path")?)?,
            "--get" => key = Some(args.next().ok_or("--get requires a key")?),
            "--format" => format = args.next().ok_or("--format requires json or xml")?,
            "--raw" => raw = true,
            "--show-sensitive" => redact = false,
            "--set" => {
                let pair = args.next().ok_or("--set requires KEY=VALUE")?;
                let (k, v) = pair.split_once('=').ok_or("--set requires KEY=VALUE")?;
                config.set(k, v);
            }
            "--help" | "-h" => {
                println!(
                    "hadoop-config --file core-site.xml [--file extra.xml] [--get KEY] [--raw] [--set KEY=VALUE] [--format json|xml] [--show-sensitive]\nDefault output is JSON with sensitive keys redacted. Explicit --get returns the requested value."
                );
                return Ok(());
            }
            _ => return Err(format!("unknown argument: {arg}").into()),
        }
    }
    if let Some(k) = key {
        let value = if raw {
            config.get_raw(&k).map(str::to_owned)
        } else {
            config.try_get(&k)?
        };
        println!(
            "{}",
            value.ok_or_else(|| format!("property not found: {k}"))?
        );
    } else {
        match format.as_str() {
            "json" => println!("{}", serde_json::to_string_pretty(&config.to_json(redact))?),
            "xml" => print!("{}", config.to_xml(redact)),
            _ => return Err("--format requires json or xml".into()),
        }
    }
    Ok(())
}
fn main() {
    if let Err(e) = run() {
        eprintln!("hadoop-config: {e}");
        std::process::exit(1);
    }
}
