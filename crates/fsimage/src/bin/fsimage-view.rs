fn run() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let mut path = None;
    let mut listing = false;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--input" | "-i" => path = Some(args.next().ok_or("--input requires path")?),
            "--list" => listing = true,
            "--help" | "-h" => {
                println!(
                    "fsimage-view --input ORIGINAL_FSIMAGE [--list]\nReads uncompressed Hadoop 3.5 protobuf fsimage. Default output is JSON."
                );
                return Ok(());
            }
            _ => return Err(format!("unknown argument {arg}").into()),
        }
    }
    let image = hadoop_fsimage::Image::load(path.ok_or("--input is required")?)?;
    if listing {
        for entry in image.entries {
            println!(
                "{}\t{}\t{}\t{}\t{}\t{}",
                entry.kind, entry.mode, entry.owner, entry.group, entry.size, entry.path
            );
        }
    } else {
        println!("{}", serde_json::to_string_pretty(&image)?);
    }
    Ok(())
}
fn main() {
    if let Err(e) = run() {
        eprintln!("fsimage-view: {e}");
        std::process::exit(1)
    }
}
