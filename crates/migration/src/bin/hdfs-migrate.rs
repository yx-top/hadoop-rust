use hadoop_migration::{MigrationSnapshot, migrate};
use std::path::PathBuf;
fn run() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let (mut image, mut version, mut output, mut verify) = (None, None, None, None);
    let mut edits = Vec::new();
    while let Some(arg) = args.next() {
        let value = args.next().ok_or("expected value for argument")?;
        match arg.as_str() {
            "--image" => image = Some(PathBuf::from(value)),
            "--version" => version = Some(PathBuf::from(value)),
            "--edits" => edits.push(PathBuf::from(value)),
            "--output" => output = Some(PathBuf::from(value)),
            "--verify" => verify = Some(PathBuf::from(value)),
            _ => return Err(format!("unknown argument {arg}").into()),
        }
    }
    let snapshot = if let Some(path) = verify {
        if image.is_some() || version.is_some() || output.is_some() || !edits.is_empty() {
            return Err("--verify cannot be combined with conversion".into());
        }
        MigrationSnapshot::load(path)?
    } else {
        let snapshot = migrate(
            image.ok_or("--image required")?,
            version.ok_or("--version required")?,
            &edits,
        )?;
        snapshot.save(output.ok_or("--output required")?)?;
        snapshot
    };
    println!(
        "verified txid={} inodes={} last_inode_id={} last_allocated_block_id={} cluster={} pool={}",
        snapshot.transaction_id,
        snapshot.entries.len(),
        snapshot.last_inode_id,
        snapshot.last_allocated_block_id,
        snapshot.identity.cluster_id,
        snapshot.identity.block_pool_id
    );
    Ok(())
}
fn main() {
    if let Err(error) = run() {
        eprintln!("{error}");
        std::process::exit(1);
    }
}
