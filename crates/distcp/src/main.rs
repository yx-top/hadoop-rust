use clap::Parser;
use hadoop_distcp::{CopyOptions, HdfsLocation, copy};
#[derive(Parser)]
#[command(
    about = "Sequential native HDFS tree copy with SHA256 verification (not full Hadoop DistCp)"
)]
struct Args {
    #[arg(long, default_value = "hdfs")]
    user: String,
    #[arg(long, default_value_t = 1_048_576)]
    block_size: usize,
    #[arg(long, default_value_t = 3)]
    replication: u32,
    #[arg(long, default_value_t = 1_073_741_824)]
    max_temp_bytes: u64,
    #[arg(long, default_value_t = 100_000)]
    max_entries: usize,
    #[arg(long)]
    spool_dir: Option<std::path::PathBuf>,
    source: String,
    destination: String,
}
fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let options = CopyOptions {
        user: args.user,
        block_size: args.block_size,
        replication: args.replication,
        max_temp_bytes: args.max_temp_bytes,
        max_entries: args.max_entries,
        spool_dir: args.spool_dir,
    };
    let result = copy(
        &HdfsLocation::parse(&args.source)?,
        &HdfsLocation::parse(&args.destination)?,
        &options,
    )?;
    println!(
        "Copied {} files, {} directories, {} bytes; SHA256 verified",
        result.files, result.directories, result.bytes
    );
    Ok(())
}
