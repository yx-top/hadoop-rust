use anyhow::Result;
use clap::{Args, Parser, Subcommand};
use hadoop_jobs::{JobKind, JobSpec, binary, execute, hdfs, streaming};
use std::{
    path::{Path, PathBuf},
    time::Duration,
};
use tempfile::TempDir;
#[derive(Parser)]
#[command(about = "Native MapReduce, Hadoop Streaming and binary TeraSort")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}
#[derive(Args)]
struct Run {
    #[arg(long)]
    input: PathBuf,
    #[arg(long)]
    output: PathBuf,
    #[arg(long, default_value_t = 1)]
    reducers: usize,
    #[arg(long, default_value_t = 128)]
    memory_mb: u64,
}
#[derive(Subcommand)]
enum Command {
    Wordcount(Run),
    Terasort(Run),
    TerasortBinary(Run),
    ShuffleReduce(Run),
    Teragen {
        #[arg(long)]
        rows: u64,
        #[arg(long)]
        output: PathBuf,
        #[arg(long, default_value = "0")]
        seed: String,
        #[arg(long, default_value = "0")]
        start_row: String,
    },
    Teravalidate {
        #[arg(long)]
        input: PathBuf,
    },
    Streaming {
        #[arg(long)]
        input: PathBuf,
        #[arg(long)]
        output: PathBuf,
        #[arg(long)]
        mapper: PathBuf,
        #[arg(long, allow_hyphen_values = true)]
        mapper_arg: Vec<String>,
        #[arg(long)]
        reducer: Option<PathBuf>,
        #[arg(long, allow_hyphen_values = true)]
        reducer_arg: Vec<String>,
        #[arg(long, default_value_t = 1)]
        reducers: usize,
        #[arg(long, default_value_t = 3600)]
        timeout_secs: u64,
        #[arg(long, default_value_t = 1024)]
        max_output_mb: u64,
    },
}
fn local_path(uri: &Path, temp: &TempDir, label: &str) -> Result<PathBuf> {
    if hdfs::is_hdfs(uri) {
        let dest = temp.path().join(label);
        hdfs::download(uri, &dest)?;
        Ok(dest)
    } else {
        Ok(uri.to_path_buf())
    }
}
fn finish_output(local: &Path, requested: &Path) -> Result<()> {
    if hdfs::is_hdfs(requested) {
        hdfs::upload(local, requested)
    } else {
        Ok(())
    }
}
fn run(kind: JobKind, args: Run) -> Result<()> {
    let temp = TempDir::new()?;
    let input = local_path(&args.input, &temp, "input")?;
    let output = if hdfs::is_hdfs(&args.output) {
        temp.path().join("output")
    } else {
        args.output.clone()
    };
    let id = hadoop_jobs::new_id();
    let mut spec = JobSpec::new(kind, input, output.clone(), args.reducers);
    spec.memory_mb = args.memory_mb;
    let counters = execute(&spec, &id)?;
    finish_output(&output, &args.output)?;
    println!("{}", serde_json::to_string(&counters)?);
    Ok(())
}

fn main() -> Result<()> {
    match Cli::parse().command {
        Command::Wordcount(args) => run(JobKind::Wordcount, args)?,
        Command::Terasort(args) => run(JobKind::Terasort, args)?,
        Command::TerasortBinary(args) => run(JobKind::TerasortBinary, args)?,
        Command::ShuffleReduce(args) => run(JobKind::ShuffleReduce, args)?,
        Command::Teragen {
            rows,
            output,
            seed,
            start_row,
        } => {
            let temp = TempDir::new()?;
            let local = if hdfs::is_hdfs(&output) {
                temp.path().join("generated")
            } else {
                output.clone()
            };
            let c = binary::teragen_from(
                rows,
                &local,
                binary::unsigned128(&seed)?,
                binary::unsigned128(&start_row)?,
            )?;
            finish_output(&local, &output)?;
            println!("{}", serde_json::to_string(&c)?);
        }
        Command::Teravalidate { input } => {
            let temp = TempDir::new()?;
            let local = local_path(&input, &temp, "input")?;
            println!("{}", serde_json::to_string(&binary::teravalidate(&local)?)?);
        }
        Command::Streaming {
            input,
            output,
            mapper,
            mapper_arg,
            reducer,
            reducer_arg,
            reducers,
            timeout_secs,
            max_output_mb,
        } => {
            let spec = streaming::StreamingSpec {
                input,
                output,
                mapper: streaming::Program {
                    executable: mapper,
                    args: mapper_arg,
                },
                reducer: reducer.map(|executable| streaming::Program {
                    executable,
                    args: reducer_arg,
                }),
                reducers,
                timeout: Duration::from_secs(timeout_secs),
                max_output_bytes: max_output_mb
                    .checked_mul(1024 * 1024)
                    .ok_or_else(|| anyhow::anyhow!("output limit overflow"))?,
            };
            println!("{}", serde_json::to_string(&streaming::execute(&spec)?)?);
        }
    }
    Ok(())
}
