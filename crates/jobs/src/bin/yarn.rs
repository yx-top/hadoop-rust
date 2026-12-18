use anyhow::{Result, bail};
use clap::{Parser, Subcommand};
use hadoop_jobs::scheduler::{Queue, remote::run_node, serve_with_protocol};
use hadoop_jobs::{JobKind, JobSpec, execute, read_json};
use std::{net::SocketAddr, path::PathBuf};
#[derive(Parser)]
#[command(about = "Native YARN resource scheduler and client")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}
#[derive(Subcommand)]
enum Command {
    ShuffleServe {
        #[arg(long)]
        root: PathBuf,
        #[arg(long)]
        listen: SocketAddr,
        #[arg(long)]
        config: PathBuf,
    },
    Serve {
        #[arg(long, default_value = ".")]
        root: PathBuf,
        #[arg(long, default_value = "127.0.0.1:8040")]
        listen: SocketAddr,
        #[arg(long, default_value_t = 2)]
        max_running: usize,
        #[arg(long, default_value_t = 1024)]
        memory_mb: u64,
        #[arg(long)]
        remote_config: Option<PathBuf>,
        #[arg(long, requires = "am_config")]
        am_listen: Option<SocketAddr>,
        #[arg(long, requires = "am_listen")]
        am_config: Option<PathBuf>,
        #[arg(long, requires = "am_listen")]
        am_advertise: Option<SocketAddr>,
        #[arg(long, requires = "am_listen")]
        am_tls_dir: Option<PathBuf>,
        #[arg(long, requires = "am_listen")]
        am_allow_simple_loopback: bool,
    },
    Node {
        #[arg(long)]
        server: String,
        #[arg(long)]
        id: String,
        #[arg(long)]
        token_file: PathBuf,
        #[arg(long)]
        root: PathBuf,
        #[arg(long, default_value_t = 1)]
        slots: usize,
        #[arg(long, default_value_t = 1024)]
        memory_mb: u64,
    },
    Submit {
        #[arg(long)]
        server: String,
        #[arg(long)]
        kind: JobKind,
        #[arg(long)]
        input: PathBuf,
        #[arg(long)]
        output: PathBuf,
        #[arg(long, default_value_t = 1)]
        reducers: usize,
        #[arg(long, default_value_t = 128)]
        memory_mb: u64,
        #[arg(long, default_value = "default")]
        queue: String,
        #[arg(long, default_value_t = 2)]
        max_attempts: u32,
        #[arg(long, default_value_t = 3600)]
        timeout_secs: u64,
    },
    Status {
        #[arg(long)]
        server: String,
        #[arg(long)]
        id: String,
    },
    List {
        #[arg(long)]
        server: String,
    },
    Cancel {
        #[arg(long)]
        server: String,
        #[arg(long)]
        id: String,
    },
    Queue {
        #[arg(long)]
        server: String,
        #[arg(long)]
        name: String,
        #[arg(long)]
        max_running: usize,
        #[arg(long)]
        memory_mb: u64,
        #[arg(long, default_value_t = 1000)]
        max_pending: usize,
    },
    #[command(name = "__worker", hide = true)]
    Worker {
        #[arg(long)]
        spec: PathBuf,
        #[arg(long)]
        id: String,
        #[arg(long)]
        lease: PathBuf,
        #[arg(long)]
        lease_token: String,
    },
}
async fn display(response: reqwest::Response) -> Result<()> {
    let status = response.status();
    let text = response.text().await?;
    if !status.is_success() {
        bail!("HTTP {status}: {text}");
    }
    if !text.is_empty() {
        println!("{text}");
    }
    Ok(())
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut headers = reqwest::header::HeaderMap::new();
    if let Some(path) = std::env::var_os("YARN_API_TOKEN_FILE") {
        let token = std::fs::read_to_string(path)?;
        let mut value =
            reqwest::header::HeaderValue::from_str(&format!("Bearer {}", token.trim()))?;
        value.set_sensitive(true);
        headers.insert(reqwest::header::AUTHORIZATION, value);
    }
    let client = reqwest::Client::builder()
        .default_headers(headers)
        .timeout(std::time::Duration::from_secs(30))
        .build()?;
    match Cli::parse().command {
        Command::ShuffleServe {
            root,
            listen,
            config,
        } => hadoop_jobs::shuffle::serve(root, listen, config).await?,
        Command::Serve {
            root,
            listen,
            max_running,
            memory_mb,
            remote_config,
            am_listen,
            am_config,
            am_advertise,
            am_tls_dir,
            am_allow_simple_loopback,
        } => {
            let protocol = am_listen.map(|address| hadoop_jobs::yarn_protocol::ProtocolOptions {
                listen: address,
                advertise: am_advertise.unwrap_or(address),
                config: am_config.unwrap(),
                tls_dir: am_tls_dir,
                allow_simple_loopback: am_allow_simple_loopback,
            });
            serve_with_protocol(
                root,
                listen,
                max_running,
                memory_mb,
                remote_config,
                protocol,
            )
            .await?;
        }
        Command::Node {
            server,
            id,
            token_file,
            root,
            slots,
            memory_mb,
        } => run_node(server, id, token_file, root, slots, memory_mb).await?,
        Command::Worker {
            spec,
            id,
            lease,
            lease_token,
        } => {
            // A killed scheduler cannot leave an unbounded orphan task behind.
            std::thread::spawn(move || {
                loop {
                    std::thread::sleep(std::time::Duration::from_millis(100));
                    let valid = std::fs::read_to_string(&lease)
                        .is_ok_and(|token| token == lease_token)
                        && std::fs::metadata(&lease)
                            .and_then(|m| m.modified())
                            .is_ok_and(|time| {
                                time.elapsed()
                                    .is_ok_and(|age| age < std::time::Duration::from_secs(10))
                            });
                    if !valid {
                        std::process::exit(3);
                    }
                }
            });
            let lock = std::fs::File::options()
                .create(true)
                .truncate(false)
                .write(true)
                .open(spec.with_extension("worker.lock"))?;
            fs2::FileExt::lock_exclusive(&lock)?;
            let spec: JobSpec = read_json(&spec)?;
            tokio::task::spawn_blocking(move || {
                let _lock = lock;
                execute(&spec, &id)
            })
            .await??;
        }
        Command::Submit {
            server,
            kind,
            input,
            output,
            reducers,
            memory_mb,
            queue,
            max_attempts,
            timeout_secs,
        } => {
            let mut spec = JobSpec::new(kind, input, output, reducers);
            spec.memory_mb = memory_mb;
            spec.queue = queue;
            spec.max_attempts = max_attempts;
            spec.timeout_secs = timeout_secs;
            display(
                client
                    .post(format!("{server}/v1/jobs"))
                    .json(&spec)
                    .send()
                    .await?,
            )
            .await?;
        }
        Command::Status { server, id } => {
            display(client.get(format!("{server}/v1/jobs/{id}")).send().await?).await?
        }
        Command::List { server } => {
            display(client.get(format!("{server}/v1/jobs")).send().await?).await?
        }
        Command::Cancel { server, id } => {
            display(
                client
                    .post(format!("{server}/v1/jobs/{id}/cancel"))
                    .send()
                    .await?,
            )
            .await?
        }
        Command::Queue {
            server,
            name,
            max_running,
            memory_mb,
            max_pending,
        } => {
            display(
                client
                    .put(format!("{server}/v1/queues/{name}"))
                    .json(&Queue {
                        max_running,
                        memory_mb,
                        max_pending,
                    })
                    .send()
                    .await?,
            )
            .await?
        }
    }
    Ok(())
}
