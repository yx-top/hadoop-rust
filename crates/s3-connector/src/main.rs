use anyhow::{Context, Result, bail, ensure};
use clap::{Parser, Subcommand};
use hadoop_s3_connector::{Credentials, S3Client, validate_key};
use std::{
    fs::File,
    io::{Seek, SeekFrom, Write},
    path::PathBuf,
};

#[derive(Parser)]
#[command(
    about = "Native bounded S3 object transfer; credentials from AWS_* environment variables"
)]
struct Args {
    #[arg(long)]
    endpoint: String,
    #[arg(long, default_value = "us-east-1")]
    region: String,
    #[arg(long)]
    allow_http_loopback: bool,
    #[arg(long, default_value_t = 1_073_741_824)]
    max_bytes: u64,
    #[arg(long, default_value = "hdfs")]
    user: String,
    #[arg(long)]
    hdfs_tls_dir: Option<PathBuf>,
    #[arg(long)]
    hdfs_tls_name: Option<String>,
    #[arg(long, default_value_t = 3)]
    replication: u32,
    #[command(subcommand)]
    command: Command,
}
#[derive(Subcommand)]
enum Command {
    Head {
        object: String,
    },
    List {
        prefix: String,
        #[arg(long, default_value_t = 100_000)]
        max_entries: usize,
    },
    Get {
        object: String,
        destination: PathBuf,
    },
    Put {
        source: PathBuf,
        object: String,
    },
    Cp {
        source: String,
        destination: String,
    },
}
fn object(value: &str, prefix: bool) -> Result<(&str, &str)> {
    let rest = value
        .strip_prefix("s3://")
        .context("expected s3://BUCKET/KEY")?;
    let (bucket, key) = rest.split_once('/').context("expected s3://BUCKET/KEY")?;
    validate_key(key, prefix)?;
    Ok((bucket, key))
}
fn hdfs(value: &str, args: &Args) -> Result<(hadoop_client::HdfsClient, String)> {
    let raw_path = value
        .strip_prefix("hdfs://")
        .and_then(|rest| rest.find('/').map(|i| &rest[i..]))
        .context("HDFS absolute path required")?;
    let url = url::Url::parse(value)?;
    ensure!(
        url.scheme() == "hdfs"
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none(),
        "expected hdfs://HOST:PORT/absolute/path"
    );
    let host = url.host_str().context("missing HDFS host")?;
    let port = url.port().context("explicit HDFS port required")?;
    let path = url.path();
    ensure!(
        path == raw_path
            && !path.contains('%')
            && !path.contains('\\')
            && !path.chars().any(char::is_control)
            && path != "/"
            && path
                .split('/')
                .skip(1)
                .all(|p| !p.is_empty() && p != "." && p != ".."),
        "HDFS path must be absolute without escapes or dot components"
    );
    let client = if let Some(dir) = &args.hdfs_tls_dir {
        let name = args
            .hdfs_tls_name
            .as_deref()
            .context("--hdfs-tls-name required with --hdfs-tls-dir")?;
        let identity = hadoop_ipc::tls::ClientIdentity::from_dir(dir, name)?;
        hadoop_client::HdfsClient::connect_tls((host, port), &args.user, &identity)?
    } else {
        hadoop_client::HdfsClient::connect((host, port), &args.user)?
    };
    Ok((client, path.into()))
}
struct LimitedWriter<'a> {
    file: &'a mut File,
    left: u64,
}
impl Write for LimitedWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() as u64 > self.left {
            return Err(std::io::Error::other("temporary file size limit exceeded"));
        }
        let n = self.file.write(bytes)?;
        self.left -= n as u64;
        Ok(n)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}
fn main() -> Result<()> {
    let args = Args::parse();
    let client = S3Client::new(
        &args.endpoint,
        &args.region,
        Credentials {
            access_key: std::env::var("AWS_ACCESS_KEY_ID").context("AWS_ACCESS_KEY_ID required")?,
            secret_key: std::env::var("AWS_SECRET_ACCESS_KEY")
                .context("AWS_SECRET_ACCESS_KEY required")?,
            session_token: std::env::var("AWS_SESSION_TOKEN").ok(),
        },
        args.allow_http_loopback,
        args.max_bytes,
    )?;
    match &args.command {
        Command::Head { object: path } => {
            let (b, k) = object(path, false)?;
            let head = client.head(b, k)?;
            println!("{}\t{}", head.bytes, head.etag);
        }
        Command::List {
            prefix,
            max_entries,
        } => {
            let (b, k) = object(prefix, true)?;
            for entry in client.list(b, k, *max_entries)? {
                println!("{}\t{}", entry.bytes, entry.key);
            }
        }
        Command::Get {
            object: path,
            destination,
        } => {
            let (b, k) = object(path, false)?;
            let mut source = client.download(b, k)?;
            let parent = destination
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(std::path::Path::new("."));
            let mut temp = tempfile::NamedTempFile::new_in(parent)?;
            std::io::copy(&mut source, &mut temp)?;
            temp.as_file().sync_all()?;
            temp.persist_noclobber(destination).map_err(|e| e.error)?;
        }
        Command::Put {
            source,
            object: path,
        } => {
            let (b, k) = object(path, false)?;
            println!("{}", client.put(b, k, File::open(source)?)?);
        }
        Command::Cp {
            source,
            destination,
        } => {
            if source.starts_with("s3://") && destination.starts_with("hdfs://") {
                let (b, k) = object(source, false)?;
                let mut file = client.download(b, k)?;
                let (mut hdfs, path) = hdfs(destination, &args)?;
                let options = hadoop_client::WriteOptions {
                    replication: args.replication,
                    ..Default::default()
                };
                println!("{}", hdfs.put(&path, &mut file, &options)?);
            } else if source.starts_with("hdfs://") && destination.starts_with("s3://") {
                let (b, k) = object(destination, false)?;
                let (mut hdfs, path) = hdfs(source, &args)?;
                ensure!(
                    hdfs.stat(&path)?.length <= args.max_bytes,
                    "HDFS source exceeds temporary file limit"
                );
                let mut file = tempfile::tempfile()?;
                hdfs.get(
                    &path,
                    &mut LimitedWriter {
                        file: &mut file,
                        left: args.max_bytes,
                    },
                )?;
                file.seek(SeekFrom::Start(0))?;
                println!("{}", client.put(b, k, file)?);
            } else {
                bail!("cp requires one hdfs:// and one s3:// file");
            }
        }
    }
    Ok(())
}
