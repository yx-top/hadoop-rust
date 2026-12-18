use anyhow::{Context, Result, ensure};
use clap::Parser;
use hadoop_common::Configuration;
use hadoop_ipc::tls::{ClientIdentity, ServerIdentity};
use hadoop_namenode::{NameNode, Promotion};
use std::{
    net::{SocketAddr, TcpListener},
    path::PathBuf,
    sync::Arc,
};

#[derive(Default, Parser)]
#[command(
    name = "namenode",
    about = "Native HDFS NameNode with mTLS and manual or leased quorum promotion"
)]
struct Args {
    /// Static UTF-8 group mapping. Each line is USER GROUP1 GROUP2 ...
    #[arg(long)]
    groups_file: Option<PathBuf>,
    /// Offline migration into a new --data-dir. Exits before binding any listener.
    #[arg(long,requires_all=["version_file","data_dir"], conflicts_with_all=["promote","bind","tls_dir","conf","groups_file"])]
    import_fsimage: Option<PathBuf>,
    #[arg(long, requires = "import_fsimage")]
    version_file: Option<PathBuf>,
    /// Ordered, finalized EditLog segments following the image.
    #[arg(long, requires = "import_fsimage")]
    edits: Vec<PathBuf>,
    /// Read-only source block pool finalized directories.
    #[arg(long, requires = "import_fsimage")]
    finalized: Vec<PathBuf>,
    #[arg(long)]
    conf: Option<PathBuf>,
    #[arg(long)]
    bind: Option<SocketAddr>,
    #[arg(long)]
    data_dir: Option<PathBuf>,
    #[arg(long = "datanode", required = true)]
    datanodes: Vec<SocketAddr>,
    #[arg(long)]
    tls_dir: Option<PathBuf>,
    /// Permit client asserted SIMPLE identities on an isolated test network.
    #[arg(long, conflicts_with = "tls_dir")]
    allow_insecure_simple: bool,
    #[arg(long, requires = "tls_dir")]
    block_token_key_file: Option<PathBuf>,
    /// Atomically reload a versioned block capability keyring.
    #[arg(long, requires = "tls_dir", conflicts_with = "block_token_key_file")]
    block_token_keyring: Option<PathBuf>,
    #[arg(long,requires_all=["tls_dir","transfer_tls_name"])]
    transfer_tls_dir: Option<PathBuf>,
    #[arg(long, requires = "transfer_tls_dir")]
    transfer_tls_name: Option<String>,
    /// Acquire a new epoch. The previous active must be isolated first.
    #[arg(long,requires_all=["journals","cluster_id","journal_id","journal_key_file"])]
    promote: bool,
    /// Required once to create an empty journal. Remove before any restart.
    #[arg(long, requires = "promote")]
    initialize_journal: bool,
    /// Wait for a majority lease and serve only while it remains valid.
    #[arg(long, requires = "promote")]
    auto_ha: bool,
    #[arg(long, value_parser=clap::value_parser!(u64).range(3000..=30000),requires="auto_ha")]
    lease_ms: Option<u64>,
    /// Checkpoint after this many journal transactions. Zero disables the timer.
    #[arg(long, requires = "promote")]
    checkpoint_every: Option<u64>,
    /// Reload the RPC trust store and identity when this marker file changes.
    #[arg(long, requires = "tls_dir")]
    tls_reload_marker: Option<PathBuf>,
    /// Persist native delegation tokens in an exclusive local journal.
    #[arg(long, requires = "tls_dir", conflicts_with = "promote")]
    delegation_journal: Option<PathBuf>,
    #[arg(long = "journal", requires = "promote")]
    journals: Vec<SocketAddr>,
    #[arg(long, requires = "promote")]
    cluster_id: Option<String>,
    #[arg(long, requires = "promote")]
    journal_id: Option<String>,
    #[arg(long, requires = "promote")]
    journal_key_file: Option<PathBuf>,
}

impl Args {
    fn resolve(&self) -> Result<(SocketAddr, PathBuf)> {
        let conf = match self
            .conf
            .clone()
            .or_else(|| std::env::var_os("HADOOP_CONF_DIR").map(PathBuf::from))
        {
            None => Configuration::new(),
            Some(dir) => {
                ensure!(dir.is_dir(), "configuration directory not found");
                Configuration::load_directory(dir)?
            }
        };
        ensure!(
            conf.get_or("hadoop.security.authentication", "simple")
                .trim()
                .eq_ignore_ascii_case("simple"),
            "only SIMPLE authentication is available; refusing security downgrade"
        );
        for key in [
            "dfs.block.access.token.enable",
            "dfs.encrypt.data.transfer",
            "hadoop.security.authorization",
        ] {
            ensure!(
                !conf.get_bool(key)?.unwrap_or(false),
                "{key} is unsupported; refusing security downgrade"
            );
        }
        ensure!(
            conf.get_trimmed("dfs.data.transfer.protection")
                .is_none_or(|s| s.is_empty()),
            "SASL data protection is not implemented"
        );
        let addr = match self.bind {
            Some(addr) => addr,
            None => conf
                .get_or("dfs.namenode.rpc-address", "127.0.0.1:9000")
                .trim()
                .parse()
                .context("expected numeric dfs.namenode.rpc-address with a port")?,
        };
        ensure!(
            addr.ip().is_loopback() || self.tls_dir.is_some() || self.allow_insecure_simple,
            "non-loopback RPC requires mTLS or explicit --allow-insecure-simple on isolated networks"
        );
        let path = match self.data_dir.clone() {
            Some(path) => path,
            None => {
                let value = conf.get_or("dfs.namenode.name.dir", "data/namenode");
                let value = value.trim();
                let raw = value
                    .strip_prefix("file://")
                    .or_else(|| value.strip_prefix("file:"))
                    .unwrap_or(value);
                ensure!(
                    !raw.is_empty()
                        && !raw.contains([',', '%'])
                        && !raw.contains("://")
                        && (!value.starts_with("file:") || raw.starts_with('/')),
                    "only one local NameNode directory is supported"
                );
                PathBuf::from(raw)
            }
        };
        Ok((addr, path))
    }
}
fn main() -> Result<()> {
    let args = Args::parse();
    if let Some(image) = args.import_fsimage.as_ref() {
        let snapshot = hadoop_migration::migrate(
            image,
            args.version_file.as_ref().context("VERSION is required")?,
            &args.edits,
        )?;
        NameNode::import_offline(
            args.data_dir
                .as_deref()
                .context("destination is required")?,
            &args.datanodes,
            &args.finalized,
            &snapshot,
        )?;
        eprintln!(
            "Imported and verified {} inodes at transaction {}",
            snapshot.entries.len(),
            snapshot.transaction_id
        );
        return Ok(());
    }
    let groups = args
        .groups_file
        .as_ref()
        .map(hadoop_namenode::groups::Groups::from_file)
        .transpose()?
        .unwrap_or_default();
    let (bind, dir) = args.resolve()?;
    let tls = args
        .tls_dir
        .as_ref()
        .map(ServerIdentity::from_dir)
        .transpose()?;
    let transfer = match (&args.transfer_tls_dir, &args.transfer_tls_name) {
        (Some(path), Some(name)) => Some(ClientIdentity::from_dir(path, name)?),
        _ => None,
    };
    ensure!(
        tls.is_some() == transfer.is_some(),
        "TLS listener requires block transfer TLS credentials"
    );
    use hadoop_datanode::token::BlockTokenSigner;
    let signer = match (&args.block_token_key_file, &args.block_token_keyring) {
        (Some(p), None) => Some(BlockTokenSigner::from_key(&std::fs::read(p)?)?),
        (None, Some(p)) => Some(BlockTokenSigner::from_keyring_file(p)?),
        (None, None) => None,
        _ => anyhow::bail!("conflicting block keys"),
    };
    ensure!(
        tls.is_some() == signer.is_some(),
        "TLS requires --block-token-key-file or --block-token-keyring"
    );
    // A standby does not queue RPCs. The SDK can try another endpoint.
    let listener = if args.auto_ha {
        None
    } else {
        Some(TcpListener::bind(bind)?)
    };
    let mut nn = if args.promote {
        let key =
            std::fs::read_to_string(args.journal_key_file.context("missing journal key file")?)?;
        let mut failed_attempts = 0u64;
        loop {
            let attempt = NameNode::promote(
                &dir,
                args.datanodes.clone(),
                Promotion {
                    journals: args.journals.clone(),
                    cluster: args.cluster_id.as_deref().context("missing cluster id")?,
                    journal: args.journal_id.as_deref().context("missing journal id")?,
                    initialize: args.initialize_journal,
                    lease_duration: args
                        .auto_ha
                        .then(|| std::time::Duration::from_millis(args.lease_ms.unwrap_or(10000))),
                    token: key.trim_end_matches(['\r', '\n']),
                },
            );
            match attempt {
                Ok(node) => break node,
                Err(e)
                    if args.auto_ha
                        && !args.initialize_journal
                        && e.downcast_ref::<hadoop_journal::Error>().is_some() =>
                {
                    if failed_attempts.is_multiple_of(20) {
                        eprintln!("standby awaiting journal lease: {e}");
                    }
                    failed_attempts = failed_attempts.saturating_add(1);
                    std::thread::sleep(std::time::Duration::from_millis(
                        500 + u64::from(std::process::id() % 203),
                    ));
                }
                Err(e) => return Err(e),
            }
        }
    } else {
        NameNode::open(dir, args.datanodes)?
    };
    if let (Some(identity), Some(signer)) = (transfer, signer) {
        nn = nn.with_transfer_tls(identity, signer);
    }
    if let Some(path) = args.delegation_journal {
        let store = hadoop_ipc::delegation::TokenStore::open(
            path,
            &nn.registry().namespace().block_pool_id,
            Default::default(),
        )?;
        nn = nn.with_delegation(store)?;
    }
    let nn = Arc::new(nn.with_groups(groups));
    let listener = match listener {
        Some(l) => l,
        None => TcpListener::bind(bind)?,
    };
    if args.promote {
        let weak = Arc::downgrade(&nn);
        let pause = std::time::Duration::from_millis(args.lease_ms.unwrap_or(10000) / 4);
        let interval = args.checkpoint_every.unwrap_or(1024);
        let automatic = args.auto_ha;
        std::thread::Builder::new()
            .name("journal-maintenance".into())
            .spawn(move || {
                loop {
                    std::thread::sleep(pause);
                    let Some(node) = weak.upgrade() else { break };
                    if let Err(e) = node.maintain(interval) {
                        eprintln!("journal maintenance: {e}");
                        if automatic && node.epoch().is_err() {
                            std::process::exit(75);
                        }
                    }
                }
            })?;
    }
    if args.promote {
        let weak = Arc::downgrade(&nn);
        std::thread::Builder::new()
            .name("journal-catchup".into())
            .spawn(move || {
                loop {
                    std::thread::sleep(std::time::Duration::from_secs(30));
                    let Some(node) = weak.upgrade() else { break };
                    if let Err(e) = node.catch_up_journals() {
                        eprintln!("journal synchronization failed, NameNode fenced: {e}");
                        break;
                    }
                }
            })?;
    }
    eprintln!(
        "namenode listening on {} with {} datanodes ({}, {}) epoch={}",
        listener.local_addr()?,
        nn.targets().len(),
        if tls.is_some() {
            "mTLS"
        } else {
            "unauthenticated SIMPLE"
        },
        if args.promote {
            "native quorum"
        } else {
            "standalone"
        },
        nn.epoch()?
    );
    match tls {
        Some(identity) => {
            let rotating = hadoop_ipc::rotation::ReloadableServerIdentity::new(identity);
            if let (Some(marker), Some(dir)) = (args.tls_reload_marker, args.tls_dir) {
                let mut previous = std::fs::read(&marker)?;
                let reload = rotating.clone();
                std::thread::Builder::new()
                    .name("tls-reload".into())
                    .spawn(move || {
                        loop {
                            std::thread::sleep(std::time::Duration::from_secs(1));
                            let Ok(next) = std::fs::read(&marker) else {
                                continue;
                            };
                            if previous == next {
                                continue;
                            }
                            match reload.reload_from_dir(&dir) {
                                Ok(generation) => {
                                    previous = next;
                                    eprintln!("RPC identity generation {generation} loaded");
                                }
                                Err(e) => eprintln!("RPC identity reload rejected: {e}"),
                            }
                        }
                    })?;
            }
            nn.serve_rotating(listener, rotating)
        }
        None => nn.serve(listener),
    }
}

#[test]
fn xml_config_cli_precedence_and_refuse_security_downgrade() {
    let dir = tempfile::tempdir().unwrap();
    let xml = dir.path().join("hdfs-site.xml");
    std::fs::write(
        &xml,
        r#"<configuration>
       <property><name>dfs.namenode.rpc-address</name><value>127.0.0.1:9019</value></property>
       <property><name>dfs.namenode.name.dir</name><value>file:///tmp/ns</value></property>
       </configuration>"#,
    )
    .unwrap();
    let mut args = Args {
        bind: None,
        data_dir: None,
        conf: Some(dir.path().into()),
        ..Default::default()
    };
    assert_eq!(
        args.resolve().unwrap(),
        ("127.0.0.1:9019".parse().unwrap(), PathBuf::from("/tmp/ns"))
    );
    args.bind = Some("127.0.0.1:9020".parse().unwrap());
    assert_eq!(args.resolve().unwrap().0.port(), 9020);
    std::fs::write(xml,r#"<configuration><property><name>hadoop.security.authentication</name><value>kerberos</value></property></configuration>"#).unwrap();
    assert!(args.resolve().is_err());
}

#[test]
fn public_simple_listener_requires_explicit_opt_in() {
    let mut args = Args::try_parse_from([
        "namenode",
        "--bind",
        "0.0.0.0:9123",
        "--datanode",
        "127.0.0.1:9866",
    ])
    .unwrap();
    assert!(args.resolve().is_err());
    args.allow_insecure_simple = true;
    assert!(args.resolve().is_ok());
    assert!(
        Args::try_parse_from([
            "namenode",
            "--bind",
            "0.0.0.0:9123",
            "--datanode",
            "127.0.0.1:9866",
            "--tls-dir",
            "dir",
            "--allow-insecure-simple"
        ])
        .is_err()
    );
    assert!(
        Args::try_parse_from(["namenode", "--promote", "--datanode", "127.0.0.1:9866"]).is_err()
    );
}
