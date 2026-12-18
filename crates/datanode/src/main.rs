use clap::Parser;
use std::{net::SocketAddr, path::PathBuf};
#[derive(Parser)]
struct Args {
    #[arg(long, default_value = "127.0.0.1:9866")]
    bind: SocketAddr,
    #[arg(long, default_value = "data/datanode")]
    data_dir: PathBuf,
    #[arg(long)]
    namenode: Option<SocketAddr>,
    /// Additional ordered NameNode endpoints for automatic active failover.
    #[arg(long, requires = "namenode")]
    namenode_peer: Vec<SocketAddr>,
    #[arg(long)]
    advertise: Option<SocketAddr>,
    #[arg(long)]
    peer: Vec<SocketAddr>,
    #[arg(long, requires_all = ["namenode_tls_name", "namenode"])]
    namenode_tls_dir: Option<PathBuf>,
    #[arg(long, requires = "namenode_tls_dir")]
    namenode_tls_name: Option<String>,
    #[arg(long, requires = "transfer_tls_name")]
    transfer_tls_dir: Option<PathBuf>,
    #[arg(long, requires = "transfer_tls_dir")]
    transfer_tls_name: Option<String>,
    #[arg(
        long,
        requires = "transfer_tls_dir",
        conflicts_with = "block_token_keyring"
    )]
    block_token_key_file: Option<PathBuf>,
    /// Versioned block-token keyring, atomically reloaded before each verification.
    #[arg(
        long,
        requires = "transfer_tls_dir",
        conflicts_with = "block_token_key_file"
    )]
    block_token_keyring: Option<PathBuf>,
    /// Permit unauthenticated SIMPLE on non-loopback addresses.
    #[arg(long)]
    allow_insecure_simple: bool,
    #[arg(long, default_value_t = 3)]
    heartbeat_seconds: u64,
}
impl Args {
    fn validate(&self) -> Result<(), &'static str> {
        if self.namenode_peer.len() > 31 {
            return Err("at most 31 additional NameNode endpoints are supported");
        }
        let reporter_tls = self.namenode_tls_dir.is_some();
        let transfer_tls = self.transfer_tls_dir.is_some();
        if self.namenode.is_some() && reporter_tls != transfer_tls {
            return Err(
                "with --namenode, reporter and block transfer must both use TLS; configure both --namenode-tls-dir/name and --transfer-tls-dir/name",
            );
        }
        if !self.allow_insecure_simple {
            if !self.bind.ip().is_loopback() && !transfer_tls {
                return Err(
                    "non-loopback --bind requires transfer mTLS or explicit --allow-insecure-simple",
                );
            }
            if (self.namenode.is_some_and(|addr| !addr.ip().is_loopback())
                || self
                    .namenode_peer
                    .iter()
                    .any(|addr| !addr.ip().is_loopback()))
                && !reporter_tls
            {
                return Err(
                    "non-loopback --namenode requires reporter mTLS or explicit --allow-insecure-simple",
                );
            }
        }
        Ok(())
    }
}
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let a = Args::parse();
    a.validate()?;
    let mut store =
        hadoop_datanode::BlockStore::open(&a.data_dir, 512)?.with_allowed_peers(a.peer.clone());
    let namenode_tls = a
        .namenode_tls_dir
        .as_ref()
        .map(|dir| {
            hadoop_ipc::tls::ClientIdentity::from_dir(
                dir,
                a.namenode_tls_name
                    .as_deref()
                    .expect("clap requires TLS name"),
            )
        })
        .transpose()?;
    if let Some(dir) = &a.transfer_tls_dir {
        store = store.with_transfer_tls(
            hadoop_ipc::tls::ServerIdentity::from_dir(dir)?,
            hadoop_ipc::tls::ClientIdentity::from_dir(
                dir,
                a.transfer_tls_name
                    .as_deref()
                    .expect("clap requires TLS name"),
            )?,
        );
    }
    if let Some(key_file) = &a.block_token_key_file {
        store = store.with_block_token_signer(hadoop_datanode::token::BlockTokenSigner::from_key(
            &std::fs::read(key_file)?,
        )?);
    }
    if let Some(keyring) = &a.block_token_keyring {
        store = store.with_block_token_signer(
            hadoop_datanode::token::BlockTokenSigner::from_keyring_file(keyring)?,
        );
    }
    let listener = std::net::TcpListener::bind(a.bind)?;
    if let Some(namenode) = a.namenode {
        let mut endpoints = vec![namenode];
        endpoints.extend(a.namenode_peer.iter().copied());
        let mut failover = hadoop_datanode::report::ReporterFailover::new(endpoints)?;
        let address = a.advertise.unwrap_or(listener.local_addr()?);
        if address.ip().is_unspecified() {
            return Err("--advertise is required with an unspecified bind address".into());
        }
        let uuid_path = a.data_dir.join("datanode.uuid");
        let uuid = match std::fs::read_to_string(&uuid_path) {
            Ok(s) => s,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                let value = format!(
                    "DN-{}-{}",
                    std::process::id(),
                    std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)?
                        .as_nanos()
                );
                std::fs::write(uuid_path, &value)?;
                value
            }
            Err(e) => return Err(e.into()),
        };
        let reporter = hadoop_datanode::report::NamenodeReporter {
            namenode,
            identity: hadoop_protocol::DatanodeIdProto {
                ip_addr: address.ip().to_string(),
                host_name: address.ip().to_string(),
                datanode_uuid: uuid.trim().into(),
                xfer_port: u32::from(address.port()),
                info_port: 0,
                ipc_port: 0,
                info_secure_port: None,
            },
            store: store.clone(),
            allowed_transfer_targets: a.peer,
        };
        std::thread::spawn(move || {
            loop {
                if let Err(e) = failover.poll(&reporter, namenode_tls.as_ref()) {
                    eprintln!("datanode report: {e}");
                }
                std::thread::sleep(std::time::Duration::from_secs(a.heartbeat_seconds.max(1)));
            }
        });
    }
    hadoop_datanode::serve_listener(store, listener)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn args(flags: &[&str]) -> Args {
        Args::try_parse_from(std::iter::once("datanode").chain(flags.iter().copied())).unwrap()
    }
    #[test]
    fn loopback_simple_is_preserved_and_remote_simple_needs_explicit_opt_in() {
        assert!(args(&[]).validate().is_ok());
        assert!(args(&["--bind", "[::1]:9866"]).validate().is_ok());
        for bind in ["0.0.0.0:9866", "[::]:9866", "192.0.2.1:9866"] {
            assert!(args(&["--bind", bind]).validate().is_err());
            assert!(
                args(&["--bind", bind, "--allow-insecure-simple"])
                    .validate()
                    .is_ok()
            );
        }
        assert!(args(&["--namenode", "192.0.2.2:9000"]).validate().is_err());
        assert!(
            args(&["--namenode", "192.0.2.2:9000", "--allow-insecure-simple"])
                .validate()
                .is_ok()
        );
    }
    #[test]
    fn tls_reporting_and_transfer_are_required_together_even_on_loopback() {
        for insecure in [false, true] {
            for partial in [
                [
                    "--namenode-tls-dir",
                    "certs",
                    "--namenode-tls-name",
                    "localhost",
                ],
                [
                    "--transfer-tls-dir",
                    "certs",
                    "--transfer-tls-name",
                    "localhost",
                ],
            ] {
                let mut flags = vec!["--namenode", "127.0.0.1:9000"];
                flags.extend(partial);
                if insecure {
                    flags.push("--allow-insecure-simple");
                }
                assert!(args(&flags).validate().is_err());
            }
        }
        assert!(
            args(&[
                "--bind",
                "0.0.0.0:9866",
                "--namenode",
                "192.0.2.2:9000",
                "--namenode-tls-dir",
                "certs",
                "--namenode-tls-name",
                "localhost",
                "--transfer-tls-dir",
                "certs",
                "--transfer-tls-name",
                "localhost"
            ])
            .validate()
            .is_ok()
        );
        assert!(
            args(&[
                "--bind",
                "0.0.0.0:9866",
                "--transfer-tls-dir",
                "certs",
                "--transfer-tls-name",
                "localhost"
            ])
            .validate()
            .is_ok()
        );
    }
    #[test]
    fn incomplete_tls_flags_fail_during_argument_parsing() {
        for flags in [
            vec!["--namenode-tls-dir", "certs"],
            vec!["--namenode-tls-name", "localhost"],
            vec!["--transfer-tls-dir", "certs"],
            vec!["--transfer-tls-name", "localhost"],
            vec!["--block-token-key-file", "key"],
            vec!["--block-token-keyring", "ring"],
        ] {
            assert!(Args::try_parse_from(std::iter::once("datanode").chain(flags)).is_err());
        }
        assert!(
            Args::try_parse_from([
                "datanode",
                "--transfer-tls-dir",
                "certs",
                "--transfer-tls-name",
                "localhost",
                "--block-token-key-file",
                "key",
                "--block-token-keyring",
                "ring"
            ])
            .is_err()
        );
    }
}
