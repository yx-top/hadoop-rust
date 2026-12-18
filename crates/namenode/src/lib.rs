//! JVM-free native NameNode implementing the Hadoop ClientProtocol subset.
mod acl;
mod files;
pub mod groups;
mod import;
mod storage;
use hadoop_ipc::rotation::{ReloadableServerIdentity, serve_rotating_tls_connection};
use hadoop_ipc::tls::{ClientIdentity, ServerIdentity};
pub use storage::Promotion;
mod mutate;
mod namespace;
mod pipeline;
mod read;
mod reconcile;
mod reports;
mod snapshot;
mod xattr;

use anyhow::{Result, anyhow};
use hadoop_datanode::{
    BlockId,
    report::DatanodeRegistry,
    token::{BlockAccess, BlockTokenSigner},
};
use hadoop_ipc::{Request, RpcError, ServerConfig};
use hadoop_protocol::hadoop::hdfs::*;
use prost::Message;
use redb::{Database, ReadableTable, TableDefinition};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    net::{SocketAddr, TcpListener},
    path::Path,
    sync::{Arc, Mutex},
    thread,
};

use namespace::{IO, Namespace};

const STATE: TableDefinition<&str, &[u8]> = TableDefinition::new("namespace_state");
const MAGIC: &[u8; 8] = b"HRNS0001";

#[cfg(test)]
fn encode_state(state: &Namespace) -> Result<Vec<u8>> {
    let mut frame = Vec::with_capacity(4096);
    frame.extend_from_slice(MAGIC);
    frame.resize(40, 0);
    serde_json::to_writer(&mut frame, state)?;
    let digest = Sha256::digest(&frame[40..]);
    frame[8..40].copy_from_slice(&digest);
    Ok(frame)
}

fn decode_state(frame: &[u8]) -> Result<Namespace> {
    anyhow::ensure!(
        frame.len() > 40 && frame.starts_with(MAGIC),
        "unknown native NameNode state format"
    );
    anyhow::ensure!(
        Sha256::digest(&frame[40..])[..] == frame[8..40],
        "namespace checksum mismatch"
    );
    let state: Namespace = serde_json::from_slice(&frame[40..])?;
    validate_state(&state)?;
    Ok(state)
}
fn validate_state(state: &Namespace) -> Result<()> {
    anyhow::ensure!(
        state.files.get("/").is_some_and(namespace::Inode::dir) && !state.pool.is_empty(),
        "invalid namespace root or pool"
    );
    for (path, inode) in &state.files {
        anyhow::ensure!(
            namespace::read_path(path)? == *path
                && state.inode(namespace::parent(path))?.dir()
                && inode.id <= state.serial,
            "invalid persisted inode at {path}"
        );
        for block in &inode.blocks {
            anyhow::ensure!(
                !inode.dir()
                    && block.id <= state.serial
                    && block.len <= inode.block_size
                    && !block.nodes.is_empty()
                    && (block.len != 0 || inode.writer.is_some()),
                "invalid persisted block at {path}"
            );
        }
    }
    Ok(())
}
pub const CLIENT_PROTOCOL: &str = "org.apache.hadoop.hdfs.protocol.ClientProtocol";

pub struct NameNode {
    storage: Mutex<storage::Durable>,
    groups: groups::Groups,
    delegation: Option<Mutex<hadoop_ipc::delegation::TokenStore>>,
    transfer_tls: Option<ClientIdentity>,
    signer: Option<BlockTokenSigner>,
    state: Mutex<Namespace>,
    targets: Vec<SocketAddr>,
    registry: DatanodeRegistry,
    pub(crate) reconciliation: Mutex<reconcile::ReconcileState>,
}
impl NameNode {
    pub fn with_groups(mut self, groups: groups::Groups) -> Self {
        self.groups = groups;
        self
    }
    pub fn open(data_dir: impl AsRef<Path>, targets: Vec<SocketAddr>) -> Result<Self> {
        Self::start(data_dir, targets, None)
    }
    pub fn promote(
        data_dir: impl AsRef<Path>,
        targets: Vec<SocketAddr>,
        config: Promotion<'_>,
    ) -> Result<Self> {
        Self::start(data_dir, targets, Some(config))
    }
    pub fn with_transfer_tls(mut self, identity: ClientIdentity, signer: BlockTokenSigner) -> Self {
        self.signer = Some(signer);
        self.transfer_tls = Some(identity);
        self
    }
    /// A local token journal is intentionally limited to standalone mTLS nodes.
    pub fn with_delegation(mut self, store: hadoop_ipc::delegation::TokenStore) -> Result<Self> {
        anyhow::ensure!(
            self.signer.is_some() && self.epoch()? == 0,
            "delegation journal requires standalone mTLS"
        );
        self.delegation = Some(Mutex::new(store));
        Ok(self)
    }
    fn start(
        data_dir: impl AsRef<Path>,
        targets: Vec<SocketAddr>,
        promote: Option<Promotion<'_>>,
    ) -> Result<Self> {
        if targets.is_empty()
            || targets
                .iter()
                .any(|a| a.ip().is_unspecified() || a.port() == 0)
        {
            return Err(anyhow!(
                "at least one concrete DataNode address is required"
            ));
        }
        let mut uniq = targets.clone();
        uniq.sort();
        uniq.dedup();
        if uniq.len() != targets.len() {
            return Err(anyhow!("duplicate DataNode address"));
        }
        let (durable, state) = storage::Durable::open(data_dir.as_ref(), promote)?;
        let info = NamespaceInfoProto {
            build_version: "native-hadoop-rust/0.1".into(),
            unused: 0,
            block_pool_id: state.pool.clone(),
            storage_info: StorageInfoProto {
                layout_version: (-67_i32) as u32,
                namespce_id: state.imported.as_ref().map_or(1, |v| v.namespace_id),
                cluster_id: state
                    .imported
                    .as_ref()
                    .map_or_else(|| format!("CID-{}", state.pool), |v| v.cluster_id.clone()),
                c_time: state.imported.as_ref().map_or(0, |v| v.creation_time),
            },
            software_version: "3.5.0-native".into(),
            capabilities: Some(0),
            state: None,
        };
        let registry = DatanodeRegistry::new(info, targets.clone());
        Ok(Self {
            storage: Mutex::new(durable),
            groups: groups::Groups::default(),
            delegation: None,
            transfer_tls: None,
            signer: None,
            state: Mutex::new(state),
            targets,
            registry,
            reconciliation: Mutex::default(),
        })
    }
    pub fn targets(&self) -> &[SocketAddr] {
        &self.targets
    }
    pub fn registry(&self) -> &DatanodeRegistry {
        &self.registry
    }
    fn key(r: &Request, user: &str) -> String {
        let mut h = Sha256::new();
        h.update(user.as_bytes());
        h.update([0]);
        h.update(&r.client_id);
        h.update(r.call_id.to_be_bytes());
        h.update(r.method.as_bytes());
        h.update([0]);
        h.update(&r.message);
        format!("{:x}", h.finalize())
    }
    fn require_active(&self) -> std::result::Result<(), RpcError> {
        self.active()
            .map_err(|e| RpcError::new("org.apache.hadoop.ipc.StandbyException", e.to_string()))
    }
    pub fn handle(&self, r: Request) -> std::result::Result<Vec<u8>, RpcError> {
        let user = r.user.clone().unwrap_or_default();
        self.groups.with_user(&user, || self.handle_scoped(r))
    }
    fn handle_scoped(&self, r: Request) -> std::result::Result<Vec<u8>, RpcError> {
        if r.protocol == hadoop_datanode::report::PROTOCOL {
            self.require_active()?;
        }
        if let Some(result) = self.registry.handle(&r) {
            if result.is_ok() && r.method == "blockReport" {
                self.reconcile()
                    .map_err(|e| RpcError::new(IO, e.to_string()))?;
            }
            if r.method == "sendHeartbeat" {
                let mut msg =
                    hadoop_protocol::hadoop::hdfs::datanode::HeartbeatResponseProto::decode(
                        &*result?,
                    )
                    .map_err(|e| RpcError::new(IO, e.to_string()))?;
                msg.ha_status.txid = self.epoch().map_err(|e| RpcError::new(IO, e.to_string()))?;
                return Ok(msg.encode_to_vec());
            }
            self.epoch().map_err(|e| RpcError::new(IO, e.to_string()))?;
            return result;
        }
        if r.protocol != CLIENT_PROTOCOL || r.protocol_version != 1 {
            return Err(RpcError::new(IO, "unsupported protocol or version"));
        }
        let user = r
            .user
            .as_deref()
            .filter(|u| {
                !u.trim().is_empty()
                    && u.len() <= 256
                    && !u.contains(char::is_control)
                    && r.real_user.is_none()
            })
            .ok_or_else(|| {
                RpcError::new(namespace::DENIED, "requires a SIMPLE user without proxying")
            })?;
        let mut state = self
            .state
            .lock()
            .map_err(|_| RpcError::new(IO, "state lock poisoned"))?;
        self.require_active()?;
        if r.retry_count >= 0 {
            let key = Self::key(&r, user);
            if let Some((_, body)) = state.replies.iter().find(|(k, _)| k == &key) {
                let result = self
                    .issue_write(&state, &r, user, body.clone())
                    .map_err(|e| RpcError::new(IO, e.to_string()));
                self.epoch().map_err(|e| RpcError::new(IO, e.to_string()))?;
                return result;
            }
        }
        let result = (|| -> Result<Vec<u8>> {
            if let Some(body) =
                state.query(&r, user, self.targets.len() as u32, self.signer.as_ref())?
            {
                return Ok(body);
            }
            if let Some(report) = self.report(&state, &r, user)? {
                return Ok(report);
            }
            self.transact(&mut state, |candidate| {
                let body = candidate.apply(&r, user, &self.targets, self.transfer_tls.as_ref())?;
                candidate.check_quotas()?;
                if matches!(
                    r.method.as_str(),
                    "delete"
                        | "create"
                        | "abandonBlock"
                        | "getAdditionalDatanode"
                        | "rename2"
                        | "setReplication"
                        | "truncate"
                        | "deleteSnapshot"
                ) {
                    candidate.record_removals();
                }
                if matches!(r.method.as_str(), "complete" | "recoverLease" | "delete") {
                    let valid: std::collections::HashSet<_> = candidate
                        .files
                        .values()
                        .filter_map(|f| f.writer.as_ref())
                        .collect();
                    candidate.leases.retain(|key, _| valid.contains(key));
                }
                let reply = (r.retry_count >= 0).then(|| (Self::key(&r, user), body.clone()));
                Ok((self.issue_write(candidate, &r, user, body)?, reply))
            })
        })();
        if result.is_ok() {
            self.epoch().map_err(|e| RpcError::new(IO, e.to_string()))?;
        }
        result.map_err(|e| match e.downcast::<RpcError>() {
            Ok(e) => e,
            Err(e) => RpcError::new(IO, e.to_string()),
        })
    }
    fn issue_write(
        &self,
        state: &Namespace,
        r: &Request,
        user: &str,
        body: Vec<u8>,
    ) -> Result<Vec<u8>> {
        // Keep capabilities out of durable retry entries. A transport retry
        // reissues the same allocation for the same authenticated principal.
        if matches!(r.method.as_str(), "addBlock" | "getAdditionalDatanode")
            && let Some(signer) = &self.signer
        {
            let mut msg = AddBlockResponseProto::decode(&*body)?;
            // Both Hadoop responses carry one required LocatedBlock at tag 1.
            let (src, client, file_id) = if r.method == "addBlock" {
                let q = read::decode::<AddBlockRequestProto>(r)?;
                (q.src, q.client_name, q.file_id)
            } else {
                let q = read::decode::<GetAdditionalDatanodeRequestProto>(r)?;
                (q.src, q.client_name, q.file_id)
            };
            let path = namespace::path(&src)?;
            state.traverse(&path, user)?;
            let inode = state.inode(&path)?;
            inode.check(user, 2)?;
            inode.lease(&client, file_id, user)?;
            namespace::require(
                inode.blocks.last().is_some_and(|b| {
                    b.len == 0
                        && b.as_proto(&state.pool) == msg.block.b
                        && b.located(&state.pool, msg.block.offset).locs == msg.block.locs
                }),
                IO,
                "stale write allocation",
            )?;
            authorize(signer, &mut msg.block, user, BlockAccess::Write)?;
            return Ok(msg.encode_to_vec());
        }
        Ok(body)
    }
    pub fn serve(self: Arc<Self>, listener: TcpListener) -> Result<()> {
        anyhow::ensure!(
            self.signer.is_none(),
            "block capabilities require an authenticated listener"
        );
        self.listen(listener, None)
    }
    pub fn serve_tls(
        self: Arc<Self>,
        listener: TcpListener,
        identity: ServerIdentity,
    ) -> Result<()> {
        anyhow::ensure!(
            self.signer.is_some() && self.transfer_tls.is_some(),
            "TLS listener requires secure block transport"
        );
        self.serve_rotating(listener, ReloadableServerIdentity::new(identity))
    }
    pub fn serve_rotating(
        self: Arc<Self>,
        listener: TcpListener,
        identity: ReloadableServerIdentity,
    ) -> Result<()> {
        anyhow::ensure!(
            self.signer.is_some() && self.transfer_tls.is_some(),
            "TLS listener requires secure block transport"
        );
        self.listen(listener, Some(identity))
    }
    fn listen(
        self: Arc<Self>,
        listener: TcpListener,
        tls: Option<ReloadableServerIdentity>,
    ) -> Result<()> {
        listener.set_nonblocking(false)?;
        let config = ServerConfig {
            max_frame_len: 8 << 20,
            ..Default::default()
        };
        let slots = Arc::new(());
        for stream in listener.incoming() {
            let stream = stream?;
            if Arc::strong_count(&slots) > 128 {
                continue;
            }
            let tls = tls.clone();
            let permit = slots.clone();
            let nn = Arc::clone(&self);
            let config = config.clone();
            thread::Builder::new()
                .name("namenode-rpc".into())
                .spawn(move || {
                    let _permit = permit;
                    if let Some(identity) = tls {
                        let _ = serve_rotating_tls_connection(stream, &config, &identity, |r| {
                            if r.protocol == hadoop_datanode::report::PROTOCOL
                                && r.user.as_deref() != Some("datanode")
                            {
                                return Err(RpcError::new(
                                    namespace::DENIED,
                                    "DataNode certificate required",
                                ));
                            }
                            if matches!(
                                r.method.as_str(),
                                "getDelegationToken"
                                    | "renewDelegationToken"
                                    | "cancelDelegationToken"
                            ) && let Some(journal) = &nn.delegation
                            {
                                nn.require_active()?;
                                // serve_rotating_tls_connection already verified that
                                // r.user matches the peer certificate and forbids proxies.
                                let principal = r.user.as_deref().ok_or_else(|| {
                                    RpcError::new(namespace::DENIED, "mTLS identity missing")
                                })?;
                                let mut store = journal
                                    .lock()
                                    .map_err(|_| RpcError::new(IO, "token journal unavailable"))?;
                                if let Some(bytes) = store.rpc(&r, principal)? {
                                    return Ok(bytes);
                                }
                            }
                            nn.handle(r)
                        });
                    } else {
                        let _ = hadoop_ipc::serve_connection(stream, &config, |r| nn.handle(r));
                    }
                })?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;

fn authorize(
    signer: &BlockTokenSigner,
    block: &mut LocatedBlockProto,
    user: &str,
    access: BlockAccess,
) -> Result<()> {
    let id = BlockId::new(&block.b.pool_id, block.b.block_id, block.b.generation_stamp);
    block.block_token = signer.issue(&id, user, access, 300)?;
    Ok(())
}
