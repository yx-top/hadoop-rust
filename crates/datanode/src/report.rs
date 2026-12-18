//! Official Hadoop DatanodeProtocol over IPC v9 (SIMPLE), with an explicit node allowlist.
pub use crate::report_ha::ReporterFailover;
use crate::{BlockId, BlockStore, DataNodeError, Result, VerifiedBlock, transfer};
use hadoop_ipc::{Client, ClientConfig, Request, RpcError};
use hadoop_protocol::{self as p, hadoop::hdfs::datanode as d};
use prost::Message;
use std::{
    collections::{HashMap, HashSet},
    fs,
    net::SocketAddr,
    sync::Mutex,
    time::{Duration, Instant},
};
pub const PROTOCOL: &str = "org.apache.hadoop.hdfs.server.protocol.DatanodeProtocol";
fn invalid(s: impl Into<String>) -> DataNodeError {
    DataNodeError::InvalidMeta(s.into())
}
fn rpc(s: impl Into<String>) -> RpcError {
    RpcError::new("java.io.IOException", s)
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InventoryBlock {
    pub id: BlockId,
    pub len: u64,
    pub corrupt: bool,
}
impl BlockStore {
    /// Scan finalized metadata only; staged files are never reported as replicas.
    pub fn inventory(&self) -> Result<Vec<InventoryBlock>> {
        let mut result = Vec::new();
        let mut cache = self
            .verified
            .lock()
            .map_err(|_| invalid("inventory lock poisoned"))?;
        for pool in fs::read_dir(&self.root)? {
            let pool = pool?;
            if !pool.file_type()?.is_dir() || pool.file_name().to_string_lossy().starts_with('.') {
                continue;
            }
            let pool_id = pool.file_name().to_string_lossy().into_owned();
            for entry in fs::read_dir(pool.path())? {
                let e = entry?;
                if !e.file_type()?.is_file() {
                    continue;
                }
                let name = e.file_name();
                let name = name.to_string_lossy();
                let Some(stem) = name
                    .strip_prefix("blk_")
                    .and_then(|n| n.strip_suffix(".meta"))
                else {
                    continue;
                };
                let Some((bid, gs)) = stem.rsplit_once('_') else {
                    continue;
                };
                let (Ok(bid), Ok(gs)) = (bid.parse(), gs.parse()) else {
                    continue;
                };
                let id = BlockId::new(&pool_id, bid, gs);
                let (data, meta) = self.paths(&id)?;
                let data_metadata = match fs::metadata(data) {
                    Ok(m) => m,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(e) => return Err(e.into()),
                };
                let len = data_metadata.len();
                let data_modified = data_metadata.modified().ok();
                let meta_signature = fs::metadata(meta)
                    .ok()
                    .map(|m| (m.len(), m.modified().ok()));
                let cached = cache.get(&id).filter(|old| {
                    old.data_len == len
                        && old.data_modified == data_modified
                        && old.meta_signature == meta_signature
                        && data_modified.is_some()
                        && old.checked.elapsed() < Duration::from_secs(30)
                });
                let corrupt = if let Some(old) = cached {
                    old.corrupt
                } else {
                    let corrupt = self.verify_block(&id).is_err();
                    cache.insert(
                        id.clone(),
                        VerifiedBlock {
                            data_len: len,
                            data_modified,
                            meta_signature,
                            checked: Instant::now(),
                            corrupt,
                        },
                    );
                    corrupt
                };
                result.push(InventoryBlock { id, len, corrupt });
            }
        }
        // If metadata disappears between polls, retain the last known identity
        // as corrupt until the data file is removed. Never silently lose it.
        let mut seen: HashSet<_> = result.iter().map(|b| b.id.clone()).collect();
        for (id, verified) in cache.iter() {
            if seen.contains(id) {
                continue;
            }
            let (data, _) = self.paths(id)?;
            if data.exists() {
                result.push(InventoryBlock {
                    id: id.clone(),
                    len: verified.data_len,
                    corrupt: true,
                });
                seen.insert(id.clone());
            }
        }
        cache.retain(|id, _| seen.contains(id));
        result.sort_by_key(|b| (b.id.pool_id.clone(), b.id.block_id, b.id.generation_stamp));
        Ok(result)
    }
    pub fn space(&self) -> Result<StorageSpace> {
        Ok(StorageSpace {
            capacity: fs2::total_space(&self.root)?,
            remaining: fs2::available_space(&self.root)?,
        })
    }
    pub fn used_bytes(&self) -> Result<u64> {
        fn scan(path: &std::path::Path) -> std::io::Result<u64> {
            let mut total = 0u64;
            for entry in fs::read_dir(path)? {
                let entry = entry?;
                let kind = entry.file_type()?;
                if kind.is_dir() {
                    total = total.saturating_add(scan(&entry.path())?);
                } else if kind.is_file() && entry.file_name().to_string_lossy().starts_with("blk_")
                {
                    total = total.saturating_add(entry.metadata()?.len());
                }
            }
            Ok(total)
        }
        Ok(scan(&self.root)?)
    }
}
#[derive(Debug, Clone, Copy)]
pub struct StorageSpace {
    pub capacity: u64,
    pub remaining: u64,
}
#[derive(Debug, Clone)]
pub struct NodeSnapshot {
    pub registration: d::DatanodeRegistrationProto,
    pub last_heartbeat: Instant,
    pub last_block_report: Option<Instant>,
    pub reports: HashMap<String, Vec<InventoryBlock>>,
    pub storage_reports: Vec<p::StorageReportProto>,
}
struct State {
    nodes: HashMap<String, NodeSnapshot>,
    commands: HashMap<String, Vec<d::DatanodeCommandProto>>,
}
pub struct DatanodeRegistry {
    namespace: p::NamespaceInfoProto,
    allowed: Vec<SocketAddr>,
    state: Mutex<State>,
}
impl DatanodeRegistry {
    pub fn new(namespace: p::NamespaceInfoProto, allowed_addresses: Vec<SocketAddr>) -> Self {
        Self {
            namespace,
            allowed: allowed_addresses,
            state: Mutex::new(State {
                nodes: HashMap::new(),
                commands: HashMap::new(),
            }),
        }
    }
    pub fn snapshots(&self) -> Vec<NodeSnapshot> {
        self.state
            .lock()
            .map(|s| s.nodes.values().cloned().collect())
            .unwrap_or_default()
    }
    pub fn live_nodes(&self, timeout: Duration) -> Vec<NodeSnapshot> {
        self.snapshots()
            .into_iter()
            .filter(|n| n.last_heartbeat.elapsed() <= timeout)
            .collect()
    }
    pub fn namespace(&self) -> &p::NamespaceInfoProto {
        &self.namespace
    }
    fn address(id: &p::DatanodeIdProto) -> std::result::Result<SocketAddr, RpcError> {
        Ok(SocketAddr::new(
            id.ip_addr.parse().map_err(|_| rpc("invalid datanode IP"))?,
            u16::try_from(id.xfer_port).map_err(|_| rpc("invalid transfer port"))?,
        ))
    }
    fn validate(&self, r: &d::DatanodeRegistrationProto) -> std::result::Result<(), RpcError> {
        if !self.allowed.contains(&Self::address(&r.datanode_id)?) {
            return Err(rpc("datanode address is not allowlisted"));
        }
        if r.datanode_id.datanode_uuid.is_empty()
            || r.storage_info.cluster_id != self.namespace.storage_info.cluster_id
            || r.storage_info.namespce_id != self.namespace.storage_info.namespce_id
        {
            return Err(rpc("registration namespace or identity mismatch"));
        }
        Ok(())
    }
    fn known<'a>(
        &self,
        s: &'a mut State,
        r: &d::DatanodeRegistrationProto,
    ) -> std::result::Result<&'a mut NodeSnapshot, RpcError> {
        self.validate(r)?;
        let n = s
            .nodes
            .get_mut(&r.datanode_id.datanode_uuid)
            .ok_or_else(|| rpc("datanode is not registered"))?;
        if Self::address(&n.registration.datanode_id)? != Self::address(&r.datanode_id)? {
            return Err(rpc("registration address changed"));
        }
        Ok(n)
    }
    /// Return None for other protocols, so ClientNamenodeProtocol shares the same listener.
    pub fn handle(&self, r: &Request) -> Option<std::result::Result<Vec<u8>, RpcError>> {
        if r.protocol != PROTOCOL {
            return None;
        }
        Some(self.dispatch(r))
    }
    fn dispatch(&self, r: &Request) -> std::result::Result<Vec<u8>, RpcError> {
        if r.protocol_version != 1 {
            return Err(rpc("unsupported DatanodeProtocol version"));
        }
        let mut s = self
            .state
            .lock()
            .map_err(|_| rpc("registry lock poisoned"))?;
        match r.method.as_str() {
            "versionRequest" => {
                let _ =
                    p::VersionRequestProto::decode(&*r.message).map_err(|e| rpc(e.to_string()))?;
                Ok(p::VersionResponseProto {
                    info: self.namespace.clone(),
                }
                .encode_to_vec())
            }
            "registerDatanode" => {
                let q = d::RegisterDatanodeRequestProto::decode(&*r.message)
                    .map_err(|e| rpc(e.to_string()))?;
                self.validate(&q.registration)?;
                let uuid = q.registration.datanode_id.datanode_uuid.clone();
                if let Some(old) = s.nodes.get(&uuid)
                    && Self::address(&old.registration.datanode_id)?
                        != Self::address(&q.registration.datanode_id)?
                {
                    return Err(rpc("UUID already belongs to another address"));
                }
                s.nodes
                    .entry(uuid)
                    .and_modify(|n| n.registration = q.registration.clone())
                    .or_insert(NodeSnapshot {
                        registration: q.registration.clone(),
                        last_heartbeat: Instant::now(),
                        last_block_report: None,
                        reports: HashMap::new(),
                        storage_reports: vec![],
                    });
                Ok(d::RegisterDatanodeResponseProto {
                    registration: q.registration,
                }
                .encode_to_vec())
            }
            "sendHeartbeat" => {
                let q = d::HeartbeatRequestProto::decode(&*r.message)
                    .map_err(|e| rpc(e.to_string()))?;
                let n = self.known(&mut s, &q.registration)?;
                n.last_heartbeat = Instant::now();
                n.storage_reports = q.reports;
                let cmds = s
                    .commands
                    .remove(&q.registration.datanode_id.datanode_uuid)
                    .unwrap_or_default();
                Ok(d::HeartbeatResponseProto {
                    cmds,
                    ha_status: p::NnhaStatusHeartbeatProto { state: 0, txid: 0 },
                    full_block_report_lease_id: Some(1),
                    ..Default::default()
                }
                .encode_to_vec())
            }
            "blockReport" => {
                let q = d::BlockReportRequestProto::decode(&*r.message)
                    .map_err(|e| rpc(e.to_string()))?;
                if q.block_pool_id != self.namespace.block_pool_id {
                    return Err(rpc("block pool mismatch"));
                }
                if q.context
                    .as_ref()
                    .is_some_and(|c| c.total_rpcs != 1 || c.cur_rpc != 0)
                {
                    return Err(rpc("split block reports unsupported"));
                }
                let mut blocks = Vec::new();
                for report in &q.reports {
                    blocks.extend(decode_blocks(&q.block_pool_id, report)?)
                }
                let n = self.known(&mut s, &q.registration)?;
                if let Some(old) = n.reports.get(&q.block_pool_id) {
                    let bad: HashSet<_> = old.iter().filter(|b| b.corrupt).map(|b| &b.id).collect();
                    for item in &mut blocks {
                        item.corrupt = bad.contains(&item.id);
                    }
                }
                n.reports.insert(q.block_pool_id, blocks);
                n.last_block_report = Some(Instant::now());
                Ok(d::BlockReportResponseProto { cmd: None }.encode_to_vec())
            }
            "reportBadBlocks" => {
                let q = d::ReportBadBlocksRequestProto::decode(&*r.message)
                    .map_err(|e| rpc(e.to_string()))?;
                for b in q.blocks {
                    for node in b.locs {
                        if let Some(n) = s.nodes.get_mut(&node.id.datanode_uuid) {
                            let inventory = n.reports.entry(b.b.pool_id.clone()).or_default();
                            let mut found = false;
                            for item in inventory.iter_mut() {
                                if item.id.block_id == b.b.block_id
                                    && item.id.generation_stamp == b.b.generation_stamp
                                {
                                    item.corrupt = true;
                                    found = true;
                                }
                            }
                            if !found {
                                inventory.push(InventoryBlock {
                                    id: BlockId::new(
                                        &b.b.pool_id,
                                        b.b.block_id,
                                        b.b.generation_stamp,
                                    ),
                                    len: b.b.num_bytes.unwrap_or(0),
                                    corrupt: true,
                                });
                            }
                        }
                    }
                }
                Ok(d::ReportBadBlocksResponseProto {}.encode_to_vec())
            }
            _ => Err(RpcError::no_such_method(&r.method)),
        }
    }
    pub fn enqueue_invalidate(
        &self,
        uuid: &str,
        pool: &str,
        blocks: Vec<p::BlockProto>,
    ) -> std::result::Result<(), RpcError> {
        self.enqueue(uuid, pool, blocks, vec![], 2)
    }
    pub fn enqueue_transfer(
        &self,
        uuid: &str,
        pool: &str,
        blocks: Vec<p::BlockProto>,
        targets: Vec<p::DatanodeInfosProto>,
    ) -> std::result::Result<(), RpcError> {
        if blocks.len() != targets.len() {
            return Err(rpc("target count must match blocks"));
        }
        for group in &targets {
            for n in &group.datanodes {
                if !self.allowed.contains(&Self::address(&n.id)?) {
                    return Err(rpc("transfer target not allowlisted"));
                }
            }
        }
        self.enqueue(uuid, pool, blocks, targets, 1)
    }
    fn enqueue(
        &self,
        uuid: &str,
        pool: &str,
        blocks: Vec<p::BlockProto>,
        targets: Vec<p::DatanodeInfosProto>,
        action: i32,
    ) -> std::result::Result<(), RpcError> {
        if pool != self.namespace.block_pool_id {
            return Err(rpc("block pool mismatch"));
        }
        let mut s = self
            .state
            .lock()
            .map_err(|_| rpc("registry lock poisoned"))?;
        if !s.nodes.contains_key(uuid) {
            return Err(rpc("unknown datanode"));
        }
        s.commands
            .entry(uuid.into())
            .or_default()
            .push(d::DatanodeCommandProto {
                cmd_type: 1,
                blk_cmd: Some(d::BlockCommandProto {
                    action,
                    block_pool_id: pool.into(),
                    blocks,
                    targets,
                    ..Default::default()
                }),
                ..Default::default()
            });
        Ok(())
    }
}
/// Hadoop's legacy finalized-only BlockListAsLongs representation.
pub fn encode_blocks(blocks: &[InventoryBlock]) -> Vec<u64> {
    let healthy: Vec<_> = blocks.iter().filter(|b| !b.corrupt).collect();
    let mut out = vec![healthy.len() as u64, 0];
    for b in healthy {
        out.extend([b.id.block_id, b.len, b.id.generation_stamp]);
    }
    out.extend([u64::MAX; 3]);
    out
}
fn decode_blocks(
    pool: &str,
    r: &d::StorageBlockReportProto,
) -> std::result::Result<Vec<InventoryBlock>, RpcError> {
    if !r.blocks_buffers.is_empty() {
        return Err(rpc(
            "buffer-encoded block reports unsupported; use legacy longs",
        ));
    }
    let b = &r.blocks;
    if b.len() < 5
        || b[1] != 0
        || b[0] > 1_000_000
        || b.len() != 5 + 3 * b[0] as usize
        || b[b.len() - 3..] != [u64::MAX; 3]
    {
        return Err(rpc("invalid finalized-only block report"));
    }
    Ok(b[2..b.len() - 3]
        .chunks(3)
        .map(|b| InventoryBlock {
            id: BlockId::new(pool, b[0], b[2]),
            len: b[1],
            corrupt: false,
        })
        .collect())
}

pub struct NamenodeReporter {
    pub namenode: SocketAddr,
    pub identity: p::DatanodeIdProto,
    pub store: BlockStore,
    pub allowed_transfer_targets: Vec<SocketAddr>,
}
impl NamenodeReporter {
    #[allow(deprecated)] // Required legacy storageUuid field is populated for Hadoop peers.
    pub fn poll(&self) -> Result<usize> {
        self.poll_with_tls(None)
    }
    #[allow(deprecated)]
    pub fn poll_with_tls(&self, tls: Option<&hadoop_ipc::tls::ClientIdentity>) -> Result<usize> {
        self.poll_at(self.namenode, tls)
    }
    #[allow(deprecated)]
    pub(crate) fn poll_at(
        &self,
        address: SocketAddr,
        tls: Option<&hadoop_ipc::tls::ClientIdentity>,
    ) -> Result<usize> {
        let started = std::time::Instant::now();
        let config = ClientConfig {
            read_timeout: Some(std::time::Duration::from_secs(3)),
            write_timeout: Some(std::time::Duration::from_secs(3)),
            ..Default::default()
        };
        let mut c = match tls {
            Some(tls) => Client::connect_tls(address, PROTOCOL, "datanode", config, tls),
            None => Client::connect(address, PROTOCOL, "datanode", config),
        }
        .map_err(|e| invalid(e.to_string()))?;
        let version: p::VersionResponseProto =
            call(&mut c, "versionRequest", &p::VersionRequestProto {})?;
        let registration = d::DatanodeRegistrationProto {
            datanode_id: self.identity.clone(),
            storage_info: version.info.storage_info.clone(),
            keys: p::ExportedBlockKeysProto {
                is_block_token_enabled: false,
                key_update_interval: 0,
                token_life_time: 0,
                current_key: p::BlockKeyProto {
                    key_id: 0,
                    expiry_date: 0,
                    key_bytes: None,
                },
                all_keys: vec![],
            },
            software_version: "3.5.0".into(),
        };
        let reg: d::RegisterDatanodeResponseProto = call(
            &mut c,
            "registerDatanode",
            &d::RegisterDatanodeRequestProto { registration },
        )?;
        let storage = p::DatanodeStorageProto {
            storage_uuid: format!("DS-{}", self.identity.datanode_uuid),
            state: Some(0),
            storage_type: Some(1),
        };
        let space = self.store.space();
        let used = self.store.used_bytes().unwrap_or(0);
        let hb: d::HeartbeatResponseProto = call(
            &mut c,
            "sendHeartbeat",
            &d::HeartbeatRequestProto {
                registration: reg.registration.clone(),
                reports: vec![p::StorageReportProto {
                    storage_uuid: storage.storage_uuid.clone(),
                    storage: Some(storage.clone()),
                    dfs_used: Some(used),
                    block_pool_used: Some(used),
                    capacity: space.as_ref().ok().map(|s| s.capacity),
                    remaining: space.as_ref().ok().map(|s| s.remaining),
                    failed: Some(space.is_err()),
                    ..Default::default()
                }],
                request_full_block_report_lease: Some(true),
                ..Default::default()
            },
        )?;
        let fence =
            super::report_ha::observe(&self.store, address, &version.info, &hb.ha_status, started)?;
        let mut count = 0;
        let mut command_error = None;
        for command in hb.cmds {
            match self.execute_guarded(&command, Some(&fence)) {
                Ok(n) => count += n,
                Err(e) => {
                    if command_error.is_none() {
                        command_error = Some(e);
                    }
                }
            }
        }
        let blocks: Vec<_> = self
            .store
            .inventory()?
            .into_iter()
            .filter(|b| b.id.pool_id == version.info.block_pool_id)
            .collect();
        // The official block report has no corruption bit. First publish bad
        // identities, then report all finalized identities. Our registry keeps
        // the bad mark until a report confirms removal, so neither a transient
        // healthy window nor a silently omitted corrupt replica is created.
        let bad: Vec<_> = blocks
            .iter()
            .filter(|b| b.corrupt)
            .map(|b| p::LocatedBlockProto {
                b: p::ExtendedBlockProto {
                    pool_id: b.id.pool_id.clone(),
                    block_id: b.id.block_id,
                    generation_stamp: b.id.generation_stamp,
                    num_bytes: Some(b.len),
                },
                locs: vec![p::DatanodeInfoProto {
                    id: self.identity.clone(),
                    ..Default::default()
                }],
                corrupt: true,
                ..Default::default()
            })
            .collect();
        if !bad.is_empty() {
            let _: d::ReportBadBlocksResponseProto = call(
                &mut c,
                "reportBadBlocks",
                &d::ReportBadBlocksRequestProto { blocks: bad },
            )?;
        }
        let reported: Vec<_> = blocks
            .into_iter()
            .map(|mut b| {
                b.corrupt = false;
                b
            })
            .collect();
        let response: d::BlockReportResponseProto = call(
            &mut c,
            "blockReport",
            &d::BlockReportRequestProto {
                registration: reg.registration,
                block_pool_id: version.info.block_pool_id,
                reports: vec![d::StorageBlockReportProto {
                    storage,
                    blocks: encode_blocks(&reported),
                    number_of_blocks: None,
                    blocks_buffers: vec![],
                }],
                context: Some(d::BlockReportContextProto {
                    total_rpcs: 1,
                    cur_rpc: 0,
                    id: 1,
                    lease_id: hb.full_block_report_lease_id,
                }),
            },
        )?;
        if let Some(command) = response.cmd {
            match self.execute_guarded(&command, Some(&fence)) {
                Ok(n) => count += n,
                Err(e) => {
                    if command_error.is_none() {
                        command_error = Some(e);
                    }
                }
            }
        }
        match command_error {
            Some(e) => Err(e),
            None => Ok(count),
        }
    }
    pub fn execute(&self, command: &d::DatanodeCommandProto) -> Result<usize> {
        self.execute_guarded(command, None)
    }
    fn execute_guarded(
        &self,
        command: &d::DatanodeCommandProto,
        fence: Option<&super::report_ha::CommandFence>,
    ) -> Result<usize> {
        if command.cmd_type != 1 {
            return Err(invalid("unsupported namenode command"));
        }
        let cmd = command
            .blk_cmd
            .as_ref()
            .ok_or_else(|| invalid("missing BlockCommand"))?;
        let mut count = 0;
        let mut failure = None;
        for (i, b) in cmd.blocks.iter().enumerate() {
            let outcome = (|| -> Result<()> {
                if let Some(fence) = fence {
                    fence.check(&self.store)?;
                }
                let id = BlockId::new(&cmd.block_pool_id, b.block_id, b.gen_stamp);
                match cmd.action {
                    2 => self.store.delete_block_checked(&id, || {
                        fence.map(|f| f.authority(&self.store)).transpose()
                    })?,
                    1 => {
                        let group = cmd
                            .targets
                            .get(i)
                            .ok_or_else(|| invalid("missing replication targets"))?;
                        let targets: Vec<_> = group
                            .datanodes
                            .iter()
                            .map(|n| {
                                DatanodeRegistry::address(&n.id).map_err(|e| invalid(e.to_string()))
                            })
                            .collect::<Result<_>>()?;
                        if targets
                            .iter()
                            .any(|a| !self.allowed_transfer_targets.contains(a))
                        {
                            return Err(invalid("replication target not allowlisted"));
                        }
                        let data = self.store.read_block(&id)?;
                        if let Some(fence) = fence {
                            fence.check(&self.store)?;
                        }
                        transfer::write_block_with_tls(
                            &targets,
                            &id,
                            &data,
                            self.store.transfer_tls.as_ref().map(|tls| &tls.1),
                        )?;
                    }
                    _ => return Err(invalid("unsupported BlockCommand action")),
                }
                Ok(())
            })();
            match outcome {
                Ok(()) => count += 1,
                Err(e) => {
                    if failure.is_none() {
                        failure = Some(e);
                    }
                }
            }
        }
        match failure {
            Some(e) => Err(e),
            None => Ok(count),
        }
    }
}
fn call<Q: Message, R: Message + Default>(c: &mut Client, name: &str, q: &Q) -> Result<R> {
    let bytes = c
        .call(name, &q.encode_to_vec())
        .map_err(|e| invalid(e.to_string()))?;
    R::decode(&*bytes).map_err(|e| invalid(e.to_string()))
}

#[cfg(test)]
mod cache_tests {
    use super::*;
    #[test]
    fn repeated_inventory_reuses_crc_and_retains_missing_metadata_as_corrupt() {
        let root = std::env::temp_dir().join(format!("dn-cache-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let s = BlockStore::open(&root, 512).unwrap();
        let id = BlockId::new("BP-cache", 31, 9);
        s.write_block(&id, b"content", true).unwrap();
        assert!(!s.inventory().unwrap()[0].corrupt);
        let checked = s.verified.lock().unwrap()[&id].checked;
        s.inventory().unwrap();
        assert_eq!(s.verified.lock().unwrap()[&id].checked, checked);
        let (_, meta) = s.paths(&id).unwrap();
        fs::remove_file(meta).unwrap();
        assert!(s.inventory().unwrap()[0].corrupt);
        s.delete_block(&id).unwrap();
        assert!(s.inventory().unwrap().is_empty());
        let _ = fs::remove_dir_all(root);
    }
}
