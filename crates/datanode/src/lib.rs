//! Hadoop HDFS DataNode storage and DataTransferProtocol v28, without a JVM.
mod durable;
pub mod erasure;
pub mod report;
mod report_ha;
mod staging;
pub mod token;
pub mod transfer;
pub mod wire;
pub(crate) use staging::StagedBlock;
use std::{
    collections::HashMap,
    fs::{self, File, OpenOptions},
    io::{self, BufReader, BufWriter, Read, Write},
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, Weak},
    time::{Instant, SystemTime},
};
use thiserror::Error;
pub use transfer::{serve, serve_listener};
pub const DATA_TRANSFER_VERSION: u16 = 28;
pub const META_VERSION: u16 = 1;
pub const DEFAULT_BYTES_PER_CHECKSUM: usize = 512;
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct BlockId {
    pub pool_id: String,
    pub block_id: u64,
    pub generation_stamp: u64,
}
impl BlockId {
    pub fn new(pool_id: impl Into<String>, block_id: u64, generation_stamp: u64) -> Self {
        Self {
            pool_id: pool_id.into(),
            block_id,
            generation_stamp,
        }
    }
}
#[derive(Debug, Error)]
pub enum DataNodeError {
    #[error("io: {0}")]
    Io(#[from] io::Error),
    #[error("checksum mismatch at chunk {0}")]
    Checksum(usize),
    #[error("invalid metadata/protocol: {0}")]
    InvalidMeta(String),
    #[error("block not found")]
    NotFound,
}
pub type Result<T> = std::result::Result<T, DataNodeError>;
#[derive(Debug, Clone)]
pub struct DataNodeConfig {
    pub data_dir: PathBuf,
    pub bind_addr: SocketAddr,
    pub bytes_per_checksum: usize,
    pub node_uuid: String,
}
impl DataNodeConfig {
    pub fn new(data_dir: impl Into<PathBuf>, bind_addr: SocketAddr) -> Self {
        Self {
            data_dir: data_dir.into(),
            bind_addr,
            bytes_per_checksum: DEFAULT_BYTES_PER_CHECKSUM,
            node_uuid: format!("dn-{}", std::process::id()),
        }
    }
}
type BlockLocks = HashMap<(String, u64), Weak<Mutex<()>>>;
#[derive(Debug, Clone)]
pub struct BlockStore {
    pub(crate) root: PathBuf,
    bytes_per_checksum: usize,
    block_locks: Arc<Mutex<BlockLocks>>,
    report_fence: Arc<Mutex<Option<report_ha::FenceState>>>,
    pub(crate) verified: Arc<Mutex<HashMap<BlockId, VerifiedBlock>>>,
    _state: Option<Arc<durable::StoreState>>,
    allowed_peers: Option<Arc<Vec<SocketAddr>>>,
    block_tokens: Option<Arc<token::BlockTokenSigner>>,
    transfer_tls: Option<
        Arc<(
            hadoop_ipc::tls::ServerIdentity,
            hadoop_ipc::tls::ClientIdentity,
        )>,
    >,
}
#[derive(Debug, Clone)]
pub(crate) struct VerifiedBlock {
    pub data_len: u64,
    pub data_modified: Option<SystemTime>,
    pub meta_signature: Option<(u64, Option<SystemTime>)>,
    pub checked: Instant,
    pub corrupt: bool,
}
impl BlockStore {
    pub fn root_path(&self) -> &Path {
        &self.root
    }
}
impl BlockStore {
    pub fn open(root: impl AsRef<Path>, bytes_per_checksum: usize) -> Result<Self> {
        if bytes_per_checksum == 0 || bytes_per_checksum > 1024 * 1024 {
            return Err(DataNodeError::InvalidMeta(
                "invalid bytes per checksum".into(),
            ));
        }
        let root = root.as_ref().to_path_buf();
        fs::create_dir_all(&root)?;
        durable::open(root, bytes_per_checksum)
    }
    pub(crate) fn private(root: PathBuf, bytes_per_checksum: usize) -> Result<Self> {
        fs::create_dir_all(&root)?;
        Ok(Self {
            root,
            bytes_per_checksum,
            block_locks: Default::default(),
            report_fence: Default::default(),
            verified: Arc::new(Mutex::new(HashMap::new())),
            _state: None,
            allowed_peers: None,
            transfer_tls: None,
            block_tokens: None,
        })
    }
    /// Restrict pipeline connections to these exact numeric peer endpoints.
    pub fn with_allowed_peers(mut self, peers: Vec<SocketAddr>) -> Self {
        self.allowed_peers = Some(Arc::new(peers));
        self
    }
    /// Require mutual TLS on all incoming and outgoing block transfers.
    pub fn with_transfer_tls(
        mut self,
        server: hadoop_ipc::tls::ServerIdentity,
        client: hadoop_ipc::tls::ClientIdentity,
    ) -> Self {
        self.transfer_tls = Some(Arc::new((server, client)));
        self
    }
    pub fn with_block_token_signer(mut self, signer: token::BlockTokenSigner) -> Self {
        self.block_tokens = Some(Arc::new(signer));
        self
    }
    pub(crate) fn authorize_block(
        &self,
        principal: Option<&str>,
        token: Option<&hadoop_protocol::TokenProto>,
        id: &BlockId,
        access: token::BlockAccess,
    ) -> Result<()> {
        if self.transfer_tls.is_none() && self.block_tokens.is_none() {
            return Ok(());
        }
        let principal = principal.ok_or_else(|| {
            DataNodeError::InvalidMeta("authenticated block principal required".into())
        })?;
        if matches!(principal, "namenode" | "datanode") {
            return Ok(());
        }
        match (&self.block_tokens, token) {
            (Some(signer), Some(token)) => signer.verify(token, id, principal, access),
            _ => Err(DataNodeError::InvalidMeta(
                "block capability required".into(),
            )),
        }
    }
    pub(crate) fn allows_peer(&self, peer: SocketAddr) -> bool {
        peer.port() != 0
            && self
                .allowed_peers
                .as_ref()
                .map_or_else(|| peer.ip().is_loopback(), |peers| peers.contains(&peer))
    }
    // The data filename excludes generation, so all generations of one physical
    // block must serialize against writes and invalidations of that block.
    pub(crate) fn block_lock(&self, id: &BlockId) -> Result<Arc<Mutex<()>>> {
        self.paths(id)?;
        let mut locks = self
            .block_locks
            .lock()
            .map_err(|_| DataNodeError::InvalidMeta("block lock registry poisoned".into()))?;
        locks.retain(|_, lock| lock.strong_count() > 0);
        let key = (id.pool_id.clone(), id.block_id);
        if let Some(lock) = locks.get(&key).and_then(Weak::upgrade) {
            return Ok(lock);
        }
        let lock = Arc::new(Mutex::new(()));
        locks.insert(key, Arc::downgrade(&lock));
        Ok(lock)
    }
    pub fn paths(&self, id: &BlockId) -> Result<(PathBuf, PathBuf)> {
        if id.pool_id.is_empty()
            || !id
                .pool_id
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"-_.".contains(&c))
            || id.pool_id == "."
            || id.pool_id == ".."
            || id.pool_id == ".rbw"
            || id.pool_id == ".datanode.lock"
        {
            return Err(DataNodeError::InvalidMeta("unsafe block pool id".into()));
        }
        let d = self.root.join(&id.pool_id);
        Ok((
            d.join(format!("blk_{}", id.block_id)),
            d.join(format!("blk_{}_{}.meta", id.block_id, id.generation_stamp)),
        ))
    }
    pub fn write_block(&self, id: &BlockId, data: &[u8], sync: bool) -> Result<()> {
        self.write_block_with_checksum(id, data, 2, self.bytes_per_checksum, sync)
    }
    pub fn write_block_with_checksum(
        &self,
        id: &BlockId,
        data: &[u8],
        kind: i32,
        bpc: usize,
        sync: bool,
    ) -> Result<()> {
        if data.len() > 128 * 1024 * 1024 {
            return Err(DataNodeError::InvalidMeta(
                "block exceeds 128 MiB limit".into(),
            ));
        }
        let block_lock = self.block_lock(id)?;
        let _guard = block_lock
            .lock()
            .map_err(|_| DataNodeError::InvalidMeta("write lock poisoned".into()))?;
        let (dp, _) = self.paths(id)?;
        if dp.exists() {
            if self.read_block(id)? == data {
                return Ok(());
            }
            return Err(DataNodeError::InvalidMeta(
                "block already exists with different data".into(),
            ));
        }
        let staging = self.staging(id)?;
        staging.persist(id, data, kind, bpc, sync)?;
        self.publish_staging(id, &staging, sync)
    }
    pub(crate) fn publish_staging(&self, id: &BlockId, staging: &Self, sync: bool) -> Result<()> {
        durable::publish(self, id, staging, sync)
    }
    pub(crate) fn staging(&self, id: &BlockId) -> Result<Self> {
        self.paths(id)?;
        Self::private(
            self.root.join(".rbw").join(format!(
                "{}-{}-{}",
                id.pool_id, id.block_id, id.generation_stamp
            )),
            self.bytes_per_checksum,
        )
    }
    pub(crate) fn persist(
        &self,
        id: &BlockId,
        data: &[u8],
        kind: i32,
        bpc: usize,
        sync: bool,
    ) -> Result<()> {
        if !(0..=2).contains(&kind) || bpc == 0 || bpc > 1024 * 1024 {
            return Err(DataNodeError::InvalidMeta("unsupported checksum".into()));
        }
        let (dp, mp) = self.paths(id)?;
        fs::create_dir_all(
            dp.parent()
                .ok_or_else(|| DataNodeError::InvalidMeta("missing block directory".into()))?,
        )?;
        let mut df = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(dp)?;
        df.write_all(data)?;
        let mf = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(mp)?;
        let mut mf = BufWriter::with_capacity(64 * 1024, mf);
        mf.write_all(&META_VERSION.to_be_bytes())?;
        mf.write_all(&[kind as u8])?;
        mf.write_all(&(bpc as u32).to_be_bytes())?;
        if kind != 0 {
            for c in data.chunks(bpc) {
                let crc = if kind == 1 {
                    crc32fast::hash(c)
                } else {
                    crc32c::crc32c(c)
                };
                mf.write_all(&crc.to_be_bytes())?
            }
        }
        mf.flush()?;
        if sync {
            df.sync_all()?;
            mf.get_ref().sync_all()?
        }
        Ok(())
    }
    pub fn checksum_info(&self, id: &BlockId) -> Result<(i32, usize)> {
        let (_, mp) = self.paths(id)?;
        let mut f = File::open(mp)?;
        Self::meta_header(&mut f)
    }
    fn meta_header(f: &mut impl Read) -> Result<(i32, usize)> {
        let mut h = [0; 7];
        f.read_exact(&mut h)?;
        if u16::from_be_bytes([h[0], h[1]]) != META_VERSION {
            return Err(DataNodeError::InvalidMeta(
                "unsupported metadata version".into(),
            ));
        }
        let bpc = u32::from_be_bytes(h[3..7].try_into().unwrap()) as usize;
        if h[2] > 2 || bpc == 0 || bpc > 1024 * 1024 {
            return Err(DataNodeError::InvalidMeta("invalid checksum header".into()));
        }
        Ok((h[2] as i32, bpc))
    }
    pub fn read_block(&self, id: &BlockId) -> Result<Vec<u8>> {
        let result = self.read_block_data(id);
        if result.is_err()
            && let Ok(mut cache) = self.verified.lock()
            && let Some(known) = cache.get_mut(id)
        {
            known.corrupt = true;
        }
        result
    }
    pub(crate) fn read_block_data(&self, id: &BlockId) -> Result<Vec<u8>> {
        let (dp, mp) = self.paths(id)?;
        if !dp.exists() {
            return Err(DataNodeError::NotFound);
        }
        if fs::metadata(&dp)?.len() > 128 * 1024 * 1024 {
            return Err(DataNodeError::InvalidMeta(
                "block exceeds 128 MiB limit".into(),
            ));
        }
        let data = fs::read(dp)?;
        let mut f = BufReader::new(File::open(mp)?);
        let (kind, bpc) = Self::meta_header(&mut f)?;
        if kind != 0 {
            for (i, c) in data.chunks(bpc).enumerate() {
                let mut b = [0; 4];
                f.read_exact(&mut b)?;
                let crc = if kind == 1 {
                    crc32fast::hash(c)
                } else {
                    crc32c::crc32c(c)
                };
                if u32::from_be_bytes(b) != crc {
                    return Err(DataNodeError::Checksum(i));
                }
            }
        }
        let mut trailing = [0];
        if f.read(&mut trailing)? != 0 {
            return Err(DataNodeError::InvalidMeta("trailing checksum data".into()));
        }
        Ok(data)
    }
    pub(crate) fn verify_block(&self, id: &BlockId) -> Result<()> {
        let (data, meta) = self.paths(id)?;
        let data = File::open(data)?;
        let mut remaining = data.metadata()?.len();
        let mut data = BufReader::with_capacity(64 * 1024, data);
        if remaining > 128 * 1024 * 1024 {
            return Err(DataNodeError::InvalidMeta(
                "block exceeds 128 MiB limit".into(),
            ));
        }
        let mut meta = BufReader::new(File::open(meta)?);
        let (kind, bpc) = Self::meta_header(&mut meta)?;
        let mut chunk = vec![0; bpc];
        let mut index = 0;
        while remaining > 0 {
            let n = remaining.min(bpc as u64) as usize;
            data.read_exact(&mut chunk[..n])?;
            if kind != 0 {
                let mut crc = [0; 4];
                meta.read_exact(&mut crc)?;
                let actual = if kind == 1 {
                    crc32fast::hash(&chunk[..n])
                } else {
                    crc32c::crc32c(&chunk[..n])
                };
                if actual != u32::from_be_bytes(crc) {
                    return Err(DataNodeError::Checksum(index));
                }
            }
            remaining -= n as u64;
            index += 1;
        }
        let mut trailing = [0];
        if meta.read(&mut trailing)? != 0 {
            return Err(DataNodeError::InvalidMeta("trailing checksum data".into()));
        }
        Ok(())
    }
    pub fn delete_block(&self, id: &BlockId) -> Result<()> {
        self.delete_block_checked(id, || Ok(()))
    }
    pub(crate) fn delete_block_checked<T>(
        &self,
        id: &BlockId,
        check: impl FnOnce() -> Result<T>,
    ) -> Result<()> {
        let block_lock = self.block_lock(id)?;
        let _guard = block_lock
            .lock()
            .map_err(|_| DataNodeError::InvalidMeta("write lock poisoned".into()))?;
        // Retain any authority guard through the destructive operation. A newer
        // observed epoch cannot race between authorization and unlink/fsync.
        let _authority = check()?;
        let (d, m) = self.paths(id)?;
        if !m.exists() {
            let known = self
                .verified
                .lock()
                .map_err(|_| DataNodeError::InvalidMeta("inventory lock poisoned".into()))?
                .contains_key(id);
            if !known {
                return Ok(());
            }
            // A missing checksum file can still be invalidated using its
            // previously verified identity, but never over a newer generation.
            let prefix = format!("blk_{}_", id.block_id);
            if let Some(parent) = d.parent() {
                for entry in fs::read_dir(parent)? {
                    let entry = entry?;
                    let name = entry.file_name();
                    let name = name.to_string_lossy();
                    if name.starts_with(&prefix) && name.ends_with(".meta") {
                        return Ok(());
                    }
                }
            }
        }
        for p in [&d, &m] {
            match fs::remove_file(p) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
        if let Some(parent) = d.parent().filter(|p| p.exists()) {
            durable::sync_dir(parent)?;
        }
        self.verified
            .lock()
            .map_err(|_| DataNodeError::InvalidMeta("inventory lock poisoned".into()))?
            .remove(id);
        Ok(())
    }
}
