//! Durable terminal-write intent and idempotent publication.
use crate::*;
use fs2::FileExt;
use std::sync::{OnceLock, Weak};

#[derive(Debug)]
pub(crate) struct StoreState {
    _lock: File,
    blocks: Arc<Mutex<BlockLocks>>,
    fence: Arc<Mutex<Option<report_ha::FenceState>>>,
    verified: Arc<Mutex<HashMap<BlockId, VerifiedBlock>>>,
}
static OPEN: OnceLock<Mutex<HashMap<PathBuf, Weak<StoreState>>>> = OnceLock::new();

pub(crate) fn open(root: PathBuf, bpc: usize) -> Result<BlockStore> {
    let root = fs::canonicalize(root)?;
    let mut registry = OPEN
        .get_or_init(Default::default)
        .lock()
        .map_err(|_| DataNodeError::InvalidMeta("directory lock registry poisoned".into()))?;
    if let Some(state) = registry.get(&root).and_then(Weak::upgrade) {
        return Ok(store(root, bpc, state));
    }
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(root.join(".datanode.lock"))?;
    lock.try_lock_exclusive()?;
    let state = Arc::new(StoreState {
        _lock: lock,
        blocks: Default::default(),
        fence: Default::default(),
        verified: Default::default(),
    });
    let result = store(root.clone(), bpc, state.clone());
    recover(&result, &root.join(".rbw"), 0)?;
    registry.insert(root, Arc::downgrade(&state));
    Ok(result)
}
fn store(root: PathBuf, bytes_per_checksum: usize, state: Arc<StoreState>) -> BlockStore {
    BlockStore {
        root,
        bytes_per_checksum,
        block_locks: state.blocks.clone(),
        report_fence: state.fence.clone(),
        verified: state.verified.clone(),
        _state: Some(state),
        allowed_peers: None,
        transfer_tls: None,
        block_tokens: None,
    }
}
pub(crate) fn sync_dir(path: &Path) -> Result<()> {
    #[cfg(unix)]
    File::open(path)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}
fn equal(a: &Path, b: &Path) -> Result<bool> {
    let mut a = File::open(a)?;
    let mut b = File::open(b)?;
    if a.metadata()?.len() != b.metadata()?.len() {
        return Ok(false);
    }
    let mut x = [0; 65536];
    let mut y = [0; 65536];
    loop {
        let n = a.read(&mut x)?;
        b.read_exact(&mut y[..n])?;
        if x[..n] != y[..n] {
            return Ok(false);
        }
        if n == 0 {
            return Ok(true);
        }
    }
}
pub(crate) fn publish(
    store: &BlockStore,
    id: &BlockId,
    staging: &BlockStore,
    _sync: bool,
) -> Result<()> {
    let (sd, sm) = staging.paths(id)?;
    let (dd, dm) = store.paths(id)?;
    if let Some(parent) = dd.parent().filter(|p| p.exists()) {
        let prefix = format!("blk_{}_", id.block_id);
        for entry in fs::read_dir(parent)? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if name.starts_with(&prefix) && name.ends_with(".meta") && entry.path() != dm {
                return Err(DataNodeError::InvalidMeta(
                    "block generation already exists".into(),
                ));
            }
        }
    }
    for (source, dest) in [(&sd, &dd), (&sm, &dm)] {
        if dest.exists() && !equal(source, dest)? {
            return Err(DataNodeError::InvalidMeta(
                "block already exists with different contents".into(),
            ));
        }
    }
    staging.verify_block(id)?;
    OpenOptions::new()
        .read(true)
        .write(true)
        .open(&sd)?
        .sync_all()?;
    OpenOptions::new()
        .read(true)
        .write(true)
        .open(&sm)?
        .sync_all()?;
    sync_dir(sd.parent().unwrap())?;
    let marker = staging.root.join("COMMIT");
    if !marker.exists() {
        let mut f = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&marker)?;
        write!(
            f,
            "{}\n{}\n{}\n",
            id.pool_id, id.block_id, id.generation_stamp
        )?;
        f.sync_all()?;
    }
    // Persist every newly created ancestor before any canonical link.
    let mut parent = Some(staging.root.as_path());
    while let Some(p) = parent {
        sync_dir(p)?;
        if p == store.root {
            break;
        }
        parent = p.parent();
    }
    fs::create_dir_all(dd.parent().unwrap())?;
    sync_dir(&store.root)?;
    for (source, dest) in [(&sm, &dm), (&sd, &dd)] {
        match fs::hard_link(source, dest) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists && equal(source, dest)? => {}
            Err(e) => return Err(e.into()),
        }
    }
    store.verify_block(id)?;
    sync_dir(dd.parent().unwrap())?;
    // Removing intent first prevents a later invalidation resurrecting the block.
    fs::remove_file(marker)?;
    sync_dir(&staging.root)?;
    fs::remove_file(sd)?;
    fs::remove_file(sm)?;
    sync_dir(staging.paths(id)?.0.parent().unwrap())?;
    store
        .verified
        .lock()
        .map_err(|_| DataNodeError::InvalidMeta("inventory lock poisoned".into()))?
        .remove(id);
    Ok(())
}
fn recover(store: &BlockStore, root: &Path, depth: usize) -> Result<()> {
    if !root.exists() {
        return Ok(());
    }
    let marker = root.join("COMMIT");
    if marker.exists() {
        if fs::metadata(&marker)?.len() > 512 {
            return Err(DataNodeError::InvalidMeta(
                "oversized staging commit".into(),
            ));
        }
        let text = fs::read_to_string(&marker)?;
        let fields: Vec<_> = text.lines().collect();
        if fields.len() != 3 {
            return Err(DataNodeError::InvalidMeta("invalid staging commit".into()));
        }
        let parse = |s: &str| {
            s.parse::<u64>()
                .map_err(|_| DataNodeError::InvalidMeta("invalid staging identity".into()))
        };
        let id = BlockId::new(fields[0], parse(fields[1])?, parse(fields[2])?);
        let staging = BlockStore::private(root.to_path_buf(), store.bytes_per_checksum)?;
        publish(store, &id, &staging, true)?;
        return Ok(());
    }
    if depth < 3 {
        for entry in fs::read_dir(root)? {
            let entry = entry?;
            if entry.file_type()?.is_dir() {
                recover(store, &entry.path(), depth + 1)?;
            }
        }
    }
    // Incomplete sessions have no terminal intent and remain unserved.
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn root(name: &str) -> PathBuf {
        let p = std::env::temp_dir().join(format!("dn-durable-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&p);
        p
    }
    #[test]
    fn recovery_completes_each_publication_window_and_replay() {
        for window in 0..3 {
            let root = root(&format!("window-{window}"));
            let store = BlockStore::open(&root, 512).unwrap();
            let id = BlockId::new("BP-crash", 1, 2);
            let stage = store.staging(&id).unwrap();
            stage.persist(&id, b"terminal data", 2, 512, true).unwrap();
            fs::write(stage.root.join("COMMIT"), "BP-crash\n1\n2\n").unwrap();
            let (sd, sm) = stage.paths(&id).unwrap();
            let (dd, dm) = store.paths(&id).unwrap();
            fs::create_dir_all(dd.parent().unwrap()).unwrap();
            if window >= 1 {
                fs::hard_link(sm, dm).unwrap();
            }
            if window >= 2 {
                fs::hard_link(sd, dd).unwrap();
            }
            drop(store);
            let reopened = BlockStore::open(&root, 512).unwrap();
            assert_eq!(reopened.read_block(&id).unwrap(), b"terminal data");
            assert!(!stage.root.join("COMMIT").exists());
            reopened.write_block(&id, b"terminal data", true).unwrap();
            reopened.delete_block(&id).unwrap();
            drop(reopened);
            assert!(
                BlockStore::open(&root, 512)
                    .unwrap()
                    .read_block(&id)
                    .is_err()
            );
        }
    }
    #[test]
    fn incomplete_is_unserved_and_corrupt_commit_fails_closed() {
        let root = root("orphan");
        let store = BlockStore::open(&root, 512).unwrap();
        let id = BlockId::new("BP-orphan", 1, 2);
        let stage = store.staging(&id).unwrap();
        stage.persist(&id, b"partial data", 2, 512, true).unwrap();
        drop(store);
        let store = BlockStore::open(&root, 512).unwrap();
        assert!(store.read_block(&id).is_err());
        fs::write(stage.root.join("COMMIT"), "BP-orphan\n1\n2\n").unwrap();
        fs::write(stage.paths(&id).unwrap().0, b"damaged data").unwrap();
        drop(store);
        assert!(BlockStore::open(root, 512).is_err());
    }
    #[test]
    fn root_lock_and_same_process_handles_share_exclusion() {
        let root = root("lock");
        let a = BlockStore::open(&root, 512).unwrap();
        let b = BlockStore::open(&root, 512).unwrap();
        assert!(Arc::ptr_eq(&a.block_locks, &b.block_locks));
        let contender = OpenOptions::new()
            .read(true)
            .write(true)
            .open(root.join(".datanode.lock"))
            .unwrap();
        assert!(contender.try_lock_exclusive().is_err());
        drop(a);
        assert!(contender.try_lock_exclusive().is_err());
        drop(b);
        contender.try_lock_exclusive().unwrap();
    }
    #[test]
    fn peer_policy_defaults_local_and_explicit_policy_is_exact() {
        let store = BlockStore::open(root("peers"), 512).unwrap();
        assert!(store.allows_peer("127.0.0.1:9866".parse().unwrap()));
        assert!(!store.allows_peer("169.254.169.254:80".parse().unwrap()));
        assert!(!store.allows_peer("0.0.0.0:80".parse().unwrap()));
        let peer = "10.0.0.2:9866".parse().unwrap();
        let store = store.with_allowed_peers(vec![peer]);
        assert!(store.allows_peer(peer));
        assert!(!store.allows_peer("10.0.0.2:80".parse().unwrap()));
        assert!(!store.allows_peer("127.0.0.1:9866".parse().unwrap()));
    }
}
