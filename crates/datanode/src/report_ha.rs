//! Durable epoch high-water mark and bounded command freshness.
use crate::{BlockStore, DataNodeError, Result};
use hadoop_protocol::{NamespaceInfoProto, NnhaStatusHeartbeatProto};
use std::{
    fs::{self, OpenOptions},
    io::Write,
    net::SocketAddr,
    time::{Duration, Instant},
};
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FenceState {
    epoch: u64,
    address: SocketAddr,
    namespace: String,
}
pub(crate) struct CommandFence {
    state: FenceState,
    deadline: Instant,
}
fn invalid(s: &str) -> DataNodeError {
    DataNodeError::InvalidMeta(s.into())
}
impl CommandFence {
    pub(crate) fn check(&self, store: &BlockStore) -> Result<()> {
        drop(self.authority(store)?);
        Ok(())
    }
    pub(crate) fn authority<'a>(
        &self,
        store: &'a BlockStore,
    ) -> Result<std::sync::MutexGuard<'a, Option<FenceState>>> {
        if Instant::now() >= self.deadline {
            return Err(invalid("NameNode command expired"));
        }
        let state = store
            .report_fence
            .lock()
            .map_err(|_| invalid("report fence poisoned"))?;
        if state.as_ref() != Some(&self.state) {
            return Err(invalid("NameNode command fenced by newer active"));
        }
        Ok(state)
    }
}

pub(crate) fn observe(
    store: &BlockStore,
    address: SocketAddr,
    ns: &NamespaceInfoProto,
    status: &NnhaStatusHeartbeatProto,
    started: Instant,
) -> Result<CommandFence> {
    if status.state != 0 {
        return Err(invalid("NameNode is not ACTIVE"));
    }
    let deadline = started + Duration::from_secs(10);
    if Instant::now() >= deadline {
        return Err(invalid("NameNode heartbeat expired"));
    }
    let namespace = format!(
        "{}:{}:{}",
        ns.storage_info.cluster_id, ns.storage_info.namespce_id, ns.block_pool_id
    );
    let next = FenceState {
        epoch: status.txid,
        address,
        namespace,
    };
    let mut state = store
        .report_fence
        .lock()
        .map_err(|_| invalid("report fence poisoned"))?;
    let path = store.root.join(".namenode-epoch");
    if state.is_none() && path.exists() {
        if fs::metadata(&path)?.len() > 1024 {
            return Err(invalid("oversized persistent NameNode epoch"));
        }
        let text = fs::read_to_string(&path)?;
        let fields: Vec<_> = text.lines().collect();
        if fields.len() != 3 {
            return Err(invalid("invalid persistent NameNode epoch"));
        }
        *state = Some(FenceState {
            epoch: fields[0]
                .parse()
                .map_err(|_| invalid("invalid NameNode epoch"))?,
            address: fields[1]
                .parse()
                .map_err(|_| invalid("invalid NameNode address"))?,
            namespace: fields[2].into(),
        });
    }
    if let Some(current) = state.as_ref()
        && (current.namespace != next.namespace
            || next.epoch < current.epoch
            || (next.epoch == current.epoch && next.address != current.address))
    {
        return Err(invalid("stale/conflicting NameNode epoch or namespace"));
    }
    if state.as_ref() != Some(&next) {
        let temporary = store.root.join(".namenode-epoch.tmp");
        let mut f = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&temporary)?;
        writeln!(f, "{}\n{}\n{}", next.epoch, next.address, next.namespace)?;
        f.sync_all()?;
        drop(f);
        fs::rename(temporary, path)?;
        crate::durable::sync_dir(&store.root)?;
        *state = Some(next.clone());
    }
    Ok(CommandFence {
        state: next,
        deadline,
    })
}

/// Stateful ordered NameNode selection. The epoch persists in the store, so
/// reconnecting or restarting never authorizes a previously fenced leader.
pub struct ReporterFailover {
    addresses: Vec<SocketAddr>,
    preferred: usize,
}
impl ReporterFailover {
    pub fn new(addresses: Vec<SocketAddr>) -> Result<Self> {
        if addresses.is_empty() || addresses.len() > 32 {
            return Err(invalid("NameNode set must contain 1..32 endpoints"));
        }
        Ok(Self {
            addresses,
            preferred: 0,
        })
    }
    pub fn poll(
        &mut self,
        reporter: &crate::report::NamenodeReporter,
        tls: Option<&hadoop_ipc::tls::ClientIdentity>,
    ) -> Result<usize> {
        let mut error = None;
        for step in 0..self.addresses.len() {
            let index = (self.preferred + step) % self.addresses.len();
            match reporter.poll_at(self.addresses[index], tls) {
                Ok(n) => {
                    self.preferred = index;
                    return Ok(n);
                }
                Err(e) => error = Some(e),
            }
        }
        Err(error.expect("nonempty addresses"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn namespace() -> NamespaceInfoProto {
        NamespaceInfoProto {
            block_pool_id: "BP-fence".into(),
            storage_info: hadoop_protocol::StorageInfoProto {
                cluster_id: "CID-fence".into(),
                namespce_id: 7,
                ..Default::default()
            },
            ..Default::default()
        }
    }
    fn status(epoch: u64) -> NnhaStatusHeartbeatProto {
        NnhaStatusHeartbeatProto {
            state: 0,
            txid: epoch,
        }
    }
    #[test]
    fn durable_epoch_rejects_stale_conflicting_standby_expired_and_cross_namespace_commands() {
        let root = std::env::temp_dir().join(format!("dn-authority-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let store = BlockStore::open(&root, 512).unwrap();
        let a = "127.0.0.1:10001".parse().unwrap();
        let b = "127.0.0.1:10002".parse().unwrap();
        let first = observe(&store, a, &namespace(), &status(1), Instant::now()).unwrap();
        first.check(&store).unwrap();
        assert!(observe(&store, b, &namespace(), &status(1), Instant::now()).is_err());
        let next = observe(&store, b, &namespace(), &status(2), Instant::now()).unwrap();
        next.check(&store).unwrap();
        assert!(first.check(&store).is_err());
        assert!(observe(&store, a, &namespace(), &status(1), Instant::now()).is_err());
        assert!(
            observe(
                &store,
                b,
                &namespace(),
                &NnhaStatusHeartbeatProto { state: 1, txid: 3 },
                Instant::now()
            )
            .is_err()
        );
        assert!(
            observe(
                &store,
                b,
                &namespace(),
                &status(2),
                Instant::now() - Duration::from_secs(11)
            )
            .is_err()
        );
        let mut wrong = namespace();
        wrong.block_pool_id = "BP-other".into();
        assert!(observe(&store, b, &wrong, &status(3), Instant::now()).is_err());
        drop(store);
        let restarted = BlockStore::open(&root, 512).unwrap();
        assert!(observe(&restarted, a, &namespace(), &status(1), Instant::now()).is_err());
        observe(&restarted, b, &namespace(), &status(2), Instant::now()).unwrap();
    }
    #[test]
    fn invalidation_rechecks_expiry_after_waiting_for_same_block_writer() {
        let root = std::env::temp_dir().join(format!("dn-delayed-command-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let store = BlockStore::open(&root, 512).unwrap();
        let id = crate::BlockId::new("BP-fence", 1, 2);
        store
            .write_block(&id, b"must survive expired invalidation", true)
            .unwrap();
        let mut fence = observe(
            &store,
            "127.0.0.1:10001".parse().unwrap(),
            &namespace(),
            &status(1),
            Instant::now(),
        )
        .unwrap();
        let lock = store.block_lock(&id).unwrap();
        let guard = lock.lock().unwrap();
        fence.deadline = Instant::now() + Duration::from_millis(25);
        let receiver = store.clone();
        let block = id.clone();
        let (started, began) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            started.send(()).unwrap();
            receiver.delete_block_checked(&block, || fence.authority(&receiver))
        });
        began.recv_timeout(Duration::from_secs(1)).unwrap();
        std::thread::sleep(Duration::from_millis(50));
        drop(guard);
        assert!(worker.join().unwrap().is_err());
        assert_eq!(
            store.read_block(&id).unwrap(),
            b"must survive expired invalidation"
        );
    }
}
