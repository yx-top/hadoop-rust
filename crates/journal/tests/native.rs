use hadoop_journal::{Journal, JournalServer, NativeQuorum};
use std::{net::SocketAddr, path::PathBuf, time::Duration};
const KEY: &str = "native-test-shared-key-0123456789abcdef";
// These tests use actual clocks and immediate durable commits. Isolate
// short-lease scenarios from concurrent multi-MiB flushes in this test binary.
static IO_PHASE: std::sync::RwLock<()> = std::sync::RwLock::new(());
struct Cluster {
    _phase: Option<std::sync::RwLockReadGuard<'static, ()>>,
    root: PathBuf,
    servers: Vec<Option<JournalServer>>,
    addresses: Vec<SocketAddr>,
}
impl Cluster {
    fn new() -> Self {
        Self::create(Some(IO_PHASE.read().unwrap()))
    }
    fn create(phase: Option<std::sync::RwLockReadGuard<'static, ()>>) -> Self {
        let root = loop {
            let mut nonce = [0u8; 16];
            getrandom::fill(&mut nonce).unwrap();
            let path = std::env::temp_dir()
                .join(format!("native-log-{:032x}", u128::from_ne_bytes(nonce)));
            match std::fs::create_dir(&path) {
                Ok(()) => break path,
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => panic!("cannot reserve isolated journal test directory: {e}"),
            }
        };
        let servers: Vec<_> = (0..3)
            .map(|i| {
                Some(
                    JournalServer::start_secure(
                        "127.0.0.1:0".parse().unwrap(),
                        Journal::open(root.join(i.to_string())).unwrap(),
                        KEY,
                    )
                    .unwrap(),
                )
            })
            .collect();
        let addresses = servers
            .iter()
            .map(|s| s.as_ref().unwrap().address)
            .collect();
        Self {
            _phase: phase,
            root,
            servers,
            addresses,
        }
    }
    fn writer(&self) -> NativeQuorum {
        NativeQuorum::create_or_recover(self.addresses.clone(), "CID-test", "edits", KEY).unwrap()
    }
    fn stop(&mut self, i: usize) {
        drop(self.servers[i].take());
    }
    fn restart(&mut self, i: usize) {
        self.stop(i);
        self.servers[i] = Some(
            JournalServer::start_secure(
                self.addresses[i],
                Journal::open(self.root.join(i.to_string())).unwrap(),
                KEY,
            )
            .unwrap(),
        );
    }
}
impl Drop for Cluster {
    fn drop(&mut self) {
        self.servers.clear();
        let _ = std::fs::remove_dir_all(&self.root);
    }
}
#[test]
fn leased_owner_survives_polling_and_failover_waits_for_expiry() {
    let _phase = IO_PHASE.write().unwrap_or_else(|e| e.into_inner());
    let mut cluster = Cluster::create(None);
    let acquire = || {
        NativeQuorum::acquire_leased(
            cluster.addresses.clone(),
            "CID-test",
            "edits",
            KEY,
            Duration::from_secs(2),
        )
    };
    let mut owner = acquire().unwrap();
    let epoch = owner.epoch();
    owner.append(b"leased committed".to_vec()).unwrap();
    for _ in 0..3 {
        NativeQuorum::probe(cluster.addresses.clone(), "CID-test", "edits", KEY).unwrap();
        assert!(acquire().is_err());
        assert!(
            NativeQuorum::create_or_recover(cluster.addresses.clone(), "CID-test", "edits", KEY)
                .is_err()
        );
        owner.renew_lease().unwrap();
        assert_eq!(owner.epoch(), epoch);
    }
    cluster.stop(2);
    owner.renew_lease().unwrap();
    std::thread::sleep(Duration::from_millis(2150));
    assert!(!owner.lease_valid());
    let mut next = NativeQuorum::acquire_leased(
        cluster.addresses.clone(),
        "CID-test",
        "edits",
        KEY,
        Duration::from_secs(2),
    )
    .unwrap();
    assert!(next.epoch() > epoch);
    assert_eq!(
        next.committed_transactions(1).unwrap()[0].records,
        b"leased committed"
    );
    assert!(owner.append(b"expired".to_vec()).is_err());
    next.append(b"next".to_vec()).unwrap();
    cluster.stop(1);
    assert!(next.renew_lease().is_err());
    assert!(!next.lease_valid());
}
#[test]
fn restarted_nodes_quarantine_durable_lease_and_reject_downgrade() {
    let _phase = IO_PHASE.write().unwrap_or_else(|e| e.into_inner());
    let mut cluster = Cluster::create(None);
    let owner = NativeQuorum::acquire_leased(
        cluster.addresses.clone(),
        "CID-test",
        "edits",
        KEY,
        Duration::from_secs(1),
    )
    .unwrap();
    drop(owner);
    for i in 0..3 {
        cluster.restart(i);
    }
    std::thread::sleep(Duration::from_millis(1100));
    assert!(
        NativeQuorum::acquire_leased(
            cluster.addresses.clone(),
            "CID-test",
            "edits",
            KEY,
            Duration::from_secs(1)
        )
        .is_err()
    );
    assert!(
        NativeQuorum::create_or_recover(cluster.addresses.clone(), "CID-test", "edits", KEY)
            .is_err()
    );
}
#[test]
fn large_transactions_and_checkpoint_recover_and_repair_lagging_node() {
    let mut cluster = Cluster::new();
    let mut writer = cluster.writer();
    writer.append(vec![7; 8 * 1024 * 1024]).unwrap();
    writer.append(vec![8; 1024 * 1024]).unwrap();
    cluster.stop(2);
    let snapshot = vec![9; 3 * 1024 * 1024];
    assert_eq!(writer.checkpoint(snapshot.clone()).unwrap(), 2);
    writer.append(vec![10; 1024 * 1024]).unwrap();
    for i in 0..3 {
        cluster.restart(i);
    }
    let mut recovered = cluster.writer();
    let image = recovered.checkpoint_image().unwrap().unwrap();
    assert_eq!(image.txid, 2);
    assert_eq!(image.records, snapshot);
    assert_eq!(recovered.last_txid(), 3);
    assert!(recovered.committed_page(1, 1).is_err());
    let tail = recovered.committed_transactions(3).unwrap();
    assert_eq!(tail.len(), 1);
    assert_eq!(tail[0].records, vec![10; 1024 * 1024]);
    recovered.catch_up().unwrap();
    recovered.append(b"after snapshot".to_vec()).unwrap();
    let second_snapshot = b"new compact namespace at txid4".to_vec();
    assert_eq!(recovered.checkpoint(second_snapshot.clone()).unwrap(), 4);
    for i in 0..3 {
        cluster.restart(i);
    }
    let mut again = cluster.writer();
    assert_eq!(
        again.checkpoint_image().unwrap().unwrap().records,
        second_snapshot
    );
    assert_eq!(again.last_txid(), 4);
    assert_eq!(
        again
            .append(b"next after full compaction".to_vec())
            .unwrap(),
        5
    );
}
#[test]
fn committed_restart_manual_handoff_and_old_epoch_fence() {
    let mut cluster = Cluster::new();
    let mut writer = cluster.writer();
    assert_eq!(writer.last_txid(), 0);
    writer.append(b"create /a".to_vec()).unwrap();
    writer.append(b"rename /a /b".to_vec()).unwrap();
    assert_eq!(writer.last_txid(), 2);
    for i in 0..3 {
        cluster.restart(i);
    }
    let mut next = cluster.writer();
    assert!(writer.check_active().is_err());
    assert!(writer.append(b"stale".to_vec()).is_err());
    assert_eq!(next.last_txid(), 2);
    let replay = next.committed_transactions(1).unwrap();
    assert_eq!(
        replay.iter().map(|t| t.txid).collect::<Vec<_>>(),
        vec![1, 2]
    );
    assert_eq!(replay[1].records, b"rename /a /b");
    assert_eq!(next.append(b"create /c".to_vec()).unwrap(), 3);
}
#[test]
fn one_failure_continues_two_failures_do_not_publish_and_rejoin_catches_up() {
    let mut cluster = Cluster::new();
    let mut writer = cluster.writer();
    writer.append(b"one".to_vec()).unwrap();
    cluster.stop(2);
    assert_eq!(writer.append(b"two".to_vec()).unwrap(), 2);
    cluster.stop(1);
    assert!(writer.append(b"uncertain".to_vec()).is_err());
    assert_eq!(writer.last_txid(), 2);
    assert!(writer.check_active().is_err());
    cluster.restart(1);
    cluster.restart(2);
    let mut recovered = cluster.writer();
    let transactions = recovered.committed_transactions(1).unwrap();
    assert!(transactions.len() >= 2);
    assert_eq!(transactions[0].records, b"one");
    assert_eq!(transactions[1].records, b"two");
    recovered.catch_up().unwrap();
    drop(recovered);
    for i in 0..3 {
        cluster.restart(i);
    }
    let mut after = cluster.writer();
    let tx = after.append(b"after recovery".to_vec()).unwrap();
    assert_eq!(tx, after.committed_transactions(1).unwrap().len() as u64);
}
#[test]
fn minority_only_value_is_never_observed_as_committed() {
    let mut cluster = Cluster::new();
    let mut writer = cluster.writer();
    writer.append(b"committed".to_vec()).unwrap();
    cluster.stop(1);
    cluster.stop(2);
    assert!(writer.append(b"minority".to_vec()).is_err());
    cluster.restart(1);
    cluster.restart(2);
    let read = NativeQuorum::read_committed(cluster.addresses.clone(), "CID-test", "edits", KEY, 1)
        .unwrap();
    assert_eq!(read.len(), 1);
    assert_eq!(read[0].records, b"committed");
}
#[test]
fn authenticated_native_endpoint_blocks_wrong_key_identity_and_classic_mutation() {
    let cluster = Cluster::new();
    let _writer = cluster.writer();
    assert!(
        NativeQuorum::create_or_recover(
            cluster.addresses.clone(),
            "CID-test",
            "edits",
            "invalid-but-long-enough-shared-key-123"
        )
        .is_err()
    );
    assert!(
        NativeQuorum::create_or_recover(cluster.addresses.clone(), "WRONG", "edits", KEY).is_err()
    );
    let response: hadoop_journal::Result<hadoop_journal::hdfs::qjournal::IsFormattedResponseProto> =
        hadoop_journal::network::call(
            cluster.addresses[0],
            "isFormatted",
            &hadoop_journal::hdfs::qjournal::IsFormattedRequestProto {
                jid: hadoop_journal::hdfs::qjournal::JournalIdProto {
                    identifier: "edits".into(),
                },
                name_service_id: None,
            },
        );
    assert!(response.is_err());
}
#[test]
fn paged_log_exceeds_four_mib_and_recovery_rejoins_lagging_node() {
    let mut cluster = Cluster::new();
    let mut writer = cluster.writer();
    cluster.stop(2);
    for index in 0..20u8 {
        assert_eq!(
            writer.append(vec![index; 256 * 1024]).unwrap(),
            u64::from(index) + 1
        );
    }
    assert_eq!(writer.last_txid(), 20);
    cluster.restart(2);
    writer.catch_up().unwrap();
    let page = writer.committed_page(9, 1).unwrap();
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].txid, 9);
    assert_eq!(page[0].records, vec![8; 256 * 1024]);
    drop(writer);
    for i in 0..3 {
        cluster.restart(i);
    }
    let mut recovered = cluster.writer();
    assert_eq!(recovered.last_txid(), 20);
    let all = recovered.committed_transactions(1).unwrap();
    assert_eq!(
        all.iter().map(|t| t.records.len()).sum::<usize>(),
        5 * 1024 * 1024
    );
    for (index, t) in all.iter().enumerate() {
        assert_eq!(t.records[0], index as u8);
    }
    cluster.stop(0);
    cluster.stop(1);
    let node = cluster.servers[2].take();
    drop(node);
    let journal = Journal::open(cluster.root.join("2")).unwrap();
    assert!(
        std::fs::metadata(cluster.root.join("2/native.redb"))
            .unwrap()
            .len()
            > 4 * 1024 * 1024
    );
    drop(journal);
}
