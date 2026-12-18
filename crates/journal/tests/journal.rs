use hadoop_journal::{
    Journal, JournalServer, QuorumJournal,
    hdfs::{NamespaceInfoProto, StorageInfoProto, qjournal::*},
    network::call,
};
use std::{io::Write, path::PathBuf};
struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        // Windows clock resolution can give several nodes the same timestamp.
        // Atomically claim each directory, including across parallel test runs.
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        loop {
            let id = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let p = std::env::temp_dir().join(format!("qjournal-{}-{id}", std::process::id()));
            match std::fs::create_dir(&p) {
                Ok(()) => return Self(p),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => panic!("cannot create test directory: {e}"),
            }
        }
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn ns() -> NamespaceInfoProto {
    NamespaceInfoProto {
        storage_info: StorageInfoProto {
            namespce_id: 42,
            cluster_id: "CID-test".into(),
            layout_version: 1,
            c_time: 123,
        },
        block_pool_id: "BP-test".into(),
        ..Default::default()
    }
}
fn jid() -> JournalIdProto {
    JournalIdProto {
        identifier: "edits".into(),
    }
}
fn info(epoch: u64, serial: u64) -> RequestInfoProto {
    RequestInfoProto {
        journal_id: jid(),
        epoch,
        ipc_serial_number: serial,
        committed_tx_id: None,
        name_service_id: None,
    }
}
fn batch(epoch: u64, serial: u64, first: u64) -> JournalRequestProto {
    JournalRequestProto {
        req_info: info(epoch, serial),
        first_txn_id: first,
        num_txns: 1,
        records: b"opaque edit transaction".to_vec(),
        segment_txn_id: 1,
        name_service_id: None,
    }
}
#[test]
fn durable_restart_fencing_serial_txid_and_lock() {
    let dir = Temp::new();
    {
        let mut j = Journal::open(&dir.0).unwrap();
        assert!(Journal::open(&dir.0).is_err());
        j.format(&jid(), &ns(), false).unwrap();
        assert!(j.format(&jid(), &ns(), false).is_err());
        j.new_epoch(&jid(), &ns(), 1).unwrap();
        j.start(&info(1, 1), 1).unwrap();
        j.append(&batch(1, 2, 1)).unwrap();
        assert!(j.append(&batch(1, 3, 3)).is_err());
        assert!(j.append(&batch(1, 2, 2)).is_err());
        j.append(&batch(1, 3, 2)).unwrap();
        j.finalize(&info(1, 4), 1, 2).unwrap();
    }
    {
        let mut j = Journal::open(&dir.0).unwrap();
        assert_eq!(j.state().epoch, 1);
        assert_eq!(j.state().segments[&1].end, 2);
        assert_eq!(
            j.state().segments[&1].batches[1].records,
            b"opaque edit transaction"
        );
        assert!(j.new_epoch(&jid(), &ns(), 1).is_err());
        j.new_epoch(&jid(), &ns(), 2).unwrap();
        assert!(j.start(&info(1, 5), 3).is_err());
        j.start(&info(2, 1), 3).unwrap();
    }
}
#[test]
fn partial_tail_recovery_and_checksum_rejection() {
    let dir = Temp::new();
    {
        let mut j = Journal::open(&dir.0).unwrap();
        j.format(&jid(), &ns(), false).unwrap();
        j.new_epoch(&jid(), &ns(), 7).unwrap();
    }
    let file = dir.0.join("journal.frames");
    let len = std::fs::metadata(&file).unwrap().len();
    std::fs::OpenOptions::new()
        .append(true)
        .open(&file)
        .unwrap()
        .write_all(&[0, 1, 2])
        .unwrap();
    {
        let j = Journal::open(&dir.0).unwrap();
        assert_eq!(j.state().epoch, 7);
        assert_eq!(std::fs::metadata(&file).unwrap().len(), len);
    }
    let mut bytes = std::fs::read(&file).unwrap();
    bytes[12] ^= 1;
    std::fs::write(&file, bytes).unwrap();
    assert!(Journal::open(&dir.0).is_err());
}
#[test]
fn real_three_node_tcp_majority_and_loss() {
    let dirs = [Temp::new(), Temp::new(), Temp::new()];
    let mut servers: Vec<_> = dirs
        .iter()
        .map(|d| {
            Some(
                JournalServer::start("127.0.0.1:0".parse().unwrap(), Journal::open(&d.0).unwrap())
                    .unwrap(),
            )
        })
        .collect();
    let addresses: Vec<_> = servers
        .iter()
        .map(|s| s.as_ref().unwrap().address)
        .collect();
    let mut quorum = QuorumJournal::new(addresses.clone(), "edits", ns()).unwrap();
    quorum.format().unwrap();
    quorum.new_epoch(1).unwrap();
    quorum.start_segment(1).unwrap();
    assert_eq!(quorum.append(1, b"first".to_vec()).unwrap(), 1);
    drop(servers[2].take());
    assert_eq!(quorum.append(1, b"second".to_vec()).unwrap(), 2);
    drop(servers[1].take());
    assert!(quorum.append(1, b"minority uncertain".to_vec()).is_err());
    assert_eq!(quorum.committed_txid(), 2);
    assert!(quorum.append(1, b"cannot continue".to_vec()).is_err());
    drop(servers);
    let a = Journal::open(&dirs[0].0).unwrap();
    let b = Journal::open(&dirs[1].0).unwrap();
    let c = Journal::open(&dirs[2].0).unwrap();
    assert_eq!(a.state().segments[&1].end, 3);
    assert_eq!(b.state().segments[&1].end, 2);
    assert_eq!(c.state().segments[&1].end, 1);
}
#[test]
fn new_writer_majority_fences_old_over_tcp() {
    let dirs = [Temp::new(), Temp::new(), Temp::new()];
    let servers: Vec<_> = dirs
        .iter()
        .map(|d| {
            JournalServer::start("127.0.0.1:0".parse().unwrap(), Journal::open(&d.0).unwrap())
                .unwrap()
        })
        .collect();
    let addresses: Vec<_> = servers.iter().map(|s| s.address).collect();
    let mut old = QuorumJournal::new(addresses.clone(), "edits", ns()).unwrap();
    old.format().unwrap();
    old.new_epoch(1).unwrap();
    old.start_segment(1).unwrap();
    old.append(1, b"accepted before fence".to_vec()).unwrap();
    let mut new = QuorumJournal::new(addresses.clone(), "edits", ns()).unwrap();
    new.new_epoch(2).unwrap();
    assert!(old.append(1, b"must be fenced".to_vec()).is_err());
    let r: GetJournalStateResponseProto = call(
        addresses[0],
        "getJournalState",
        &GetJournalStateRequestProto {
            jid: jid(),
            name_service_id: None,
        },
    )
    .unwrap();
    assert_eq!(r.last_promised_epoch, 2);
    drop(servers);
    for dir in dirs {
        let j = Journal::open(&dir.0).unwrap();
        assert_eq!(j.state().segments[&1].end, 1);
        assert_eq!(j.state().epoch, 2);
    }
}
#[test]
fn manifest_and_finalization_over_tcp() {
    let dir = Temp::new();
    let mut j = Journal::open(&dir.0).unwrap();
    j.format(&jid(), &ns(), false).unwrap();
    j.new_epoch(&jid(), &ns(), 1).unwrap();
    let server = JournalServer::start("127.0.0.1:0".parse().unwrap(), j).unwrap();
    let _: StartLogSegmentResponseProto = call(
        server.address,
        "startLogSegment",
        &StartLogSegmentRequestProto {
            req_info: info(1, 1),
            txid: 1,
            layout_version: None,
        },
    )
    .unwrap();
    let _: JournalResponseProto = call(server.address, "journal", &batch(1, 2, 1)).unwrap();
    let _: FinalizeLogSegmentResponseProto = call(
        server.address,
        "finalizeLogSegment",
        &FinalizeLogSegmentRequestProto {
            req_info: info(1, 3),
            start_tx_id: 1,
            end_tx_id: 1,
        },
    )
    .unwrap();
    let manifest: GetEditLogManifestResponseProto = call(
        server.address,
        "getEditLogManifest",
        &GetEditLogManifestRequestProto {
            jid: jid(),
            since_tx_id: 1,
            in_progress_ok: Some(false),
            name_service_id: None,
        },
    )
    .unwrap();
    assert_eq!(manifest.manifest.logs.len(), 1);
    assert_eq!(manifest.manifest.logs[0].is_in_progress, Some(false));
}
