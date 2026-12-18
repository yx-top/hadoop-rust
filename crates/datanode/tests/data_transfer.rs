use hadoop_datanode::{BlockId, BlockStore, DataNodeError, transfer};
use std::{
    fs,
    net::{SocketAddr, TcpListener},
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
    thread,
};
static NEXT: AtomicU64 = AtomicU64::new(0);
struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        let p = std::env::temp_dir().join(format!(
            "native-dn-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&p).unwrap();
        Self(p)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn node(store: BlockStore, connections: usize) -> (SocketAddr, thread::JoinHandle<()>) {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let a = l.local_addr().unwrap();
    let h = thread::spawn(move || {
        for _ in 0..connections {
            let (s, _) = l.accept().unwrap();
            let _ = transfer::handle_owned_connection(&store, s);
        }
    });
    (a, h)
}
#[test]
fn pipeline_three_replicas_sync_restart_and_corruption() {
    let dirs = [Temp::new(), Temp::new(), Temp::new()];
    let stores: Vec<_> = dirs
        .iter()
        .map(|d| BlockStore::open(&d.0, 512).unwrap())
        .collect();
    let mut addresses = vec![];
    let mut handles = vec![];
    for store in &stores {
        let (a, h) = node(store.clone(), 2);
        addresses.push(a);
        handles.push(h);
    }
    let id = BlockId::new("BP-native", 771, 109);
    let data: Vec<u8> = (0..150_000).map(|i| (i % 251) as u8).collect();
    transfer::write_block(&addresses, &id, &data).unwrap();
    for addr in &addresses {
        assert_eq!(
            transfer::read_block(*addr, &id, 317, 70_123).unwrap(),
            data[317..70_440]
        );
    }
    for h in handles {
        h.join().unwrap();
    }
    for d in &dirs {
        let restarted = BlockStore::open(&d.0, 512).unwrap();
        assert_eq!(restarted.read_block(&id).unwrap(), data);
        let (_, meta) = restarted.paths(&id).unwrap();
        let m = fs::read(meta).unwrap();
        assert_eq!(&m[..7], &[0, 1, 2, 0, 0, 2, 0]);
    }
    let restarted = BlockStore::open(&dirs[0].0, 512).unwrap();
    let (a, h) = node(restarted.clone(), 1);
    assert_eq!(transfer::read_block(a, &id, 0, u64::MAX).unwrap(), data);
    h.join().unwrap();
    let (path, _) = restarted.paths(&id).unwrap();
    let mut damaged = data.clone();
    damaged[700] ^= 1;
    fs::write(path, damaged).unwrap();
    assert!(matches!(
        restarted.read_block(&id),
        Err(DataNodeError::Checksum(1))
    ));
    let (a, h) = node(restarted, 2);
    assert_eq!(transfer::read_block(a, &id, 0, 100).unwrap(), data[..100]);
    // Verify the full checksum chunk even when the requested bytes stop before damage.
    assert!(transfer::read_block(a, &id, 512, 1).is_err());
    h.join().unwrap();
}
#[test]
fn immutable_block_generation_and_safe_paths() {
    let t = Temp::new();
    let s = BlockStore::open(&t.0, 512).unwrap();
    let id = BlockId::new("BP-test", 1, 7);
    s.write_block(&id, b"original", true).unwrap();
    assert!(s.write_block(&id, b"changed", true).is_err());
    assert_eq!(s.read_block(&id).unwrap(), b"original");
    assert!(s.read_block(&BlockId::new("BP-test", 1, 8)).is_err());
    for p in ["../escape", "..", "C:", "/absolute", "x/y"] {
        assert!(s.write_block(&BlockId::new(p, 2, 1), b"x", true).is_err());
    }
}
#[test]
fn checksum_crc32_and_empty_block() {
    let t = Temp::new();
    let s = BlockStore::open(&t.0, 3).unwrap();
    for (kind, data) in [(1, b"123456789".as_slice()), (2, b"".as_slice())] {
        let id = BlockId::new("BP-crc", kind as u64, 1);
        s.write_block_with_checksum(&id, data, kind, 3, true)
            .unwrap();
        assert_eq!(s.read_block(&id).unwrap(), data);
    }
}
#[test]
fn malformed_frame_is_bounded() {
    let mut frame = [0xff, 0xff, 0xff, 0xff, 0x7f].as_slice();
    let result = transfer::read_message::<hadoop_datanode::wire::ReadBlock>(&mut frame);
    assert!(result.is_err());
}

fn tls_identities() -> (
    hadoop_ipc::tls::ServerIdentity,
    hadoop_ipc::tls::ClientIdentity,
) {
    use hadoop_ipc::tls::{ClientIdentity, ServerIdentity, pem_fingerprint};
    let ca = include_bytes!("../../ipc/tests/fixtures/ca.pem");
    let cert = include_bytes!("../../ipc/tests/fixtures/alice.pem");
    let key = include_bytes!("../../ipc/tests/fixtures/alice.key");
    let principals = [(pem_fingerprint(cert).unwrap(), "datanode".into())]
        .into_iter()
        .collect();
    (
        ServerIdentity::from_pem(
            ca,
            include_bytes!("../../ipc/tests/fixtures/server.pem"),
            include_bytes!("../../ipc/tests/fixtures/server.key"),
            principals,
        )
        .unwrap(),
        ClientIdentity::from_pem(ca, cert, key, "localhost").unwrap(),
    )
}
#[test]
fn mutual_tls_pipeline_range_and_plaintext_rejection() {
    let (server, client) = tls_identities();
    let dirs = [Temp::new(), Temp::new()];
    let stores: Vec<_> = dirs
        .iter()
        .map(|dir| {
            BlockStore::open(&dir.0, 512)
                .unwrap()
                .with_transfer_tls(server.clone(), client.clone())
        })
        .collect();
    let (a, h1) = node(stores[0].clone(), 3);
    let (b, h2) = node(stores[1].clone(), 2);
    let id = BlockId::new("BP-tls", 17, 19);
    let data: Vec<u8> = (0..150_137).map(|i| (i % 251) as u8).collect();
    transfer::write_block_with_tls(&[a, b], &id, &data, Some(&client)).unwrap();
    assert_eq!(
        transfer::read_block_with_tls(a, &id, 317, 70_123, Some(&client)).unwrap(),
        data[317..70_440]
    );
    assert_eq!(
        transfer::read_block_with_tls(b, &id, 0, u64::MAX, Some(&client)).unwrap(),
        data
    );
    assert!(transfer::read_block(a, &id, 0, 10).is_err());
    h1.join().unwrap();
    h2.join().unwrap();
}
#[test]
fn tls_unknown_principal_and_wrong_server_name_fail_closed() {
    use hadoop_ipc::tls::ClientIdentity;
    let (server, client) = tls_identities();
    let dir = Temp::new();
    let store = BlockStore::open(&dir.0, 512)
        .unwrap()
        .with_transfer_tls(server, client);
    let (a, h) = node(store, 2);
    let ca = include_bytes!("../../ipc/tests/fixtures/ca.pem");
    let bob = ClientIdentity::from_pem(
        ca,
        include_bytes!("../../ipc/tests/fixtures/bob.pem"),
        include_bytes!("../../ipc/tests/fixtures/bob.key"),
        "localhost",
    )
    .unwrap();
    let wrong_name = ClientIdentity::from_pem(
        ca,
        include_bytes!("../../ipc/tests/fixtures/alice.pem"),
        include_bytes!("../../ipc/tests/fixtures/alice.key"),
        "untrusted.example",
    )
    .unwrap();
    let id = BlockId::new("BP-tls", 1, 2);
    assert!(transfer::write_block_with_tls(&[a], &id, b"forbidden", Some(&bob)).is_err());
    assert!(transfer::write_block_with_tls(&[a], &id, b"forbidden", Some(&wrong_name)).is_err());
    h.join().unwrap();
}
#[test]
fn denied_pipeline_opens_no_downstream_socket() {
    let dir = Temp::new();
    let store = BlockStore::open(&dir.0, 512)
        .unwrap()
        .with_allowed_peers(vec![]);
    let forbidden = TcpListener::bind("127.0.0.1:0").unwrap();
    forbidden.set_nonblocking(true).unwrap();
    let (a, h) = node(store, 1);
    assert!(
        transfer::write_block(
            &[a, forbidden.local_addr().unwrap()],
            &BlockId::new("BP-denied", 1, 1),
            b"blocked"
        )
        .is_err()
    );
    h.join().unwrap();
    assert_eq!(
        forbidden.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

#[test]
fn create_replay_is_idempotent_and_conflict_does_not_poison_restart() {
    let dir = Temp::new();
    let store = BlockStore::open(&dir.0, 512).unwrap();
    let (a, h) = node(store.clone(), 4);
    let id = BlockId::new("BP-replay", 31, 37);
    transfer::write_block(&[a], &id, b"same content").unwrap();
    transfer::write_block(&[a], &id, b"same content").unwrap();
    assert!(transfer::write_block(&[a], &id, b"conflicting content").is_err());
    assert_eq!(
        transfer::read_block(a, &id, 0, u64::MAX).unwrap(),
        b"same content"
    );
    h.join().unwrap();
    drop(store);
    assert_eq!(
        BlockStore::open(&dir.0, 512)
            .unwrap()
            .read_block(&id)
            .unwrap(),
        b"same content"
    );
}

#[test]
fn ordinary_tls_users_need_capability_bound_to_identity_block_and_operation() {
    use hadoop_datanode::token::{BlockAccess, BlockTokenSigner};
    use hadoop_ipc::tls::{ServerIdentity, pem_fingerprint};
    let ca = include_bytes!("../../ipc/tests/fixtures/ca.pem");
    let cert = include_bytes!("../../ipc/tests/fixtures/alice.pem");
    let server = ServerIdentity::from_pem(
        ca,
        include_bytes!("../../ipc/tests/fixtures/server.pem"),
        include_bytes!("../../ipc/tests/fixtures/server.key"),
        [(pem_fingerprint(cert).unwrap(), "alice".into())]
            .into_iter()
            .collect(),
    )
    .unwrap();
    let (_, client) = tls_identities();
    let signer = BlockTokenSigner::from_key(&[53; 32]).unwrap();
    let dir = Temp::new();
    let store = BlockStore::open(&dir.0, 512)
        .unwrap()
        .with_transfer_tls(server, client.clone())
        .with_block_token_signer(signer.clone());
    let id = BlockId::new("BP-authorized", 41, 43);
    store.write_block(&id, b"authorized content", true).unwrap();
    let (a, h) = node(store, 7);
    let read = signer.issue(&id, "alice", BlockAccess::Read, 60).unwrap();
    assert!(transfer::read_block_with_tls(a, &id, 0, 100, Some(&client)).is_err());
    assert_eq!(
        transfer::read_block_authorized(a, &id, 0, 100, Some(&client), Some(&read)).unwrap(),
        b"authorized content"
    );
    assert!(
        transfer::write_block_authorized(&[a], &id, b"unauthorized", Some(&client), Some(&read))
            .is_err()
    );
    let next = BlockId::new("BP-authorized", 47, 53);
    assert!(transfer::write_block_with_tls(&[a], &next, b"no capability", Some(&client)).is_err());
    let write = signer
        .issue(&next, "alice", BlockAccess::Write, 60)
        .unwrap();
    transfer::write_block_authorized(&[a], &next, b"new content", Some(&client), Some(&write))
        .unwrap();
    let bob = signer.issue(&id, "bob", BlockAccess::Read, 60).unwrap();
    assert!(transfer::read_block_authorized(a, &id, 0, 100, Some(&client), Some(&bob)).is_err());
    assert!(transfer::read_block_authorized(a, &next, 0, 100, Some(&client), Some(&read)).is_err());
    h.join().unwrap();
}
