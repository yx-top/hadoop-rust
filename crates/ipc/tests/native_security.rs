use hadoop_ipc::{
    Client, ClientConfig, ServerConfig,
    delegation::{TokenPolicy, TokenStore, decode_url, encode_url},
    rotation::{ReloadableServerIdentity, serve_rotating_tls_connection},
    sasl::{ScramServer, ScramVerifier, serve_tls_scram_connection},
    tls::{ClientIdentity, ServerIdentity, pem_fingerprint},
};
use std::{
    collections::BTreeMap,
    io::Write,
    net::TcpListener,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
const CA: &[u8] = include_bytes!("fixtures/ca.pem");
const SERVER: &[u8] = include_bytes!("fixtures/server.pem");
const KEY: &[u8] = include_bytes!("fixtures/server.key");
const ALICE: &[u8] = include_bytes!("fixtures/alice.pem");
const ALICE_KEY: &[u8] = include_bytes!("fixtures/alice.key");
fn server(user: &str) -> ServerIdentity {
    ServerIdentity::from_pem(
        CA,
        SERVER,
        KEY,
        BTreeMap::from([(pem_fingerprint(ALICE).unwrap(), user.into())]),
    )
    .unwrap()
}
fn client() -> ClientIdentity {
    ClientIdentity::from_pem(CA, ALICE, ALICE_KEY, "localhost").unwrap()
}
fn config() -> ServerConfig {
    ServerConfig {
        read_timeout: Some(Duration::from_secs(20)),
        write_timeout: Some(Duration::from_secs(20)),
        ..Default::default()
    }
}
fn scram(password: &str, user: &str, simple: bool) -> (bool, usize) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let n = calls.clone();
    let verifier = ScramVerifier::from_password(b"test credential password", 100_000).unwrap();
    let verifier = ScramVerifier::import(&verifier.export()).unwrap();
    let auth = ScramServer::new(BTreeMap::from([("alice".into(), verifier)])).unwrap();
    let thread = std::thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let result = serve_tls_scram_connection(stream, &config(), &server("alice"), &auth, |r| {
            n.fetch_add(1, Ordering::SeqCst);
            Ok(r.message)
        });
        eprintln!("server: {result:?}");
    });
    let result = if simple {
        Client::connect_tls(addr, "test", user, ClientConfig::default(), &client())
    } else {
        Client::connect_tls_scram(
            addr,
            "test",
            user,
            password.into(),
            ClientConfig::default(),
            &client(),
        )
    }
    .and_then(|mut c| c.call("echo", b"proof"));
    eprintln!("client: {result:?}");
    let result = result.is_ok();
    thread.join().unwrap();
    (result, calls.load(Ordering::SeqCst))
}
#[test]
fn scram_proof_and_mtls_binding() {
    assert_eq!(scram("test credential password", "alice", false), (true, 1));
    assert_eq!(
        scram("wrong credential password", "alice", false),
        (false, 0)
    );
    assert_eq!(scram("test credential password", "root", false), (false, 0));
    assert_eq!(scram("", "alice", true), (false, 0));
}
#[test]
fn rotation_is_idempotent_and_invalidates_existing_sessions() {
    let slot = ReloadableServerIdentity::new(server("alice"));
    assert_eq!(slot.replace(server("alice")).unwrap(), 1);
    assert!(slot.reload_from_dir("does-not-exist").is_err());
    assert_eq!(slot.generation().unwrap(), 1);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let other = slot.clone();
    let calls = Arc::new(AtomicUsize::new(0));
    let n = calls.clone();
    let thread = std::thread::spawn(move || {
        let (s, _) = listener.accept().unwrap();
        let _ = serve_rotating_tls_connection(s, &config(), &other, |r| {
            n.fetch_add(1, Ordering::SeqCst);
            Ok(r.message)
        });
    });
    let mut c =
        Client::connect_tls(addr, "test", "alice", ClientConfig::default(), &client()).unwrap();
    assert_eq!(c.call("echo", b"one").unwrap(), b"one");
    assert_eq!(slot.replace(server("bob")).unwrap(), 2);
    assert!(c.call("echo", b"two").is_err());
    drop(c);
    thread.join().unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}
fn path() -> std::path::PathBuf {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes).unwrap();
    std::env::temp_dir().join(format!(
        "native-token-{:x}.journal",
        u128::from_be_bytes(bytes)
    ))
}
#[test]
fn durable_tokens_revoke_and_fail_closed() {
    let path = path();
    let policy = TokenPolicy::default();
    let mut store = TokenStore::open(&path, "ns", policy.clone()).unwrap();
    assert!(TokenStore::open(&path, "ns", policy.clone()).is_err());
    let token = store.issue("alice", "renewer").unwrap();
    assert_eq!(decode_url(&encode_url(&token)).unwrap(), token);
    assert_eq!(store.authenticate(&token, "alice").unwrap(), "alice");
    assert!(store.authenticate(&token, "root").is_err());
    let mut bad = token.clone();
    bad.password[0] ^= 1;
    assert!(store.authenticate(&bad, "alice").is_err());
    bad = token.clone();
    bad.service = "other".into();
    assert!(store.authenticate(&bad, "alice").is_err());
    let expiry = store.renew(&token, "renewer").unwrap();
    drop(store);
    let mut store = TokenStore::open(&path, "ns", policy.clone()).unwrap();
    assert_eq!(store.authenticate(&token, "alice").unwrap(), "alice");
    assert!(expiry > 0);
    store.cancel(&token, "renewer").unwrap();
    drop(store);
    let store = TokenStore::open(&path, "ns", policy.clone()).unwrap();
    assert!(store.authenticate(&token, "alice").is_err());
    drop(store);
    let good = std::fs::metadata(&path).unwrap().len();
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap();
    file.write_all(&[0, 0]).unwrap();
    drop(file);
    drop(TokenStore::open(&path, "ns", policy.clone()).unwrap());
    assert_eq!(std::fs::metadata(&path).unwrap().len(), good);
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[20] ^= 1;
    std::fs::write(&path, bytes).unwrap();
    assert!(TokenStore::open(&path, "ns", policy).is_err());
    std::fs::remove_file(path).unwrap();
}
