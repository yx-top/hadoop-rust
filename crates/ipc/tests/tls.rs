use hadoop_ipc::{
    Client, ClientConfig, ServerConfig,
    tls::{ClientIdentity, ServerIdentity, pem_fingerprint, serve_tls_connection},
};
use std::{
    collections::BTreeMap,
    net::{TcpListener, TcpStream},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
const CA: &[u8] = include_bytes!("fixtures/ca.pem");
const SERVER: &[u8] = include_bytes!("fixtures/server.pem");
const SERVER_KEY: &[u8] = include_bytes!("fixtures/server.key");
const ALICE: &[u8] = include_bytes!("fixtures/alice.pem");
const ALICE_KEY: &[u8] = include_bytes!("fixtures/alice.key");
const BOB: &[u8] = include_bytes!("fixtures/bob.pem");
const BOB_KEY: &[u8] = include_bytes!("fixtures/bob.key");
fn run(cert: &[u8], key: &[u8], user: &str, name: &str) -> (bool, usize) {
    run_with_ca(CA, cert, key, user, name)
}
fn run_with_ca(ca: &[u8], cert: &[u8], key: &[u8], user: &str, name: &str) -> (bool, usize) {
    let server = ServerIdentity::from_pem(
        CA,
        SERVER,
        SERVER_KEY,
        BTreeMap::from([(pem_fingerprint(ALICE).unwrap(), "alice".into())]),
    )
    .unwrap();
    let client = ClientIdentity::from_pem(ca, cert, key, name).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let thread = std::thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let _ = serve_tls_connection(
            stream,
            &ServerConfig {
                read_timeout: Some(Duration::from_secs(2)),
                ..Default::default()
            },
            &server,
            |r| {
                counter.fetch_add(1, Ordering::SeqCst);
                assert_eq!(r.user.as_deref(), Some("alice"));
                Ok(r.message)
            },
        );
    });
    let result = Client::connect_tls(
        addr,
        "test",
        "".to_owned() + user,
        ClientConfig::default(),
        &client,
    )
    .and_then(|mut c| c.call("echo", b"payload"))
    .is_ok();
    thread.join().unwrap();
    (result, calls.load(Ordering::SeqCst))
}
#[test]
fn mutual_tls_accepts_bound_user() {
    assert_eq!(run(ALICE, ALICE_KEY, "alice", "localhost"), (true, 1));
}
#[test]
fn user_substitution_and_superuser_spoofing_never_reach_handler() {
    for user in ["bob", "root", "hdfs"] {
        assert_eq!(run(ALICE, ALICE_KEY, user, "localhost"), (false, 0));
    }
}
#[test]
fn ca_signed_but_unmapped_certificate_is_rejected() {
    assert_eq!(run(BOB, BOB_KEY, "alice", "localhost"), (false, 0));
}
#[test]
fn incorrect_server_name_is_rejected() {
    assert_eq!(run(ALICE, ALICE_KEY, "alice", "wrong.invalid"), (false, 0));
}
#[test]
fn untrusted_server_chain_is_rejected() {
    assert_eq!(
        run_with_ca(BOB, ALICE, ALICE_KEY, "alice", "localhost"),
        (false, 0)
    );
}
#[test]
fn plaintext_cannot_downgrade_tls_listener() {
    let server = ServerIdentity::from_pem(
        CA,
        SERVER,
        SERVER_KEY,
        BTreeMap::from([(pem_fingerprint(ALICE).unwrap(), "alice".into())]),
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let thread = std::thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        assert!(
            serve_tls_connection(stream, &ServerConfig::default(), &server, |_| panic!(
                "plaintext reached handler"
            ))
            .is_err()
        );
    });
    use std::io::Write;
    let mut stream = TcpStream::connect(addr).unwrap();
    stream.write_all(b"hrpc\x09\0\0").unwrap();
    drop(stream);
    thread.join().unwrap();
}
