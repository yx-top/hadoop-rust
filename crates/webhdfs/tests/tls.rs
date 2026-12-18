use hadoop_ipc::{
    ServerConfig,
    tls::{ClientIdentity, ServerIdentity, pem_fingerprint, serve_tls_connection},
};
use hadoop_webhdfs::Config;
use std::{
    collections::BTreeMap,
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};
const CA: &[u8] = include_bytes!("../../ipc/tests/fixtures/ca.pem");
const CERT: &[u8] = include_bytes!("../../ipc/tests/fixtures/server.pem");
const KEY: &[u8] = include_bytes!("../../ipc/tests/fixtures/server.key");
const ALICE: &[u8] = include_bytes!("../../ipc/tests/fixtures/alice.pem");
const ALICE_KEY: &[u8] = include_bytes!("../../ipc/tests/fixtures/alice.key");
fn server() -> ServerIdentity {
    ServerIdentity::from_pem(
        CA,
        CERT,
        KEY,
        BTreeMap::from([(pem_fingerprint(ALICE).unwrap(), "alice".into())]),
    )
    .unwrap()
}
fn client() -> ClientIdentity {
    ClientIdentity::from_pem(CA, ALICE, ALICE_KEY, "localhost").unwrap()
}
async fn https(addr: std::net::SocketAddr, method: &str, query: &str) -> String {
    let request = format!(
        "{method} /webhdfs/v1/?{query} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
    );
    tokio::task::spawn_blocking(move || {
        let mut s = client()
            .connect_stream(TcpStream::connect(addr).unwrap())
            .unwrap();
        s.write_all(request.as_bytes()).unwrap();
        let mut response = String::new();
        let _ = s.read_to_string(&mut response);
        response
    })
    .await
    .unwrap()
}
#[derive(Debug, Default)]
struct CaptureAudit(std::sync::Mutex<Vec<String>>);
impl hadoop_webhdfs::security::AuditSink for CaptureAudit {
    fn record(&self, event: &hadoop_webhdfs::security::AuditEvent) -> std::io::Result<()> {
        self.0.lock().unwrap().push(serde_json::to_string(event)?);
        Ok(())
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mtls_delegation_lifecycle_is_durable_and_audit_redacts_secrets() {
    use hadoop_ipc::delegation::{TokenPolicy, TokenStore, decode_url};
    let path = std::env::temp_dir().join(format!(
        "web-token-{}-{}.journal",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let store = Arc::new(std::sync::Mutex::new(
        TokenStore::open(&path, "ns", TokenPolicy::default()).unwrap(),
    ));
    let audit = Arc::new(CaptureAudit::default());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let config = Config {
        require_authenticated: true,
        backend_tls: BTreeMap::from([("alice".into(), client())]),
        delegation: Some(store.clone()),
        audit: audit.clone(),
        ..Default::default()
    };
    let gateway = tokio::spawn(hadoop_webhdfs::serve_tls(listener, config, server()));
    let response = https(addr, "GET", "op=GETDELEGATIONTOKEN&renewer=alice").await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    let json: serde_json::Value =
        serde_json::from_str(response.split("\r\n\r\n").nth(1).unwrap()).unwrap();
    let token = json["Token"]["urlString"].as_str().unwrap();
    assert!(
        https(
            addr,
            "PUT",
            &format!("op=RENEWDELEGATIONTOKEN&token={token}")
        )
        .await
        .starts_with("HTTP/1.1 200")
    );
    assert!(
        https(
            addr,
            "PUT",
            &format!("op=CANCELDELEGATIONTOKEN&token={token}")
        )
        .await
        .starts_with("HTTP/1.1 200")
    );
    assert!(
        https(
            addr,
            "PUT",
            &format!("op=RENEWDELEGATIONTOKEN&token={token}")
        )
        .await
        .starts_with("HTTP/1.1 403")
    );
    assert!(
        https(addr, "GET", "op=GETDELEGATIONTOKEN&user.name=root")
            .await
            .starts_with("HTTP/1.1 403")
    );
    let lines = audit.0.lock().unwrap().join("\n");
    assert!(!lines.contains(token));
    assert!(!lines.contains("token="));
    assert!(lines.contains("GETDELEGATIONTOKEN"));
    assert!(
        store
            .lock()
            .unwrap()
            .authenticate(&decode_url(token).unwrap(), "alice")
            .is_err()
    );
    gateway.abort();
    let _ = gateway.await;
    drop(store);
    let reopened = TokenStore::open(&path, "ns", TokenPolicy::default()).unwrap();
    assert!(
        reopened
            .authenticate(&decode_url(token).unwrap(), "alice")
            .is_err()
    );
    drop(reopened);
    std::fs::remove_file(path).unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn verified_frontend_identity_is_bound_and_backend_uses_mutual_tls() {
    let backend = TcpListener::bind("127.0.0.1:0").unwrap();
    let backend_addr = backend.local_addr().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let nn = std::thread::spawn(move || {
        let (stream, _) = backend.accept().unwrap();
        serve_tls_connection(stream, &ServerConfig::default(), &server(), |request| {
            assert_eq!(request.user.as_deref(), Some("alice"));
            counter.fetch_add(1, Ordering::SeqCst);
            Err(hadoop_ipc::RpcError::new(
                "java.io.FileNotFoundException",
                "test missing file",
            ))
        })
        .unwrap();
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let config = Config {
        namenode: backend_addr.to_string(),
        require_authenticated: true,
        backend_tls: BTreeMap::from([("alice".into(), client())]),
        ..Default::default()
    };
    let gateway = tokio::spawn(hadoop_webhdfs::serve_tls(listener, config, server()));
    let response=tokio::task::spawn_blocking(move||{
  let mut stream=client().connect_stream(TcpStream::connect(addr).unwrap()).unwrap();
  stream.write_all(b"GET /webhdfs/v1/missing?op=GETFILESTATUS&user.name=root HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").unwrap();
  let mut response=String::new();let _=stream.read_to_string(&mut response);response
 }).await.unwrap();
    assert!(response.starts_with("HTTP/1.1 403"), "{response}");
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let response=tokio::task::spawn_blocking(move||{
  let mut stream=client().connect_stream(TcpStream::connect(addr).unwrap()).unwrap();
  stream.write_all(b"GET /webhdfs/v1/missing?op=GETFILESTATUS HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").unwrap();
  let mut response=String::new();let _=stream.read_to_string(&mut response);response
 }).await.unwrap();
    assert!(response.starts_with("HTTP/1.1 404"), "{response}");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    gateway.abort();
    nn.join().unwrap();
}
