//! No protocol mocks: HTTP -> gateway SDK -> native NameNode -> native DataNodes.
use hadoop_datanode::{BlockStore, transfer};
use hadoop_namenode::NameNode;
use hadoop_webhdfs::{Config, router};
use serde_json::Value;
use std::{
    collections::HashMap,
    io::{Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread::JoinHandle,
    time::Duration,
};

struct NativeCluster {
    namenode_address: SocketAddr,
    stop: Arc<AtomicBool>,
    workers: Vec<JoinHandle<()>>,
    namenode: Option<Arc<NameNode>>,
    stores: Vec<BlockStore>,
    _directory: tempfile::TempDir,
}
impl NativeCluster {
    fn start() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let mut workers = Vec::new();
        let mut stores = Vec::new();
        let mut targets = Vec::new();
        for index in 0..3 {
            let store =
                BlockStore::open(directory.path().join(format!("dn-{index}")), 512).unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            targets.push(listener.local_addr().unwrap());
            stores.push(store.clone());
            let stop = stop.clone();
            listener.set_nonblocking(true).unwrap();
            workers.push(std::thread::spawn(move || {
                while !stop.load(Ordering::Acquire) {
                    match listener.accept() {
                        Ok((mut stream, _)) => {
                            // Winsock may inherit the listener's nonblocking setting.
                            stream.set_nonblocking(false).unwrap();
                            transfer::handle_connection(&store, &mut stream).unwrap();
                        }
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                            std::thread::sleep(Duration::from_millis(1));
                        }
                        Err(error) => panic!("DataNode accept failed: {error}"),
                    }
                }
            }));
        }
        let namenode = Arc::new(NameNode::open(directory.path().join("nn"), targets).unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let namenode_address = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let server = namenode.clone();
        let server_stop = stop.clone();
        workers.push(std::thread::spawn(move || {
            while !server_stop.load(Ordering::Acquire) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        stream.set_nonblocking(false).unwrap();
                        hadoop_ipc::serve_connection(stream, &Default::default(), |request| {
                            server.handle(request)
                        })
                        .unwrap();
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    Err(error) => panic!("NameNode accept failed: {error}"),
                }
            }
        }));
        Self {
            namenode_address,
            stop,
            workers,
            namenode: Some(namenode),
            stores,
            _directory: directory,
        }
    }
}
impl Drop for NativeCluster {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        for worker in self.workers.drain(..) {
            let result = worker.join();
            if !std::thread::panicking() {
                result.expect("native backend worker failed");
            }
        }
        self.namenode.take();
    }
}

struct Http {
    status: u16,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}
impl Http {
    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).unwrap_or_else(|error| {
            panic!(
                "HTTP {} body is not JSON: {error}: {}",
                self.status,
                String::from_utf8_lossy(&self.body)
            )
        })
    }
    fn redirect_target(&self) -> String {
        assert_eq!(self.status, 307, "{}", String::from_utf8_lossy(&self.body));
        self.headers["location"]
            .parse::<axum::http::Uri>()
            .unwrap()
            .path_and_query()
            .unwrap()
            .to_string()
    }
    fn assert_status(&self, expected: u16) {
        assert_eq!(
            self.status,
            expected,
            "{}",
            String::from_utf8_lossy(&self.body)
        );
    }
}
async fn http(address: SocketAddr, method: &str, target: &str, body: &[u8]) -> Http {
    let method = method.to_owned();
    let target = target.to_owned();
    let body = body.to_vec();
    tokio::task::spawn_blocking(move || {
        let mut stream = TcpStream::connect(address).unwrap();
        stream.set_read_timeout(Some(Duration::from_secs(15))).unwrap();
        stream.set_write_timeout(Some(Duration::from_secs(15))).unwrap();
        write!(stream, "{method} {target} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nContent-Type: application/octet-stream\r\nContent-Length: {}\r\n\r\n", body.len()).unwrap();
        stream.write_all(&body).unwrap();
        let mut response = Vec::new();
        stream.read_to_end(&mut response).unwrap();
        let separator = response.windows(4).position(|bytes| bytes == b"\r\n\r\n").unwrap();
        let header = std::str::from_utf8(&response[..separator]).unwrap();
        let mut lines = header.split("\r\n");
        let status = lines.next().unwrap().split_whitespace().nth(1).unwrap().parse().unwrap();
        let headers: HashMap<_, _> = lines.map(|line| {
            let (name, value) = line.split_once(':').unwrap();
            (name.to_ascii_lowercase(), value.trim().to_owned())
        }).collect();
        assert!(!headers.contains_key("transfer-encoding"), "fixed-size test responses should carry Content-Length");
        let body = response[separator + 4..].to_vec();
        if let Some(length) = headers.get("content-length") { assert_eq!(body.len(), length.parse::<usize>().unwrap()); }
        Http { status, headers, body }
    }).await.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_cluster_two_phase_ranges_permissions_and_delete_failures() {
    let cluster = NativeCluster::start();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let config = Config {
        namenode: cluster.namenode_address.to_string(),
        ..Default::default()
    };
    let (shutdown, stopped) = tokio::sync::oneshot::channel::<()>();
    let gateway = tokio::spawn(async move {
        axum::serve(listener, router(config))
            .with_graceful_shutdown(async {
                let _ = stopped.await;
            })
            .await
            .unwrap();
    });

    http(
        address,
        "PUT",
        "/webhdfs/v1/private?op=MKDIRS&permission=700&user.name=hdfs",
        &[],
    )
    .await
    .assert_status(200);
    http(
        address,
        "PUT",
        "/webhdfs/v1/private?op=SETOWNER&owner=alice&user.name=hdfs",
        &[],
    )
    .await
    .assert_status(200);
    let file = "/webhdfs/v1/private/file%20with%20spaces";
    let first = http(
        address,
        "PUT",
        &format!("{file}?op=CREATE&user.name=alice&permission=600&blocksize=4096&replication=3"),
        &[],
    )
    .await;
    first.assert_status(307);
    // Phase one allocates a redirect, never an inode or any DataNode blocks.
    http(
        address,
        "GET",
        &format!("{file}?op=GETFILESTATUS&user.name=alice"),
        &[],
    )
    .await
    .assert_status(404);
    for store in &cluster.stores {
        assert!(store.inventory().unwrap().is_empty());
    }
    let data: Vec<u8> = (0..10_007).map(|index| (index % 251) as u8).collect();
    http(address, "PUT", &first.redirect_target(), &data)
        .await
        .assert_status(201);
    let status = http(
        address,
        "GET",
        &format!("{file}?op=GETFILESTATUS&user.name=alice"),
        &[],
    )
    .await;
    status.assert_status(200);
    assert_eq!(status.json()["FileStatus"]["length"], data.len());
    assert_eq!(status.json()["FileStatus"]["owner"], "alice");
    assert_eq!(status.json()["FileStatus"]["permission"], "600");
    assert_eq!(status.json()["FileStatus"]["replication"], 3);

    // Every real replica contains three independently checksummed finalized blocks.
    for store in &cluster.stores {
        let mut blocks = store.inventory().unwrap();
        blocks.sort_by_key(|block| block.id.block_id);
        assert_eq!(blocks.len(), 3);
        assert_eq!(
            blocks.iter().map(|block| block.len).collect::<Vec<_>>(),
            [4096, 4096, 1815]
        );
        let mut replica = Vec::new();
        for block in blocks {
            assert!(!block.corrupt);
            replica.extend(store.read_block(&block.id).unwrap());
        }
        assert_eq!(replica, data);
    }
    // This range crosses a real 4096-byte block boundary with a checksum offset.
    let first = http(
        address,
        "GET",
        &format!("{file}?op=OPEN&user.name=alice&offset=4090&length=37"),
        &[],
    )
    .await;
    let range = http(address, "GET", &first.redirect_target(), &[]).await;
    range.assert_status(200);
    assert_eq!(range.body, data[4090..4127]);
    assert_eq!(range.headers["content-type"], "application/octet-stream");
    let first = http(
        address,
        "GET",
        &format!("{file}?op=OPEN&user.name=alice"),
        &[],
    )
    .await;
    let full = http(address, "GET", &first.redirect_target(), &[]).await;
    full.assert_status(200);
    assert_eq!(full.body, data);

    // The gateway must preserve the real NameNode's permission error in phase two.
    let first = http(
        address,
        "GET",
        &format!("{file}?op=OPEN&user.name=bob"),
        &[],
    )
    .await;
    let denied = http(address, "GET", &first.redirect_target(), &[]).await;
    denied.assert_status(403);
    assert_eq!(
        denied.json()["RemoteException"]["javaClassName"],
        "org.apache.hadoop.security.AccessControlException"
    );
    let denied = http(
        address,
        "DELETE",
        &format!("{file}?op=DELETE&user.name=bob"),
        &[],
    )
    .await;
    denied.assert_status(403);
    assert_eq!(
        denied.json()["RemoteException"]["exception"],
        "AccessControlException"
    );
    let nonempty = http(
        address,
        "DELETE",
        "/webhdfs/v1/private?op=DELETE&recursive=false&user.name=hdfs",
        &[],
    )
    .await;
    nonempty.assert_status(403);
    assert_eq!(
        nonempty.json()["RemoteException"]["javaClassName"],
        "org.apache.hadoop.fs.PathIsNotEmptyDirectoryException"
    );
    // Failed deletions must leave namespace entries and data intact.
    http(
        address,
        "GET",
        &format!("{file}?op=GETFILESTATUS&user.name=alice"),
        &[],
    )
    .await
    .assert_status(200);
    let first = http(
        address,
        "GET",
        &format!("{file}?op=OPEN&user.name=alice&offset=8190&length=30"),
        &[],
    )
    .await;
    let range = http(address, "GET", &first.redirect_target(), &[]).await;
    range.assert_status(200);
    assert_eq!(range.body, data[8190..8220]);
    let deleted = http(
        address,
        "DELETE",
        &format!("{file}?op=DELETE&user.name=alice"),
        &[],
    )
    .await;
    deleted.assert_status(200);
    assert_eq!(deleted.json()["boolean"], true);
    http(
        address,
        "GET",
        &format!("{file}?op=GETFILESTATUS&user.name=alice"),
        &[],
    )
    .await
    .assert_status(404);

    shutdown.send(()).unwrap();
    gateway.await.unwrap();
    drop(cluster);
}
