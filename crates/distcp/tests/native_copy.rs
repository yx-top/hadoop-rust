use hadoop_client::{HdfsClient, WriteOptions};
use hadoop_datanode::{BlockStore, transfer};
use hadoop_distcp::{CopyOptions, HdfsLocation, copy};
use hadoop_namenode::NameNode;
use std::{
    net::{SocketAddr, TcpListener},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread::JoinHandle,
    time::Duration,
};

struct Cluster {
    address: SocketAddr,
    stop: Arc<AtomicBool>,
    dn_stop: Arc<AtomicBool>,
    nn_thread: Option<JoinHandle<()>>,
    dn_thread: Option<JoinHandle<()>>,
    connections: Arc<Mutex<Vec<JoinHandle<()>>>>,
    node: Option<Arc<NameNode>>,
    _store: BlockStore,
    _root: tempfile::TempDir,
}
impl Cluster {
    fn start() -> Self {
        let root = tempfile::tempdir().unwrap();
        let store = BlockStore::open(root.path().join("dn"), 512).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let target = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let dn_stop = Arc::new(AtomicBool::new(false));
        let stop_dn = dn_stop.clone();
        let dn_store = store.clone();
        let dn_thread = std::thread::spawn(move || {
            while !stop_dn.load(Ordering::Acquire) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        stream.set_nonblocking(false).unwrap();
                        transfer::handle_connection(&dn_store, &mut stream).unwrap();
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(1))
                    }
                    Err(e) => panic!("{e}"),
                }
            }
        });
        let node = Arc::new(NameNode::open(root.path().join("nn"), vec![target]).unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let nn_stop = stop.clone();
        let nn = node.clone();
        let connections: Arc<Mutex<Vec<JoinHandle<()>>>> = Arc::default();
        let active = connections.clone();
        let nn_thread = std::thread::spawn(move || {
            while !nn_stop.load(Ordering::Acquire) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        stream.set_nonblocking(false).unwrap();
                        let node = nn.clone();
                        let worker = std::thread::spawn(move || {
                            hadoop_ipc::serve_connection(stream, &Default::default(), |r| {
                                node.handle(r)
                            })
                            .unwrap();
                        });
                        active.lock().unwrap().push(worker);
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(1))
                    }
                    Err(e) => panic!("{e}"),
                }
            }
        });
        Self {
            address,
            stop,
            dn_stop,
            nn_thread: Some(nn_thread),
            dn_thread: Some(dn_thread),
            connections,
            node: Some(node),
            _store: store,
            _root: root,
        }
    }
    fn client(&self) -> HdfsClient {
        HdfsClient::connect(self.address, "hdfs").unwrap()
    }
    fn location(&self, path: &str) -> HdfsLocation {
        HdfsLocation::parse(&format!("hdfs://{}{path}", self.address)).unwrap()
    }
    fn stop_datanode(&mut self) {
        self.dn_stop.store(true, Ordering::Release);
        if let Some(worker) = self.dn_thread.take() {
            worker.join().unwrap();
        }
    }
}
impl Drop for Cluster {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.stop_datanode();
        if let Some(worker) = self.nn_thread.take() {
            let result = worker.join();
            if !std::thread::panicking() {
                result.unwrap();
            }
        }
        for worker in self.connections.lock().unwrap().drain(..) {
            let result = worker.join();
            if !std::thread::panicking() {
                result.unwrap();
            }
        }
        self.node.take();
    }
}
fn write(client: &mut HdfsClient, path: &str, data: &[u8]) {
    client
        .put(
            path,
            &mut &*data,
            &WriteOptions {
                block_size: 1024,
                replication: 1,
                ..Default::default()
            },
        )
        .unwrap();
}
fn read(client: &mut HdfsClient, path: &str) -> Vec<u8> {
    let mut out = Vec::new();
    client.get(path, &mut out).unwrap();
    out
}
fn options(spool: &tempfile::TempDir) -> CopyOptions {
    CopyOptions {
        replication: 1,
        block_size: 1024,
        max_temp_bytes: 16 * 1024,
        spool_dir: Some(spool.path().into()),
        ..Default::default()
    }
}

#[test]
fn recursive_sha_verified_copy_and_cli_use_real_clusters() {
    let source = Cluster::start();
    let target = Cluster::start();
    let spool = tempfile::tempdir().unwrap();
    let options = options(&spool);
    let a: Vec<u8> = (0..2507).map(|n| (n % 251) as u8).collect();
    let b: Vec<u8> = (0..6000).map(|n| (n % 113) as u8).collect();
    {
        let mut client = source.client();
        client.mkdirs("/source/nested", true).unwrap();
        client.mkdirs("/source/empty-dir", true).unwrap();
        write(&mut client, "/source/a.bin", &a);
        write(&mut client, "/source/nested/b.bin", &b);
        write(&mut client, "/source/nested/empty", &[]);
    }
    let report = copy(
        &source.location("/source"),
        &target.location("/copied"),
        &options,
    )
    .unwrap();
    assert_eq!(
        (report.files, report.directories, report.bytes),
        (3, 3, 8507)
    );
    {
        let mut client = target.client();
        assert_eq!(read(&mut client, "/copied/a.bin"), a);
        assert_eq!(read(&mut client, "/copied/nested/b.bin"), b);
        assert!(read(&mut client, "/copied/nested/empty").is_empty());
        assert_eq!(client.stat("/copied/empty-dir").unwrap().file_type, 1);
        assert!(
            !client
                .list("/")
                .unwrap()
                .iter()
                .any(|s| s.path.starts_with(b".distcp"))
        );
    }
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_distcp"))
        .args([
            "--user",
            "hdfs",
            "--replication",
            "1",
            "--block-size",
            "1024",
            "--spool-dir",
            spool.path().to_str().unwrap(),
            &format!("hdfs://{}/source/a.bin", source.address),
            &format!("hdfs://{}/single", target.address),
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("SHA256 verified"));
    {
        let mut client = target.client();
        assert_eq!(read(&mut client, "/single"), a);
    }
    assert_eq!(std::fs::read_dir(spool.path()).unwrap().count(), 0);
}

#[test]
fn failures_preserve_existing_files_and_remove_only_owned_staging() {
    let source = Cluster::start();
    let mut target = Cluster::start();
    let spool = tempfile::tempdir().unwrap();
    let options = options(&spool);
    {
        let mut client = source.client();
        client.mkdirs("/source", true).unwrap();
        write(&mut client, "/source/data", &[7; 2500]);
    }
    {
        let mut client = target.client();
        write(&mut client, "/precious", b"never overwrite or delete this");
    }
    let error = copy(
        &source.location("/source/data"),
        &target.location("/precious"),
        &options,
    )
    .unwrap_err();
    assert!(error.to_string().contains("already exists"));
    assert!(
        copy(
            &source.location("/source"),
            &source.location("/source/nested-copy"),
            &options
        )
        .unwrap_err()
        .to_string()
        .contains("nested")
    );
    let tiny = CopyOptions {
        max_temp_bytes: 100,
        ..options.clone()
    };
    assert!(
        copy(
            &source.location("/source"),
            &target.location("/too-large"),
            &tiny
        )
        .is_err()
    );
    target.stop_datanode();
    // The real destination pipeline now refuses connections after create/addBlock.
    assert!(
        copy(
            &source.location("/source"),
            &target.location("/failed-copy"),
            &options
        )
        .is_err()
    );
    {
        let mut client = target.client();
        let entries = client.list("/").unwrap();
        assert_eq!(
            entries.iter().map(|s| s.path.clone()).collect::<Vec<_>>(),
            [b"precious".to_vec()]
        );
        assert_eq!(client.stat("/precious").unwrap().length, 30);
    }
    let inventory = target._store.inventory().unwrap();
    assert_eq!(inventory.len(), 1);
    assert_eq!(
        target._store.read_block(&inventory[0].id).unwrap(),
        b"never overwrite or delete this"
    );
    // Source remains readable, and the bounded local spool is removed on failure.
    {
        let mut client = source.client();
        assert_eq!(read(&mut client, "/source/data"), [7; 2500]);
    }
    assert_eq!(std::fs::read_dir(spool.path()).unwrap().count(), 0);
}
