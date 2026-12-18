use hadoop_datanode::{BlockStore, transfer};
use hadoop_ipc::{RpcError, ServerConfig, serve_connection};
use hadoop_protocol::*;
use hadoop_webhdfs::{Config, router};
use prost::Message;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    io::{Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

struct Http {
    status: u16,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}
impl Http {
    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).unwrap()
    }
}
async fn http(addr: SocketAddr, method: &str, target: &str, body: &[u8]) -> Http {
    let (method, target, body) = (method.to_owned(), target.to_owned(), body.to_vec());
    tokio::task::spawn_blocking(move || {
        let mut stream=TcpStream::connect(addr).unwrap(); stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        write!(stream,"{method} {target} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nContent-Type: application/octet-stream\r\nContent-Length: {}\r\n\r\n",body.len()).unwrap();
        stream.write_all(&body).unwrap(); let mut raw=vec![]; stream.read_to_end(&mut raw).unwrap();
        let end=raw.windows(4).position(|s|s==b"\r\n\r\n").unwrap(); let header=std::str::from_utf8(&raw[..end]).unwrap(); let mut lines=header.split("\r\n");
        let status=lines.next().unwrap().split_whitespace().nth(1).unwrap().parse().unwrap();
        let headers=lines.map(|line|{let(k,v)=line.split_once(':').unwrap();(k.to_ascii_lowercase(),v.trim().to_string())}).collect();
        Http{status,headers,body:raw[end+4..].to_vec()}
    }).await.unwrap()
}
fn target(response: &Http) -> String {
    response.headers["location"]
        .parse::<axum::http::Uri>()
        .unwrap()
        .path_and_query()
        .unwrap()
        .to_string()
}

#[derive(Default)]
struct Metadata {
    blocks: Vec<LocatedBlockProto>,
    create_calls: usize,
    permission: u32,
    path: String,
}
fn status(metadata: &Metadata) -> HdfsFileStatusProto {
    HdfsFileStatusProto {
        file_type: 2,
        path: b"file".to_vec(),
        length: metadata
            .blocks
            .iter()
            .map(|b| b.b.num_bytes.unwrap_or(0))
            .sum(),
        permission: FsPermissionProto {
            perm: metadata.permission,
        },
        owner: "alice".into(),
        group: "users".into(),
        file_id: Some(42),
        block_replication: Some(1),
        blocksize: Some(512),
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_phase_http_through_ipc_and_datanode() {
    let stop = Arc::new(AtomicBool::new(false));
    let root = std::env::temp_dir().join(format!(
        "webhdfs-wire-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let store = BlockStore::open(&root, 512).unwrap();
    let dn = TcpListener::bind("127.0.0.1:0").unwrap();
    let dn_addr = dn.local_addr().unwrap();
    dn.set_nonblocking(true).unwrap();
    let dn_stop = stop.clone();
    let dn_worker = std::thread::spawn(move || {
        while !dn_stop.load(Ordering::Relaxed) {
            match dn.accept() {
                Ok((mut stream, _)) => {
                    stream.set_nonblocking(false).unwrap();
                    transfer::handle_connection(&store, &mut stream).unwrap();
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(1))
                }
                Err(e) => panic!("{e}"),
            }
        }
    });
    let nn = TcpListener::bind("127.0.0.1:0").unwrap();
    let nn_addr = nn.local_addr().unwrap();
    nn.set_nonblocking(true).unwrap();
    let metadata = Arc::new(Mutex::new(Metadata::default()));
    let nn_metadata = metadata.clone();
    let nn_stop = stop.clone();
    let nn_worker = std::thread::spawn(move || {
        while !nn_stop.load(Ordering::Relaxed) {
            match nn.accept() {
                Ok((stream, _)) => {
                    stream.set_nonblocking(false).unwrap();
                    serve_connection(stream, &ServerConfig::default(), |r| {
                        assert_eq!(r.user.as_deref(), Some("alice"));
                        let mut m = nn_metadata.lock().unwrap();
                        let body = match r.method.as_str() {
                            "mkdirs" => {
                                let p = MkdirsRequestProto::decode(r.message.as_slice()).unwrap();
                                assert!(p.create_parent);
                                MkdirsResponseProto { result: true }.encode_to_vec()
                            }
                            "create" => {
                                let p = CreateRequestProto::decode(r.message.as_slice()).unwrap();
                                assert_eq!(p.create_flag, 1);
                                m.create_calls += 1;
                                m.permission = p.masked.perm;
                                m.path = p.src;
                                CreateResponseProto {
                                    fs: Some(status(&m)),
                                }
                                .encode_to_vec()
                            }
                            "addBlock" => {
                                let p = AddBlockRequestProto::decode(r.message.as_slice()).unwrap();
                                if let Some(previous) = p.previous {
                                    m.blocks.last_mut().unwrap().b = previous;
                                }
                                let block = LocatedBlockProto {
                                    b: ExtendedBlockProto {
                                        pool_id: "BP-http".into(),
                                        block_id: m.blocks.len() as u64 + 1,
                                        generation_stamp: 1,
                                        num_bytes: Some(0),
                                    },
                                    offset: m.blocks.len() as u64 * 512,
                                    locs: vec![DatanodeInfoProto {
                                        id: DatanodeIdProto {
                                            ip_addr: dn_addr.ip().to_string(),
                                            xfer_port: dn_addr.port() as u32,
                                            ..Default::default()
                                        },
                                        ..Default::default()
                                    }],
                                    ..Default::default()
                                };
                                m.blocks.push(block.clone());
                                AddBlockResponseProto { block }.encode_to_vec()
                            }
                            "complete" => {
                                let p = CompleteRequestProto::decode(r.message.as_slice()).unwrap();
                                if let Some(last) = p.last {
                                    m.blocks.last_mut().unwrap().b = last;
                                }
                                CompleteResponseProto { result: true }.encode_to_vec()
                            }
                            "getFileInfo" => {
                                let p =
                                    GetFileInfoRequestProto::decode(r.message.as_slice()).unwrap();
                                GetFileInfoResponseProto {
                                    fs: if p.src.ends_with("missing") {
                                        None
                                    } else {
                                        Some(status(&m))
                                    },
                                }
                                .encode_to_vec()
                            }
                            "getBlockLocations" => GetBlockLocationsResponseProto {
                                locations: Some(LocatedBlocksProto {
                                    file_length: status(&m).length,
                                    blocks: m.blocks.clone(),
                                    is_last_block_complete: true,
                                    ..Default::default()
                                }),
                            }
                            .encode_to_vec(),
                            "getListing" => GetListingResponseProto {
                                dir_list: Some(DirectoryListingProto {
                                    partial_listing: vec![status(&m)],
                                    remaining_entries: 0,
                                }),
                            }
                            .encode_to_vec(),
                            "getContentSummary" => GetContentSummaryResponseProto {
                                summary: ContentSummaryProto {
                                    length: status(&m).length,
                                    file_count: 1,
                                    directory_count: 0,
                                    quota: u64::MAX,
                                    space_quota: u64::MAX,
                                    ..Default::default()
                                },
                            }
                            .encode_to_vec(),
                            "setPermission" => {
                                let p = SetPermissionRequestProto::decode(r.message.as_slice())
                                    .unwrap();
                                m.permission = p.permission.perm;
                                SetPermissionResponseProto {}.encode_to_vec()
                            }
                            "rename" => RenameResponseProto { result: true }.encode_to_vec(),
                            "delete" => DeleteResponseProto { result: true }.encode_to_vec(),
                            name => return Err(RpcError::no_such_method(name)),
                        };
                        Ok(body)
                    })
                    .unwrap();
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(1))
                }
                Err(e) => panic!("{e}"),
            }
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let config = Config {
        namenode: nn_addr.to_string(),
        max_payload_bytes: 2048,
        ..Default::default()
    };
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let gateway = tokio::spawn(async move {
        axum::serve(listener, router(config))
            .with_graceful_shutdown(async {
                let _ = rx.await;
            })
            .await
            .unwrap();
    });
    let url = "/webhdfs/v1/file%20name?user.name=alice";
    let r = http(addr, "PUT", &format!("{url}&op=MKDIRS"), &[]).await;
    assert_eq!(r.status, 200);
    assert_eq!(r.json(), json!({"boolean":true}));
    let first = http(
        addr,
        "PUT",
        &format!("{url}&op=CREATE&blocksize=512&replication=1"),
        &[],
    )
    .await;
    assert_eq!(first.status, 307);
    assert_eq!(metadata.lock().unwrap().create_calls, 0);
    let data: Vec<u8> = (0..1400).map(|n| (n % 251) as u8).collect();
    let created = http(addr, "PUT", &target(&first), &data).await;
    assert_eq!(created.status, 201);
    assert_eq!(metadata.lock().unwrap().path, "/file name");
    assert_eq!(http(addr, "PUT", &target(&first), &data).await.status, 400);
    let open = http(
        addr,
        "GET",
        &format!("{url}&op=OPEN&offset=500&length=20"),
        &[],
    )
    .await;
    assert_eq!(open.status, 307);
    let contents = http(addr, "GET", &target(&open), &[]).await;
    assert_eq!(contents.status, 200);
    assert_eq!(contents.body, data[500..520]);
    let r = http(addr, "GET", &format!("{url}&op=GETFILESTATUS"), &[]).await;
    assert_eq!(r.json()["FileStatus"]["length"], 1400);
    assert_eq!(r.json()["FileStatus"]["pathSuffix"], "");
    let r = http(addr, "GET", &format!("{url}&op=LISTSTATUS"), &[]).await;
    assert_eq!(r.json()["FileStatuses"]["FileStatus"][0]["owner"], "alice");
    let r = http(addr, "GET", &format!("{url}&op=GETCONTENTSUMMARY"), &[]).await;
    assert_eq!(r.json()["ContentSummary"]["quota"], -1);
    let r = http(
        addr,
        "PUT",
        &format!("{url}&op=SETPERMISSION&permission=750"),
        &[],
    )
    .await;
    assert_eq!(r.status, 200);
    assert_eq!(metadata.lock().unwrap().permission, 0o750);
    assert_eq!(
        http(
            addr,
            "PUT",
            &format!("{url}&op=RENAME&destination=%2Fother"),
            &[]
        )
        .await
        .json()["boolean"],
        true
    );
    assert_eq!(
        http(
            addr,
            "DELETE",
            &format!("{url}&op=DELETE&recursive=true"),
            &[]
        )
        .await
        .json()["boolean"],
        true
    );
    let r = http(
        addr,
        "GET",
        "/webhdfs/v1/missing?op=GETFILESTATUS&user.name=alice",
        &[],
    )
    .await;
    assert_eq!(r.status, 404);
    assert_eq!(
        r.json()["RemoteException"]["exception"],
        "FileNotFoundException"
    );
    let first = http(addr, "PUT", &format!("{url}&op=CREATE"), &[]).await;
    let r = http(addr, "PUT", &target(&first), &vec![0; 2049]).await;
    assert_eq!(r.status, 413);
    assert!(r.json().get("RemoteException").is_some());
    let r = http(addr, "GET", &format!("{url}&op=MKDIRS"), &[]).await;
    assert_eq!(r.status, 405);
    assert_eq!(r.headers["allow"], "PUT");
    let r = http(addr, "GET", &format!("{url}&op=OPEN&noredirect=true"), &[]).await;
    assert_eq!(r.status, 200);
    assert!(
        r.json()["Location"]
            .as_str()
            .unwrap()
            .contains("gateway_token=")
    );
    tx.send(()).unwrap();
    gateway.await.unwrap();
    stop.store(true, Ordering::Relaxed);
    nn_worker.join().unwrap();
    dn_worker.join().unwrap();
    std::fs::remove_dir_all(root).unwrap();
}
