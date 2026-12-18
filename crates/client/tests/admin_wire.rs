use hadoop_client::{HdfsClient, PathTest};
use hadoop_protocol::*;
use prost::Message;
use std::{
    net::TcpListener,
    process::Command,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

#[derive(Default)]
struct State {
    safemode: bool,
    quotas: Vec<(u64, u64)>,
    empty_created: bool,
    attrs: std::collections::BTreeMap<String, XAttrProto>,
    operations: Vec<String>,
    closed_polls: u32,
}
#[test]
fn sdk_and_cli_admin_over_native_ipc() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    listener.set_nonblocking(true).unwrap();
    let state = Arc::new(Mutex::new(State::default()));
    let server_state = state.clone();
    let stop = Arc::new(AtomicBool::new(false));
    let server_stop = stop.clone();
    let worker = std::thread::spawn(move || {
        while !server_stop.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((stream, _)) => {
                    stream.set_nonblocking(false).unwrap();
                    hadoop_ipc::serve_connection(
                        stream,
                        &hadoop_ipc::ServerConfig::default(),
                        |r| {
                            let mut state = server_state.lock().unwrap();
                            let body = match r.method.as_str() {
                                "allowSnapshot" => {
                                    let p = AllowSnapshotRequestProto::decode(r.message.as_slice())
                                        .unwrap();
                                    state.operations.push(format!("allow:{}", p.snapshot_root));
                                    AllowSnapshotResponseProto {}.encode_to_vec()
                                }
                                "disallowSnapshot" => {
                                    let p =
                                        DisallowSnapshotRequestProto::decode(r.message.as_slice())
                                            .unwrap();
                                    state
                                        .operations
                                        .push(format!("disallow:{}", p.snapshot_root));
                                    DisallowSnapshotResponseProto {}.encode_to_vec()
                                }
                                "createSnapshot" => {
                                    let p =
                                        CreateSnapshotRequestProto::decode(r.message.as_slice())
                                            .unwrap();
                                    let name = p.snapshot_name.unwrap_or_else(|| "auto".into());
                                    state
                                        .operations
                                        .push(format!("create:{}:{name}", p.snapshot_root));
                                    CreateSnapshotResponseProto {
                                        snapshot_path: format!(
                                            "{}/.snapshot/{name}",
                                            p.snapshot_root
                                        ),
                                    }
                                    .encode_to_vec()
                                }
                                "renameSnapshot" => {
                                    let p =
                                        RenameSnapshotRequestProto::decode(r.message.as_slice())
                                            .unwrap();
                                    state.operations.push(format!(
                                        "rename:{}:{}:{}",
                                        p.snapshot_root, p.snapshot_old_name, p.snapshot_new_name
                                    ));
                                    RenameSnapshotResponseProto {}.encode_to_vec()
                                }
                                "deleteSnapshot" => {
                                    let p =
                                        DeleteSnapshotRequestProto::decode(r.message.as_slice())
                                            .unwrap();
                                    state.operations.push(format!(
                                        "delete:{}:{}",
                                        p.snapshot_root, p.snapshot_name
                                    ));
                                    DeleteSnapshotResponseProto {}.encode_to_vec()
                                }
                                "concat" => {
                                    let p =
                                        ConcatRequestProto::decode(r.message.as_slice()).unwrap();
                                    state.operations.push(format!(
                                        "concat:{}:{}",
                                        p.trg,
                                        p.srcs.join(",")
                                    ));
                                    ConcatResponseProto {}.encode_to_vec()
                                }
                                "truncate" => {
                                    let p =
                                        TruncateRequestProto::decode(r.message.as_slice()).unwrap();
                                    assert!(p.client_name.starts_with("DFSClient_RUST_"));
                                    state
                                        .operations
                                        .push(format!("truncate:{}:{}", p.src, p.new_length));
                                    TruncateResponseProto { result: false }.encode_to_vec()
                                }
                                "isFileClosed" => {
                                    state.closed_polls += 1;
                                    IsFileClosedResponseProto {
                                        result: state.closed_polls >= 2,
                                    }
                                    .encode_to_vec()
                                }
                                "setXAttr" => {
                                    let p =
                                        SetXAttrRequestProto::decode(r.message.as_slice()).unwrap();
                                    assert_eq!(p.flag, Some(3));
                                    let attr = p.x_attr.unwrap();
                                    state.attrs.insert(attr.name.clone(), attr);
                                    SetXAttrResponseProto {}.encode_to_vec()
                                }
                                "getXAttrs" => {
                                    let p = GetXAttrsRequestProto::decode(r.message.as_slice())
                                        .unwrap();
                                    let attrs = if p.x_attrs.is_empty() {
                                        state.attrs.values().cloned().collect()
                                    } else {
                                        p.x_attrs
                                            .iter()
                                            .map(|a| state.attrs[&a.name].clone())
                                            .collect()
                                    };
                                    GetXAttrsResponseProto { x_attrs: attrs }.encode_to_vec()
                                }
                                "removeXAttr" => {
                                    let p = RemoveXAttrRequestProto::decode(r.message.as_slice())
                                        .unwrap();
                                    assert!(state.attrs.remove(&p.x_attr.unwrap().name).is_some());
                                    RemoveXAttrResponseProto {}.encode_to_vec()
                                }
                                "create" => {
                                    let p =
                                        CreateRequestProto::decode(r.message.as_slice()).unwrap();
                                    assert_eq!(p.src, "/new-empty");
                                    assert_eq!(p.create_flag, 1);
                                    CreateResponseProto { fs: None }.encode_to_vec()
                                }
                                "complete" => {
                                    let p =
                                        CompleteRequestProto::decode(r.message.as_slice()).unwrap();
                                    assert!(p.last.is_none());
                                    state.empty_created = true;
                                    CompleteResponseProto { result: true }.encode_to_vec()
                                }
                                "setSafeMode" => {
                                    let p = SetSafeModeRequestProto::decode(r.message.as_slice())
                                        .unwrap();
                                    match p.action {
                                        1 | 4 => state.safemode = false,
                                        2 => state.safemode = true,
                                        3 => (),
                                        _ => panic!("invalid action"),
                                    };
                                    SetSafeModeResponseProto {
                                        result: state.safemode,
                                    }
                                    .encode_to_vec()
                                }
                                "setQuota" => {
                                    let p =
                                        SetQuotaRequestProto::decode(r.message.as_slice()).unwrap();
                                    state.quotas.push((p.namespace_quota, p.storagespace_quota));
                                    SetQuotaResponseProto {}.encode_to_vec()
                                }
                                "getContentSummary" => GetContentSummaryResponseProto {
                                    summary: ContentSummaryProto {
                                        directory_count: 2,
                                        file_count: 3,
                                        length: 4096,
                                        space_consumed: 12288,
                                        quota: 20,
                                        space_quota: 1_000_000,
                                        ..Default::default()
                                    },
                                }
                                .encode_to_vec(),
                                "getQuotaUsage" => GetQuotaUsageResponseProto {
                                    usage: QuotaUsageProto {
                                        file_and_directory_count: 5,
                                        quota: 20,
                                        space_consumed: 12288,
                                        space_quota: 1_000_000,
                                        ..Default::default()
                                    },
                                }
                                .encode_to_vec(),
                                "getFsStats" => GetFsStatsResponseProto {
                                    capacity: 1_000_000,
                                    used: 12288,
                                    remaining: 987712,
                                    ..Default::default()
                                }
                                .encode_to_vec(),
                                "getDatanodeReport" => {
                                    let p =
                                        GetDatanodeReportRequestProto::decode(r.message.as_slice())
                                            .unwrap();
                                    assert!((1..=6).contains(&p.r#type));
                                    GetDatanodeReportResponseProto {
                                        di: vec![DatanodeInfoProto {
                                            id: DatanodeIdProto {
                                                ip_addr: "127.0.0.1".into(),
                                                host_name: "test-dn".into(),
                                                xfer_port: 9866,
                                                ..Default::default()
                                            },
                                            ..Default::default()
                                        }],
                                    }
                                    .encode_to_vec()
                                }
                                "getFileInfo" => {
                                    let p = GetFileInfoRequestProto::decode(r.message.as_slice())
                                        .unwrap();
                                    GetFileInfoResponseProto {
                                        fs: if p.src == "/missing"
                                            || (p.src == "/new-empty" && !state.empty_created)
                                        {
                                            None
                                        } else {
                                            Some(HdfsFileStatusProto {
                                                file_type: 2,
                                                length: 0,
                                                ..Default::default()
                                            })
                                        },
                                    }
                                    .encode_to_vec()
                                }
                                "getListing" => GetListingResponseProto {
                                    dir_list: Some(DirectoryListingProto {
                                        partial_listing: vec![],
                                        remaining_entries: 0,
                                    }),
                                }
                                .encode_to_vec(),
                                _ => panic!("unexpected method: {}", r.method),
                            };
                            Ok(body)
                        },
                    )
                    .unwrap();
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(1))
                }
                Err(e) => panic!("{e}"),
            }
        }
    });
    let mut client = HdfsClient::connect(addr, "alice").unwrap();
    assert!(
        client
            .safe_mode(SafeModeActionProto::SafemodeEnter)
            .unwrap()
    );
    assert!(
        !client
            .safe_mode(SafeModeActionProto::SafemodeLeave)
            .unwrap()
    );
    client.set_quota("/", Some(20), None).unwrap();
    client.set_quota("/", None, Some(-1)).unwrap();
    assert_eq!(client.quota_usage("/").unwrap().file_and_directory_count, 5);
    assert_eq!(client.content_summary("/").unwrap().length, 4096);
    assert!(client.test("/empty", PathTest::ZeroLength).unwrap());
    assert!(!client.test("/missing", PathTest::Exists).unwrap());
    client.touchz("/empty").unwrap();
    assert_eq!(
        client
            .datanode_report(DatanodeReportTypeProto::Live)
            .unwrap()
            .len(),
        1
    );
    drop(client);
    let run = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_hdfs"))
            .args(["-fs", &addr.to_string(), "-user", "alice"])
            .args(args)
            .output()
            .unwrap()
    };
    let output = run(&["dfsadmin", "-safemode", "enter"]);
    assert!(output.status.success());
    assert!(String::from_utf8_lossy(&output.stdout).contains("Safe mode is ON"));
    let output = run(&["dfsadmin", "-report", "-live"]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("test-dn"));
    assert!(
        run(&["dfsadmin", "-setSpaceQuota", "2g", "/"])
            .status
            .success()
    );
    assert!(run(&["dfsadmin", "-clrQuota", "/"]).status.success());
    assert!(run(&["dfsadmin", "-getQuotaUsage", "/"]).status.success());
    let output = run(&["dfs", "-count", "-q", "/"]);
    assert!(output.status.success());
    assert!(String::from_utf8_lossy(&output.stdout).contains("2 3 4096 /"));
    let output = run(&["dfs", "-du", "-s", "-h", "/"]);
    assert!(output.status.success());
    assert!(String::from_utf8_lossy(&output.stdout).contains("4.0 K 12.0 K /"));
    let output = run(&["dfs", "-test", "-e", "/missing"]);
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    assert!(output.stderr.is_empty());
    assert!(run(&["dfs", "-touchz", "/empty"]).status.success());
    assert!(run(&["dfs", "-touchz", "/new-empty"]).status.success());
    assert!(state.lock().unwrap().empty_created);
    assert!(
        run(&[
            "dfs",
            "-setfattr",
            "-n",
            "user.binary",
            "-v",
            "0x00ff01",
            "/empty"
        ])
        .status
        .success()
    );
    let output = run(&[
        "dfs",
        "-getfattr",
        "-n",
        "user.binary",
        "-e",
        "hex",
        "/empty",
    ]);
    assert!(output.status.success());
    assert!(String::from_utf8_lossy(&output.stdout).contains("user.binary=0x00ff01"));
    assert!(
        run(&["dfs", "-setfattr", "-x", "user.binary", "/empty"])
            .status
            .success()
    );
    assert!(
        run(&["dfsadmin", "-allowSnapshot", "/snap"])
            .status
            .success()
    );
    let output = run(&["dfs", "-createSnapshot", "/snap", "s1"]);
    assert!(output.status.success());
    assert!(String::from_utf8_lossy(&output.stdout).contains("/snap/.snapshot/s1"));
    assert!(
        run(&["dfs", "-renameSnapshot", "/snap", "s1", "s2"])
            .status
            .success()
    );
    assert!(
        run(&["dfs", "-deleteSnapshot", "/snap", "s2"])
            .status
            .success()
    );
    assert!(
        run(&["dfsadmin", "-disallowSnapshot", "/snap"])
            .status
            .success()
    );
    assert!(
        run(&["dfs", "-concat", "/target", "/source1", "/source2"])
            .status
            .success()
    );
    let output = run(&["dfs", "-truncate", "-w", "512", "/target"]);
    assert!(output.status.success());
    assert!(String::from_utf8_lossy(&output.stdout).contains("Truncated /target to 512 bytes"));
    let state = state.lock().unwrap();
    assert_eq!(
        state.operations,
        [
            "allow:/snap",
            "create:/snap:s1",
            "rename:/snap:s1:s2",
            "delete:/snap:s2",
            "disallow:/snap",
            "concat:/target:/source1,/source2",
            "truncate:/target:512"
        ]
    );
    assert_eq!(
        state.quotas,
        [
            (20, i64::MAX as u64),
            (i64::MAX as u64, u64::MAX),
            (i64::MAX as u64, 2 * 1024 * 1024 * 1024),
            (u64::MAX, i64::MAX as u64)
        ]
    );
    drop(state);
    stop.store(true, Ordering::Relaxed);
    worker.join().unwrap();
}
