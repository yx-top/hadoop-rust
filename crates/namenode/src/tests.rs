use super::*;
use hadoop_client::{HdfsClient, WriteOptions};
use hadoop_datanode::{BlockStore, transfer};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, Ordering};
use tempfile::tempdir;

fn req(method: &str, msg: impl Message) -> Request {
    Request {
        protocol: CLIENT_PROTOCOL.into(),
        protocol_version: 1,
        method: method.into(),
        user: Some("hdfs".into()),
        real_user: None,
        client_id: vec![11; 16],
        call_id: 7,
        retry_count: -1,
        message: msg.encode_to_vec(),
    }
}
fn mkdir(path: &str) -> Request {
    req(
        "mkdirs",
        MkdirsRequestProto {
            src: path.into(),
            masked: FsPermissionProto { perm: 0o755 },
            create_parent: true,
            unmasked: None,
        },
    )
}
#[test]
fn restart_retry_and_permission_failure() {
    let dir = tempdir().unwrap();
    let targets = vec!["127.0.0.1:9866".parse().unwrap()];
    let n = NameNode::open(dir.path(), targets.clone()).unwrap();
    n.handle(mkdir("/a/x")).unwrap();
    let mut f = mkdir("/not-allowed");
    f.user = Some("alice".into());
    assert_eq!(
        n.handle(f.clone()).unwrap_err().class_name,
        namespace::DENIED
    );
    f.user = None;
    assert_eq!(n.handle(f).unwrap_err().class_name, namespace::DENIED);
    let mut op = req(
        "rename2",
        Rename2RequestProto {
            src: "/a".into(),
            dst: "/b".into(),
            ..Default::default()
        },
    );
    op.retry_count = 0;
    let first = n.handle(op.clone()).unwrap();
    let pool = n.registry.namespace().block_pool_id.clone();
    assert!(NameNode::open(dir.path(), targets.clone()).is_err());
    drop(n);
    let n = NameNode::open(dir.path(), targets).unwrap();
    assert_eq!(pool, n.registry.namespace().block_pool_id);
    op.retry_count = 1;
    assert_eq!(n.handle(op).unwrap(), first);
    let s = n.state.lock().unwrap();
    assert_eq!(s.txid, 2);
    assert!(s.files.contains_key("/b/x"));
    assert!(!s.files.contains_key("/a/x"));
}

#[test]
fn quota_rollback_and_safe_mode() {
    let dir = tempdir().unwrap();
    let n = NameNode::open(dir.path(), vec!["127.0.0.1:1".parse().unwrap()]).unwrap();
    n.handle(mkdir("/tenant")).unwrap();
    n.handle(req(
        "setQuota",
        SetQuotaRequestProto {
            path: "/tenant".into(),
            namespace_quota: 2,
            storagespace_quota: u64::MAX,
            storage_type: None,
        },
    ))
    .unwrap();
    assert!(
        n.handle(mkdir("/tenant/a/b"))
            .unwrap_err()
            .class_name
            .contains("NSQuota")
    );
    assert!(!n.state.lock().unwrap().files.contains_key("/tenant/a"));
    n.handle(mkdir("/tenant/a")).unwrap();
    let safe = |action| {
        req(
            "setSafeMode",
            SetSafeModeRequestProto {
                action,
                checked: None,
            },
        )
    };
    n.handle(safe(2)).unwrap();
    assert!(
        n.handle(mkdir("/blocked"))
            .unwrap_err()
            .class_name
            .contains("SafeMode")
    );
    assert!(
        SetSafeModeResponseProto::decode(&*n.handle(safe(3)).unwrap())
            .unwrap()
            .result
    );
    n.handle(safe(1)).unwrap();
    n.handle(mkdir("/allowed")).unwrap();
}
struct DataServer {
    stop: Arc<AtomicBool>,
    addr: SocketAddr,
    handle: Option<thread::JoinHandle<()>>,
    store: BlockStore,
}
impl DataServer {
    fn new(dir: &Path) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let store = BlockStore::open(dir, 512).unwrap();
        let data = store.clone();
        let stop = Arc::new(AtomicBool::new(false));
        let done = stop.clone();
        let handle = thread::spawn(move || {
            for s in listener.incoming() {
                if done.load(Ordering::SeqCst) {
                    break;
                }
                let _ = transfer::handle_connection(&data, &mut s.unwrap());
            }
        });
        Self {
            stop,
            addr,
            handle: Some(handle),
            store,
        }
    }
}
impl Drop for DataServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(self.addr);
        self.handle.take().unwrap().join().unwrap();
    }
}
fn session(n: &Arc<NameNode>, run: impl FnOnce(&mut HdfsClient)) {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = l.local_addr().unwrap();
    let node = Arc::clone(n);
    let h = thread::spawn(move || {
        hadoop_ipc::serve_connection(l.accept().unwrap().0, &ServerConfig::default(), |r| {
            node.handle(r)
        })
    });
    let mut client = HdfsClient::connect(addr, "hdfs").unwrap();
    run(&mut client);
    drop(client);
    h.join().unwrap().unwrap();
}

#[test]
fn imports_verified_replica_preserves_generation_and_tombstones() {
    use hadoop_fsimage::{Block, Entry};
    use hadoop_migration::{MigrationSnapshot, StorageIdentity};
    let tmp = tempdir().unwrap();
    let src = tmp.path().join("finalized");
    std::fs::create_dir_all(src.join("subdir0")).unwrap();
    let data = vec![93u8; 777];
    let file = src.join("subdir0/blk_1000000");
    let meta = src.join("subdir0/blk_1000000_1015.meta");
    std::fs::write(&file, &data).unwrap();
    let mut checks = vec![0, 1, 2, 0, 0, 2, 0];
    for c in data.chunks(512) {
        checks.extend(crc32c::crc32c(c).to_be_bytes());
    }
    let root = Entry {
        id: 16385,
        acl: vec![],
        xattrs: Default::default(),
        path: "/".into(),
        kind: "directory".into(),
        owner: "hdfs".into(),
        group: "users".into(),
        mode: "0755".into(),
        replication: None,
        size: 0,
        modification_time: Some(42),
        access_time: None,
        preferred_block_size: None,
        blocks: vec![],
        symlink_target: None,
    };
    let entry = Entry {
        id: 20000,
        path: "/source".into(),
        kind: "file".into(),
        replication: Some(1),
        size: 777,
        preferred_block_size: Some(1024),
        blocks: vec![Block {
            id: 1000000,
            generation_stamp: 1015,
            bytes: 777,
        }],
        ..root.clone()
    };
    let snap = MigrationSnapshot {
        format_version: 1,
        identity: StorageIdentity {
            cluster_id: "CID-real".into(),
            namespace_id: 89,
            block_pool_id: "BP-old".into(),
            layout_version: -67,
            creation_time: 10,
        },
        transaction_id: 810,
        last_inode_id: 20500,
        last_allocated_block_id: 1000099,
        generation_stamp_v1: 1000,
        generation_stamp_v2: 1020,
        generation_stamp_v1_limit: 1000,
        last_allocated_striped_block_id: 0,
        entries: vec![root, entry],
        provenance: vec![],
    };
    let dest = tmp.path().join("out");
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let import = || NameNode::import_offline(&dest, &[addr], std::slice::from_ref(&src), &snap);
    assert!(import().is_err());
    std::fs::write(&meta, &checks).unwrap();
    std::fs::write(&file, vec![0; 777]).unwrap();
    assert!(import().is_err());
    assert!(!dest.exists());
    std::fs::write(&file, &data).unwrap();
    import().unwrap();
    assert!(import().is_err());
    assert_eq!(
        MigrationSnapshot::load(dest.join("current/migration.bin")).unwrap(),
        snap
    );
    let dir = dest.join("current/nn");
    let n = Arc::new(NameNode::open(&dir, vec![addr]).unwrap());
    assert_eq!(n.registry.namespace().storage_info.namespce_id, 89);
    assert_eq!(n.registry.namespace().storage_info.cluster_id, "CID-real");
    let store = BlockStore::open(dest.join("current/dn-0"), 512).unwrap();
    let read = thread::spawn(move || {
        transfer::handle_connection(&store, &mut listener.accept().unwrap().0)
    });
    session(&n, |c| {
        let mut out = Vec::new();
        c.get("/source", &mut out).unwrap();
        assert_eq!(out, data);
    });
    read.join().unwrap().unwrap();
    n.handle(req(
        "delete",
        DeleteRequestProto {
            src: "/source".into(),
            recursive: false,
        },
    ))
    .unwrap();
    drop(n);
    let reopened = NameNode::open(&dir, vec![addr]).unwrap();
    let state = reopened.state.lock().unwrap();
    assert_eq!(state.txid, 811);
    assert_eq!(state.retired_generations[&1000000], 1015);
    assert_eq!(state.serial, 1000099);
}

#[test]
fn owner_group_change_requires_membership_and_request_scope() {
    let d = tempdir().unwrap();
    let n = NameNode::open(d.path(), vec!["127.0.0.1:9866".parse().unwrap()])
        .unwrap()
        .with_groups(
            groups::Groups::from_map(BTreeMap::from([("alice".into(), vec!["analytics".into()])]))
                .unwrap(),
        );
    n.handle(mkdir("/tenant")).unwrap();
    let owner = |user: &str, name: Option<&str>, group: Option<&str>| {
        let mut r = req(
            "setOwner",
            SetOwnerRequestProto {
                src: "/tenant".into(),
                username: name.map(String::from),
                groupname: group.map(String::from),
            },
        );
        r.user = Some(user.into());
        n.handle(r)
    };
    owner("hdfs", Some("alice"), None).unwrap();
    owner("alice", None, Some("analytics")).unwrap();
    assert!(owner("alice", None, Some("finance")).is_err());
    assert!(owner("alice", Some("bob"), Some("analytics")).is_err());
    assert!(owner("bob", None, Some("analytics")).is_err());
    assert_eq!(n.state.lock().unwrap().files["/tenant"].group, "analytics");
    assert!(!groups::is_member("alice", "analytics"));
}
#[test]
fn three_replicas_cross_block_range_corruption_fallback_and_restart() {
    let d = tempdir().unwrap();
    let servers: Vec<_> = (0..3)
        .map(|i| DataServer::new(&d.path().join(i.to_string())))
        .collect();
    let addresses: Vec<_> = servers.iter().map(|s| s.addr).collect();
    let n = Arc::new(NameNode::open(d.path().join("nn"), addresses.clone()).unwrap());
    let data: Vec<u8> = (0..3461).map(|i| (i % 251) as u8).collect();
    session(&n, |c| {
        let opts = WriteOptions {
            block_size: 1024,
            ..Default::default()
        };
        assert_eq!(c.put("/d/f", &mut data.as_slice(), &opts).unwrap(), 3461);
        c.put("/d/empty", &mut &[][..], &opts).unwrap();
        assert_eq!(c.list("/d").unwrap().len(), 2);
        let mut out = vec![];
        c.get_range("/d/f", 1001, 2050, &mut out).unwrap();
        assert_eq!(out, data[1001..3051]);
        c.rename("/d", "/renamed", false).unwrap();
    });
    let (id, first) = {
        let ns = n.state.lock().unwrap();
        let b = &ns.files["/renamed/f"].blocks[0];
        (b.id, b.nodes[0])
    };
    for s in &servers {
        let blocks = s.store.inventory().unwrap();
        assert_eq!(blocks.len(), 4);
        if s.addr == first {
            let bad = blocks.iter().find(|b| b.id.block_id == id).unwrap();
            let (data, _) = s.store.paths(&bad.id).unwrap();
            std::fs::write(data, [0; 1024]).unwrap();
        }
    }
    drop(n);
    let n = Arc::new(NameNode::open(d.path().join("nn"), addresses).unwrap());
    session(&n, |c| {
        let mut out = vec![];
        c.get("/renamed/f", &mut out).unwrap();
        assert_eq!(out, data);
        assert!(c.remove("/renamed", false).is_err());
        assert!(c.remove("/renamed", true).unwrap());
    });
    let ns = n.state.lock().unwrap();
    assert_eq!(ns.retired.len(), 4);
    assert!(ns.retired.values().all(|a| a.len() == 3));
    assert!(ns.leases.is_empty());
}

#[test]
fn snapshotted_blocks_survive_concat_truncate_delete_and_restart() {
    let d = tempdir().unwrap();
    let dn = DataServer::new(&d.path().join("dn"));
    let init = || Arc::new(NameNode::open(d.path().join("nn"), vec![dn.addr]).unwrap());
    let node = init();
    let opts = WriteOptions {
        block_size: 512,
        replication: 1,
        ..Default::default()
    };
    session(&node, |c| {
        for (path, data) in [("/d/a", b"abc"), ("/d/b", b"def")] {
            c.put(path, &mut data.as_slice(), &opts).unwrap();
        }
        let _: AllowSnapshotResponseProto = c
            .rpc(
                "allowSnapshot",
                &AllowSnapshotRequestProto {
                    snapshot_root: "/d".into(),
                },
            )
            .unwrap();
        let snapshot: CreateSnapshotResponseProto = c
            .rpc(
                "createSnapshot",
                &CreateSnapshotRequestProto {
                    snapshot_root: "/d".into(),
                    snapshot_name: Some("s1".into()),
                },
            )
            .unwrap();
        assert_eq!(snapshot.snapshot_path, "/d/.snapshot/s1");
        assert_eq!(c.list("/d").unwrap().len(), 2);
        assert_eq!(c.list("/d/.snapshot").unwrap().len(), 1);
        assert!(c.remove("/d/.snapshot/s1/a", false).is_err());
        assert!(c.remove("/d", true).is_err());
        let _: ConcatResponseProto = c
            .rpc(
                "concat",
                &ConcatRequestProto {
                    trg: "/d/a".into(),
                    srcs: vec!["/d/b".into()],
                },
            )
            .unwrap();
        let mut joined = vec![];
        c.get("/d/a", &mut joined).unwrap();
        assert_eq!(joined, b"abcdef");
        let truncate = |new_length| TruncateRequestProto {
            src: "/d/a".into(),
            client_name: "test".into(),
            new_length,
        };
        assert!(
            c.rpc::<_, TruncateResponseProto>("truncate", &truncate(4))
                .is_err()
        );
        assert_eq!(c.stat("/d/a").unwrap().length, 6);
        let _: TruncateResponseProto = c.rpc("truncate", &truncate(3)).unwrap();
        c.remove("/d/a", false).unwrap();
    });
    assert!(node.state.lock().unwrap().retired.is_empty());
    drop(node);
    let node = init();
    session(&node, |c| {
        let _: RenameSnapshotResponseProto = c
            .rpc(
                "renameSnapshot",
                &RenameSnapshotRequestProto {
                    snapshot_root: "/d".into(),
                    snapshot_old_name: "s1".into(),
                    snapshot_new_name: "s2".into(),
                },
            )
            .unwrap();
        for (path, expected) in [("/d/.snapshot/s2/a", b"abc"), ("/d/.snapshot/s2/b", b"def")] {
            let mut got = vec![];
            c.get(path, &mut got).unwrap();
            assert_eq!(got, expected);
        }
        let _: DeleteSnapshotResponseProto = c
            .rpc(
                "deleteSnapshot",
                &DeleteSnapshotRequestProto {
                    snapshot_root: "/d".into(),
                    snapshot_name: "s2".into(),
                },
            )
            .unwrap();
        c.remove("/d", true).unwrap();
    });
    assert_eq!(node.state.lock().unwrap().retired.len(), 2);
}

#[test]
fn storage_rejects_unknown_corrupt_and_unrelated_data() {
    let d = tempdir().unwrap();
    std::fs::write(d.path().join("existing"), b"leave alone").unwrap();
    assert!(NameNode::open(d.path(), vec!["127.0.0.1:9866".parse().unwrap()]).is_err());
    assert!(!d.path().join("namespace.redb").exists());
    let mut data = encode_state(&Namespace::fresh()).unwrap();
    assert!(decode_state(&data).is_ok());
    data[41] ^= 1;
    assert!(decode_state(&data).is_err());
    data[41] ^= 1;
    data[7] = b'2';
    assert!(decode_state(&data).is_err());
}

#[test]
fn v1_migrates_and_detects_corrupt_inode_and_missing_rows() {
    for delete in [false, true] {
        let dir = tempdir().unwrap();
        let dbpath = dir.path().join("namespace.redb");
        let state = Namespace::fresh();
        let targets = vec!["127.0.0.1:4100".parse().unwrap()];
        {
            let db = Database::create(&dbpath).unwrap();
            let w = db.begin_write().unwrap();
            w.open_table(STATE)
                .unwrap()
                .insert("current", encode_state(&state).unwrap().as_slice())
                .unwrap();
            w.commit().unwrap();
        }
        {
            let nn = NameNode::open(dir.path(), targets.clone()).unwrap();
            assert_eq!(state.pool, nn.state.lock().unwrap().pool);
            nn.handle(mkdir("/sample")).unwrap();
        }
        {
            let db = Database::open(&dbpath).unwrap();
            let w = db.begin_write().unwrap();
            {
                let inodes: TableDefinition<&str, &[u8]> = TableDefinition::new("inodes_v2");
                let mut t = w.open_table(inodes).unwrap();
                let raw = t.remove("/sample").unwrap().unwrap().value().to_vec();
                if !delete {
                    t.insert("/", raw.as_slice()).unwrap();
                }
                assert!(
                    w.open_table(STATE)
                        .unwrap()
                        .get("current")
                        .unwrap()
                        .is_none()
                );
            }
            w.commit().unwrap();
        }
        assert!(NameNode::open(dir.path(), targets).is_err());
    }
}

#[test]
fn quorum_promotes_fences_replays_and_refuses_standalone_downgrade() {
    use hadoop_journal::{Journal, JournalServer};
    let root = tempdir().unwrap();
    let token = "x".repeat(48);
    let mut servers: Vec<_> = (0..3)
        .map(|i| {
            JournalServer::start_secure(
                "127.0.0.1:0".parse().unwrap(),
                Journal::open(root.path().join(format!("jn{i}"))).unwrap(),
                &token,
            )
            .unwrap()
        })
        .collect();
    let journals: Vec<_> = servers.iter().map(|j| j.address).collect();
    let targets = vec!["127.0.0.1:9800".parse().unwrap()];
    let a = root.path().join("a");
    let b = root.path().join("b");
    let start = |path: &std::path::Path, initialize| {
        NameNode::promote(
            path,
            targets.clone(),
            Promotion {
                journals: journals.clone(),
                cluster: "testCluster",
                journal: "hdfs",
                token: &token,
                initialize,
                lease_duration: None,
            },
        )
        .unwrap()
    };
    assert!(
        NameNode::promote(
            &a,
            targets.clone(),
            Promotion {
                journals: journals.clone(),
                cluster: "testCluster",
                journal: "hdfs",
                token: &token,
                lease_duration: None,
                initialize: false
            }
        )
        .is_err()
    );
    let primary = start(&a, true);
    primary.handle(mkdir("/sub/x")).unwrap();
    let mut rename = req(
        "rename2",
        Rename2RequestProto {
            src: "/sub".into(),
            dst: "/new".into(),
            ..Default::default()
        },
    );
    rename.retry_count = 0;
    let response = primary.handle(rename.clone()).unwrap();
    primary
        .handle(req(
            "setQuota",
            SetQuotaRequestProto {
                path: "/new".into(),
                namespace_quota: 2,
                storagespace_quota: u64::MAX,
                storage_type: None,
            },
        ))
        .unwrap();
    assert!(primary.handle(mkdir("/new/failed")).is_err());
    for i in 0..8 {
        primary.handle(mkdir(&format!("/p{i}"))).unwrap();
    }
    let pool = primary.state.lock().unwrap().pool.clone();
    primary.save_checkpoint().unwrap();
    let secondary = start(&b, false);
    assert!(primary.handle(rename.clone()).is_err());
    assert!(primary.handle(mkdir("/stale")).is_err());
    assert!(
        primary
            .handle(req(
                "getFileInfo",
                GetFileInfoRequestProto { src: "/new".into() }
            ))
            .is_err()
    );
    assert_eq!(secondary.handle(rename).unwrap(), response);
    {
        let state = secondary.state.lock().unwrap();
        assert_eq!(state.pool, pool);
        assert_eq!(state.txid, 11);
        assert!(state.files.contains_key("/new/x"));
        assert!(!state.files.contains_key("/new/failed"));
        assert!(!state.files.contains_key("/stale"));
    }
    drop(primary);
    assert!(NameNode::open(&a, targets.clone()).is_err());
    secondary.handle(mkdir("/from-b")).unwrap();
    drop(secondary);
    let again = start(&a, false);
    assert!(again.state.lock().unwrap().files.contains_key("/from-b"));
    servers[0].shutdown();
    again.handle(mkdir("/two-live")).unwrap();
    servers[1].shutdown();
    assert!(again.handle(mkdir("/no-majority")).is_err());
    assert!(
        !again
            .state
            .lock()
            .unwrap()
            .files
            .contains_key("/no-majority")
    );
}

#[test]
fn append_preserves_snapshot_and_empty_append_keeps_previous_tail() {
    use std::time::Duration;
    let d = tempdir().unwrap();
    let dn = DataServer::new(&d.path().join("dn"));
    let start = || Arc::new(NameNode::open(d.path().join("nn"), vec![dn.addr]).unwrap());
    let nn = start();
    let opts = WriteOptions {
        block_size: 1024,
        replication: 1,
        ..Default::default()
    };
    session(&nn, |c| {
        c.put("/d/log", &mut &b"initial"[..], &opts).unwrap();
        c.allow_snapshot("/d").unwrap();
        c.create_snapshot("/d", Some("before")).unwrap();
        assert_eq!(
            c.append("/d/log", &mut &[][..], Duration::from_secs(3))
                .unwrap(),
            0
        );
        assert_eq!(
            c.append("/d/log", &mut &[55; 2301][..], Duration::from_secs(3))
                .unwrap(),
            2301
        );
    });
    drop(nn);
    let nn = start();
    session(&nn, |c| {
        let mut current = vec![];
        c.get("/d/log", &mut current).unwrap();
        assert_eq!(current, [&b"initial"[..], &[55; 2301]].concat());
        let mut old = vec![];
        c.get("/d/.snapshot/before/log", &mut old).unwrap();
        assert_eq!(old, b"initial");
    });
    let s = nn.state.lock().unwrap();
    assert_eq!(
        s.files["/d/log"]
            .blocks
            .iter()
            .map(|b| b.len)
            .collect::<Vec<_>>(),
        [7, 1024, 1024, 253]
    );
    assert!(s.leases.is_empty());
}

#[test]
fn write_lease_bound_to_principal_and_fsync_verified_on_disk() {
    let dir = tempdir().unwrap();
    let dn = DataServer::new(&dir.path().join("dn"));
    let start = || Arc::new(NameNode::open(dir.path().join("nn"), vec![dn.addr]).unwrap());
    let nn = start();
    session(&nn, |c| {
        c.put(
            "/log",
            &mut &b"old"[..],
            &WriteOptions {
                replication: 1,
                permission: 0o666,
                ..Default::default()
            },
        )
        .unwrap();
    });
    let mut append = req(
        "append",
        AppendRequestProto {
            src: "/log".into(),
            client_name: "public".into(),
            flag: Some(36),
        },
    );
    append.user = Some("alice".into());
    let file = AppendResponseProto::decode(&*nn.handle(append.clone()).unwrap())
        .unwrap()
        .stat
        .unwrap()
        .file_id;
    assert!(nn.handle(append).is_err());
    let mut add = req(
        "addBlock",
        AddBlockRequestProto {
            src: "/log".into(),
            client_name: "public".into(),
            file_id: file,
            ..Default::default()
        },
    );
    add.user = Some("bob".into());
    assert!(
        nn.handle(add.clone())
            .unwrap_err()
            .class_name
            .contains("LeaseExpired")
    );
    add.user = Some("alice".into());
    let b = AddBlockResponseProto::decode(&*nn.handle(add).unwrap())
        .unwrap()
        .block
        .b;
    let sync = |length: i64| {
        let mut r = req(
            "fsync",
            FsyncRequestProto {
                src: "/log".into(),
                client: "public".into(),
                last_block_length: Some(length),
                file_id: file,
            },
        );
        r.user = Some("alice".into());
        r
    };
    assert!(nn.handle(sync(5)).is_err());
    transfer::write_block(
        &[dn.addr],
        &BlockId::new(&b.pool_id, b.block_id, b.generation_stamp),
        b"hello",
    )
    .unwrap();
    assert!(nn.handle(sync(4)).is_err());
    nn.handle(sync(5)).unwrap();
    let mut abandon = req(
        "abandonBlock",
        AbandonBlockRequestProto {
            src: "/log".into(),
            b,
            holder: "public".into(),
            file_id: file,
        },
    );
    abandon.user = Some("alice".into());
    assert!(nn.handle(abandon).is_err());
    drop(nn);
    let nn = start();
    nn.handle(req(
        "recoverLease",
        RecoverLeaseRequestProto {
            src: "/log".into(),
            client_name: "recovery".into(),
        },
    ))
    .unwrap();
    session(&nn, |c| {
        let mut output = Vec::new();
        c.get("/log", &mut output).unwrap();
        assert_eq!(output, b"oldhello");
    });
}

#[test]
fn listing_does_not_grant_block_capabilities_for_private_children() {
    let dir = tempdir().unwrap();
    let dn = DataServer::new(&dir.path().join("dn"));
    let nn = Arc::new(NameNode::open(dir.path().join("nn"), vec![dn.addr]).unwrap());
    session(&nn, |c| {
        c.put(
            "/private",
            &mut &b"secret"[..],
            &WriteOptions {
                replication: 1,
                permission: 0o600,
                ..Default::default()
            },
        )
        .unwrap();
    });
    let signer = BlockTokenSigner::from_key(&[32; 32]).unwrap();
    let s = nn.state.lock().unwrap();
    let listing = req(
        "getListing",
        GetListingRequestProto {
            src: "/".into(),
            need_location: true,
            ..Default::default()
        },
    );
    let files = |user| {
        GetListingResponseProto::decode(
            &*s.query(&listing, user, 1, Some(&signer)).unwrap().unwrap(),
        )
        .unwrap()
        .dir_list
        .unwrap()
        .partial_listing
    };
    assert!(files("alice")[0].locations.is_none());
    let status = files("hdfs");
    let b = &status[0].locations.as_ref().unwrap().blocks[0];
    let id = BlockId::new(&b.b.pool_id, b.b.block_id, b.b.generation_stamp);
    signer
        .verify(&b.block_token, &id, "hdfs", BlockAccess::Read)
        .unwrap();
    assert!(
        signer
            .verify(&b.block_token, &id, "alice", BlockAccess::Read)
            .is_err()
    );
    assert!(
        signer
            .verify(&b.block_token, &id, "hdfs", BlockAccess::Write)
            .is_err()
    );
}

#[test]
fn cached_allocation_cannot_issue_new_write_capability_after_abandon() {
    let dir = tempdir().unwrap();
    let mut nn = NameNode::open(dir.path(), vec!["127.0.0.1:9876".parse().unwrap()]).unwrap();
    nn.signer = Some(BlockTokenSigner::from_key(&[33; 32]).unwrap());
    nn.handle(req(
        "create",
        CreateRequestProto {
            src: "/temp".into(),
            masked: FsPermissionProto { perm: 0o600 },
            client_name: "writer".into(),
            replication: 1,
            block_size: 1024,
            create_flag: 1,
            ..Default::default()
        },
    ))
    .unwrap();
    let mut add = req(
        "addBlock",
        AddBlockRequestProto {
            src: "/temp".into(),
            client_name: "writer".into(),
            ..Default::default()
        },
    );
    add.retry_count = 0;
    let block = AddBlockResponseProto::decode(&*nn.handle(add.clone()).unwrap())
        .unwrap()
        .block;
    assert!(!block.block_token.password.is_empty());
    assert!(nn.handle(add.clone()).is_ok());
    nn.handle(req(
        "abandonBlock",
        AbandonBlockRequestProto {
            src: "/temp".into(),
            b: block.b,
            holder: "writer".into(),
            file_id: None,
        },
    ))
    .unwrap();
    assert!(nn.handle(add).is_err());
}

#[test]
fn lost_writer_after_final_packet_requires_matching_durable_replicas() {
    let d = tempdir().unwrap();
    let a = DataServer::new(&d.path().join("a"));
    let b = DataServer::new(&d.path().join("b"));
    let start = || NameNode::open(d.path().join("nn"), vec![a.addr, b.addr]).unwrap();
    let nn = start();
    nn.handle(req(
        "create",
        CreateRequestProto {
            src: "/pending".into(),
            masked: FsPermissionProto { perm: 0o600 },
            client_name: "writer".into(),
            replication: 2,
            block_size: 8192,
            create_flag: 1,
            ..Default::default()
        },
    ))
    .unwrap();
    let body = nn
        .handle(req(
            "addBlock",
            AddBlockRequestProto {
                src: "/pending".into(),
                client_name: "writer".into(),
                ..Default::default()
            },
        ))
        .unwrap();
    let pb = AddBlockResponseProto::decode(&*body).unwrap().block.b;
    let id = BlockId::new(pb.pool_id, pb.block_id, pb.generation_stamp);
    let recover = || {
        req(
            "recoverLease",
            RecoverLeaseRequestProto {
                src: "/pending".into(),
                client_name: "rescuer".into(),
            },
        )
    };
    a.store.write_block(&id, b"complete", true).unwrap();
    assert!(nn.handle(recover()).is_err());
    b.store.write_block(&id, b"conflict", true).unwrap();
    assert!(nn.handle(recover()).is_err());
    assert_eq!(nn.state.lock().unwrap().files["/pending"].length(), 0);
    b.store.delete_block(&id).unwrap();
    b.store.write_block(&id, b"complete", true).unwrap();
    drop(nn);
    let nn = start();
    nn.handle(recover()).unwrap();
    drop(nn);
    let reopened = Arc::new(start());
    session(&reopened, |client| {
        let mut bytes = Vec::new();
        client.get("/pending", &mut bytes).unwrap();
        assert_eq!(bytes, b"complete");
    });
    let state = reopened.state.lock().unwrap();
    assert!(state.files["/pending"].writer.is_none());
    assert!(state.leases.is_empty());
}

#[test]
fn replacement_retries_cannot_issue_tokens_for_stale_targets() {
    let dir = tempdir().unwrap();
    let mut nn = NameNode::open(
        dir.path(),
        vec![
            "127.0.0.1:9801".parse().unwrap(),
            "127.0.0.1:9802".parse().unwrap(),
        ],
    )
    .unwrap();
    nn.signer = Some(BlockTokenSigner::from_key(&[31; 32]).unwrap());
    nn.handle(req(
        "create",
        CreateRequestProto {
            src: "/new".into(),
            masked: FsPermissionProto { perm: 0o600 },
            client_name: "client".into(),
            replication: 1,
            block_size: 1024,
            create_flag: 1,
            ..Default::default()
        },
    ))
    .unwrap();
    let mut add = req(
        "addBlock",
        AddBlockRequestProto {
            src: "/new".into(),
            client_name: "client".into(),
            ..Default::default()
        },
    );
    add.retry_count = 0;
    let initial = AddBlockResponseProto::decode(&*nn.handle(add.clone()).unwrap())
        .unwrap()
        .block;
    let mut extra = req(
        "getAdditionalDatanode",
        GetAdditionalDatanodeRequestProto {
            src: "/new".into(),
            client_name: "client".into(),
            blk: initial.b.clone(),
            excludes: initial.locs.clone(),
            num_additional_nodes: 1,
            ..Default::default()
        },
    );
    extra.retry_count = 0;
    let mut stranger = extra.clone();
    stranger.user = Some("stranger".into());
    assert!(nn.handle(stranger).is_err());
    let result = GetAdditionalDatanodeResponseProto::decode(&*nn.handle(extra.clone()).unwrap())
        .unwrap()
        .block;
    assert_ne!(initial.locs, result.locs);
    assert_eq!(initial.b, result.b);
    assert!(!result.block_token.password.is_empty());
    assert!(nn.handle(add).is_err());
    assert!(nn.handle(extra.clone()).is_ok());
    nn.handle(req(
        "abandonBlock",
        AbandonBlockRequestProto {
            src: "/new".into(),
            holder: "client".into(),
            b: result.b,
            file_id: None,
        },
    ))
    .unwrap();
    assert!(nn.handle(extra).is_err());
}
