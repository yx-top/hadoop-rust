use hadoop_datanode::{
    BlockId, BlockStore,
    report::{DatanodeRegistry, NamenodeReporter},
};
use hadoop_protocol as p;
use std::{
    fs,
    net::{SocketAddr, TcpListener},
    sync::Arc,
    thread,
    time::Duration,
};
fn identity(addr: SocketAddr, uuid: &str) -> p::DatanodeIdProto {
    p::DatanodeIdProto {
        ip_addr: addr.ip().to_string(),
        host_name: "localhost".into(),
        datanode_uuid: uuid.into(),
        xfer_port: u32::from(addr.port()),
        ..Default::default()
    }
}

#[test]
fn reporter_switches_between_real_namenodes_and_persists_new_epoch() {
    use hadoop_datanode::report::ReporterFailover;
    use prost::Message;
    let root = std::env::temp_dir().join(format!("dn-reporter-failover-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    let store = BlockStore::open(&root, 512).unwrap();
    let dn = "127.0.0.1:19999".parse().unwrap();
    let ns = p::NamespaceInfoProto {
        block_pool_id: "BP-ha".into(),
        storage_info: p::StorageInfoProto {
            cluster_id: "CID-ha".into(),
            namespce_id: 9,
            ..Default::default()
        },
        ..Default::default()
    };
    let mut addresses = vec![];
    let mut workers = vec![];
    for epoch in [3, 7] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        addresses.push(listener.local_addr().unwrap());
        let registry = DatanodeRegistry::new(ns.clone(), vec![dn]);
        workers.push(thread::spawn(move || {
            hadoop_ipc::serve_connection(listener.accept().unwrap().0, &Default::default(), |r| {
                let heartbeat = r.method == "sendHeartbeat";
                let bytes = registry.handle(&r).unwrap()?;
                if heartbeat {
                    let mut response =
                        p::hadoop::hdfs::datanode::HeartbeatResponseProto::decode(bytes.as_slice())
                            .unwrap();
                    response.ha_status.txid = epoch;
                    Ok(response.encode_to_vec())
                } else {
                    Ok(bytes)
                }
            })
            .unwrap();
        }));
    }
    let reporter = NamenodeReporter {
        namenode: addresses[0],
        identity: identity(dn, "ha-dn"),
        store: store.clone(),
        allowed_transfer_targets: vec![],
    };
    let mut failover = ReporterFailover::new(addresses).unwrap();
    failover.poll(&reporter, None).unwrap();
    workers.remove(0).join().unwrap();
    failover.poll(&reporter, None).unwrap();
    workers.remove(0).join().unwrap();
    assert!(
        fs::read_to_string(root.join(".namenode-epoch"))
            .unwrap()
            .starts_with("7\n")
    );
}
#[test]
fn official_ipc_registration_inventory_invalidation_and_replica_restore() {
    let root = std::env::temp_dir().join(format!("dn-report-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    let source = BlockStore::open(root.join("source"), 512).unwrap();
    let dest = BlockStore::open(root.join("dest"), 512).unwrap();
    let source_address: SocketAddr = "127.0.0.1:41997".parse().unwrap();
    let dest_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let dest_address = dest_listener.local_addr().unwrap();
    let data = b"surviving replica rebuilds failed node";
    let id = BlockId::new("BP-reports", 101, 8);
    source.write_block(&id, data, true).unwrap();
    let namespace = p::NamespaceInfoProto {
        build_version: "native".into(),
        unused: 0,
        block_pool_id: "BP-reports".into(),
        storage_info: p::StorageInfoProto {
            layout_version: (-65i32) as u32,
            namespce_id: 1,
            cluster_id: "CID-native".into(),
            c_time: 0,
        },
        software_version: "3.5.0".into(),
        capabilities: Some(0),
        state: Some(0),
    };
    let registry = Arc::new(DatanodeRegistry::new(
        namespace,
        vec![source_address, dest_address],
    ));
    let nn = TcpListener::bind("127.0.0.1:0").unwrap();
    let nn_address = nn.local_addr().unwrap();
    let registry2 = registry.clone();
    let nn_worker = thread::spawn(move || {
        for _ in 0..5 {
            let (stream, _) = nn.accept().unwrap();
            hadoop_ipc::serve_connection(stream, &Default::default(), |r| {
                registry2.handle(&r).unwrap()
            })
            .unwrap();
        }
    });
    let a = NamenodeReporter {
        namenode: nn_address,
        identity: identity(source_address, "source"),
        store: source.clone(),
        allowed_transfer_targets: vec![dest_address],
    };
    let b = NamenodeReporter {
        namenode: nn_address,
        identity: identity(dest_address, "destination"),
        store: dest.clone(),
        allowed_transfer_targets: vec![source_address],
    };
    a.poll().unwrap();
    b.poll().unwrap();
    assert_eq!(registry.live_nodes(Duration::from_secs(5)).len(), 2);
    assert!(registry.live_nodes(Duration::ZERO).is_empty());
    let snapshot = registry
        .snapshots()
        .into_iter()
        .find(|n| n.registration.datanode_id.datanode_uuid == "source")
        .unwrap();
    assert_eq!(snapshot.reports["BP-reports"][0].id, id);
    registry
        .enqueue_transfer(
            "source",
            "BP-reports",
            vec![p::BlockProto {
                block_id: 101,
                gen_stamp: 8,
                num_bytes: Some(data.len() as u64),
            }],
            vec![p::DatanodeInfosProto {
                datanodes: vec![p::DatanodeInfoProto {
                    id: identity(dest_address, "destination"),
                    ..Default::default()
                }],
            }],
        )
        .unwrap();
    let dest2 = dest.clone();
    let receiver = thread::spawn(move || {
        let (mut stream, _) = dest_listener.accept().unwrap();
        hadoop_datanode::transfer::handle_connection(&dest2, &mut stream).unwrap();
    });
    assert_eq!(a.poll().unwrap(), 1);
    receiver.join().unwrap();
    assert_eq!(dest.read_block(&id).unwrap(), data);
    b.poll().unwrap();
    registry
        .enqueue_invalidate(
            "source",
            "BP-reports",
            vec![p::BlockProto {
                block_id: 101,
                gen_stamp: 8,
                num_bytes: None,
            }],
        )
        .unwrap();
    assert_eq!(a.poll().unwrap(), 1);
    assert!(source.read_block(&id).is_err());
    assert_eq!(dest.read_block(&id).unwrap(), data);
    nn_worker.join().unwrap();
    let _ = fs::remove_dir_all(root);
}
#[test]
fn invalidate_wrong_generation_preserves_replica() {
    let root = std::env::temp_dir().join(format!("dn-wrong-invalidate-{}", std::process::id()));
    let s = BlockStore::open(&root, 512).unwrap();
    let id = BlockId::new("BP-x", 12, 7);
    s.write_block(&id, b"retained", true).unwrap();
    s.delete_block(&BlockId::new("BP-x", 12, 6)).unwrap();
    assert_eq!(s.read_block(&id).unwrap(), b"retained");
    let inventory = s.inventory().unwrap();
    assert_eq!(inventory[0].id, id);
    let _ = fs::remove_dir_all(root);
}

#[test]
fn block_report_legacy_wire_and_corrupt_omission() {
    use hadoop_datanode::report::{InventoryBlock, encode_blocks};
    let id = BlockId::new("BP-r", 99, 12);
    let good = InventoryBlock {
        id: id.clone(),
        len: 4097,
        corrupt: false,
    };
    let bad = InventoryBlock {
        id: BlockId::new("BP-r", 100, 12),
        len: 40,
        corrupt: true,
    };
    assert_eq!(
        encode_blocks(&[good, bad]),
        vec![1, 0, 99, 4097, 12, u64::MAX, u64::MAX, u64::MAX]
    );
    assert_eq!(encode_blocks(&[]), vec![0, 0, u64::MAX, u64::MAX, u64::MAX]);
}
#[test]
fn registry_rejects_unlisted_registration() {
    use hadoop_protocol::hadoop::hdfs::datanode as d;
    use prost::Message;
    let namespace = p::NamespaceInfoProto {
        storage_info: p::StorageInfoProto {
            cluster_id: "CID-safe".into(),
            namespce_id: 4,
            ..Default::default()
        },
        ..Default::default()
    };
    let registry = DatanodeRegistry::new(namespace, vec!["127.0.0.1:9866".parse().unwrap()]);
    let registration = d::DatanodeRegistrationProto {
        datanode_id: identity("127.0.0.1:9877".parse().unwrap(), "unlisted"),
        storage_info: p::StorageInfoProto {
            cluster_id: "CID-safe".into(),
            namespce_id: 4,
            ..Default::default()
        },
        ..Default::default()
    };
    let req = hadoop_ipc::Request {
        protocol: hadoop_datanode::report::PROTOCOL.into(),
        protocol_version: 1,
        method: "registerDatanode".into(),
        user: Some("datanode".into()),
        real_user: None,
        client_id: vec![1; 16],
        call_id: 0,
        retry_count: -1,
        message: d::RegisterDatanodeRequestProto { registration }.encode_to_vec(),
    };
    assert!(registry.handle(&req).unwrap().is_err());
    assert!(registry.snapshots().is_empty());
}

#[test]
fn corrupt_inventory_and_failed_transfer_do_not_block_invalidation_or_reporting() {
    let root = std::env::temp_dir().join(format!("dn-report-resilience-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    let store = BlockStore::open(&root, 512).unwrap();
    let good = BlockId::new("BP-resilience", 1, 1);
    let damaged = BlockId::new("BP-resilience", 2, 2);
    store.write_block(&good, b"good bytes", true).unwrap();
    store.write_block(&damaged, b"before", true).unwrap();
    let address = "127.0.0.1:41995".parse().unwrap();
    let unused = TcpListener::bind("127.0.0.1:0").unwrap();
    let unavailable = unused.local_addr().unwrap();
    drop(unused);
    let ns = p::NamespaceInfoProto {
        block_pool_id: "BP-resilience".into(),
        storage_info: p::StorageInfoProto {
            cluster_id: "CID-resilience".into(),
            namespce_id: 1,
            ..Default::default()
        },
        ..Default::default()
    };
    let registry = Arc::new(DatanodeRegistry::new(ns, vec![address, unavailable]));
    let nn = TcpListener::bind("127.0.0.1:0").unwrap();
    let nnaddr = nn.local_addr().unwrap();
    let reg = registry.clone();
    let worker = thread::spawn(move || {
        for _ in 0..3 {
            let (stream, _) = nn.accept().unwrap();
            hadoop_ipc::serve_connection(stream, &Default::default(), |r| reg.handle(&r).unwrap())
                .unwrap();
        }
    });
    let reporter = NamenodeReporter {
        namenode: nnaddr,
        identity: identity(address, "resilience"),
        store: store.clone(),
        allowed_transfer_targets: vec![unavailable],
    };
    reporter.poll().unwrap();
    let (path, _) = store.paths(&damaged).unwrap();
    fs::write(path, b"now corrupt with another size").unwrap();
    reporter.poll().unwrap();
    let snapshot = registry.snapshots().pop().unwrap();
    assert!(
        snapshot.reports["BP-resilience"]
            .iter()
            .any(|b| b.id == damaged && b.corrupt)
    );
    let space = &snapshot.storage_reports[0];
    assert!(space.capacity.unwrap() > 0);
    assert!(space.remaining.unwrap() <= space.capacity.unwrap());
    assert!(space.dfs_used.unwrap() > 0);
    registry
        .enqueue_transfer(
            "resilience",
            "BP-resilience",
            vec![p::BlockProto {
                block_id: 1,
                gen_stamp: 1,
                num_bytes: Some(10),
            }],
            vec![p::DatanodeInfosProto {
                datanodes: vec![p::DatanodeInfoProto {
                    id: identity(unavailable, "missing"),
                    ..Default::default()
                }],
            }],
        )
        .unwrap();
    registry
        .enqueue_invalidate(
            "resilience",
            "BP-resilience",
            vec![p::BlockProto {
                block_id: 2,
                gen_stamp: 2,
                num_bytes: None,
            }],
        )
        .unwrap();
    assert!(reporter.poll().is_err());
    assert!(store.read_block(&damaged).is_err());
    let inventory = &registry.snapshots()[0].reports["BP-resilience"];
    assert_eq!(inventory.len(), 1);
    assert_eq!(inventory[0].id, good);
    worker.join().unwrap();
    let _ = fs::remove_dir_all(root);
}
