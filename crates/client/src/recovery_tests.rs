use super::*;
use std::{
    net::TcpListener,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
fn node(address: SocketAddr) -> DatanodeInfoProto {
    DatanodeInfoProto {
        id: DatanodeIdProto {
            ip_addr: address.ip().to_string(),
            host_name: "localhost".into(),
            datanode_uuid: format!("dn-{address}"),
            xfer_port: address.port() as u32,
            ..Default::default()
        },
        ..Default::default()
    }
}
#[test]
fn add_block_only_retries_explicit_transient_placement_rejections() {
    let nn = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = nn.local_addr().unwrap();
    let request = AddBlockRequestProto {
        src: "/busy".into(),
        client_name: "client".into(),
        previous: Some(ExtendedBlockProto {
            block_id: 9,
            ..Default::default()
        }),
        file_id: Some(7),
        ..Default::default()
    };
    let expected = request.encode_to_vec();
    let server = std::thread::spawn(move || {
        let mut calls = 0;
        hadoop_ipc::serve_connection(nn.accept().unwrap().0, &ClientConfig::default(), |r| {
            assert_eq!(r.method, "addBlock");
            assert_eq!(r.message, expected);
            calls += 1;
            match calls {
                1 | 4 => Err(hadoop_ipc::RpcError::new("java.io.IOException", "File /busy could only be written to 2 of the 3 minReplication nodes. There are 3 datanode(s) running")),
                2 => Err(hadoop_ipc::RpcError::new("org.apache.hadoop.hdfs.server.namenode.NotReplicatedYetException", "waiting")),
                3 => Ok(AddBlockResponseProto::default().encode_to_vec()),
                5 => Err(hadoop_ipc::RpcError::new("java.io.IOException", "invalid previous block")),
                6 => Err(hadoop_ipc::RpcError::new("org.apache.hadoop.security.AccessControlException", "denied")),
                _ => panic!("unsafe retry"),
            }
        }).unwrap();
        assert_eq!(calls, 6);
    });
    let mut client = HdfsClient::connect(addr, "alice").unwrap();
    client
        .allocate_block(&request, Duration::from_secs(5))
        .unwrap();
    for (timeout, expected) in [
        (0, "minReplication"),
        (5, "invalid previous"),
        (5, "denied"),
    ] {
        let err = client
            .allocate_block(&request, Duration::from_secs(timeout))
            .unwrap_err();
        assert!(err.to_string().contains(expected));
    }
    drop(client);
    server.join().unwrap();
}
fn recovery_case(enough: bool) {
    let root = std::env::temp_dir().join(format!(
        "sdk-pipeline-recovery-{enough}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    let stop = Arc::new(AtomicBool::new(false));
    let mut workers = vec![];
    let mut stores = vec![];
    let mut locations = vec![];
    for i in 0..3 {
        let store = hadoop_datanode::BlockStore::open(root.join(i.to_string()), 512).unwrap();
        stores.push(store.clone());
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        locations.push(node(listener.local_addr().unwrap()));
        listener.set_nonblocking(true).unwrap();
        let stop = stop.clone();
        workers.push(std::thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((mut s, _)) => {
                        s.set_nonblocking(false).unwrap();
                        if let Err(e) = transfer::handle_connection(&store, &mut s) {
                            eprintln!("receiver: {e}");
                        }
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(1))
                    }
                    Err(e) => panic!("{e}"),
                }
            }
        }));
    }
    let faulty = TcpListener::bind("127.0.0.1:0").unwrap();
    let bad = node(faulty.local_addr().unwrap());
    let fault = std::thread::spawn(move || {
        for attempt in 0..2 {
            let (mut s, _) = faulty.accept().unwrap();
            s.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
            let mut op = [0; 3];
            s.read_exact(&mut op).unwrap();
            let _: hadoop_datanode::wire::WriteBlock = transfer::read_message(&mut s).unwrap();
            transfer::write_message(
                &mut s,
                &hadoop_datanode::wire::Response {
                    status: if attempt == 0 { 0 } else { 1 },
                    ..Default::default()
                },
            )
            .unwrap();
            if attempt == 0 {
                let mut byte = [0];
                s.read_exact(&mut byte).unwrap();
            }
            // First stream dies mid-packet; recovery setup is explicitly rejected.
        }
    });
    let data = vec![53; 10_007];
    let id = BlockId::new("BP-recovery", 1, 7);
    stores[1].write_block(&id, &data, true).unwrap(); // already finalized healthy replica survives
    let nn = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = nn.local_addr().unwrap();
    let verified = Arc::new(AtomicBool::new(false));
    let committed = verified.clone();
    let copies = stores.clone();
    let expected = data.clone();
    let server = std::thread::spawn(move || {
        let block = ExtendedBlockProto {
            pool_id: "BP-recovery".into(),
            block_id: 1,
            generation_stamp: 7,
            num_bytes: Some(0),
        };
        hadoop_ipc::serve_connection(
            nn.accept().unwrap().0,
            &ClientConfig::default(),
            |request| {
                let located = |locs: Vec<DatanodeInfoProto>| LocatedBlockProto {
                    b: block.clone(),
                    locs,
                    ..Default::default()
                };
                Ok(match request.method.as_str() {
                    "create" => CreateResponseProto {
                        fs: Some(HdfsFileStatusProto {
                            file_id: Some(42),
                            ..Default::default()
                        }),
                    }
                    .encode_to_vec(),
                    "addBlock" => AddBlockResponseProto {
                        block: located(vec![
                            locations[0].clone(),
                            bad.clone(),
                            locations[1].clone(),
                        ]),
                    }
                    .encode_to_vec(),
                    "getAdditionalDatanode" => {
                        let r =
                            GetAdditionalDatanodeRequestProto::decode(request.message.as_slice())
                                .unwrap();
                        assert_eq!(r.file_id, Some(42));
                        assert_eq!(r.existings.len(), 2);
                        assert_eq!(r.excludes, vec![bad.clone()]);
                        assert_eq!(r.num_additional_nodes, 1);
                        if !enough {
                            return Err(hadoop_ipc::RpcError::new(
                                "java.io.IOException",
                                "insufficient eligible targets",
                            ));
                        }
                        GetAdditionalDatanodeResponseProto {
                            block: located(locations.clone()),
                        }
                        .encode_to_vec()
                    }
                    "updatePipeline" => {
                        let r =
                            UpdatePipelineRequestProto::decode(request.message.as_slice()).unwrap();
                        assert_eq!(r.old_block.block_id, r.new_block.block_id);
                        assert_eq!(r.old_block.generation_stamp, r.new_block.generation_stamp);
                        assert_eq!(r.new_nodes.len(), 3);
                        assert_eq!(r.new_block.num_bytes, Some(expected.len() as u64));
                        for store in &copies {
                            assert_eq!(store.read_block(&id).unwrap(), expected);
                        }
                        committed.store(true, Ordering::Relaxed);
                        UpdatePipelineResponseProto {}.encode_to_vec()
                    }
                    "complete" => {
                        assert!(enough && committed.load(Ordering::Relaxed));
                        CompleteResponseProto { result: true }.encode_to_vec()
                    }
                    method => panic!("unexpected recovery RPC {method}"),
                })
            },
        )
        .unwrap();
    });
    let mut client = HdfsClient::connect(addr, "alice").unwrap();
    let result = client.put(
        "/recover",
        &mut data.as_slice(),
        &WriteOptions {
            block_size: 16_384,
            ..Default::default()
        },
    );
    assert_eq!(result.is_ok(), enough);
    assert_eq!(verified.load(Ordering::Relaxed), enough);
    assert_eq!(
        stores[0]
            .read_block(&BlockId::new("BP-recovery", 1, 7))
            .unwrap(),
        data
    );
    assert_eq!(
        stores[1]
            .read_block(&BlockId::new("BP-recovery", 1, 7))
            .unwrap(),
        data
    );
    drop(client);
    server.join().unwrap();
    fault.join().unwrap();
    stop.store(true, Ordering::Relaxed);
    for worker in workers {
        worker.join().unwrap();
    }
    let _ = std::fs::remove_dir_all(root);
}
#[test]
fn interrupted_pipeline_replays_survivors_adds_replacement_and_commits() {
    recovery_case(true);
}
#[test]
fn insufficient_targets_preserve_healthy_replicas_without_completing() {
    recovery_case(false);
}
