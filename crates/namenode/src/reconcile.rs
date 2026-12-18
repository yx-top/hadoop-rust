//! Reconcile only namespace-owned replicas and explicit retirement tombstones.
use crate::{NameNode, namespace::Block};
use anyhow::{Result, anyhow};
use hadoop_datanode::report::NodeSnapshot;
use hadoop_protocol::{BlockProto, DatanodeInfoProto, DatanodeInfosProto};
use std::{
    collections::BTreeMap,
    net::SocketAddr,
    time::{Duration, Instant},
};
const LIVE_FOR: Duration = Duration::from_secs(15);
const RETRY_AFTER: Duration = Duration::from_secs(5);
const MAX_COMMANDS: usize = 64;
const MAX_CACHE: usize = 4096;
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
enum CommandKey {
    Invalidate(u64, SocketAddr),
    Transfer(u64, SocketAddr, SocketAddr),
}
struct Retirement {
    seen: Instant,
    issued: Option<Instant>,
}
#[derive(Default)]
pub(crate) struct ReconcileState {
    retirements: BTreeMap<(u64, SocketAddr), Retirement>,
    commands: BTreeMap<CommandKey, Instant>,
    // (block, destination, source) stays pending until the source reports
    // after executing its heartbeat commands. A retry timer is not an ACK.
    transfers: BTreeMap<(u64, SocketAddr, SocketAddr), Instant>,
}
impl ReconcileState {
    fn available(&mut self, key: &CommandKey, now: Instant) -> bool {
        self.commands
            .retain(|_, sent| now.duration_since(*sent) < Duration::from_secs(60));
        !self
            .commands
            .get(key)
            .is_some_and(|sent| now.duration_since(*sent) < RETRY_AFTER)
            && self.commands.len() < MAX_CACHE
    }
    fn sent(&mut self, key: CommandKey, now: Instant) {
        self.commands.insert(key, now);
    }
}
fn address(n: &NodeSnapshot) -> Option<SocketAddr> {
    let id = &n.registration.datanode_id;
    Some(SocketAddr::new(
        id.ip_addr.parse().ok()?,
        u16::try_from(id.xfer_port).ok()?,
    ))
}
fn has_block(n: &NodeSnapshot, pool: &str, b: &Block) -> bool {
    n.reports.get(pool).is_some_and(|list| {
        list.iter().any(|r| {
            r.id.pool_id == pool
                && r.id.block_id == b.id
                && r.id.generation_stamp == b.generation()
                && r.len == b.len
                && !r.corrupt
        })
    })
}
fn contains_retired(n: &NodeSnapshot, pool: &str, id: u64, generation: u64) -> bool {
    n.reports.get(pool).is_some_and(|list| {
        list.iter().any(|r| {
            r.id.pool_id == pool && r.id.block_id == id && r.id.generation_stamp == generation
        })
    })
}
fn proto(id: u64, generation: u64, len: Option<u64>) -> BlockProto {
    BlockProto {
        block_id: id,
        gen_stamp: generation,
        num_bytes: len,
    }
}
impl NameNode {
    pub(crate) fn reconcile(&self) -> Result<()> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| anyhow!("state lock poisoned"))?;
        let mut progress = self
            .reconciliation
            .lock()
            .map_err(|_| anyhow!("reconciliation lock poisoned"))?;
        let now = Instant::now();
        // Several UUIDs can survive for a reinstalled endpoint. Only its newest full
        // report may authorize repair or acknowledge deletion.
        let mut nodes: BTreeMap<SocketAddr, NodeSnapshot> = BTreeMap::new();
        for node in self.registry.snapshots() {
            if node.last_heartbeat.elapsed() > LIVE_FOR || node.last_block_report.is_none() {
                continue;
            }
            let Some(addr) = address(&node) else { continue };
            if !self.targets.contains(&addr) {
                continue;
            }
            if nodes
                .get(&addr)
                .is_none_or(|old| old.last_block_report < node.last_block_report)
            {
                nodes.insert(addr, node);
            }
        }
        let pool = state.pool.clone();
        // An empty destination inventory can race a previously enqueued
        // TRANSFER. It cannot release a tombstone until the sender has
        // finished its batch and the destination has reported again.
        let mut in_flight = std::collections::BTreeSet::new();
        let ReconcileState {
            retirements,
            transfers,
            ..
        } = &mut *progress;
        transfers.retain(|&(id, target, source), issued| {
            let finished = nodes.get(&source).is_some_and(|n| {
                n.last_heartbeat > *issued
                    && n.last_block_report
                        .is_some_and(|report| report > n.last_heartbeat)
            });
            let key = (id, target);
            if !finished {
                in_flight.insert(key);
            } else if let Some(retirement) = retirements.get_mut(&key) {
                retirement.seen = now;
            }
            !finished
        });
        let desired: BTreeMap<u64, (&Block, bool)> = state
            .files
            .values()
            .flat_map(|f| {
                f.blocks
                    .iter()
                    .map(move |b| (b.id, (b, f.writer.is_none())))
            })
            .collect();
        let mut commands = 0;
        // Missing replicas are rebuilt from any verified surviving copy, including
        // a retired location whose replacement is not yet confirmed.
        for (b, closed) in desired.values() {
            if !closed || b.len == 0 {
                continue;
            }
            let source = nodes
                .iter()
                .filter(|(addr, n)| {
                    (b.nodes.contains(addr)
                        || state
                            .retired
                            .get(&b.id)
                            .is_some_and(|old| old.contains(addr)))
                        && has_block(n, &pool, b)
                })
                .min_by_key(|(a, _)| !b.nodes.contains(a));
            let Some((source_addr, source)) = source else {
                continue;
            };
            for target_addr in &b.nodes {
                if commands >= MAX_COMMANDS {
                    break;
                }
                let Some(target) = nodes.get(target_addr) else {
                    continue;
                };
                if has_block(target, &pool, b) {
                    continue;
                }
                // A finalized block is immutable. Never overwrite it with a
                // new transfer. With a verified survivor, evict a known bad
                // replica first, then wait for the empty inventory before repair.
                if target.reports.get(&pool).is_some_and(|blocks| {
                    blocks.iter().any(|i| {
                        i.corrupt
                            && i.id.pool_id == pool
                            && i.id.block_id == b.id
                            && i.id.generation_stamp == b.generation()
                    })
                }) {
                    let key = CommandKey::Invalidate(b.id, *target_addr);
                    if progress.available(&key, now) {
                        self.registry.enqueue_invalidate(
                            &target.registration.datanode_id.datanode_uuid,
                            &pool,
                            vec![proto(b.id, b.generation(), None)],
                        )?;
                        progress.sent(key, now);
                        commands += 1;
                    }
                    continue;
                }
                if contains_retired(target, &pool, b.id, b.generation()) {
                    continue;
                }
                let key = CommandKey::Transfer(b.id, *source_addr, *target_addr);
                if !progress.available(&key, now)
                    || progress.transfers.len() >= MAX_CACHE
                    || progress
                        .transfers
                        .contains_key(&(b.id, *target_addr, *source_addr))
                {
                    continue;
                }
                let target_info = DatanodeInfoProto {
                    id: target.registration.datanode_id.clone(),
                    ..Default::default()
                };
                self.registry.enqueue_transfer(
                    &source.registration.datanode_id.datanode_uuid,
                    &pool,
                    vec![proto(b.id, b.generation(), Some(b.len))],
                    vec![DatanodeInfosProto {
                        datanodes: vec![target_info],
                    }],
                )?;
                progress
                    .transfers
                    .insert((b.id, *target_addr, *source_addr), now);
                progress.sent(key, now);
                commands += 1;
            }
        }
        let mut confirmed = Vec::new();
        for (&id, addresses) in &state.retired {
            let generation = state.retired_generations.get(&id).copied().unwrap_or(id);
            for &addr in addresses {
                let key = (id, addr);
                progress.retirements.entry(key).or_insert(Retirement {
                    seen: now,
                    issued: None,
                });
                let Some(node) = nodes.get(&addr) else {
                    continue;
                };
                let safe = match desired.get(&id) {
                    Some((b, closed)) => {
                        *closed
                            && !b.nodes.contains(&addr)
                            && !b.nodes.is_empty()
                            && b.nodes
                                .iter()
                                .all(|a| nodes.get(a).is_some_and(|n| has_block(n, &pool, b)))
                    }
                    None => true,
                };
                if !safe {
                    continue;
                }
                let retirement = &progress.retirements[&key];
                let fresh = node.last_block_report.is_some_and(|reported| {
                    reported > retirement.seen
                        && retirement.issued.is_some_and(|issued| {
                            node.last_heartbeat > issued && reported > node.last_heartbeat
                        })
                });
                if fresh
                    && !in_flight.contains(&key)
                    && !contains_retired(node, &pool, id, generation)
                {
                    confirmed.push(key);
                    continue;
                }
                if commands >= MAX_COMMANDS {
                    continue;
                }
                let command = CommandKey::Invalidate(id, addr);
                if !progress.available(&command, now) {
                    continue;
                }
                self.registry.enqueue_invalidate(
                    &node.registration.datanode_id.datanode_uuid,
                    &pool,
                    vec![proto(id, generation, None)],
                )?;
                progress.sent(command, now);
                progress
                    .retirements
                    .get_mut(&key)
                    .expect("registered tombstone")
                    .issued = Some(now);
                commands += 1;
            }
        }
        if !confirmed.is_empty() {
            self.transact(&mut state, |next| {
                for (id, addr) in &confirmed {
                    if let Some(addresses) = next.retired.get_mut(id) {
                        addresses.retain(|a| a != addr);
                    }
                }
                next.retired.retain(|_, addresses| !addresses.is_empty());
                next.retired_generations
                    .retain(|id, _| next.retired.contains_key(id));
                Ok(((), None))
            })?;
            for key in confirmed {
                progress.retirements.remove(&key);
                progress
                    .commands
                    .remove(&CommandKey::Invalidate(key.0, key.1));
            }
        }
        progress.retirements.retain(|(id, addr), _| {
            state
                .retired
                .get(id)
                .is_some_and(|addresses| addresses.contains(addr))
        });
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::namespace::Inode;
    use hadoop_datanode::{
        BlockId,
        report::{InventoryBlock, PROTOCOL, encode_blocks},
    };
    use hadoop_ipc::Request;
    use hadoop_protocol::{self as p, hadoop::hdfs::datanode as d};
    use prost::Message;
    fn request<M: Message>(method: &str, message: M) -> Request {
        Request {
            protocol: PROTOCOL.into(),
            protocol_version: 1,
            method: method.into(),
            user: Some("datanode".into()),
            real_user: None,
            client_id: vec![1; 16],
            call_id: 0,
            retry_count: -1,
            message: message.encode_to_vec(),
        }
    }
    fn send<M: Message>(nn: &NameNode, method: &str, message: M) -> Vec<u8> {
        nn.registry
            .handle(&request(method, message))
            .unwrap()
            .unwrap()
    }
    fn register(nn: &NameNode, address: SocketAddr, uuid: &str) -> d::DatanodeRegistrationProto {
        let registration = d::DatanodeRegistrationProto {
            datanode_id: p::DatanodeIdProto {
                ip_addr: address.ip().to_string(),
                host_name: "local".into(),
                datanode_uuid: uuid.into(),
                xfer_port: u32::from(address.port()),
                ..Default::default()
            },
            storage_info: nn.registry.namespace().storage_info.clone(),
            ..Default::default()
        };
        send(
            nn,
            "registerDatanode",
            d::RegisterDatanodeRequestProto {
                registration: registration.clone(),
            },
        );
        registration
    }
    fn report(nn: &NameNode, r: &d::DatanodeRegistrationProto, blocks: &[(u64, u64)]) {
        let pool = nn.registry.namespace().block_pool_id.clone();
        let inventory: Vec<_> = blocks
            .iter()
            .map(|&(id, len)| InventoryBlock {
                id: BlockId::new(&pool, id, id),
                len,
                corrupt: false,
            })
            .collect();
        send(
            nn,
            "blockReport",
            d::BlockReportRequestProto {
                registration: r.clone(),
                block_pool_id: pool,
                reports: vec![d::StorageBlockReportProto {
                    storage: p::DatanodeStorageProto {
                        storage_uuid: format!("DS-{}", r.datanode_id.datanode_uuid),
                        ..Default::default()
                    },
                    blocks: encode_blocks(&inventory),
                    ..Default::default()
                }],
                context: None,
            },
        );
    }
    fn heartbeat(nn: &NameNode, r: &d::DatanodeRegistrationProto) -> Vec<d::DatanodeCommandProto> {
        let bytes = send(
            nn,
            "sendHeartbeat",
            d::HeartbeatRequestProto {
                registration: r.clone(),
                ..Default::default()
            },
        );
        d::HeartbeatResponseProto::decode(&*bytes).unwrap().cmds
    }
    #[test]
    fn corrupt_replica_waits_for_a_survivor_then_empty_report_before_repair() {
        let dir = tempfile::tempdir().unwrap();
        let a = "127.0.0.1:41001".parse().unwrap();
        let b = "127.0.0.1:41002".parse().unwrap();
        let nn = NameNode::open(dir.path(), vec![a, b]).unwrap();
        let ra = register(&nn, a, "a");
        let rb = register(&nn, b, "b");
        let mut f = Inode::new(101, "hdfs", 0o644);
        f.replication = 2;
        f.block_size = 512;
        f.blocks = vec![Block {
            generation_stamp: None,
            id: 777,
            len: 9,
            nodes: vec![a, b],
        }];
        nn.state.lock().unwrap().files.insert("/file".into(), f);
        report(&nn, &rb, &[(777, 9)]);
        send(
            &nn,
            "reportBadBlocks",
            d::ReportBadBlocksRequestProto {
                blocks: vec![p::LocatedBlockProto {
                    b: p::ExtendedBlockProto {
                        pool_id: nn.registry.namespace().block_pool_id.clone(),
                        block_id: 777,
                        generation_stamp: 777,
                        num_bytes: Some(9),
                    },
                    locs: vec![p::DatanodeInfoProto {
                        id: rb.datanode_id.clone(),
                        ..Default::default()
                    }],
                    corrupt: true,
                    ..Default::default()
                }],
            },
        );
        nn.reconcile().unwrap();
        assert!(heartbeat(&nn, &rb).is_empty());
        report(&nn, &ra, &[(777, 9)]);
        nn.reconcile().unwrap();
        assert!(heartbeat(&nn, &ra).is_empty());
        assert_eq!(heartbeat(&nn, &rb)[0].blk_cmd.as_ref().unwrap().action, 2);
        report(&nn, &rb, &[]);
        nn.reconcile().unwrap();
        assert_eq!(heartbeat(&nn, &ra)[0].blk_cmd.as_ref().unwrap().action, 1);
    }
    #[test]
    fn replacement_report_precedes_retirement_and_delete_is_report_confirmed() {
        let dir = tempfile::tempdir().unwrap();
        let a: SocketAddr = "127.0.0.1:41001".parse().unwrap();
        let b: SocketAddr = "127.0.0.1:41002".parse().unwrap();
        let c: SocketAddr = "127.0.0.1:41003".parse().unwrap();
        let nn = NameNode::open(dir.path(), vec![a, b, c]).unwrap();
        let ra = register(&nn, a, "a");
        let rb = register(&nn, b, "b");
        let rc = register(&nn, c, "c");
        {
            let mut s = nn.state.lock().unwrap();
            let mut f = Inode::new(100, "hdfs", 0o644);
            f.replication = 1;
            f.block_size = 1024;
            f.blocks = vec![Block {
                generation_stamp: None,
                id: 777,
                len: 9,
                nodes: vec![b],
            }];
            nn.transact(&mut s, |state| {
                state.files.insert("/file".into(), f);
                state.retired.insert(777, vec![a]);
                Ok(((), None))
            })
            .unwrap();
        }
        report(&nn, &ra, &[(777, 9)]);
        report(&nn, &rb, &[]);
        report(&nn, &rc, &[(888, 4)]);
        nn.reconcile().unwrap();
        let commands = heartbeat(&nn, &ra);
        assert_eq!(commands.len(), 1);
        let command = commands[0].blk_cmd.as_ref().unwrap();
        assert_eq!(command.action, 1);
        assert_eq!(command.targets[0].datanodes[0].id.datanode_uuid, "b");
        assert!(heartbeat(&nn, &rc).is_empty());
        assert!(nn.state.lock().unwrap().retired.contains_key(&777));
        // Repeated reconciliation cannot enqueue the same transfer again immediately.
        nn.reconcile().unwrap();
        assert!(heartbeat(&nn, &ra).is_empty());
        report(&nn, &rb, &[(777, 9)]);
        nn.reconcile().unwrap();
        let commands = heartbeat(&nn, &ra);
        assert_eq!(commands.len(), 1);
        assert_eq!(commands[0].blk_cmd.as_ref().unwrap().action, 2);
        assert!(nn.state.lock().unwrap().retired.contains_key(&777));
        // A full report after INVALIDATE acknowledges physical removal.
        report(&nn, &ra, &[]);
        nn.reconcile().unwrap();
        assert!(!nn.state.lock().unwrap().retired.contains_key(&777));
        drop(nn);
        let reopened = NameNode::open(dir.path(), vec![a, b, c]).unwrap();
        assert!(reopened.state.lock().unwrap().retired.is_empty());
    }
    #[test]
    fn deletion_waits_for_prior_repair_and_another_target_report() {
        let dir = tempfile::tempdir().unwrap();
        let a = "127.0.0.1:42001".parse().unwrap();
        let b = "127.0.0.1:42002".parse().unwrap();
        let nn = NameNode::open(dir.path(), vec![a, b]).unwrap();
        let ra = register(&nn, a, "source");
        let rb = register(&nn, b, "target");
        let mut f = Inode::new(101, "hdfs", 0o644);
        f.replication = 2;
        f.block_size = 512;
        f.blocks = vec![Block {
            generation_stamp: None,
            id: 777,
            len: 9,
            nodes: vec![a, b],
        }];
        nn.state.lock().unwrap().files.insert("/file".into(), f);
        report(&nn, &ra, &[(777, 9)]);
        report(&nn, &rb, &[]);
        nn.reconcile().unwrap();
        assert_eq!(heartbeat(&nn, &ra)[0].blk_cmd.as_ref().unwrap().action, 1);
        // A has picked up a repair but hasn't delivered the block yet.
        {
            let mut s = nn.state.lock().unwrap();
            s.files.remove("/file");
            s.retired.insert(777, vec![a, b]);
        }
        nn.reconcile().unwrap();
        assert_eq!(heartbeat(&nn, &rb)[0].blk_cmd.as_ref().unwrap().action, 2);
        report(&nn, &rb, &[]);
        nn.reconcile().unwrap();
        assert!(nn.state.lock().unwrap().retired[&777].contains(&b));
        report(&nn, &ra, &[(777, 9)]);
        nn.reconcile().unwrap();
        assert!(nn.state.lock().unwrap().retired[&777].contains(&b));
        // The late replica is now visible. A second INVALIDATE must follow.
        report(&nn, &rb, &[(777, 9)]);
        nn.reconciliation
            .lock()
            .unwrap()
            .commands
            .remove(&CommandKey::Invalidate(777, b));
        nn.reconcile().unwrap();
        assert_eq!(heartbeat(&nn, &rb)[0].blk_cmd.as_ref().unwrap().action, 2);
        report(&nn, &rb, &[]);
        nn.reconcile().unwrap();
        assert!(!nn.state.lock().unwrap().retired[&777].contains(&b));
    }
    #[test]
    fn old_empty_report_never_acknowledges_a_new_tombstone() {
        let dir = tempfile::tempdir().unwrap();
        let a = "127.0.0.1:41101".parse().unwrap();
        let nn = NameNode::open(dir.path(), vec![a]).unwrap();
        let r = register(&nn, a, "a");
        report(&nn, &r, &[]);
        {
            let mut s = nn.state.lock().unwrap();
            nn.transact(&mut s, |state| {
                state.retired.insert(123, vec![a]);
                Ok(((), None))
            })
            .unwrap();
        }
        nn.reconcile().unwrap();
        assert!(nn.state.lock().unwrap().retired.contains_key(&123));
        // A report already in flight when the command was queued cannot
        // acknowledge it before the subsequent heartbeat delivers the command.
        report(&nn, &r, &[]);
        nn.reconcile().unwrap();
        assert!(nn.state.lock().unwrap().retired.contains_key(&123));
        let commands = heartbeat(&nn, &r);
        assert_eq!(commands.len(), 1);
        assert_eq!(
            commands[0].blk_cmd.as_ref().unwrap().blocks[0].block_id,
            123
        );
        nn.reconcile().unwrap();
        assert!(nn.state.lock().unwrap().retired.contains_key(&123));
        report(&nn, &r, &[]);
        nn.reconcile().unwrap();
        assert!(nn.state.lock().unwrap().retired.is_empty());
    }
    #[test]
    fn retired_address_that_is_still_desired_is_never_invalidated() {
        let dir = tempfile::tempdir().unwrap();
        let a = "127.0.0.1:41201".parse().unwrap();
        let nn = NameNode::open(dir.path(), vec![a]).unwrap();
        let r = register(&nn, a, "a");
        {
            let mut s = nn.state.lock().unwrap();
            let mut f = Inode::new(1, "hdfs", 0o644);
            f.replication = 1;
            f.blocks = vec![Block {
                generation_stamp: None,
                id: 50,
                len: 4,
                nodes: vec![a],
            }];
            s.files.insert("/x".into(), f);
            s.retired.insert(50, vec![a]);
        }
        report(&nn, &r, &[(50, 4)]);
        nn.reconcile().unwrap();
        assert!(heartbeat(&nn, &r).is_empty());
        assert!(nn.state.lock().unwrap().retired.contains_key(&50));
    }
    #[test]
    fn each_reconcile_has_a_command_budget() {
        let dir = tempfile::tempdir().unwrap();
        let addr = "127.0.0.1:41301".parse().unwrap();
        let nn = NameNode::open(dir.path(), vec![addr]).unwrap();
        let registration = register(&nn, addr, "budget");
        report(&nn, &registration, &[]);
        {
            let mut state = nn.state.lock().unwrap();
            for id in 1..=200 {
                state.retired.insert(id, vec![addr]);
            }
        }
        nn.reconcile().unwrap();
        assert_eq!(heartbeat(&nn, &registration).len(), MAX_COMMANDS);
        assert_eq!(nn.state.lock().unwrap().retired.len(), 200);
    }
}
