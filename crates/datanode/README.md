# Native DataNode

`hadoop-datanode` implements the Hadoop 3.5 DataTransferProtocol v28 subset in Rust 2024. It does not start or require a JVM.

```powershell
cargo run -p hadoop-datanode --bin datanode -- --bind 127.0.0.1:9866 --data-dir data/dn1
```

The server accepts TCP `WRITE_BLOCK` (80, `PIPELINE_SETUP_CREATE`) and `READ_BLOCK` (81). Requests and replies use Hadoop protobuf field numbers, varint-delimited operation messages, fixed packet headers, Hadoop CRC32/CRC32C chunk checksums and sequence-numbered `PipelineAckProto` replies. A write forwards packets to the next target before it returns aggregate downstream ACKs. A sync/terminal packet persists the data and checksums before SUCCESS. Finalized files use `POOL/blk_ID` and `POOL/blk_ID_GENERATION.meta`; the metadata header is the Hadoop version-1 two-byte version, checksum type byte and four-byte chunk size. Finalization publishes complete files using hard links without replacing existing replicas.

Use the blocking client API with NameNode-allocated identities and the ordered replica addresses:

```rust,no_run
use hadoop_datanode::{BlockId, transfer};
let id = BlockId::new("BP-example", 123, 1001);
let replicas = ["127.0.0.1:9866".parse().unwrap(), "127.0.0.1:9867".parse().unwrap()];
transfer::write_block(&replicas, &id, b"hello")?;
assert_eq!(transfer::read_block(replicas[0], &id, 0, 5)?, b"hello");
# Ok::<(), hadoop_datanode::DataNodeError>(())
```

`BlockStore::open(path, bytes_per_checksum)` reopens the on-disk store. `read_block`, `write_block`, `checksum_info`, `paths` and `delete_block` are available for local integration. Local full reads check every stored chunk. Network range reads stream bounded packets and verify every complete checksum chunk covering the requested range, including bytes outside the requested range within the first/last chunk. Corruption in unrelated chunks is detected by inventory scrubs or full reads. A wrong generation has no matching metadata and is rejected. Pool names permit only ASCII letters, digits, dash, underscore and dot (excluding `.` and `..`). Public writes reject a different payload for an existing identity.

Scope: the default is the unencrypted, unauthenticated SIMPLE data path for replicated blocks; optional native mutual TLS is described below. Registration, heartbeat, block reports and block allocation belong to the NameNode layer. Tokens, SASL, append, pipeline recovery, transfer/copy operations and erasure coding are not implemented. CREATE pipelines for different blocks run concurrently. Writes to the same physical block (pool/id, across generations) receive a busy response. Writes are limited to 128 MiB per block; protobuf/packet frames are capped at 16 MiB and socket I/O has timeouts. In-progress sync data lives under `.rbw` and is not served as finalized; unfinished pipelines are never promoted; terminal-ready sessions recover as described below. Tests verify schema packet bytes, three-replica ACKs and range reads, sync metadata, reopen/restart, immutable data, corrupt stored data, wire checksum failure and frame bounds. External Hadoop Java interoperability must be validated separately.

```powershell
cargo test -p hadoop-datanode
cargo fmt -p hadoop-datanode -- --check
cargo clippy -p hadoop-datanode --all-targets -- -D warnings
```

## DataNode reports and replica commands

The optional `--namenode 127.0.0.1:9000` starts an outgoing official Hadoop `DatanodeProtocol` IPC v9 SIMPLE session every `--heartbeat-seconds` (default 3). Each poll performs `versionRequest`, `registerDatanode`, `sendHeartbeat` and a full finalized block report. The identity persists in `datanode.uuid`. Use `--advertise IP:PORT` when binding an unspecified address and repeat `--peer IP:PORT` for each permitted replication target. The DataNode exposes only its data transfer listener; it does not add a filesystem or process administration listener.

```powershell
cargo run -p hadoop-datanode --bin datanode -- --bind 127.0.0.1:9866 --data-dir data/dn1 --namenode 127.0.0.1:9000 --peer 127.0.0.1:9867
```

A NameNode can share its existing IPC listener by creating `report::DatanodeRegistry::new(namespace_info, allowed_transfer_addresses)` and dispatching `registry.handle(&request)` before its client protocol handler. The result is `None` for other protocols. `snapshots()` exposes registered identities, latest heartbeat, storage reports and reported blocks by pool. `live_nodes(timeout)` filters out expired heartbeat entries. Registration rejects addresses outside the configured allowlist and mismatched namespace/cluster identities.

`registry.enqueue_invalidate(uuid, pool, Vec<BlockProto>)` queues an official INVALIDATE BlockCommand. `enqueue_transfer(uuid, pool, blocks, Vec<DatanodeInfosProto>)` queues official TRANSFER commands with one target group per block, restricted to the same node allowlist. The next DataNode poll executes those commands, forwarding verified surviving data to permitted peers and reporting the new inventory. Invalidating an old generation preserves the current replica. `BlockStore::inventory()` scans finalized metadata, verifies CRCs and returns `InventoryBlock { id, len, corrupt }`; corrupt replicas remain visible through reportBadBlocks and full reports, with the registry preserving their bad mark until removal is confirmed.

This subset handles one namespace, finalized replicas, a single full-report RPC and Hadoop's legacy `BlockListAsLongs` format. Set NamespaceInfo capabilities to 0; compressed block buffers, in-progress reports, incremental reports, report lease enforcement, persistent command queues and HA are not implemented. Commands are delivered once per heartbeat; the NameNode must re-evaluate inventory and requeue unfinished work after failures. Replica scheduling, policy and durable file/block ownership remain NameNode responsibilities. Storage usage and real filesystem capacity/available space are reported via fs2. SIMPLE provides no authentication, so the shared NameNode listener must remain on loopback or an isolated network. The allowlists restrict operation targets but do not authenticate a caller.

Reporter polling sends heartbeat before checksum inspection, processes every queued command even if a previous transfer fails, then reports one updated inventory. CRC results are cached against data and metadata sizes/modification times for up to 30 seconds; changed files are checked immediately and periodic scrubs verify unchanged files using a bounded chunk buffer. Wire reads always verify checksums. Corrupt identities are sent through official reportBadBlocks before the full report, and the registry preserves their corrupt mark until removal is reported. They remain visible for cleanup and cannot be selected as healthy sources. The standalone encode_blocks helper still omits corrupt entries. A missing metadata file retains its last known corrupt identity until explicit invalidation removes the data. Read-detected corruption also marks cached inventory bad. Content corruption that preserves timestamps may remain undetected until the next scrub, at most 30 seconds. One bad block does not stop unrelated invalidations or reporting.

The default data listener permits eight active connection workers; transfer::serve_listener_with_limit accepts limits from 1 to 128. Excess connections close immediately. Different blocks progress independently; a same-block network writer receives a busy response instead of waiting around a pipeline cycle. Local writes and invalidations serialize with that block's receiver, and terminal publication reuses the receiver's guard without reacquiring it. No store-wide lock is held across network operations. Socket operations time out, and a write session has a 120-second deadline checked between packets.

Integration tests run real IPC sessions for registration, heartbeat and inventory, then exercise official TRANSFER to rebuild a replica and INVALIDATE to remove the failed source. No Java interoperability claim is made for the full DataNode service.



Incoming packets append data and CRCs incrementally. Only the previous incomplete checksum chunk is recomputed when another packet extends it; receiver memory retains that chunk and the current packet, and finalized data is published directly from staging without rewriting the block. Sync packets flush and sync data plus checksums before acknowledgment. Terminal packets publish only after downstream acknowledgments succeed. Errors and disconnects remove that connection's private staging files; process-crash sessions without terminal intent remain unserved and cannot prevent a fresh uniquely named retry session.


## Crash consistency and range reads

A store holds an OS exclusive lock on `.datanode.lock` for its lifetime. Clones and repeated same-process opens share the directory lock and per-block lock registry; a competing process fails at open. File publication requires hard-link support on the store filesystem. Terminal-ready data and metadata are checked and synced before a small `COMMIT` intent record is synced, followed by directory entries on Unix. Canonical checksum/data links are installed without replacement, synced, and verified before removing and syncing the intent. Acknowledgment follows publication. Recovery on the next exclusive open completes missing links or accepts identical existing files. Conflicting content, a different generation, malformed intent or checksum damage fails closed; an operator must inspect those files rather than silently discarding a committed replica. Incomplete staging without `COMMIT` is deliberately retained unserved for inspection; automatic garbage collection is not provided. Invalidation is serialized with publication and syncs the containing directory, and completed intents cannot resurrect deleted blocks. Unix directory fsync provides the power-loss ordering; Windows tests cover process-crash recovery but directory durability across power loss is not guaranteed by this implementation.

Replaying an identical completed CREATE is accepted after the new stream is fully checked; conflicting data is rejected. The library's default pipeline policy permits loopback numeric addresses only. The executable checks every requested pipeline target against the exact repeated `--peer IP:PORT` list before opening any downstream socket. An empty CLI peer list permits no downstream targets. Ports, addresses and entire target lists are validated before connecting; DNS and implicit redirects are not used.

## Native mutual TLS

The executable permits SIMPLE by default only when its bind address and optional NameNode address are loopback. A wildcard or other non-loopback `--bind` requires transfer mTLS; a non-loopback `--namenode` requires reporter mTLS. An operator may explicitly opt into an isolated-network SIMPLE deployment with `--allow-insecure-simple`. This override does not permit mixed TLS/plaintext operation: whenever `--namenode` is present and either TLS channel is configured, both reporter TLS and block transfer TLS must be configured. Invalid combinations fail before opening the data directory, loading credentials or creating a listener. Loopback SIMPLE regressions remain available without additional flags.

`--namenode-tls-dir DIR --namenode-tls-name DNS_NAME` requires TLS 1.3 mutual authentication for outgoing NameNode IPC. `DIR` contains `ca.pem`, `cert.pem`, and `key.pem`. `--transfer-tls-dir DIR --transfer-tls-name DNS_NAME` requires mutual TLS for every incoming block connection and outgoing pipeline or commanded replication. Its directory additionally contains `principals`, one `SHA256_HEX USER` pair per authorized client leaf certificate. All transfer peers must have certificates valid for the configured transfer DNS name (a shared service DNS SAN can be used). Certificate errors, unknown principals and plaintext clients fail closed; there is no plaintext retry. Only authenticated `namenode` and `datanode` principals receive internal service access. Other authorized certificate principals require a NameNode-issued block capability matching their exact principal, block pool/id/generation, READ or WRITE operation, and expiry. Configure the same raw secret (32..4096 bytes) on NameNode and DataNodes with `--block-token-key-file FILE`; this flag requires transfer TLS. Without a signer, ordinary TLS users are denied even if their certificates are trusted. Capabilities last at most 900 seconds and carry an HMAC-SHA256 identifier/MAC in the official `BaseHeaderProto.token` / `TokenProto` envelope. Signature comparison is constant-time. The native identifier is not Java Hadoop's BlockTokenIdentifier format. Tokens cannot authorize another operation, generation, block or certificate principal. User permissions must be checked by the NameNode before it issues the token; already issued access lasts until expiry unless the shared key is replaced. Protect the shared signing key and service certificates as privileged credentials; automated key rotation is not implemented.

The public SIMPLE APIs remain available. TLS integrations use `BlockStore::with_transfer_tls`, `transfer::read_block_with_tls`, `transfer::write_block_with_tls`, and `NamenodeReporter::poll_with_tls`. Ordinary user clients use `transfer::read_block_authorized` / `write_block_authorized` with the token returned by NameNode block lookup/allocation. NameNode integration uses `token::BlockTokenSigner::from_key` and `issue(&BlockId, principal, BlockAccess::{Read,Write}, ttl_seconds)` after filesystem authorization. DataNodes receive the signer through `BlockStore::with_block_token_signer`. Server identities and client identities come from `hadoop_ipc::tls::{ServerIdentity, ClientIdentity}`. These native transports are not Hadoop SASL/Kerberos or Java DataTransfer encryption interoperability.


## Automatic NameNode selection and command fencing

Repeat `--namenode-peer IP:PORT` after the primary `--namenode` to configure up to 32 ordered NameNode endpoints. The reporter prefers the last successful active and tries the others when unavailable, standby or stale. All endpoints use the same configured TLS identity and DNS name; every non-loopback endpoint requires TLS or the explicit SIMPLE override. Library integrations use `report::ReporterFailover` with the unchanged `NamenodeReporter` struct.

Each successful heartbeat must report ACTIVE and a nondecreasing `ha_status.txid`, which the native HA NameNode uses as its leadership epoch. The DataNode syncs `.namenode-epoch` containing its namespace, active address and highest observed epoch. Another address must carry a strictly higher epoch; stale leaders, same-epoch conflicting addresses and different namespaces fail closed, including after restart. Do not delete this file during normal failover. A single legacy NameNode with epoch zero remains supported, but automatic failover requires strictly increasing native epochs.

Commands expire ten seconds after the poll begins, and are checked before every block action. Invalidation checks again after acquiring the block lock and retains the authority guard through unlink/fsync, preventing an observed epoch change from racing destructive work. Replication checks again after its local checksum read; completed immutable replicas are never removed merely because a transfer failed. One already-started network replication may finish after its command deadline; it can only add a verified immutable replica. Newer observed epochs cancel old batches. This mechanism requires NameNodes to enforce leadership leases/quorum fencing: a DataNode cannot infer an unobserved higher epoch during a partition from heartbeat contents alone.


## Reed-Solomon codec

`erasure::ReedSolomon::rs_6_3()` provides a real systematic Cauchy RS encoder, parity verification and erasure reconstruction over GF(256)/0x11d. `new(data, parity)` supports data dimensions 1..32 and total units up to 255. The Cauchy matrix and parity bytes are tested against a fixture generated by the unmodified Hadoop 3.5.0 Java `RSUtil` / `RSRawEncoder`; all 84 ways to erase three of nine cells are checked. This codec is used by the client's native EC container commands. DataNodes store those shards through their ordinary verified immutable block path; this does not add official Hadoop striped-block group semantics or Java-transparent EC file support.
