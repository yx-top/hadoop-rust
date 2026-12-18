# Native HDFS client

`hadoop-client` talks to a NameNode through Hadoop IPC v9 and to DataNodes
through DataTransferProtocol v28. It runs without Java. SIMPLE authentication
uses the supplied user name. Block tokens, SASL, encrypted files and erasure-coded
files are outside this implementation.

For native mutual TLS use `HdfsClient::connect_tls(address, user, &identity)`
where `identity` is `hadoop_ipc::tls::ClientIdentity::from_dir(directory, server_name)`.
This secures both NameNode RPC and DataNode block transfer, with no plaintext
fallback. If the DataNode server name differs, call `set_transfer_tls` with a
separate identity. CLI equivalents are `--tls-dir DIR --tls-name DNS_NAME`
and optional `--transfer-tls-name DATANODE_DNS_NAME`. The certificate principal
must equal `-user`; changing the username cannot impersonate another principal.
See `../ipc/README.md` for certificate layout and native protocol boundaries.

```rust,no_run
use hadoop_client::{HdfsClient, WriteOptions};
use std::fs::File;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut client = HdfsClient::connect("127.0.0.1:9000", "alice")?;
    client.mkdirs("/demo", true)?;
    client.put("/demo/input", &mut File::open("input.bin")?, &WriteOptions::default())?;
    client.get("/demo/input", &mut File::create("output.bin")?)?;
    Ok(())
}
```

Uploads buffer one block, defaulting to 1 MiB and replication three. The NameNode
selects the replica pipeline. Each `addBlock` carries the previously acknowledged
block and its actual length; `complete` carries the final block. Empty files use
`create` and `complete` without allocating a block. A failed upload returns an
error and leaves the file under construction. An application may use the public
generic `rpc` method with generated `hadoop_protocol` types for lease recovery.

Downloads stream each completed block to the writer and verify DataNode
checksums. Another replica is tried after a transport, checksum or truncation
failure. Directory listing follows continuation pages and rejects a page that
cannot advance.

Build and run the CLI:

```text
cargo build -p hadoop-client --bin hdfs
hdfs -fs hdfs://127.0.0.1:9000 -user alice fs -mkdir -p /demo
hdfs -fs hdfs://127.0.0.1:9000 -user alice -block-size 1048576 fs -put input.bin /demo/input
hdfs -fs hdfs://127.0.0.1:9000 -user alice fs -stat "%b %r %o %n" /demo/input
hdfs -fs hdfs://127.0.0.1:9000 -user alice fs -get /demo/input output.bin
```

`dfs` aliases `fs`. The CLI accepts global options before or after the command,
including `-Ddfs.blocksize=1048576`, `-Ddfs.replication=3` and
`-Dfs.defaultFS=hdfs://127.0.0.1:9000`. Relative HDFS paths resolve under
`/user/USER`. `-put` accepts stdin as `-`; `-cat` writes raw bytes to stdout.
`-put -f` overwrites HDFS files, and `-get -f` overwrites local files. The CLI
supports octal `-chmod`; deletion invokes the NameNode directly without Trash.

`cargo test -p hadoop-client` exercises real TCP IPC, a three-DataNode pipeline,
three uploaded blocks, on-disk replicas, completion polling and download byte
equality. It also checks listing continuation, interrupted reads, CLI argument
handling and stat formatting.

Administration uses the same global connection and user options:

```text
hdfs -fs hdfs://127.0.0.1:9000 dfsadmin -safemode enter
hdfs -fs hdfs://127.0.0.1:9000 dfsadmin -safemode leave
hdfs -fs hdfs://127.0.0.1:9000 dfsadmin -report -live
hdfs -fs hdfs://127.0.0.1:9000 dfsadmin -setQuota 10000 /demo
hdfs -fs hdfs://127.0.0.1:9000 dfsadmin -setSpaceQuota 2g /demo
hdfs -fs hdfs://127.0.0.1:9000 dfsadmin -clrQuota /demo
hdfs -fs hdfs://127.0.0.1:9000 dfsadmin -clrSpaceQuota /demo
hdfs -fs hdfs://127.0.0.1:9000 dfs -count -q -h /demo
hdfs -fs hdfs://127.0.0.1:9000 dfs -du -s -h /demo
hdfs -fs hdfs://127.0.0.1:9000 dfs -test -e /demo/input
hdfs -fs hdfs://127.0.0.1:9000 dfs -tail /demo/input
```

`-safemode` accepts `enter`, `leave`, `get`, `forceExit`, and `wait`. Report
filters include live, dead, decommissioning, enteringmaintenance, and
inmaintenance. `-getQuotaUsage` and `-getContentSummary` work under either
`dfsadmin` or `dfs`. Space quota suffixes use powers of 1024. SDK
`set_quota(path, namespace, space)` takes `None` to preserve a quota and
`Some(-1)` to clear it, matching Hadoop's wire sentinels.

`-count -q` includes namespace and space quotas, `-count -u` prints only quotas,
and `-du` reports logical size and the space consumed by all replicas. `-test`
supports `-e`, `-d`, `-f`, `-s`, and `-z`; a false condition exits with code 1
without printing an error. `-touchz` creates a zero-block file or accepts an
existing empty regular file. `-tail` prints the final 1024 bytes; `-tail -f`
polls for size changes once per second until interrupted.

Snapshot operations are available as `dfsadmin -allowSnapshot DIR`,
`dfsadmin -disallowSnapshot DIR`, `dfs -createSnapshot DIR [NAME]`,
`dfs -renameSnapshot DIR OLD NEW`, and `dfs -deleteSnapshot DIR NAME`.
Read a snapshot with `dfs -cat /dir/.snapshot/name/file`; the client passes
snapshot paths to the NameNode unchanged. The SDK exposes matching
`allow_snapshot`, `disallow_snapshot`, `create_snapshot`, `rename_snapshot`, and
`delete_snapshot` methods.

`dfs -concat TARGET SOURCE...` joins files through the NameNode. Use
`dfs -truncate [-w] LENGTH PATH...` to truncate files; `-w` waits for
`isFileClosed` when the server starts asynchronous recovery. The SDK exposes
`concat`, `truncate`, and `is_file_closed`.

XAttrs use `set_xattr`, `get_xattrs`, `list_xattrs`, and `remove_xattr`, with
matching `dfs -setfattr -n NAME [-v VALUE] PATH`, `dfs -setfattr -x NAME PATH`,
and `dfs -getfattr [-n NAME|-d] [-e text|hex|base64] PATH` commands. Supported
namespaces are `user.` and administrator-only `trusted.`. Set values as text,
`0x` hex, or `0s` base64; use hex/base64 output to preserve arbitrary binary
bytes. SDK flags are `XATTR_CREATE=1`, `XATTR_REPLACE=2`, or both (`3`).

ACLs use SDK methods `get_acl_status`, `set_acl`, `modify_acl_entries`,
`remove_acl_entries`, `remove_acl`, and `remove_default_acl`. The text helpers
in `hadoop_client::acl` parse and format Hadoop ACL entries:

```sh
hdfs dfs -setfacl -m user:alice:r-x /shared
hdfs dfs -setfacl -m default:user:alice:rwx /shared
hdfs dfs -getfacl /shared
hdfs dfs -setfacl -x user:alice /shared
hdfs dfs -setfacl -k /shared
hdfs dfs -setfacl -b /shared
```

Use `--set 'user::rwx,user:alice:r-x,group::r--,other::---'` to replace an ACL.
Named-user permissions are limited by the access mask; an explicit named-user
match does not fall through to other permissions. Default ACLs inherit to new
children and are clipped by their creation permissions. The native NameNode
has no operating-system group resolver: it rejects named group ACL entries,
and does not infer owning-group membership from a user name. Non-owner users
without a named-user match use `other::` permissions. Administrator users
retain their existing bypass. Recursive `-setfacl -R` is not supported.


## Immutable write recovery and NameNode failover

Uploads retain one complete block buffer until the requested replica count succeeds. If a pipeline fails, the SDK replays that same pool/id/generation to each original endpoint separately. A terminal ACK confirms a healthy immutable replica, including a previously finalized identical replica. The SDK preserves those successes, excludes failing endpoints, requests only the missing count through `getAdditionalDatanode`, and writes replacements. It verifies the returned immutable identity, never accepts fewer requested copies, caps recovery at 128 endpoints, and applies the upload completion timeout between recovery operations. Socket timeouts bound an individual operation. A short bounded retry handles an old receive session still releasing its same-block lock. Once all replicas acknowledge, `updatePipeline` commits the same identity, length and successful locations before upload completion. An unavailable replacement, changed block identity, timeout or ambiguous metadata response stops upload without completing it or deleting healthy replicas. `abandon_block` is explicit; automatic failure never abandons an allocation. This is native recovery using full immutable block replay; Hadoop mutable-replica recovery stages and append-in-place are not implemented.

`HdfsClient::connect_failover(Vec<SocketAddr>, user, ClientConfig, optional_tls_identity)` accepts 1..32 explicit NameNode endpoints. Reconnection keeps the filesystem lease client name. Reads can retry another endpoint after a lost connection; explicit `StandbyException` rejections can also retry a mutation because that server rejected execution. A lost mutation response is returned as an error, and the next explicit operation reconnects. The SDK never guesses whether create/addBlock/rename or other writes committed after an I/O failure. Callers must inspect state before deciding what to do next. Authentication or arbitrary protocol errors are not treated as network failover. TLS keeps certificate validation on every endpoint and never falls back to SIMPLE.

The CLI accepts repeatable `--namenode-peer IP:PORT` in addition to the primary `-fs` address. HA CLI connections use five-second socket timeouts. With TLS, all NameNode certificates must match the configured `--tls-name`; the transfer identity/name can still be configured separately. For example:

```sh
hdfs -fs hdfs://127.0.0.1:9000 --namenode-peer 127.0.0.1:9001 fs -ls /
DIR=/bins bash tools/pipeline-e2e.sh
```

The pipeline regression uses a real NameNode, three healthy DataNodes and a proxy that drops actual packet data, then rejects replay. It checks replacement allocation, all three finalized byte-identical copies, and an exact download. SDK fault tests additionally prove insufficient-target failure retains already healthy replicas and never completes the file; failover tests prove an ambiguous mutation is not replayed.


## Native RS-6-3 erasure-coded containers

The SDK exposes `ec::EcOptions`, `HdfsClient::put_ec` and `get_ec`; CLI commands are `-putEC LOCAL DIRECTORY [CELL_BYTES]`, `-getEC DIRECTORY LOCAL`, and `-catEC DIRECTORY`. These create a native container directory containing ordinary HDFS shard files and a versioned manifest. They do not create official Hadoop striped files: Java DFSClient cannot transparently read these directories as a file, and the existing generic `get` still rejects official striped metadata. A NameNode EC policy, striped block-group allocation, distinct-node/rack placement and transparent LocatedStripedBlock support remain outside this implementation.

Encoding uses actual systematic Cauchy Reed-Solomon RS-6-3 over GF(256), primitive polynomial 0x11d, matching Hadoop 3.5.0 `RSUtil.genCauchyMatrix` and `RSRawEncoder`. Each stripe contains six data cells and three parity cells. The default cell size is 1 MiB (allowed 1..1 MiB); at most 4096 stripes are accepted. Final incomplete cells are zero-padded to the longest cell in that stripe, while the manifest retains the exact logical length. Empty objects have no stripes. Full stripes have 1.5x payload storage; physical tail padding, manifest replication and per-shard file metadata add overhead.

The manifest records every cell's SHA-256 and each stripe's original byte count. Missing, unreadable, truncated or checksum-invalid cells become erasures. Downloads reconstruct up to three cells per stripe, verify every reconstructed digest and parity, and emit only logical bytes after that stripe validates. Four erasures fail safely. CLI `-getEC` removes its newly created local output on failure and never replaces existing local files. Reconstruction is in memory and does not write repairs back to the source container.

Every shard uses ordinary replication-one HDFS writes, so the existing permissions, block capabilities, checksums and immutable pipeline recovery remain in force. The manifest uses replication three and therefore requires three eligible DataNodes. Shard placement follows the normal NameNode allocator; the three-erasure guarantee is per stripe, **not a guarantee of surviving three physical DataNode failures**. Without distinct-node/rack EC placement, a single node could hold more than three cells of a stripe. Keep the container's directory permissions as its access boundary; independently exposing parity cells reveals information about data cells.

Upload uses a CSPRNG-named private staging directory, owner-only shard permissions, a replicated manifest, and a final no-overwrite rename. Failures remove only that upload's private staging directory. Existing destinations are rejected. Run the real CLI regression with `DIR=/bins bash tools/ec-e2e.sh`; it covers multiple full stripes, a 137-byte tail, three cell losses in every stripe, four-loss failure, empty content and overwrite rejection.
