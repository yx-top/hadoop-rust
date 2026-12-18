# Native quorum journal and classic Hadoop protocol subset

The crate has two explicit server modes. `JournalServer::start` preserves the classic
Hadoop QJournal subset described below. `JournalServer::start_secure` exposes only
an authenticated native log API; it rejects **every** classic RPC, including format
and newEpoch. Authenticated mode supports manual promotion and quorum lease owners.

## Native NameNode integration

```rust,ignore
use hadoop_journal::{NativeQuorum, Journal, JournalServer};
let server = JournalServer::start_secure(address, Journal::open(directory)?, key)?;
let mut log = NativeQuorum::create_or_recover(addresses, "CID-cluster", "edits", key)?;
let replay_from = if let Some(image) = log.checkpoint_image()? {
    let next = image.txid + 1;
    restore_namespace(image.txid, image.records)?;
    next
} else { 1 };
for record in log.committed_transactions(replay_from)? { apply(record.txid, record.records)?; }
log.check_active()?;
let txid = log.append(opaque_operation)?; // only now publish the namespace change
```

The exported methods are `create_or_recover(Vec<SocketAddr>, &str cluster_id,
&str journal_id, &str shared_token)`, `append(Vec<u8>) -> Result<u64>`,
`check_active(&mut self) -> Result<()>`, `last_txid(&self) -> u64`,
`epoch(&self) -> u64`, `recover(&mut self) -> Result<()>`,
`committed_transactions(&mut self, from_txid: u64) -> Result<Vec<OpaqueTransaction>>`,
`committed_page(&mut self, from_txid: u64, limit: usize) -> Result<Vec<OpaqueTransaction>>`,
and `catch_up(&mut self) -> Result<()>`. `OpaqueTransaction` exposes `txid` and
`records`. `committed_page` accepts exactly one record and bounds reader memory; the
convenience full-range Vec API naturally allocates the requested result.

For three local servers, write the **same** random key (32..4096 UTF-8 bytes) to a
private file, then run these commands in three processes:

```sh
journalnode --dir /private/jn1 --bind 127.0.0.1:8485 --native-key-file /private/journal.key
journalnode --dir /private/jn2 --bind 127.0.0.1:8486 --native-key-file /private/journal.key
journalnode --dir /private/jn3 --bind 127.0.0.1:8487 --native-key-file /private/journal.key
```

The CLI strips a trailing CR/LF from the key file. The library uses the exact key
string. Supply the three stable socket addresses to the NameNode. Cluster ID,
journal ID and sorted fixed membership are persisted and must match on every
subsequent call; node replacement reuses the same storage identity and endpoint.
There is no implicit format/reset of an established native cluster.

## Commit, recovery and manual handoff

Native records live in an indexed redb table keyed by txid, separate from the classic
QJournal snapshot frames. Each accepted record and each promise/commit watermark
uses a redb transaction with `Durability::Immediate`. Appending writes only that
record and small metadata, never a serialized copy of the whole history. There is
no lifetime record-count or 4 MiB log cap. Ordinary storage capacity and u64 txids
bound growth. Checkpoints atomically reclaim covered records; freed redb pages are
reused by subsequent writes, although file size does not necessarily shrink.

`append` first obtains durable accept acknowledgements from a fixed-membership
majority, then durable commit-watermark acknowledgements from a majority, and only
then returns the txid. The NameNode must publish changes only after success. A
failed mutation poisons the writer; its last successful txid remains unchanged and
it refuses further publication/checks until explicit recovery. An uncertain write
may already be chosen and therefore may appear after recovery even though its
caller received an error. Never interpret an error as rollback; callers needing
retry deduplication must put an operation ID in their opaque transaction.

Promotion obtains a higher durable promised epoch from a quorum, scans pages from
a quorum, chooses the highest accepted ballot at every slot, installs that prefix
in the new epoch, seals the recovered tail and commits it to a majority. Prefix
installation rejects replacement of committed or same-epoch accepted values.
Interrupted recovery can be recovered again. A minority-only suffix can be adopted
when observed or discarded when absent from the prepare quorum, but a chosen
majority value is preserved. `catch_up` repairs reachable lagging nodes in bounded
pages and seals obsolete unchosen tails. It succeeds on quorum progress; an offline
node is not reported as repaired. A static `read_committed(...)` convenience reader
is also available and does not acquire a new writer epoch.

For manual handoff: stop the old NameNode process, promote/recover the new process,
replay its committed ordered prefix, then expose it as active. `check_active` is a
quorum observation of the current promised epoch, not a lease. It cannot prevent a
new promotion immediately after the check or fence already issued DataNode commands.
External process isolation is required; no automatic election, external fencing,
Byzantine tolerance or Kerberos interoperability is claimed. Nodes assume correct
nonmalicious shared-key holders and local storage that honors fsync.

## Authenticated endpoint and limits

The native RPC uses HMAC-SHA256 request/response authentication with distinct domains,
random client nonces, a 30-second clock window, a random per-server boot challenge,
and a bounded replay cache. It never transmits the shared key. Responses authenticate
the matching request nonce. Packets cannot be replayed to another boot/server.
The key must be random and secret; every holder is authorized to operate the log.
Logs remain visible to network observers: use a trusted private network or an
externally authenticated encrypted tunnel for confidentiality. Clock skew beyond
30 seconds fails closed. There is no fallback to unauthenticated classic mutation.

Resource limits are 3..9 fixed nodes, 8 MiB per opaque transaction or checkpoint, one record per
page, 16 MiB IPC frames, 16 concurrent connections, 64 requests per native connection,
3-second idle reads, 10-second native I/O timeouts, 32 MiB redb cache, and 65536 live
request nonces per server/30-second window. The server rejects overload; it does not
silently drop durability guarantees. Native recovery scans/indexes incrementally and
has no lifetime full-log frame. An earlier experimental frame-backed native store is
rejected rather than silently replaced with an empty database.

## Classic protocol scope

The unmodified QJournalProtocol.proto is pinned to Apache Hadoop 3.5.0 commit
dbcc7cd797100e6b32cd84f85b53a5193a5f9af0, blob
b0a5a19f8ec7ac543408368a6e7bb71449fcf2da. protox/prost-build compile it with no JVM
or protoc, importing schemas from the sibling protocol crate.

Classic RPCs remain isFormatted, format, getJournalState, newEpoch, startLogSegment,
journal, heartbeat, finalizeLogSegment and getEditLogManifest over IPC v9 SIMPLE.
Its CRC snapshot format (64 MiB state limit), epochs, serials and txid validation
remain separate. It does not implement Hadoop prepareRecovery/acceptRecovery,
HTTP log fetch, getJournaledEdits cache, upgrades, purge or original edits disk
format. Native recovery is a distinct protocol, not Hadoop QJM recovery wire
interoperability. Classic mode should be confined to a trusted local network.

Tests cover real three-node TCP operation, majority loss, stale writer fencing,
restart/rejoin, chosen-but-uncommitted writes, interrupted recovery, authenticated
classic rejection, packet replay rejection across boots/servers, and a 5 MiB history
with paged recovery and catch-up. No production soak or upstream JVM differential
compatibility is claimed.

## Quorum leases for automatic candidates

`NativeQuorum::acquire_leased(addresses, cluster_id, journal_id, key, Duration)`
supports 1..=30 seconds; ten seconds is a useful starting point. Every attempt uses
a fresh random owner. Live durable grants block other owners and higher epochs:
polling cannot preempt an owner renewing on a majority. The static
`NativeQuorum::probe(addresses, cluster_id, journal_id, key)` observes a quorum
without changing epochs or leases. Once the owner stops renewing and grants expire,
another candidate can acquire a higher epoch and recover. Competing candidates
retry with randomized backoff.

`renew_lease(&mut self) -> Result<Duration>` returns conservative remaining local
lifetime calculated from request start, reserving ten percent for clock-rate drift
and scheduling. `lease_valid(&self) -> bool` checks the local deadline and poisoned
state. Renew before half the lease elapses. Renewal failure invalidates the writer.
Every NameNode read, command dispatch, and publication must also check the local
lease; a long process pause cannot resume serving blindly. Recovery renews between
pages. Very slow operations can fail and require reacquisition.

Lease mode is permanent: `create_or_recover` cannot downgrade it, even after expiry.
A restarted node quarantines its durable grant for the maximum thirty seconds from
its first request. Simultaneous JournalNode restarts can delay promotion. Expiry
uses monotonic clocks and assumes less than ten percent relative clock-rate error,
including host sleep/suspend. Arbitrary clock discontinuities and Byzantine key
holders are outside this model. Lease checking cannot cancel already-issued
DataNode commands; applications must independently fence their effects when needed.

## Checkpoint and compacted recovery

`NativeCheckpoint { txid: u64, records: Vec<u8> }` is exported at crate root.
`checkpoint_image(&mut self) -> Result<Option<NativeCheckpoint>>` returns the settled
committed prefix image. Restore it first, then replay
`committed_transactions(image.txid + 1)` (or start at one without an image).

`checkpoint(Vec<u8>) -> Result<u64>` snapshots current `last_txid`, writes the image,
SHA-256 digest, prefix watermark and prefix deletion in one immediate transaction
per accepting node, and returns after a majority accepts. Callers supply a correct,
deterministic image of exactly that prefix. Empty images and txid zero are rejected.
Different images at the same txid fail closed. Quorum loss poisons the writer and
has uncertain-result semantics. Freed redb pages are reused; file size may stay high.

Recovery propagates the highest verified checkpoint observed on a quorum, then
recovers the suffix using per-slot accepted ballots. An interrupted minority
checkpoint covers an already committed prefix; remaining nodes retain either that
prefix or an image. `catch_up` transfers the image before missing suffix records.
Compacted txid reads fail; they do not synthesize old edits. Damaged or missing
checkpoints are rejected, never replaced with an empty namespace.

Native v2 uses `org.hadoop.rust.NativeJournal.v2`, a distinct wire protocol. v1 nodes
reject these calls, so mixed deployments require a v2 quorum and cannot silently
weaken fencing. Indexed v1 storage migrates on its first successful v2 request.
The same transaction replaces v1 metadata with a downgrade rejection marker; older
binaries fail rather than ignore new leases or snapshots. Keep an offline backup
before upgrading; downgrade is unsupported. Classic Hadoop RPC remains unchanged.

Eight MiB is a per-record/image bound, not a lifetime history bound. Larger objects
require a future streaming protocol. Multiple ordinary appends do not provide an
atomic transaction for the group. Tests include large records, snapshot reclamation,
interrupted checkpoint recovery, corrupt-image rejection, polling-resistant leases
and restarted-node quarantine.
