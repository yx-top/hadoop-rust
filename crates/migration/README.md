# Strict offline Hadoop 3.5.0 metadata migration

`hadoop-migration` converts a supported original Hadoop protobuf FSImage and finalized
binary EditLog segments to a verified, durable native import artifact. It never
starts a server, contacts a cluster, changes source files, or rewrites an existing
output. The NameNode owns the final import into its storage and block reports.

```sh
hdfs-migrate --image /copy/current/fsimage_0000000000000000023 \
  --version /copy/current/VERSION \
  --edits /copy/current/edits_0000000000000000024-0000000000000000031 \
  --output /imports/namespace.migration
hdfs-migrate --verify /imports/namespace.migration
```

Supply `--edits` repeatedly in transaction order. No edits are necessary when the
image is already at the desired finalized transaction. Copy a consistent, stopped
NameNode's metadata before conversion. An image checksum file at `<image>.md5` is
required, with Hadoop's `32-hex-digits *basename` format. The converter verifies it
before decoding the image, and verifies every selected edit frame's original CRC32.

The library entry point is
`migrate(image_path, version_path, edit_paths: &[PathBuf]) -> Result<MigrationSnapshot>`.
`MigrationSnapshot::save(path)` syncs a temporary artifact and atomically publishes
it without replacing an existing path. `MigrationSnapshot::load(path)` validates
the `HRMIG001` version, SHA-256 digest, namespace graph, inode/block uniqueness,
permissions, sizes, and allocator/generation watermarks. Publication uses a hard link
within the output directory; filesystems without hard-link support fail safely.
Freestanding `edits::replay(&mut snapshot, paths)` is transactional in memory: failures
leave the supplied snapshot unchanged.

The snapshot exports storage identity (`cluster_id`, `namespace_id`, `block_pool_id`,
layout and creation time), settled `transaction_id`, original `last_inode_id`,
`last_allocated_block_id`, `last_allocated_striped_block_id`, generation stamps v1/v2 and v1 limit, and
`Vec<hadoop_fsimage::Entry>`. Entries preserve inode IDs, paths, owner/group/mode,
replication, timestamps, block size, symlink target, and every block's original ID,
generation stamp and length. Full logical access/default ACLs preserve restrictive
masks, and user/trusted xattrs retain binary and empty values. Allocation counters retain deleted historical IDs;
the destination must import the counters rather than derive them from live objects.
Source basenames and SHA-256 digests record image, checksum, VERSION and edit inputs.

Hadoop 3.5 layout **-67**, protobuf FSImage version 1 with uncompressed, GzipCodec,
or DefaultCodec (zlib) sections, and
length-prefixed finalized EditLogs with zero layout flags are supported. Image and
VERSION namespace IDs must match. Images with snapshots/references, open files,
security/system/raw xattrs, quotas, nondefault storage policies, nonempty delegation secret/token
state, active cache pools/directives, custom/nondefault EC policy registries, or rolling upgrades are rejected
for migration. The listing viewer can still describe some ancillary sections it
explicitly ignores; migration uses the separate strict parser and cannot silently
drop them. Some ordinary upstream clusters therefore require these features/state
to be removed or separately supported before migration.

Default ancillary sections are accepted: an empty cache section with a valid next-ID
allocator and Hadoop's five built-in EC policies (ID-only or validated expanded
definitions). Persisted disabled policies and the default RS-6-3 policy enabled state
are recognized; missing states, removed/custom policies, altered schemas/cell sizes,
and enabling another policy are rejected. This normalizes unused default registry
metadata; actual EC files and directory policy xattrs remain unsupported. No
outer MigrationSnapshot fields or artifact version changed. Entry ACL/xattr fields
default to empty when reading older artifacts.

Compression is decoded per section with gzip CRC/ISIZE or zlib Adler verification.
Trailing/concatenated streams, unknown codecs, truncation, and cumulative expansion
beyond 512 MiB fail closed, including expansion in ancillary sections. The image
MD5 is verified over the original compressed container. A lower explicit budget is
available through `Image::parse_for_migration_with_limit`; it cannot raise the hard cap.

Replay supports segment boundaries, mkdir, create/append/close, symlink creation, contiguous replicated
block allocation/update, generation-stamp counters, delete, non-overwriting rename
(including the old move-into-directory form), owner, permission, times, and replication.
On settled files and directories, OP_SET_ACL (40) installs a validated logical
ACL and retains the group entry beneath the mask. An empty list restores group
permissions. OP_SET_XATTR (43) and OP_REMOVE_XATTR (44) handle user/trusted
attributes, reject unsupported namespaces and require the original RPC fields.
The upstream txid 93 to 96 test compares mask, group and remaining binary values
and rejects a changed namespace even after recomputing the frame CRC.
Create's overwrite flag is accepted only when the destination does not exist.
Close's original zero inode-ID sentinel retains the existing inode ID. Open-file
rename, concurrent attribute changes during create/append, truncate, concat,
overwrite/trash rename, embedded ACL/xattr features on creation, quota/security/cache/EC edits
and all unknown opcodes fail closed. Creating a child under an imported default ACL
also fails closed until inherited EditLog features are implemented. Close preserves
existing ACLs/xattrs and chmod updates the ACL owner/mask/other entries without
recalculating named permissions. All created files must be closed or deleted by
the final boundary. Existing symlinks in FSImage are preserved.

Segments must have contiguous txids internally and across inputs. A prefix already
covered by the image is CRC/framing checked without replaying its old operations;
the first new txid must be exactly image txid + 1. Truncated/in-progress tails,
duplicate/overlapping segments, missing transactions and corrupt frames are errors.
Original RPC retry identifiers are structurally checked; old clients must reconnect
to the new namespace after import, because their retry cache and client sessions
are not transferred. Block bytes and DataNode storage identity are not converted by
this crate, so a successful metadata artifact alone does not establish data access.

Inputs and artifacts are bounded to 512 MiB each, protobuf inode/string tables to
two million entries, individual edit frames to 16 MiB, and block arrays to one million
blocks. Conversion holds its resulting namespace in memory. Larger inputs, other
codecs and broader feature support need additional implementations.

Tests use the unchanged Apache Hadoop 3.5.0 `editsStored` binary and matching XML from
commit `dbcc7cd797100e6b32cd84f85b53a5193a5f9af0`. All 121 original frames are checked.
Positive cases retain original opcode payloads, txids and CRCs for contiguous selected
ranges, adding fresh segment boundary frames around them. They compare attributes,
compact block operations and a complete three-block file against the upstream XML.
The FSImage envelope in integration tests is produced from the pinned upstream
protobuf schema, not captured from a running JVM. Whole-fixture conversion intentionally
fails on unsupported security/other opcodes; no full-Hadoop migration parity is claimed.
