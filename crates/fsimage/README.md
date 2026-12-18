# Original Hadoop protobuf fsimage viewer

`hadoop-fsimage` reads original Hadoop HDFSIMG1 protobuf fsimages entirely in Rust.
It is separate from this workspace's native NameNode storage implementation.

```
cargo run -p hadoop-fsimage --bin fsimage-view -- --input fsimage_0000000000000000099
cargo run -p hadoop-fsimage --bin fsimage-view -- --input fsimage_0000000000000000099 --list
```

`Image::load(path)` reads a file and `Image::parse(bytes)` reads bytes. Both are
read-only. JSON output includes inode IDs and paths, files/directories/symlinks,
owner/group/mode, replication, logical sizes, timestamps, preferred block sizes,
block IDs/generation stamps/lengths, symlink targets, full logical ACL entries and
binary user/trusted xattrs. List output is TSV.

The parser validates HDFSIMG1 magic, the big-endian summary trailer, delimited
protobuf summary, on-disk version 1, Hadoop 3.5 layout version -67, indexed section
bounds/nonoverlap/full coverage, string-table mask bits 0 or 3, and the namespace
parent graph. It rejects duplicate inode/string IDs, unreachable nodes, cycles,
missing children, duplicate paths, unresolved users/groups, bad protobuf framing,
unknown protobuf fields and missing required fields. All supported section messages
are checked against embedded upstream descriptors before typed decoding.

Uncompressed, Hadoop GzipCodec and DefaultCodec (zlib) sections are supported.
Each indexed section has its own compression stream. Decoding verifies gzip
CRC/ISIZE or zlib Adler checksums and rejects truncated, trailing or concatenated
streams. Unknown codecs and unknown layout versions,
subsections from parallel image writers, snapshots/snapshot references, under
construction files, security/system/raw xattrs, and erasure-coded/striped files explicitly fail.
Empty snapshot/reference/construction sections are accepted. Known secret-manager,
cache-manager and erasure-policy metadata are decoded to validate framing, then
excluded from namespace output; their section names appear in ignored_metadata.
The viewer does not dump secret keys/tokens or claim to evaluate those subsystems.
Directory quotas and file storage policy are not evaluated. No edits replay, image
rewriting, image MD5 sidecar verification, or NameNode import is provided.

Limits are 512 MiB input and 512 MiB cumulative decoded section bytes, 64 MiB per protobuf message, two million inodes/strings,
4096 levels of path nesting and UTF-8 names/targets. This is a conservative basic
namespace viewer, not a complete OIV replacement. Tests use synthetic files encoded
with the actual upstream message definitions, HDFSIMG1 framing and summary layout;
no upstream-produced fixture or differential JVM execution is claimed.

Packed Hadoop ACL features are expanded using inode permission bits for the owner,
mask and other entries, preserving stored group/named permissions and restrictive
masks exactly. Directory default ACLs are retained. Invalid/duplicate entries,
unresolved principals and default ACLs on files fail closed. User/trusted xattr
values retain their exact bytes, including empty values. Limits match the native
import boundary: 32 entries per ACL scope, 32 xattrs, and 16 KiB per xattr name/value.

`Image::parse_for_migration` enables strict conversion checks used by the migration
crate. `parse_for_migration_with_limit(bytes, max_uncompressed_bytes)` allows a lower
decoded-byte budget; the hard 512 MiB cap cannot be increased. Budgets cover every
section, including ancillary metadata, and overflow is detected before appending
the excess bytes. Strict mode accepts an empty cache manager with a valid allocator
and the default five built-in EC policy IDs/states, including Hadoop's compact
ID-only policy representation. Supplied expanded names, schemas and cell sizes must
match the built-ins. Custom/removed policies and enabling a nondefault policy remain
unsupported, as do actual EC files or policy xattrs. This recognizes default registry
metadata without claiming to execute EC or cache operations. Additional tests cover
both compression codecs, decoded-size bombs and checksum/truncation/trailing-stream
failures, default registry metadata, and nondefault policy rejection.

Source provenance: proto/fsimage.proto is copied unchanged from Apache Hadoop
rel/release-3.5.0, commit dbcc7cd797100e6b32cd84f85b53a5193a5f9af0, Git blob
2bdd302a1e4ef786f4d45d93c24bfe6a1d614f9c. It was fetched and blob-verified through
the provided local lib.py source cache. FSImageUtil, FSImageFormatProtobuf,
NameNodeLayoutVersion and SerialNumberManager from the same tag informed framing,
layout and expanded-string-table handling. Imported proto schemas are read from
crates/protocol/proto. Build-time protox/prost compilation needs neither JVM nor protoc.
