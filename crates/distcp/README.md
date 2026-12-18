# Native HDFS copy

`distcp` is a sequential native HDFS copy utility. It copies a single file or a
directory tree between two `hdfs://host:port/path` locations through the existing
Rust HDFS client, IPC v9 and DataTransferProtocol implementation. It does not
implement full Hadoop DistCp, distributed scheduling, update/overwrite modes,
ACL/XAttr/owner preservation, compression, Kerberos or delegation tokens.

```text
cargo build -p hadoop-distcp --bin distcp
distcp --user hdfs --replication 3 --block-size 1048576 \
  hdfs://source:9000/input hdfs://destination:9000/copied-input
```

The destination is the exact new root path, including for a directory source;
trailing slashes do not change this rule. An existing destination always fails.
The destination parent must already exist. A same-cluster destination equal to
or nested beneath the source fails before copying. Cluster comparison resolves
authorities and compares NameNode IP/port pairs, so common hostname aliases are
also covered. Symlinks, special files and snapshot destinations are rejected.
File contents and directory structure are copied, with directories created as
0755 and files as 0600 under the selected SIMPLE user.

The tool first builds a bounded manifest and checks file sizes. Each source file
is streamed into one automatically deleted local spool file while calculating
SHA256. It is then streamed, one configured block at a time, to an exclusive
temporary HDFS file in the same destination directory. The destination is read
back through the DataNode checksum checks and SHA256 is compared. A non-overwrite
`rename2` publishes each verified staged file. A directory copy is prepared in
a unique sibling staging directory, then published by one final non-overwrite
`rename2`, so the final tree becomes visible together.

Defaults are a 1 MiB upload block, replication three, 1 GiB maximum local spool
per file and 100000 manifest entries. Set `--block-size`, `--replication`,
`--max-temp-bytes`, `--max-entries` and `--spool-dir` as needed. Copies run
sequentially and retain only one local spool at a time. Memory includes manifest
metadata and the existing SDK's per-block buffers; it does not scale with total
file bytes. Empty files and empty directories are supported.

Failure cleanup tracks the file IDs returned by exclusive `create` and captured
directory IDs. It rechecks IDs before removal, never recursively deletes a
staging directory, and never cleans the public destination path. Replaced or
uncertain objects are retained and reported. Failed or interrupted RPCs can
leave staging artifacts when creation/rename outcomes are unknown; process
crashes have no automatic resume. HDFS does not offer compare-and-delete by
inode ID or exclusive `mkdir`, so staging names use 128 random bits and require
exclusive use while copying. These checks protect against ordinary replacements
and accidental cleanup of existing files; they are not a transaction against
hostile concurrent namespace changes. Use a stable source or a read-only HDFS
snapshot: file IDs, lengths and modification times are checked, but this is not
a consistent snapshot of a live changing tree.

SIMPLE user names are claims, not authentication. Use this utility only in the
same trusted environment as the native HDFS services; it does not add TLS or
secure authentication.

`cargo test -p hadoop-distcp --offline` starts two real local NameNode/DataNode
clusters and tests recursive and CLI copies, SHA verification, empty files and
directories, existing-target and nested-target rejection, spool limits, and an
upload failure caused by shutting down the destination DataNode. Another test
replaces an owned temporary inode through a real NameNode and verifies cleanup
retains the replacement. Tests use ephemeral ports and temporary local storage;
no external HDFS service is needed.
