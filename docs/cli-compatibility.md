# Native FsShell additions and compatibility boundaries

The native CLI adds common file and metadata operations without claiming full
Java FsShell compatibility. NameNode RPCs enforce the current user's traversal,
read, write, parent directory and sticky-bit checks; these commands do not bypass
ACLs or switch to a service identity.

| Command | Supported behavior | Explicit limits |
|---|---|---|
| `-cp [-f] SOURCE DEST` | One regular file; destination directories resolve the source basename; download to secure spool then private sibling staging and no-overwrite rename | Existing destinations are refused even with `-f`: replacing an inode by rename would change its ACLs and permissions. No recursive copy, `-p`, ACL/xattr/owner preservation, glob expansion or cross-filesystem copy. Default destination mode/replication follow CLI write options. |
| `-moveFromLocal LOCAL REMOTE` | One regular file, no overwrite; source is removed only after remote completion and publication | Source is captured by rename into a private sibling directory first, so its original pathname is temporarily absent. On failure restoration uses a no-overwrite hardlink. If restoration cannot succeed (including unsupported hardlinks or a racing local replacement), the error identifies the retained recovery file. No directory, symlink or stdin source. |
| `-moveToLocal` | Explicit unsupported error | Matches the unimplemented command in original Hadoop FsShell. Use `-get`, verify, then explicitly remove. |
| `-get [-f] REMOTE LOCAL` | One regular file; temporary local file then atomic publication; without `-f`, a racing existing destination is not replaced | Failed downloads preserve existing output; files use secure temporary-file permissions. `-f` replaces the local file rather than following a target symlink or retaining its old mode/ACL. No recursive download or `-p`. |
| `-getmerge [-nl] [-skip-empty-file] SOURCE... LOCAL` | Source order is preserved; each directory's immediate regular children are sorted by UTF-8 name; optional newline after each file, optionally skipping newline for empty files | Nonrecursive; ignores subdirectories, rejects symlinks. Existing local destinations are always refused. Atomic local publication occurs only after all inputs succeed. |
| `-touch [-a] [-m] [-c] PATH...` | Set current access/modified times; both by default; create missing empty files unless `-c`; existing data is preserved | Uses current client wall clock in epoch milliseconds. No `-t` custom timestamp or symlink following; missing parent is not created. |
| `-find [PATH...] [-name|-iname PATTERN] [-print|-print0]` | Depth-first walk including starting paths, sorted children, no symlink following; Unicode `*` and `?` basename patterns; case-insensitive Unicode lowercasing with `-iname` | One name predicate and one print action; no `[]`, escapes, boolean operators, `-exec`, `-delete` or general expressions. Literal path arguments only. Bounds: 100000 visited entries and depth 1024. |
| `-head PATH` | First 1024 bytes of one regular file | No byte-count flags. |
| `-tail [-f] PATH` | Existing implementation: final 1024 bytes, optional one-second follow polling | Range access requires plaintext; follows growth rather than guaranteeing identity through replacement. |

Native encryption remains opt-in. New `-cp`, `-moveFromLocal`, `-getmerge`,
`-touch` and `-head` explicitly refuse encryption-enabled operation. Copy/move/
merge also reject the native encrypted-file magic when used in raw mode, because
relocating its path-bound ciphertext would make the result unreadable. `-get`
continues to support fully authenticated encrypted downloads. `-find` uses only
metadata and can operate with encryption enabled. Existing `-tail` rejects
encryption through the SDK range-read guard. Java encrypted/striped metadata
continues to be rejected by ordinary SDK reads.

Remote copy publication never overwrites an existing inode. Failed uploads may
leave a randomly named owner-only `.native-copy-*` file under construction; they
are never auto-deleted when the client cannot prove it owns a completed staging
file. Publication errors also retain any remaining staging file and identify its path; an ambiguous rename response never triggers deletion.
This favors recoverable data over destructive rollback. Neither atomic local nor
remote publication implies a distributed transaction with source deletion.

`tools/cli-e2e.sh` exercises real native NN/three-DN operations and failure paths.
Unit tests verify local no-clobber publication, unchanged outputs after failed
staging, Unicode matching and ciphertext/path rejection.


## Explicit client configuration

`--config DIR` loads available `core-default.xml`, `core-site.xml`,
`hdfs-default.xml`, then `hdfs-site.xml`. `-conf FILE` adds a required XML resource.
Repeat either option to compose resources in their command-line order. Missing
explicit files, nonexistent directories, malformed XML, invalid supported values
and substitution errors fail before network connection. A directory without
standard resources is permitted. Other XML properties remain available for
`${property}` substitution but are not interpreted as arbitrary Hadoop features.

Configuration uses `hadoop-common::Configuration`. Later XML resources override
earlier XML unless an earlier property is `final`. All `-Dname=value` / `-D
name=value` values form a programmatic overlay after resource loading, so they
can override XML `final`, matching the common Configuration overlay semantics.
The last `-D` for a property wins. Dedicated `-fs`, `-replication`/`--replication`,
and `-block-size`/`--block-size` switches outrank `-D` regardless of argument
placement; the last dedicated switch wins. This deterministic dedicated-switch
precedence is an explicit native CLI rule and may differ from Java generic-option
argument-order behavior. A `final` property is not an authorization boundary.

Supported settings are `fs.defaultFS`, `dfs.replication`, `dfs.blocksize`, and
`fs.permissions.umask-mode`. Replication is 1..65535; block size is decimal bytes
1..128MiB (no suffixes). Umask is octal 000..777 (leading zero permitted; symbolic
masks unsupported). File create mode is `0666 & ~umask`, directory mode is `0777 &
~umask`; the absent setting preserves existing defaults 0644/0755. CLI mkdir,
put, touch/touchz and normal copy/move use these settings. Private staging files
remain 0600, and native EC shards remain restricted independently. Server-side
ACL inheritance and authorization still apply. Explicit chmod is not masked.

Only HDFS filesystem authorities/URIs are accepted; `file:`, `s3a:` and other
filesystems are not treated as remote relative paths. Cross-NameNode paths are
rejected. This does not resolve Hadoop logical HA nameservice configuration;
continue using explicit numeric `--namenode-peer` endpoints for native failover.

Each XML resource and security-related `-D` request is checked before later
resources/overlays can weaken it. Non-SIMPLE `hadoop.security.authentication`
(including Kerberos), non-authentication `hadoop.rpc.protection` or
`dfs.data.transfer.protection`, `dfs.encrypt.data.transfer=true`, and
`hadoop.ssl.enabled=true` are explicitly rejected. Native mutual TLS is separately
configured by the existing TLS flags and does not claim Hadoop SASL/Kerberos or
DataTransfer encryption compatibility. These checks favor refusing unsupported
secure configurations over silently falling back to SIMPLE. An unsupported `-D`
property is rejected; unrelated XML settings may be ignored. Security settings
that are false/default do not disable server-side permissions or block tokens.

No `HADOOP_CONF_DIR`, classpath defaults or ambient installation directories are
automatically loaded, preserving existing no-configuration scripts. Pass the
intended directory explicitly. Unit tests cover finals, multiple resources,
substitution, dedicated CLI/-D precedence, umask, default preservation, malformed
values, missing files and rejection of security downgrade/non-HDFS URI requests.


## Snapshot, permission and lease commands

`hdfs lsSnapshottableDir` uses `getSnapshottableDirListing` and prints only the
server-authorized list, sorted by full path. Columns are mode, owner, group,
modification epoch milliseconds, snapshot count, quota and path. `hdfs lsSnapshot
DIR` uses `getSnapshotListing`; columns are snapshot ID, ACTIVE/DELETED and full
snapshot path. These compact native output formats differ from Java's formatted
listing. Empty optional listing responses produce no rows. All remote errors
propagate; no synthetic listings or snapshot-diff support are claimed.

`hdfs debug recoverLease -path FILE [-retries N]` calls real `recoverLease` with
the client's stable lease name. Default attempts is one; accepted explicit range
is 1..100. Only an explicit false response is polled, with one second between
attempts. False on the final attempt returns failure rather than reporting
success. Access/active-lease errors and ambiguous lost responses propagate without
automatic mutation replay. The native server's finalized-tail verification and
lease-age/administrator rules still apply. This is the debug subcommand, not an
invented dfsadmin option. Native encryption mode explicitly rejects recovery;
operators must inspect incomplete encrypted uploads rather than presume their
footer survived lease closure. No arbitrary abandonment/deletion is performed.

`hdfs dfs -test -r PATH` and `-test -w PATH` use the NameNode's `checkAccess` RPC,
so ACLs and current identity determine results. Exact AccessControlException and
FileNotFoundException responses yield false (exit 1). Transport failures and other
remote errors propagate, preserving the distinction between denial and an
unavailable server. The SDK also exposes `check_access` and `access_test`.

`-rmdir [--ignore-fail-on-non-empty] DIR...` requires directory metadata and lists
children before sending nonrecursive delete. Nonempty directories are skipped
only with the explicit flag; the server's nonrecursive check protects a racing
child. File/symlink operands, missing paths and access errors remain failures.
No recursive fallback or trash emulation occurs. `-df [-h] [PATH...]` validates
all supplied paths then displays one capacity/used/available/use-percent row for
the selected HDFS authority, using `getFsStats`. Multiple paths on this one
filesystem share a single row; federation/mount-table discovery is unsupported.

Snapshot listing, access checking and isFileClosed are included in the SDK safe
read failover allowlist; lease recovery remains a mutation and is not replayed
on an ambiguous network failure. Tests use real IPC sockets to verify RPC method,
path, access mode, lease client identity, false recovery results and permission
failure classification.
