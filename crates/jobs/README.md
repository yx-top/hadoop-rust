# hadoop-jobs

This crate supplies native `yarn` and `mapred` binaries. It uses local files and native worker processes; no JVM or Hadoop installation is needed. The HTTP scheduler supports built-in word count, text sorting, and fixed-width binary TeraSort. Local Streaming can launch explicitly supplied executables; Streaming commands are never accepted through the HTTP API.

## Run local jobs

```sh
mapred wordcount --input input.txt --output result --reducers 3 --memory-mb 128
mapred terasort --input text-lines --output sorted-text --reducers 4
mapred teragen --rows 1000000 --output generated
mapred terasort-binary --input generated --output sorted-binary --reducers 4 --memory-mb 128
mapred teravalidate --input sorted-binary
```

`terasort` preserves the original UTF-8 line-sorting command. `terasort-binary` reads and writes Hadoop TeraInputFormat/TeraOutputFormat's fixed 100-byte records (10-byte unsigned lexical key plus 90-byte value). It accepts binary keys containing NUL and newline bytes and rejects truncated records. Its range partitions are ordered by the key's first unsigned byte, so lexically concatenating `part-r-*` gives globally sorted data. TeraGen now uses the exact Apache Hadoop 3.5.0 Random16 128-bit LCG and GenSort binary record layout. Its default seed is the official zero initial state, so default records match Hadoop byte for byte. TeraValidate checks order both within and across part files, reports a record count and Hadoop's sum of per-record IEEE CRC32 values as a lowercase unsigned 128-bit hexadecimal checksum, and rejects trailing partial records. Hadoop's own TeraSort and TeraValidate can consume these part files; this is file-format compatibility, not Hadoop's Java execution or RPC protocol.

The text engine hashes keys using Hadoop Text.hashCode/HashPartitioner. Both engines spill bounded batches, sort each partition, and merge disk runs with a maximum fan-in of 32. Empty reducers produce empty part files. Text records have a memory-derived bound (64 KiB at 32 MiB admission, at most 128 KiB). Inputs may be files or flat directories; hidden/underscore files are skipped and nested directories and symlinks in directories are rejected.

## Local Hadoop Streaming

```sh
mapred streaming --input input.txt --output streamed \
  --mapper /usr/bin/python3 --mapper-arg mapper.py \
  --reducer /usr/bin/python3 --reducer-arg reducer.py \
  --reducers 3 --timeout-secs 60 --max-output-mb 1024
```

Each `--mapper-arg` or `--reducer-arg` adds one argument. Executable paths and arguments go directly to the process API without shell interpretation. The mapper reads input lines on stdin and emits `key\tvalue` lines on stdout. Native shuffle partitions by Hadoop's Text hash, sorts by unsigned key bytes, and feeds one reducer process per partition. Missing reducers use an identity reducer. Records without a tab have an empty value. Input and output records are bounded at 128 KiB. Stderr, nonzero exits, per-process timeouts, and polled stdout/stderr size limits cause job failure and remove the staging output. Error messages include a bounded stderr excerpt. Programs execute with the local user's normal privileges; this local feature is for trusted executables and is not an operating-system sandbox. The quota watchdog supervises the direct process; executable descendants are the program's responsibility.

## Persistent scheduler

```sh
yarn serve --root ./cluster --listen 127.0.0.1:8040 --max-running 2 --memory-mb 1024
yarn queue --server http://127.0.0.1:8040 --name analytics --max-running 1 --memory-mb 512
yarn submit --server http://127.0.0.1:8040 --kind wordcount --input input.txt --output result --reducers 3 --queue analytics --memory-mb 128 --max-attempts 2 --timeout-secs 60
yarn list --server http://127.0.0.1:8040
yarn status --server http://127.0.0.1:8040 --id JOB_ID
yarn cancel --server http://127.0.0.1:8040 --id JOB_ID
```

Create the service root, input and output parent directories before submission. All job paths are relative to the service root. Absolute paths, traversal, symlink escapes, Windows alternate data stream names, and the reserved `.yarn` area are rejected. The service refuses non-loopback bind addresses. HTTP is intended for trusted local clients; there is no authentication or TLS. Use a separately authenticated tunnel if access must cross a host boundary.

The cluster and each queue have concurrent-worker and admitted-memory quotas, and queues have pending-job limits. Jobs that fit are selected in submission order, skipping blocked queues. Memory is a scheduler admission value and a bound used by the built-in algorithms; it is not an OS-enforced RSS or cgroup limit. CPU scheduling uses worker slots rather than CPU affinity. A service-root lock prevents two scheduler instances from using one database.

Each attempt runs in a separate native process with a timeout and attempt limit. Cancellation kills and reaps the active process. Workers require a renewable ten-second service lease; a dead scheduler cannot leave a worker running indefinitely. Restart invalidates prior leases, serializes attempts using per-job locks, requeues interrupted attempts, and recognizes outputs committed before the last state write. Committed results remain valid even if the input has subsequently been removed. Queue configuration and job state persist under `.yarn/state.json` with a prior-state backup. Worker stderr/stdout logs are stored under `.yarn/JOB_ID.log`.

Outputs are assembled in a sibling staging directory. Part files and counters are flushed, `_SUCCESS` records the job identity, and one directory rename publishes the completed output. Existing destinations are never overwritten. Repeating the same scheduler job recognizes its committed result instead of duplicating it. Failed jobs clean staging files; a process killed during execution can leave staging until retry or terminal cleanup. These are process-crash recovery guarantees; no claim is made about power-loss durability on every filesystem.

HTTP endpoints: `GET /health`, `GET/POST /v1/jobs`, `GET /v1/jobs/{id}`, `POST /v1/jobs/{id}/cancel`, `PUT /v1/queues/{name}`. `GET /v1/jobs` includes queue configuration. JSON job specs accept `kind`, `input`, `output`, `reducers`, `memory_mb`, `queue`, `max_attempts` and `timeout_secs`; kinds are `wordcount`, `terasort` and `terasort-binary`.

## Validation

```sh
cargo test -p hadoop-jobs
cargo clippy -p hadoop-jobs --all-targets -- -D warnings
cargo fmt -p hadoop-jobs -- --check
```

Tests cover text and binary spills/merge, Unicode/control-byte keys, fixed-width validation, atomic/idempotent commit, path rejection, queue admission, persistence, retry, HTTP/CLI execution, and actual Streaming subprocesses with reduction, timeout, output quota and failure cleanup. The Streaming integration test compiles its small fixture with `rustc` and needs the Rust toolchain in PATH.

## HDFS input and output

`mapred` accepts `hdfs://authority/path` for the `--input` and `--output` options of `wordcount`, `terasort`, `terasort-binary`, and `teravalidate`; `teragen --output` accepts it as well. The authority supplies the NameNode address (`host:port`) unless `HADOOP_NAMENODE_ADDR` is set. The user comes from `HADOOP_USER_NAME`, then `USER`, then `root`.

```sh
$env:HADOOP_NAMENODE_ADDR='namenode:8020'
$env:HADOOP_USER_NAME='hdfs'
mapred wordcount --input hdfs://namenode:8020/data/in --output hdfs://namenode:8020/data/wc --reducers 4
mapred teragen --rows 1000000 --output hdfs://namenode:8020/data/tera-in
mapred terasort-binary --input hdfs://namenode:8020/data/tera-in --output hdfs://namenode:8020/data/tera-out --reducers 8
mapred teravalidate --input hdfs://namenode:8020/data/tera-out
```

Remote input directories are traversed recursively and visible data files are flattened into deterministic local part names in a private temporary directory. Underscore metadata, dot files, and hidden directories are excluded at every level. Remote output is uploaded into a unique sibling staging directory only after the local job has completed and its `_SUCCESS` marker and counters are durable; an atomic `rename2(overwrite=false)` publishes the directory. A failed download, local spill, or upload removes its local temporary directory. Failed uploads clean only a remote staging directory whose owner token can be verified. Upload uses the client SDK's NameNode/DataNode pipeline and waits for block completion. HDFS streaming currently remains a local-only feature; use a local staging download if you need it.

The HDFS bridge uses `hadoop-client` directly and has no shell or arbitrary code execution path. It supports the existing SDK's native IPC and DataTransferProtocol; configure the NameNode authority and user before invoking the command. `hdfs://` URIs should use an authority even when the environment override is set, because it is part of URI validation.

### HDFS atomic-output regression

Build native binaries in the workspace, then run the checked-in shell regression script from a Linux container with the native `namenode`, `datanode`, `hdfs`, and `mapred` binaries in one directory:

```sh
cargo build --release --target x86_64-unknown-linux-musl -p hadoop-namenode -p hadoop-datanode -p hadoop-client -p hadoop-jobs
# In a Linux image that contains the musl binaries:
docker run --rm -v "$PWD/target/x86_64-unknown-linux-musl/release:/native:ro" \
  -v "$PWD/crates/jobs/tests/hdfs-regression.sh:/regression.sh:ro" alpine:3.20 \
  sh /regression.sh /native
```

The script starts one NameNode and three DataNodes, creates nested and metadata input files, runs HDFS word count, verifies that `_SUCCESS`, `_COUNTERS.json`, underscore files, dot files, and nested hidden directories are excluded, checks that a repeated destination is rejected without replacement, preserves a foreign `.staging` directory, runs binary TeraGen/TeraSort/TeraValidate over HDFS, and verifies truncated-input failure publishes no output. It owns and removes only its `mktemp` workspace and traps all child processes.

Remote output publication uses a unique sibling `.<random>.staging` path. An owner marker containing a job token is written before any part files. The destination existence check and `rename2(overwrite=false)` both refuse replacement. On failure, cleanup is attempted only after reading back the exact owner marker; if ownership cannot be verified, the staging directory is deliberately left for an operator. Existing destinations and staging paths are never deleted by a different attempt. HDFS rename and upload errors are returned with the original job error.

## Read-only YARN ResourceManager REST views

The same `yarn serve` HTTP listener exposes these JSON queries over the actual persistent scheduler database; no second scheduler or fixture data is used:

```sh
curl http://127.0.0.1:8040/ws/v1/cluster/info
curl http://127.0.0.1:8040/ws/v1/cluster/metrics
curl 'http://127.0.0.1:8040/ws/v1/cluster/apps?states=RUNNING,ACCEPTED&limit=10'
curl http://127.0.0.1:8040/ws/v1/cluster/apps/application_CLUSTER_ID_0001
curl http://127.0.0.1:8040/ws/v1/cluster/apps/application_CLUSTER_ID_0001/state
curl http://127.0.0.1:8040/ws/v1/cluster/scheduler
curl http://127.0.0.1:8040/ws/v1/cluster/nodes
```

`/ws/v1/cluster` aliases `/info`. Application IDs use the persistent local cluster identity and append-only job position; they remain stable after service restart, and `nativeJobId` links each result to `/v1/jobs`. Single-application and state queries also accept the native job ID. Queued jobs map to `ACCEPTED/UNDEFINED`, running jobs to `RUNNING/UNDEFINED`, successful jobs to `FINISHED/SUCCEEDED`, failed jobs to `FAILED/FAILED`, and cancellations to `KILLED/KILLED` (`state/finalStatus`). Application responses include genuine attempt counts, counters, diagnostics, admitted memory, and recorded submission/start/finish times. Older jobs without recorded timestamps or service-account identity return `null` for those fields; the adapter does not invent historical values.

The apps query supports `states` (comma-separated), legacy `state`, `finalStatus`, `queue`, `user`, `applicationTypes`, positive `limit`, `startedTimeBegin/End`, and `finishedTimeBegin/End`. Invalid states, limits, time ranges, or unsupported query parameters return HTTP 400; missing applications return HTTP 404. The ResourceManager-style routes are read-only: mutation verbs receive HTTP 405 or 404. Existing native `/v1` mutation endpoints retain their prior behavior.

These are ResourceManager JSON envelopes over the native scheduler, not Hadoop YARN RPC. Default local mode reports `single-host` and an empty node collection. Opt-in remote mode reports `remote-shared-filesystem` and the actual authenticated native node registrations, including LOST nodes and their admitted slots/memory. Physical host count is unknown in remote mode: several NodeManager processes can share a host. `allocatedMB`/`availableMB` express admission, not measured RSS. CPU cores, YARN containers, running-job progress, AM/tracking URLs, Hadoop build version, HA state, and CapacityScheduler percentages remain `null`.

## Authenticated remote native NodeManagers

Remote execution requires a **trusted shared filesystem**, including `.yarn`, mounted by the manager and every node. Relative input/output paths resolve beneath each process's `--root`; mount paths may differ but `.yarn/cluster.json` must be the same identity. This protocol currently does not dispatch HDFS URI jobs; the separate `mapred --input-uri/--output-uri` bridge above remains available. Nodes execute only built-in wordcount, text TeraSort and binary TeraSort in supervised native child processes. There is no remote executable or shell field.

Create a private config file with distinct random 32..256 byte printable secrets (examples below are placeholders; replace them), and separate token files containing only the corresponding secret:

```json
{"api_token":"ADMIN_REPLACE_WITH_RANDOM_SECRET_32_BYTES","nodes":{"a":"NODE_A_REPLACE_WITH_RANDOM_SECRET_32_BYTES","b":"NODE_B_REPLACE_WITH_RANDOM_SECRET_32_BYTES"},"lease_secs":5}
```

```sh
yarn serve --root /shared --listen 0.0.0.0:8040 --remote-config /secrets/remote.json --max-running 4 --memory-mb 1024
yarn node --server http://manager:8040 --id a --token-file /secrets/a.token --root /shared --slots 2 --memory-mb 512
yarn node --server http://manager:8040 --id b --token-file /secrets/b.token --root /shared --slots 2 --memory-mb 512
export YARN_API_TOKEN_FILE=/secrets/admin.token
yarn submit --server http://manager:8040 --kind wordcount --input input --output result
curl -H "Authorization: Bearer $(cat /secrets/admin.token)" http://manager:8040/ws/v1/cluster/nodes
```

Remote mode authenticates all administrative and REST routes with the API token. `/v1/nodes/register`, `/heartbeat` and `/complete` instead require the configured per-node bearer token plus matching `x-native-node` identity. Node credentials cannot submit/cancel jobs or read the administrative API. Non-loopback listeners require remote configuration. HTTP transport itself is plaintext; use a private network or a TLS proxy/tunnel. Keep config/token files outside the shared data root and readable only by their intended service accounts.

Registration issues a fresh session. Heartbeats renew a bounded lease. Manager admission enforces global, queue and per-node slots/memory. Node loss, task timeout, cancellation and session replacement fence the current attempt and consume the configured retry budget. Attempts write only `.yarn/attempts/<random-token>/result`. The manager alone validates the current session, lease and attempt token and atomically renames a completed result into the final destination. Late completions return 409 and cannot overwrite final output. A restarted manager reconstructs committed jobs from durable markers and requeues interrupted work. Uncommitted attempt directories are retained for inspection; remove them only while the cluster is stopped. Shared filesystem permissions are trusted: credentials/fencing do not sandbox a malicious process with direct write access to shared data.

`cargo test -p hadoop-jobs --test distributed` starts an actual manager and two actual NodeManager processes over loopback TCP, checks authentication, successful output, exhausted failure retries, kills a node with an assigned job, verifies retry on the surviving node, and rejects a late completion without changing the final marker.

The manager persists `commit.json` in an attempt directory after validating the completed worker output and before changing its marker or publishing it. This receipt binds the exact job, output, attempt, node and session. On restart, the manager fences existing leases and finishes authorized pending commits without reading the original input or executing the job again. A final job marker takes precedence over an older scheduler state, including an interrupted state-file write. Repeating the exact committed completion returns 204 even after a manager restart; a different token/session cannot claim it. On Unix, state/receipt renames and final publication also synchronize parent directory entries. These guarantees cover manager process crashes; power-loss durability still depends on the shared filesystem honoring synchronization and rename semantics. Retain pending receipts and attempt data until recovery has completed. Removing completed receipts later also removes the corresponding duplicate-acknowledgement history.

`tests/remote-regression.sh` is a standalone offline Linux acceptance test. Set `DIR` to a directory with precompiled `yarn` and `mapred`; run it with bash and Python 3 as any unprivileged user. It uses a private temporary root, loopback HTTP with proxies disabled, and real processes. It checks authentication, wordcount, binary generation/sort/validation, exhausted retries, NodeManager SIGKILL recovery, ResourceManager SIGKILL/restart recovery, duplicate acknowledgements, stale-token fencing, and a second restart without new attempts. It kills and reaps its process groups on exit. It neither downloads dependencies nor needs a running external service.

```sh
DIR=/bins bash crates/jobs/tests/remote-regression.sh
# In an already provisioned Debian bookworm image containing bash and python3:
docker run --rm --network none --user 65534:65534 --tmpfs /tmp:rw,mode=1777 \
  -e DIR=/bins -v /absolute/native-binaries:/bins:ro \
  -v "$PWD/crates/jobs/tests:/tests:ro" native-test-bookworm \
  bash /tests/remote-regression.sh
```

For Docker integration, build the native musl `yarn` binary and run the following from a POSIX shell. Prepare `/absolute/secrets/{remote.json,a.token,b.token,admin.token}` as above; the shared volume must contain `input` before submission. The manager initializes the cluster identity before the nodes start:

```sh
# Build inside Linux; C dependencies require a musl C compiler.
docker run --rm -v "$PWD:/src" -w /src rust:alpine sh -c \
  'apk add --no-cache build-base perl; cargo build --release --target x86_64-unknown-linux-musl -p hadoop-jobs'
docker network create native-yarn
docker volume create native-yarn-data
docker run -d --name native-rm --network native-yarn -p 8040:8040 \
  -v "$PWD/target/x86_64-unknown-linux-musl/release:/native:ro" \
  -v /absolute/secrets:/secrets:ro -v native-yarn-data:/shared alpine:3.20 \
  /native/yarn serve --root /shared --listen 0.0.0.0:8040 --remote-config /secrets/remote.json
docker exec native-rm sh -c 'until test -f /shared/.yarn/cluster.json; do sleep 1; done; echo "one two one" > /shared/input'
for id in a b; do
  docker run -d --name native-nm-$id --network native-yarn \
    -v "$PWD/target/x86_64-unknown-linux-musl/release:/native:ro" \
    -v /absolute/secrets:/secrets:ro -v native-yarn-data:/shared alpine:3.20 \
    /native/yarn node --server http://native-rm:8040 --id "$id" --token-file /secrets/$id.token --root /shared
done
docker exec -e YARN_API_TOKEN_FILE=/secrets/admin.token native-rm /native/yarn submit \
  --server http://127.0.0.1:8040 --kind wordcount --input input --output result
docker exec -e YARN_API_TOKEN_FILE=/secrets/admin.token native-rm /native/yarn list --server http://127.0.0.1:8040
docker exec native-rm sh -c 'i=0; until test -f /shared/result/_SUCCESS; do i=$((i+1)); test "$i" -lt 30 || exit 1; sleep 1; done'
docker exec native-rm cat /shared/result/part-r-00000
# Remove the three named containers/network after testing; retain the data volume for inspection.
docker rm -f native-nm-a native-nm-b native-rm
docker network rm native-yarn
```

## Hadoop 3.5.0 ApplicationMaster protobuf endpoint

The optional `--am-listen` endpoint serves actual IPC v9/protobuf version 1 calls for `org.apache.hadoop.yarn.api.ApplicationMasterProtocolPB`, `ApplicationClientProtocolPB`, and `ContainerManagementProtocolPB`. Messages are generated from the unchanged upstream Hadoop 3.5.0 schemas in `proto/`; upstream paths and Git blobs are recorded in `../../compat/3.5.0/imports.json`. Native RM REST continues to identify its native execution backend explicitly.

Supported client calls are `getNewApplication`, `submitApplication` for unmanaged AMs, `getApplicationReport`, `getApplicationAttemptReport`, `getContainers`, `getContainerReport`, and `forceKillApplication`. AM calls are `registerApplicationMaster`, `allocate`, and `finishApplicationMaster`. Container calls are `startContainers`, `stopContainers`, and `getContainerStatuses`. Other methods return an actual RPC no-such-method error. Requests for placement constraints, custom resources, resource resizing, blacklists, strict locality, shell commands, environment variables or localized executables fail explicitly.

Container reports read actual scheduler state and show the native proxy gateway as the NodeId. Allocated but unstarted containers are NEW; cancellation is COMPLETE with exit status -105. Unavailable fields such as unmanaged AM host, timestamps, and logs are left unset. Reports only retain the current attempt of each owned application; a historical attempt after an AM retry fails explicitly. Owned terminal applications remain queryable after submitting the next application. Mixed `stopContainers` and `getContainerStatuses` batches return successes and original protobuf per-container exceptions independently; an unknown or foreign id cannot hide a valid result. Stopping a known terminal container is idempotent without changing its exit status. A failed or cancelled container cannot be restarted through its old token. Repeated application kills are idempotent and preserve an already terminal application's final result.

Each authenticated principal has an operator-approved job list and queue:

```json
{"lease_secs":30,"applications":{"alice":{"queue":"default","max_attempts":2,"jobs":[
  {"kind":"wordcount","input":"input-a","output":"map-a","reducers":2,"memory_mb":128,"queue":"default"},
  {"kind":"wordcount","input":"input-b","output":"map-b","reducers":2,"memory_mb":128,"queue":"default"}
]}}}
```

```sh
yarn serve --root /shared --listen 0.0.0.0:8040 --remote-config /secrets/remote.json \
  --am-listen 0.0.0.0:8030 --am-advertise 10.0.0.10:8030 \
  --am-config /secrets/am.json --am-tls-dir /secrets/rm-tls
```

The TLS directory uses the same `ca.pem`, `cert.pem`, `key.pem` and fingerprint-to-principal `principals` format as native HDFS RPC. The IPC layer binds the claimed user to the certificate principal before dispatch. Principals cannot submit arbitrary job specifications or operate on other principals' applications. Container capabilities bind application attempt, native job, resource and proxy endpoint. A container first reserves real global/queue/node resources; native NodeManagers do not execute it until a valid `StartContainers` call arrives. One requested vcore denotes one native worker slot, not measured physical CPU capacity. The advertised NodeId is the native container proxy gateway, with the selected native worker recorded in allocation tags; it is not a fabricated inventory of Hadoop NodeManager daemons.

AM/client state is durable in `.yarn/application-master.json`. Allocate response IDs replay the exact previous protobuf response after a lost reply, including across RM restart. RM recovery keeps the heartbeat deadline and registered IPC client identity; it never turns a dead AM into an indefinitely accepted application. An expired AM lease releases its containers, fences its old client ID and permits a fresh AM process to register the next attempt up to its policy limit. Completed native outputs and their commit receipts retain the existing manager-only fencing guarantees. Operators must finish/recover active applications before changing their approved job policies.

The execution subset is **unmanaged AM plus approved native built-ins**. Arbitrary JVM applications, localization, Hadoop NM RPC delegation, Hadoop SASL AMRMToken/NMToken authentication and general secure-YARN interoperability are not implemented. Production authentication uses native mTLS. `--am-allow-simple-loopback` is an explicit unauthenticated loopback-only interoperability test mode; it cannot enable a public plaintext listener. The independent Java acceptance uses unchanged, SHA-256-pinned Hadoop 3.5.0 API/runtime jars and their real PB RPC engine. Cargo tests never start Java.

```sh
cargo test -p hadoop-jobs --test yarn_protocol
# Jars must already exist and match tools/reference-client/artifacts.lock.json.
DIR=/bins JAVA_HOME=/opt/jdk YARN_REFERENCE_JARS=/jars bash tools/yarn-protocol-e2e.sh --restart-rm
```

## TCP shuffle between isolated hosts

Map jobs are existing native wordcount jobs with `--reducers N`: their outputs use the real Hadoop Text hash partitioner and sorted, combined key/count records. A producer process exposes only explicitly granted, committed map jobs:

```json
{"jobs":{"job-MAP_ID":{"output":"map-output","partitions":2,"token":"REPLACE_WITH_RANDOM_CAPABILITY_32_BYTES"}}}
```

```sh
yarn shuffle-serve --root /producer-local --listen 0.0.0.0:8050 --config /secrets/shuffle-grants.json
# Both routes require the job-specific bearer capability.
curl -H "Authorization: Bearer $SHUFFLE_TOKEN" http://producer-a:8050/v1/shuffle/job-MAP_ID/manifest
curl -H "Authorization: Bearer $SHUFFLE_TOKEN" http://producer-a:8050/v1/shuffle/job-MAP_ID/0
```

The manifest contains partition numbers, exact byte lengths and SHA-256 digests. A grant fixes one output directory, owning `_SUCCESS` job ID and partition count. Unknown jobs, incorrect capabilities, out-of-range partitions, incomplete/foreign output markers and paths outside the granted output are refused. Clients cannot choose filesystem paths. The server hashes and streams immutable files with bounded buffers.

The coordinator pins the manifests into one reducer input file per selected partition:

```json
{"partition":0,"partitions":2,"sources":[
  {"endpoint":"http://producer-a:8050","job_id":"job-MAP_A","token":"REPLACE_WITH_RANDOM_CAPABILITY_32_BYTES","bytes":123,"sha256":"REPLACE_WITH_64_HEX_DIGEST"},
  {"endpoint":"http://producer-b:8050","job_id":"job-MAP_B","token":"REPLACE_WITH_ANOTHER_RANDOM_SECRET_32_BYTES","bytes":456,"sha256":"REPLACE_WITH_64_HEX_DIGEST"}
]}
```

```sh
mapred shuffle-reduce --input partition-0.json --output reduced-0
# The same manifest can be an approved AM JobSpec with kind="shuffle-reduce".
```

Reducers fetch the specified partition from each HTTP(S) origin, disable proxies/redirects, and check job/partition headers, pinned length, SHA-256 of the actual body, strictly sorted combined keys and hash-partition membership. Invalid or truncated data publishes no output. Downloaded runs merge with at most 32 readers per pass. Task failure uses existing scheduler retry budgets; stale workers still cannot commit final results. Producer and reducer data roots can be entirely different local filesystems on different hosts. RM/native-NM control metadata and final-output coordination currently retain their documented shared-root requirement.

This is an authenticated native HTTP shuffle protocol, not Hadoop ShuffleHandler/IFile compatibility. Use HTTPS reverse proxies or a private trusted network for bearer capabilities; the built-in producer listener is HTTP. Do not publish capability-bearing manifests to untrusted users. Standalone cross-process and corruption tests are available without Java:

```sh
cargo test -p hadoop-jobs --test shuffle
DIR=/bins bash tools/yarn-shuffle-e2e.sh
# Both acceptance scripts run in a preprovisioned non-root/offline Debian image.
docker run --rm --network none --user 65534:65534 --tmpfs /tmp:rw,mode=1777 \
  -e DIR=/bins -v /absolute/native-binaries:/bins:ro -v "$PWD:/src:ro" \
  native-test-bookworm bash /src/tools/yarn-shuffle-e2e.sh
docker run --rm --network none --user 65534:65534 --tmpfs /tmp:rw,mode=1777 \
  -e DIR=/bins -e JAVA_HOME=/opt/jdk -e YARN_REFERENCE_JARS=/jars \
  -v /absolute/native-binaries:/bins:ro -v /absolute/pinned-jars:/jars:ro -v "$PWD:/src:ro" \
  native-test-bookworm-jdk17 bash /src/tools/yarn-protocol-e2e.sh --restart-rm
```

## Exact Hadoop TeraGen generation and checksum

Default `mapred teragen --rows N --output DIR` starts with the official zero LCG state and row zero. The recurrence is `X[n+1] = (0x2360ed051fc65da44385df649fccf645 * X[n] + 0x4a696d47726179524950202020202001) mod 2^128`. The generator advances once per record. Row numbers support all 128 bits; `--start-row` uses exact skip-ahead, so generating a range matches slicing the full official sequence. Existing `--seed` remains available as an explicitly nonstandard initial state extension; both flags accept unsigned decimal or `0x` hexadecimal values up to 128 bits. The default seed changed from the old native generator's `1` to official `0`.

```sh
mapred teragen --rows 1000 --output official
mapred teragen --rows 100 --start-row 1000 --output official-range
mapred teragen --rows 2 --seed 0xfedcba98765432100123456789abcdef --output custom-seed
```

Each 100-byte binary record has the original layout: bytes 0..9 are the random state's high ten bytes; bytes 10..11 are `00 11`; bytes 12..43 are the row ID as 32 uppercase hexadecimal ASCII digits; bytes 44..47 are `88 99 AA BB`; bytes 48..95 repeat each of the twelve low random hex digits four times; bytes 96..99 are `CC DD EE FF`. The binary format has no added newline.

Generator and binary sort counters include `hadoop_checksum`, the lowercase unpadded hexadecimal sum of each record's IEEE CRC32 modulo 2^128, and `hadoop_checksum_counter`, the low 64 bits interpreted as a signed Java long, matching TeraGen's `CHECKSUM` counter. TeraValidate emits the same full checksum as `checksum`, alongside `checksum_counter` and `checksum_algorithm`. Sorting preserves that checksum. Empty data has checksum `0`. This replaces the former native FNV checksum and makes the output directly comparable to Hadoop TeraValidate's `checksum` report.

Frozen full-record vectors cover the first default records, row 1000, row IDs beyond 64 bits, the maximum 128-bit row ID, and an explicit 128-bit seed. The expected bytes and CRC sums were generated by the actual upstream Java classes, not by this Rust implementation. See [THIRD_PARTY.md](THIRD_PARTY.md) for exact source URLs, attribution, retained Apache notices, SHA-256 hashes, and the optional explicitly invoked JDK reference acceptance command. Java reference sources live outside the repository; the script requires `--reference-dir /external/reference-directory`, validates pinned upstream SHA-256 hashes, and only compares immutable vectors. Native jobs remain JVM-free; Cargo tests read the fixed fixture without invoking Java.
