# Independent Hadoop 3.5.0 client reference

This harness uses the unmodified official `hadoop-client-api:3.5.0` and
`hadoop-client-runtime:3.5.0` JARs against new Rust NameNode/DataNode processes on
127.0.0.1. It does not use the Rust SDK or mocks. The JVM is a test-only reference;
it is not added to any production build, package, or runtime dependency.

Requirements: Python 3.10+, curl with a working certificate trust store, JDK 17
or 21, and built native binaries. Run from the repository root:

```powershell
python tools/reference-client/fetch.py
python tools/reference-client/run.py --build --java-home D:\software\JDK\jdk-17.0.3.1
python tools/reference-client/run.py --java-home D:\software\JDK\jdk-17.0.3.1 --datanodes 3 --replication 3
```

The same scripts support Linux; pass the local JDK path and build native debug
binaries there. `--build` runs `cargo build --locked -p hadoop-namenode -p
hadoop-datanode`. Without it, existing binaries are used and their SHA-256 is
recorded. No server outside this machine is contacted by the test runner.
`fetch.py` contacts Maven Central only to acquire reference artifacts.

Every artifact download is checked against Maven Central's SHA-1 sidecar over
verified HTTPS, then against the checked-in SHA-256 lock. `run.py` rechecks the
locked SHA-256 of every JAR before javac or Hadoop class loading. TLS verification
is never disabled. SHA-1 is a legacy checksum, not a modern authenticity proof;
the independent execution pin is SHA-256. No PGP signature verification is
claimed. Maintainers may deliberately regenerate the lock using `--record-lock`
after official SHA-1 verification; ordinary runs must use the committed lock.

All downloaded JARs, compiled Java classes, node storage, logs, and raw results
stay under `target/reference`. Each run creates a new directory and unique HDFS
namespace. The runner stops only processes it started, in `finally`, and preserves
logs after failure. It does not install winutils or native Hadoop libraries.

The Java checks exercise metadata, an empty file, and a 12,037-byte file split
into three 4,096-byte blocks, followed by full byte comparison, EOF, block
locations, and a seek spanning blocks. `--datanodes 3` supplies each DataNode
with explicit peer addresses for the other two. `--replication 3` with the
default one-node fixture reproduces the observed replication-limit failure and
returns nonzero. It is not a successful compatibility result.

Reports and raw stderr are written inside each run directory. The small snapshots
under `results` retain the actual observed successes and failures; see
`docs/reference-client.md` for their interpretation and test limits.
# Security boundary probe

`python tools/reference-client/security_probe.py --java-home JDK_PATH` uses the same locked official 3.5.0 JARs to check SASL protobuf schema decoding, rejection of the native `NATIVE` authentication method, and the Token URL envelope. Its saved result explicitly records that authenticated Java RPC and Kerberos were not exercised. See [native security](../../docs/native-security.md).

