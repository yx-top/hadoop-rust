# Official Hadoop 3.5.0 server comparison

## Latest paired run

The current [Linux run](../tools/reference-client/results/server-compare-result.json) used identical SHAKE-256 bytes on both clusters. The client now sends 256 KiB packets and backs off on explicit transient addBlock placement failures. Each endpoint completed 100 writes and 100 verified reads. See [latest measurements and limitations](production-readiness.md) for all percentiles and throughput. The [failed placement run](../tools/reference-client/results/server-placement-failure.json) is retained to document the regression. The [ACL fixture](../tools/reference-client/results/server-acl-fixture.json) was imported with `python3 tools/reference-client/verify_import.py ARCHIVE --security-metadata --bins target/x86_64-unknown-linux-musl/release`. Use a small run with one 16384-byte sample to stay within the 24 MiB archive limit. The default benchmark archive does not contain all file blocks.

## Earlier baseline before increasing the packet size

`tools/reference-client/results/server-compare-linux-100.json` records a completed local Linux comparison using the **same Rust `hdfs` CLI** against a native Rust NameNode + three DataNodes and an official Apache Hadoop Java 3.5.0 NameNode + three DataNodes. Both endpoints passed 100 writes and 100 complete byte-for-byte reads with 1 MiB files, 256 KiB blocks, requested replication 3, and four workers. This verifies the exercised SIMPLE metadata/DataTransfer operations in both directions of the implementation boundary; it is not secure Java authentication or whole-Hadoop compatibility.

| Endpoint | Phase | Success | Logical MiB/s | P50 ms | P95 ms | P99 ms |
|---|---|---:|---:|---:|---:|---:|
| Native Rust | write | 100/100 | 0.807 | 1497.24 | 17925.42 | 18951.58 |
| Official Java 3.5.0 | write | 100/100 | 2.668 | 1424.12 | 2286.43 | 2442.59 |
| Native Rust | read | 100/100 | 82.378 | 41.71 | 79.68 | 107.84 |
| Official Java 3.5.0 | read | 100/100 | 62.498 | 60.92 | 110.51 | 114.24 |

These measurements include CLI startup/connection overhead and were collected in a shared Windows/WSL development environment with uncontrolled background load and page cache. The native write tail has substantial interference: a separate native-only 100-sample run retained in `native-load-linux-100.json` measured 2.678 MiB/s and write P99 1820.00 ms under the same configured workload. This variation prevents a credible speed ranking or production capacity claim. Raw samples, commands, binary hashes, runtime/source artifact hashes, process cleanup and full content verification are retained for reproduction and diagnosis. Services use local temporary Linux directories and loopback listeners only; JVMs are reference tooling, not production dependencies.

Official server dependencies come from Maven Central over verified HTTPS, strict Maven checksums and independently checked official SHA-1 sidecars; `server-artifacts.lock.json` pins execution to SHA-256. `server-pom.xml` includes the official tests JAR only for webapp resources absent from the main server JAR. No official implementation classes were modified. The harness sets min block size to 4096 explicitly and mini-cluster metrics mode because multiple official daemons run in one JVM. A matching runtime must be acquired separately; the run used Eclipse Temurin OpenJDK 17.0.21.1+2. `target/reference/linux-jre-metadata.json` records the official acquisition metadata; archive SHA-256 is `5a092a0bc21de4c3d855480edd7945be9cfe157b38cdb84dac280511893bb009`.

Reproduce after resolving runtime JARs using the committed POM/settings into `target/reference/server-m2` and `target/reference/server-jars`:

```sh
python3 tools/reference-client/server_compare.py --java-home /path/to/jdk17 --bin-dir target/x86_64-unknown-linux-musl/release --samples 100 --bytes 1048576 --block-size 262144 --concurrency 4
```

The first acquisition uses `--record-lock` only after official checksum verification; subsequent runs require the committed lock. On Windows, pure Java reference server startup was blocked by official Hadoop's `winutils.exe` requirement, retained as `server-compare-windows-blocked.json`; no old/unverified Windows helper was reused. Linux avoids this dependency. Precompiling `ReferenceServer.java` with Java 17 and using `--precompiled-classes DIR` allows running with a Linux JRE instead of downloading a second full JDK.

On shutdown the official client requests safe mode and `saveNamespace()`. The runner retains real `name/current/fsimage_*`, matching `.md5`, `VERSION`, and a bounded sample of DataNode `finalized` block/meta files under `target/reference/official-server-artifacts/RUN_NAME`, with a SHA-256 manifest. These artifacts are temporary reference fixtures, not a claimed migration pass. A separate deterministic 12037-byte Java-written file `/migration-fixture/known-12037.bin` is retained with local expected bytes and SHA-256 by current harness versions to support migration checks. Remote workload retention is restricted to each run's unique directory on the disposable reference cluster.

The completed fixture-only run is saved in `server-fixture-result.json`. Its checkpoint is `target/reference/official-server-artifacts/server-compare-t90pxfjo/name/current/fsimage_0000000000000000044`; matching `.md5`, `VERSION`, finalized replicas, and `known-12037.bin` are preserved beside it. The known file's SHA-256 is `e8987e845aad4c48c75a742be0993e7c5d0b6ea874f9a88a4a7e488c21047e22`. The official Java client wrote three 4096/4096/3845-byte blocks with replication three and verified a complete read before the checkpoint. This fixture run and the 100-sample comparison both report all owned services stopped.
