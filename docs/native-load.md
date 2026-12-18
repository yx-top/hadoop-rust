# Reproducible CLI load sampling

`tools/native-load.py` needs Python 3 standard library and built `namenode`, `datanode`, `hdfs` binaries. It launches an isolated loopback NameNode and three DataNodes by default, generates one random payload, warms up registration with verified write/read, then measures concurrent write and read phases. Every successful read must equal the entire original payload. It uses a unique remote directory and removes only that directory, stops only processes it started, and retains service logs and local state under its reported temporary work directory.

```sh
DIR=/bins python3 tools/native-load.py --samples 100 --concurrency 8 --bytes 1048576 --block-size 262144 --replication 3 --output /results/native.json
```

`--bin-dir /bins` is equivalent to `DIR=/bins`. Windows executable suffixes are selected automatically. No Hadoop installation, Java, Python packages or network downloads are needed for native sampling.

An existing service can receive exactly the same payload size, concurrency, sample count and replication settings:

```sh
python3 tools/native-load.py --bin-dir /bins --namenode 127.0.0.1:9000 --samples 100 --concurrency 8 --bytes 1048576 --block-size 262144 --replication 3 --output /results/existing.json
```

For an original Hadoop client/server comparison, supply a client command prefix as a JSON argv array. The script appends `-mkdir`, `-put`, `-cat` and `-rm`. Shell interpolation is never used. Placeholder substitution supplies the configured settings; the external prefix must actually apply them:

```sh
python3 tools/native-load.py --namenode 127.0.0.1:8020 --client-command '["/opt/hadoop/bin/hdfs","dfs","-Ddfs.replication={replication}","-Ddfs.blocksize={block_size}","-fs","hdfs://{namenode}"]' --samples 100 --concurrency 8 --bytes 1048576 --block-size 262144 --replication 3 --output /results/java.json
```

Each result records successful/failed samples, every latency, nearest-rank P50/P95/P99, logical bytes/second, phase wall time, configured replication/block size/concurrency, payload hash, binary hashes for owned native services, process IDs/commands and cleanup outcome. Nonzero status indicates workload failure. Warmup is excluded from measured phases. Replication is requested client configuration; this script does not independently inspect placement.

Latency includes CLI process startup, connection setup, RPC, disk and checksum work; throughput is logical payload throughput and excludes replication traffic. Reads usually hit OS cache. This script measures the entire CLI path and does not isolate persistent client or server capacity. Compare equivalent release builds, hardware, storage/cache state, background load, user/security configuration and command prefixes. Small smoke samples verify the harness; their tail percentiles do not establish production latency. Increase sample counts and repeat measurements for a meaningful comparison. There is no built-in performance pass threshold.

`tools/reference-client/results/native-load-smoke.json` records a successful three-sample/two-worker, three-replica, multi-block Windows run with full byte comparison and owned processes stopped. This proves harness execution and content correctness for that workload only.
