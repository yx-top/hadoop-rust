# hadoop-rust

面向 Apache Hadoop 3.5.0 的独立 Rust 实现。当前为开发版，可在隔离环境运行。生产构建、CLI、集群服务和内置作业均不依赖 JVM、JNI 或 Java 工具链。仅支持显式选定的协议与功能，尚不能用于生产替换。**SIMPLE 身份由客户端声明。非回环 NameNode 和 DataNode 默认要求原生双向 TLS。请在隔离环境验证，勿连接真实业务数据。**

[当前验证与上线缺口](docs/production-readiness.md) · [切主、安全配置与恢复演练](docs/operations.md) · [原版 3.5.0 客户端互通](docs/reference-client.md) · [RPC 静态审计](docs/rpc-coverage.md)

## 从源码构建和验证

使用 Rust 1.99.0、Cargo.lock 和 Rust 2024。Protobuf 通过 protox 与 prost 在构建时生成，无需 protoc。TLS 后端 ring 需要目标平台的 C 编译器及归档工具。Python 3 用于外部验收和打包。

```sh
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
cargo build --locked --workspace --bins
cargo run --locked -p compat-check -- --dir compat/3.5.0 --report target/compat-report.json
python3 -B tools/test_hdfs_compare.py
python3 -B tools/test_rpc_coverage.py
python3 -B tools/rpc-coverage.py --check-doc docs/rpc-coverage.md
```

Linux 单机直接运行整套原生 HDFS 作业回归，脚本自动管理临时目录、三个 DataNode 和一个 NameNode。请预留回环端口 19000、19866 至 19868。

```sh
sh crates/jobs/tests/hdfs-regression.sh "$PWD/target/debug"
```

Linux 静态开发包在解包后可直接执行以下命令。完整隔离集群和故障测试见 [Docker 操作说明](docs/docker.md)。

```sh
sha256sum -c SHA256SUMS
sh crates/jobs/tests/hdfs-regression.sh "$PWD/bin"
```

## 实现与入口

| 组件 | 已实现范围 | 关键限制 |
|---|---|---|
| [配置](crates/common/README.md)、IPC、protocol | XML 资源合并、变量、单位、脱敏，Hadoop IPC v9、Protobuf、SIMPLE、原生 TLS 1.3 双向认证 | 仅部分配置已接入服务，原生 SCRAM 与委托令牌有独立格式，缺原版 Kerberos、SASL 和令牌认证 |
| [NameNode](crates/namenode/README.md) | 按路径提交、租约、配额、读写、新块追加、已完成块 fsync、权限、用户 ACL、扩展属性、快照、合并、整块截断、副本修复与回收 | 组权限通过静态文件解析，自动切主依赖原生多数派，写操作串行 |
| [DataNode](crates/datanode/README.md) | v28 数据传输，三副本管线，同步确认，CRC32/CRC32C，块级并发、发布恢复、mTLS 和短期授权 | 支持不可变 CREATE 目标替换与密钥热轮换，单块上限 128 MiB，未实现原版 RBW 任意偏移恢复 |
| [客户端](crates/client/README.md)、[WebHDFS](crates/webhdfs/README.md) | Rust SDK、hdfs dfs/dfsadmin、HTTPS 双阶段跳转、证书身份绑定和范围读 | [命令和配置](docs/cli-compatibility.md)仅部分兼容，RS-6-3 容器和 AES-GCM 为原生扩展 |
| [JournalNode](crates/journal/README.md)、[离线镜像](crates/fsimage/README.md) | 三节点多数派、epoch 隔离、重启恢复，读取基本 HDFSIMG1 文件 | 支持租约自动切主、日志压缩、检查点和[离线导入](crates/migration/README.md)，缺原版 QJM 和完整双向迁移 |
| [YARN 与 MapReduce](crates/jobs/README.md) | 本地与远程 RM/NM、持久队列、配额、重试、取消、提交恢复，Streaming、WordCount、TeraGen、排序和验证 | 支持部分原版 PB RPC、非托管 AM 和 TCP 分区归并。控制与提交依赖共享目录，缺原版 ShuffleHandler |
| [S3](crates/s3-connector/README.md) | SigV4、HEAD、GET、PUT、分页和 HDFS 双向复制 | 限单文件，缺 multipart、递归同步和完整 S3A 语义 |
| [DistCp](crates/distcp/README.md) | 顺序递归复制，SHA-256 回读，目标冲突拒绝，非覆盖提交 | 不包含分布式调度、增量同步及全量元数据保留 |
| [兼容检查](crates/compat-check/README.md) | 来源清单、证据文件、二进制依赖与镜像探测 | 证据需逐项审核，清单校验成功不代表行为通过 |

## 核验依据

严格检查可执行 `cargo run --locked -p compat-check -- --dir compat/3.5.0 --require-complete --report target/release-gate.json`。当前预期退出码为 1。未评估、失败、不支持或缩减基线均无法通过。未加严格标志时只检查清单和已给出的证据结构。


- [本次实测记录与缺口](docs/validation-2026-12-17.md) · [验收方法](docs/verification.md) · [HDFS 验收设计](docs/hdfs-acceptance.md)
- [工程路线与发布条件](docs/implementation-plan.md) · [性能对照方法](docs/benchmarks.md) · [上游清单](compat/README.md)
- 协议来源锁定 [Apache Hadoop 原始提交](https://github.com/apache/hadoop/tree/dbcc7cd797100e6b32cd84f85b53a5193a5f9af0)。[导入 schema 的 Git blob](compat/3.5.0/imports.json) 在打包时逐个校验。原始授权和归属见 [LICENSE](LICENSE.txt)、[NOTICE](NOTICE.txt) 及 [TeraGen 归属](crates/jobs/THIRD_PARTY.md)。


### Native opt-in client encryption and rotation

The SDK `encryption::EncryptionKeys::from_keys` / `from_file` and
`HdfsClient::enable_encryption` enable native envelope encryption for ordinary
`put` and `get`. Encryption is disabled by default. CLI example:

```sh
umask 077
# Provision a random 32-byte KEK securely; keyring lines are VERSION HEX64.
hdfs --encryption-keyring /secure/keys --encryption-key-id v2 fs -put local /secret/file
hdfs --encryption-keyring /secure/keys --encryption-key-id v2 fs -get /secret/file local-copy
```

Use owner-only keyring access (Unix group/other permissions are rejected;
Windows ACLs must be provisioned by the operator). HDFS permissions and block
authorization remain enforced normally; select restrictive file permissions via
SDK WriteOptions when required. Keys are never stored on the NameNode/DataNodes.
Keep KEKs backed up securely: losing a required version loses access to its files.

Each write creates a CSPRNG independent 256-bit file key, wrapped by the active
KEK using `ring` AES-256-GCM. The authenticated header includes version, key ID,
random file ID, nonce prefix and record size. Wrapping binds the canonical absolute
HDFS path. Records authenticate their sequence, type and length; the authenticated
footer binds total plaintext length and record count. Reads authenticate the whole
file in an anonymous secure temporary spool before releasing plaintext to the
caller; this needs temporary disk space equal to plaintext length. Failed reads
release no plaintext. Local download output may have been created empty already.
Metadata and quotas describe ciphertext sizes, while put/get return plaintext byte
counts. Plaintext files are rejected when reading with encryption enabled.

Rotation selects a new active version for new writes and retains old versions in
the keyring for existing reads. Existing files are not rewritten automatically.
To migrate an existing file, decrypt then explicitly upload it with the new active
version, preserving the canonical destination path. Header-only rewrapping is
unsupported because records authenticate the header. Append, seek/range reads,
rename, concat, truncate and native EC composition are explicitly rejected while
encryption is enabled. Out-of-band rename, directory rename, snapshot aliases or
copy to another path cause authentication failure on later encrypted reads.
Disable encryption only for intentional raw ciphertext operations.

This native `NHENC001` format is **not compatible with Hadoop KMS, encryption
zones, Java transparent encryption, or FileEncryptionInfoProto**. Original Hadoop
encrypted metadata continues to be rejected. No KMS server integration is claimed.
`tools/encryption-e2e.sh` exercises a real native NN/three-DN CLI deployment;
unit tests cover boundaries, version retention/removal, corruption, truncation,
record replay, wrong paths/keys and no plaintext release on failure.
