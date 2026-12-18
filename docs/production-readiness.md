# Hadoop 3.5.0 原生 Rust 版验收记录

2026-12-17，开发版本 0.1.0-dev。**禁止作为完整兼容版本切换生产流量。** 可在隔离环境验证下表列出的子集。Linux x86_64 静态包包含 13 个程序，构建及服务运行无需 JVM。Java 仅用于独立原版对照。源码对应 Hadoop 3.5.0 提交 `dbcc7cd797100e6b32cd84f85b53a5193a5f9af0`，打包时逐个验证 20 个 proto 文件。

## 上线阻断项

| 优先级和领域 | 已跑通 | 阻断生产替换的缺口 |
|---|---|---|
| P0 主备、写管线、日志 | 三个 JournalNode、两个 NameNode，多数租约、旧主隔离、降级切回，检查点及后缀回放。CREATE 中途断开后更换目标并验证三副本，尾块已封口且各副本一致时可回收租约 | 原生仲裁协议，缺原版 QJM。未封口块任意偏移恢复、跨主故障时在途命令的持久追踪仍缺。单事务和检查点解压后最多 128 MiB，压缩后仍受 8 MiB 记录上限约束 |
| P0 离线迁移和恢复 | 真实 FSImage 及 MD5、VERSION、部分连续 EditLog，块 CRC、代数、独立三副本回读。保留 ACL 掩码、目录默认 ACL、user 和 trusted 扩展属性 | 缺完整 EditLog 操作、快照差异、原版加密及条带文件、原版格式反向写回。已验证 txid 93–96 的 SET_ACL、SET_XATTR、REMOVE_XATTR 及不支持的命名空间整批回滚。创建时内嵌的 ACL/扩展属性、默认 ACL 下创建子项和打开文件的并发属性更新仍拒绝。离线输入、内存与块大小有限制 |
| P0 身份、认证与权限 | mTLS、证书主体绑定、服务端用户组、ACL 和掩码，原生委托令牌持久续期与撤销、块授权热轮换，原生 SCRAM 库验证服务端证明 | 缺原版 Kerberos/GSSAPI、TOKEN SASL、授权代理与完整权限语义。管理员固定 root/hdfs。NN 委托日志限单机，原生 SCRAM 未接入命令行服务。SIMPLE 允许自报身份 |
| P0 纠删码和加密 | RS-6-3 编解码及三擦除组合，原生文件容器、客户端 AES-256-GCM、按版本读旧钥、块令牌换钥 | 原生容器未实现分布式条带放置与原版 EC 元数据。缺 KMS、透明加密区和已有文件密钥重包。加密文件绑定路径，改名后无法按新路径解密 |
| P0 YARN 和 Shuffle | 部分原版 PB RPC、非托管 AM、RM 强制终止后 Allocate 回放，容器报告与停止，两个发送端和两个 NM 通过 TCP 合并分区 | 缺完整 AM 托管、隔离运行时、资源调度和原版 IFile/ShuffleHandler。提交和控制仍依赖共享目录，未做跨物理机验收 |
| P1 命令、配置、连接器 | [命令及差异](cli-compatibility.md)，XML 合并、final、部分 -D 覆盖，真实 MinIO SigV4 及 S3 与 HDFS 单文件往返，递归 DistCp | CLI 输出与退出码、配置默认值及运行语义未逐项验收。缺完整 S3A、多段上传、并发增量同步和其他连接器 |
| P1 可靠性和性能 | 单台服务器 Docker 故障演练、五容器并发，WSL 真实原版对照和逐次采样 | 缺多台独立宿主机、机架分区、断电、磁盘满、长稳、容量上限、可复现的吞吐与尾延迟验收。当前对照下 Rust 写吞吐偏低 |

## 已核验的结果

- Windows GNU 工作区 `cargo test --locked --workspace` 共 255 项通过。格式、Clippy 全目标严格检查及 Python 6 + 12 + 3 项测试通过。Windows 链接器有 .drectve 告警。修正并发日志测试的临时目录重名，并隔离短租约计时与大文件刷盘，未调整服务租期。
- Linux 13 个 ELF 通过直接依赖检查。上游清单包含 2015 个配置项、366 个 RPC 和 26 个场景。严格检查退出 1，2407 项均未提交逐项验收证据。该数字不代表失败用例数。[静态审计](rpc-coverage.md) 检出 83 个服务端方法候选，其中 HDFS 70、YARN 13，其余 283 个未匹配。名称命中不构成行为验收。
- 服务器运行 14 类 Docker 回归，含五容器用例连续三轮。自动切主一次测得 4383 ms，epoch 1、2、3。另一次曾出现并发删除后物理块未及时清空，已增加等待源 DN 执行完在途修复并等待目标再次报告的逻辑，以及交错时序单测。该追踪状态保存在内存中，重启与离线节点仍需更多验证。临时容器、网络、工作目录已回收，使用已有镜像。
- [官方 Java HDFS 客户端](../tools/reference-client/results/latest-java-client-result.json) 的三副本验证 16 项通过。[Java YARN 客户端](../tools/reference-client/results/yarn-protocol-result.json) 通过 RM 重启回放。两者均在隔离的 SIMPLE 环境运行。
- [官方镜像生成记录](../tools/reference-client/results/server-acl-fixture.json) 与 [Linux 导入验证](../tools/reference-client/results/verified-acl-linux.json) 覆盖 txid 29 的 6 个 inode。文件 12037 字节，三副本逐个单独上线并逐字节读取。命名用户具有 rw- 条目，受 r-- 掩码约束只能读，陌生用户不可读。核对目录默认 ACL 和包含零字节的二进制扩展属性。原版操作码范围见 [迁移说明](../crates/migration/README.md)。
- [运行和恢复](operations.md) 包含租约参数、故障处置、版本密钥和导入命令。[原生安全边界](native-security.md) 说明认证与令牌限制。

## 同一 Rust CLI 对照原版服务

[本轮原始样本](../tools/reference-client/results/server-compare-result.json) 使用两组 NN + 3 DN、4 并发、单文件 1 MiB、块 256 KiB、副本数 3。使用同一份确定性内容，读回逐字节对比。每次观测包含 CLI 进程启动和连接时间。

| 服务端 | 操作 | 成功次数 | MiB/s | P50 ms | P95 ms | P99 ms |
|---|---|---:|---:|---:|---:|---:|
| Rust | 写 | 100/100 | 3.577 | 1107.07 | 1188.70 | 1395.04 |
| Hadoop 3.5.0 | 写 | 100/100 | 9.627 | 432.51 | 504.57 | 567.84 |
| Rust | 读 | 100/100 | 215.369 | 17.04 | 21.06 | 40.58 |
| Hadoop 3.5.0 | 读 | 100/100 | 113.543 | 34.95 | 39.36 | 40.73 |

一次增加数据包大小后的[失败对照](../tools/reference-client/results/server-placement-failure.json)中原版仅 81 次写成功。服务端报告无法选出三份副本。现在对明确的分配前暂时失败使用有限次数、限时退避，不降低副本要求，不重试未知传输错误。[此前复测](../tools/reference-client/results/server-post-repair.json)两端也均通过，Rust 和原版写入 P99 分别为 1447 和 4927 ms，尾延迟排名与本轮相反。共享 WSL 环境、执行顺序和缓存影响较大，100 个样本不足以支持生产容量、速度优势或 SLA 承诺。参见[复现和历史结果](official-server-comparison.md)。

## 发布检查

在源码根目录运行以下命令。只有审核并提交逐项证据后才可通过最后一项。原版验收所用的 JDK 和官方工件不随生产包发布。

```sh
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
python3 -B tools/rpc-coverage.py --check-doc docs/rpc-coverage.md
cargo run --locked -p compat-check -- --dir compat/3.5.0 --require-complete --report target/release-gate.json
```
