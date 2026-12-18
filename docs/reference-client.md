# 原版 Hadoop 3.5.0 客户端互通参照

2026-12-17 在 Windows 本机使用**未经项目修改的 Apache Hadoop 3.5.0 Java 客户端**连接临时 Rust NameNode/DataNode，实际执行远程 RPC 与块传输。修复后，单 DataNode / replication=1 和三 DataNode / replication=3 的两次运行均为 **16/16 断言通过**。所有节点仅绑定 `127.0.0.1`，运行后已停止。

这是一组有明确范围的客户端互通证据，不是 Hadoop 全量兼容性认证。没有运行原版 Java NameNode，因此不构成两个服务端行为完全等价的差分证明。此次使用 SIMPLE 明文隔离端点，不验证原版客户端与原生 mTLS、Kerberos、SASL 的互通。

## 独立性与校验

参照端为 Maven Central 的 `org.apache.hadoop:hadoop-client-api:3.5.0`、`hadoop-client-runtime:3.5.0`，加其运行所需依赖和 `slf4j-simple` 日志绑定，当前共七个 JAR；初次元数据运行使用前六个，随后为诊断非空写失败加入日志绑定。没有使用 Rust SDK、项目生成的 protobuf 客户端或模拟服务。坐标、原始下载地址、字节数、官方 SHA-1 和锁定 SHA-256 均保存在 [artifacts.lock.json](../tools/reference-client/artifacts.lock.json)。

下载通过系统 `curl` 验证 HTTPS 证书，先核对官方 `.sha1`，再核对仓库固定 SHA-256；运行器在 `javac` 和任何 Hadoop 类加载前重新核对所有 JAR 的 SHA-256。未关闭 TLS 校验。官方 `.sha512` 不可用；SHA-1 是旧式完整性校验，不能等同于现代签名认证，本次也没有声称完成 PGP 签名验证。初次获取时由已验证 HTTPS 提供来源，后续执行由固定 SHA-256 防止替换。

本机 Python urllib 的证书链验证失败；系统 curl 的正常证书验证成功，因此工具采用 curl。没有使用跳过证书校验的下载方式。

首次两组参照为 Oracle JDK `17.0.3.1+2-LTS-6`。本次没有安装 `winutils.exe`、Hadoop native DLL 或 Java 服务端；其缺失产生的 Shell 警告保留在日志中，没有阻止远程 HDFS 操作。另用 Temurin 21.0.11+10 在重新构建的 Windows 二进制上复查三节点三副本，同一组 16 项断言全部通过，子进程已关闭。见 [JDK 21 独立结果](../tools/reference-client/results/post-fix-three-dn-jdk21-result.json)。

Rust 二进制由真实构建产生：

```text
cargo build --locked --offline -p hadoop-namenode -p hadoop-datanode
```

每次结果记录实际启动二进制和 Java 测试源码的 SHA-256、完整启动参数、临时端口、进程 ID 与用例结果。此独立参照工具及 JVM 仅用于验证，没有加入生产 Cargo 构建、分发包或运行依赖，也没有部署服务器。

## 实际用例与证据

测试源码见 [ReferenceClient.java](../tools/reference-client/ReferenceClient.java)。每个动作均由原版 `FileSystem` / `DistributedFileSystem` 发起，检查返回值和后置状态；没有仅凭方法名命中认定通过。

| 用例 | 断言 |
|---|---|
| mkdirs、stat、listStatus | 远程创建目录；返回目录类型、hdfs owner；列出准确名称与条数 |
| setPermission | 设为 0700，随后读取确认 |
| rename | 原目录消失，新目录存在 |
| getContentSummary | 两个目录、零文件的精确计数 |
| missingStat | 原版客户端得到 FileNotFoundException |
| createEmpty、deleteFile | 原版 create/complete 完成零字节文件并能删除 |
| writeNonEmpty | 原版输出流写入并关闭 12,037 字节，blockSize=4,096；读取状态确认长度 |
| readNonEmpty | 原版输入流启用其正常校验路径，readFully 后逐字节比较全部数据并检查 EOF |
| blockLocations | 返回三个块；每块返回的副本位置数等于本次 replication |
| seekRead | 从偏移 3,000 读取 5,000 字节，跨越块边界并逐字节比较 |
| deleteNonEmpty、deleteDirectory、cleanupOwnNamespace | 文件、目录和本次 UUID 命名空间删除后不存在 |

载荷由确定性公式 `(i*37+11)&255` 生成；三块长度为 4,096、4,096、3,845。三节点运行启动的是三个独立原生 DataNode，每个节点均通过 `--peer` 明确允许另外两台的回环地址；不是将同一节点重复填入命令。

| 运行 | 原版客户端结果 | 保留快照 |
|---|---|---|
| 元数据初次正例：1 DN / replication=1 | 11/11；尚未加入非空文件用例 | [metadata-result.json](../tools/reference-client/results/metadata-result.json) |
| 修复前：1 DN / replication=1，加入非空文件 | 12/16；写、读、块数、seek 四项失败 | [pre-fix-data-result.json](../tools/reference-client/results/pre-fix-data-result.json)、[原版 stderr](../tools/reference-client/results/pre-fix-data-stderr.txt) |
| 修复后：1 DN / replication=1 | 16/16，Java exit=0 | [post-fix-single-dn-result.json](../tools/reference-client/results/post-fix-single-dn-result.json)、[stderr](../tools/reference-client/results/post-fix-single-dn-stderr.txt) |
| 修复后：3 DN / replication=3 | 16/16，Java exit=0 | [post-fix-three-dn-result.json](../tools/reference-client/results/post-fix-three-dn-result.json)、[stderr](../tools/reference-client/results/post-fix-three-dn-stderr.txt) |

原始运行目录仍在 `target/reference/run-*`，包含 NN/DN 日志、Java stdout/stderr、编译日志、临时存储和 `result.json`。快照保留实际本机路径供核对；重跑时目录名与端口自然不同。

## 已发现的差异和修复前失败

首次用 Java 默认 replication=3 连接只有一个 DN 的夹具，空文件 `create` 被 Rust 返回 `RemoteException(java.io.IOException): insufficient datanodes`；之后删除不存在文件返回 false。这个失败保存在 [replication-limit-result.json](../tools/reference-client/results/replication-limit-result.json)。正例显式设置 replication=1；另以真实三个 DN 验证 replication=3。这里只报告原版客户端实际遇到的限制，没有运行原版 NameNode 对照，不能据此断言两者全部副本分配语义一致。

首次非空文件运行暴露了真实块协议不兼容：第一块后，第二块 ACK 通道收到 EOF；原版 DataStreamer 最终报告 `All datanodes ... are bad. Aborting...`。随后读和 seek 报 `CannotObtainBlockLengthException`，未完成的第二块长度为零，块位置只返回两个块。后续读失败是写失败的连带结果，不能当作独立读取实现错误的证明。日志和失败快照未被成功结果覆盖。

修复工作由 DataNode 负责方完成：原版 DataStreamer 的 packet sequence number 跨块连续，而每块 offset 重新从零开始。此参照任务没有修改生产实现；在通知修复后重新构建真实二进制，再运行上述单 DN 和三 DN 正例。成功范围仅包括当前这组已执行断言，不能扩展为流水线故障恢复、任意 packet 模式或整个 DataTransferProtocol 已通过。

## 重现

要求 Python 3.10+、带有效证书信任的 curl、JDK 17 或 21 以及 Rust 工具链：

```powershell
python tools/reference-client/fetch.py
python tools/reference-client/run.py --build --java-home D:\software\JDK\jdk-17.0.3.1
python tools/reference-client/run.py --java-home D:\software\JDK\jdk-17.0.3.1 --datanodes 3 --replication 3
python -m unittest discover -s tools/reference-client -p test_reference_client.py -v
```

`fetch.py` 普通运行必须匹配已提交锁，不应为绕过失败使用 `--record-lock`。该选项仅用于维护者有意审核新来源后更新锁。缺失或篡改 JAR 会在 Java 编译/执行前失败；三项校验门测试已验证正确内容通过、篡改拒绝、缺失拒绝。

运行器只在 `target/reference` 下创建存储，清除子进程继承的外部 Hadoop 配置变量，只对本次 UUID 命名空间操作，并在 `finally` 停止自己启动的 NN/DN。成功结果文件的 `owned_processes_stopped=true` 已核对；未操作已有集群或非临时目录。

还未验证的内容包括原版服务端基准、权限负例完整集合、非 hdfs 用户、多客户端并发、追加、租约恢复、流水线故障/节点断电、HA、升级、TLS/SASL/Kerberos、加密、纠删码、配额极限、任意文件/块规模以及所有原版 RPC。上述结果不能登记为全部 Hadoop 3.5.0 RPC 通过。
