# 第一条 HDFS 路径的验收设计

下表定义完整验收目标。原生三副本、重启与部分故障已有[单机容器验证记录](validation-2026-12-17.md)。每个用例至少记录上游提交、候选提交、拓扑和配置、输入种子、操作时间线、故障位置、客户端响应、重启后副本、校验和与差异。测试运行器不能将异常、超时或日志缺失记为成功。

M2 建议用一个 NameNode、三个独立的 DataNode 和客户端。每个服务拥有独立的持久卷。到 M3 再接入双 NameNode、三个 JournalNode、原生协调与切主控制器。每项测试保留原始观察结果，比较前只规范化时间和随机 ID，同时检查这些值之间的引用关系。

| ID | 输入与故障 | 必须验证 |
|---|---|---|
| H01 | 重放合法和截断的 IPC v9 连接头、请求头、错误响应与重试 | 拒绝非法帧且连接池可继续用。重试保留 clientId、callId，独立调用不串用请求身份 |
| H02 | mkdir、create、rename2、delete，权限拒绝，日志写到一半退出 | 重放有效前缀，拒绝有缺口或损坏的已提交记录。拒绝请求无持久化副作用，目标路径和返回码与参考一致 |
| H03 | 注册三个 DN、心跳和全量块报告，分配块、写入跨校验段和跨块文件 | 核对块 ID、generation stamp 和三台 DN 实际数据与校验文件，不能仅检查元数据报告 |
| H04 | DataTransfer v28 注入 CRC 错误、ACK 序号错误和下游写失败 | 检查 seqno、offset、reply、flag 和 ECN/SLOW 位。拒绝坏包、不得提前确认未成功写入的数据，校验读可切换至健康副本 |
| H05 | 使用与块大小匹配的校验段，覆盖边界前一字节、边界和后一字节。每段写入后 hflush 并重新 open | 新 reader 看到已刷新的字节。单独记录 getFileStatus 的长度，不从 hflush 推导磁盘持久性 |
| H06 | hflush 后不追加数据再 hsync，分别测试 UPDATE_LENGTH 和 END_BLOCK 组合 | 验证空同步包、磁盘同步与 ACK 顺序。分别核对 reader 可见性、NN 长度、块边界。模拟同步失败时不得虚报成功 |
| H07 | 写入中停止一个 DN，另测客户端退出、租约恢复及 append | 验证 pipeline 重建、失效 writer 拒绝、generation stamp、块修复及最终内容。按配置判断最小副本数和写入结果 |
| H08 | close、读回、原子 rename、重启 NN/DN，再读回、删除、重启 | 字节、长度、权限、校验和与命名空间一致。已删除对象不复活，未完成写入按租约规则恢复 |
| H09 | rename2 已写入并提交 edits，主动丢掉响应，切主后用同一请求身份重试 | 新主重放重试缓存，返回原操作结果，命名空间只变化一次。另测请求尚未送达的情况 |
| H10 | 写入期间令 Active 崩溃，切换后第一个客户端 RPC 直接为 addBlock 或 complete | 不先查询 getFileStatus。验证各自幂等逻辑及继续写、关闭、租约恢复，避免预热操作掩盖故障 |
| H11 | 阻断旧主对多数派的访问，丢失协调会话；另测集群失去多数派 | 旧 writer 被隔离，旧主读行为符合配置，不出现双主写；无安全提交条件时不得确认。恢复后 txid 连续，无确认数据丢失 |
| H12 | 3.5.0 的 fsimage、edits、数据目录副本，包含 ACL、快照、配额及损坏样本 | 导入后核对 inode、块和扩展属性。写入增量再演练回退，验证原有和新增数据。若只支持转换迁移，单列不支持原地混布的限制 |

## 上游证据

以下链接指向本轮锁定版本。测试以独立的外部观察方式重建断言。官方 [FileSystem 契约测试说明](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-common/filesystem/testing.html) 特别指出仅通过契约测试无法证明 HDFS 兼容。

- H01 对照 [TestIPC](https://github.com/apache/hadoop/blob/dbcc7cd797100e6b32cd84f85b53a5193a5f9af0/hadoop-common-project/hadoop-common/src/test/java/org/apache/hadoop/ipc/TestIPC.java) 和 [RpcConstants](https://github.com/apache/hadoop/blob/dbcc7cd797100e6b32cd84f85b53a5193a5f9af0/hadoop-common-project/hadoop-common/src/main/java/org/apache/hadoop/ipc/RpcConstants.java)。
- H02、H07、H08 对照 [TestLeaseRecovery](https://github.com/apache/hadoop/blob/dbcc7cd797100e6b32cd84f85b53a5193a5f9af0/hadoop-hdfs-project/hadoop-hdfs/src/test/java/org/apache/hadoop/hdfs/TestLeaseRecovery.java)、[TestFSImage](https://github.com/apache/hadoop/blob/dbcc7cd797100e6b32cd84f85b53a5193a5f9af0/hadoop-hdfs-project/hadoop-hdfs/src/test/java/org/apache/hadoop/hdfs/server/namenode/TestFSImage.java) 和 [TestRenameWhileOpen](https://github.com/apache/hadoop/blob/dbcc7cd797100e6b32cd84f85b53a5193a5f9af0/hadoop-hdfs-project/hadoop-hdfs/src/test/java/org/apache/hadoop/hdfs/TestRenameWhileOpen.java)。
- H03–H06 对照 [DataTransferProtocol](https://github.com/apache/hadoop/blob/dbcc7cd797100e6b32cd84f85b53a5193a5f9af0/hadoop-hdfs-project/hadoop-hdfs-client/src/main/java/org/apache/hadoop/hdfs/protocol/datatransfer/DataTransferProtocol.java)、[TestDataTransferProtocol](https://github.com/apache/hadoop/blob/dbcc7cd797100e6b32cd84f85b53a5193a5f9af0/hadoop-hdfs-project/hadoop-hdfs/src/test/java/org/apache/hadoop/hdfs/TestDataTransferProtocol.java)、[TestHFlush](https://github.com/apache/hadoop/blob/dbcc7cd797100e6b32cd84f85b53a5193a5f9af0/hadoop-hdfs-project/hadoop-hdfs/src/test/java/org/apache/hadoop/hdfs/TestHFlush.java) 和 [BlockReceiver](https://github.com/apache/hadoop/blob/dbcc7cd797100e6b32cd84f85b53a5193a5f9af0/hadoop-hdfs-project/hadoop-hdfs/src/main/java/org/apache/hadoop/hdfs/server/datanode/BlockReceiver.java)。
- H09–H11 对照 [TestRetryCacheWithHA](https://github.com/apache/hadoop/blob/dbcc7cd797100e6b32cd84f85b53a5193a5f9af0/hadoop-hdfs-project/hadoop-hdfs/src/test/java/org/apache/hadoop/hdfs/server/namenode/ha/TestRetryCacheWithHA.java)、[TestPipelinesFailover](https://github.com/apache/hadoop/blob/dbcc7cd797100e6b32cd84f85b53a5193a5f9af0/hadoop-hdfs-project/hadoop-hdfs/src/test/java/org/apache/hadoop/hdfs/server/namenode/ha/TestPipelinesFailover.java)、[TestQuorumJournalManager](https://github.com/apache/hadoop/blob/dbcc7cd797100e6b32cd84f85b53a5193a5f9af0/hadoop-hdfs-project/hadoop-hdfs/src/test/java/org/apache/hadoop/hdfs/qjournal/client/TestQuorumJournalManager.java) 和 [QJM 设计](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HDFSHighAvailabilityWithQJM.html)。
- H12 对照 [TestDFSUpgrade](https://github.com/apache/hadoop/blob/dbcc7cd797100e6b32cd84f85b53a5193a5f9af0/hadoop-hdfs-project/hadoop-hdfs/src/test/java/org/apache/hadoop/hdfs/TestDFSUpgrade.java)。

首批 RPC 来源可在 [rpc.jsonl](../compat/3.5.0/rpc.jsonl) 搜索 create、addBlock、complete、rename2、sendHeartbeat、blockReport、commitBlockSynchronization。HDFS 数据传输包、fsimage 和 edits 的语义必须另列，不能靠 RPC 名称推导。
