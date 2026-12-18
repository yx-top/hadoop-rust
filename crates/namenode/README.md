# Native NameNode

从仓库构建后，在隔离主机同一目录下分别启动以下进程。各存储路径需要独立、可写，首次启动 NameNode 使用空目录。

```sh
target/debug/namenode --bind 127.0.0.1:9000 --data-dir data/nn --datanode 127.0.0.1:9866
target/debug/datanode --bind 127.0.0.1:9866 --data-dir data/dn1 --namenode 127.0.0.1:9000
```

另开终端使用单副本配置。三副本运行方式见 [Docker 验证](../../docs/docker.md)。

```sh
export HADOOP_USER_NAME=hdfs
printf 'native hdfs\n' > data/input.txt
target/debug/hdfs dfs -mkdir -p /work
target/debug/hdfs -replication 1 dfs -put data/input.txt /work/input.txt
target/debug/hdfs dfsadmin -allowSnapshot /work
target/debug/hdfs dfs -createSnapshot /work before
target/debug/hdfs dfs -cat /work/.snapshot/before/input.txt
target/debug/hdfs dfsadmin -report
```

可显式传入 `--conf DIR`，或设置 `HADOOP_CONF_DIR`，读取本地 XML。当前接入单个本地 `dfs.namenode.name.dir` 和数字地址 `dfs.namenode.rpc-address`，命令行覆盖 XML。拒绝无法兑现的上游 Kerberos、SASL 和块令牌设置。原生 mTLS 和 HMAC 块授权用独立开关启用，详见[运行手册](../../docs/operations.md)。非回环明文测试必须显式指定 `--allow-insecure-simple`。SIMPLE 不验证身份，管理员为 hdfs 和 root。DataNode 使用显式的传输地址清单，配置的节点间复制还需指定各自允许的 `--peer`。

## 持久化与失败处理

- 数据库文件为 `namespace.redb`。本地独占打开，HRNS0002 每条 inode 数据与路径一起校验 SHA-256，清单校验总数和顺序。升级时原子转换旧 HRNS0001 单机快照，升级前应停机备份。事务成功后才发布内存状态。启动时拒绝未知版本或错误校验。旧开发构建写入的裸 JSON 与这个格式不兼容。请保留原目录，禁止直接复用 Apache NameNode 数据目录。
- 写入分配不可变块。`-appendToFile` 使用 APPEND 与 NEW_BLOCK，新块写完后调用 fsync，未发布的部分块没有 hsync 保证。完成文件前逐个确认目标副本尾部。未完成的写入会保留租约，未封口块的完整管线恢复仍缺。支持携带非负 retry count 的请求缓存，最多 512 条。普通客户端请求不会自动重试所有写操作。
- 快照冻结目录树的元数据并共享块。快照钉住的副本在最后一个引用删除后才进入退役清单。拒绝嵌套快照根、打开文件的快照、快照路径修改和被快照引用文件的副本数修改。截断只接受已有块边界。配额为已实现的目录计数和去重块空间模型，未覆盖全部快照差异计费。
- 心跳和完整块报告驱动恢复。坏副本有健康来源时先回收，再根据后续报告复制。正常删除需精确的退役记录。替换副本确认后才回收旧位置。永久离线节点不会自动改派备用机。
- 当前写操作串行，首次改动路径时记录旧 inode，提交变化行、租约、退役记录和重试信息。已配置的配额和部分删除逻辑仍需要扫描。大目录、超大命名空间和长时间运行尚未通过容量验证。使用 `--groups-file` 加载服务端用户组。原生租约自动切主、日志压缩、原版元数据和 finalized 块的离线导入见[操作说明](../../docs/operations.md)。仍缺完整原版存储双向读写和安全模式自动进出。
