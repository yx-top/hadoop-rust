# 原生 HDFS 安全配置与恢复演练

本手册适用于独立的 Rust 存储目录和隔离测试环境。仅针对 Apache Hadoop 3.5.0 验证列出的接口。数据目录、原生仲裁协议、mTLS 块令牌和调度 API 有独立格式。不要在原版 NameNode、DataNode 或 JournalNode 数据目录上运行本项目。

## 复现实测

从源码编译依赖目标平台 C 工具链和归档工具。以下命令适用于 Linux x86_64，需安装 Rust 1.99、musl-tools、Bash、Python 3、curl、OpenSSL CLI 与 coreutils。已有静态包解包后可跳过编译，将 DIR 指向包内 bin。

```bash
rustup target add x86_64-unknown-linux-musl
cargo build --locked --release --workspace --bins --target x86_64-unknown-linux-musl
export DIR="$PWD/target/x86_64-unknown-linux-musl/release"
bash tools/dn-crash-e2e.sh
bash tools/tls-e2e.sh
bash tools/quorum-e2e.sh
bash crates/jobs/tests/remote-regression.sh
sh crates/jobs/tests/hdfs-regression.sh "$DIR"
```

这些测试使用临时目录和回环监听。每个脚本单独运行，退出时关闭自己启动的进程。三副本单主机测试不包含主机掉电、跨机架和网络分区长稳测试。五容器并发测试见 [Docker 验证](docker.md)。

## 身份、密钥和暴露面

- NameNode 与 DataNode 非回环监听要求原生双向 TLS。显式的 `--allow-insecure-simple` 仅供独立测试网络使用。SIMPLE 允许客户端自行声明 hdfs 或 root。严禁将其接入多租户网络。
- 每个服务和用户持有独立证书目录，包含 `ca.pem`、`cert.pem`、`key.pem`。服务端另读 `principals`，每行由客户端叶证书 DER 的 SHA-256 十六进制指纹、一个空格和主体名组成。证书 SAN 必须覆盖指定名称。私钥仅授权对应服务账号读取。测试脚本会生成临时 CA，不得在业务环境沿用测试私钥。
- NameNode 用 `--tls-dir` 启用 RPC，`--transfer-tls-dir` 和 `--transfer-tls-name` 用于向 DataNode 核实块。DataNode 同时配 `--namenode-tls-dir`、`--namenode-tls-name` 和两项 transfer 参数。每个 DataNode 显式列出允许复制的其他节点地址，每个地址对应一次 `--peer`。客户端用 `--tls-dir`、`--tls-name`，块服务名称不同时另加 `--transfer-tls-name`。
- NN 和 DN 共享 `--block-token-key-file` 指向的 32 至 4096 字节原始随机密钥。客户端无需该文件。用户凭证与授权主体、块池、块号、代数、读写操作绑定。当前 NN 签发有效期 300 秒，支持下述密钥文件在线轮换，长读不自动续签。权限变化后已签发的令牌可能持续有效到过期。仅将内部服务证书映射为 namenode 或 datanode，这两个主体可访问存储块。
- JournalNode 另用 `--native-key-file`，NN 读 `--journal-key-file`。两者指向同一随机文本密钥，去除结尾换行后为 32 至 4096 字节。严禁与块密钥共用。HMAC 提供完整性和身份验证，原生日志内容未加密。限制日志网络、校准时钟，隔离服务账户和存储。调度器的远程令牌也要求可信网络及可信共享目录。
- NameNode 可用 `--tls-reload-marker FILE` 触发 RPC 证书重载，WebHDFS 用 `--tls-reload-seconds N`。其他无重载支持的链路需要有序重启。保持独立的离线密钥备份。凭证泄露时隔离入口，替换密钥及指纹，验证旧身份拒绝后再恢复。上述机制未覆盖原版 Kerberos、SASL、委托令牌与透明加密。
- `--groups-file FILE` 每行填写一个用户和空格分隔的组。文件使用 UTF-8，允许空行和整行 # 注释。未知用户没有组成员资格。管理员固定为 root 和 hdfs。分发相同配置到所有 NN，变更后重启。单机 mTLS NN 可用 `--delegation-journal FILE` 记录原生令牌签发、续期和撤销。该日志不随仲裁复制，禁止用于主备模式。

### 块授权密钥轮换

使用 `--block-token-keyring FILE` 替代单个原始密钥文件。以下为格式示意，尖括号内容必须换成独立的随机密钥和 Unix 秒。

```text
native-block-keyring-v1
revision 2
current 1
key 1 <旧密钥十六进制> <接受截止时间>
key 2 <新密钥十六进制> <接受截止时间>
```

每次发布递增 revision 并原子替换仅服务账户可读的文件。先让所有 DN 预载新验证钥，保持 current 不变。然后改 NN 的 current 签发新令牌，检查所有 DN 都能读写。旧钥至少保留最后一次签发后最大有效期 900 秒及钟差裕量，之后逐台切换 current 并移除旧钥。文件丢失、解析失败、进程内版本回退会拒绝操作。重启后以磁盘文件为准，须防止旧备份覆盖当前密钥。演练见 [热轮换脚本](../tools/block-rotation-e2e.sh)。

## 租约自动切主

在隔离环境先运行 `bash tools/auto-ha-e2e.sh`。按下节定义的 journal_args 启动三个独立日志成员后，在不同终端执行下列两个命令。每个 NN 拥有独立缓存，日志配置和 DN 列表完全相同。先启动 A 并确认初始化完成，B 只在取得多数租约且完成回放后绑定端口。

```bash
common=(--promote --auto-ha --lease-ms 10000 --checkpoint-every 1024 --datanode 127.0.0.1:9866)
namenode "${common[@]}" "${journal_args[@]}" --bind 127.0.0.1:9000 --data-dir /private/a --initialize-journal
namenode "${common[@]}" "${journal_args[@]}" --bind 127.0.0.1:9001 --data-dir /private/b
hdfs -fs hdfs://127.0.0.1:9000 --namenode-peer 127.0.0.1:9001 -replication 1 fs -ls /
```

仅首次全新部署 A 使用初始化参数。租期允许 3000 至 30000 毫秒。旧主失去授权时拒绝请求，维护线程发现失效会以 75 退出。服务管理器应去掉初始化参数后再启动。DN 与客户端配置备用地址，按 [自动切主演练](../tools/auto-ha-e2e.sh) 检查 epoch 单调和旧主拒绝。日志成员重启后有 30 秒隔离期。已使用租约的原生 v2 集群拒绝无租约降级。该模式依赖时钟和节点隔离假设，未验证任意网络分区与跨机房时钟故障。

## 离线导入原版镜像和块

固定停写边界，保存完整离线副本。仅从只读副本导入。镜像旁必须有对应的 .md5。按 txid 顺序重复传入已封口的 `--edits FILE`，目标与镜像相同时省略。对每个原版块池的 finalized 根目录重复 `--finalized DIR`。输出目录不得已存在，父目录需存在并有足够空间。

```bash
namenode --import-fsimage "$IMAGE" --version-file "$VERSION" --finalized "$FINALIZED" \
  --data-dir /private/imported --datanode 127.0.0.1:9866 \
  --datanode 127.0.0.1:9867 --datanode 127.0.0.1:9868
hdfs-migrate --verify /private/imported/current/migration.bin
```

校验块代数、长度、CRC 和候选副本一致性，按目标副本数写入并回读，重新打开新 NN 后发布 current。启动时 NN 目录用 current/nn，DN 端口按上例顺序对应 current/dn-0 到 current/dn-2，不能打乱。迁移前后分别核对 inode、数据摘要、所有者、ACL 掩码、默认 ACL、用户组和二进制扩展属性。保留原版离线备份供回退，禁止两边同时写入。不能导入的特性和资源上限见 [迁移边界](../crates/migration/README.md)。

## 手动切主

参见 [JournalNode 命令](../crates/journal/README.md) 和 [可执行切主演练](../tools/quorum-e2e.sh)。下面是仅用于本机回环验证的参数模式。实际演练会先启动三个 JournalNode 与一个 DataNode。配置中使用示意性的目录和端口。

```bash
journal_args=(--journal 127.0.0.1:8485 --journal 127.0.0.1:8486 --journal 127.0.0.1:8487
  --cluster-id lab --journal-id edits --journal-key-file /private/journal.key)
nn_args=(--bind 127.0.0.1:9000 --datanode 127.0.0.1:9866 --promote)
# 仅首次初始化使用
namenode "${nn_args[@]}" "${journal_args[@]}" --data-dir /private/a --initialize-journal
# 旧主断开且完成外部隔离后，在接替节点执行
namenode "${nn_args[@]}" "${journal_args[@]}" --data-dir /private/b
```

1. 固定 3 至 9 个不同的日志地址。仅在确认全新、无历史数据时初始化。首次创建写入根目录和块池。常规切主命令不得带初始化选项。先确认新的和原有的服务身份、日志地址、集群标识、日志标识和块节点清单相符。
2. 停写并隔离旧主，撤掉服务入口，阻断它到 DataNode 的网络连接，停止旧进程和可能自动重启它的服务管理器。无法证明旧主已隔离时，保持停服。多数派请求检查无法撤销已经发出的 DataNode 操作。禁止两个自动重启实例相互抢占。
3. 用接替节点的空目录或该集群原缓存目录启动。程序获取新 epoch，分页恢复日志，校验前序摘要、池标识、交易号和 inode 数。单机数据库不得直接加入仲裁，已绑定仲裁的缓存不得单机打开。若缓存损坏，保留原件并从完整多数派恢复到新空目录。切勿用初始化标记绕开错误。
4. 检查 `hdfs dfsadmin -report`、预存文件校验和、快照、权限与受控测试写读，再切换客户端和 DN 的服务入口。地址不稳定时需重新配置。恢复节点每 30 秒尝试追赶可达日志副本，成功仅表示多数派进展。需单独确认离线节点重新加入。
5. 失去多数派或出现不确定提交时，当前进程停止服务，恢复多数后按上述流程重新启动。错误响应可能对应已经被多数接受的写入，先核对结果再决定重试。带非负 retry count 的写操作保留最近 512 个应答。重试必须使用相同的调用标识、主体和请求内容。

## 容量与恢复边界

日志编辑和检查点的单个序列化对象上限为 128 MiB。达到 64 KiB 后尝试 zlib 压缩，发送至仲裁的记录仍须不超过 8 MiB。大目录重命名、大快照、超多块文件或积累大量离线退役记录可能超限，超限操作拒绝提交。检查点获得多数确认后回收前缀，redb 文件不保证物理缩小。检查点超限时保留日志并报错，需要监控磁盘余量。写操作串行，某些配额与副本引用检查仍需扫描。事务先向多数派写入，再提交本地 redb。单机库不能在线转为仲裁模式。原版离线迁移见下文。

在停止写入并完全停机后备份完整的数据目录集合、日志成员配置和可恢复的独立密钥。不要复制运行中的单个 redb 文件充当一致性备份。升级 HRNS0001 前保留原件，首次打开后自动迁移为 HRNS0002。升级后旧程序无法读取新格式。恢复演练要从备份副本启动隔离集群，对照路径、内容、权限、快照与作业输出。该版本没有完成统一备份和跨地域恢复认证。
