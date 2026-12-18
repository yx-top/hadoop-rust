# Docker 验证环境

用独立的测试资源验证构建、网络、持久化和故障。共享服务器不作为生产部署目标，禁止把主机地址、登录凭据、生产数据、集群密钥写入项目文件、镜像层或测试样本。

## 最小环境验证

在有 Docker 权限的 Linux 测试环境中运行 `sh tools/docker-preflight.sh`。默认使用本地 `rust:1.99-bookworm`，可通过 RUST_IMAGE 指定已存在且可信的 Rust 工具链镜像。脚本解析本地镜像 ID，不下载或构建镜像。

- 随机运行标识、标签 `org.hadoop-rust.preflight`，无特权用户、只读根文件系统、禁用外网、无宿主目录映射、无公开端口。限制 1 CPU、512 MiB 内存及 96 个进程。
- 验证 Rust 2024 编译与测试、PATH 无 java 和 javac、临时文件同步调用与重命名、回环 TCP。使用 tmpfs，无法据此断言落盘可靠性。PATH 检查也不能代替正式发行物的依赖审计。
- 容器使用 --rm。退出陷阱只按本次随机标签处理残余容器。异常断连或宿主重启后根据运行记录复核。预存镜像保持原样。

## 五容器集群回归

脚本在独立 internal 网络中显式启用 `--allow-insecure-simple`。其余 TLS、进程故障和仲裁测试见[运行手册](operations.md)。

在已安装 musl 目标、musl-tools 和链接工具的 Linux x86_64 主机上从源码构建。打包会校验 ELF 架构、外部解释器和直接依赖，并核对 20 个上游 schema 的 Git blob。

```sh
CARGO_PROFILE_DEV_DEBUG=0 cargo build --locked --workspace --bins --target x86_64-unknown-linux-musl
python3 tools/package-linux.py target/x86_64-unknown-linux-musl/debug
cp tools/hdfs-compare.py target/x86_64-unknown-linux-musl/debug/
bash tools/docker-e2e.sh "$PWD/target/x86_64-unknown-linux-musl/debug"
```

使用已解压的 Linux 开发包时，在包根目录执行以下命令。临时目录只复制二进制和比较脚本。

```sh
set -eu
sha256sum -c SHA256SUMS
stage=$(mktemp -d)
trap 'rm -rf -- "$stage"' EXIT
chmod 755 "$stage"
cp bin/* tools/hdfs-compare.py "$stage/"
bash tools/docker-e2e.sh "$stage"
```

脚本使用已存在的 rust:1.99-bookworm 镜像、内部 bridge 和只读二进制目录。容器中需要 python3。NameNode 和 DataNode 数据仅存于本次容器的私有可写层，随进程重启保留，随容器销毁清理。脚本会对一份随机测试副本注入字节损坏、重启测试服务并检查最终副本哈希。退出时只清理本次标签的容器和网络。

## 生产前进一步验证

1. 每次测试分配独立 Compose 项目名及不可复用的 run ID。为项目自建的镜像、容器、卷和网络添加运行标签，记录运行前已存在的基础镜像。项目目录或脚本中不写死服务器认证信息。
2. 首期单机开发集群建议从合计 4 CPU、8 GiB 内存、有限测试数据开始。启动前复核宿主负载、磁盘与内存余量，按容器限额拆分，构建与压测错峰。禁止特权网络操作和对宿主做全局故障注入。
3. 开发集群使用隔离网络，客户端也在网络内运行。每个 NameNode、DataNode、JournalNode 使用独立测试卷。先保存运行日志、断言和样本哈希，再在保留本次卷的前提下重建进程验证恢复。故障场景仅操作本次资源。
4. 成功、失败、超时和取消均走同一清理流程。按运行 ID 核对项目归属后，停止该项目、删除临时容器、专用网络和临时卷。只删除本次构建且不再被使用的专有镜像或标签。若测试需额外基础镜像，核对事前记录和其他使用者再清理。禁止全局 prune，禁止清理已有资源、共享缓存与用户卷。
5. 最后按标签列出所有状态的容器、镜像、网络和卷，核对创建记录中没有未清理的资源。遗留项记录具体 ID 与原因。超出单机进程级别的可靠性结论需独立多机验证。
