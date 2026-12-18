# 兼容性来源清单

[Apache Hadoop 3.5.0 源码](https://github.com/apache/hadoop/tree/dbcc7cd797100e6b32cd84f85b53a5193a5f9af0)　·　[官方兼容性政策](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-common/Compatibility.html)

| 文件 | 内容 | 本次统计口径 |
|---|---|---|
| [manifest.json](3.5.0/manifest.json) | tag、commit、路径、Git blob、初始状态 | 119 个 pom.xml 路径供模块评审，另列 72 文件的 Protobuf 来源与 4 份 XML。POM 中含构建和聚合工程 |
| [rpc.jsonl](3.5.0/rpc.jsonl) | 方法、服务、请求和响应类型 | 38 个文件有 40 个 service，共 366 个声明。按路径分为 Common 18、HDFS 201、YARN 129、MapReduce 18，含 CSI |
| [config.jsonl](3.5.0/config.jsonl) | 名称、默认值文本、final、源文件内序号及同名次序 | core 487、hdfs 651、yarn 654、mapred 223，共 2,015 个节点，按名称去重 2,007 个 |
| [scenarios.jsonl](3.5.0/scenarios.jsonl) | 计划验收的行为、反例、上游测试相对路径、blob 和方法行号 | 26 个场景引用 21 份源码中的 59 个方法。详见[验收流程](../docs/verification.md)，这些场景尚未执行 |

全部 2,381 条声明均待评估。清单由上游源文件公开的名称、类型、配置事实与 Git 标识整理，未复制完整源码或测试数据。分发源码、生成物和测试样本前需完成 Apache License 2.0、NOTICE 及第三方许可审查。

## 更新与验收

1. 仅选择官方最新稳定版本并固定提交。读取未截断的 Git 文件树，枚举所有 pom.xml、路径含 src/main 的 .proto 文件和四个默认 XML，校验每个提取来源的 blob。通过 file 字段在 manifest 中查到原相对路径。
2. 解析 XML 的 property 元素，保留重名、空值和源次序。原始默认值未做变量、单位和环境解析。对 .proto 去除注释，按 service 读取 RPC 方法和类型。后续以编译出的 Protobuf 描述符交叉验证类型、字段号、枚举、可选性与嵌套依赖。
3. 来源 ID 为 hadoop- 加 SHA-256 前 16 个十六进制字符。散列输入为 UTF-8 的 hadoop、类别 rpc 或 config、相对路径、名称、同名次序，依次用竖线拼接。RPC 名称含 service，次序固定 1。改名、移动和重复项次序变化均须复核映射。
4. 为每个模块建立独立行为要求，记录要求 ID、来源 ID 列表、版本、配置、前置状态、动作、预期、风险、负责人、实现位置、正反测试与本次构建证据。初次索引不写人工完成状态，重新扫描时保留验收历史。
5. 补齐此索引未覆盖的 REST、数据包、磁盘格式、专用配置、CLI、工具、监控、安全、插件、云服务、升级及故障语义。审批范围差异需记载依据，未实现或未执行不能登记通过。

首批行为设计见 [HDFS 验收用例](../docs/hdfs-acceptance.md)。一个方法可以对应多个用例，一个用例也可能涉及多种方法和文件格式。切勿用来源数量计算功能完成率。
