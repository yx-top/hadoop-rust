# Hadoop 3.5.0 RPC 静态审计

此文件由 `python tools/rpc-coverage.py --format markdown --output docs/rpc-coverage.md` 生成。
复核命令：`python tools/rpc-coverage.py --check-doc docs/rpc-coverage.md`；完整逐方法证据：`python tools/rpc-coverage.py`。

来源固定为 `rel/release-3.5.0`，commit `dbcc7cd797100e6b32cd84f85b53a5193a5f9af0`。仅审计原始 rpc.jsonl 的声明；不修改 compat 原始清单。

**方法名命中不等于实现完成或兼容性通过。** source_candidate 是已人工限定服务端协议范围内的静态分支/守卫名称检出下界，
不是功能覆盖率下界；可能含部分实现、拒绝分支、条件编译不可达代码、空操作或语义差异。verified 固定为 0，表示本工具不执行或认定兼容性验收，不能据此推断项目测试失败。

扫描范围为工具 SCOPES 中的六个原版协议及服务端文件。审计会忽略注释和 raw/byte 字符串，遇到首个 cfg(test) 项即保守截断。
只检出直接 match 方法的字符串分支、r.method 等值守卫及直接 matches! 字面量集合；不展开其他宏、不追踪间接调用或动态分发，未匹配也不能直接断言未实现。
协议名/方法名必须同时匹配；例如 QJournal heartbeat 不会算成其他服务的 heartbeat。客户端调用、REST、CLI、数据传输包、磁盘格式及配置不纳入这个分母。

## 按上游路径分组

| 分组 | 声明数 | 源码候选 | 未匹配 | 本工具认定通过 |
|---|---:|---:|---:|---:|
| Common | 18 | 0 | 18 | 0 |
| HDFS | 201 | 70 | 131 | 0 |
| YARN | 129 | 13 | 116 | 0 |
| MapReduce | 18 | 0 | 18 | 0 |
| 合计 | 366 | 83 | 283 | 0 |

## 按具体原版协议服务

| 原版文件 / service | 声明 | 候选 | 未匹配 | 本地 wire protocol（人工范围映射） |
|---|---:|---:|---:|---|
| AliasMapProtocol.proto / AliasMapProtocolService | 4 | 0 | 4 | 未映射 |
| ClientAMProtocol.proto / ClientAMProtocolService | 9 | 0 | 9 | 未映射 |
| ClientDatanodeProtocol.proto / ClientDatanodeProtocolService | 17 | 0 | 17 | 未映射 |
| ClientNamenodeProtocol.proto / ClientNamenodeProtocol | 111 | 56 | 55 | org.apache.hadoop.hdfs.protocol.ClientProtocol |
| DatanodeLifelineProtocol.proto / DatanodeLifelineProtocolService | 1 | 0 | 1 | 未映射 |
| DatanodeProtocol.proto / DatanodeProtocolService | 9 | 5 | 4 | org.apache.hadoop.hdfs.server.protocol.DatanodeProtocol |
| GenericRefreshProtocol.proto / GenericRefreshProtocolService | 1 | 0 | 1 | 未映射 |
| GetUserMappingsProtocol.proto / GetUserMappingsProtocolService | 1 | 0 | 1 | 未映射 |
| HAServiceProtocol.proto / HAServiceProtocolService | 5 | 0 | 5 | 未映射 |
| HSAdminRefreshProtocol.proto / HSAdminRefreshProtocolService | 4 | 0 | 4 | 未映射 |
| InterDatanodeProtocol.proto / InterDatanodeProtocolService | 2 | 0 | 2 | 未映射 |
| InterQJournalProtocol.proto / InterQJournalProtocolService | 2 | 0 | 2 | 未映射 |
| JournalProtocol.proto / JournalProtocolService | 3 | 0 | 3 | 未映射 |
| LocalizationProtocol.proto / LocalizationProtocolService | 1 | 0 | 1 | 未映射 |
| MRClientProtocol.proto / MRClientProtocolService | 14 | 0 | 14 | 未映射 |
| NamenodeProtocol.proto / NamenodeProtocolService | 15 | 0 | 15 | 未映射 |
| ProtocolInfo.proto / ProtocolInfoService | 2 | 0 | 2 | 未映射 |
| QJournalProtocol.proto / QJournalProtocolService | 20 | 9 | 11 | org.apache.hadoop.hdfs.qjournal.protocol.QJournalProtocol |
| ReconfigurationProtocol.proto / ReconfigurationProtocolService | 3 | 0 | 3 | 未映射 |
| RefreshAuthorizationPolicyProtocol.proto / RefreshAuthorizationPolicyProtocolService | 1 | 0 | 1 | 未映射 |
| RefreshCallQueueProtocol.proto / RefreshCallQueueProtocolService | 1 | 0 | 1 | 未映射 |
| RefreshUserMappingsProtocol.proto / RefreshUserMappingsProtocolService | 2 | 0 | 2 | 未映射 |
| ResourceTracker.proto / ResourceTrackerService | 3 | 0 | 3 | 未映射 |
| RouterProtocol.proto / RouterAdminProtocolService | 14 | 0 | 14 | 未映射 |
| SCMUploader.proto / SCMUploaderProtocolService | 2 | 0 | 2 | 未映射 |
| SCM_Admin_protocol.proto / SCMAdminProtocolService | 1 | 0 | 1 | 未映射 |
| TraceAdmin.proto / TraceAdminService | 3 | 0 | 3 | 未映射 |
| YarnCsiAdaptor.proto / CsiAdaptorProtocolService | 4 | 0 | 4 | 未映射 |
| ZKFCProtocol.proto / ZKFCProtocolService | 2 | 0 | 2 | 未映射 |
| application_history_client.proto / ApplicationHistoryProtocolService | 9 | 0 | 9 | 未映射 |
| applicationclient_protocol.proto / ApplicationClientProtocolService | 35 | 7 | 28 | org.apache.hadoop.yarn.api.ApplicationClientProtocolPB |
| applicationmaster_protocol.proto / ApplicationMasterProtocolService | 3 | 3 | 0 | org.apache.hadoop.yarn.api.ApplicationMasterProtocolPB |
| client_SCM_protocol.proto / ClientSCMProtocolService | 2 | 0 | 2 | 未映射 |
| collectornodemanager_protocol.proto / CollectorNodemanagerProtocolService | 2 | 0 | 2 | 未映射 |
| containermanagement_protocol.proto / ContainerManagementProtocolService | 12 | 3 | 9 | org.apache.hadoop.yarn.api.ContainerManagementProtocolPB |
| csi.proto / Controller | 11 | 0 | 11 | 未映射 |
| csi.proto / Identity | 3 | 0 | 3 | 未映射 |
| csi.proto / Node | 7 | 0 | 7 | 未映射 |
| distributed_scheduling_am_protocol.proto / DistributedSchedulingAMProtocolService | 3 | 0 | 3 | 未映射 |
| resourcemanager_administration_protocol.proto / ResourceManagerAdministrationProtocolService | 22 | 0 | 22 | 未映射 |

## 候选方法和代码证据

同一方法的多个分支只计一次。此表是检出结果，所有条目兼容性状态仍为 unverified。

- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.getBlockLocations` — [crates/namenode/src/read.rs:96](../crates/namenode/src/read.rs#L96) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.getServerDefaults` — [crates/namenode/src/read.rs:109](../crates/namenode/src/read.rs#L109) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.create` — [crates/namenode/src/mutate.rs:32](../crates/namenode/src/mutate.rs#L32) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.append` — [crates/namenode/src/mutate.rs:75](../crates/namenode/src/mutate.rs#L75) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.setReplication` — [crates/namenode/src/mutate.rs:377](../crates/namenode/src/mutate.rs#L377) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.setPermission` — [crates/namenode/src/mutate.rs:294](../crates/namenode/src/mutate.rs#L294) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.setOwner` — [crates/namenode/src/mutate.rs:302](../crates/namenode/src/mutate.rs#L302) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.abandonBlock` — [crates/namenode/src/mutate.rs:192](../crates/namenode/src/mutate.rs#L192) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.addBlock` — [crates/namenode/src/mutate.rs:132](../crates/namenode/src/mutate.rs#L132) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.getAdditionalDatanode` — [crates/namenode/src/mutate.rs:130](../crates/namenode/src/mutate.rs#L130) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.complete` — [crates/namenode/src/mutate.rs:169](../crates/namenode/src/mutate.rs#L169) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.concat` — [crates/namenode/src/mutate.rs:416](../crates/namenode/src/mutate.rs#L416) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.truncate` — [crates/namenode/src/mutate.rs:462](../crates/namenode/src/mutate.rs#L462) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.rename` — [crates/namenode/src/mutate.rs:276](../crates/namenode/src/mutate.rs#L276) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.rename2` — [crates/namenode/src/mutate.rs:266](../crates/namenode/src/mutate.rs#L266) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.delete` — [crates/namenode/src/mutate.rs:239](../crates/namenode/src/mutate.rs#L239) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.mkdirs` — [crates/namenode/src/mutate.rs:27](../crates/namenode/src/mutate.rs#L27) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.getListing` — [crates/namenode/src/read.rs:68](../crates/namenode/src/read.rs#L68) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.renewLease` — [crates/namenode/src/mutate.rs:13](../crates/namenode/src/mutate.rs#L13) (method_set_guard); [crates/namenode/src/mutate.rs:212](../crates/namenode/src/mutate.rs#L212) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.recoverLease` — [crates/namenode/src/mutate.rs:219](../crates/namenode/src/mutate.rs#L219) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.getFsStats` — [crates/namenode/src/reports.rs:72](../crates/namenode/src/reports.rs#L72) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.getDatanodeReport` — [crates/namenode/src/reports.rs:17](../crates/namenode/src/reports.rs#L17) (dispatch_arm); [crates/namenode/src/reports.rs:60](../crates/namenode/src/reports.rs#L60) (method_guard)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.getDatanodeStorageReport` — [crates/namenode/src/reports.rs:17](../crates/namenode/src/reports.rs#L17) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.getPreferredBlockSize` — [crates/namenode/src/read.rs:131](../crates/namenode/src/read.rs#L131) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.setSafeMode` — [crates/namenode/src/mutate.rs:13](../crates/namenode/src/mutate.rs#L13) (method_set_guard); [crates/namenode/src/mutate.rs:491](../crates/namenode/src/mutate.rs#L491) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.getFileInfo` — [crates/namenode/src/read.rs:47](../crates/namenode/src/read.rs#L47) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.getLocatedFileInfo` — [crates/namenode/src/read.rs:54](../crates/namenode/src/read.rs#L54) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.getFileLinkInfo` — [crates/namenode/src/read.rs:47](../crates/namenode/src/read.rs#L47) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.getContentSummary` — [crates/namenode/src/read.rs:144](../crates/namenode/src/read.rs#L144) (dispatch_arm); [crates/namenode/src/read.rs:152](../crates/namenode/src/read.rs#L152) (method_guard)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.setQuota` — [crates/namenode/src/mutate.rs:362](../crates/namenode/src/mutate.rs#L362) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.fsync` — [crates/namenode/src/mutate.rs:100](../crates/namenode/src/mutate.rs#L100) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.setTimes` — [crates/namenode/src/mutate.rs:348](../crates/namenode/src/mutate.rs#L348) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.updatePipeline` — [crates/namenode/src/mutate.rs:131](../crates/namenode/src/mutate.rs#L131) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.getDelegationToken` — [crates/ipc/src/delegation.rs:103](../crates/ipc/src/delegation.rs#L103) (method_set_guard); [crates/ipc/src/delegation.rs:121](../crates/ipc/src/delegation.rs#L121) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.renewDelegationToken` — [crates/ipc/src/delegation.rs:103](../crates/ipc/src/delegation.rs#L103) (method_set_guard); [crates/ipc/src/delegation.rs:132](../crates/ipc/src/delegation.rs#L132) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.cancelDelegationToken` — [crates/ipc/src/delegation.rs:103](../crates/ipc/src/delegation.rs#L103) (method_set_guard); [crates/ipc/src/delegation.rs:140](../crates/ipc/src/delegation.rs#L140) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.createSnapshot` — [crates/namenode/src/snapshot.rs:127](../crates/namenode/src/snapshot.rs#L127) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.renameSnapshot` — [crates/namenode/src/snapshot.rs:173](../crates/namenode/src/snapshot.rs#L173) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.allowSnapshot` — [crates/namenode/src/snapshot.rs:93](../crates/namenode/src/snapshot.rs#L93) (dispatch_arm); [crates/namenode/src/snapshot.rs:98](../crates/namenode/src/snapshot.rs#L98) (method_guard)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.disallowSnapshot` — [crates/namenode/src/snapshot.rs:93](../crates/namenode/src/snapshot.rs#L93) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.getSnapshottableDirListing` — [crates/namenode/src/snapshot.rs:35](../crates/namenode/src/snapshot.rs#L35) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.getSnapshotListing` — [crates/namenode/src/snapshot.rs:57](../crates/namenode/src/snapshot.rs#L57) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.deleteSnapshot` — [crates/namenode/src/snapshot.rs:197](../crates/namenode/src/snapshot.rs#L197) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.isFileClosed` — [crates/namenode/src/read.rs:124](../crates/namenode/src/read.rs#L124) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.modifyAclEntries` — [crates/namenode/src/acl.rs:320](../crates/namenode/src/acl.rs#L320) (dispatch_arm); [crates/namenode/src/acl.rs:363](../crates/namenode/src/acl.rs#L363) (dispatch_arm); [crates/namenode/src/acl.rs:409](../crates/namenode/src/acl.rs#L409) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.removeAclEntries` — [crates/namenode/src/acl.rs:324](../crates/namenode/src/acl.rs#L324) (dispatch_arm); [crates/namenode/src/acl.rs:376](../crates/namenode/src/acl.rs#L376) (dispatch_arm); [crates/namenode/src/acl.rs:410](../crates/namenode/src/acl.rs#L410) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.removeDefaultAcl` — [crates/namenode/src/acl.rs:329](../crates/namenode/src/acl.rs#L329) (dispatch_arm); [crates/namenode/src/acl.rs:397](../crates/namenode/src/acl.rs#L397) (dispatch_arm); [crates/namenode/src/acl.rs:411](../crates/namenode/src/acl.rs#L411) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.removeAcl` — [crates/namenode/src/acl.rs:328](../crates/namenode/src/acl.rs#L328) (dispatch_arm); [crates/namenode/src/acl.rs:398](../crates/namenode/src/acl.rs#L398) (dispatch_arm); [crates/namenode/src/acl.rs:412](../crates/namenode/src/acl.rs#L412) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.setAcl` — [crates/namenode/src/acl.rs:316](../crates/namenode/src/acl.rs#L316) (dispatch_arm); [crates/namenode/src/acl.rs:349](../crates/namenode/src/acl.rs#L349) (dispatch_arm); [crates/namenode/src/acl.rs:408](../crates/namenode/src/acl.rs#L408) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.getAclStatus` — [crates/namenode/src/acl.rs:282](../crates/namenode/src/acl.rs#L282) (method_guard)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.setXAttr` — [crates/namenode/src/xattr.rs:107](../crates/namenode/src/xattr.rs#L107) (method_set_guard); [crates/namenode/src/xattr.rs:115](../crates/namenode/src/xattr.rs#L115) (method_guard)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.getXAttrs` — [crates/namenode/src/xattr.rs:51](../crates/namenode/src/xattr.rs#L51) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.listXAttrs` — [crates/namenode/src/xattr.rs:86](../crates/namenode/src/xattr.rs#L86) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.removeXAttr` — [crates/namenode/src/xattr.rs:107](../crates/namenode/src/xattr.rs#L107) (method_set_guard)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.checkAccess` — [crates/namenode/src/read.rs:138](../crates/namenode/src/read.rs#L138) (dispatch_arm)
- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol.getQuotaUsage` — [crates/namenode/src/read.rs:144](../crates/namenode/src/read.rs#L144) (dispatch_arm)
- `DatanodeProtocol.proto:DatanodeProtocolService.registerDatanode` — [crates/datanode/src/report.rs:248](../crates/datanode/src/report.rs#L248) (dispatch_arm)
- `DatanodeProtocol.proto:DatanodeProtocolService.sendHeartbeat` — [crates/datanode/src/report.rs:274](../crates/datanode/src/report.rs#L274) (dispatch_arm)
- `DatanodeProtocol.proto:DatanodeProtocolService.blockReport` — [crates/datanode/src/report.rs:292](../crates/datanode/src/report.rs#L292) (dispatch_arm)
- `DatanodeProtocol.proto:DatanodeProtocolService.versionRequest` — [crates/datanode/src/report.rs:240](../crates/datanode/src/report.rs#L240) (dispatch_arm)
- `DatanodeProtocol.proto:DatanodeProtocolService.reportBadBlocks` — [crates/datanode/src/report.rs:319](../crates/datanode/src/report.rs#L319) (dispatch_arm)
- `QJournalProtocol.proto:QJournalProtocolService.isFormatted` — [crates/journal/src/store.rs:323](../crates/journal/src/store.rs#L323) (dispatch_arm)
- `QJournalProtocol.proto:QJournalProtocolService.getJournalState` — [crates/journal/src/store.rs:337](../crates/journal/src/store.rs#L337) (dispatch_arm)
- `QJournalProtocol.proto:QJournalProtocolService.newEpoch` — [crates/journal/src/store.rs:347](../crates/journal/src/store.rs#L347) (dispatch_arm)
- `QJournalProtocol.proto:QJournalProtocolService.format` — [crates/journal/src/store.rs:332](../crates/journal/src/store.rs#L332) (dispatch_arm)
- `QJournalProtocol.proto:QJournalProtocolService.journal` — [crates/journal/src/store.rs:360](../crates/journal/src/store.rs#L360) (dispatch_arm)
- `QJournalProtocol.proto:QJournalProtocolService.heartbeat` — [crates/journal/src/store.rs:370](../crates/journal/src/store.rs#L370) (dispatch_arm)
- `QJournalProtocol.proto:QJournalProtocolService.startLogSegment` — [crates/journal/src/store.rs:355](../crates/journal/src/store.rs#L355) (dispatch_arm)
- `QJournalProtocol.proto:QJournalProtocolService.finalizeLogSegment` — [crates/journal/src/store.rs:365](../crates/journal/src/store.rs#L365) (dispatch_arm)
- `QJournalProtocol.proto:QJournalProtocolService.getEditLogManifest` — [crates/journal/src/store.rs:376](../crates/journal/src/store.rs#L376) (dispatch_arm)
- `applicationclient_protocol.proto:ApplicationClientProtocolService.getNewApplication` — [crates/jobs/src/yarn_protocol/service.rs:504](../crates/jobs/src/yarn_protocol/service.rs#L504) (protocol_dispatch_arm)
- `applicationclient_protocol.proto:ApplicationClientProtocolService.getApplicationReport` — [crates/jobs/src/yarn_protocol/service.rs:579](../crates/jobs/src/yarn_protocol/service.rs#L579) (protocol_dispatch_arm)
- `applicationclient_protocol.proto:ApplicationClientProtocolService.submitApplication` — [crates/jobs/src/yarn_protocol/service.rs:549](../crates/jobs/src/yarn_protocol/service.rs#L549) (protocol_dispatch_arm)
- `applicationclient_protocol.proto:ApplicationClientProtocolService.forceKillApplication` — [crates/jobs/src/yarn_protocol/service.rs:604](../crates/jobs/src/yarn_protocol/service.rs#L604) (protocol_dispatch_arm)
- `applicationclient_protocol.proto:ApplicationClientProtocolService.getApplicationAttemptReport` — [crates/jobs/src/yarn_protocol/service.rs:618](../crates/jobs/src/yarn_protocol/service.rs#L618) (protocol_dispatch_arm)
- `applicationclient_protocol.proto:ApplicationClientProtocolService.getContainerReport` — [crates/jobs/src/yarn_protocol/service.rs:640](../crates/jobs/src/yarn_protocol/service.rs#L640) (protocol_dispatch_arm)
- `applicationclient_protocol.proto:ApplicationClientProtocolService.getContainers` — [crates/jobs/src/yarn_protocol/service.rs:653](../crates/jobs/src/yarn_protocol/service.rs#L653) (protocol_dispatch_arm)
- `applicationmaster_protocol.proto:ApplicationMasterProtocolService.registerApplicationMaster` — [crates/jobs/src/yarn_protocol/service.rs:664](../crates/jobs/src/yarn_protocol/service.rs#L664) (protocol_dispatch_arm)
- `applicationmaster_protocol.proto:ApplicationMasterProtocolService.finishApplicationMaster` — [crates/jobs/src/yarn_protocol/service.rs:717](../crates/jobs/src/yarn_protocol/service.rs#L717) (protocol_dispatch_arm)
- `applicationmaster_protocol.proto:ApplicationMasterProtocolService.allocate` — [crates/jobs/src/yarn_protocol/service.rs:714](../crates/jobs/src/yarn_protocol/service.rs#L714) (protocol_dispatch_arm)
- `containermanagement_protocol.proto:ContainerManagementProtocolService.startContainers` — [crates/jobs/src/yarn_protocol/service.rs:744](../crates/jobs/src/yarn_protocol/service.rs#L744) (protocol_dispatch_arm)
- `containermanagement_protocol.proto:ContainerManagementProtocolService.stopContainers` — [crates/jobs/src/yarn_protocol/service.rs:747](../crates/jobs/src/yarn_protocol/service.rs#L747) (protocol_dispatch_arm)
- `containermanagement_protocol.proto:ContainerManagementProtocolService.getContainerStatuses` — [crates/jobs/src/yarn_protocol/service.rs:779](../crates/jobs/src/yarn_protocol/service.rs#L779) (protocol_dispatch_arm)

## 未匹配与审计边界

完整 JSON 按原始 ID 保留 request、response、upstream_path、upstream_blob、具体 service、逐行证据及未匹配原因。
`protocol_not_mapped` 表示没有人工协议范围映射；`no_candidate_in_reviewed_server_scope` 表示已映射协议中未检出。二者均不等于兼容性判失败。
局部 Rust proto 与原版 request/response 类型、字段号、默认值、异常、状态机、安全、HA 和故障恢复语义必须另行验证；名称对应不能证明这些内容。
本工具不会登记 compat/scenarios.jsonl 通过，也不证明整个 Hadoop、HDFS、YARN、MapReduce 完整；其他原版版本不在结论范围内。

上游来源标识来自仓库现有 manifest；本工具不联网下载或独立复核上游 Git blob。SCOPES 是人工审查的路由边界，不是 Rust 编译器可达性证明。

已映射协议中的未匹配方法：

- `ClientNamenodeProtocol.proto:ClientNamenodeProtocol`：`setStoragePolicy`、`unsetStoragePolicy`、`getStoragePolicy`、`getStoragePolicies`、`reportBadBlocks`、`getBatchedListing`、`getFsReplicatedBlockStats`、`getFsECBlockGroupStats`、`saveNamespace`、`rollEdits`、`restoreFailedStorage`、`refreshNodes`、`finalizeUpgrade`、`upgradeStatus`、`rollingUpgrade`、`listCorruptFileBlocks`、`metaSave`、`addCacheDirective`、`modifyCacheDirective`、`removeCacheDirective`、`listCacheDirectives`、`addCachePool`、`modifyCachePool`、`removeCachePool`、`listCachePools`、`createSymlink`、`getLinkTarget`、`updateBlockForPipeline`、`setBalancerBandwidth`、`getDataEncryptionKey`、`getSnapshotDiffReport`、`getSnapshotDiffReportListing`、`createEncryptionZone`、`listEncryptionZones`、`reencryptEncryptionZone`、`listReencryptionStatus`、`getEZForPath`、`setErasureCodingPolicy`、`unsetErasureCodingPolicy`、`getECTopologyResultForPolicies`、`getCurrentEditLogTxid`、`getEditsFromTxid`、`getErasureCodingPolicies`、`addErasureCodingPolicies`、`removeErasureCodingPolicy`、`enableErasureCodingPolicy`、`disableErasureCodingPolicy`、`getErasureCodingPolicy`、`getErasureCodingCodecs`、`listOpenFiles`、`msync`、`satisfyStoragePolicy`、`getHAServiceState`、`getSlowDatanodeReport`、`getEnclosingRoot`
- `DatanodeProtocol.proto:DatanodeProtocolService`：`cacheReport`、`blockReceivedAndDeleted`、`errorReport`、`commitBlockSynchronization`
- `QJournalProtocol.proto:QJournalProtocolService`：`getJournalCTime`、`doPreUpgrade`、`doUpgrade`、`doFinalize`、`canRollBack`、`doRollback`、`discardSegments`、`purgeLogs`、`getJournaledEdits`、`prepareRecovery`、`acceptRecovery`
- `applicationclient_protocol.proto:ApplicationClientProtocolService`：`failApplicationAttempt`、`getClusterMetrics`、`getApplications`、`getClusterNodes`、`getQueueInfo`、`getQueueUserAcls`、`getDelegationToken`、`renewDelegationToken`、`cancelDelegationToken`、`moveApplicationAcrossQueues`、`getApplicationAttempts`、`getNewReservation`、`submitReservation`、`updateReservation`、`deleteReservation`、`listReservations`、`getNodeToLabels`、`getLabelsToNodes`、`getClusterNodeLabels`、`updateApplicationPriority`、`signalToContainer`、`updateApplicationTimeouts`、`getResourceProfiles`、`getResourceProfile`、`getResourceTypeInfo`、`getClusterNodeAttributes`、`getAttributesToNodes`、`getNodesToAttributes`
- `containermanagement_protocol.proto:ContainerManagementProtocolService`：`increaseContainersResource`、`updateContainer`、`signalToContainer`、`localize`、`reInitializeContainer`、`restartContainer`、`rollbackLastReInitialization`、`commitLastReInitialization`、`getLocalizationStatuses`

以下为已扫描但没有对应上游清单项的名称，单列且不计候选：

- 无。

## 可复现输入

输入清单及扫描文件的 SHA-256（不含时间戳）：

```json
{
  "compat/3.5.0/manifest.json": "7938d26d1551ccac40582db6ec1514ba5e3a3aa9907a175a42b2a785f2b0c32d",
  "compat/3.5.0/rpc.jsonl": "3bb59bdd1da9d9095232ffdd81e87a5158707c96666bd5d3ac1be96aedc497ec",
  "crates/datanode/src/report.rs": "34728e1240c18246a57d571be08d4271e46d6a0892ab08dc264037ec0f95a3bc",
  "crates/ipc/src/delegation.rs": "1ee523d6c65c0b086733a87c0bc6d3a9025e45de1324d311aadc87681dda03d2",
  "crates/jobs/src/yarn_protocol/service.rs": "1039fdc01411ecfdce9e103c1f187356e8d33db76a3c2c7151b8e82e741789a2",
  "crates/journal/src/store.rs": "145b4ceaab5a695194d7af58ca07784c0fe6b6dfc714a4bc365dc8095e59f918",
  "crates/namenode/src/acl.rs": "33cdfedb36d2d31ee20d2064c4bf8d558e4433105024f367f228ae3f57acb22e",
  "crates/namenode/src/mutate.rs": "e2e8239c085cc8b0742d35b0619739589e73d6bc811591a069ba87321068cfca",
  "crates/namenode/src/read.rs": "5c3c0b3ec752ad8c69d123e0c981bf932b3f9d8e1cc954f2e2c0650cebf3268f",
  "crates/namenode/src/reports.rs": "b3feff74c7e6216472f036853b728597e338287a193ac77110780e4ed793de6e",
  "crates/namenode/src/snapshot.rs": "bd2b4f3ddebf3310fedc25adefd297b87b9c70b49e6c4b964dec0ca9f0cb4593",
  "crates/namenode/src/xattr.rs": "4f32895b885fa893a71d3aa41b45c65db6a069e8df3037eeae46cd0f54d1172a"
}
```
