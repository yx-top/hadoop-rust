//! Synchronous HDFS client using native IPC v9 and DataTransferProtocol v28.
//! Uploads buffer one block at a time; downloads verify checksums and try replicas.
pub mod acl;
pub mod ec;
pub mod encryption;
mod failover;
pub mod management;
#[cfg(test)]
mod recovery_tests;
use hadoop_datanode::{BlockId, transfer};
use hadoop_ipc::{Client, ClientConfig};
use hadoop_protocol::*;
use prost::Message;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, ToSocketAddrs};
use std::time::{Duration, Instant};

pub const CLIENT_PROTOCOL: &str = "org.apache.hadoop.hdfs.protocol.ClientProtocol";
pub const DEFAULT_BLOCK_SIZE: usize = 1024 * 1024;
pub const MAX_BLOCK_SIZE: usize = 128 * 1024 * 1024;
pub const XATTR_CREATE: u32 = 1;
pub const XATTR_REPLACE: u32 = 2;

#[derive(Debug, Clone, Copy)]
pub enum PathTest {
    Exists,
    Directory,
    File,
    NonEmpty,
    ZeroLength,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Ipc(#[from] hadoop_ipc::Error),
    #[error(transparent)]
    DataNode(#[from] hadoop_datanode::DataNodeError),
    #[error(transparent)]
    Decode(#[from] prost::DecodeError),
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error("HDFS: {0}")]
    Invalid(String),
    #[error("file not found: {0}")]
    NotFound(String),
}
pub type Result<T> = std::result::Result<T, Error>;
fn invalid(message: impl Into<String>) -> Error {
    Error::Invalid(message.into())
}

#[derive(Debug, Clone)]
pub struct WriteOptions {
    pub block_size: usize,
    pub replication: u32,
    pub overwrite: bool,
    pub create_parent: bool,
    pub permission: u32,
    pub completion_timeout: Duration,
}
impl Default for WriteOptions {
    fn default() -> Self {
        Self {
            block_size: DEFAULT_BLOCK_SIZE,
            replication: 3,
            overwrite: false,
            create_parent: true,
            permission: 0o644,
            completion_timeout: Duration::from_secs(30),
        }
    }
}

pub struct HdfsClient {
    rpc: Client,
    client_name: String,
    transfer_tls: Option<hadoop_ipc::tls::ClientIdentity>,
    failover: Option<failover::Failover>,
    encryption: Option<std::sync::Arc<encryption::EncryptionKeys>>,
}
impl HdfsClient {
    pub fn connect(addr: impl ToSocketAddrs, user: impl Into<String>) -> Result<Self> {
        Self::connect_with_config(addr, user, ClientConfig::default())
    }
    pub fn connect_with_config(
        addr: impl ToSocketAddrs,
        user: impl Into<String>,
        config: ClientConfig,
    ) -> Result<Self> {
        let rpc = Client::connect(addr, CLIENT_PROTOCOL, user, config)?;
        let hex: String = rpc.client_id().iter().map(|b| format!("{b:02x}")).collect();
        Ok(Self {
            rpc,
            client_name: format!("DFSClient_RUST_{hex}"),
            transfer_tls: None,
            failover: None,
            encryption: None,
        })
    }
    pub fn connect_tls(
        addr: impl ToSocketAddrs,
        user: impl Into<String>,
        identity: &hadoop_ipc::tls::ClientIdentity,
    ) -> Result<Self> {
        let rpc = Client::connect_tls(
            addr,
            CLIENT_PROTOCOL,
            user,
            ClientConfig::default(),
            identity,
        )?;
        let hex: String = rpc.client_id().iter().map(|b| format!("{b:02x}")).collect();
        Ok(Self {
            rpc,
            client_name: format!("DFSClient_RUST_{hex}"),
            transfer_tls: Some(identity.clone()),
            failover: None,
            encryption: None,
        })
    }
    /// Use a separate server name or certificate for DataNode transfer TLS.
    pub fn set_transfer_tls(&mut self, identity: hadoop_ipc::tls::ClientIdentity) {
        self.transfer_tls = Some(identity);
    }
    /// Invoke any ClientNamenodeProtocol method with generated protobuf types.
    pub fn rpc<Q: Message, R: Message + Default>(
        &mut self,
        method: &str,
        request: &Q,
    ) -> Result<R> {
        let response = self.call_failover(method, &request.encode_to_vec())?;
        Ok(R::decode(response.as_slice())?)
    }
    pub fn mkdirs(&mut self, path: &str, create_parent: bool) -> Result<()> {
        self.mkdirs_with_permission(path, create_parent, 0o755)
    }
    pub fn mkdirs_with_permission(
        &mut self,
        path: &str,
        create_parent: bool,
        permission: u32,
    ) -> Result<()> {
        if permission > 0o7777 {
            return Err(invalid("permission exceeds 07777"));
        }
        let response: MkdirsResponseProto = self.rpc(
            "mkdirs",
            &MkdirsRequestProto {
                src: path.into(),
                masked: FsPermissionProto { perm: permission },
                create_parent,
                unmasked: None,
            },
        )?;
        if !response.result {
            return Err(invalid(format!("mkdirs failed: {path}")));
        }
        Ok(())
    }
    pub fn stat(&mut self, path: &str) -> Result<HdfsFileStatusProto> {
        let r: GetFileInfoResponseProto =
            self.rpc("getFileInfo", &GetFileInfoRequestProto { src: path.into() })?;
        r.fs.ok_or_else(|| Error::NotFound(path.into()))
    }
    /// Fetch all listing pages, checking that each continuation advances.
    pub fn list(&mut self, path: &str) -> Result<Vec<HdfsFileStatusProto>> {
        let mut after = Vec::new();
        let mut output = Vec::new();
        loop {
            let r: GetListingResponseProto = self.rpc(
                "getListing",
                &GetListingRequestProto {
                    src: path.into(),
                    start_after: after.clone(),
                    need_location: false,
                },
            )?;
            let page = r.dir_list.ok_or_else(|| Error::NotFound(path.into()))?;
            let last = page.partial_listing.last().map(|entry| entry.path.clone());
            output.extend(page.partial_listing);
            if page.remaining_entries == 0 {
                return Ok(output);
            }
            let last =
                last.ok_or_else(|| invalid("listing has remaining entries but empty page"))?;
            if last <= after {
                return Err(invalid("directory listing continuation did not advance"));
            }
            after = last;
        }
    }
    pub fn rename(&mut self, source: &str, destination: &str, overwrite: bool) -> Result<()> {
        self.require_plain("rename")?;
        let _: Rename2ResponseProto = self.rpc(
            "rename2",
            &Rename2RequestProto {
                src: source.into(),
                dst: destination.into(),
                overwrite_dest: overwrite,
                move_to_trash: None,
            },
        )?;
        Ok(())
    }
    pub fn remove(&mut self, path: &str, recursive: bool) -> Result<bool> {
        let r: DeleteResponseProto = self.rpc(
            "delete",
            &DeleteRequestProto {
                src: path.into(),
                recursive,
            },
        )?;
        Ok(r.result)
    }
    pub fn allow_snapshot(&mut self, path: &str) -> Result<()> {
        let _: AllowSnapshotResponseProto = self.rpc(
            "allowSnapshot",
            &AllowSnapshotRequestProto {
                snapshot_root: path.into(),
            },
        )?;
        Ok(())
    }
    pub fn disallow_snapshot(&mut self, path: &str) -> Result<()> {
        let _: DisallowSnapshotResponseProto = self.rpc(
            "disallowSnapshot",
            &DisallowSnapshotRequestProto {
                snapshot_root: path.into(),
            },
        )?;
        Ok(())
    }
    pub fn create_snapshot(&mut self, path: &str, name: Option<&str>) -> Result<String> {
        let response: CreateSnapshotResponseProto = self.rpc(
            "createSnapshot",
            &CreateSnapshotRequestProto {
                snapshot_root: path.into(),
                snapshot_name: name.map(str::to_string),
            },
        )?;
        Ok(response.snapshot_path)
    }
    pub fn rename_snapshot(&mut self, path: &str, old: &str, new: &str) -> Result<()> {
        let _: RenameSnapshotResponseProto = self.rpc(
            "renameSnapshot",
            &RenameSnapshotRequestProto {
                snapshot_root: path.into(),
                snapshot_old_name: old.into(),
                snapshot_new_name: new.into(),
            },
        )?;
        Ok(())
    }
    pub fn delete_snapshot(&mut self, path: &str, name: &str) -> Result<()> {
        let _: DeleteSnapshotResponseProto = self.rpc(
            "deleteSnapshot",
            &DeleteSnapshotRequestProto {
                snapshot_root: path.into(),
                snapshot_name: name.into(),
            },
        )?;
        Ok(())
    }
    pub fn concat(&mut self, target: &str, sources: &[&str]) -> Result<()> {
        self.require_plain("concat")?;
        if sources.is_empty() {
            return Err(invalid("concat requires at least one source"));
        }
        let _: ConcatResponseProto = self.rpc(
            "concat",
            &ConcatRequestProto {
                trg: target.into(),
                srcs: sources.iter().map(|s| s.to_string()).collect(),
            },
        )?;
        Ok(())
    }
    pub fn truncate(&mut self, path: &str, length: u64) -> Result<bool> {
        self.require_plain("truncate")?;
        if length > i64::MAX as u64 {
            return Err(invalid("length exceeds Hadoop signed long"));
        }
        let response: TruncateResponseProto = self.rpc(
            "truncate",
            &TruncateRequestProto {
                src: path.into(),
                new_length: length,
                client_name: self.client_name.clone(),
            },
        )?;
        Ok(response.result)
    }
    pub fn is_file_closed(&mut self, path: &str) -> Result<bool> {
        let response: IsFileClosedResponseProto = self.rpc(
            "isFileClosed",
            &IsFileClosedRequestProto { src: path.into() },
        )?;
        Ok(response.result)
    }
    /// Set milliseconds since Unix epoch; None preserves that timestamp.
    pub fn set_times(
        &mut self,
        path: &str,
        modified: Option<u64>,
        accessed: Option<u64>,
    ) -> Result<()> {
        if modified == Some(u64::MAX) || accessed == Some(u64::MAX) {
            return Err(invalid("timestamp collides with Hadoop preserve sentinel"));
        }
        let _: SetTimesResponseProto = self.rpc(
            "setTimes",
            &SetTimesRequestProto {
                src: path.into(),
                mtime: modified.unwrap_or(u64::MAX),
                atime: accessed.unwrap_or(u64::MAX),
            },
        )?;
        Ok(())
    }
    pub fn chmod(&mut self, path: &str, permission: u32) -> Result<()> {
        if permission > 0o7777 {
            return Err(invalid("permission exceeds 07777"));
        }
        let _: SetPermissionResponseProto = self.rpc(
            "setPermission",
            &SetPermissionRequestProto {
                src: path.into(),
                permission: FsPermissionProto { perm: permission },
            },
        )?;
        Ok(())
    }
    pub fn chown(
        &mut self,
        path: &str,
        owner: Option<String>,
        group: Option<String>,
    ) -> Result<()> {
        let _: SetOwnerResponseProto = self.rpc(
            "setOwner",
            &SetOwnerRequestProto {
                src: path.into(),
                username: owner,
                groupname: group,
            },
        )?;
        Ok(())
    }
    pub fn set_replication(&mut self, path: &str, replication: u32) -> Result<bool> {
        if replication == 0 || replication > u16::MAX as u32 {
            return Err(invalid("replication must be 1..65535"));
        }
        let r: SetReplicationResponseProto = self.rpc(
            "setReplication",
            &SetReplicationRequestProto {
                src: path.into(),
                replication,
            },
        )?;
        Ok(r.result)
    }
    pub fn renew_lease(&mut self) -> Result<()> {
        let _: RenewLeaseResponseProto = self.rpc(
            "renewLease",
            &RenewLeaseRequestProto {
                client_name: self.client_name.clone(),
                namespaces: vec![],
            },
        )?;
        Ok(())
    }
    pub fn safe_mode(&mut self, action: SafeModeActionProto) -> Result<bool> {
        let response: SetSafeModeResponseProto = self.rpc(
            "setSafeMode",
            &SetSafeModeRequestProto {
                action: action as i32,
                checked: Some(false),
            },
        )?;
        Ok(response.result)
    }
    pub fn datanode_report(
        &mut self,
        report_type: DatanodeReportTypeProto,
    ) -> Result<Vec<DatanodeInfoProto>> {
        let response: GetDatanodeReportResponseProto = self.rpc(
            "getDatanodeReport",
            &GetDatanodeReportRequestProto {
                r#type: report_type as i32,
            },
        )?;
        Ok(response.di)
    }
    pub fn fs_stats(&mut self) -> Result<GetFsStatsResponseProto> {
        self.rpc("getFsStats", &GetFsStatusRequestProto {})
    }
    pub fn set_xattr(&mut self, path: &str, name: &str, value: &[u8], flags: u32) -> Result<()> {
        if !(1..=3).contains(&flags) {
            return Err(invalid("xattr flags must be CREATE=1, REPLACE=2 or both=3"));
        }
        if name.len().saturating_add(value.len()) > 16 * 1024 {
            return Err(invalid("xattr name and value exceed 16KiB"));
        }
        let mut attr = xattr_name(name)?;
        attr.value = Some(value.to_vec());
        let _: SetXAttrResponseProto = self.rpc(
            "setXAttr",
            &SetXAttrRequestProto {
                src: path.into(),
                x_attr: Some(attr),
                flag: Some(flags),
            },
        )?;
        Ok(())
    }
    pub fn get_xattrs(
        &mut self,
        path: &str,
        names: &[&str],
    ) -> Result<std::collections::BTreeMap<String, Vec<u8>>> {
        let x_attrs = names
            .iter()
            .map(|name| xattr_name(name))
            .collect::<Result<Vec<_>>>()?;
        let response: GetXAttrsResponseProto = self.rpc(
            "getXAttrs",
            &GetXAttrsRequestProto {
                src: path.into(),
                x_attrs,
            },
        )?;
        response
            .x_attrs
            .into_iter()
            .map(|attr| {
                let name = xattr_full_name(&attr)?;
                Ok((name, attr.value.unwrap_or_default()))
            })
            .collect()
    }
    pub fn list_xattrs(&mut self, path: &str) -> Result<Vec<String>> {
        let response: ListXAttrsResponseProto =
            self.rpc("listXAttrs", &ListXAttrsRequestProto { src: path.into() })?;
        response.x_attrs.iter().map(xattr_full_name).collect()
    }
    pub fn remove_xattr(&mut self, path: &str, name: &str) -> Result<()> {
        let _: RemoveXAttrResponseProto = self.rpc(
            "removeXAttr",
            &RemoveXAttrRequestProto {
                src: path.into(),
                x_attr: Some(xattr_name(name)?),
            },
        )?;
        Ok(())
    }
    pub fn content_summary(&mut self, path: &str) -> Result<ContentSummaryProto> {
        let response: GetContentSummaryResponseProto = self.rpc(
            "getContentSummary",
            &GetContentSummaryRequestProto { path: path.into() },
        )?;
        Ok(response.summary)
    }
    pub fn quota_usage(&mut self, path: &str) -> Result<QuotaUsageProto> {
        let response: GetQuotaUsageResponseProto = self.rpc(
            "getQuotaUsage",
            &GetQuotaUsageRequestProto { path: path.into() },
        )?;
        Ok(response.usage)
    }
    /// `None` preserves that quota, `Some(-1)` clears it, positive values set it.
    pub fn set_quota(
        &mut self,
        path: &str,
        namespace: Option<i64>,
        space: Option<i64>,
    ) -> Result<()> {
        fn quota(value: Option<i64>) -> Result<u64> {
            match value {
                None => Ok(i64::MAX as u64),
                Some(-1) => Ok(u64::MAX),
                Some(n) if n > 0 => Ok(n as u64),
                _ => Err(invalid("quota must be positive or -1 to clear")),
            }
        }
        let _: SetQuotaResponseProto = self.rpc(
            "setQuota",
            &SetQuotaRequestProto {
                path: path.into(),
                namespace_quota: quota(namespace)?,
                storagespace_quota: quota(space)?,
                storage_type: None,
            },
        )?;
        Ok(())
    }
    pub fn test(&mut self, path: &str, condition: PathTest) -> Result<bool> {
        let status = match self.stat(path) {
            Ok(status) => status,
            Err(Error::NotFound(_)) => return Ok(false),
            Err(e) => return Err(e),
        };
        Ok(match condition {
            PathTest::Exists => true,
            PathTest::Directory => status.file_type == 1,
            PathTest::File => status.file_type == 2,
            PathTest::NonEmpty => status.file_type == 2 && status.length > 0,
            PathTest::ZeroLength => status.file_type == 2 && status.length == 0,
        })
    }
    pub fn touchz(&mut self, path: &str) -> Result<()> {
        match self.stat(path) {
            Ok(status) if status.file_type == 2 && status.length == 0 => Ok(()),
            Ok(_) => Err(invalid("touchz requires nonexistent or empty regular file")),
            Err(Error::NotFound(_)) => {
                self.put(path, &mut io::empty(), &WriteOptions::default())?;
                Ok(())
            }
            Err(e) => Err(e),
        }
    }
    pub fn tail(&mut self, path: &str, bytes: u64, writer: &mut impl Write) -> Result<u64> {
        let status = self.stat(path)?;
        if status.file_type != 2 {
            return Err(invalid("tail requires a regular file"));
        }
        let start = status.length.saturating_sub(bytes);
        self.get_range(path, start, status.length - start, writer)
    }
    /// Create a file and stream complete blocks through the NameNode-selected pipeline.
    /// A failed upload remains under construction and is never reported as completed.
    pub fn put(
        &mut self,
        path: &str,
        reader: &mut impl Read,
        options: &WriteOptions,
    ) -> Result<u64> {
        if let Some(keys) = self.encryption.clone() {
            let mut encrypted = encryption::EncryptReader::new(reader, path, &keys)?;
            self.put_plain(path, &mut encrypted, options)?;
            return Ok(encrypted.total());
        }
        self.put_plain(path, reader, options)
    }
    pub(crate) fn put_plain(
        &mut self,
        path: &str,
        reader: &mut impl Read,
        options: &WriteOptions,
    ) -> Result<u64> {
        if options.block_size == 0 || options.block_size > MAX_BLOCK_SIZE {
            return Err(invalid("block size must be 1..128MiB"));
        }
        if options.replication == 0 || options.replication > u16::MAX as u32 {
            return Err(invalid("replication must be 1..65535"));
        }
        if options.permission > 0o7777 {
            return Err(invalid("permission exceeds 07777"));
        }
        let response: CreateResponseProto = self.rpc(
            "create",
            &CreateRequestProto {
                src: path.into(),
                masked: FsPermissionProto {
                    perm: options.permission,
                },
                client_name: self.client_name.clone(),
                create_flag: if options.overwrite { 3 } else { 1 },
                create_parent: options.create_parent,
                replication: options.replication,
                block_size: options.block_size as u64,
                ..Default::default()
            },
        )?;
        let file_id = response.fs.and_then(|s| s.file_id);
        self.write_file_blocks(
            path,
            reader,
            (options.block_size, options.replication),
            file_id,
            options.completion_timeout,
            false,
        )
    }
    /// Append using Hadoop APPEND|NEW_BLOCK. Existing partial blocks are preserved;
    /// only fresh NameNode-selected blocks receive new data. Returns appended byte count.
    pub fn append(
        &mut self,
        path: &str,
        reader: &mut impl Read,
        completion_timeout: Duration,
    ) -> Result<u64> {
        self.require_plain("append")?;
        let response: AppendResponseProto = self.rpc(
            "append",
            &AppendRequestProto {
                src: path.into(),
                client_name: self.client_name.clone(),
                flag: Some(0x04 | 0x20),
            },
        )?;
        if response.block.is_some() {
            return Err(invalid(
                "NEW_BLOCK append unexpectedly returned an existing writable block",
            ));
        }
        let status = response
            .stat
            .ok_or_else(|| invalid("append response omitted file status"))?;
        let block_size = usize::try_from(
            status
                .blocksize
                .ok_or_else(|| invalid("append response omitted original block size"))?,
        )
        .map_err(|_| invalid("append block size exceeds platform capacity"))?;
        if block_size == 0 || block_size > MAX_BLOCK_SIZE {
            return Err(invalid("append block size must be 1..128MiB"));
        }
        self.write_file_blocks(
            path,
            reader,
            (block_size, status.block_replication.unwrap_or(1)),
            status.file_id,
            completion_timeout,
            true,
        )
    }
    /// Explicitly abandon a leased allocation. Automatic transfer failure does
    /// not abandon: completed healthy replicas remain available for recovery.
    pub fn abandon_block(
        &mut self,
        path: &str,
        file_id: Option<u64>,
        block: ExtendedBlockProto,
    ) -> Result<()> {
        let _: AbandonBlockResponseProto = self.rpc(
            "abandonBlock",
            &AbandonBlockRequestProto {
                b: block,
                src: path.into(),
                holder: self.client_name.clone(),
                file_id,
            },
        )?;
        Ok(())
    }
    fn write_recoverable_block(
        &mut self,
        path: &str,
        file_id: Option<u64>,
        initial: &LocatedBlockProto,
        data: &[u8],
        desired: usize,
        recovery_timeout: Duration,
    ) -> Result<()> {
        use std::collections::HashSet;
        if desired == 0 || desired > 128 {
            return Err(invalid("invalid pipeline replica count"));
        }
        let id = block_id(&initial.b);
        let write = |addresses: &[SocketAddr],
                     token: &TokenProto,
                     tls: Option<&hadoop_ipc::tls::ClientIdentity>| {
            transfer::write_block_authorized(addresses, &id, data, tls, Some(token))
        };
        if write(
            &block_addresses(initial)?,
            &initial.block_token,
            self.transfer_tls.as_ref(),
        )
        .is_ok()
            && initial.locs.len() >= desired
        {
            return Ok(());
        }
        let recovery_started = Instant::now();
        let mut selected = initial.clone();
        let mut healthy: Vec<DatanodeInfoProto> = vec![];
        let mut failed: Vec<DatanodeInfoProto> = vec![];
        let mut attempted = HashSet::new();
        let mut storage_ids = std::collections::HashMap::new();
        // Each endpoint is attempted at most once after the failed pipeline.
        // A singleton terminal ACK proves that immutable replica was finalized;
        // replaying an already committed identical replica is also safe.
        for _ in 0..128 {
            if recovery_started.elapsed() >= recovery_timeout {
                return Err(invalid(
                    "block recovery timed out; healthy replicas retained",
                ));
            }
            if block_id(&selected.b) != id {
                return Err(invalid("recovery changed immutable block identity"));
            }
            let addresses = block_addresses(&selected)?;
            for (index, (node, address)) in selected.locs.iter().zip(addresses).enumerate() {
                if recovery_started.elapsed() >= recovery_timeout {
                    return Err(invalid(
                        "block recovery timed out; healthy replicas retained",
                    ));
                }
                if attempted.contains(&address) {
                    continue;
                }
                if attempted.len() >= 128 {
                    return Err(invalid(
                        "block recovery endpoint limit exceeded; healthy replicas retained",
                    ));
                }
                attempted.insert(address);
                if let Some(storage) = selected.storage_i_ds.get(index) {
                    storage_ids.insert(address, storage.clone());
                }
                let mut result = write(
                    &[address],
                    &selected.block_token,
                    self.transfer_tls.as_ref(),
                );
                for _ in 0..4 {
                    if !matches!(&result, Err(e) if e.to_string().contains("block write busy")) {
                        break;
                    }
                    std::thread::sleep(Duration::from_millis(25));
                    result = write(
                        &[address],
                        &selected.block_token,
                        self.transfer_tls.as_ref(),
                    );
                }
                match result {
                    Ok(()) => healthy.push(node.clone()),
                    Err(_) => failed.push(node.clone()),
                }
                if healthy.len() == desired {
                    break;
                }
            }
            if healthy.len() == desired {
                let mut committed = initial.b.clone();
                committed.num_bytes = Some(data.len() as u64);
                let ids: Vec<_> = healthy
                    .iter()
                    .filter_map(|node| {
                        let located = LocatedBlockProto {
                            locs: vec![node.clone()],
                            ..Default::default()
                        };
                        block_addresses(&located)
                            .ok()
                            .and_then(|v| v.first().copied())
                            .and_then(|a| storage_ids.get(&a).cloned())
                    })
                    .collect();
                let _: UpdatePipelineResponseProto = self.rpc(
                    "updatePipeline",
                    &UpdatePipelineRequestProto {
                        client_name: self.client_name.clone(),
                        old_block: initial.b.clone(),
                        new_block: committed,
                        new_nodes: healthy.iter().map(|n| n.id.clone()).collect(),
                        storage_i_ds: ids,
                    },
                )?;
                return Ok(());
            }
            let before = attempted.len();
            let result: GetAdditionalDatanodeResponseProto = self.rpc(
                "getAdditionalDatanode",
                &GetAdditionalDatanodeRequestProto {
                    src: path.into(),
                    blk: initial.b.clone(),
                    existings: healthy.clone(),
                    excludes: failed.clone(),
                    num_additional_nodes: (desired - healthy.len()) as u32,
                    client_name: self.client_name.clone(),
                    existing_storage_uuids: vec![],
                    file_id,
                },
            )?;
            selected = result.block;
            if selected.locs.len() < desired
                || !block_addresses(&selected)?
                    .iter()
                    .any(|a| !attempted.contains(a))
                || before >= 128
            {
                return Err(invalid(
                    "insufficient fresh DataNodes to recover requested replication; healthy replicas retained",
                ));
            }
        }
        Err(invalid(
            "block recovery endpoint limit exceeded; healthy replicas retained",
        ))
    }
    // The NN may temporarily reject placement while the previous block's
    // reports or a DN heartbeat are in flight. Only retry explicit rejections
    // before allocation, never arbitrary I/O, permission or transport errors.
    fn allocate_block(
        &mut self,
        request: &AddBlockRequestProto,
        timeout: Duration,
    ) -> Result<AddBlockResponseProto> {
        let started = Instant::now();
        let mut delay = Duration::from_millis(100);
        for _ in 0..7 {
            let error = match self.rpc("addBlock", request) {
                Err(Error::Ipc(hadoop_ipc::Error::Remote(e))) => e,
                other => return other,
            };
            let transient = match error.class_name.as_str() {
                "org.apache.hadoop.hdfs.server.namenode.NotReplicatedYetException" => true,
                "java.io.IOException" => {
                    let first = error.message.lines().next().unwrap_or_default();
                    first.contains("could only be written to ")
                        && first.contains(" minReplication nodes.")
                }
                _ => false,
            };
            if error.fatal || !transient || started.elapsed().saturating_add(delay) >= timeout {
                return Err(hadoop_ipc::Error::Remote(error).into());
            }
            std::thread::sleep(delay);
            if started.elapsed() >= timeout {
                return Err(hadoop_ipc::Error::Remote(error).into());
            }
            delay = (delay * 2).min(Duration::from_secs(2));
        }
        self.rpc("addBlock", request)
    }
    fn write_file_blocks(
        &mut self,
        path: &str,
        reader: &mut impl Read,
        placement: (usize, u32),
        file_id: Option<u64>,
        completion_timeout: Duration,
        sync_progress: bool,
    ) -> Result<u64> {
        let (block_size, replication) = placement;
        let mut previous = None;
        let mut total = 0u64;
        let mut buffer = vec![0; block_size];
        let mut lease = Instant::now();
        loop {
            let n = fill_block(reader, &mut buffer)?;
            if n == 0 {
                break;
            }
            if lease.elapsed() >= Duration::from_secs(20) {
                self.renew_lease()?;
                lease = Instant::now();
            }
            let response = self.allocate_block(
                &AddBlockRequestProto {
                    src: path.into(),
                    client_name: self.client_name.clone(),
                    previous: previous.clone(),
                    file_id,
                    ..Default::default()
                },
                completion_timeout,
            )?;
            let mut block = response.block.b.clone();
            self.write_recoverable_block(
                path,
                file_id,
                &response.block,
                &buffer[..n],
                replication as usize,
                completion_timeout,
            )?;
            block.num_bytes = Some(n as u64);
            if sync_progress {
                let _: FsyncResponseProto = self.rpc(
                    "fsync",
                    &FsyncRequestProto {
                        src: path.into(),
                        client: self.client_name.clone(),
                        last_block_length: Some(n as i64),
                        file_id,
                    },
                )?;
            }
            previous = Some(block);
            total = total
                .checked_add(n as u64)
                .ok_or_else(|| invalid("file size overflow"))?;
        }
        let start = Instant::now();
        loop {
            let response: CompleteResponseProto = self.rpc(
                "complete",
                &CompleteRequestProto {
                    src: path.into(),
                    client_name: self.client_name.clone(),
                    last: previous.clone(),
                    file_id,
                },
            )?;
            if response.result {
                return Ok(total);
            }
            if start.elapsed() >= completion_timeout {
                return Err(invalid(format!("timed out completing {path}")));
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }
    /// Stream a completed file, trying another replica on read/checksum failure.
    pub fn get(&mut self, path: &str, writer: &mut impl Write) -> Result<u64> {
        if let Some(keys) = self.encryption.clone() {
            let mut decrypted = encryption::DecryptWriter::new(path, keys)?;
            self.get_range_plain(path, 0, i64::MAX as u64, &mut decrypted)?;
            return decrypted.finish(writer);
        }
        self.get_range_plain(path, 0, i64::MAX as u64, writer)
    }
    /// Stream up to `length` bytes starting at a file offset.
    pub fn get_range(
        &mut self,
        path: &str,
        offset: u64,
        length: u64,
        writer: &mut impl Write,
    ) -> Result<u64> {
        self.require_plain("range reads/seek")?;
        self.get_range_plain(path, offset, length, writer)
    }
    pub(crate) fn get_range_plain(
        &mut self,
        path: &str,
        offset: u64,
        length: u64,
        writer: &mut impl Write,
    ) -> Result<u64> {
        if offset > i64::MAX as u64 || length > i64::MAX as u64 {
            return Err(invalid("offset/length exceeds Hadoop signed long"));
        }
        let response: GetBlockLocationsResponseProto = self.rpc(
            "getBlockLocations",
            &GetBlockLocationsRequestProto {
                src: path.into(),
                offset,
                length,
            },
        )?;
        let mut locations = response
            .locations
            .ok_or_else(|| Error::NotFound(path.into()))?;
        if locations.under_construction {
            return Err(invalid("cannot read a file under construction"));
        }
        if locations.file_encryption_info.is_some() || locations.ec_policy.is_some() {
            return Err(invalid(
                "encrypted and erasure-coded files require additional codecs",
            ));
        }
        let last = locations.last_block.take().filter(|last| {
            !locations
                .blocks
                .iter()
                .any(|b| b.b.block_id == last.b.block_id && b.b.pool_id == last.b.pool_id)
        });
        if let Some(last) = last {
            locations.blocks.push(last);
        }
        if offset > locations.file_length {
            return Err(invalid("offset exceeds file length"));
        }
        let requested = length.min(locations.file_length - offset);
        let mut total = 0u64;
        for block in locations.blocks {
            if total >= requested {
                break;
            }
            let cursor = offset + total;
            let block_length = block.b.num_bytes.unwrap_or(0);
            if block.offset.saturating_add(block_length) <= cursor {
                continue;
            }
            if block.offset > cursor {
                return Err(invalid("non-contiguous block locations"));
            }
            if block.corrupt || block.block_indices.is_some() {
                return Err(invalid("corrupt or striped block"));
            }
            let within = cursor - block.offset;
            let n = (block_length - within).min(requested - total);
            if n == 0 {
                return Err(invalid("zero length block in nonempty file"));
            }
            let mut data = None;
            let mut last_error = None;
            for address in block_addresses(&block)? {
                match transfer::read_block_authorized(
                    address,
                    &block_id(&block.b),
                    within,
                    n,
                    self.transfer_tls.as_ref(),
                    Some(&block.block_token),
                ) {
                    Ok(bytes) if bytes.len() as u64 == n => {
                        data = Some(bytes);
                        break;
                    }
                    Ok(_) => last_error = Some(invalid("DataNode returned truncated block")),
                    Err(e) => last_error = Some(e.into()),
                }
            }
            let data =
                data.ok_or_else(|| last_error.unwrap_or_else(|| invalid("no readable replicas")))?;
            writer.write_all(&data)?;
            total += n;
        }
        if total != requested {
            return Err(invalid("block locations do not cover file length"));
        }
        Ok(total)
    }
}
fn xattr_name(name: &str) -> Result<XAttrProto> {
    let (prefix, name) = name
        .split_once('.')
        .ok_or_else(|| invalid("xattr name requires user. or trusted. prefix"))?;
    let namespace = match prefix {
        "user" => 0,
        "trusted" => 1,
        _ => {
            return Err(invalid(
                "only user and trusted xattr namespaces are supported",
            ));
        }
    };
    if name.is_empty() || name.len() > 255 || name.contains(char::is_control) {
        return Err(invalid("invalid xattr name"));
    }
    Ok(XAttrProto {
        namespace,
        name: name.into(),
        value: None,
    })
}
fn xattr_full_name(attr: &XAttrProto) -> Result<String> {
    let namespace = match attr.namespace {
        0 => "user",
        1 => "trusted",
        _ => return Err(invalid("server returned an unsupported xattr namespace")),
    };
    Ok(format!("{namespace}.{}", attr.name))
}
fn fill_block(reader: &mut impl Read, buffer: &mut [u8]) -> Result<usize> {
    let mut n = 0;
    while n < buffer.len() {
        match reader.read(&mut buffer[n..]) {
            Ok(0) => break,
            Ok(count) => n += count,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e.into()),
        }
    }
    Ok(n)
}
fn block_id(block: &ExtendedBlockProto) -> BlockId {
    BlockId::new(&block.pool_id, block.block_id, block.generation_stamp)
}
fn block_addresses(block: &LocatedBlockProto) -> Result<Vec<SocketAddr>> {
    if block.locs.is_empty() {
        return Err(invalid("NameNode returned no DataNode locations"));
    }
    block
        .locs
        .iter()
        .map(|node| {
            let port = u16::try_from(node.id.xfer_port)
                .map_err(|_| invalid("invalid DataNode transfer port"))?;
            if port == 0 {
                return Err(invalid("zero DataNode transfer port"));
            }
            let ip = node
                .id
                .ip_addr
                .parse()
                .map_err(|_| invalid("invalid DataNode IP address"))?;
            Ok(SocketAddr::new(ip, port))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use hadoop_datanode::BlockStore;
    use std::net::TcpListener;
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    #[test]
    fn empty_append_uses_new_block_flag_and_completes_without_last_block() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let mut calls = Vec::new();
            hadoop_ipc::serve_connection(
                listener.accept().unwrap().0,
                &ClientConfig::default(),
                |request| {
                    calls.push(request.method.clone());
                    Ok(match request.method.as_str() {
                        "append" => {
                            let request =
                                AppendRequestProto::decode(request.message.as_slice()).unwrap();
                            assert_eq!(request.src, "/existing");
                            assert_eq!(request.flag, Some(0x04 | 0x20));
                            AppendResponseProto {
                                block: None,
                                stat: Some(HdfsFileStatusProto {
                                    blocksize: Some(4096),
                                    file_id: Some(91),
                                    length: 17,
                                    ..Default::default()
                                }),
                            }
                            .encode_to_vec()
                        }
                        "complete" => {
                            let request =
                                CompleteRequestProto::decode(request.message.as_slice()).unwrap();
                            assert_eq!(request.file_id, Some(91));
                            assert!(request.last.is_none());
                            CompleteResponseProto { result: true }.encode_to_vec()
                        }
                        method => panic!("unexpected empty append RPC {method}"),
                    })
                },
            )
            .unwrap();
            assert_eq!(calls, ["append", "complete"]);
        });
        let mut client = HdfsClient::connect(address, "alice").unwrap();
        assert_eq!(
            client
                .append("/existing", &mut io::empty(), Duration::from_secs(1))
                .unwrap(),
            0
        );
        drop(client);
        server.join().unwrap();
    }

    #[test]
    fn three_replica_multiblock_roundtrip_over_real_wire() {
        let data: Vec<u8> = (0..10_007).map(|n| (n % 251) as u8).collect();
        let root = std::env::temp_dir().join(format!(
            "hadoop-client-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let stop = Arc::new(AtomicBool::new(false));
        let mut workers = Vec::new();
        let mut stores = Vec::new();
        let mut addresses = Vec::new();
        for node in 0..3 {
            let store = BlockStore::open(root.join(node.to_string()), 512).unwrap();
            stores.push(store.clone());
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            addresses.push(listener.local_addr().unwrap());
            listener.set_nonblocking(true).unwrap();
            let stop = stop.clone();
            workers.push(std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    match listener.accept() {
                        Ok((mut stream, _)) => {
                            stream.set_nonblocking(false).unwrap();
                            hadoop_datanode::transfer::handle_connection(&store, &mut stream)
                                .unwrap();
                        }
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                            std::thread::sleep(Duration::from_millis(1))
                        }
                        Err(e) => panic!("{e}"),
                    }
                }
            }));
        }
        let nn = TcpListener::bind("127.0.0.1:0").unwrap();
        let nn_addr = nn.local_addr().unwrap();
        let len = data.len() as u64;
        let nn_worker = std::thread::spawn(move || {
            let mut blocks: Vec<LocatedBlockProto> = Vec::new();
            let mut completed = false;
            let mut completes = 0;
            hadoop_ipc::serve_connection(
                nn.accept().unwrap().0,
                &ClientConfig::default(),
                |request| {
                    assert_eq!(request.protocol, CLIENT_PROTOCOL);
                    assert_eq!(request.user.as_deref(), Some("alice"));
                    let bytes = match request.method.as_str() {
                        "create" => {
                            let r = CreateRequestProto::decode(request.message.as_slice()).unwrap();
                            assert_eq!(r.create_flag, 1);
                            assert_eq!(r.block_size, 4096);
                            assert_eq!(r.replication, 3);
                            CreateResponseProto {
                                fs: Some(HdfsFileStatusProto {
                                    file_id: Some(42),
                                    ..Default::default()
                                }),
                            }
                            .encode_to_vec()
                        }
                        "addBlock" => {
                            let r =
                                AddBlockRequestProto::decode(request.message.as_slice()).unwrap();
                            assert_eq!(r.file_id, Some(42));
                            if let Some(previous) = r.previous {
                                assert_eq!(previous.num_bytes, Some(4096));
                                blocks.last_mut().unwrap().b = previous;
                            } else {
                                assert!(blocks.is_empty());
                            }
                            let block = LocatedBlockProto {
                                b: ExtendedBlockProto {
                                    pool_id: "BP-test".into(),
                                    block_id: blocks.len() as u64 + 1,
                                    generation_stamp: 100,
                                    num_bytes: Some(0),
                                },
                                offset: blocks.len() as u64 * 4096,
                                locs: addresses
                                    .iter()
                                    .map(|addr| DatanodeInfoProto {
                                        id: DatanodeIdProto {
                                            ip_addr: addr.ip().to_string(),
                                            host_name: "localhost".into(),
                                            datanode_uuid: format!("dn-{addr}"),
                                            xfer_port: addr.port() as u32,
                                            ..Default::default()
                                        },
                                        ..Default::default()
                                    })
                                    .collect(),
                                ..Default::default()
                            };
                            blocks.push(block.clone());
                            AddBlockResponseProto { block }.encode_to_vec()
                        }
                        "complete" => {
                            let r =
                                CompleteRequestProto::decode(request.message.as_slice()).unwrap();
                            assert_eq!(r.file_id, Some(42));
                            assert_eq!(r.last.as_ref().unwrap().num_bytes, Some(len - 8192));
                            blocks.last_mut().unwrap().b = r.last.unwrap();
                            completes += 1;
                            completed = completes > 1;
                            CompleteResponseProto { result: completed }.encode_to_vec()
                        }
                        "getBlockLocations" => {
                            assert!(completed);
                            GetBlockLocationsResponseProto {
                                locations: Some(LocatedBlocksProto {
                                    file_length: len,
                                    blocks: blocks.clone(),
                                    is_last_block_complete: true,
                                    ..Default::default()
                                }),
                            }
                            .encode_to_vec()
                        }
                        "getFileInfo" => GetFileInfoResponseProto {
                            fs: Some(HdfsFileStatusProto {
                                file_type: 2,
                                length: len,
                                ..Default::default()
                            }),
                        }
                        .encode_to_vec(),
                        method => panic!("unexpected method: {method}"),
                    };
                    Ok(bytes)
                },
            )
            .unwrap();
            assert_eq!(blocks.len(), 3);
        });
        let mut client = HdfsClient::connect(nn_addr, "alice").unwrap();
        let options = WriteOptions {
            block_size: 4096,
            ..Default::default()
        };
        assert_eq!(
            client.put("/test", &mut data.as_slice(), &options).unwrap(),
            len
        );
        let mut download = Vec::new();
        assert_eq!(client.get("/test", &mut download).unwrap(), len);
        assert_eq!(data, download);
        let mut tail = Vec::new();
        assert_eq!(client.tail("/test", 1024, &mut tail).unwrap(), 1024);
        assert_eq!(tail, data[data.len() - 1024..]);
        for store in &stores {
            for (index, bytes) in data.chunks(4096).enumerate() {
                assert_eq!(
                    store
                        .read_block(&BlockId::new("BP-test", index as u64 + 1, 100))
                        .unwrap(),
                    bytes
                );
            }
        }
        drop(client);
        nn_worker.join().unwrap();
        stop.store(true, Ordering::Relaxed);
        for worker in workers {
            worker.join().unwrap();
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn pagination_rejects_server_without_progress() {
        let nn = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = nn.local_addr().unwrap();
        let worker = std::thread::spawn(move || {
            hadoop_ipc::serve_connection(nn.accept().unwrap().0, &ClientConfig::default(), |_| {
                Ok(GetListingResponseProto {
                    dir_list: Some(DirectoryListingProto {
                        partial_listing: vec![],
                        remaining_entries: 1,
                    }),
                }
                .encode_to_vec())
            })
            .unwrap()
        });
        let mut client = HdfsClient::connect(addr, "alice").unwrap();
        assert!(
            client
                .list("/")
                .unwrap_err()
                .to_string()
                .contains("empty page")
        );
        drop(client);
        worker.join().unwrap();
    }

    #[test]
    fn short_reads_and_interrupted_reads_fill_one_block() {
        struct Short {
            data: &'static [u8],
            interrupted: bool,
        }
        impl Read for Short {
            fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
                if !self.interrupted {
                    self.interrupted = true;
                    return Err(io::ErrorKind::Interrupted.into());
                }
                if self.data.is_empty() {
                    return Ok(0);
                }
                out[0] = self.data[0];
                self.data = &self.data[1..];
                Ok(1)
            }
        }
        let mut reader = Short {
            data: b"abcdef",
            interrupted: false,
        };
        let mut buffer = [0; 4];
        assert_eq!(fill_block(&mut reader, &mut buffer).unwrap(), 4);
        assert_eq!(&buffer, b"abcd");
        assert_eq!(fill_block(&mut reader, &mut buffer).unwrap(), 2);
        assert_eq!(&buffer[..2], b"ef");
    }
}
