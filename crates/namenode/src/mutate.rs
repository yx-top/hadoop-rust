use super::*;
use namespace::*;
use read::decode;
impl Namespace {
    pub(crate) fn apply(
        &mut self,
        r: &Request,
        u: &str,
        targets: &[SocketAddr],
        tls: Option<&hadoop_ipc::tls::ClientIdentity>,
    ) -> Result<Vec<u8>> {
        require(
            !self.safe || matches!(r.method.as_str(), "setSafeMode" | "renewLease"),
            "org.apache.hadoop.hdfs.server.namenode.SafeModeException",
            "safe mode",
        )?;
        if let Some(body) = self.acl_apply(r, u)? {
            return Ok(body);
        }
        if let Some(body) = self.snapshot_apply(r, u)? {
            return Ok(body);
        }
        if let Some(body) = self.xattr_apply(r, u)? {
            return Ok(body);
        }
        let result = match r.method.as_str() {
            "mkdirs" => {
                let q = decode::<MkdirsRequestProto>(r)?;
                self.mkdirs(&path(&q.src)?, u, q.masked.perm, q.create_parent)?;
                MkdirsResponseProto { result: true }.encode_to_vec()
            }
            "create" => {
                let q = decode::<CreateRequestProto>(r)?;
                require(
                    matches!(q.create_flag, 1..=3)
                        && q.ec_policy_name.is_none()
                        && q.storage_policy.is_none(),
                    UNSUPPORTED,
                    "unsupported create options",
                )?;
                require(
                    q.replication > 0 && q.replication <= targets.len() as u32,
                    IO,
                    "insufficient datanodes",
                )?;
                require(
                    (1..=128 << 20).contains(&q.block_size) && valid_client(&q.client_name),
                    INVALID,
                    "invalid block size or client",
                )?;
                let p = path(&q.src)?;
                if q.create_parent {
                    self.mkdirs(parent(&p), u, 0o755, true)?;
                }
                self.write_parent(&p, u)?;
                if let Some(old) = self.files.get(&p) {
                    require(!old.dir() && q.create_flag & 2 != 0, EXISTS, &p)?;
                    require(old.writer.is_none(), IO, "file already open")?;
                    old.check(u, 2)?;
                }
                let mut f = Inode::new(self.alloc(), u, q.masked.perm);
                f.replication = q.replication;
                f.inherit_acl(self.inode(parent(&p))?);
                f.block_size = q.block_size;
                let holder = lease_key(u, &q.client_name);
                self.leases.insert(holder.clone(), now());
                f.writer = Some(holder);
                self.files.insert(p.clone(), f);
                self.touch(parent(&p));
                CreateResponseProto {
                    fs: self.status(&p, false, false),
                }
                .encode_to_vec()
            }
            "append" => {
                let q = decode::<AppendRequestProto>(r)?;
                require(
                    q.flag == Some(0x04 | 0x20),
                    UNSUPPORTED,
                    "append requires APPEND and NEW_BLOCK",
                )?;
                require(valid_client(&q.client_name), INVALID, "invalid client name")?;
                let p = path(&q.src)?;
                self.traverse(&p, u)?;
                let f = self.inode(&p)?;
                f.check(u, 2)?;
                require(!f.dir(), IO, "cannot append to directory")?;
                require(f.writer.is_none(), IO, "active writer")?;
                let holder = lease_key(u, &q.client_name);
                let f = self.files.get_mut(&p).unwrap();
                f.append_base = Some(f.blocks.len());
                f.writer = Some(holder.clone());
                self.leases.insert(holder, now());
                AppendResponseProto {
                    block: None,
                    stat: self.status(&p, false, false),
                }
                .encode_to_vec()
            }
            "fsync" => {
                let q = decode::<FsyncRequestProto>(r)?;
                let p = path(&q.src)?;
                self.traverse(&p, u)?;
                let f = self.inode(&p)?;
                f.check(u, 2)?;
                f.lease(&q.client, q.file_id, u)?;
                let length = q.last_block_length.unwrap_or(-1);
                require(length >= -1, INVALID, "invalid last block length")?;
                if let Some(last) = f.blocks.last() {
                    if length > 0 {
                        let mut pb = last.as_proto(&self.pool);
                        pb.num_bytes = Some(length as u64);
                        self.files
                            .get_mut(&p)
                            .unwrap()
                            .seal(&self.pool, Some(pb), tls)?;
                    } else {
                        require(
                            length == -1 && last.len > 0,
                            IO,
                            "cannot sync an unverified block",
                        )?;
                    }
                } else {
                    require(length <= 0, IO, "nonempty length for empty file")?;
                }
                self.leases.insert(lease_key(u, &q.client), now());
                vec![]
            }
            "getAdditionalDatanode" => self.additional(decode(r)?, u, targets)?,
            "updatePipeline" => self.update_pipeline(decode(r)?, u, targets, tls)?,
            "addBlock" => {
                let q = decode::<AddBlockRequestProto>(r)?;
                let p = path(&q.src)?;
                self.traverse(&p, u)?;
                let f = self.inode(&p)?;
                f.check(u, 2)?;
                f.lease(&q.client_name, q.file_id, u)?;
                let mut nodes = targets.to_vec();
                nodes.retain(|a| {
                    !q.exclude_nodes.iter().any(|x| {
                        x.id.ip_addr == a.ip().to_string() && x.id.xfer_port == u32::from(a.port())
                    })
                });
                require(
                    nodes.len() >= f.replication as usize,
                    IO,
                    "insufficient replicas",
                )?;
                let n = nodes.len();
                nodes.rotate_left((self.serial as usize) % n);
                nodes.truncate(f.replication as usize);
                let id = self.alloc();
                let f = self.files.get_mut(&p).unwrap();
                f.seal(&self.pool, q.previous, tls)?;
                let block = Block {
                    id,
                    generation_stamp: None,
                    len: 0,
                    nodes,
                };
                let resp = AddBlockResponseProto {
                    block: block.located(&self.pool, f.length()),
                };
                f.blocks.push(block);
                self.leases.insert(lease_key(u, &q.client_name), now());
                resp.encode_to_vec()
            }
            "complete" => {
                let q = decode::<CompleteRequestProto>(r)?;
                let p = path(&q.src)?;
                self.traverse(&p, u)?;
                let f = self.inode(&p)?;
                f.check(u, 2)?;
                if f.writer.is_none() {
                    require(
                        q.file_id == Some(f.id)
                            && f.blocks.last().map(|b| b.as_proto(&self.pool)) == q.last,
                        IO,
                        "file already closed",
                    )?;
                } else {
                    f.lease(&q.client_name, q.file_id, u)?;
                    let f = self.files.get_mut(&p).unwrap();
                    f.seal(&self.pool, q.last, tls)?;
                    f.writer = None;
                    f.append_base = None;
                    f.modified = now();
                }
                CompleteResponseProto { result: true }.encode_to_vec()
            }
            "abandonBlock" => {
                let q = decode::<AbandonBlockRequestProto>(r)?;
                let p = path(&q.src)?;
                self.traverse(&p, u)?;
                let f = self.inode(&p)?;
                f.check(u, 2)?;
                f.lease(&q.holder, q.file_id, u)?;
                require(
                    f.blocks.last().is_some_and(|b| {
                        b.len == 0
                            && b.id == q.b.block_id
                            && b.generation() == q.b.generation_stamp
                            && q.b.pool_id == self.pool
                    }),
                    IO,
                    "not the active block",
                )?;
                self.files.get_mut(&p).unwrap().blocks.pop();
                vec![]
            }
            "renewLease" => {
                let q = decode::<RenewLeaseRequestProto>(r)?;
                if let Some(t) = self.leases.get_mut(&lease_key(u, &q.client_name)) {
                    *t = now();
                }
                vec![]
            }
            "recoverLease" => {
                let q = decode::<RecoverLeaseRequestProto>(r)?;
                let p = path(&q.src)?;
                self.traverse(&p, u)?;
                let f = self.inode(&p)?;
                f.check(u, 2)?;
                if let Some(w) = &f.writer {
                    let t = self.leases.get(w).copied().unwrap_or_default();
                    require(
                        admin(u) || now().saturating_sub(t) > 60000,
                        IO,
                        "active lease",
                    )?;
                    self.recover_finalized_tail(&p, tls)?;
                    let f = self.files.get_mut(&p).unwrap();
                    f.writer = None;
                    f.append_base = None;
                }
                RecoverLeaseResponseProto { result: true }.encode_to_vec()
            }
            "delete" => {
                let q = decode::<DeleteRequestProto>(r)?;
                let p = path(&q.src)?;
                self.traverse(&p, u)?;
                let found = self.files.contains_key(&p);
                if found {
                    self.write_parent(&p, u)?;
                    for (k, i) in self.files.iter().filter(|(k, _)| inside(k, &p)) {
                        require(
                            i.snapshot_id.is_none(),
                            "org.apache.hadoop.hdfs.protocol.SnapshotException",
                            "remove snapshots first",
                        )?;
                        if q.recursive && i.dir() && name(k) != ".snapshot" {
                            i.check(u, 7)?;
                        }
                    }
                    require(
                        q.recursive || self.children(&p).next().is_none(),
                        "org.apache.hadoop.fs.PathIsNotEmptyDirectoryException",
                        &p,
                    )?;
                    self.files.retain(|k, _| !inside(k, &p));
                    self.touch(parent(&p));
                }
                DeleteResponseProto { result: found }.encode_to_vec()
            }
            "rename2" => {
                let q = decode::<Rename2RequestProto>(r)?;
                require(
                    !q.move_to_trash.unwrap_or(false),
                    UNSUPPORTED,
                    "trash unsupported",
                )?;
                self.rename(&path(&q.src)?, &path(&q.dst)?, q.overwrite_dest, u)?;
                vec![]
            }
            "rename" => {
                let q = decode::<RenameRequestProto>(r)?;
                let p = path(&q.src)?;
                let mut dst = path(&q.dst)?;
                if self.files.get(&dst).is_some_and(Inode::dir) {
                    dst = path(&format!("{dst}/{}", name(&p)))?;
                }
                let result = if !self.files.contains_key(&p)
                    || self.files.contains_key(&dst)
                    || !self.files.contains_key(parent(&dst))
                {
                    false
                } else {
                    self.rename(&p, &dst, false, u)?;
                    true
                };
                RenameResponseProto { result }.encode_to_vec()
            }
            "setPermission" => {
                let q = decode::<SetPermissionRequestProto>(r)?;
                let p = path(&q.src)?;
                self.traverse(&p, u)?;
                require(self.inode(&p)?.owner == u || admin(u), DENIED, &p)?;
                self.files.get_mut(&p).unwrap().mode = q.permission.perm & 0o1777;
                vec![]
            }
            "setOwner" => {
                let q = decode::<SetOwnerRequestProto>(r)?;
                let p = path(&q.src)?;
                self.traverse(&p, u)?;
                let owner = &self.inode(&p)?.owner;
                require(
                    q.username.is_some() || q.groupname.is_some(),
                    INVALID,
                    "no owner or group",
                )?;
                for value in [q.username.as_ref(), q.groupname.as_ref()]
                    .into_iter()
                    .flatten()
                {
                    require(
                        !value.is_empty()
                            && value.len() <= 255
                            && !value.contains(char::is_control),
                        INVALID,
                        "invalid principal",
                    )?;
                }
                require(
                    admin(u)
                        || (owner == u
                            && q.username.as_deref().is_none_or(|name| name == u)
                            && q.groupname
                                .as_deref()
                                .is_none_or(|g| crate::groups::is_member(u, g))),
                    DENIED,
                    &p,
                )?;
                let f = self
                    .files
                    .get_mut(&p)
                    .ok_or_else(|| RpcError::new(NOENT, p))?;
                if let Some(v) = q.username {
                    require(!v.is_empty(), INVALID, "empty owner")?;
                    f.owner = v;
                }
                if let Some(v) = q.groupname {
                    require(!v.is_empty(), INVALID, "empty group")?;
                    f.group = v;
                }
                vec![]
            }
            "setTimes" => {
                let q = decode::<SetTimesRequestProto>(r)?;
                let p = path(&q.src)?;
                self.traverse(&p, u)?;
                self.inode(&p)?.check(u, 2)?;
                let f = self.files.get_mut(&p).unwrap();
                if q.mtime != u64::MAX {
                    f.modified = q.mtime;
                }
                if q.atime != u64::MAX {
                    f.accessed = q.atime;
                }
                vec![]
            }
            "setQuota" => {
                let q = decode::<SetQuotaRequestProto>(r)?;
                let p = path(&q.path)?;
                require(admin(u), DENIED, &p)?;
                require(q.storage_type.is_none(), UNSUPPORTED, "storage type quota")?;
                require(self.inode(&p)?.dir(), INVALID, "quota requires a directory")?;
                let f = self.files.get_mut(&p).unwrap();
                if q.namespace_quota != i64::MAX as u64 {
                    f.ns_limit = q.namespace_quota;
                }
                if q.storagespace_quota != i64::MAX as u64 {
                    f.space_limit = q.storagespace_quota;
                }
                vec![]
            }
            "setReplication" => {
                let q = decode::<SetReplicationRequestProto>(r)?;
                let p = path(&q.src)?;
                self.traverse(&p, u)?;
                let f = self.inode(&p)?;
                f.check(u, 2)?;
                require(
                    q.replication > 0 && q.replication as usize <= targets.len(),
                    INVALID,
                    "invalid replication",
                )?;
                if !f.dir() {
                    require(f.writer.is_none(), IO, "file open for writing")?;
                    require(
                        !self.files.iter().any(|(k, x)| {
                            k.split('/').any(|s| s == ".snapshot")
                                && x.blocks
                                    .iter()
                                    .any(|b| f.blocks.iter().any(|existing| existing.id == b.id))
                        }),
                        UNSUPPORTED,
                        "cannot change replication of a snapshot-pinned file",
                    )?;
                    let f = self.files.get_mut(&p).unwrap();
                    f.replication = q.replication;
                    for block in &mut f.blocks {
                        for a in targets {
                            if !block.nodes.contains(a) {
                                block.nodes.push(*a);
                            }
                        }
                        block.nodes.truncate(q.replication as usize);
                    }
                }
                SetReplicationResponseProto {
                    result: !self.inode(&p)?.dir(),
                }
                .encode_to_vec()
            }
            "concat" => {
                let q = decode::<ConcatRequestProto>(r)?;
                let dest = path(&q.trg)?;
                self.traverse(&dest, u)?;
                let target = self.inode(&dest)?;
                target.check(u, 2)?;
                require(
                    !target.dir() && target.writer.is_none() && !q.srcs.is_empty(),
                    INVALID,
                    "concat needs a closed file and at least one source",
                )?;
                let mut seen = std::collections::HashSet::new();
                let mut sources = vec![];
                for src in q.srcs {
                    let p = path(&src)?;
                    require(
                        p != dest && parent(&p) == parent(&dest) && seen.insert(p.clone()),
                        INVALID,
                        "duplicate or cross-directory source",
                    )?;
                    self.write_parent(&p, u)?;
                    let source = self.inode(&p)?;
                    source.check(u, 4)?;
                    require(
                        !source.dir()
                            && source.writer.is_none()
                            && !source.blocks.is_empty()
                            && source.block_size <= target.block_size
                            && source.replication == target.replication,
                        INVALID,
                        "incompatible concat source",
                    )?;
                    sources.push(p);
                }
                for p in sources {
                    let source = self.files.remove(&p).unwrap();
                    self.files
                        .get_mut(&dest)
                        .unwrap()
                        .blocks
                        .extend(source.blocks);
                }
                self.touch(&dest);
                self.touch(parent(&dest));
                vec![]
            }
            "truncate" => {
                let q = decode::<TruncateRequestProto>(r)?;
                let p = path(&q.src)?;
                self.traverse(&p, u)?;
                let f = self.inode(&p)?;
                f.check(u, 2)?;
                require(
                    !f.dir() && f.writer.is_none() && q.new_length <= f.length(),
                    INVALID,
                    "invalid truncate",
                )?;
                let mut offset = 0;
                let mut keep = 0;
                for b in &f.blocks {
                    if offset == q.new_length {
                        break;
                    }
                    offset += b.len;
                    keep += 1;
                }
                require(
                    offset == q.new_length,
                    UNSUPPORTED,
                    "partial block truncation requires pipeline recovery",
                )?;
                self.files.get_mut(&p).unwrap().blocks.truncate(keep);
                self.touch(&p);
                TruncateResponseProto { result: true }.encode_to_vec()
            }
            "setSafeMode" => {
                let q = decode::<SetSafeModeRequestProto>(r)?;
                require(admin(u), DENIED, "safe mode")?;
                require(
                    matches!(q.action, 1 | 2 | 4),
                    INVALID,
                    "unknown safe mode action",
                )?;
                self.safe = q.action == 2;
                SetSafeModeResponseProto { result: self.safe }.encode_to_vec()
            }
            _ => {
                return Err(RpcError::new(
                    "org.apache.hadoop.ipc.RpcNoSuchMethodException",
                    format!("unsupported {}", r.method),
                )
                .into());
            }
        };
        Ok(result)
    }
}

fn valid_client(name: &str) -> bool {
    !name.is_empty() && name.len() <= 1024 && !name.contains(char::is_control)
}
