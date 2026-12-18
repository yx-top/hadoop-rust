use crate::*;
use serde::{Deserialize, Serialize};

pub(crate) const NOENT: &str = "java.io.FileNotFoundException";
pub(crate) const DENIED: &str = "org.apache.hadoop.security.AccessControlException";
pub(crate) const EXISTS: &str = "org.apache.hadoop.fs.FileAlreadyExistsException";
pub(crate) const IO: &str = "java.io.IOException";
pub(crate) const INVALID: &str = "java.lang.IllegalArgumentException";
pub(crate) const UNSUPPORTED: &str = "java.lang.UnsupportedOperationException";

pub(crate) fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
pub(crate) fn require(ok: bool, class: &str, msg: &str) -> Result<()> {
    if !ok {
        return Err(RpcError::new(class, msg).into());
    }
    Ok(())
}

pub(crate) fn path(s: &str) -> Result<String> {
    let p = read_path(s)?;
    require(
        !p.split('/').any(|c| c == ".snapshot"),
        "org.apache.hadoop.hdfs.protocol.SnapshotAccessControlException",
        "read-only snapshot path",
    )?;
    Ok(p)
}
pub(crate) fn read_path(s: &str) -> Result<String> {
    require(
        s.starts_with('/') && s.len() <= 8000 && !s.contains(['\0', ':']),
        INVALID,
        "invalid HDFS path",
    )?;
    let mut out = String::new();
    for c in s.split('/').filter(|c| !c.is_empty()) {
        require(
            c.len() <= 255 && c != "." && c != "..",
            INVALID,
            "invalid component",
        )?;
        out.push('/');
        out.push_str(c);
    }
    if out.is_empty() {
        out.push('/');
    }
    Ok(out)
}
pub(crate) fn parent(p: &str) -> &str {
    match p.rsplit_once('/') {
        Some(("", _)) | None => "/",
        Some((s, _)) => s,
    }
}
pub(crate) fn name(p: &str) -> &str {
    p.rsplit('/').next().unwrap_or("")
}
pub(crate) fn inside(key: &str, root: &str) -> bool {
    root == "/" || key == root || key.strip_prefix(root).is_some_and(|s| s.starts_with('/'))
}
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Block {
    pub id: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation_stamp: Option<u64>,
    pub len: u64,
    pub nodes: Vec<SocketAddr>,
}
impl Block {
    pub fn generation(&self) -> u64 {
        self.generation_stamp.unwrap_or(self.id)
    }
    pub fn as_proto(&self, pool: &str) -> ExtendedBlockProto {
        ExtendedBlockProto {
            pool_id: pool.into(),
            block_id: self.id,
            generation_stamp: self.generation(),
            num_bytes: Some(self.len),
        }
    }
    pub fn located(&self, pool: &str, offset: u64) -> LocatedBlockProto {
        LocatedBlockProto {
            b: self.as_proto(pool),
            offset,
            locs: self.nodes.iter().map(|a| node_info(*a)).collect(),
            storage_types: vec![1; self.nodes.len()],
            storage_i_ds: self.nodes.iter().map(|a| format!("DS-{a}")).collect(),
            ..Default::default()
        }
    }
}
pub(crate) fn node_info(a: SocketAddr) -> DatanodeInfoProto {
    let host = a.ip().to_string();
    DatanodeInfoProto {
        id: DatanodeIdProto {
            host_name: host.clone(),
            ip_addr: host,
            datanode_uuid: format!("DN-{a}"),
            xfer_port: a.port().into(),
            ..Default::default()
        },
        location: Some("/default-rack".into()),
        ..Default::default()
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Inode {
    pub id: u64,
    pub owner: String,
    pub group: String,
    pub mode: u32,
    pub modified: u64,
    pub accessed: u64,
    pub replication: u32,
    pub block_size: u64,
    pub writer: Option<String>,
    // Upper bound on blocks inherited from a closed file. Neither abandonBlock
    // nor a retry may remove an inherited or already synced block.
    #[serde(default)]
    pub append_base: Option<usize>,
    pub blocks: Vec<Block>,
    #[serde(default)]
    pub xattrs: BTreeMap<String, Vec<u8>>,
    #[serde(default)]
    pub snapshot_id: Option<u32>,
    #[serde(default)]
    pub acl: Vec<acl::Entry>,
    pub ns_limit: u64,
    pub space_limit: u64,
}
impl Inode {
    pub fn dir(&self) -> bool {
        self.replication == 0
    }
    pub fn length(&self) -> u64 {
        self.blocks.iter().map(|b| b.len).sum()
    }
    pub fn new(id: u64, user: &str, mode: u32) -> Self {
        Self {
            id,
            owner: user.into(),
            group: "supergroup".into(),
            mode: mode & 0o1777,
            modified: now(),
            accessed: now(),
            replication: 0,
            block_size: 0,
            writer: None,
            append_base: None,
            blocks: vec![],
            xattrs: BTreeMap::new(),
            snapshot_id: None,
            acl: Vec::new(),
            ns_limit: u64::MAX,
            space_limit: u64::MAX,
        }
    }
    pub fn permitted(&self, user: &str, mask: u32) -> bool {
        admin(user) || self.acl_permitted(user, mask)
    }
    pub fn check(&self, user: &str, mask: u32) -> Result<()> {
        require(self.permitted(user, mask), DENIED, "permission denied")
    }
    pub fn locations(&self, pool: &str, start: u64, len: u64) -> LocatedBlocksProto {
        let mut offset = 0;
        let mut blocks = vec![];
        let mut last = None;
        for b in &self.blocks {
            let pb = b.located(pool, offset);
            if len > 0 && offset < start.saturating_add(len) && start < offset + b.len {
                blocks.push(pb.clone());
            }
            offset += b.len;
            last = Some(pb);
        }
        LocatedBlocksProto {
            file_length: offset,
            blocks,
            under_construction: self.writer.is_some(),
            last_block: last,
            is_last_block_complete: self.writer.is_none(),
            ..Default::default()
        }
    }
    pub fn lease(&self, client: &str, id: Option<u64>, user: &str) -> Result<()> {
        require(
            self.writer.as_deref().is_some_and(|key| {
                key == lease_key(user, client)
                    || (key == client && !key.contains('\0') && self.owner == user)
            }) && id.is_none_or(|id| id == 0 || id == self.id),
            "org.apache.hadoop.hdfs.server.namenode.LeaseExpiredException",
            "stale writer or file id",
        )
    }
    pub fn seal(
        &mut self,
        pool: &str,
        last: Option<ExtendedBlockProto>,
        tls: Option<&hadoop_ipc::tls::ClientIdentity>,
    ) -> Result<()> {
        let count = self.blocks.len();
        match (self.blocks.last_mut(), last) {
            (None, None) => Ok(()),
            (Some(b), None) if b.len != 0 && self.append_base == Some(count) => Ok(()),
            (Some(block), Some(pb)) => {
                let len = pb.num_bytes.unwrap_or_default();
                require(
                    pb.pool_id == pool
                        && pb.block_id == block.id
                        && pb.generation_stamp == block.generation()
                        && (block.len == 0 || block.len == len)
                        && len > 0
                        && len <= self.block_size,
                    IO,
                    "last block mismatch",
                )?;
                // A client-supplied length alone cannot prove a committed replica.
                for &addr in &block.nodes {
                    let id = hadoop_datanode::BlockId::new(pool, block.id, block.generation());
                    let end =
                        hadoop_datanode::transfer::read_block_with_tls(addr, &id, len - 1, 2, tls)?;
                    require(end.len() == 1, IO, "replica length mismatch")?;
                }
                block.len = len;
                Ok(())
            }
            _ => Err(RpcError::new(IO, "missing or unexpected last block").into()),
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Namespace {
    pub pool: String,
    #[serde(default)]
    pub imported: Option<hadoop_migration::StorageIdentity>,
    #[serde(default)]
    pub retired_generations: BTreeMap<u64, u64>,
    pub serial: u64,
    pub txid: u64,
    pub safe: bool,
    pub files: crate::files::Files,
    pub leases: BTreeMap<String, u64>,
    #[serde(default)]
    pub retired: BTreeMap<u64, Vec<SocketAddr>>,
    pub replies: std::collections::VecDeque<(String, Vec<u8>)>,
}
impl Namespace {
    // Record exactly the addresses whose data is no longer referenced. This
    // set commits together with the new namespace even if every DN is offline.
    pub fn record_removals(&mut self) {
        let old = self
            .files
            .before()
            .values()
            .flatten()
            .flat_map(|i| &i.blocks);
        if old.clone().next().is_none() {
            return;
        }
        let desired: BTreeMap<_, _> = self
            .files
            .values()
            .flat_map(|f| &f.blocks)
            .map(|b| (b.id, &b.nodes))
            .collect();
        for b in old {
            for a in &b.nodes {
                if !desired.get(&b.id).is_some_and(|nodes| nodes.contains(a)) {
                    let retired = self.retired.entry(b.id).or_default();
                    if let Some(generation) = b.generation_stamp {
                        self.retired_generations.insert(b.id, generation);
                    }
                    if !retired.contains(a) {
                        retired.push(*a);
                    }
                }
            }
        }
        self.retired.retain(|id, addresses| {
            if let Some(nodes) = desired.get(id) {
                addresses.retain(|a| !nodes.contains(a));
            }
            !addresses.is_empty()
        });
        self.retired_generations
            .retain(|k, _| self.retired.contains_key(k));
    }
    pub fn fresh() -> Self {
        let root = Inode::new(16385, "hdfs", 0o755);
        Self {
            pool: format!("BP-{}-127.0.0.1-{}", std::process::id(), now()),
            imported: None,
            retired_generations: BTreeMap::new(),
            serial: 16385,
            txid: 0,
            safe: false,
            files: BTreeMap::from([("/".into(), root)]).into(),
            leases: BTreeMap::new(),
            retired: Default::default(),
            replies: Default::default(),
        }
    }
    pub fn alloc(&mut self) -> u64 {
        self.serial += 1;
        self.serial
    }
    pub fn inode(&self, p: &str) -> Result<&Inode> {
        self.files
            .get(p)
            .ok_or_else(|| RpcError::new(NOENT, p).into())
    }
    pub fn traverse(&self, p: &str, u: &str) -> Result<()> {
        let mut q = p;
        while q != "/" {
            q = parent(q);
            if let Some(d) = self.files.get(q) {
                require(
                    d.dir(),
                    "org.apache.hadoop.fs.ParentNotDirectoryException",
                    q,
                )?;
                d.check(u, 1)?;
            }
        }
        Ok(())
    }
    pub fn write_parent(&self, p: &str, u: &str) -> Result<()> {
        require(p != "/", DENIED, "cannot replace root")?;
        self.traverse(p, u)?;
        let d = self.inode(parent(p))?;
        d.check(u, 3)?;
        if let Some(f) = self.files.get(p) {
            require(
                d.mode & 0o1000 == 0 || d.owner == u || f.owner == u || admin(u),
                DENIED,
                "sticky bit",
            )?;
        }
        Ok(())
    }
    pub fn mkdirs(&mut self, p: &str, u: &str, mode: u32, parents: bool) -> Result<()> {
        let mut q = String::new();
        for c in p.split('/').filter(|c| !c.is_empty()) {
            q.push('/');
            q.push_str(c);
            let d = self.inode(parent(&q))?;
            d.check(u, 1)?;
            if let Some(i) = self.files.get(&q) {
                require(i.dir(), EXISTS, &q)?;
                continue;
            }
            require(parents || q == p, NOENT, parent(&q))?;
            d.check(u, 3)?;
            let id = self.alloc();
            let mut dir = Inode::new(id, u, if q == p { mode } else { 0o755 });
            dir.inherit_acl(self.inode(parent(&q))?);
            self.files.insert(q.clone(), dir);
            self.touch(parent(&q));
        }
        Ok(())
    }
    pub fn touch(&mut self, p: &str) {
        if let Some(i) = self.files.get_mut(p) {
            i.modified = now();
        }
    }
    pub fn status(&self, p: &str, local: bool, locations: bool) -> Option<HdfsFileStatusProto> {
        self.files.get(p).map(|f| HdfsFileStatusProto {
            file_type: if f.dir() { 1 } else { 2 },
            path: if local {
                name(p).as_bytes().to_vec()
            } else {
                vec![]
            },
            length: f.length(),
            owner: f.owner.clone(),
            group: f.group.clone(),
            permission: FsPermissionProto { perm: f.mode },
            flags: Some(
                u32::from(!f.acl.is_empty())
                    | (u32::from(
                        f.dir() && self.files.contains_key(&crate::snapshot::container(p)),
                    ) << 3),
            ),
            file_id: Some(f.id),
            block_replication: Some(f.replication),
            blocksize: Some(f.block_size),
            modification_time: f.modified,
            access_time: f.accessed,
            children_num: Some(if f.dir() {
                self.children(p).count() as i32
            } else {
                0
            }),
            locations: (!f.dir() && locations).then(|| f.locations(&self.pool, 0, u64::MAX)),
            ..Default::default()
        })
    }
    pub fn children<'a>(&'a self, p: &'a str) -> impl Iterator<Item = &'a str> {
        let prefix = format!("{}/", p.trim_end_matches('/'));
        self.files
            .range(prefix.clone()..)
            .take_while(move |(k, _)| k.starts_with(&prefix))
            .map(|(k, _)| k.as_str())
            .filter(move |k| *k != p && parent(k) == p && name(k) != ".snapshot")
    }
    pub fn rename(&mut self, from: &str, to: &str, overwrite: bool, u: &str) -> Result<()> {
        self.write_parent(from, u)?;
        self.write_parent(to, u)?;
        require(!inside(to, from), INVALID, "destination in subtree")?;
        let src = self.inode(from)?;
        if let Some(target) = self.files.get(to) {
            require(
                !self.files.contains_key(&crate::snapshot::container(to)),
                IO,
                "destination is snapshottable",
            )?;
            require(
                overwrite && target.dir() == src.dir() && self.children(to).next().is_none(),
                EXISTS,
                to,
            )?;
            require(target.writer.is_none(), IO, "destination has a writer")?;
        }
        let keys: Vec<_> = self
            .files
            .keys()
            .filter(|k| inside(k, from))
            .cloned()
            .collect();
        for key in keys {
            let f = self.files.remove(&key).expect("selected inode");
            self.files.insert(format!("{to}{}", &key[from.len()..]), f);
        }
        self.touch(parent(from));
        self.touch(parent(to));
        Ok(())
    }
    pub fn summary(&self, p: &str) -> Result<ContentSummaryProto> {
        let f = self.inode(p)?;
        let mut out = ContentSummaryProto {
            quota: f.ns_limit,
            space_quota: f.space_limit,
            ..Default::default()
        };
        let mut space = std::collections::HashSet::new();
        for (k, i) in &self.files {
            if !inside(k, p) {
                continue;
            }
            for b in &i.blocks {
                if space.insert(b.id) {
                    out.space_consumed += b.len * u64::from(i.replication);
                }
            }
            if !p.split('/').any(|c| c == ".snapshot") && k.split('/').any(|c| c == ".snapshot") {
                continue;
            }
            if i.dir() {
                out.directory_count += 1;
            } else {
                out.file_count += 1;
                out.length += i.length();
            }
        }
        Ok(out)
    }
    pub fn check_quotas(&self) -> Result<()> {
        let mut affected = std::collections::BTreeSet::new();
        for changed in self.files.before().keys() {
            let mut p = changed.as_str();
            while affected.insert(p) && p != "/" {
                p = parent(p);
            }
        }
        for p in affected {
            let Some(i) = self.files.get(p) else {
                continue;
            };
            if p.split('/').any(|c| c == ".snapshot") {
                continue;
            }
            if i.ns_limit == u64::MAX && i.space_limit == u64::MAX {
                continue;
            }
            let x = self.summary(p)?;
            require(
                x.directory_count + x.file_count <= i.ns_limit,
                "org.apache.hadoop.hdfs.protocol.NSQuotaExceededException",
                p,
            )?;
            require(
                x.space_consumed <= i.space_limit,
                "org.apache.hadoop.hdfs.protocol.DSQuotaExceededException",
                p,
            )?;
        }
        Ok(())
    }
}
pub(crate) fn admin(u: &str) -> bool {
    matches!(u, "root" | "hdfs")
}

pub(crate) fn lease_key(user: &str, client: &str) -> String {
    format!("{user}\0{client}")
}
