//! POSIX owner, named-user and unioned group ACLs using explicit scoped membership.
use crate::namespace::*;
use crate::*;
use serde::{Deserialize, Serialize};
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct Entry {
    pub scope: i32,
    pub kind: i32,
    pub name: Option<String>,
    pub permissions: u32,
}
impl Entry {
    fn key(&self) -> (i32, i32, Option<String>) {
        (self.scope, self.kind, self.name.clone())
    }
    fn proto(&self) -> AclEntryProto {
        AclEntryProto {
            scope: self.scope,
            r#type: self.kind,
            name: self.name.clone(),
            permissions: self.permissions as i32,
        }
    }
    fn from_proto(p: AclEntryProto) -> Result<Self> {
        require(
            (0..=1).contains(&p.scope)
                && (0..=3).contains(&p.r#type)
                && (0..=7).contains(&p.permissions),
            INVALID,
            "invalid ACL enum or permissions",
        )?;
        let name = p.name.filter(|n| !n.is_empty());
        if let Some(n) = &name {
            require(
                n.len() <= 255 && !n.contains(char::is_control) && !n.contains(':'),
                INVALID,
                "invalid ACL principal",
            )?;
            require(
                p.r#type == 0 || p.r#type == 1,
                INVALID,
                "only USER/GROUP ACL entries may have names",
            )?;
        }
        Ok(Self {
            scope: p.scope,
            kind: p.r#type,
            name,
            permissions: p.permissions as u32,
        })
    }
}
fn entry(scope: i32, kind: i32, permissions: u32) -> Entry {
    Entry {
        scope,
        kind,
        name: None,
        permissions,
    }
}
fn base(i: &Inode) -> Vec<Entry> {
    vec![
        entry(0, 0, (i.mode >> 6) & 7),
        entry(0, 1, (i.mode >> 3) & 7),
        entry(0, 3, i.mode & 7),
    ]
}
fn full(i: &Inode) -> Vec<Entry> {
    if i.acl.is_empty() {
        base(i)
    } else {
        let mut entries = i.acl.clone();
        let extended = entries.iter().any(|e| e.scope == 0 && e.kind == 2);
        for e in entries
            .iter_mut()
            .filter(|e| e.scope == 0 && e.name.is_none())
        {
            match e.kind {
                0 => e.permissions = (i.mode >> 6) & 7,
                1 if !extended => e.permissions = (i.mode >> 3) & 7,
                2 => e.permissions = (i.mode >> 3) & 7,
                3 => e.permissions = i.mode & 7,
                _ => {}
            }
        }
        entries
    }
}
fn parse(spec: Vec<AclEntryProto>) -> Result<Vec<Entry>> {
    require(spec.len() <= 64, INVALID, "too many ACL entries")?;
    let mut seen = std::collections::BTreeSet::new();
    let mut out = Vec::new();
    for p in spec {
        let e = Entry::from_proto(p)?;
        require(seen.insert(e.key()), INVALID, "duplicate ACL entry")?;
        out.push(e);
    }
    Ok(out)
}
fn normalize(mut entries: Vec<Entry>, inode: &Inode, recalculate: &[i32]) -> Result<Vec<Entry>> {
    require(
        inode.dir() || !entries.iter().any(|e| e.scope == 1),
        INVALID,
        "default ACLs require a directory",
    )?;
    for scope in 0..=1 {
        if scope == 1 && !entries.iter().any(|e| e.scope == 1) {
            continue;
        }
        for kind in [0, 1, 3] {
            if !entries
                .iter()
                .any(|e| e.scope == scope && e.kind == kind && e.name.is_none())
            {
                if scope == 0 {
                    return Err(RpcError::new(
                        INVALID,
                        "access ACL requires user::, group:: and other::",
                    )
                    .into());
                }
                let permission = entries
                    .iter()
                    .find(|e| e.scope == 0 && e.kind == kind && e.name.is_none())
                    .map_or(0, |e| e.permissions);
                entries.push(entry(scope, kind, permission));
            }
        }
        let extended = entries.iter().any(|e| e.scope == scope && e.name.is_some());
        let mask = entries.iter().position(|e| e.scope == scope && e.kind == 2);
        if (extended || mask.is_some()) && (mask.is_none() || recalculate.contains(&scope)) {
            let permission = entries
                .iter()
                .filter(|e| e.scope == scope && (e.kind == 1 || (e.kind == 0 && e.name.is_some())))
                .fold(0, |bits, e| bits | e.permissions);
            if let Some(index) = mask {
                entries[index].permissions = permission
            } else {
                entries.push(entry(scope, 2, permission));
            }
        }
        require(
            entries.iter().filter(|e| e.scope == scope).count() <= 32,
            INVALID,
            "at most 32 ACL entries per scope",
        )?;
    }
    entries.sort_by_key(Entry::key);
    Ok(entries)
}
fn install(inode: &mut Inode, entries: Vec<Entry>) {
    let perm = |kind| {
        entries
            .iter()
            .find(|e| e.scope == 0 && e.kind == kind && e.name.is_none())
            .map_or(0, |e| e.permissions)
    };
    let group = entries
        .iter()
        .find(|e| e.scope == 0 && e.kind == 2)
        .map_or_else(|| perm(1), |e| e.permissions);
    inode.mode = (inode.mode & 0o7000) | (perm(0) << 6) | (group << 3) | perm(3);
    inode.acl = if entries
        .iter()
        .any(|e| e.scope == 1 || e.name.is_some() || e.kind == 2)
    {
        entries
    } else {
        vec![]
    };
}
impl Inode {
    // The on-disk group bits encode the mask for an extended access ACL.
    // Reject incomplete/inconsistent metadata instead of expanding a mask.
    pub(crate) fn import_acl(&mut self, source: &[hadoop_fsimage::AclEntry]) -> Result<()> {
        if source.is_empty() {
            return Ok(());
        }
        let mut entries = parse(
            source
                .iter()
                .map(|e| AclEntryProto {
                    scope: e.scope,
                    r#type: e.kind,
                    name: e.name.clone(),
                    permissions: e.permissions as i32,
                })
                .collect(),
        )?;
        entries.sort_by_key(Entry::key);
        require(
            normalize(entries.clone(), self, &[])? == entries,
            INVALID,
            "incomplete imported ACL",
        )?;
        let mode = self.mode;
        install(self, entries);
        require(
            self.mode == mode,
            INVALID,
            "imported ACL and permission bits disagree",
        )?;
        Ok(())
    }
    pub(crate) fn acl_permitted(&self, user: &str, mask: u32) -> bool {
        if admin(user) {
            return true;
        }
        if self.owner == user {
            return (self.mode >> 6) & mask == mask;
        }
        if let Some(e) = self
            .acl
            .iter()
            .find(|e| e.scope == 0 && e.kind == 0 && e.name.as_deref() == Some(user))
        {
            return (e.permissions & ((self.mode >> 3) & 7)) & mask == mask;
        }
        let mut matched = false;
        let mut permissions = 0;
        if crate::groups::is_member(user, &self.group) {
            matched = true;
            permissions |= self
                .acl
                .iter()
                .find(|e| e.scope == 0 && e.kind == 1 && e.name.is_none())
                .map_or((self.mode >> 3) & 7, |e| e.permissions);
        }
        for e in self
            .acl
            .iter()
            .filter(|e| e.scope == 0 && e.kind == 1 && e.name.is_some())
        {
            if crate::groups::is_member(user, e.name.as_deref().unwrap_or("")) {
                matched = true;
                permissions |= e.permissions;
            }
        }
        if matched {
            return (permissions & ((self.mode >> 3) & 7)) & mask == mask;
        }
        self.mode & mask == mask
    }
    pub(crate) fn inherit_acl(&mut self, parent: &Inode) {
        self.group.clone_from(&parent.group);
        let defaults: Vec<_> = parent
            .acl
            .iter()
            .filter(|e| e.scope == 1)
            .cloned()
            .collect();
        if defaults.is_empty() {
            return;
        }
        let mode = self.mode;
        let extended = defaults.iter().any(|e| e.kind == 2);
        let mut access: Vec<_> = defaults
            .iter()
            .cloned()
            .map(|mut e| {
                e.scope = 0;
                if e.name.is_none() {
                    match e.kind {
                        0 => e.permissions &= (mode >> 6) & 7,
                        1 if !extended => e.permissions &= (mode >> 3) & 7,
                        2 => e.permissions &= (mode >> 3) & 7,
                        3 => e.permissions &= mode & 7,
                        _ => {}
                    }
                }
                e
            })
            .collect();
        if self.dir() {
            access.extend(defaults)
        }
        install(self, access);
    }
}
impl Namespace {
    pub(crate) fn acl_query(&self, r: &Request, u: &str) -> Result<Option<Vec<u8>>> {
        if r.method != "getAclStatus" {
            return Ok(None);
        }
        let q = read::decode::<GetAclStatusRequestProto>(r)?;
        let p = read_path(&q.src)?;
        self.traverse(&p, u)?;
        let i = self.inode(&p)?;
        let extended = i
            .acl
            .iter()
            .any(|e| e.scope == 0 && (e.name.is_some() || e.kind == 2));
        let entries = i
            .acl
            .iter()
            .filter(|e| {
                e.scope == 1 || (extended && e.scope == 0 && (e.name.is_some() || e.kind == 1))
            })
            .map(Entry::proto)
            .collect();
        Ok(Some(
            GetAclStatusResponseProto {
                result: AclStatusProto {
                    owner: i.owner.clone(),
                    group: i.group.clone(),
                    sticky: i.mode & 0o1000 != 0,
                    entries,
                    permission: Some(FsPermissionProto { perm: i.mode }),
                },
            }
            .encode_to_vec(),
        ))
    }
    pub(crate) fn acl_apply(&mut self, r: &Request, u: &str) -> Result<Option<Vec<u8>>> {
        let (src, spec) = match r.method.as_str() {
            "setAcl" => {
                let q = read::decode::<SetAclRequestProto>(r)?;
                (q.src, Some(q.acl_spec))
            }
            "modifyAclEntries" => {
                let q = read::decode::<ModifyAclEntriesRequestProto>(r)?;
                (q.src, Some(q.acl_spec))
            }
            "removeAclEntries" => {
                let q = read::decode::<RemoveAclEntriesRequestProto>(r)?;
                (q.src, Some(q.acl_spec))
            }
            "removeAcl" => (read::decode::<RemoveAclRequestProto>(r)?.src, None),
            "removeDefaultAcl" => (read::decode::<RemoveDefaultAclRequestProto>(r)?.src, None),
            _ => return Ok(None),
        };
        require(
            !self.safe,
            "org.apache.hadoop.hdfs.server.namenode.SafeModeException",
            "safe mode",
        )?;
        let p = path(&src)?;
        self.traverse(&p, u)?;
        let inode = self.inode(&p)?;
        require(
            inode.owner == u || admin(u),
            DENIED,
            "only the owner or administrator may change ACLs",
        )?;
        let spec = parse(spec.unwrap_or_default())?;
        let mut entries = full(inode);
        let mut recalc = vec![];
        match r.method.as_str() {
            "setAcl" => {
                entries = if spec.is_empty() {
                    full(inode)
                        .into_iter()
                        .filter(|e| e.scope == 0 && e.name.is_none() && e.kind != 2)
                        .collect()
                } else if spec.iter().all(|e| e.scope == 1) {
                    let mut e = base(inode);
                    e.extend(spec);
                    e
                } else {
                    spec
                };
            }
            "modifyAclEntries" => {
                for e in &spec {
                    entries.retain(|old| old.key() != e.key());
                    entries.push(e.clone());
                }
                for scope in 0..=1 {
                    if spec.iter().any(|e| e.scope == scope)
                        && !spec.iter().any(|e| e.scope == scope && e.kind == 2)
                    {
                        recalc.push(scope)
                    }
                }
            }
            "removeAclEntries" => {
                for e in &spec {
                    require(
                        e.name.is_some() || e.kind == 2,
                        INVALID,
                        "cannot remove required user::, group:: or other:: entries",
                    )?;
                    entries.retain(|old| old.key() != e.key());
                }
                for scope in 0..=1 {
                    if spec.iter().any(|e| e.scope == scope && e.kind == 2) {
                        require(
                            !entries.iter().any(|e| e.scope == scope && e.name.is_some()),
                            INVALID,
                            "cannot remove a mask while named entries remain",
                        )?;
                    } else if spec.iter().any(|e| e.scope == scope) {
                        recalc.push(scope)
                    }
                }
            }
            "removeDefaultAcl" => entries.retain(|e| e.scope == 0),
            "removeAcl" => {
                entries.retain(|e| e.scope == 0 && e.name.is_none() && e.kind != 2);
            }
            _ => unreachable!(),
        }
        let normalized = normalize(entries, inode, &recalc)?;
        let inode = self.files.get_mut(&p).expect("checked inode");
        install(inode, normalized);
        inode.modified = now();
        let response = match r.method.as_str() {
            "setAcl" => SetAclResponseProto {}.encode_to_vec(),
            "modifyAclEntries" => ModifyAclEntriesResponseProto {}.encode_to_vec(),
            "removeAclEntries" => RemoveAclEntriesResponseProto {}.encode_to_vec(),
            "removeDefaultAcl" => RemoveDefaultAclResponseProto {}.encode_to_vec(),
            "removeAcl" => RemoveAclResponseProto {}.encode_to_vec(),
            _ => unreachable!(),
        };
        Ok(Some(response))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn request<M: Message>(method: &str, q: M) -> Request {
        Request {
            protocol: CLIENT_PROTOCOL.into(),
            protocol_version: 1,
            method: method.into(),
            user: Some("hdfs".into()),
            real_user: None,
            client_id: vec![1; 16],
            call_id: 0,
            retry_count: -1,
            message: q.encode_to_vec(),
        }
    }
    fn spec(s: &str) -> Vec<AclEntryProto> {
        hadoop_client::acl::parse_acl_spec(s, true).unwrap()
    }
    fn apply(n: &mut Namespace, method: &str, s: &str) {
        n.acl_apply(
            &request(
                method,
                SetAclRequestProto {
                    src: "/dir".into(),
                    acl_spec: spec(s),
                },
            ),
            "hdfs",
        )
        .unwrap();
    }
    fn namespace() -> Namespace {
        let mut n = Namespace::fresh();
        n.mkdirs("/dir", "hdfs", 0o750, true).unwrap();
        n
    }
    #[test]
    fn named_user_mask_denial_and_chmod_compatibility() {
        let mut n = namespace();
        apply(&mut n, "setAcl", "u::rwx,u:alice:rwx,g::r--,m::r-x,o::r--");
        let i = n.files.get_mut("/dir").unwrap();
        assert!(i.acl_permitted("alice", 5));
        assert!(!i.acl_permitted("alice", 2));
        assert!(i.acl_permitted("stranger", 4));
        assert!(!i.acl_permitted("stranger", 1));
        i.mode = (i.mode & !0o070) | 0o040;
        assert!(i.acl_permitted("alice", 4));
        assert!(!i.acl_permitted("alice", 1));
        assert!(i.acl_permitted("hdfs", 7));
        apply(&mut n, "modifyAclEntries", "u:alice:---");
        assert!(!n.files["/dir"].acl_permitted("alice", 4)); // A named match never falls through to other::r--.
        let body = n
            .acl_query(
                &request(
                    "getAclStatus",
                    GetAclStatusRequestProto { src: "/dir".into() },
                ),
                "stranger",
            )
            .unwrap()
            .unwrap();
        let result = GetAclStatusResponseProto::decode(&*body).unwrap().result;
        assert!(
            result
                .entries
                .iter()
                .any(|e| e.name.as_deref() == Some("alice"))
        );
        assert!(
            !result
                .entries
                .iter()
                .any(|e| e.scope == 0 && (e.r#type == 2 || e.r#type == 3))
        );
    }
    #[test]
    fn explicit_groups_union_mask_and_precedence() {
        let groups = crate::groups::Groups::from_map(std::collections::BTreeMap::from([
            ("alice".into(), vec!["staff".into(), "ops".into()]),
            ("bob".into(), vec!["staff".into()]),
            ("carol".into(), vec!["owners".into()]),
        ]))
        .unwrap();
        let mut n = namespace();
        n.files.get_mut("/dir").unwrap().group = "owners".into();
        apply(
            &mut n,
            "setAcl",
            "u::rwx,g::r--,g:staff:r--,g:ops:-w-,m::rw-,o::rwx",
        );
        let i = &n.files["/dir"];
        groups.with_user("alice", || {
            assert!(i.acl_permitted("alice", 6));
            assert!(!i.acl_permitted("alice", 1));
        });
        groups.with_user("bob", || {
            assert!(i.acl_permitted("bob", 4));
            assert!(!i.acl_permitted("bob", 2));
            assert!(!i.acl_permitted("bob", 1));
        });
        groups.with_user("carol", || {
            assert!(i.acl_permitted("carol", 4));
            assert!(!i.acl_permitted("carol", 2));
        });
        groups.with_user("unknown", || assert!(i.acl_permitted("unknown", 7)));
        // A named user takes precedence even when group union grants write.
        apply(&mut n, "modifyAclEntries", "u:alice:---");
        groups.with_user("alice", || {
            assert!(!n.files["/dir"].acl_permitted("alice", 4))
        });
        // chmod changes the effective mask, preserving named group entries.
        n.files.get_mut("/dir").unwrap().mode = 0o707;
        groups.with_user("bob", || assert!(!n.files["/dir"].acl_permitted("bob", 4)));
    }
    #[test]
    fn ordinary_mode_groups_and_default_named_group_inheritance() {
        let groups = crate::groups::Groups::from_map(std::collections::BTreeMap::from([(
            "alice".into(),
            vec!["staff".into()],
        )]))
        .unwrap();
        let mut n = namespace();
        let inode = n.files.get_mut("/dir").unwrap();
        inode.group = "staff".into();
        inode.mode = 0o740;
        groups.with_user("alice", || {
            assert!(n.files["/dir"].acl_permitted("alice", 4))
        });
        assert!(!n.files["/dir"].acl_permitted("alice", 4));
        apply(
            &mut n,
            "modifyAclEntries",
            "d:u::rwx,d:g::---,d:g:staff:rwx,d:m::rwx,d:o::---",
        );
        let mut file = Inode::new(40, "bob", 0o640);
        file.replication = 1;
        file.inherit_acl(&n.files["/dir"]);
        groups.with_user("alice", || {
            assert!(file.acl_permitted("alice", 4));
            assert!(!file.acl_permitted("alice", 2));
        });
        assert!(!file.acl_permitted("alice", 4));
    }
    #[test]
    fn default_acl_inherits_to_files_and_directories_with_create_mode() {
        let mut n = namespace();
        apply(
            &mut n,
            "modifyAclEntries",
            "d:u::rwx,d:u:alice:rwx,d:g::r-x,d:o::---",
        );
        let parent = &n.files["/dir"];
        let mut file = Inode::new(9, "bob", 0o640);
        file.replication = 1;
        file.inherit_acl(parent);
        assert_eq!(file.mode, 0o640);
        assert!(file.acl_permitted("alice", 4));
        assert!(!file.acl_permitted("alice", 2));
        assert!(!file.acl.iter().any(|e| e.scope == 1));
        let mut dir = Inode::new(10, "bob", 0o750);
        dir.inherit_acl(parent);
        assert!(
            dir.acl
                .iter()
                .any(|e| e.scope == 1 && e.name.as_deref() == Some("alice"))
        );
        assert!(dir.acl_permitted("alice", 5));
        assert!(!dir.acl_permitted("alice", 2));
        assert!(!dir.acl_permitted("supergroup", 4));
    }
    #[test]
    fn remove_entries_defaults_and_acl_restore_group_permissions() {
        let mut n = namespace();
        apply(
            &mut n,
            "setAcl",
            "u::rwx,u:alice:rwx,g::r--,m::rwx,o::---,d:u:bob:r-x",
        );
        assert_eq!(n.files["/dir"].mode, 0o770);
        n.acl_apply(
            &request(
                "removeDefaultAcl",
                RemoveDefaultAclRequestProto { src: "/dir".into() },
            ),
            "hdfs",
        )
        .unwrap();
        assert!(!n.files["/dir"].acl.iter().any(|e| e.scope == 1));
        n.acl_apply(
            &request(
                "removeAclEntries",
                RemoveAclEntriesRequestProto {
                    src: "/dir".into(),
                    acl_spec: hadoop_client::acl::parse_acl_spec("u:alice", false).unwrap(),
                },
            ),
            "hdfs",
        )
        .unwrap();
        assert!(!n.files["/dir"].acl.iter().any(|e| e.name.is_some()));
        n.acl_apply(
            &request("removeAcl", RemoveAclRequestProto { src: "/dir".into() }),
            "hdfs",
        )
        .unwrap();
        assert!(n.files["/dir"].acl.is_empty());
        assert_eq!(n.files["/dir"].mode, 0o740);
    }
    #[test]
    fn invalid_acl_is_atomic() {
        let mut n = namespace();
        let before = serde_json::to_vec(&n).unwrap();
        for entries in [spec("u:alice:rwx"), spec("u::rwx,u::rwx,g::r--,o::---")] {
            assert!(
                n.acl_apply(
                    &request(
                        "setAcl",
                        SetAclRequestProto {
                            src: "/dir".into(),
                            acl_spec: entries
                        }
                    ),
                    "hdfs"
                )
                .is_err()
            );
            assert_eq!(serde_json::to_vec(&n).unwrap(), before);
        }
        assert!(
            n.acl_apply(
                &request(
                    "modifyAclEntries",
                    ModifyAclEntriesRequestProto {
                        src: "/dir".into(),
                        acl_spec: spec("u:alice:rwx")
                    }
                ),
                "alice"
            )
            .is_err()
        );
        n.safe = true;
        assert!(
            n.acl_apply(
                &request("removeAcl", RemoveAclRequestProto { src: "/dir".into() }),
                "hdfs"
            )
            .is_err()
        );
    }
    #[test]
    fn sdk_tcp_acl_roundtrip_and_persistence() {
        let dir = tempfile::tempdir().unwrap();
        let nn =
            Arc::new(NameNode::open(dir.path(), vec!["127.0.0.1:9866".parse().unwrap()]).unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let other = Arc::clone(&nn);
        let worker = std::thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            hadoop_ipc::serve_connection(stream, &Default::default(), |r| other.handle(r)).unwrap();
        });
        let mut client = hadoop_client::HdfsClient::connect(addr, "hdfs").unwrap();
        client.mkdirs("/acl", true).unwrap();
        client
            .set_acl("/acl", spec("u::rwx,u:alice:r-x,g::r--,o::---"))
            .unwrap();
        let status = client.get_acl_status("/acl").unwrap();
        assert!(
            status
                .entries
                .iter()
                .any(|e| e.name.as_deref() == Some("alice"))
        );
        client
            .modify_acl_entries("/acl", spec("u:bob:rw-"))
            .unwrap();
        client
            .remove_acl_entries(
                "/acl",
                hadoop_client::acl::parse_acl_spec("u:bob", false).unwrap(),
            )
            .unwrap();
        drop(client);
        worker.join().unwrap();
        drop(nn);
        let reopened = NameNode::open(dir.path(), vec!["127.0.0.1:9866".parse().unwrap()]).unwrap();
        assert!(reopened.state.lock().unwrap().files["/acl"].acl_permitted("alice", 5));
    }
}
