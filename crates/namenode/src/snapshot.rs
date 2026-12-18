//! Read-only snapshots pin immutable block IDs. A snapshot duplicates inode metadata,
//! not block data. Retiring an inode must account for every retained snapshot.
use super::*;
use namespace::*;
use read::decode;
const LIMIT: u32 = 65536;
const SNAP_ERR: &str = "org.apache.hadoop.hdfs.protocol.SnapshotException";

pub(crate) fn container(root: &str) -> String {
    format!("{}/.snapshot", root.trim_end_matches('/'))
}
fn location(root: &str, label: &str) -> Result<String> {
    require(
        !label.is_empty() && !label.contains('/') && label != ".snapshot",
        INVALID,
        "invalid snapshot name",
    )?;
    read_path(&format!("{}/{label}", container(root)))
}
impl Namespace {
    fn snapshot_root(&self, s: &str, u: &str) -> Result<String> {
        let p = path(s)?;
        self.traverse(&p, u)?;
        let inode = self.inode(&p)?;
        require(inode.dir(), SNAP_ERR, "snapshot root must be a directory")?;
        require(
            inode.owner == u || admin(u),
            DENIED,
            "owner or administrator required",
        )?;
        Ok(p)
    }
    pub(crate) fn snapshot_query(&self, r: &Request, u: &str) -> Result<Option<Vec<u8>>> {
        let out = match r.method.as_str() {
            "getSnapshottableDirListing" => {
                decode::<GetSnapshottableDirListingRequestProto>(r)?;
                let mut roots = vec![];
                for k in self.files.keys().filter(|p| name(p) == ".snapshot") {
                    let root = parent(k);
                    if !admin(u) && self.inode(root)?.owner != u {
                        continue;
                    }
                    roots.push(SnapshottableDirectoryStatusProto {
                        dir_status: self.status(root, true, false).unwrap(),
                        snapshot_quota: LIMIT,
                        snapshot_number: self.children(k).count() as u32,
                        parent_fullpath: parent(root).as_bytes().to_vec(),
                    });
                }
                GetSnapshottableDirListingResponseProto {
                    snapshottable_dir_list: Some(SnapshottableDirectoryListingProto {
                        snapshottable_dir_listing: roots,
                    }),
                }
                .encode_to_vec()
            }
            "getSnapshotListing" => {
                let root = self.snapshot_root(
                    &decode::<GetSnapshotListingRequestProto>(r)?.snapshot_root,
                    u,
                )?;
                let dir = container(&root);
                require(
                    self.files.contains_key(&dir),
                    SNAP_ERR,
                    "snapshots disabled",
                )?;
                let mut list = vec![];
                for k in self.children(&dir) {
                    list.push(SnapshotStatusProto {
                        dir_status: self.status(k, true, false).unwrap(),
                        parent_fullpath: dir.as_bytes().to_vec(),
                        snapshot_id: self
                            .inode(k)?
                            .snapshot_id
                            .ok_or_else(|| anyhow!("missing snapshot id"))?,
                        is_deleted: false,
                    });
                }
                GetSnapshotListingResponseProto {
                    snapshot_list: Some(SnapshotListingProto {
                        snapshot_listing: list,
                    }),
                }
                .encode_to_vec()
            }
            _ => return Ok(None),
        };
        Ok(Some(out))
    }
    pub(crate) fn snapshot_apply(&mut self, r: &Request, u: &str) -> Result<Option<Vec<u8>>> {
        let out = match r.method.as_str() {
            "allowSnapshot" | "disallowSnapshot" => {
                require(admin(u), DENIED, "administrator required")?;
                let root =
                    self.snapshot_root(&decode::<AllowSnapshotRequestProto>(r)?.snapshot_root, u)?;
                let dir = container(&root);
                if r.method == "allowSnapshot" {
                    for p in self
                        .files
                        .keys()
                        .filter(|k| name(k) == ".snapshot" && **k != dir)
                    {
                        require(
                            !inside(parent(p), &root) && !inside(&root, parent(p)),
                            SNAP_ERR,
                            "nested snapshot roots unsupported",
                        )?;
                    }
                    if !self.files.contains_key(&dir) {
                        let mut virtual_dir = self.inode(&root)?.clone();
                        virtual_dir.id = self.alloc();
                        virtual_dir.mode = 0o555;
                        virtual_dir.xattrs.clear();
                        self.files.insert(dir, virtual_dir);
                    }
                } else {
                    require(
                        self.children(&dir).next().is_none(),
                        SNAP_ERR,
                        "directory still has snapshots",
                    )?;
                    self.files.remove(&dir);
                }
                vec![]
            }
            "createSnapshot" => {
                let q = decode::<CreateSnapshotRequestProto>(r)?;
                let root = self.snapshot_root(&q.snapshot_root, u)?;
                let dir = container(&root);
                require(
                    self.files.contains_key(&dir),
                    SNAP_ERR,
                    "snapshots disabled",
                )?;
                require(
                    self.children(&dir).count() < LIMIT as usize,
                    SNAP_ERR,
                    "snapshot limit reached",
                )?;
                let label = q
                    .snapshot_name
                    .filter(|x| !x.is_empty())
                    .unwrap_or_else(|| format!("s{}-{}", now(), self.serial));
                let dest = location(&root, &label)?;
                require(!self.files.contains_key(&dest), SNAP_ERR, "snapshot exists")?;
                let snapshot_id = u32::try_from(self.alloc())?;
                let mut copied = vec![];
                for (p, f) in &self.files {
                    if !inside(p, &root) || inside(p, &dir) {
                        continue;
                    }
                    require(
                        f.writer.is_none(),
                        UNSUPPORTED,
                        "snapshot of open files unsupported",
                    )?;
                    let mut entry = f.clone();
                    if p == &root {
                        entry.snapshot_id = Some(snapshot_id);
                    }
                    let target =
                        read_path(&format!("{dest}{}", &p[root.trim_end_matches('/').len()..]))?;
                    copied.push((target, entry));
                }
                self.files.extend(copied);
                self.touch(&dir);
                CreateSnapshotResponseProto {
                    snapshot_path: dest,
                }
                .encode_to_vec()
            }
            "renameSnapshot" => {
                let q = decode::<RenameSnapshotRequestProto>(r)?;
                let root = self.snapshot_root(&q.snapshot_root, u)?;
                let from = location(&root, &q.snapshot_old_name)?;
                let to = location(&root, &q.snapshot_new_name)?;
                require(
                    self.files.contains_key(&from) && !self.files.contains_key(&to),
                    SNAP_ERR,
                    "missing source or existing destination snapshot",
                )?;
                let keys: Vec<_> = self
                    .files
                    .keys()
                    .filter(|p| inside(p, &from))
                    .cloned()
                    .collect();
                for key in keys {
                    let dst = read_path(&format!("{to}{}", &key[from.len()..]))?;
                    let entry = self.files.remove(&key).unwrap();
                    self.files.insert(dst, entry);
                }
                self.touch(&container(&root));
                vec![]
            }
            "deleteSnapshot" => {
                let q = decode::<DeleteSnapshotRequestProto>(r)?;
                let root = self.snapshot_root(&q.snapshot_root, u)?;
                let selected = location(&root, &q.snapshot_name)?;
                require(
                    self.files.contains_key(&selected),
                    SNAP_ERR,
                    "no such snapshot",
                )?;
                self.files.retain(|k, _| !inside(k, &selected));
                self.touch(&container(&root));
                vec![]
            }
            _ => return Ok(None),
        };
        Ok(Some(out))
    }
}
