//! Strict offline migration of the supported Hadoop 3.5.0 metadata subset.
use hadoop_fsimage::Entry;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::Write,
    path::{Path, PathBuf},
};
pub mod edits;
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("migration: {0}")]
    Invalid(String),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Image(#[from] hadoop_fsimage::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}
pub type Result<T> = std::result::Result<T, Error>;
pub(crate) fn require(ok: bool, message: &str) -> Result<()> {
    if ok {
        Ok(())
    } else {
        Err(Error::Invalid(message.into()))
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct StorageIdentity {
    pub cluster_id: String,
    pub namespace_id: u32,
    pub block_pool_id: String,
    pub layout_version: i32,
    pub creation_time: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Provenance {
    pub name: String,
    pub sha256: String,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct MigrationSnapshot {
    pub format_version: u32,
    pub identity: StorageIdentity,
    pub transaction_id: u64,
    pub last_inode_id: u64,
    pub last_allocated_block_id: u64,
    pub last_allocated_striped_block_id: u64,
    pub generation_stamp_v1: u64,
    pub generation_stamp_v2: u64,
    pub generation_stamp_v1_limit: u64,
    pub entries: Vec<Entry>,
    pub provenance: Vec<Provenance>,
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
fn source(path: &Path, bytes: &[u8]) -> Provenance {
    Provenance {
        name: path
            .file_name()
            .unwrap_or_default()
            .to_string_lossy()
            .into(),
        sha256: hex(&Sha256::digest(bytes)),
    }
}
pub fn migrate(
    image_path: impl AsRef<Path>,
    version_path: impl AsRef<Path>,
    edit_paths: &[PathBuf],
) -> Result<MigrationSnapshot> {
    let image_path = image_path.as_ref();
    let version_path = version_path.as_ref();
    let bytes = bounded_read(image_path)?;
    let mut checksum_name = image_path.as_os_str().to_os_string();
    checksum_name.push(".md5");
    let checksum_path = PathBuf::from(checksum_name);
    let checksum = std::fs::read(&checksum_path)?;
    let line = std::str::from_utf8(&checksum)
        .map_err(|_| Error::Invalid("invalid image MD5 file".into()))?
        .trim();
    let (digest, name) = line
        .split_once(" *")
        .ok_or_else(|| Error::Invalid("invalid Hadoop image MD5 format".into()))?;
    require(
        digest.len() == 32
            && digest.bytes().all(|c| c.is_ascii_hexdigit())
            && image_path
                .file_name()
                .is_some_and(|n| n.to_str() == Some(name)),
        "image MD5 filename/digest mismatch",
    )?;
    require(
        digest.eq_ignore_ascii_case(&hex(&md5::Md5::digest(&bytes))),
        "FSImage MD5 checksum mismatch",
    )?;
    let image = hadoop_fsimage::Image::parse_for_migration(&bytes)?;
    let version = std::fs::read(version_path)?;
    let identity = parse_version(&version)?;
    require(
        image.namespace_id == Some(identity.namespace_id),
        "VERSION/image namespace mismatch",
    )?;
    let transaction_id = image
        .transaction_id
        .ok_or_else(|| Error::Invalid("missing image txid".into()))?;
    let mut snapshot = MigrationSnapshot {
        format_version: 1,
        identity,
        transaction_id,
        last_inode_id: image.last_inode_id,
        last_allocated_block_id: image.last_allocated_block_id,
        last_allocated_striped_block_id: image.last_allocated_striped_block_id,
        generation_stamp_v1: image.generation_stamp_v1,
        generation_stamp_v2: image.generation_stamp_v2,
        generation_stamp_v1_limit: image.generation_stamp_v1_limit,
        entries: image.entries,
        provenance: vec![
            source(image_path, &bytes),
            source(&checksum_path, &checksum),
            source(version_path, &version),
        ],
    };
    edits::replay(&mut snapshot, edit_paths)?;
    snapshot.validate()?;
    Ok(snapshot)
}
fn bounded_read(path: &Path) -> Result<Vec<u8>> {
    require(
        std::fs::metadata(path)?.len() <= 512 * 1024 * 1024,
        "input exceeds 512 MiB",
    )?;
    Ok(std::fs::read(path)?)
}
pub fn parse_version(bytes: &[u8]) -> Result<StorageIdentity> {
    let text = std::str::from_utf8(bytes)
        .map_err(|_| Error::Invalid("VERSION must be UTF-8/ASCII".into()))?;
    let mut values = BTreeMap::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with(['#', '!']) {
            continue;
        }
        require(
            !line.contains('\\'),
            "escaped VERSION properties unsupported",
        )?;
        let (key, value) = line
            .split_once('=')
            .or_else(|| line.split_once(':'))
            .ok_or_else(|| Error::Invalid("invalid VERSION property".into()))?;
        require(
            [
                "clusterID",
                "namespaceID",
                "blockpoolID",
                "layoutVersion",
                "cTime",
                "storageType",
            ]
            .contains(&key.trim()),
            "unknown VERSION property",
        )?;
        require(
            values.insert(key.trim(), value.trim()).is_none(),
            "duplicate VERSION property",
        )?;
    }
    let get = |key| {
        values
            .get(key)
            .copied()
            .ok_or_else(|| Error::Invalid(format!("missing VERSION {key}")))
    };
    require(
        get("storageType")? == "NAME_NODE",
        "VERSION is not NameNode storage",
    )?;
    require(
        get("layoutVersion")? == "-67",
        "only Hadoop 3.5 layout -67 supported",
    )?;
    let identity = StorageIdentity {
        cluster_id: get("clusterID")?.into(),
        namespace_id: get("namespaceID")?
            .parse()
            .map_err(|_| Error::Invalid("invalid namespace ID".into()))?,
        block_pool_id: get("blockpoolID")?.into(),
        layout_version: -67,
        creation_time: get("cTime")?
            .parse()
            .map_err(|_| Error::Invalid("invalid creation time".into()))?,
    };
    require(
        !identity.cluster_id.is_empty() && !identity.block_pool_id.is_empty(),
        "empty storage identity",
    )?;
    Ok(identity)
}
impl MigrationSnapshot {
    pub fn validate(&self) -> Result<()> {
        require(
            !self.identity.cluster_id.is_empty() && !self.identity.block_pool_id.is_empty(),
            "empty migration identity",
        )?;
        require(
            self.format_version == 1 && self.identity.layout_version == -67,
            "unknown migration format/layout",
        )?;
        require(
            self.last_inode_id <= i64::MAX as u64
                && self.last_allocated_block_id <= i64::MAX as u64
                && self.generation_stamp_v1 <= i64::MAX as u64
                && self.generation_stamp_v2 <= i64::MAX as u64,
            "allocator/generation counter outside supported signed range",
        )?;
        let paths: BTreeMap<_, _> = self.entries.iter().map(|e| (e.path.as_str(), e)).collect();
        require(
            paths.len() == self.entries.len()
                && paths
                    .get("/")
                    .is_some_and(|e| e.kind == "directory" && e.id == 16385),
            "duplicate paths or missing root",
        )?;
        let mut ids = BTreeSet::new();
        let mut blocks = BTreeSet::new();
        for entry in &self.entries {
            validate_path(&entry.path)?;
            require(
                ids.insert(entry.id) && entry.id <= self.last_inode_id,
                "duplicate/unallocated inode ID",
            )?;
            if entry.path != "/" {
                require(
                    paths
                        .get(parent(&entry.path))
                        .is_some_and(|p| p.kind == "directory"),
                    "missing/non-directory parent",
                )?;
            }
            let mode = u16::from_str_radix(&entry.mode, 8)
                .map_err(|_| Error::Invalid("invalid mode".into()))?;
            hadoop_fsimage::reader::validate_acl(&entry.acl, mode, entry.kind == "directory")?;
            hadoop_fsimage::reader::validate_xattrs(&entry.xattrs)?;
            require(
                mode & !0o7777 == 0 && !entry.owner.is_empty() && !entry.group.is_empty(),
                "invalid permissions/owner",
            )?;
            require(
                ["directory", "file", "symlink"].contains(&entry.kind.as_str()),
                "unknown inode kind",
            )?;
            let mut total = 0u64;
            for block in &entry.blocks {
                require(blocks.insert(block.id), "duplicate block ownership")?;
                require(
                    block.id <= self.last_allocated_block_id
                        && block.generation_stamp
                            <= self.generation_stamp_v1.max(self.generation_stamp_v2),
                    "block exceeds allocator/generation watermark",
                )?;
                total = total
                    .checked_add(block.bytes)
                    .ok_or_else(|| Error::Invalid("file size overflow".into()))?;
            }
            require(total == entry.size, "file size differs from blocks")?;
            if entry.kind == "file" {
                require(
                    entry.replication.is_some_and(|r| (1..=32767).contains(&r)),
                    "invalid replication",
                )?;
                require(
                    entry
                        .preferred_block_size
                        .is_some_and(|n| n > 0 && n <= i64::MAX as u64),
                    "invalid preferred block size",
                )?;
            } else {
                require(
                    entry.blocks.is_empty() && entry.replication.is_none(),
                    "non-file has block metadata",
                )?;
            }
            require(
                (entry.kind == "symlink") == entry.symlink_target.is_some(),
                "invalid symlink payload",
            )?;
            if let Some(target) = &entry.symlink_target {
                require(
                    !target.is_empty() && !target.contains('\0'),
                    "invalid symlink target",
                )?;
            }
        }
        Ok(())
    }
    pub fn save(&self, path: impl AsRef<Path>) -> Result<()> {
        self.validate()?;
        let path = path.as_ref();
        require(!path.exists(), "migration output already exists")?;
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let mut random = [0; 16];
        getrandom::fill(&mut random).map_err(|e| Error::Invalid(e.to_string()))?;
        let temporary = parent.join(format!(".migration-{}.tmp", hex(&random)));
        let body = serde_json::to_vec(self)?;
        require(
            body.len() <= 512 * 1024 * 1024 - 40,
            "migration artifact exceeds 512 MiB",
        )?;
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)?;
        let result = (|| -> Result<()> {
            file.write_all(b"HRMIG001")?;
            file.write_all(&Sha256::digest(&body))?;
            file.write_all(&body)?;
            file.sync_all()?;
            // hard_link publishes a fully durable inode without overwriting a racing output.
            std::fs::hard_link(&temporary, path)?;
            #[cfg(unix)]
            std::fs::File::open(parent)?.sync_all()?;
            Ok(())
        })();
        drop(file);
        let _ = std::fs::remove_file(&temporary);
        result
    }
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let bytes = bounded_read(path.as_ref())?;
        require(
            bytes.len() > 40 && bytes.starts_with(b"HRMIG001"),
            "unknown/truncated migration artifact",
        )?;
        require(
            bytes[8..40] == Sha256::digest(&bytes[40..])[..],
            "migration checksum mismatch",
        )?;
        let snapshot: Self = serde_json::from_slice(&bytes[40..])?;
        snapshot.validate()?;
        Ok(snapshot)
    }
}
pub(crate) fn parent(path: &str) -> &str {
    path.rsplit_once('/')
        .map(|(p, _)| if p.is_empty() { "/" } else { p })
        .unwrap_or("/")
}
pub(crate) fn validate_path(path: &str) -> Result<()> {
    require(
        path.starts_with('/') && path.len() <= 8000 && !path.contains(['\0', ':']),
        "invalid path",
    )?;
    if path != "/" {
        require(
            !path.ends_with('/')
                && path[1..].split('/').all(|p| {
                    !p.is_empty() && p != "." && p != ".." && p != ".snapshot" && p.len() <= 255
                }),
            "invalid/noncanonical component",
        )?;
    }
    Ok(())
}
