use crate::{fs, hdfs};
use prost::Message;
use serde::{Deserialize, Serialize};
use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
    io::Read,
    path::Path,
};
const MAX_UNCOMPRESSED_BYTES: usize = 512 * 1024 * 1024;
fn decompress(data: &[u8], codec: &str, remaining: usize) -> Result<Vec<u8>> {
    fn read<R: Read>(decoder: &mut R, remaining: usize) -> Result<Vec<u8>> {
        let mut result = Vec::with_capacity(remaining.min(64 * 1024));
        let mut chunk = [0u8; 64 * 1024];
        loop {
            let allowed = (remaining - result.len() + 1).min(chunk.len());
            let count = decoder.read(&mut chunk[..allowed])?;
            if count == 0 {
                break;
            }
            check(
                count <= remaining - result.len(),
                "FSImage decompressed size limit exceeded",
            )?;
            // Check before appending: an overflowing byte must not trigger a
            // giant extra Vec allocation just to discover a decompression bomb.
            result.extend_from_slice(&chunk[..count]);
        }
        Ok(result)
    }
    match codec {
        "org.apache.hadoop.io.compress.GzipCodec" => {
            let mut decoder = flate2::bufread::GzDecoder::new(data);
            let result = read(&mut decoder, remaining)?;
            check(
                decoder.get_ref().is_empty(),
                "trailing/concatenated gzip section stream",
            )?;
            Ok(result)
        }
        "org.apache.hadoop.io.compress.DefaultCodec" => {
            let mut decoder = flate2::bufread::ZlibDecoder::new(data);
            let result = read(&mut decoder, remaining)?;
            check(
                decoder.get_ref().is_empty(),
                "trailing/concatenated zlib section stream",
            )?;
            Ok(result)
        }
        _ => Err(Error::Invalid(
            "unsupported FSImage compression codec".into(),
        )),
    }
}
fn default_ec_registry(policies: &[hdfs::ErasureCodingPolicyProto]) -> Result<()> {
    if policies.is_empty() {
        return Ok(());
    }
    check(
        policies.len() == 5,
        "nondefault/incomplete EC registry unsupported",
    )?;
    let mut ids = BTreeSet::new();
    for policy in policies {
        check(ids.insert(policy.id), "duplicate EC policy ID")?;
        let (name, codec, data, parity) = match policy.id {
            1 => ("RS-6-3-1024k", "rs", 6, 3),
            2 => ("RS-3-2-1024k", "rs", 3, 2),
            3 => ("RS-LEGACY-6-3-1024k", "rs-legacy", 6, 3),
            4 => ("XOR-2-1-1024k", "xor", 2, 1),
            5 => ("RS-10-4-1024k", "rs", 10, 4),
            _ => return Err(Error::Invalid("custom EC policy unsupported".into())),
        };
        // Hadoop PBHelperClient can encode built-ins by ID only. If the schema
        // is expanded, every supplied field must still match the built-in.
        check(
            policy.name.as_deref().is_none_or(|n| n == name)
                && policy.cell_size.is_none_or(|n| n == 1024 * 1024),
            "nondefault EC policy definition",
        )?;
        if let Some(schema) = &policy.schema {
            check(
                schema.codec_name == codec
                    && schema.data_units == data
                    && schema.parity_units == parity
                    && schema.options.is_empty(),
                "nondefault EC schema unsupported",
            )?;
        }
        let state = required(policy.state, "persisted EC policy state")?;
        // Persisted built-ins start disabled; the default policy is enabled at
        // runtime by configuration. Explicitly enabling that same policy is safe.
        check(
            state == 1 || (policy.id == 1 && state == 2),
            "nondefault EC policy state unsupported",
        )?;
    }
    Ok(())
}
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("fsimage: {0}")]
    Invalid(String),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Proto(#[from] prost::DecodeError),
}
pub type Result<T> = std::result::Result<T, Error>;
fn check(ok: bool, msg: &str) -> Result<()> {
    if ok {
        Ok(())
    } else {
        Err(Error::Invalid(msg.into()))
    }
}
fn required<T>(v: Option<T>, name: &str) -> Result<T> {
    v.ok_or_else(|| Error::Invalid(format!("missing {name}")))
}
fn message<M: Message + Default + prost::Name>(input: &mut &[u8]) -> Result<M> {
    let length = prost::decode_length_delimiter(&mut *input)?;
    check(
        length <= 64 * 1024 * 1024 && length <= input.len(),
        "invalid delimited message length",
    )?;
    let (bytes, rest) = input.split_at(length);
    *input = rest;
    static POOL: std::sync::OnceLock<prost_reflect::DescriptorPool> = std::sync::OnceLock::new();
    let pool = POOL.get_or_init(|| {
        prost_reflect::DescriptorPool::decode(
            include_bytes!(concat!(env!("OUT_DIR"), "/fsimage-descriptor.bin")).as_slice(),
        )
        .expect("compiled fsimage schema")
    });
    let descriptor = pool
        .get_message_by_name(&M::full_name())
        .ok_or_else(|| Error::Invalid("missing embedded descriptor".into()))?;
    let dynamic = prost_reflect::DynamicMessage::decode(descriptor, bytes)?;
    validate_message(&dynamic, 0)?;
    Ok(M::decode(bytes)?)
}
fn validate_message(message: &prost_reflect::DynamicMessage, depth: usize) -> Result<()> {
    use prost_reflect::ReflectMessage;
    check(depth < 128, "protobuf recursion limit")?;
    check(
        message.unknown_fields().next().is_none(),
        "unknown protobuf fields unsupported",
    )?;
    for field in message.descriptor().fields() {
        if field.cardinality() == prost_reflect::Cardinality::Required {
            check(message.has_field(&field), "required protobuf field missing")?;
        }
    }
    fn value(item: &prost_reflect::Value, depth: usize) -> Result<()> {
        match item {
            prost_reflect::Value::Message(m) => validate_message(m, depth + 1),
            prost_reflect::Value::List(values) => {
                for v in values {
                    value(v, depth)?;
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }
    for (_, v) in message.fields() {
        value(v, depth)?;
    }
    Ok(())
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Block {
    pub id: u64,
    pub generation_stamp: u64,
    pub bytes: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Entry {
    pub id: u64,
    pub path: String,
    pub kind: String,
    pub owner: String,
    pub group: String,
    pub mode: String,
    pub replication: Option<u32>,
    pub size: u64,
    pub modification_time: Option<u64>,
    pub access_time: Option<u64>,
    pub preferred_block_size: Option<u64>,
    pub blocks: Vec<Block>,
    pub symlink_target: Option<String>,
    #[serde(default)]
    pub acl: Vec<AclEntry>,
    #[serde(default)]
    pub xattrs: BTreeMap<String, Vec<u8>>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AclEntry {
    pub scope: i32,
    pub kind: i32,
    pub name: Option<String>,
    pub permissions: u32,
}
/// Validate a full logical ACL without recalculating its potentially restrictive mask.
pub fn validate_acl(acl: &[AclEntry], mode: u16, directory: bool) -> Result<()> {
    if acl.is_empty() {
        return Ok(());
    }
    check(acl.len() <= 64, "too many ACL entries")?;
    let mut seen = BTreeSet::new();
    for e in acl {
        check(
            (0..=1).contains(&e.scope) && (0..=3).contains(&e.kind) && e.permissions <= 7,
            "invalid ACL entry",
        )?;
        check(e.scope == 0 || directory, "default ACL on non-directory")?;
        check(
            seen.insert((e.scope, e.kind, e.name.clone())),
            "duplicate ACL entry",
        )?;
        if let Some(n) = &e.name {
            check(
                (e.kind == 0 || e.kind == 1)
                    && !n.is_empty()
                    && n.len() <= 255
                    && !n.contains(char::is_control)
                    && !n.contains(':'),
                "invalid ACL name",
            )?;
        }
    }
    for scope in 0..=1 {
        let entries: Vec<_> = acl.iter().filter(|e| e.scope == scope).collect();
        if entries.is_empty() {
            continue;
        }
        check(entries.len() <= 32, "too many ACL entries per scope")?;
        let perm = |kind| {
            entries
                .iter()
                .find(|e| e.kind == kind && e.name.is_none())
                .map(|e| e.permissions)
        };
        for kind in [0, 1, 3] {
            check(perm(kind).is_some(), "incomplete logical ACL")?;
        }
        if entries.iter().any(|e| e.name.is_some()) {
            check(perm(2).is_some(), "named ACL lacks mask")?;
        }
        if scope == 0 {
            check(
                perm(0) == Some(u32::from((mode >> 6) & 7))
                    && perm(3) == Some(u32::from(mode & 7))
                    && perm(2).or_else(|| perm(1)) == Some(u32::from((mode >> 3) & 7)),
                "ACL/mode permission mismatch",
            )?;
        }
    }
    check(
        acl.iter().any(|e| e.scope == 0),
        "logical ACL lacks access entries",
    )
}
pub fn validate_xattrs(attrs: &BTreeMap<String, Vec<u8>>) -> Result<()> {
    check(attrs.len() <= 32, "too many xattrs")?;
    for (key, value) in attrs {
        let (prefix, name) = key
            .split_once('.')
            .ok_or_else(|| Error::Invalid("xattr lacks namespace".into()))?;
        check(
            ["user", "trusted"].contains(&prefix),
            "security/system/raw xattr unsupported",
        )?;
        check(
            !name.is_empty()
                && name.len() <= 255
                && !name.contains(char::is_control)
                && name.len() + value.len() <= 16 * 1024,
            "invalid/oversized xattr",
        )?;
    }
    Ok(())
}
type InodeAttributes = (Vec<AclEntry>, BTreeMap<String, Vec<u8>>);
fn attributes(
    acl: Option<&fs::i_node_section::AclFeatureProto>,
    attrs: Option<&fs::i_node_section::XAttrFeatureProto>,
    mode: u16,
    directory: bool,
    strings: &BTreeMap<u32, String>,
    mask: u32,
) -> Result<InodeAttributes> {
    let resolve = |id: u32, kind: u32| -> Result<String> {
        let id = if mask == 0 {
            id
        } else {
            id | (kind << (32 - mask))
        };
        strings
            .get(&id)
            .cloned()
            .ok_or_else(|| Error::Invalid("unresolved ACL/xattr string ID".into()))
    };
    let mut result = Vec::new();
    let mut extended = false;
    if let Some(feature) = acl {
        for value in &feature.entries {
            check(value >> 30 == 0, "reserved ACL bits set")?;
            let kind = ((value >> 3) & 3) as i32;
            let scope = ((value >> 5) & 1) as i32;
            let name_id = (value >> 6) & 0xffffff;
            let name = if name_id == 0 {
                None
            } else {
                Some(resolve(name_id, if kind == 0 { 1 } else { 2 })?)
            };
            if scope == 0 {
                check(
                    kind == 1 || (kind == 0 && name.is_some()),
                    "unexpected compressed access ACL entry",
                )?;
                extended = true;
            }
            result.push(AclEntry {
                scope,
                kind,
                name,
                permissions: value & 7,
            });
        }
    }
    if !result.is_empty() {
        result.push(AclEntry {
            scope: 0,
            kind: 0,
            name: None,
            permissions: u32::from((mode >> 6) & 7),
        });
        result.push(AclEntry {
            scope: 0,
            kind: 3,
            name: None,
            permissions: u32::from(mode & 7),
        });
        if extended {
            result.push(AclEntry {
                scope: 0,
                kind: 2,
                name: None,
                permissions: u32::from((mode >> 3) & 7),
            });
        } else {
            result.push(AclEntry {
                scope: 0,
                kind: 1,
                name: None,
                permissions: u32::from((mode >> 3) & 7),
            });
        }
        result.sort_by_key(|e| (e.scope, e.kind, e.name.clone()));
    }
    validate_acl(&result, mode, directory)?;
    let mut xattrs = BTreeMap::new();
    if let Some(feature) = attrs {
        for attr in &feature.x_attrs {
            check(attr.name & 31 == 0, "reserved xattr bits set")?;
            let namespace = (attr.name >> 30) | ((attr.name & 32) >> 3);
            let prefix = match namespace {
                0 => "user",
                1 => "trusted",
                _ => {
                    return Err(Error::Invalid(
                        "security/system/raw xattr unsupported".into(),
                    ));
                }
            };
            let name = resolve((attr.name >> 6) & 0xffffff, 3)?;
            check(
                xattrs
                    .insert(
                        format!("{prefix}.{name}"),
                        attr.value.clone().unwrap_or_default(),
                    )
                    .is_none(),
                "duplicate xattr",
            )?;
        }
    }
    validate_xattrs(&xattrs)?;
    Ok((result, xattrs))
}
#[derive(Debug, Serialize)]
pub struct Image {
    pub on_disk_version: u32,
    pub layout_version: i32,
    pub namespace_id: Option<u32>,
    pub transaction_id: Option<u64>,
    pub last_inode_id: u64,
    pub last_allocated_block_id: u64,
    pub last_allocated_striped_block_id: u64,
    pub generation_stamp_v1: u64,
    pub generation_stamp_v2: u64,
    pub generation_stamp_v1_limit: u64,
    pub sections: Vec<String>,
    pub ignored_metadata: Vec<String>,
    pub entries: Vec<Entry>,
}
impl Image {
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let metadata = std::fs::metadata(path.as_ref())?;
        check(
            metadata.len() <= 512 * 1024 * 1024,
            "image exceeds 512 MiB viewer limit",
        )?;
        Self::parse(&std::fs::read(path)?)
    }
    pub fn parse(bytes: &[u8]) -> Result<Self> {
        Self::parse_with_policy(bytes, false, MAX_UNCOMPRESSED_BYTES)
    }
    /// Migration refuses metadata that a read-only listing can explicitly ignore.
    pub fn parse_for_migration(bytes: &[u8]) -> Result<Self> {
        Self::parse_with_policy(bytes, true, MAX_UNCOMPRESSED_BYTES)
    }
    /// Caps the sum of uncompressed section bytes, including ignored sections.
    pub fn parse_for_migration_with_limit(
        bytes: &[u8],
        max_uncompressed_bytes: usize,
    ) -> Result<Self> {
        check(
            max_uncompressed_bytes <= MAX_UNCOMPRESSED_BYTES,
            "decompression limit exceeds hard 512 MiB cap",
        )?;
        Self::parse_with_policy(bytes, true, max_uncompressed_bytes)
    }
    fn parse_with_policy(
        bytes: &[u8],
        strict: bool,
        max_uncompressed_bytes: usize,
    ) -> Result<Self> {
        check(
            bytes.len() <= MAX_UNCOMPRESSED_BYTES,
            "FSImage input exceeds 512 MiB cap",
        )?;
        check(
            bytes.len() >= 16 && bytes.starts_with(b"HDFSIMG1"),
            "unsupported image magic or truncated file",
        )?;
        let length = u32::from_be_bytes(bytes[bytes.len() - 4..].try_into().unwrap()) as usize;
        check(
            length > 0 && length <= bytes.len() - 12,
            "invalid summary length",
        )?;
        let summary_start = bytes.len() - 4 - length;
        let mut raw = &bytes[summary_start..bytes.len() - 4];
        let summary: fs::FileSummary = message(&mut raw)?;
        check(raw.is_empty(), "trailing data in summary")?;
        check(summary.ondisk_version == 1, "unsupported on-disk version")?;
        let layout = summary.layout_version as i32;
        check(
            layout == -67,
            "unsupported layout version; only Hadoop 3.5 layout -67 is supported",
        )?;
        let codec = summary.codec.as_deref().unwrap_or("");
        check(
            [
                "",
                "org.apache.hadoop.io.compress.GzipCodec",
                "org.apache.hadoop.io.compress.DefaultCodec",
            ]
            .contains(&codec),
            "unsupported FSImage compression codec",
        )?;
        let mut sections = BTreeMap::new();
        let mut ranges = Vec::new();
        for section in summary.sections {
            let name = required(section.name, "section name")?;
            let offset = usize::try_from(required(section.offset, "section offset")?)
                .map_err(|_| Error::Invalid("section offset overflow".into()))?;
            let length = usize::try_from(required(section.length, "section length")?)
                .map_err(|_| Error::Invalid("section length overflow".into()))?;
            let end = offset
                .checked_add(length)
                .ok_or_else(|| Error::Invalid("section overflow".into()))?;
            check(offset >= 8 && end <= summary_start, "section out of bounds")?;
            check(
                sections.insert(name.clone(), &bytes[offset..end]).is_none(),
                "duplicate section",
            )?;
            if length > 0 {
                ranges.push((offset, end));
            }
            check(
                [
                    "NS_INFO",
                    "STRING_TABLE",
                    "INODE",
                    "INODE_DIR",
                    "INODE_REFERENCE",
                    "FILES_UNDERCONSTRUCTION",
                    "SNAPSHOT",
                    "SNAPSHOT_DIFF",
                    "SECRET_MANAGER",
                    "CACHE_MANAGER",
                    "ERASURE_CODING",
                ]
                .contains(&name.as_str()),
                &format!("unsupported section {name}"),
            )?;
        }
        ranges.sort_unstable();
        check(
            ranges.first().is_some_and(|r| r.0 == 8)
                && ranges.last().is_some_and(|r| r.1 == summary_start),
            "unindexed bytes outside sections",
        )?;
        for pair in ranges.windows(2) {
            check(
                pair[0].1 == pair[1].0,
                "overlapping or unindexed section bytes",
            )?;
        }
        let mut decoded = BTreeMap::new();
        let mut remaining = max_uncompressed_bytes;
        for (name, data) in sections {
            let data = if codec.is_empty() {
                Cow::Borrowed(data)
            } else {
                Cow::Owned(decompress(data, codec, remaining)?)
            };
            remaining = remaining
                .checked_sub(data.len())
                .ok_or_else(|| Error::Invalid("FSImage decompressed size limit exceeded".into()))?;
            decoded.insert(name, data);
        }
        let sections: BTreeMap<_, _> = decoded
            .iter()
            .map(|(name, data)| (name.clone(), data.as_ref()))
            .collect();
        for name in [
            "INODE_REFERENCE",
            "SNAPSHOT_DIFF",
            "FILES_UNDERCONSTRUCTION",
        ] {
            if let Some(data) = sections.get(name) {
                check(
                    data.is_empty(),
                    &format!("nonempty {name} semantics unsupported"),
                )?;
            }
        }
        if let Some(mut raw) = sections.get("SNAPSHOT").copied() {
            let snapshot: fs::SnapshotSection = message(&mut raw)?;
            check(
                snapshot.num_snapshots.unwrap_or(0) == 0
                    && snapshot.snapshottable_dir.is_empty()
                    && raw.is_empty(),
                "snapshot semantics unsupported",
            )?;
        }
        if let Some(mut raw) = sections.get("SECRET_MANAGER").copied() {
            let header: fs::SecretManagerSection = message(&mut raw)?;
            if strict {
                check(
                    header.num_keys.unwrap_or(0) == 0 && header.num_tokens.unwrap_or(0) == 0,
                    "migration of delegation secrets/tokens unsupported",
                )?;
            }
            for _ in 0..header.num_keys.unwrap_or(0) {
                let _: fs::secret_manager_section::DelegationKey = message(&mut raw)?;
            }
            for _ in 0..header.num_tokens.unwrap_or(0) {
                let _: fs::secret_manager_section::PersistToken = message(&mut raw)?;
            }
            check(raw.is_empty(), "trailing secret-manager data")?;
        }
        if let Some(mut raw) = sections.get("CACHE_MANAGER").copied() {
            let header: fs::CacheManagerSection = message(&mut raw)?;
            check(
                header.next_directive_id > 0 && header.next_directive_id <= i64::MAX as u64,
                "invalid cache directive allocator",
            )?;
            if strict {
                check(
                    header.num_pools == 0 && header.num_directives == 0,
                    "migration of cache pools/directives unsupported",
                )?;
            }
            for _ in 0..header.num_pools {
                let _: hdfs::CachePoolInfoProto = message(&mut raw)?;
            }
            for _ in 0..header.num_directives {
                let _: hdfs::CacheDirectiveInfoProto = message(&mut raw)?;
            }
            check(raw.is_empty(), "trailing cache-manager data")?;
        }
        if let Some(mut raw) = sections.get("ERASURE_CODING").copied() {
            let ec: fs::ErasureCodingSection = message(&mut raw)?;
            if strict {
                default_ec_registry(&ec.policies)?;
            }
            check(raw.is_empty(), "trailing erasure-coding data")?;
        }
        let mut ignored = Vec::new();
        for name in ["SECRET_MANAGER", "CACHE_MANAGER", "ERASURE_CODING"] {
            if sections.contains_key(name) {
                ignored.push(name.to_owned());
            }
        }
        let mut raw = *sections
            .get("NS_INFO")
            .ok_or_else(|| Error::Invalid("missing NS_INFO section".into()))?;
        let ns: fs::NameSystemSection = message(&mut raw)?;
        if strict {
            check(
                ns.rolling_upgrade_start_time.unwrap_or(0) == 0,
                "migration during rolling upgrade unsupported",
            )?;
            required(ns.last_allocated_block_id, "last allocated block ID")?;
            required(ns.genstamp_v1, "generation stamp v1")?;
            required(ns.genstamp_v2, "generation stamp v2")?;
            required(ns.genstamp_v1_limit, "generation stamp v1 limit")?;
        }
        check(raw.is_empty(), "trailing NS_INFO data")?;
        let mut raw = *sections
            .get("STRING_TABLE")
            .ok_or_else(|| Error::Invalid("missing STRING_TABLE section".into()))?;
        let header: fs::StringTableSection = message(&mut raw)?;
        let mask = header.mask_bits.unwrap_or(0);
        check(mask == 0 || mask == 3, "unsupported string-table maskBits")?;
        let count = required(header.num_entry, "string count")?;
        check(count <= 2_000_000, "too many string entries")?;
        let mut strings = BTreeMap::new();
        for _ in 0..count {
            let entry: fs::string_table_section::Entry = message(&mut raw)?;
            check(
                strings
                    .insert(
                        required(entry.id, "string ID")?,
                        required(entry.str, "string value")?,
                    )
                    .is_none(),
                "duplicate string-table ID",
            )?;
        }
        check(raw.is_empty(), "trailing string-table data")?;
        let mut raw = *sections
            .get("INODE")
            .ok_or_else(|| Error::Invalid("missing INODE section".into()))?;
        let header: fs::INodeSection = message(&mut raw)?;
        let last_inode_id = required(header.last_inode_id, "last inode ID")?;
        let count = required(header.num_inodes, "inode count")?;
        check(count <= 2_000_000, "too many inodes")?;
        let mut inodes = BTreeMap::new();
        for _ in 0..count {
            let inode: fs::i_node_section::INode = message(&mut raw)?;
            check(
                inodes.insert(inode.id, inode).is_none(),
                "duplicate inode ID",
            )?;
        }
        check(raw.is_empty(), "trailing inode data")?;
        let mut parents = BTreeMap::new();
        let mut raw = *sections
            .get("INODE_DIR")
            .ok_or_else(|| Error::Invalid("missing INODE_DIR section".into()))?;
        let mut dirs = BTreeSet::new();
        while !raw.is_empty() {
            let dir: fs::i_node_directory_section::DirEntry = message(&mut raw)?;
            let parent = required(dir.parent, "directory parent")?;
            check(dirs.insert(parent), "duplicate directory entry")?;
            check(
                inodes.get(&parent).is_some_and(|i| i.r#type == 2),
                "missing or non-directory parent",
            )?;
            check(
                dir.ref_children.is_empty(),
                "reference children unsupported",
            )?;
            for child in dir.children {
                check(inodes.contains_key(&child), "missing child inode")?;
                check(
                    parents.insert(child, parent).is_none(),
                    "inode has multiple parents",
                )?;
            }
        }
        let root = inodes
            .get(&16385)
            .ok_or_else(|| Error::Invalid("missing Hadoop root inode 16385".into()))?;
        check(
            root.r#type == 2
                && root.name.as_deref().unwrap_or_default().is_empty()
                && !parents.contains_key(&16385),
            "invalid root inode",
        )?;
        let permission = |value: u64| -> Result<(String, String, String)> {
            let uid = ((value >> 40) & 0xffffff) as u32;
            let gid = ((value >> 16) & 0xffffff) as u32;
            let user = if mask == 0 {
                uid
            } else {
                uid | (1u32 << (32 - mask))
            };
            let group = if mask == 0 {
                gid
            } else {
                gid | (2u32 << (32 - mask))
            };
            let owner = strings
                .get(&user)
                .cloned()
                .ok_or_else(|| Error::Invalid(format!("unresolved owner ID {uid}")))?;
            let group = strings
                .get(&group)
                .cloned()
                .ok_or_else(|| Error::Invalid(format!("unresolved group ID {gid}")))?;
            let mode = value as u16;
            check(mode & !0o7777 == 0, "unsupported permission bits")?;
            Ok((owner, group, format!("{mode:04o}")))
        };
        let mut entries = Vec::new();
        let mut paths = BTreeSet::new();
        for inode in inodes.values() {
            let mut current = inode.id;
            let mut components = Vec::new();
            let mut visited = BTreeSet::new();
            while current != 16385 {
                check(visited.len() < 4096, "directory depth exceeds viewer limit")?;
                check(visited.insert(current), "directory cycle")?;
                let node = inodes
                    .get(&current)
                    .ok_or_else(|| Error::Invalid("missing path inode".into()))?;
                let name = std::str::from_utf8(node.name.as_deref().unwrap_or_default())
                    .map_err(|_| Error::Invalid("non-UTF8 inode names unsupported".into()))?;
                check(
                    !name.is_empty()
                        && !name.contains('/')
                        && !name.contains('\0')
                        && name != "."
                        && name != "..",
                    "invalid inode name",
                )?;
                components.push(name);
                current = *parents
                    .get(&current)
                    .ok_or_else(|| Error::Invalid("unreachable inode".into()))?;
            }
            components.reverse();
            let path = format!("/{}", components.join("/"));
            check(paths.insert(path.clone()), "duplicate path")?;
            let mut entry = Entry {
                id: inode.id,
                path,
                kind: String::new(),
                owner: String::new(),
                group: String::new(),
                mode: String::new(),
                replication: None,
                size: 0,
                modification_time: None,
                access_time: None,
                preferred_block_size: None,
                blocks: Vec::new(),
                symlink_target: None,
                acl: vec![],
                xattrs: BTreeMap::new(),
            };
            let perm = match inode.r#type {
                1 => {
                    check(
                        inode.directory.is_none() && inode.symlink.is_none(),
                        "conflicting inode payloads",
                    )?;
                    let file = inode
                        .file
                        .as_ref()
                        .ok_or_else(|| Error::Invalid("file payload missing".into()))?;
                    check(
                        file.file_uc.is_none(),
                        "under-construction semantics unsupported",
                    )?;
                    check(
                        file.block_type.unwrap_or(0) == 0
                            && file.erasure_coding_policy_id.unwrap_or(0) == 0,
                        "striped/erasure-coded files unsupported",
                    )?;
                    if strict {
                        check(
                            file.storage_policy_id.unwrap_or(0) == 0,
                            "migration of storage policies unsupported",
                        )?;
                    }
                    entry.kind = "file".into();
                    entry.replication = Some(required(file.replication, "file replication")?);
                    check(entry.replication != Some(0), "zero replication")?;
                    entry.modification_time = file.modification_time;
                    entry.access_time = file.access_time;
                    entry.preferred_block_size = file.preferred_block_size;
                    for block in &file.blocks {
                        let size = required(block.num_bytes, "block length")?;
                        entry.size = entry
                            .size
                            .checked_add(size)
                            .ok_or_else(|| Error::Invalid("file size overflow".into()))?;
                        entry.blocks.push(Block {
                            id: block.block_id,
                            generation_stamp: block.gen_stamp,
                            bytes: size,
                        });
                    }
                    let permission = required(file.permission, "file permission")?;
                    (entry.acl, entry.xattrs) = attributes(
                        file.acl.as_ref(),
                        file.x_attrs.as_ref(),
                        permission as u16,
                        false,
                        &strings,
                        mask,
                    )?;
                    permission
                }
                2 => {
                    check(
                        inode.file.is_none() && inode.symlink.is_none(),
                        "conflicting inode payloads",
                    )?;
                    let dir = inode
                        .directory
                        .as_ref()
                        .ok_or_else(|| Error::Invalid("directory payload missing".into()))?;
                    if strict {
                        check(
                            dir.ns_quota
                                .is_none_or(|v| v == u64::MAX || v == i64::MAX as u64)
                                && dir.ds_quota.is_none_or(|v| v == u64::MAX)
                                && dir.type_quotas.is_none(),
                            "migration of directory quotas unsupported",
                        )?;
                    }
                    entry.kind = "directory".into();
                    entry.modification_time = dir.modification_time;
                    let permission = required(dir.permission, "directory permission")?;
                    (entry.acl, entry.xattrs) = attributes(
                        dir.acl.as_ref(),
                        dir.x_attrs.as_ref(),
                        permission as u16,
                        true,
                        &strings,
                        mask,
                    )?;
                    permission
                }
                3 => {
                    check(
                        inode.file.is_none() && inode.directory.is_none(),
                        "conflicting inode payloads",
                    )?;
                    let symlink = inode
                        .symlink
                        .as_ref()
                        .ok_or_else(|| Error::Invalid("symlink payload missing".into()))?;
                    entry.kind = "symlink".into();
                    entry.symlink_target = Some(
                        String::from_utf8(required(symlink.target.clone(), "symlink target")?)
                            .map_err(|_| {
                                Error::Invalid("non-UTF8 symlink target unsupported".into())
                            })?,
                    );
                    entry.modification_time = symlink.modification_time;
                    entry.access_time = symlink.access_time;
                    required(symlink.permission, "symlink permission")?
                }
                _ => return Err(Error::Invalid("unknown inode type".into())),
            };
            let (owner, group, mode) = permission(perm)?;
            entry.owner = owner;
            entry.group = group;
            entry.mode = mode;
            entries.push(entry);
        }
        entries.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(Self {
            on_disk_version: summary.ondisk_version,
            layout_version: layout,
            namespace_id: ns.namespace_id,
            transaction_id: ns.transaction_id,
            last_inode_id,
            last_allocated_block_id: ns.last_allocated_block_id.unwrap_or(0),
            last_allocated_striped_block_id: ns.last_allocated_striped_block_id.unwrap_or(0),
            generation_stamp_v1: ns.genstamp_v1.unwrap_or(0),
            generation_stamp_v2: ns.genstamp_v2.unwrap_or(0),
            generation_stamp_v1_limit: ns.genstamp_v1_limit.unwrap_or(0),
            sections: sections.keys().cloned().collect(),
            ignored_metadata: ignored,
            entries,
        })
    }
}
