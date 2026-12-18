//! Hadoop 3.5.0 FSEditLogOp frames. Unknown semantics fail before publication.
use crate::{Error, MigrationSnapshot, Result, parent, require, validate_path};
use hadoop_fsimage::{Block, Entry};
mod attributes;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
};
struct Input<'a>(&'a [u8]);
impl<'a> Input<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        require(n <= self.0.len(), "truncated EditLog field")?;
        let (a, b) = self.0.split_at(n);
        self.0 = b;
        Ok(a)
    }
    fn byte(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    fn short(&mut self) -> Result<u16> {
        Ok(u16::from_be_bytes(self.take(2)?.try_into().unwrap()))
    }
    fn int(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn long(&mut self) -> Result<u64> {
        Ok(u64::from_be_bytes(self.take(8)?.try_into().unwrap()))
    }
    fn vint(&mut self) -> Result<i64> {
        let first = self.byte()? as i8;
        if first >= -112 {
            return Ok(i64::from(first));
        }
        let count = if first < -120 {
            -119 - i16::from(first)
        } else {
            -111 - i16::from(first)
        } as usize;
        require((2..=9).contains(&count), "invalid Hadoop VLong")?;
        let mut v = 0u64;
        for _ in 1..count {
            v = (v << 8) | u64::from(self.byte()?);
        }
        require(v <= i64::MAX as u64, "overflowing VLong")?;
        Ok(if first < -120 { !(v as i64) } else { v as i64 })
    }
    fn string(&mut self) -> Result<String> {
        let n = self.short()? as usize;
        text(self.take(n)?)
    }
    fn text(&mut self) -> Result<String> {
        let n = self.vint()?;
        require((0..=65535).contains(&n), "invalid Text length")?;
        text(self.take(n as usize)?)
    }
    fn rpc(&mut self) -> Result<()> {
        let n = self.short()? as usize;
        require(n == 0 || n == 16, "unsupported RPC client ID")?;
        self.take(n)?;
        self.int()?;
        Ok(())
    }
    fn permission(&mut self) -> Result<(String, String, String)> {
        let u = self.text()?;
        let g = self.text()?;
        let m = self.short()?;
        require(
            !u.is_empty() && !g.is_empty() && m & !0o7777 == 0,
            "invalid permission",
        )?;
        Ok((u, g, format!("{m:04o}")))
    }
    fn features(&mut self) -> Result<()> {
        require(self.int()? == 0, "ACL edits unsupported")?;
        require(self.byte()? == 0, "xattr edits unsupported")
    }
    fn blocks(&mut self, compact: bool) -> Result<Vec<Block>> {
        let n = if compact {
            self.vint()?
        } else {
            i64::from(self.int()?)
        };
        require((0..=1_000_000).contains(&n), "invalid block count")?;
        let (mut size, mut genstamp) = (0i64, 0i64);
        let mut out = Vec::new();
        for _ in 0..n {
            let id = self.long()?;
            if compact {
                size = size
                    .checked_add(self.vint()?)
                    .ok_or_else(|| bad("size delta overflow"))?;
                genstamp = genstamp
                    .checked_add(self.vint()?)
                    .ok_or_else(|| bad("generation delta overflow"))?;
            } else {
                size = self.long()? as i64;
                genstamp = self.long()? as i64;
            }
            require(size >= 0 && genstamp >= 0, "negative block size/generation")?;
            out.push(Block {
                id,
                bytes: size as u64,
                generation_stamp: genstamp as u64,
            });
        }
        Ok(out)
    }
}
fn bad(s: &str) -> Error {
    Error::Invalid(s.into())
}
fn text(b: &[u8]) -> Result<String> {
    let s = std::str::from_utf8(b).map_err(|_| bad("unsupported UTF-8/DeprecatedUTF8 encoding"))?;
    require(!s.contains('\0'), "NUL in string")?;
    Ok(s.into())
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn upstream_hadoop_350_all_121_frames_validate_crc_and_txid() {
        let bytes = include_bytes!("../tests/fixtures/upstream-editsStored.bin");
        let ops = records(bytes, u64::MAX).unwrap();
        assert_eq!(ops.len(), 121);
        assert_eq!(ops[0].0, 1);
        assert_eq!(ops[120].0, 121);
        for position in [0, 3, 7, 8, 12, 100, bytes.len() - 1] {
            assert!(records(&bytes[..position], 0).is_err());
        }
    }
}
#[derive(Debug)]
enum Op {
    Boundary,
    New(Entry),
    Close(Entry),
    Append(String),
    Delete(String, u64),
    Rename(String, String, u64, bool),
    Permission(String, u16),
    Owner(String, String, String),
    Acl(String, Vec<hadoop_fsimage::AclEntry>),
    Xattrs(String, BTreeMap<String, Vec<u8>>, bool),
    Times(String, i64, i64),
    Replication(String, u16),
    Blocks(String, Vec<Block>, bool),
    Counter(u8, u64),
    Unknown(u8),
}
fn file(i: &mut Input<'_>) -> Result<Entry> {
    let id = i.long()?;
    let path = i.string()?;
    let replication = i.short()?;
    let mtime = i.long()?;
    let atime = i.long()?;
    let block_size = i.long()?;
    require(
        (1..=32767).contains(&replication) && block_size > 0,
        "invalid file replication/block size",
    )?;
    let blocks = i.blocks(false)?;
    let (owner, group, mode) = i.permission()?;
    let size = blocks
        .iter()
        .try_fold(0u64, |a, b| a.checked_add(b.bytes))
        .ok_or_else(|| bad("file size overflow"))?;
    Ok(Entry {
        id,
        path,
        kind: "file".into(),
        owner,
        group,
        mode,
        replication: Some(u32::from(replication)),
        size,
        modification_time: Some(mtime),
        access_time: Some(atime),
        preferred_block_size: Some(block_size),
        blocks,
        symlink_target: None,
        acl: vec![],
        xattrs: BTreeMap::new(),
    })
}
fn decode(code: u8, payload: &[u8]) -> Result<Op> {
    let mut i = Input(payload);
    let op = match code {
        23 | 24 => Op::Boundary,
        0 | 9 => {
            let e = file(&mut i)?;
            if code == 0 {
                i.features()?;
                i.string()?;
                i.string()?;
                require(i.byte()? <= 1, "invalid overwrite flag")?;
                require(
                    i.byte()? == 0 && i.byte()? == 0,
                    "storage/EC policy unsupported",
                )?;
                i.rpc()?;
                Op::New(e)
            } else {
                Op::Close(e)
            }
        }
        3 => {
            let id = i.long()?;
            let path = i.string()?;
            let time = i.long()?;
            i.long()?;
            let (owner, group, mode) = i.permission()?;
            i.features()?;
            Op::New(Entry {
                id,
                path,
                kind: "directory".into(),
                owner,
                group,
                mode,
                replication: None,
                size: 0,
                modification_time: Some(time),
                access_time: None,
                preferred_block_size: None,
                blocks: vec![],
                symlink_target: None,
                acl: vec![],
                xattrs: BTreeMap::new(),
            })
        }
        17 => {
            let id = i.long()?;
            let path = i.string()?;
            let target = i.string()?;
            let mtime = i.long()?;
            let atime = i.long()?;
            let (owner, group, mode) = i.permission()?;
            i.rpc()?;
            Op::New(Entry {
                id,
                path,
                kind: "symlink".into(),
                owner,
                group,
                mode,
                replication: None,
                size: 0,
                modification_time: Some(mtime),
                access_time: Some(atime),
                preferred_block_size: None,
                blocks: vec![],
                symlink_target: Some(target),
                acl: vec![],
                xattrs: BTreeMap::new(),
            })
        }
        47 => {
            let path = i.string()?;
            i.string()?;
            i.string()?;
            require(i.byte()? <= 1, "invalid append new-block flag")?;
            i.rpc()?;
            Op::Append(path)
        }
        2 => {
            let p = i.string()?;
            let t = i.long()?;
            i.rpc()?;
            Op::Delete(p, t)
        }
        1 | 15 => {
            let a = i.string()?;
            let b = i.string()?;
            let t = i.long()?;
            if code == 15 {
                let n = i.int()?;
                require(n <= 1, "unsupported rename option count")?;
                if n == 1 {
                    require(i.byte()? == 0, "overwrite/trash rename unsupported")?;
                }
            }
            i.rpc()?;
            Op::Rename(a, b, t, code == 1)
        }
        4 => Op::Replication(i.string()?, i.short()?),
        7 => Op::Permission(i.string()?, i.short()?),
        8 => Op::Owner(i.string()?, i.string()?, i.string()?),
        40 | 43 | 44 => attributes::decode(&mut i, code)?,
        13 => Op::Times(i.string()?, i.long()? as i64, i.long()? as i64),
        10 | 31 | 32 => Op::Counter(code, i.long()?),
        25 | 33 => {
            let p = i.string()?;
            let blocks = i.blocks(true)?;
            i.rpc()?;
            Op::Blocks(p, blocks, code == 33)
        }
        _ => return Ok(Op::Unknown(code)),
    };
    require(i.0.is_empty(), "trailing opcode fields")?;
    Ok(op)
}
fn records(bytes: &[u8], image_txid: u64) -> Result<Vec<(u64, Op)>> {
    let mut i = Input(bytes);
    require(i.int()? as i32 == -67, "EditLog layout must be -67")?;
    require(i.int()? == 0, "EditLog layout flags unsupported")?;
    let mut out = Vec::new();
    let mut last = None;
    let mut end = false;
    while !i.0.is_empty() {
        if i.0[0] == 255 {
            require(
                i.0.iter().all(|b| *b == 0 || *b == 255),
                "garbage after terminator",
            )?;
            break;
        }
        let raw = i.0;
        let code = i.byte()?;
        let length = i.int()? as usize;
        require(
            (12..=16 * 1024 * 1024).contains(&length),
            "invalid EditLog frame length",
        )?;
        let txid = i.long()?;
        require(
            txid > 0 && last.is_none_or(|p: u64| p.checked_add(1) == Some(txid)),
            "EditLog txid gap/duplicate",
        )?;
        let payload = i.take(length - 12)?;
        let checksum = i.int()?;
        require(
            crc32fast::hash(&raw[..length + 1]) == checksum,
            "EditLog CRC32 mismatch",
        )?;
        if out.is_empty() {
            require(code == 24, "segment must start with START_LOG_SEGMENT")?;
        } else {
            require(code != 24, "unexpected START_LOG_SEGMENT")?;
        }
        let op = if txid > image_txid {
            decode(code, payload)?
        } else {
            Op::Boundary
        };
        out.push((txid, op));
        last = Some(txid);
        if code == 23 {
            require(
                i.0.iter().all(|b| *b == 0 || *b == 255),
                "records after END_LOG_SEGMENT",
            )?;
            end = true;
            break;
        }
    }
    require(end, "in-progress/unclosed EditLog segment unsupported")?;
    Ok(out)
}
fn within(p: &str, r: &str) -> bool {
    p == r || p.strip_prefix(r).is_some_and(|p| p.starts_with('/'))
}
fn get<'a>(entries: &'a mut BTreeMap<String, Entry>, p: &str) -> Result<&'a mut Entry> {
    validate_path(p)?;
    entries
        .get_mut(p)
        .ok_or_else(|| bad("missing operation inode"))
}
fn touch(entries: &mut BTreeMap<String, Entry>, p: &str, t: u64) -> Result<()> {
    let e = get(entries, parent(p))?;
    require(e.kind == "directory", "non-directory parent")?;
    e.modification_time = Some(t);
    Ok(())
}
pub fn replay(snapshot: &mut MigrationSnapshot, paths: &[PathBuf]) -> Result<()> {
    snapshot.validate()?;
    let mut s = snapshot.clone();
    let mut entries: BTreeMap<_, _> = s
        .entries
        .iter()
        .cloned()
        .map(|e| (e.path.clone(), e))
        .collect();
    let mut open = BTreeSet::new();
    let mut last_segment = None;
    for path in paths {
        let bytes = crate::bounded_read(path)?;
        let ops = records(&bytes, snapshot.transaction_id)?;
        let first = ops.first().unwrap().0;
        require(
            last_segment.is_none_or(|p: u64| p.checked_add(1) == Some(first)),
            "unordered/overlapping segments",
        )?;
        last_segment = Some(ops.last().unwrap().0);
        for (txid, op) in ops {
            if txid <= snapshot.transaction_id {
                continue;
            }
            require(
                s.transaction_id.checked_add(1) == Some(txid),
                "missing transactions after FSImage",
            )?;
            match op {
                Op::Boundary => {}
                Op::Unknown(code) => {
                    return Err(Error::Invalid(format!(
                        "unsupported opcode {code} at txid {txid}"
                    )));
                }
                Op::Counter(code, v) => {
                    let p = match code {
                        10 => &mut s.generation_stamp_v1,
                        31 => &mut s.generation_stamp_v2,
                        _ => &mut s.last_allocated_block_id,
                    };
                    require(v >= *p, "allocator rollback")?;
                    *p = v;
                }
                Op::New(e) => {
                    validate_path(&e.path)?;
                    require(
                        e.path != "/" && !entries.contains_key(&e.path) && e.id > s.last_inode_id,
                        "duplicate path/reused inode ID",
                    )?;
                    require(
                        !get(&mut entries, parent(&e.path))?
                            .acl
                            .iter()
                            .any(|a| a.scope == 1),
                        "create under default ACL requires explicit inherited EditLog ACL support",
                    )?;
                    touch(&mut entries, &e.path, e.modification_time.unwrap())?;
                    s.last_inode_id = e.id;
                    if e.kind == "file" {
                        require(e.blocks.is_empty(), "new file has existing blocks")?;
                        open.insert(e.path.clone());
                    }
                    entries.insert(e.path.clone(), e);
                }
                Op::Close(mut e) => {
                    let old = get(&mut entries, &e.path)?;
                    require(
                        old.kind == "file" && (e.id == 0 || old.id == e.id) && open.remove(&e.path),
                        "close without supported create",
                    )?;
                    require(
                        old.owner == e.owner
                            && old.group == e.group
                            && old.mode == e.mode
                            && old.replication == e.replication
                            && old.preferred_block_size == e.preferred_block_size,
                        "concurrent file attribute changes during create unsupported",
                    )?;
                    e.id = old.id;
                    e.acl = old.acl.clone();
                    e.xattrs = old.xattrs.clone();
                    entries.insert(e.path.clone(), e);
                }
                Op::Append(path) => {
                    let entry = get(&mut entries, &path)?;
                    require(
                        entry.kind == "file" && open.insert(path),
                        "append of missing/already-open/non-file inode",
                    )?;
                }
                Op::Delete(p, t) => {
                    validate_path(&p)?;
                    require(
                        p != "/" && entries.contains_key(&p),
                        "delete missing/root inode",
                    )?;
                    touch(&mut entries, &p, t)?;
                    entries.retain(|k, _| !within(k, &p));
                    open.retain(|k| !within(k, &p));
                }
                Op::Rename(src, mut dst, t, legacy) => {
                    validate_path(&src)?;
                    validate_path(&dst)?;
                    if legacy && entries.get(&dst).is_some_and(|e| e.kind == "directory") {
                        dst = format!(
                            "{}/{}",
                            dst.trim_end_matches('/'),
                            src.rsplit('/').next().unwrap()
                        );
                    }
                    require(
                        src != "/" && !within(&dst, &src) && !entries.contains_key(&dst),
                        "invalid/existing rename destination",
                    )?;
                    require(
                        entries.contains_key(&src) && !open.iter().any(|p| within(p, &src)),
                        "missing source/open-file rename unsupported",
                    )?;
                    touch(&mut entries, &src, t)?;
                    touch(&mut entries, &dst, t)?;
                    let moved: Vec<_> = entries
                        .keys()
                        .filter(|p| within(p, &src))
                        .cloned()
                        .collect();
                    for p in moved {
                        let mut e = entries.remove(&p).unwrap();
                        e.path = format!("{}{}", dst, &p[src.len()..]);
                        require(!entries.contains_key(&e.path), "rename collision")?;
                        entries.insert(e.path.clone(), e);
                    }
                }
                Op::Acl(path, acl) => {
                    require(!open.contains(&path), "ACL on open file unsupported")?;
                    attributes::set_acl(get(&mut entries, &path)?, acl)?;
                }
                Op::Xattrs(path, attrs, remove) => {
                    require(!open.contains(&path), "xattrs on open file unsupported")?;
                    let e = get(&mut entries, &path)?;
                    require(e.kind != "symlink", "xattr on symlink unsupported")?;
                    for (name, value) in attrs {
                        if remove {
                            require(e.xattrs.remove(&name).is_some(), "missing removed xattr")?;
                        } else {
                            e.xattrs.insert(name, value);
                        }
                    }
                    hadoop_fsimage::reader::validate_xattrs(&e.xattrs)?;
                }
                Op::Permission(p, m) => {
                    require(m & !0o7777 == 0, "invalid permission bits")?;
                    let e = get(&mut entries, &p)?;
                    let extended = e.acl.iter().any(|a| a.scope == 0 && a.kind == 2);
                    for a in e
                        .acl
                        .iter_mut()
                        .filter(|a| a.scope == 0 && a.name.is_none())
                    {
                        match a.kind {
                            0 => a.permissions = u32::from((m >> 6) & 7),
                            2 => a.permissions = u32::from((m >> 3) & 7),
                            1 if !extended => a.permissions = u32::from((m >> 3) & 7),
                            3 => a.permissions = u32::from(m & 7),
                            _ => {}
                        }
                    }
                    e.mode = format!("{m:04o}");
                }
                Op::Owner(p, u, g) => {
                    let e = get(&mut entries, &p)?;
                    if !u.is_empty() {
                        e.owner = u;
                    }
                    if !g.is_empty() {
                        e.group = g;
                    }
                }
                Op::Times(p, m, a) => {
                    require(m >= -1 && a >= -1, "invalid negative time")?;
                    let e = get(&mut entries, &p)?;
                    if m >= 0 {
                        e.modification_time = Some(m as u64);
                    }
                    if a >= 0 {
                        e.access_time = Some(a as u64);
                    }
                }
                Op::Replication(p, v) => {
                    require((1..=32767).contains(&v), "invalid replication")?;
                    let e = get(&mut entries, &p)?;
                    require(e.kind == "file", "replication on non-file")?;
                    e.replication = Some(u32::from(v));
                }
                Op::Blocks(p, blocks, add) => {
                    require(
                        open.contains(&p),
                        "block operation without supported create",
                    )?;
                    let e = get(&mut entries, &p)?;
                    if add {
                        require(
                            blocks.len() == 1 || blocks.len() == 2,
                            "invalid ADD_BLOCK count",
                        )?;
                        if blocks.len() == 2 {
                            let old = e
                                .blocks
                                .last_mut()
                                .ok_or_else(|| bad("missing penultimate block"))?;
                            require(old.id == blocks[0].id, "penultimate ID mismatch")?;
                            *old = blocks[0].clone();
                        }
                        e.blocks.push(blocks.last().unwrap().clone());
                    } else {
                        e.blocks = blocks;
                    }
                    e.size = e
                        .blocks
                        .iter()
                        .try_fold(0u64, |a, b| a.checked_add(b.bytes))
                        .ok_or_else(|| bad("file size overflow"))?;
                }
            }
            s.transaction_id = txid;
        }
        s.provenance.push(crate::source(path, &bytes));
    }
    require(open.is_empty(), "unfinished files at migration boundary")?;
    s.entries = entries.into_values().collect();
    s.validate()?;
    *snapshot = s;
    Ok(())
}
