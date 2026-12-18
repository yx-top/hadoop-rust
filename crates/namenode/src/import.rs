//! Offline bootstrap. Never open a Hadoop volume as a writable native store.
use super::*;
use anyhow::{Context, ensure};
use hadoop_datanode::BlockStore;
use hadoop_migration::MigrationSnapshot;
use namespace::{Block, Inode};
use std::{
    fs,
    io::{BufReader, Read},
    path::PathBuf,
};

/// Index finalized blk_* files only. Refuse to traverse symlinks or to
/// silently choose between replicas that disagree.
fn index(roots: &[PathBuf]) -> Result<BTreeMap<u64, Vec<PathBuf>>> {
    let mut dirs = roots.to_vec();
    let mut files = BTreeMap::<u64, Vec<PathBuf>>::new();
    while let Some(dir) = dirs.pop() {
        ensure!(
            dir.symlink_metadata()?.is_dir(),
            "expected finalized directory"
        );
        for item in fs::read_dir(dir)? {
            let item = item?;
            let ty = item.file_type()?;
            ensure!(!ty.is_symlink(), "symlink in finalized directory");
            if ty.is_dir() {
                dirs.push(item.path());
            } else if ty.is_file()
                && let Some(id) = item
                    .file_name()
                    .to_str()
                    .and_then(|name| name.strip_prefix("blk_"))
                    .and_then(|n| n.parse::<u64>().ok())
            {
                files.entry(id).or_default().push(item.path());
            }
        }
    }
    Ok(files)
}
fn verified(path: &Path, block: &hadoop_fsimage::Block) -> Result<Vec<u8>> {
    ensure!(path.symlink_metadata()?.is_file(), "unsafe source block");
    let meta = path.with_file_name(format!("blk_{}_{}.meta", block.id, block.generation_stamp));
    ensure!(
        meta.symlink_metadata()?.is_file(),
        "unsafe checksum sidecar"
    );
    let mut reader = BufReader::new(fs::File::open(meta)?);
    let mut h = [0u8; 7];
    reader.read_exact(&mut h)?;
    let bpc = u32::from_be_bytes(h[3..].try_into()?) as usize;
    ensure!(
        h[..2] == [0, 1] && matches!(h[2], 1 | 2) && (1..=1 << 20).contains(&bpc),
        "requires HDFS v1 CRC32 or CRC32C sidecar"
    );
    let mut bytes = Vec::new();
    fs::File::open(path)?
        .take(block.bytes + 1)
        .read_to_end(&mut bytes)?;
    ensure!(bytes.len() as u64 == block.bytes, "source length mismatch");
    for chunk in bytes.chunks(bpc) {
        let sum = if h[2] == 1 {
            crc32fast::hash(chunk)
        } else {
            crc32c::crc32c(chunk)
        };
        let mut raw = [0; 4];
        reader.read_exact(&mut raw)?;
        ensure!(raw == sum.to_be_bytes(), "source checksum mismatch");
    }
    ensure!(reader.read(&mut [0])? == 0, "trailing checksum data");
    Ok(bytes)
}
impl NameNode {
    /// Creates OUTPUT/current/{nn,dn-0,...,migration.bin} in one rename after
    /// verifying all replicas. OUTPUT must not exist. Its parent must exist.
    pub fn import_offline(
        output: &Path,
        targets: &[SocketAddr],
        sources: &[PathBuf],
        snapshot: &MigrationSnapshot,
    ) -> Result<()> {
        snapshot.validate()?;
        let identity = &snapshot.identity;
        ensure!(
            identity.block_pool_id.starts_with("BP-")
                && identity
                    .block_pool_id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b)),
            "unsafe block pool"
        );
        ensure!(
            !targets.is_empty()
                && targets
                    .iter()
                    .all(|a| !a.ip().is_unspecified() && a.port() > 0)
                && targets
                    .iter()
                    .collect::<std::collections::BTreeSet<_>>()
                    .len()
                    == targets.len(),
            "invalid or duplicate DataNode"
        );
        let mut state = Namespace::fresh();
        state.pool.clone_from(&identity.block_pool_id);
        state.imported = Some(identity.clone());
        state.txid = snapshot.transaction_id;
        state.serial = snapshot
            .last_inode_id
            .max(snapshot.last_allocated_block_id)
            .max(snapshot.generation_stamp_v1)
            .max(snapshot.generation_stamp_v2);
        state.files = Default::default();
        let files = index(sources)?;
        ensure!(
            !output.try_exists()?,
            "refusing to overwrite import destination"
        );
        let parent = output
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let stage = tempfile::Builder::new()
            .prefix(".hdfs-import-")
            .tempdir_in(parent)?;
        let stores = (0..targets.len())
            .map(|i| BlockStore::open(stage.path().join(format!("dn-{i}")), 512))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        for e in &snapshot.entries {
            let mode = u32::from_str_radix(&e.mode, 8)?;
            ensure!(
                mode <= 0o1777
                    && !e.owner.contains(char::is_control)
                    && !e.group.contains(char::is_control),
                "unsupported permissions or principal"
            );
            let mut inode = Inode::new(e.id, &e.owner, mode);
            inode.group.clone_from(&e.group);
            inode.modified = e.modification_time.unwrap_or(0);
            inode.accessed = e.access_time.unwrap_or(0);
            if e.kind == "file" {
                inode.replication = e.replication.context("missing replication")?;
                inode.block_size = e.preferred_block_size.context("missing block size")?;
                ensure!(
                    (1..=128 << 20).contains(&inode.block_size)
                        && inode.replication as usize <= targets.len(),
                    "file block size or replication exceeds destination capacity"
                );
                for b in &e.blocks {
                    ensure!(
                        b.id > 0 && (1..=inode.block_size).contains(&b.bytes),
                        "invalid finalized block"
                    );
                    let paths = files
                        .get(&b.id)
                        .with_context(|| format!("missing block {}", b.id))?;
                    let mut candidates = paths.iter().filter(|p| {
                        p.with_file_name(format!("blk_{}_{}.meta", b.id, b.generation_stamp))
                            .is_file()
                    });
                    let first = candidates
                        .next()
                        .context("missing matching generation sidecar")?;
                    let data = verified(first, b).with_context(|| format!("block {}", b.id))?;
                    for copy in candidates {
                        ensure!(
                            verified(copy, b)? == data,
                            "replicas disagree for block {}",
                            b.id
                        );
                    }
                    let block_id = BlockId::new(&state.pool, b.id, b.generation_stamp);
                    let mut nodes = vec![];
                    for copy in 0..inode.replication as usize {
                        let i = (b.id as usize % targets.len() + copy) % targets.len();
                        stores[i].write_block(&block_id, &data, true)?;
                        ensure!(
                            stores[i].read_block(&block_id)? == data,
                            "destination verification failed"
                        );
                        nodes.push(targets[i]);
                    }
                    state.serial = state.serial.max(b.id).max(b.generation_stamp);
                    inode.blocks.push(Block {
                        id: b.id,
                        len: b.bytes,
                        generation_stamp: Some(b.generation_stamp),
                        nodes,
                    });
                }
            } else {
                ensure!(e.kind == "directory", "symlinks cannot be imported safely");
            }
            inode.import_acl(&e.acl)?;
            inode.xattrs.clone_from(&e.xattrs);
            state.files.insert(e.path.clone(), inode);
        }
        ensure!(
            state.serial < i64::MAX as u64 && state.txid < i64::MAX as u64,
            "invalid allocation watermark"
        );
        validate_state(&state)?;
        let nn = stage.path().join("nn");
        fs::create_dir(&nn)?;
        let db = Database::create(nn.join("namespace.redb"))?;
        storage::checkpoint(&db, &state, None, [0; 32])?;
        drop(db);
        drop(stores);
        snapshot.save(stage.path().join("migration.bin"))?;
        // Reopen from disk before publication to detect format or row errors.
        let reopened = Self::open(&nn, targets.to_vec())?;
        ensure!(
            reopened.registry.namespace().block_pool_id == state.pool,
            "reopen mismatch"
        );
        drop(reopened);
        #[cfg(unix)]
        {
            fs::File::open(&nn)?.sync_all()?;
            fs::File::open(stage.path())?.sync_all()?;
        }
        fs::create_dir(output)?;
        fs::rename(stage.path(), output.join("current"))?;
        #[cfg(unix)]
        {
            fs::File::open(output)?.sync_all()?;
            fs::File::open(parent)?.sync_all()?;
        }
        Ok(())
    }
}
