//! Incremental receiver storage. Data is written once; only a partial chunk's
//! checksum is replaced when the next packet extends it.
use crate::{BlockId, BlockStore, DataNodeError, META_VERSION, Result};
use std::{
    fs::{self, File, OpenOptions},
    io::{BufWriter, Seek, SeekFrom, Write},
    sync::atomic::{AtomicU64, Ordering},
};
static SESSION: AtomicU64 = AtomicU64::new(0);
pub(crate) struct StagedBlock {
    staging: BlockStore,
    id: BlockId,
    data: Option<File>,
    meta: Option<BufWriter<File>>,
    kind: i32,
    bpc: usize,
    len: u64,
    tail: Vec<u8>,
    #[cfg(test)]
    data_written: u64,
    #[cfg(test)]
    meta_written: u64,
}
impl StagedBlock {
    pub(crate) fn create(store: &BlockStore, id: &BlockId, kind: i32, bpc: usize) -> Result<Self> {
        if !(0..=2).contains(&kind) || bpc == 0 || bpc > 1024 * 1024 {
            return Err(DataNodeError::InvalidMeta("unsupported checksum".into()));
        }
        let root = store.staging(id)?.root.join(format!(
            "session-{}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos(),
            SESSION.fetch_add(1, Ordering::Relaxed)
        ));
        let staging = BlockStore::private(root, bpc)?;
        let (dp, mp) = staging.paths(id)?;
        fs::create_dir_all(dp.parent().expect("block pool directory"))?;
        let data = OpenOptions::new().write(true).create_new(true).open(dp)?;
        let meta = match OpenOptions::new().write(true).create_new(true).open(mp) {
            Ok(f) => f,
            Err(e) => {
                drop(data);
                if let Ok((dp, _)) = staging.paths(id) {
                    let _ = fs::remove_file(&dp);
                    if let Some(parent) = dp.parent() {
                        let _ = fs::remove_dir(parent);
                    }
                }
                let _ = fs::remove_dir(&staging.root);
                return Err(e.into());
            }
        };
        let mut writer = Self {
            staging,
            id: id.clone(),
            data: Some(data),
            meta: Some(BufWriter::with_capacity(64 * 1024, meta)),
            kind,
            bpc,
            len: 0,
            tail: vec![],
            #[cfg(test)]
            data_written: 0,
            #[cfg(test)]
            meta_written: 7,
        };
        let meta = writer.meta.as_mut().expect("open metadata");
        meta.write_all(&META_VERSION.to_be_bytes())?;
        meta.write_all(&[kind as u8])?;
        meta.write_all(&(bpc as u32).to_be_bytes())?;
        meta.flush()?;
        Ok(writer)
    }
    pub(crate) const fn len(&self) -> u64 {
        self.len
    }
    fn crc(&mut self, chunk: &[u8]) -> Result<()> {
        let crc = if self.kind == 1 {
            crc32fast::hash(chunk)
        } else {
            crc32c::crc32c(chunk)
        };
        self.meta
            .as_mut()
            .expect("open metadata")
            .write_all(&crc.to_be_bytes())?;
        #[cfg(test)]
        {
            self.meta_written += 4;
        }
        Ok(())
    }
    pub(crate) fn append(&mut self, mut bytes: &[u8], sync: bool) -> Result<()> {
        if self.len.saturating_add(bytes.len() as u64) > 128 * 1024 * 1024 {
            return Err(DataNodeError::InvalidMeta(
                "block exceeds 128 MiB limit".into(),
            ));
        }
        self.data.as_mut().expect("open data").write_all(bytes)?;
        #[cfg(test)]
        {
            self.data_written += bytes.len() as u64;
        }
        let new_len = self.len + bytes.len() as u64;
        if self.kind != 0 && !bytes.is_empty() {
            if !self.tail.is_empty() {
                self.meta
                    .as_mut()
                    .expect("open metadata")
                    .seek(SeekFrom::Start(7 + (self.len / self.bpc as u64) * 4))?;
                let n = (self.bpc - self.tail.len()).min(bytes.len());
                self.tail.extend_from_slice(&bytes[..n]);
                bytes = &bytes[n..];
                let tail = std::mem::take(&mut self.tail);
                self.crc(&tail)?;
                if tail.len() < self.bpc {
                    self.tail = tail;
                }
            }
            for chunk in bytes.chunks(self.bpc) {
                self.crc(chunk)?;
                if chunk.len() < self.bpc {
                    self.tail.extend_from_slice(chunk);
                }
            }
        }
        self.len = new_len;
        self.meta.as_mut().expect("open metadata").flush()?;
        if sync {
            self.sync()?;
        }
        Ok(())
    }
    fn sync(&mut self) -> Result<()> {
        let meta = self.meta.as_mut().expect("open metadata");
        meta.flush()?;
        self.data.as_ref().expect("open data").sync_all()?;
        meta.get_ref().sync_all()?;
        Ok(())
    }
    // The receiver retains this same-block guard through the downstream ACK and
    // publication. Never reacquire it here: that would deadlock terminal packets.
    pub(crate) fn finish(
        mut self,
        store: &BlockStore,
        _guard: &std::sync::MutexGuard<'_, ()>,
    ) -> Result<()> {
        self.sync()?;
        self.meta.take();
        self.data.take();
        store.publish_staging(&self.id, &self.staging, true)
    }
}
impl Drop for StagedBlock {
    fn drop(&mut self) {
        self.meta.take();
        self.data.take();
        if self.staging.root.join("COMMIT").exists() {
            return;
        }
        if let Ok((data, meta)) = self.staging.paths(&self.id) {
            let _ = fs::remove_file(data);
            let _ = fs::remove_file(meta.clone());
            if let Some(pool) = meta.parent() {
                let _ = fs::remove_dir(pool);
            }
        }
        let _ = fs::remove_dir(&self.staging.root);
        if let Some(parent) = self.staging.root.parent() {
            let _ = fs::remove_dir(parent);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn store(name: &str) -> BlockStore {
        let root =
            std::env::temp_dir().join(format!("dn-incremental-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        BlockStore::open(root, 512).unwrap()
    }
    #[test]
    fn partial_chunks_sync_and_linear_write_amplification() {
        for kind in [0, 1, 2] {
            let store = store(&format!("linear-{kind}"));
            let id = BlockId::new("BP-linear", 29, 31);
            let payload: Vec<_> = (0..8 * 1024 * 1024 + 137)
                .map(|i| (i % 251) as u8)
                .collect();
            let mut writer = StagedBlock::create(&store, &id, kind, 512).unwrap();
            let mut offset = 0;
            let mut packets = 0;
            for length in [1usize, 510, 2, 8193, 65537].into_iter().cycle() {
                if offset == payload.len() {
                    break;
                }
                let end = (offset + length).min(payload.len());
                writer
                    .append(&payload[offset..end], packets % 97 == 0)
                    .unwrap();
                offset = end;
                packets += 1;
                if packets < 8 {
                    assert_eq!(writer.staging.read_block(&id).unwrap(), payload[..offset]);
                }
                assert!(writer.tail.len() < 512);
            }
            assert_eq!(writer.data_written, payload.len() as u64);
            let metadata_limit = if kind == 0 {
                7
            } else {
                7 + 4 * (payload.len() as u64).div_ceil(512) + 4 * packets
            };
            assert!(
                writer.meta_written <= metadata_limit,
                "metadata bytes {} exceeded {}",
                writer.meta_written,
                metadata_limit
            );
            let staged_paths = writer.staging.paths(&id).unwrap();
            let lock = store.block_lock(&id).unwrap();
            let guard = lock.lock().unwrap();
            writer.finish(&store, &guard).unwrap();
            assert!(!staged_paths.0.exists());
            assert!(!staged_paths.1.exists());
            assert_eq!(store.read_block(&id).unwrap(), payload);
            let _ = fs::remove_dir_all(store.root_path());
        }
    }
    #[test]
    fn abandoned_writer_is_removed_and_same_identity_can_retry() {
        let store = store("abort");
        let id = BlockId::new("BP-abort", 9, 9);
        let paths;
        {
            let mut writer = StagedBlock::create(&store, &id, 2, 512).unwrap();
            writer.append(b"interrupted partial packet", true).unwrap();
            paths = writer.staging.paths(&id).unwrap();
            assert!(paths.0.exists());
            assert!(store.read_block(&id).is_err());
        }
        assert!(!paths.0.exists());
        assert!(!paths.1.exists());
        let mut retry = StagedBlock::create(&store, &id, 2, 512).unwrap();
        retry.append(b"successful retry", true).unwrap();
        let lock = store.block_lock(&id).unwrap();
        let guard = lock.lock().unwrap();
        retry.finish(&store, &guard).unwrap();
        assert_eq!(store.read_block(&id).unwrap(), b"successful retry");
        let _ = fs::remove_dir_all(store.root_path());
    }
}
