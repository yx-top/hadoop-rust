//! The local redb transaction is atomic. In replicated mode, the quorum is
//! authoritative, so an uncertain append or a failed cache write fences this process.
use super::*;
use crate::files::{Changes, Files};
use anyhow::{Context, ensure};
use hadoop_journal::NativeQuorum;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::io::Write;
use std::{collections::VecDeque, time::Duration};

// The digest inside HRNS0002 covers the *uncompressed* framed document.
// Journal history links hash the exact bytes transmitted to the quorum.
const MAX_LOGICAL: usize = 128 << 20;
const MAX_PHYSICAL: usize = 8 << 20;
const ZLIB_MAGIC: &[u8; 8] = b"HRNSZ001";
fn pack(tag: &str, value: &impl Serialize) -> Result<Vec<u8>> {
    let raw = encode(tag, value)?;
    ensure!(raw.len() <= MAX_LOGICAL, "journal document exceeds 128 MiB");
    if raw.len() < 64 << 10 {
        return Ok(raw);
    }
    let mut frame = ZLIB_MAGIC.to_vec();
    frame.extend_from_slice(&(raw.len() as u64).to_le_bytes());
    let mut encoder = flate2::write::ZlibEncoder::new(frame, flate2::Compression::fast());
    encoder.write_all(&raw)?;
    let compressed = encoder.finish()?;
    let best = if compressed.len() < raw.len() {
        compressed
    } else {
        raw
    };
    ensure!(
        best.len() <= MAX_PHYSICAL,
        "journal document exceeds 8 MiB after compression"
    );
    Ok(best)
}
fn unpack<T: DeserializeOwned>(tag: &str, bytes: &[u8]) -> Result<T> {
    ensure!(bytes.len() <= MAX_PHYSICAL, "oversized journal document");
    if !bytes.starts_with(ZLIB_MAGIC) {
        return decode(tag, bytes);
    }
    ensure!(bytes.len() > 16, "truncated compressed frame");
    let length = u64::from_le_bytes(bytes[8..16].try_into()?);
    ensure!(
        (41..=MAX_LOGICAL as u64).contains(&length),
        "invalid compressed document length"
    );
    let mut decoder = flate2::Decompress::new(true);
    let mut raw = Vec::with_capacity(length as usize + 1);
    let status = decoder.decompress_vec(&bytes[16..], &mut raw, flate2::FlushDecompress::Finish)?;
    ensure!(
        status == flate2::Status::StreamEnd
            && raw.len() as u64 == length
            && decoder.total_in() == (bytes.len() - 16) as u64,
        "truncated or trailing compressed document"
    );
    decode(tag, &raw)
}

#[test]
fn journal_codec_bounds_checksums_and_legacy_records() {
    let data = "replicated inode ".repeat(600_000);
    assert!(data.len() > MAX_PHYSICAL);
    let mut bytes = pack("edit", &data).unwrap();
    assert!(bytes.starts_with(ZLIB_MAGIC));
    assert_eq!(unpack::<String>("edit", &bytes).unwrap(), data);
    assert!(unpack::<String>("checkpoint", &bytes).is_err());
    assert!(unpack::<String>("edit", &bytes[..bytes.len() - 1]).is_err());
    bytes.push(0);
    assert!(unpack::<String>("edit", &bytes).is_err());
    bytes[8..16].copy_from_slice(&u64::MAX.to_le_bytes());
    assert!(unpack::<String>("edit", &bytes).is_err());
    let old = encode("edit", &"prior").unwrap();
    assert_eq!(unpack::<String>("edit", &old).unwrap(), "prior");
}

const INODES: TableDefinition<&str, &[u8]> = TableDefinition::new("inodes_v2");
const REPLIES: TableDefinition<&str, &[u8]> = TableDefinition::new("replies_v2");
const HEAD: &str = "head_v2";
type Digest32 = [u8; 32];
type Reply = (String, Vec<u8>);

pub struct Promotion<'a> {
    pub journals: Vec<SocketAddr>,
    pub cluster: &'a str,
    pub journal: &'a str,
    pub token: &'a str,
    /// Only for the very first start on an empty journal and an empty cache.
    pub initialize: bool,
    pub lease_duration: Option<Duration>,
}

#[derive(Serialize, Deserialize, Clone)]
struct Head {
    pool: String,
    #[serde(default)]
    imported: Option<hadoop_migration::StorageIdentity>,
    #[serde(default)]
    retired_generations: BTreeMap<u64, u64>,
    serial: u64,
    txid: u64,
    safe: bool,
    leases: BTreeMap<String, u64>,
    retired: BTreeMap<u64, Vec<SocketAddr>>,
    count: u64,
}
impl Head {
    fn of(s: &Namespace) -> Self {
        Self {
            pool: s.pool.clone(),
            imported: s.imported.clone(),
            retired_generations: s.retired_generations.clone(),
            serial: s.serial,
            txid: s.txid,
            safe: s.safe,
            leases: s.leases.clone(),
            retired: s.retired.clone(),
            count: s.files.len() as u64,
        }
    }
    fn install(self, s: &mut Namespace) {
        s.pool = self.pool;
        s.imported = self.imported;
        s.retired_generations = self.retired_generations;
        s.serial = self.serial;
        s.txid = self.txid;
        s.safe = self.safe;
        s.leases = self.leases;
        s.retired = self.retired;
    }
}

#[derive(Serialize, Deserialize)]
struct Manifest {
    head: Head,
    binding: Option<Digest32>,
    chain: Digest32,
    reply_order: Vec<String>,
}
#[derive(Serialize, Deserialize)]
struct Edit {
    head: Head,
    changes: Changes,
    reply: Option<Reply>,
    parent: Digest32,
    binding: Option<Digest32>,
}
fn encode(tag: &str, value: &impl Serialize) -> Result<Vec<u8>> {
    let mut buf = b"HRNS0002".to_vec();
    buf.resize(40, 0);
    serde_json::to_writer(&mut buf, value)?;
    let sum = Sha256::new()
        .chain_update(tag)
        .chain_update([0])
        .chain_update(&buf[40..])
        .finalize();
    buf[8..40].copy_from_slice(&sum);
    Ok(buf)
}
fn decode<T: DeserializeOwned>(tag: &str, bytes: &[u8]) -> Result<T> {
    ensure!(
        bytes.starts_with(b"HRNS0002") && bytes.len() > 40,
        "unknown or truncated namespace row"
    );
    let sum = Sha256::new()
        .chain_update(tag)
        .chain_update([0])
        .chain_update(&bytes[40..])
        .finalize();
    ensure!(bytes[8..40] == sum[..], "checksum mismatch for {tag}");
    Ok(serde_json::from_slice(&bytes[40..])?)
}
fn put_reply(replies: &mut VecDeque<Reply>, reply: &Option<Reply>) -> Option<String> {
    if let Some(reply) = reply {
        replies.push_back(reply.clone());
        if replies.len() > 512 {
            return replies.pop_front().map(|r| r.0);
        }
    }
    None
}
fn persist(
    db: &Database,
    manifest: &Manifest,
    changes: &Changes,
    replies: &[Reply],
    evict: Option<&str>,
) -> Result<()> {
    let w = db.begin_write()?;
    {
        let mut table = w.open_table(INODES)?;
        for (path, inode) in changes {
            match inode {
                Some(inode) => {
                    table.insert(path.as_str(), encode(path, inode)?.as_slice())?;
                }
                None => {
                    table.remove(path.as_str())?;
                }
            }
        }
        let mut saved = w.open_table(REPLIES)?;
        if let Some(key) = evict {
            saved.remove(key)?;
        }
        for (key, body) in replies {
            saved.insert(key.as_str(), encode(key, body)?.as_slice())?;
        }
        let mut t = w.open_table(STATE)?;
        t.insert(HEAD, encode(HEAD, manifest)?.as_slice())?;
        t.remove("current")?;
    }
    w.commit()?;
    Ok(())
}
fn all(s: &Namespace) -> Changes {
    s.files
        .iter()
        .map(|(p, f)| (p.clone(), Some(f.clone())))
        .collect()
}
pub(crate) fn checkpoint(
    db: &Database,
    s: &Namespace,
    binding: Option<Digest32>,
    chain: Digest32,
) -> Result<()> {
    let manifest = Manifest {
        head: Head::of(s),
        binding,
        chain,
        reply_order: s.replies.iter().map(|r| r.0.clone()).collect(),
    };
    persist(
        db,
        &manifest,
        &all(s),
        &s.replies.iter().cloned().collect::<Vec<_>>(),
        None,
    )
}
fn restore(db: &Database, binding: Option<Digest32>) -> Result<(Namespace, Digest32)> {
    let r = db.begin_read()?;
    let table = r.open_table(STATE)?;
    let Some(meta) = table.get(HEAD)? else {
        ensure!(
            binding.is_none(),
            "standalone namespace cannot join a quorum"
        );
        let data = table.get("current")?.context("missing namespace state")?;
        let state = decode_state(data.value())?;
        checkpoint(db, &state, None, [0; 32])?;
        return Ok((state, [0; 32]));
    };
    let manifest: Manifest = decode(HEAD, meta.value())?;
    ensure!(
        manifest.binding == binding,
        "journal mode or membership differs from durable namespace"
    );
    let mut state = Namespace::fresh();
    state.files = Files::default();
    for row in r.open_table(INODES)?.iter()? {
        let (k, v) = row?;
        state
            .files
            .insert(k.value().to_owned(), decode(k.value(), v.value())?);
    }
    let replies = r.open_table(REPLIES)?;
    ensure!(manifest.reply_order.len() <= 512, "invalid retry cache");
    for key in manifest.reply_order {
        let v = replies.get(key.as_str())?.context("missing retry entry")?;
        state
            .replies
            .push_back((key.clone(), decode(&key, v.value())?));
    }
    ensure!(
        manifest.head.count == state.files.len() as u64,
        "missing inode rows"
    );
    manifest.head.install(&mut state);
    validate_state(&state)?;
    Ok((state, manifest.chain))
}

pub(crate) struct Durable {
    db: Database,
    quorum: Option<NativeQuorum>,
    binding: Option<Digest32>,
    chain: Digest32,
    fenced: bool,
    leased: bool,
    checkpoint_slot: u64,
}
impl Durable {
    pub fn open(path: &Path, promote: Option<Promotion<'_>>) -> Result<(Self, Namespace)> {
        std::fs::create_dir_all(path)?;
        let file = path.join("namespace.redb");
        let binding = promote.as_ref().map(|p| {
            let mut nodes = p.journals.clone();
            nodes.sort();
            Sha256::digest(
                serde_json::to_vec(&(p.cluster, p.journal, nodes)).expect("address list"),
            )
            .into()
        });
        let existing = file.try_exists()?;
        let db = if existing {
            Some(Database::open(&file)?)
        } else {
            ensure!(
                std::fs::read_dir(path)?.next().is_none(),
                "refusing to initialize in a nonempty directory"
            );
            None
        };
        let (mut state, mut chain) = match &db {
            Some(db) => restore(db, binding)?,
            None => (Namespace::fresh(), [0; 32]),
        };
        let mut quorum = None;
        let leased = promote.as_ref().is_some_and(|p| p.lease_duration.is_some());
        let mut checkpoint_slot = 0;
        if let Some(p) = promote {
            let mut q = if let Some(duration) = p.lease_duration {
                NativeQuorum::acquire_leased(p.journals, p.cluster, p.journal, p.token, duration)?
            } else {
                NativeQuorum::create_or_recover(p.journals, p.cluster, p.journal, p.token)?
            };
            if q.last_txid() == 0 {
                ensure!(
                    p.initialize && !existing,
                    "refusing to create a missing journal without explicit initialization"
                );
                let genesis = Edit {
                    head: Head::of(&state),
                    changes: all(&state),
                    reply: None,
                    parent: chain,
                    binding,
                };
                let bytes = pack("edit", &genesis)?;
                chain = Sha256::digest(&bytes).into();
                ensure!(q.append(bytes)? == 1, "invalid genesis slot");
            } else {
                ensure!(
                    !p.initialize,
                    "refusing to initialize a journal containing transactions"
                );
                let mut from = if existing {
                    state.txid.checked_add(1).context("txid overflow")?
                } else {
                    1
                };
                ensure!(q.last_txid() >= from, "local cache is ahead of journal");
                let mut verify = existing;
                let mut pending = Changes::new();
                if let Some(img) = q.checkpoint_image()? {
                    checkpoint_slot = img.txid;
                    ensure!(
                        checkpoint_slot <= q.last_txid() && checkpoint_slot > 0,
                        "invalid checkpoint slot"
                    );
                    let snap: Snapshot = unpack("checkpoint", &img.records)?;
                    ensure!(
                        Some(snap.binding) == binding
                            && snap.state.txid.checked_add(1) == Some(checkpoint_slot),
                        "checkpoint identity mismatch"
                    );
                    validate_state(&snap.state)?;
                    if existing {
                        ensure!(state.pool == snap.state.pool, "checkpoint pool mismatch");
                        if from == checkpoint_slot {
                            ensure!(chain == snap.chain, "checkpoint digest mismatch");
                        }
                    }
                    if !existing || from <= checkpoint_slot {
                        if existing {
                            pending.extend(state.files.keys().map(|k| (k.clone(), None)));
                            pending.extend(all(&snap.state));
                        }
                        state = snap.state;
                        chain = snap.chain;
                        from = checkpoint_slot
                            .checked_add(1)
                            .context("checkpoint txid overflow")?;
                        verify = false;
                    }
                }
                while from <= q.last_txid() {
                    if leased && from.is_multiple_of(16) {
                        q.renew_lease()?;
                    }
                    let page = q.committed_page(from, 1)?;
                    ensure!(!page.is_empty(), "journal hole");
                    for t in page {
                        ensure!(t.txid == from, "journal slot gap");
                        from = from.checked_add(1).context("journal exhausted")?;
                        let digest: Digest32 = Sha256::digest(&t.records).into();
                        if verify {
                            ensure!(chain == digest, "local cache has divergent history");
                            verify = false;
                            continue;
                        }
                        let e: Edit = unpack("edit", &t.records)?;
                        ensure!(
                            e.binding == binding && e.parent == chain && e.head.txid == t.txid - 1,
                            "invalid namespace journal chain"
                        );
                        ensure!(
                            t.txid == 1
                                || (state.pool == e.head.pool && state.serial <= e.head.serial),
                            "namespace identity or serial regression"
                        );
                        if existing {
                            pending.extend(e.changes.clone());
                        }
                        state.files.install(e.changes);
                        ensure!(
                            state.files.len() as u64 == e.head.count,
                            "journal inode count mismatch"
                        );
                        e.head.install(&mut state);
                        put_reply(&mut state.replies, &e.reply);
                        chain = digest;
                    }
                }
                ensure!(
                    !verify && from - 1 == q.last_txid(),
                    "incomplete journal replay"
                );
                validate_state(&state)?;
                if let Some(db) = &db {
                    let manifest = Manifest {
                        head: Head::of(&state),
                        binding,
                        chain,
                        reply_order: state.replies.iter().map(|r| r.0.clone()).collect(),
                    };
                    persist(
                        db,
                        &manifest,
                        &pending,
                        &state.replies.iter().cloned().collect::<Vec<_>>(),
                        None,
                    )?;
                }
            }
            q.check_active()?;
            quorum = Some(q);
        }
        let db = match db {
            Some(db) => db,
            None => {
                let lock = std::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create_new(true)
                    .open(&file)?;
                let db = Database::builder().create_file(lock)?;
                checkpoint(&db, &state, binding, chain)?;
                #[cfg(unix)]
                std::fs::File::open(path)?.sync_all()?;
                db
            }
        };
        Ok((
            Self {
                db,
                quorum,
                binding,
                chain,
                fenced: false,
                leased,
                checkpoint_slot,
            },
            state,
        ))
    }
    fn verify_lease(&self) -> Result<()> {
        ensure!(
            !self.fenced
                && (!self.leased || self.quorum.as_ref().is_some_and(NativeQuorum::lease_valid)),
            "NameNode fenced or lease expired"
        );
        Ok(())
    }
    fn renew(&mut self) -> Result<()> {
        self.verify_lease()?;
        if self.leased {
            self.fenced = true;
            self.quorum
                .as_mut()
                .context("missing lease quorum")?
                .renew_lease()?;
            self.fenced = false;
        }
        Ok(())
    }
    pub fn catch_up(&mut self) -> Result<()> {
        ensure!(!self.fenced, "NameNode fenced, recovery required");
        if let Some(q) = &mut self.quorum
            && let Err(err) = q.catch_up()
        {
            self.fenced = true;
            return Err(err.into());
        }
        Ok(())
    }
    pub fn check(&mut self) -> Result<()> {
        self.verify_lease()?;
        ensure!(!self.fenced, "NameNode fenced, recovery required");
        if let Some(q) = &mut self.quorum
            && let Err(err) = q.check_active()
        {
            self.fenced = true;
            return Err(err.into());
        }
        Ok(())
    }
    fn commit(&mut self, state: &mut Namespace, reply: Option<Reply>) -> Result<()> {
        self.verify_lease()?;
        let changes = state
            .files
            .before()
            .keys()
            .map(|p| (p.clone(), state.files.get(p).cloned()))
            .collect();
        let e = Edit {
            changes,
            head: Head::of(state),
            reply,
            parent: self.chain,
            binding: self.binding,
        };
        let mut chain = self.chain;
        if let Some(q) = &mut self.quorum {
            let bytes = pack("edit", &e)?;
            chain = Sha256::digest(&bytes).into();
            let slot = state.txid.checked_add(1).context("journal exhausted")?;
            self.fenced = true;
            ensure!(q.append(bytes)? == slot, "journal slot mismatch");
        }
        self.fenced = true;
        let evict = put_reply(&mut state.replies, &e.reply);
        let manifest = Manifest {
            head: e.head,
            binding: self.binding,
            chain,
            reply_order: state.replies.iter().map(|r| r.0.clone()).collect(),
        };
        persist(
            &self.db,
            &manifest,
            &e.changes,
            e.reply.as_slice(),
            evict.as_deref(),
        )?;
        self.chain = chain;
        self.fenced = false;
        Ok(())
    }
}
#[derive(Serialize, Deserialize)]
struct Snapshot {
    binding: Digest32,
    chain: Digest32,
    state: Namespace,
}
impl NameNode {
    pub fn maintain(&self, interval: u64) -> Result<()> {
        let mut d = self
            .storage
            .lock()
            .map_err(|_| anyhow!("storage poisoned"))?;
        d.renew()?;
        if interval == 0
            || d.quorum
                .as_ref()
                .is_none_or(|q| q.last_txid().saturating_sub(d.checkpoint_slot) < interval)
        {
            return Ok(());
        }
        drop(d);
        // The RPC thread may be waiting on a slow replica. Never block
        // renewal on that state lock while waiting to schedule a snapshot.
        let s = match self.state.try_lock() {
            Ok(s) => s,
            Err(std::sync::TryLockError::WouldBlock) => return Ok(()),
            Err(_) => return Err(anyhow!("state poisoned")),
        };
        let slot = self.save_locked(&s)?;
        eprintln!("journal checkpoint committed slot={slot}");
        Ok(())
    }
    pub fn save_checkpoint(&self) -> Result<u64> {
        let s = self.state.lock().map_err(|_| anyhow!("state poisoned"))?;
        self.save_locked(&s)
    }
    fn save_locked(&self, s: &Namespace) -> Result<u64> {
        let mut d = self
            .storage
            .lock()
            .map_err(|_| anyhow!("storage poisoned"))?;
        d.check()?;
        let records = pack(
            "checkpoint",
            &Snapshot {
                binding: d.binding.context("checkpoint requires journal")?,
                chain: d.chain,
                state: s.clone(),
            },
        )?;
        d.verify_lease()?;
        d.fenced = true;
        let slot = d
            .quorum
            .as_mut()
            .context("missing quorum")?
            .checkpoint(records)?;
        ensure!(
            s.txid.checked_add(1) == Some(slot),
            "checkpoint slot does not match state"
        );
        d.checkpoint_slot = slot;
        d.fenced = false;
        Ok(slot)
    }
    pub fn epoch(&self) -> Result<u64> {
        let d = self
            .storage
            .lock()
            .map_err(|_| anyhow!("storage poisoned"))?;
        d.verify_lease()?;
        Ok(d.quorum.as_ref().map_or(0, NativeQuorum::epoch))
    }
    pub fn catch_up_journals(&self) -> Result<()> {
        self.storage
            .lock()
            .map_err(|_| anyhow!("storage poisoned"))?
            .catch_up()
    }
    pub(crate) fn active(&self) -> Result<()> {
        self.storage
            .lock()
            .map_err(|_| anyhow!("storage poisoned"))?
            .check()
    }
    pub(crate) fn transact<T>(
        &self,
        state: &mut Namespace,
        change: impl FnOnce(&mut Namespace) -> Result<(T, Option<Reply>)>,
    ) -> Result<T> {
        let before = Head::of(state);
        state.files.begin();
        let result = (|| {
            let (value, reply) = change(state)?;
            state.txid = state
                .txid
                .checked_add(1)
                .context("namespace txid exhausted")?;
            self.storage
                .lock()
                .map_err(|_| anyhow!("storage poisoned"))?
                .commit(state, reply)?;
            Ok(value)
        })();
        state.files.finish(result.is_ok());
        if result.is_err() {
            before.install(state);
        }
        result
    }
}
