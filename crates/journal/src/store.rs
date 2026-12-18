use crate::hdfs::{NamespaceInfoProto, qjournal::*};
use fs2::FileExt;
use hadoop_ipc::{Request, RpcError};
use prost::Message;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs::{File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::Path,
};
pub const PROTOCOL: &str = "org.apache.hadoop.hdfs.qjournal.protocol.QJournalProtocol";
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{0}")]
    Invalid(String),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error("protobuf: {0}")]
    Proto(#[from] prost::DecodeError),
    #[error("quorum failed: {successes}/{total} nodes: {details:?}")]
    Quorum {
        successes: usize,
        total: usize,
        details: Vec<String>,
    },
}
pub type Result<T> = std::result::Result<T, Error>;
fn ensure(ok: bool, message: &str) -> Result<()> {
    if ok {
        Ok(())
    } else {
        Err(Error::Invalid(message.into()))
    }
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Batch {
    pub first: u64,
    pub count: u32,
    pub records: Vec<u8>,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Segment {
    pub start: u64,
    pub end: u64,
    pub finalized: bool,
    pub writer_epoch: u64,
    pub batches: Vec<Batch>,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct State {
    pub journal_id: String,
    pub namespace: Vec<u8>,
    pub epoch: u64,
    pub serial: Option<u64>,
    pub committed: u64,
    pub segments: BTreeMap<u64, Segment>,
    #[serde(default)]
    pub native: Option<crate::native::NativeState>,
}
pub struct Journal {
    pub(crate) native_database: redb::Database,
    pub(crate) native_lease_clock: crate::native_storage::LeaseClock,
    pub(crate) native_nonce: Vec<u8>,
    pub(crate) native_seen: BTreeMap<Vec<u8>, u64>,
    file: File,
    _lock: File,
    pub(crate) state: State,
    failed: bool,
}
impl Journal {
    pub fn open(directory: impl AsRef<Path>) -> Result<Self> {
        std::fs::create_dir_all(directory.as_ref())?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(directory.as_ref().join("journal.lock"))?;
        lock.try_lock_exclusive()?;
        let path = directory.as_ref().join("journal.frames");
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&path)?;
        let mut state = State::default();
        let mut offset = 0u64;
        let size = file.metadata()?.len();
        while offset < size {
            let mut header = [0; 8];
            if size - offset < 8 {
                file.set_len(offset)?;
                file.sync_all()?;
                break;
            }
            file.read_exact(&mut header)?;
            let length = u32::from_be_bytes(header[..4].try_into().unwrap()) as usize;
            let checksum = u32::from_be_bytes(header[4..].try_into().unwrap());
            ensure(length <= 64 * 1024 * 1024, "journal frame exceeds 64 MiB")?;
            if size - offset - 8 < length as u64 {
                file.set_len(offset)?;
                file.sync_all()?;
                break;
            }
            let mut bytes = vec![0; length];
            file.read_exact(&mut bytes)?;
            ensure(
                crc32fast::hash(&bytes) == checksum,
                "journal checksum mismatch",
            )?;
            state = serde_json::from_slice(&bytes)?;
            offset += 8 + length as u64;
        }
        file.seek(SeekFrom::End(0))?;
        ensure(
            state.native.is_none(),
            "experimental frame-backed native log requires explicit migration; refusing empty replacement",
        )?;
        let native_database = redb::Database::builder()
            .set_cache_size(32 * 1024 * 1024)
            .create(directory.as_ref().join("native.redb"))
            .map_err(|e| Error::Invalid(e.to_string()))?;
        // Persist the log/lock directory entries as well as file contents on Unix.
        #[cfg(unix)]
        File::open(directory.as_ref())?.sync_all()?;
        let mut native_nonce = vec![0; 32];
        getrandom::fill(&mut native_nonce).map_err(|e| Error::Invalid(e.to_string()))?;
        Ok(Self {
            native_nonce,
            native_seen: BTreeMap::new(),
            native_database,
            native_lease_clock: Default::default(),
            file,
            _lock: lock,
            state,
            failed: false,
        })
    }
    pub fn state(&self) -> &State {
        &self.state
    }
    pub(crate) fn save(&mut self, next: State) -> Result<()> {
        ensure(!self.failed, "journal storage failed; restart required")?;
        let bytes = serde_json::to_vec(&next)?;
        ensure(
            bytes.len() <= 64 * 1024 * 1024,
            "journal state exceeds 64 MiB",
        )?;
        let result = (|| {
            self.file.write_all(&(bytes.len() as u32).to_be_bytes())?;
            self.file
                .write_all(&crc32fast::hash(&bytes).to_be_bytes())?;
            self.file.write_all(&bytes)?;
            self.file.sync_all()
        })();
        if let Err(e) = result {
            self.failed = true;
            return Err(e.into());
        }
        self.state = next;
        Ok(())
    }
    fn jid(&self, jid: &JournalIdProto) -> Result<()> {
        ensure(!self.state.namespace.is_empty(), "journal not formatted")?;
        ensure(
            jid.identifier == self.state.journal_id,
            "journal ID mismatch",
        )
    }
    fn checked(&self, info: &RequestInfoProto) -> Result<State> {
        self.jid(&info.journal_id)?;
        ensure(info.epoch == self.state.epoch, "epoch fenced")?;
        ensure(
            self.state.serial.is_none_or(|s| info.ipc_serial_number > s),
            "out-of-order IPC serial",
        )?;
        let mut state = self.state.clone();
        state.serial = Some(info.ipc_serial_number);
        if let Some(c) = info.committed_tx_id {
            state.committed = state.committed.max(c)
        }
        Ok(state)
    }
    pub fn format(
        &mut self,
        jid: &JournalIdProto,
        ns: &NamespaceInfoProto,
        force: bool,
    ) -> Result<()> {
        ensure(
            force || self.state.namespace.is_empty(),
            "journal already formatted",
        )?;
        ensure(
            !jid.identifier.is_empty()
                && !jid.identifier.contains('/')
                && !jid.identifier.contains('\\')
                && jid.identifier != "..",
            "invalid journal ID",
        )?;
        self.save(State {
            journal_id: jid.identifier.clone(),
            namespace: ns.encode_to_vec(),
            ..State::default()
        })
    }
    pub fn new_epoch(
        &mut self,
        jid: &JournalIdProto,
        ns: &NamespaceInfoProto,
        epoch: u64,
    ) -> Result<Option<u64>> {
        self.jid(jid)?;
        let old = NamespaceInfoProto::decode(self.state.namespace.as_slice())?;
        ensure(
            old.storage_info.namespce_id == ns.storage_info.namespce_id
                && old.storage_info.cluster_id == ns.storage_info.cluster_id
                && old.storage_info.c_time == ns.storage_info.c_time
                && old.block_pool_id == ns.block_pool_id,
            "namespace mismatch",
        )?;
        ensure(epoch > self.state.epoch, "epoch must increase")?;
        let mut state = self.state.clone();
        state.epoch = epoch;
        state.serial = None;
        let last = state.segments.keys().next_back().copied();
        self.save(state)?;
        Ok(last)
    }
    pub fn start(&mut self, info: &RequestInfoProto, txid: u64) -> Result<()> {
        let mut state = self.checked(info)?;
        ensure(txid > 0, "txid must be positive")?;
        ensure(
            !state.segments.contains_key(&txid),
            "segment already exists",
        )?;
        if let Some((_, last)) = state.segments.last_key_value() {
            ensure(
                last.finalized,
                "previous segment needs recovery/finalization",
            )?;
            ensure(
                last.end.checked_add(1) == Some(txid),
                "noncontiguous segment txid",
            )?;
        }
        state.segments.insert(
            txid,
            Segment {
                start: txid,
                end: txid - 1,
                writer_epoch: info.epoch,
                ..Segment::default()
            },
        );
        self.save(state)
    }
    pub fn append(&mut self, request: &JournalRequestProto) -> Result<()> {
        let mut state = self.checked(&request.req_info)?;
        ensure(
            request.num_txns > 0 && !request.records.is_empty(),
            "empty journal batch",
        )?;
        let segment = state
            .segments
            .get_mut(&request.segment_txn_id)
            .ok_or_else(|| Error::Invalid("unknown segment".into()))?;
        ensure(
            !segment.finalized && segment.writer_epoch == request.req_info.epoch,
            "segment is finalized or belongs to older writer",
        )?;
        ensure(
            segment.end.checked_add(1) == Some(request.first_txn_id),
            "noncontiguous transaction ID",
        )?;
        segment.end = request
            .first_txn_id
            .checked_add(u64::from(request.num_txns) - 1)
            .ok_or_else(|| Error::Invalid("txid overflow".into()))?;
        segment.batches.push(Batch {
            first: request.first_txn_id,
            count: request.num_txns,
            records: request.records.clone(),
        });
        self.save(state)
    }
    pub fn finalize(&mut self, info: &RequestInfoProto, start: u64, end: u64) -> Result<()> {
        let mut state = self.checked(info)?;
        let segment = state
            .segments
            .get_mut(&start)
            .ok_or_else(|| Error::Invalid("unknown segment".into()))?;
        ensure(segment.end == end && end >= start, "segment end mismatch")?;
        ensure(
            segment.writer_epoch == info.epoch,
            "old segment requires recovery; unsupported",
        )?;
        segment.finalized = true;
        self.save(state)
    }
    pub fn handle(&mut self, request: Request) -> std::result::Result<Vec<u8>, RpcError> {
        if request.protocol != PROTOCOL {
            return Err(RpcError::new(
                "org.apache.hadoop.ipc.RpcNoSuchProtocolException",
                request.protocol,
            ));
        }
        if request.protocol_version != 1 {
            return Err(RpcError::new(
                "org.apache.hadoop.ipc.RPC$VersionMismatch",
                "QJournal version must be 1",
            ));
        }
        self.dispatch(&request.method, &request.message)
            .map_err(|e| RpcError::new("java.io.IOException", e.to_string()))
    }
    fn dispatch(&mut self, method: &str, bytes: &[u8]) -> Result<Vec<u8>> {
        match method {
            "isFormatted" => {
                let r = IsFormattedRequestProto::decode(bytes)?;
                let formatted =
                    !self.state.namespace.is_empty() && self.state.journal_id == r.jid.identifier;
                Ok(IsFormattedResponseProto {
                    is_formatted: formatted,
                }
                .encode_to_vec())
            }
            "format" => {
                let r = FormatRequestProto::decode(bytes)?;
                self.format(&r.jid, &r.ns_info, r.force.unwrap_or(false))?;
                Ok(FormatResponseProto {}.encode_to_vec())
            }
            "getJournalState" => {
                let r = GetJournalStateRequestProto::decode(bytes)?;
                self.jid(&r.jid)?;
                Ok(GetJournalStateResponseProto {
                    last_promised_epoch: self.state.epoch,
                    http_port: 0,
                    from_url: None,
                }
                .encode_to_vec())
            }
            "newEpoch" => {
                let r = NewEpochRequestProto::decode(bytes)?;
                let last = self.new_epoch(&r.jid, &r.ns_info, r.epoch)?;
                Ok(NewEpochResponseProto {
                    last_segment_tx_id: last,
                }
                .encode_to_vec())
            }
            "startLogSegment" => {
                let r = StartLogSegmentRequestProto::decode(bytes)?;
                self.start(&r.req_info, r.txid)?;
                Ok(StartLogSegmentResponseProto {}.encode_to_vec())
            }
            "journal" => {
                let r = JournalRequestProto::decode(bytes)?;
                self.append(&r)?;
                Ok(JournalResponseProto {}.encode_to_vec())
            }
            "finalizeLogSegment" => {
                let r = FinalizeLogSegmentRequestProto::decode(bytes)?;
                self.finalize(&r.req_info, r.start_tx_id, r.end_tx_id)?;
                Ok(FinalizeLogSegmentResponseProto {}.encode_to_vec())
            }
            "heartbeat" => {
                let r = HeartbeatRequestProto::decode(bytes)?;
                let state = self.checked(&r.req_info)?;
                self.save(state)?;
                Ok(HeartbeatResponseProto {}.encode_to_vec())
            }
            "getEditLogManifest" => {
                let r = GetEditLogManifestRequestProto::decode(bytes)?;
                self.jid(&r.jid)?;
                let logs = self
                    .state
                    .segments
                    .values()
                    .filter(|s| {
                        s.end >= r.since_tx_id && (s.finalized || r.in_progress_ok.unwrap_or(false))
                    })
                    .map(|s| crate::hdfs::RemoteEditLogProto {
                        start_tx_id: s.start,
                        end_tx_id: s.end,
                        is_in_progress: Some(!s.finalized),
                    })
                    .collect();
                Ok(GetEditLogManifestResponseProto {
                    manifest: crate::hdfs::RemoteEditLogManifestProto {
                        logs,
                        committed_txn_id: Some(self.state.committed),
                    },
                    http_port: 0,
                    from_url: None,
                }
                .encode_to_vec())
            }
            _ => Err(Error::Invalid(format!(
                "unsupported QJournal method {method}"
            ))),
        }
    }
}
