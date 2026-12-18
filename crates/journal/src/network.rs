use crate::{
    Error, Journal, PROTOCOL, Result,
    hdfs::{NamespaceInfoProto, qjournal::*},
};
use prost::Message;
use std::{
    collections::BTreeSet,
    net::{SocketAddr, TcpListener, TcpStream},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, JoinHandle},
    time::Duration,
};
/// A stoppable IPC listener. Stores are serialized under a mutex and sync before reply.
pub struct JournalServer {
    pub address: SocketAddr,
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}
impl JournalServer {
    pub fn start(address: SocketAddr, journal: Journal) -> Result<Self> {
        Self::start_impl(address, journal, None)
    }
    /// Native-only authenticated endpoint. Classic SIMPLE RPC is disabled here.
    pub fn start_secure(
        address: SocketAddr,
        journal: Journal,
        shared_token: impl AsRef<str>,
    ) -> Result<Self> {
        let key = shared_token.as_ref().as_bytes().to_vec();
        if !(32..=4096).contains(&key.len()) {
            return Err(Error::Invalid(
                "native key must contain 32..4096 bytes".into(),
            ));
        }
        if !journal.state().namespace.is_empty() {
            return Err(Error::Invalid("native authenticated mode requires a storage directory separate from classic formatted QJournal".into()));
        }
        Self::start_impl(address, journal, Some(key))
    }
    fn start_impl(address: SocketAddr, journal: Journal, key: Option<Vec<u8>>) -> Result<Self> {
        let listener = TcpListener::bind(address)?;
        listener.set_nonblocking(true)?;
        let address = listener.local_addr()?;
        let stop = Arc::new(AtomicBool::new(false));
        let stopped = stop.clone();
        let journal = Arc::new(Mutex::new(journal));
        let worker = thread::spawn(move || {
            let mut workers = Vec::new();
            while !stopped.load(Ordering::Acquire) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        // Windows accepts can inherit a nonblocking listener's mode.
                        if stream.set_nonblocking(false).is_err() {
                            continue;
                        }
                        if workers.len() >= 16 {
                            drop(stream);
                            continue;
                        }
                        let journal = journal.clone();
                        let key = key.clone();
                        let config = hadoop_ipc::ServerConfig {
                            read_timeout: Some(if key.is_some() {
                                Duration::from_secs(3)
                            } else {
                                Duration::from_millis(500)
                            }),
                            write_timeout: Some(if key.is_some() {
                                Duration::from_secs(10)
                            } else {
                                Duration::from_secs(2)
                            }),
                            max_frame_len: 16 * 1024 * 1024,
                            max_requests_per_connection: if key.is_some() { 64 } else { 100_000 },
                        };
                        workers.push(thread::spawn(move || {
                            let result = hadoop_ipc::serve_connection(stream, &config, |r| {
                                let mut journal = journal.lock().map_err(|_| {
                                    hadoop_ipc::RpcError::new(
                                        "java.io.IOException",
                                        "journal lock poisoned",
                                    )
                                })?;
                                match key.as_deref() {
                                    Some(_) if r.protocol_version != 1 => {
                                        Err(hadoop_ipc::RpcError::new(
                                            "org.apache.hadoop.ipc.RPC$VersionMismatch",
                                            "native journal version must be 1",
                                        ))
                                    }
                                    Some(key)
                                        if r.protocol == crate::native::NATIVE_PROTOCOL
                                            && r.method == "nativeChallenge" =>
                                    {
                                        journal.native_challenge(&r.message, key).map_err(|e| {
                                            hadoop_ipc::RpcError::new(
                                                "java.io.IOException",
                                                e.to_string(),
                                            )
                                        })
                                    }
                                    Some(key)
                                        if r.protocol == crate::native::NATIVE_PROTOCOL
                                            && r.method == "nativeLog" =>
                                    {
                                        journal.native_rpc(&r.message, key).map_err(|e| {
                                            hadoop_ipc::RpcError::new(
                                                "java.io.IOException",
                                                e.to_string(),
                                            )
                                        })
                                    }
                                    Some(_) => Err(hadoop_ipc::RpcError::new(
                                        "org.apache.hadoop.security.AccessControlException",
                                        "native-only endpoint requires authenticated nativeLog",
                                    )),
                                    None => journal.handle(r),
                                }
                            });
                            if let Err(error) = result {
                                eprintln!("journal connection ended: {error}");
                            }
                        }));
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5))
                    }
                    Err(_) => break,
                }
                let mut i = 0;
                while i < workers.len() {
                    if workers[i].is_finished() {
                        let _ = workers.swap_remove(i).join();
                    } else {
                        i += 1
                    }
                }
            }
            for worker in workers {
                let _ = worker.join();
            }
        });
        Ok(Self {
            address,
            stop,
            thread: Some(worker),
        })
    }
    pub fn shutdown(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(worker) = self.thread.take() {
            let _ = worker.join();
        }
    }
}
impl Drop for JournalServer {
    fn drop(&mut self) {
        self.shutdown()
    }
}
pub fn call<M: Message, R: Message + Default>(
    address: SocketAddr,
    method: &str,
    request: &M,
) -> Result<R> {
    let stream = TcpStream::connect_timeout(&address, Duration::from_millis(400))?;
    let config = hadoop_ipc::ClientConfig {
        read_timeout: Some(Duration::from_secs(2)),
        write_timeout: Some(Duration::from_secs(2)),
        max_frame_len: 16 * 1024 * 1024,
        ..Default::default()
    };
    let mut client = hadoop_ipc::Client::from_stream(stream, PROTOCOL, "journal-writer", config)
        .map_err(|e| Error::Invalid(e.to_string()))?;
    let response = client
        .call(method, &request.encode_to_vec())
        .map_err(|e| Error::Invalid(e.to_string()))?;
    Ok(R::decode(response.as_slice())?)
}
/// Fixed membership majority writer. A failed mutation poisons the writer because
/// a minority may have durably accepted it; instantiate/recover explicitly.
pub struct QuorumJournal {
    addresses: Vec<SocketAddr>,
    pub jid: JournalIdProto,
    namespace: NamespaceInfoProto,
    epoch: u64,
    serial: u64,
    segment: Option<u64>,
    next_txid: u64,
    committed: u64,
    poisoned: bool,
}
impl QuorumJournal {
    pub fn new(
        addresses: Vec<SocketAddr>,
        journal_id: impl Into<String>,
        namespace: NamespaceInfoProto,
    ) -> Result<Self> {
        let unique: BTreeSet<_> = addresses.iter().collect();
        if addresses.len() < 3 || unique.len() != addresses.len() {
            return Err(Error::Invalid(
                "quorum requires at least three distinct nodes".into(),
            ));
        }
        Ok(Self {
            addresses,
            jid: JournalIdProto {
                identifier: journal_id.into(),
            },
            namespace,
            epoch: 0,
            serial: 0,
            segment: None,
            next_txid: 0,
            committed: 0,
            poisoned: false,
        })
    }
    fn quorum<M: Message, R: Message + Default>(
        &mut self,
        method: &str,
        request: &M,
    ) -> Result<Vec<R>> {
        if self.poisoned {
            return Err(Error::Invalid(
                "writer poisoned after uncertain quorum; recovery required".into(),
            ));
        }
        let mut responses = Vec::new();
        let mut errors = Vec::new();
        for address in &self.addresses {
            match call::<M, R>(*address, method, request) {
                Ok(value) => responses.push(value),
                Err(e) => errors.push(format!("{address}: {e}")),
            }
        }
        if responses.len() > self.addresses.len() / 2 {
            Ok(responses)
        } else {
            self.poisoned = true;
            Err(Error::Quorum {
                successes: responses.len(),
                total: self.addresses.len(),
                details: errors,
            })
        }
    }
    pub fn format(&mut self) -> Result<()> {
        let request = FormatRequestProto {
            jid: self.jid.clone(),
            ns_info: self.namespace.clone(),
            name_service_id: None,
            force: Some(false),
        };
        self.quorum::<_, FormatResponseProto>("format", &request)?;
        Ok(())
    }
    pub fn new_epoch(&mut self, epoch: u64) -> Result<()> {
        let request = NewEpochRequestProto {
            jid: self.jid.clone(),
            ns_info: self.namespace.clone(),
            epoch,
            name_service_id: None,
        };
        self.quorum::<_, NewEpochResponseProto>("newEpoch", &request)?;
        self.epoch = epoch;
        self.serial = 0;
        Ok(())
    }
    fn info(&mut self) -> Result<RequestInfoProto> {
        self.serial = self
            .serial
            .checked_add(1)
            .ok_or_else(|| Error::Invalid("serial overflow".into()))?;
        Ok(RequestInfoProto {
            journal_id: self.jid.clone(),
            epoch: self.epoch,
            ipc_serial_number: self.serial,
            committed_tx_id: Some(self.committed),
            name_service_id: None,
        })
    }
    pub fn start_segment(&mut self, txid: u64) -> Result<()> {
        let request = StartLogSegmentRequestProto {
            req_info: self.info()?,
            txid,
            layout_version: None,
        };
        self.quorum::<_, StartLogSegmentResponseProto>("startLogSegment", &request)?;
        self.segment = Some(txid);
        self.next_txid = txid;
        Ok(())
    }
    pub fn append(&mut self, count: u32, records: Vec<u8>) -> Result<u64> {
        if count == 0 {
            return Err(Error::Invalid("empty batch".into()));
        }
        let end = self
            .next_txid
            .checked_add(u64::from(count) - 1)
            .ok_or_else(|| Error::Invalid("txid overflow".into()))?;
        let next = end
            .checked_add(1)
            .ok_or_else(|| Error::Invalid("txid overflow".into()))?;
        let segment = self
            .segment
            .ok_or_else(|| Error::Invalid("no active segment".into()))?;
        let request = JournalRequestProto {
            req_info: self.info()?,
            first_txn_id: self.next_txid,
            num_txns: count,
            records,
            segment_txn_id: segment,
            name_service_id: None,
        };
        self.quorum::<_, JournalResponseProto>("journal", &request)?;
        self.next_txid = next;
        self.committed = end;
        Ok(end)
    }
    pub fn finalize_segment(&mut self) -> Result<()> {
        let segment = self
            .segment
            .ok_or_else(|| Error::Invalid("no active segment".into()))?;
        let request = FinalizeLogSegmentRequestProto {
            req_info: self.info()?,
            start_tx_id: segment,
            end_tx_id: self.committed,
        };
        self.quorum::<_, FinalizeLogSegmentResponseProto>("finalizeLogSegment", &request)?;
        self.segment = None;
        Ok(())
    }
    pub fn committed_txid(&self) -> u64 {
        self.committed
    }
}
