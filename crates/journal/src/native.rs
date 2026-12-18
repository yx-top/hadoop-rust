//! Authenticated fixed-membership Paxos log for explicit, manual NameNode failover.
use crate::{Error, Journal, Result};
use prost::Message;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    net::{SocketAddr, TcpStream},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
pub const NATIVE_PROTOCOL: &str = "org.hadoop.rust.NativeJournal.v2";
pub(crate) const PAGE_SIZE: usize = 1;
pub(crate) const MAX_LEASE_MS: u64 = 30_000;
pub(crate) const MAX_RECORD: usize = 8 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpaqueTransaction {
    pub txid: u64,
    #[serde(with = "record_encoding")]
    pub records: Vec<u8>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NativeCheckpoint {
    pub txid: u64,
    #[serde(with = "record_encoding")]
    pub records: Vec<u8>,
}
mod record_encoding {
    use base64::Engine;
    use serde::{Deserialize, Deserializer, Serializer};
    pub fn serialize<S: Serializer>(
        data: &[u8],
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str(&base64::engine::general_purpose::STANDARD.encode(data))
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Vec<u8>, D::Error> {
        let encoded = String::deserialize(deserializer)?;
        base64::engine::general_purpose::STANDARD
            .decode(encoded)
            .map_err(serde::de::Error::custom)
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Accepted {
    pub epoch: u64,
    pub transaction: OpaqueTransaction,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct NativeState {
    pub cluster_id: String,
    pub journal_id: String,
    pub membership: Vec<SocketAddr>,
    pub promised: u64,
    pub committed: u64,
    pub accepted: Vec<Accepted>,
    pub last_accepted: u64,
    pub installed_through: u64,
    pub ready: bool,
    #[serde(default)]
    pub lease_mode: bool,
    #[serde(default)]
    pub lease_owner: Vec<u8>,
    #[serde(default)]
    pub checkpoint_txid: u64,
    #[serde(default)]
    pub checkpoint_digest: Vec<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint: Option<NativeCheckpoint>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Request {
    pub(crate) server_nonce: Vec<u8>,
    pub(crate) cluster_id: String,
    pub(crate) journal_id: String,
    pub(crate) membership: Vec<SocketAddr>,
    pub(crate) operation: String,
    pub(crate) epoch: u64,
    pub(crate) entries: Vec<Accepted>,
    pub(crate) transaction: Option<OpaqueTransaction>,
    pub(crate) committed: u64,
    pub(crate) from: u64,
    pub(crate) limit: usize,
    #[serde(default)]
    pub(crate) owner: Vec<u8>,
    #[serde(default)]
    pub(crate) lease_ms: u64,
    #[serde(default)]
    pub(crate) checkpoint: Option<NativeCheckpoint>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
struct Response {
    state: Option<NativeState>,
    error: Option<String>,
}
#[derive(Clone, PartialEq, Message)]
struct Envelope {
    #[prost(bytes = "vec", tag = "1")]
    payload: Vec<u8>,
    #[prost(bytes = "vec", tag = "2")]
    nonce: Vec<u8>,
    #[prost(uint64, tag = "3")]
    timestamp: u64,
    #[prost(bytes = "vec", tag = "4")]
    mac: Vec<u8>,
}
fn invalid(s: impl Into<String>) -> Error {
    Error::Invalid(s.into())
}
fn require(ok: bool, s: &str) -> Result<()> {
    if ok { Ok(()) } else { Err(invalid(s)) }
}
fn now() -> Result<u64> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| invalid("clock before Unix epoch"))?
        .as_secs())
}
fn mac(key: &[u8], domain: &[u8], payload: &[u8], nonce: &[u8], timestamp: u64) -> Vec<u8> {
    let mut block = [0u8; 64];
    if key.len() > 64 {
        block[..32].copy_from_slice(&Sha256::digest(key));
    } else {
        block[..key.len()].copy_from_slice(key);
    }
    let mut inner = [0x36u8; 64];
    let mut outer = [0x5cu8; 64];
    for i in 0..64 {
        inner[i] ^= block[i];
        outer[i] ^= block[i];
    }
    let mut hash = Sha256::new();
    hash.update(inner);
    hash.update(domain);
    hash.update(timestamp.to_be_bytes());
    hash.update(nonce);
    hash.update(payload);
    let inner = hash.finalize();
    let mut hash = Sha256::new();
    hash.update(outer);
    hash.update(inner);
    hash.finalize().to_vec()
}
fn authenticate(key: &[u8], envelope: &Envelope, domain: &[u8]) -> Result<()> {
    require(
        envelope.nonce.len() == 32 && envelope.mac.len() == 32,
        "invalid authentication envelope",
    )?;
    require(
        now()?.abs_diff(envelope.timestamp) <= 30,
        "authentication timestamp expired",
    )?;
    let expected = mac(
        key,
        domain,
        &envelope.payload,
        &envelope.nonce,
        envelope.timestamp,
    );
    let difference = expected
        .iter()
        .zip(&envelope.mac)
        .fold(0u8, |a, (x, y)| a | (x ^ y));
    require(difference == 0, "authentication failed")
}
fn key_valid(key: &[u8]) -> Result<()> {
    require(
        (32..=4096).contains(&key.len()),
        "native key must contain 32..4096 bytes",
    )
}
impl Journal {
    pub(crate) fn native_challenge(&self, bytes: &[u8], key: &[u8]) -> Result<Vec<u8>> {
        require(bytes.len() <= 1024, "challenge exceeds limit")?;
        let envelope = Envelope::decode(bytes)?;
        authenticate(key, &envelope, b"native-challenge-request-v1")?;
        let payload = self.native_nonce.clone();
        Ok(Envelope {
            mac: mac(
                key,
                b"native-challenge-response-v1",
                &payload,
                &envelope.nonce,
                envelope.timestamp,
            ),
            payload,
            nonce: envelope.nonce,
            timestamp: envelope.timestamp,
        }
        .encode_to_vec())
    }
    pub(crate) fn native_rpc(&mut self, bytes: &[u8], key: &[u8]) -> Result<Vec<u8>> {
        key_valid(key)?;
        require(
            bytes.len() <= 16 * 1024 * 1024,
            "native request exceeds limit",
        )?;
        let envelope = Envelope::decode(bytes)?;
        authenticate(key, &envelope, b"native-journal-request-v1")?;
        let request: Request = serde_json::from_slice(&envelope.payload)?;
        require(
            request.server_nonce == self.native_nonce,
            "server boot challenge mismatch",
        )?;
        let current = now()?;
        self.native_seen
            .retain(|_, timestamp| current.abs_diff(*timestamp) <= 30);
        require(
            !self.native_seen.contains_key(&envelope.nonce),
            "replayed request",
        )?;
        require(
            self.native_seen.len() < 65536,
            "native replay cache capacity reached",
        )?;
        self.native_seen
            .insert(envelope.nonce.clone(), envelope.timestamp);
        let response = match crate::native_storage::apply(
            &self.native_database,
            &mut self.native_lease_clock,
            request,
        ) {
            Ok(state) => Response {
                state: Some(state),
                error: None,
            },
            Err(e) => Response {
                state: None,
                error: Some(e.to_string()),
            },
        };
        let payload = serde_json::to_vec(&response)?;
        let response = Envelope {
            mac: mac(
                key,
                b"native-journal-response-v1",
                &payload,
                &envelope.nonce,
                envelope.timestamp,
            ),
            payload,
            nonce: envelope.nonce,
            timestamp: envelope.timestamp,
        };
        Ok(response.encode_to_vec())
    }
}
fn signed_call(
    client: &mut hadoop_ipc::Client,
    key: &[u8],
    method: &str,
    payload: Vec<u8>,
    request_domain: &[u8],
    response_domain: &[u8],
) -> Result<Vec<u8>> {
    let mut nonce = vec![0; 32];
    getrandom::fill(&mut nonce).map_err(|e| invalid(e.to_string()))?;
    let timestamp = now()?;
    let request = Envelope {
        mac: mac(key, request_domain, &payload, &nonce, timestamp),
        payload,
        nonce: nonce.clone(),
        timestamp,
    };
    let bytes = client
        .call(method, &request.encode_to_vec())
        .map_err(|e| invalid(e.to_string()))?;
    let response = Envelope::decode(bytes.as_slice())?;
    authenticate(key, &response, response_domain)?;
    require(
        response.nonce == nonce && response.timestamp == timestamp,
        "response nonce mismatch",
    )?;
    Ok(response.payload)
}
fn call(address: SocketAddr, key: &[u8], request: &Request) -> Result<NativeState> {
    let stream = TcpStream::connect_timeout(&address, Duration::from_millis(300))?;
    let config = hadoop_ipc::ClientConfig {
        read_timeout: Some(Duration::from_secs(10)),
        write_timeout: Some(Duration::from_secs(10)),
        max_frame_len: 16 * 1024 * 1024,
        ..Default::default()
    };
    let mut client =
        hadoop_ipc::Client::from_stream(stream, NATIVE_PROTOCOL, "native-journal", config)
            .map_err(|e| invalid(e.to_string()))?;
    let nonce = signed_call(
        &mut client,
        key,
        "nativeChallenge",
        vec![],
        b"native-challenge-request-v1",
        b"native-challenge-response-v1",
    )?;
    require(nonce.len() == 32, "invalid server boot challenge")?;
    let mut request = request.clone();
    request.server_nonce = nonce;
    let payload = signed_call(
        &mut client,
        key,
        "nativeLog",
        serde_json::to_vec(&request)?,
        b"native-journal-request-v1",
        b"native-journal-response-v1",
    )?;
    let response: Response = serde_json::from_slice(&payload)?;
    if let Some(error) = response.error {
        return Err(invalid(error));
    }
    response
        .state
        .ok_or_else(|| invalid("missing native response"))
}
/// Fixed-membership fail-stop quorum log. Errors after mutation are uncertain and
/// poison the writer until a new quorum recovery establishes a higher epoch.
pub struct NativeQuorum {
    addresses: Vec<SocketAddr>,
    cluster_id: String,
    journal_id: String,
    key: Vec<u8>,
    epoch: u64,
    committed: u64,
    poisoned: bool,
    owner: Vec<u8>,
    lease_duration: Option<Duration>,
    lease_deadline: Option<Instant>,
}
impl NativeQuorum {
    fn configuration(
        mut addresses: Vec<SocketAddr>,
        cluster_id: &str,
        journal_id: &str,
        key: &str,
    ) -> Result<Self> {
        key_valid(key.as_bytes())?;
        addresses.sort_unstable();
        let unique: BTreeSet<_> = addresses.iter().copied().collect();
        require(
            (3..=9).contains(&addresses.len()) && unique.len() == addresses.len(),
            "membership must be 3..9 distinct endpoints",
        )?;
        Ok(Self {
            addresses,
            cluster_id: cluster_id.into(),
            journal_id: journal_id.into(),
            key: key.as_bytes().to_vec(),
            epoch: 0,
            committed: 0,
            poisoned: false,
            owner: vec![],
            lease_duration: None,
            lease_deadline: None,
        })
    }
    fn request(&self, operation: &str) -> Request {
        Request {
            server_nonce: vec![],
            cluster_id: self.cluster_id.clone(),
            journal_id: self.journal_id.clone(),
            membership: self.addresses.clone(),
            operation: operation.into(),
            epoch: self.epoch,
            entries: vec![],
            transaction: None,
            committed: self.committed,
            from: 1,
            limit: PAGE_SIZE,
            owner: self.owner.clone(),
            lease_ms: self
                .lease_duration
                .map(|d| d.as_millis() as u64)
                .unwrap_or(0),
            checkpoint: None,
        }
    }
    fn quorum(&mut self, request: &Request, mutating: bool) -> Result<Vec<NativeState>> {
        require(!self.poisoned, "uncertain writer; quorum recovery required")?;
        if self.lease_duration.is_some()
            && !matches!(request.operation.as_str(), "read" | "prepare" | "renew")
        {
            require(self.lease_valid(), "local writer lease expired")?;
        }
        let started = Instant::now();
        let mut states = vec![];
        let mut errors = vec![];
        for address in &self.addresses {
            match call(*address, &self.key, request) {
                Ok(state) => states.push(state),
                Err(e) => errors.push(format!("{address}: {e}")),
            }
        }
        if states.len() > self.addresses.len() / 2 {
            if matches!(request.operation.as_str(), "prepare" | "renew")
                && let Some(duration) = self.lease_duration
            {
                self.lease_deadline = Some(started + duration.mul_f64(0.9));
                require(
                    self.lease_valid(),
                    "quorum lease expired during acquisition",
                )?;
            }
            if mutating && self.lease_duration.is_some() && !self.lease_valid() {
                self.poisoned = true;
                return Err(invalid("local lease expired during quorum operation"));
            }
            Ok(states)
        } else {
            if mutating {
                self.poisoned = true;
            }
            Err(Error::Quorum {
                successes: states.len(),
                total: self.addresses.len(),
                details: errors,
            })
        }
    }
    /// Acquire a quorum lease without preempting a live owner. This permanently
    /// opts the journal into leases; manual writers subsequently fail closed.
    pub fn acquire_leased(
        addresses: Vec<SocketAddr>,
        cluster_id: &str,
        journal_id: &str,
        shared_token: &str,
        lease_duration: Duration,
    ) -> Result<Self> {
        require(
            (1_000..=MAX_LEASE_MS)
                .contains(&lease_duration.as_millis().try_into().unwrap_or(u64::MAX)),
            "lease duration must be 1..30 seconds",
        )?;
        let mut writer = Self::configuration(addresses, cluster_id, journal_id, shared_token)?;
        writer.owner = vec![0; 32];
        getrandom::fill(&mut writer.owner).map_err(|e| invalid(e.to_string()))?;
        writer.lease_duration = Some(lease_duration);
        writer.recover()?;
        require(writer.lease_valid(), "lease expired during recovery")?;
        Ok(writer)
    }
    /// Renew on a majority, returning a conservative remaining local lifetime.
    /// Failure invalidates both the writer and its local lease.
    pub fn renew_lease(&mut self) -> Result<Duration> {
        require(self.lease_duration.is_some(), "writer has no lease")?;
        if let Err(error) = self.quorum(&self.request("renew"), true) {
            self.lease_deadline = None;
            self.poisoned = true;
            return Err(error);
        }
        Ok(self
            .lease_deadline
            .unwrap()
            .saturating_duration_since(Instant::now()))
    }
    pub fn lease_valid(&self) -> bool {
        !self.poisoned
            && self
                .lease_deadline
                .is_some_and(|deadline| Instant::now() < deadline)
    }
    /// A non-mutating probe: never prepares an epoch or grants a lease.
    pub fn probe(
        addresses: Vec<SocketAddr>,
        cluster_id: &str,
        journal_id: &str,
        shared_token: &str,
    ) -> Result<()> {
        let mut reader = Self::configuration(addresses, cluster_id, journal_id, shared_token)?;
        reader.quorum(&reader.request("read"), false)?;
        Ok(())
    }
    pub fn create_or_recover(
        addresses: Vec<SocketAddr>,
        cluster_id: &str,
        journal_id: &str,
        shared_token: &str,
    ) -> Result<Self> {
        let mut writer = Self::configuration(addresses, cluster_id, journal_id, shared_token)?;
        writer.recover()?;
        Ok(writer)
    }
    pub fn recover(&mut self) -> Result<()> {
        let result = self.recover_inner();
        if result.is_err() {
            self.poisoned = true;
        }
        result
    }

    fn selected_page(&mut self, from: u64, limit: usize) -> Result<Vec<Accepted>> {
        let mut request = self.request("scan");
        request.from = from;
        request.limit = limit;
        let states = self.quorum(&request, false)?;
        let mut selected = vec![];
        for index in from..from.saturating_add(limit as u64) {
            let candidates: Vec<_> = states
                .iter()
                .flat_map(|s| s.accepted.iter())
                .filter(|e| e.transaction.txid == index)
                .collect();
            let Some(best) = candidates.iter().max_by_key(|e| e.epoch) else {
                break;
            };
            for other in &candidates {
                require(
                    other.epoch != best.epoch || other.transaction == best.transaction,
                    "conflicting accepted values at same epoch",
                )?;
            }
            selected.push(Accepted {
                epoch: self.epoch,
                transaction: best.transaction.clone(),
            });
        }
        Ok(selected)
    }
    fn recover_inner(&mut self) -> Result<()> {
        self.poisoned = false;
        let states = self.quorum(&self.request("read"), false)?;
        self.epoch = states
            .iter()
            .map(|s| s.promised)
            .max()
            .unwrap_or(0)
            .checked_add(1)
            .ok_or_else(|| invalid("epoch overflow"))?;
        let states = self.quorum(&self.request("prepare"), true)?;
        let maximum = states.iter().map(|s| s.last_accepted).max().unwrap_or(0);
        let mut through = self.recover_checkpoint()?;
        while through < maximum {
            if self.lease_duration.is_some() {
                self.renew_lease()?;
            }
            let entries = self.selected_page(through + 1, PAGE_SIZE)?;
            if entries.is_empty() {
                break;
            }
            through = entries.last().expect("nonempty page").transaction.txid;
            let mut request = self.request("install");
            request.entries = entries;
            self.quorum(&request, true)?;
        }
        let mut seal = self.request("seal");
        seal.committed = through;
        self.quorum(&seal, true)?;
        let mut commit = self.request("commit");
        commit.committed = through;
        self.quorum(&commit, true)?;
        self.committed = through;
        if self.lease_duration.is_some() {
            self.renew_lease()?;
        }
        Ok(())
    }
    fn recover_checkpoint(&mut self) -> Result<u64> {
        let states = self.quorum(&self.request("checkpoint_get"), false)?;
        let best = states
            .iter()
            .filter_map(|s| s.checkpoint.as_ref())
            .max_by_key(|c| c.txid)
            .cloned();
        if let Some(image) = best {
            for other in states.iter().filter_map(|s| s.checkpoint.as_ref()) {
                require(
                    other.txid != image.txid || other == &image,
                    "conflicting checkpoint images",
                )?;
            }
            let txid = image.txid;
            let mut request = self.request("checkpoint_install");
            request.checkpoint = Some(image);
            self.quorum(&request, true)?;
            Ok(txid)
        } else {
            Ok(0)
        }
    }
    /// Atomically installs a snapshot of the current committed prefix and reclaims
    /// its record pages on a majority. The application supplies the exact image.
    pub fn checkpoint(&mut self, records: Vec<u8>) -> Result<u64> {
        self.check_active()?;
        require(
            self.committed > 0 && !records.is_empty() && records.len() <= MAX_RECORD,
            "invalid checkpoint image",
        )?;
        let mut request = self.request("checkpoint");
        request.checkpoint = Some(NativeCheckpoint {
            txid: self.committed,
            records,
        });
        self.quorum(&request, true)?;
        Ok(self.committed)
    }
    pub fn checkpoint_image(&mut self) -> Result<Option<NativeCheckpoint>> {
        self.check_active()?;
        let states = self.quorum(&self.request("checkpoint_get"), false)?;
        Ok(states
            .into_iter()
            .filter_map(|s| s.checkpoint)
            .max_by_key(|c| c.txid))
    }
    pub fn append(&mut self, records: Vec<u8>) -> Result<u64> {
        require(
            !records.is_empty() && records.len() <= MAX_RECORD,
            "invalid record length",
        )?;
        let txid = self
            .committed
            .checked_add(1)
            .ok_or_else(|| invalid("txid overflow"))?;
        let mut request = self.request("append");
        request.transaction = Some(OpaqueTransaction { txid, records });
        self.quorum(&request, true)?;
        let mut commit = self.request("commit");
        commit.committed = txid;
        self.quorum(&commit, true)?;
        self.committed = txid;
        Ok(txid)
    }
    pub fn check_active(&mut self) -> Result<()> {
        self.quorum(&self.request("check"), true)?;
        Ok(())
    }
    pub fn last_txid(&self) -> u64 {
        self.committed
    }
    pub fn epoch(&self) -> u64 {
        self.epoch
    }
    /// Bounded-memory reader; one record of at most 8 MiB per page.
    pub fn committed_page(
        &mut self,
        from_txid: u64,
        limit: usize,
    ) -> Result<Vec<OpaqueTransaction>> {
        require(
            from_txid > 0 && limit > 0 && limit <= PAGE_SIZE,
            "invalid committed page",
        )?;
        self.check_active()?;
        Ok(self
            .selected_page(from_txid, limit)?
            .into_iter()
            .filter(|e| e.transaction.txid <= self.committed)
            .map(|e| e.transaction)
            .collect())
    }
    pub fn committed_transactions(&mut self, from_txid: u64) -> Result<Vec<OpaqueTransaction>> {
        let mut output = vec![];
        let mut from = from_txid.max(1);
        while from <= self.committed {
            let page = self.committed_page(from, PAGE_SIZE)?;
            require(!page.is_empty(), "committed log hole")?;
            from = page
                .last()
                .expect("nonempty")
                .txid
                .checked_add(1)
                .ok_or_else(|| invalid("txid overflow"))?;
            output.extend(page);
        }
        Ok(output)
    }
    pub fn read_committed(
        addresses: Vec<SocketAddr>,
        cluster_id: &str,
        journal_id: &str,
        shared_token: &str,
        from_txid: u64,
    ) -> Result<Vec<OpaqueTransaction>> {
        let mut reader = Self::configuration(addresses, cluster_id, journal_id, shared_token)?;
        let states = reader.quorum(&reader.request("read"), false)?;
        reader.committed = states.iter().map(|s| s.committed).max().unwrap_or(0);
        let mut output = vec![];
        let mut from = from_txid.max(1);
        while from <= reader.committed {
            let page = reader.selected_page(from, PAGE_SIZE)?;
            let page: Vec<_> = page
                .into_iter()
                .filter(|e| e.transaction.txid <= reader.committed)
                .map(|e| e.transaction)
                .collect();
            require(!page.is_empty(), "committed read hole")?;
            from = page
                .last()
                .expect("nonempty")
                .txid
                .checked_add(1)
                .ok_or_else(|| invalid("txid overflow"))?;
            output.extend(page);
        }
        Ok(output)
    }
    pub fn catch_up(&mut self) -> Result<()> {
        self.check_active()?;
        let states = self.quorum(&self.request("join"), true)?;
        let checkpoint_through = self.recover_checkpoint()?;
        let mut from = states
            .iter()
            .map(|state| state.installed_through)
            .min()
            .unwrap_or(0)
            .max(checkpoint_through)
            .saturating_add(1);
        while from <= self.committed {
            if self.lease_duration.is_some() {
                self.renew_lease()?;
            }
            let entries = self.selected_page(from, PAGE_SIZE)?;
            require(!entries.is_empty(), "catch-up log hole")?;
            from = entries.last().expect("nonempty").transaction.txid + 1;
            let mut request = self.request("install");
            request.entries = entries;
            self.quorum(&request, true)?;
        }
        self.quorum(&self.request("seal"), true)?;
        self.quorum(&self.request("commit"), true)?;
        if self.lease_duration.is_some() {
            self.renew_lease()?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::JournalServer;
    struct Nodes {
        root: std::path::PathBuf,
        servers: Vec<JournalServer>,
        addresses: Vec<SocketAddr>,
    }
    const KEY: &str = "native-unit-test-key-0123456789abcdef";
    impl Nodes {
        fn new() -> Self {
            let root = std::env::temp_dir().join(format!(
                "native-ballot-{}-{}",
                std::process::id(),
                now().unwrap() * 1_000_000
                    + u64::from(u32::from_ne_bytes({
                        let mut b = [0; 4];
                        getrandom::fill(&mut b).unwrap();
                        b
                    }))
            ));
            let servers: Vec<_> = (0..3)
                .map(|i| {
                    JournalServer::start_secure(
                        "127.0.0.1:0".parse().unwrap(),
                        Journal::open(root.join(i.to_string())).unwrap(),
                        KEY,
                    )
                    .unwrap()
                })
                .collect();
            let addresses = servers.iter().map(|s| s.address).collect();
            Self {
                root,
                servers,
                addresses,
            }
        }
        fn writer(&self) -> NativeQuorum {
            NativeQuorum::create_or_recover(self.addresses.clone(), "CID", "edit", KEY).unwrap()
        }
    }
    impl Drop for Nodes {
        fn drop(&mut self) {
            self.servers.clear();
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }
    #[test]
    fn hmac_wire_domain_matches_standard_implementation() {
        let actual = mac(
            b"kkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkk",
            b"test",
            b"payload",
            b"nonce",
            42,
        );
        let hex = actual
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        assert_eq!(
            hex,
            "d935ffe08097946c2badd76f7b2a569023b5e96eeba8cc54ed6122a77ce7d032"
        );
    }
    #[test]
    fn interrupted_checkpoint_preserves_committed_tail() {
        let nodes = Nodes::new();
        let mut writer = nodes.writer();
        writer.append(b"prefix".to_vec()).unwrap();
        writer.append(b"tail".to_vec()).unwrap();
        let mut request = writer.request("checkpoint");
        request.checkpoint = Some(NativeCheckpoint {
            txid: 1,
            records: b"image of prefix".to_vec(),
        });
        call(nodes.addresses[0], KEY.as_bytes(), &request).unwrap();
        let mut recovered = nodes.writer();
        let image = recovered.checkpoint_image().unwrap().unwrap();
        assert_eq!(image.txid, 1);
        assert_eq!(image.records, b"image of prefix");
        assert_eq!(
            recovered.committed_transactions(2).unwrap()[0].records,
            b"tail"
        );
        assert_eq!(recovered.append(b"after".to_vec()).unwrap(), 3);
    }
    #[test]
    fn checkpoint_reclaims_records_and_corruption_fails_closed() {
        use redb::{ReadableTable, ReadableTableMetadata};
        let mut nodes = Nodes::new();
        let mut writer = nodes.writer();
        writer.append(b"prefix".to_vec()).unwrap();
        writer.checkpoint(b"trusted image".to_vec()).unwrap();
        nodes.servers.clear();
        for index in 0..3 {
            let journal = Journal::open(nodes.root.join(index.to_string())).unwrap();
            let transaction = journal.native_database.begin_write().unwrap();
            {
                let log = transaction
                    .open_table(redb::TableDefinition::<u64, &[u8]>::new(
                        "native_transactions_v1",
                    ))
                    .unwrap();
                assert_eq!(log.len().unwrap(), 0);
                let legacy = transaction
                    .open_table(redb::TableDefinition::<&str, &[u8]>::new(
                        "native_metadata_v1",
                    ))
                    .unwrap();
                assert!(
                    serde_json::from_slice::<NativeState>(
                        legacy.get("state").unwrap().unwrap().value()
                    )
                    .is_err()
                );
                if index < 2 {
                    let mut metadata = transaction
                        .open_table(redb::TableDefinition::<&str, &[u8]>::new(
                            "native_metadata_v2",
                        ))
                        .unwrap();
                    let bad = serde_json::to_vec(&NativeCheckpoint {
                        txid: 1,
                        records: b"damaged image".to_vec(),
                    })
                    .unwrap();
                    metadata.insert("checkpoint", bad.as_slice()).unwrap();
                }
            }
            transaction.commit().unwrap();
            drop(journal);
            nodes.servers.push(
                JournalServer::start_secure(
                    nodes.addresses[index],
                    Journal::open(nodes.root.join(index.to_string())).unwrap(),
                    KEY,
                )
                .unwrap(),
            );
        }
        // Two damaged images must not be replaced with an empty namespace or an
        // older unverified snapshot. Restore an intact quorum out of band.
        assert!(
            NativeQuorum::create_or_recover(nodes.addresses.clone(), "CID", "edit", KEY).is_err()
        );
    }
    #[test]
    fn concurrent_same_epoch_recovery_has_only_one_prepare_quorum() {
        let nodes = Nodes::new();
        let mut first =
            NativeQuorum::configuration(nodes.addresses.clone(), "CID", "edit", KEY).unwrap();
        let mut second =
            NativeQuorum::configuration(nodes.addresses.clone(), "CID", "edit", KEY).unwrap();
        first.epoch = 1;
        second.epoch = 1;
        // Interleave both contenders before either completes its prepare phase.
        call(
            nodes.addresses[0],
            KEY.as_bytes(),
            &first.request("prepare"),
        )
        .unwrap();
        call(
            nodes.addresses[1],
            KEY.as_bytes(),
            &second.request("prepare"),
        )
        .unwrap();
        call(
            nodes.addresses[2],
            KEY.as_bytes(),
            &second.request("prepare"),
        )
        .unwrap();
        assert!(first.quorum(&first.request("prepare"), true).is_err());
        assert!(first.poisoned);
        assert!(first.selected_page(1, PAGE_SIZE).is_err());
        second.quorum(&second.request("seal"), true).unwrap();
        second.quorum(&second.request("commit"), true).unwrap();
        second
            .append(b"sole successful contender".to_vec())
            .unwrap();

        // A higher promise on a quorum must fence scans as well as writes.
        let mut higher = second.request("prepare");
        higher.epoch = 2;
        call(nodes.addresses[0], KEY.as_bytes(), &higher).unwrap();
        call(nodes.addresses[1], KEY.as_bytes(), &higher).unwrap();
        assert!(second.selected_page(1, PAGE_SIZE).is_err());
        assert!(second.append(b"fenced".to_vec()).is_err());
        let mut recovered = nodes.writer();
        assert_eq!(
            recovered.committed_transactions(1).unwrap()[0].records,
            b"sole successful contender"
        );
    }
    #[test]
    fn minority_old_suffix_cannot_replace_new_majority_accepted_value() {
        let nodes = Nodes::new();
        let mut first = nodes.writer();
        first.append(b"committed prefix".to_vec()).unwrap();
        let mut stale = first.request("append");
        stale.transaction = Some(OpaqueTransaction {
            txid: 2,
            records: b"old minority suffix".to_vec(),
        });
        call(nodes.addresses[2], KEY.as_bytes(), &stale).unwrap();

        // Recover using a quorum that never accepted the minority suffix.
        let mut next =
            NativeQuorum::configuration(nodes.addresses.clone(), "CID", "edit", KEY).unwrap();
        next.epoch = 2;
        for address in &nodes.addresses[..2] {
            call(*address, KEY.as_bytes(), &next.request("prepare")).unwrap();
        }
        let page = next.selected_page(1, PAGE_SIZE).unwrap();
        assert_eq!(page.len(), 1);
        let mut install = next.request("install");
        install.entries = page;
        for address in &nodes.addresses[..2] {
            call(*address, KEY.as_bytes(), &install).unwrap();
        }
        next.committed = 1;
        for address in &nodes.addresses[..2] {
            call(*address, KEY.as_bytes(), &next.request("seal")).unwrap();
        }
        let mut chosen = next.request("append");
        chosen.transaction = Some(OpaqueTransaction {
            txid: 2,
            records: b"new majority accepted suffix".to_vec(),
        });
        for address in &nodes.addresses[..2] {
            call(*address, KEY.as_bytes(), &chosen).unwrap();
        }
        // No commit watermark was issued for slot two; recovery must still keep it.
        let mut recovered = nodes.writer();
        let records = recovered.committed_transactions(1).unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].records, b"committed prefix");
        assert_eq!(records[1].records, b"new majority accepted suffix");
        let mut again = nodes.writer();
        assert_eq!(again.committed_transactions(1).unwrap(), records);
    }
    #[test]
    fn chosen_without_commit_and_interrupted_recovery_survive_real_tcp() {
        let nodes = Nodes::new();
        let mut first = nodes.writer();
        first.append(b"committed one".to_vec()).unwrap();
        let mut accept = first.request("append");
        accept.transaction = Some(OpaqueTransaction {
            txid: 2,
            records: b"majority accepted uncertain".to_vec(),
        });
        call(nodes.addresses[0], KEY.as_bytes(), &accept).unwrap();
        call(nodes.addresses[1], KEY.as_bytes(), &accept).unwrap();
        drop(first);
        let mut interrupted =
            NativeQuorum::configuration(nodes.addresses.clone(), "CID", "edit", KEY).unwrap();
        interrupted.epoch = 2;
        interrupted
            .quorum(&interrupted.request("prepare"), true)
            .unwrap();
        for txid in 1..=2 {
            let page = interrupted.selected_page(txid, PAGE_SIZE).unwrap();
            assert_eq!(page.len(), 1);
            let mut install = interrupted.request("install");
            install.entries = page;
            call(nodes.addresses[0], KEY.as_bytes(), &install).unwrap();
        }
        drop(interrupted);
        let mut recovered = nodes.writer();
        assert_eq!(recovered.last_txid(), 2);
        assert_eq!(
            recovered.committed_transactions(2).unwrap()[0].records,
            b"majority accepted uncertain"
        );
    }
    #[test]
    fn signed_replay_cannot_erase_current_epoch_accepted_value() {
        let nodes = Nodes::new();
        let mut writer = nodes.writer();
        writer.append(b"one".to_vec()).unwrap();
        let mut pending = writer.request("append");
        pending.transaction = Some(OpaqueTransaction {
            txid: 2,
            records: b"accepted two".to_vec(),
        });
        writer.quorum(&pending, true).unwrap();
        let mut stale_seal = writer.request("seal");
        stale_seal.committed = 1;
        assert!(call(nodes.addresses[0], KEY.as_bytes(), &stale_seal).is_err());
        let mut repeated = writer.request("prepare");
        repeated.epoch = writer.epoch;
        assert!(call(nodes.addresses[0], KEY.as_bytes(), &repeated).is_err());
        drop(writer);
        let mut recovered = nodes.writer();
        assert_eq!(recovered.last_txid(), 2);
        assert_eq!(
            recovered.committed_transactions(2).unwrap()[0].records,
            b"accepted two"
        );
    }
}

#[cfg(test)]
mod replay_tests {
    use super::*;
    #[test]
    fn packet_replay_is_rejected_across_servers_and_restarts() {
        let root = std::env::temp_dir().join(format!(
            "native-replay-{}-{}",
            std::process::id(),
            now().unwrap()
        ));
        let mut a = Journal::open(root.join("a")).unwrap();
        let mut b = Journal::open(root.join("b")).unwrap();
        let addresses = vec![
            "127.0.0.1:1".parse().unwrap(),
            "127.0.0.1:2".parse().unwrap(),
            "127.0.0.1:3".parse().unwrap(),
        ];
        let key = "native-replay-test-key-0123456789abcdef";
        let writer = NativeQuorum::configuration(addresses, "CID", "edit", key).unwrap();
        let mut request = writer.request("read");
        request.server_nonce = a.native_nonce.clone();
        let payload = serde_json::to_vec(&request).unwrap();
        let nonce = vec![7; 32];
        let timestamp = now().unwrap();
        let envelope = Envelope {
            mac: mac(
                key.as_bytes(),
                b"native-journal-request-v1",
                &payload,
                &nonce,
                timestamp,
            ),
            payload,
            nonce,
            timestamp,
        }
        .encode_to_vec();
        assert!(a.native_rpc(&envelope, key.as_bytes()).is_ok());
        assert!(a.native_rpc(&envelope, key.as_bytes()).is_err());
        assert!(b.native_rpc(&envelope, key.as_bytes()).is_err());
        drop(a);
        let mut restarted = Journal::open(root.join("a")).unwrap();
        assert!(restarted.native_rpc(&envelope, key.as_bytes()).is_err());
        drop(restarted);
        drop(b);
        std::fs::remove_dir_all(root).unwrap();
    }
}
