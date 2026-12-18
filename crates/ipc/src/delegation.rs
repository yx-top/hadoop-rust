//! Durable native delegation capabilities. Always require a verified mTLS principal.
//! Hadoop TokenProto/URL envelope; native opaque identifier, NOT Java token SASL.
use crate::{Error, invalid};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use hadoop_protocol::TokenProto;
use prost::Message;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::{File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::Path,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use subtle::ConstantTimeEq;
const KIND: &str = "NATIVE_HDFS_MTLS_DELEGATION_V1";
const MAGIC: &[u8; 8] = b"NDTLOG1\n";
#[derive(Clone, Debug)]
pub struct TokenPolicy {
    pub renew_interval: Duration,
    pub max_lifetime: Duration,
    pub max_tokens: usize,
    pub max_journal_bytes: u64,
}
impl Default for TokenPolicy {
    fn default() -> Self {
        Self {
            renew_interval: Duration::from_secs(3600),
            max_lifetime: Duration::from_secs(86400),
            max_tokens: 100_000,
            max_journal_bytes: 64 << 20,
        }
    }
}
#[derive(Clone, PartialEq, Message)]
struct Event {
    #[prost(uint32, tag = "1")]
    kind: u32,
    #[prost(bytes = "vec", tag = "2")]
    id: Vec<u8>,
    #[prost(bytes = "vec", tag = "3")]
    password_hash: Vec<u8>,
    #[prost(string, tag = "4")]
    owner: String,
    #[prost(string, tag = "5")]
    renewer: String,
    #[prost(string, tag = "6")]
    service: String,
    #[prost(uint64, tag = "7")]
    issued: u64,
    #[prost(uint64, tag = "8")]
    deadline: u64,
    #[prost(uint64, tag = "9")]
    expiry: u64,
}
/// Exclusive OS file lock prevents simultaneous writers. Each mutation fsyncs
/// its checksummed log record before becoming visible. No signing key is stored:
/// passwords are 256 random bits and only their SHA-256 hashes are persisted.
pub struct TokenStore {
    file: File,
    entries: BTreeMap<Vec<u8>, Event>,
    service: String,
    policy: TokenPolicy,
    failed: bool,
}
impl std::fmt::Debug for TokenStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TokenStore")
            .field("service", &self.service)
            .field("entries", &self.entries.len())
            .field("failed", &self.failed)
            .finish_non_exhaustive()
    }
}
fn now() -> Result<u64, Error> {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| invalid("clock before epoch"))?
            .as_millis(),
    )
    .map_err(|_| invalid("clock overflow"))
}
fn valid(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 256
        && !value.chars().any(|c| c.is_control() || c.is_whitespace())
}
fn denied() -> Error {
    invalid("delegation capability denied")
}
impl TokenStore {
    /// Integrate only inside a verified mTLS listener. `None` leaves non-token
    /// RPCs to the filesystem handler. Tokens remain native mTLS-bound capabilities.
    pub fn rpc(
        &mut self,
        request: &crate::Request,
        mtls_principal: &str,
    ) -> Result<Option<Vec<u8>>, crate::RpcError> {
        use hadoop_protocol::hadoop::common::*;
        if !matches!(
            request.method.as_str(),
            "getDelegationToken" | "renewDelegationToken" | "cancelDelegationToken"
        ) {
            return Ok(None);
        }
        let denied = || {
            crate::RpcError::new(
                "org.apache.hadoop.security.AccessControlException",
                "delegation capability denied",
            )
        };
        if request.protocol != "org.apache.hadoop.hdfs.protocol.ClientProtocol"
            || request.protocol_version != 1
            || request.user.as_deref() != Some(mtls_principal)
            || request.real_user.is_some()
        {
            return Err(denied());
        }
        let bytes = match request.method.as_str() {
            "getDelegationToken" => {
                let q = GetDelegationTokenRequestProto::decode(request.message.as_slice())
                    .map_err(|_| denied())?;
                GetDelegationTokenResponseProto {
                    token: Some(
                        self.issue(mtls_principal, &q.renewer)
                            .map_err(|_| denied())?,
                    ),
                }
                .encode_to_vec()
            }
            "renewDelegationToken" => {
                let q = RenewDelegationTokenRequestProto::decode(request.message.as_slice())
                    .map_err(|_| denied())?;
                RenewDelegationTokenResponseProto {
                    new_expiry_time: self.renew(&q.token, mtls_principal).map_err(|_| denied())?,
                }
                .encode_to_vec()
            }
            "cancelDelegationToken" => {
                let q = CancelDelegationTokenRequestProto::decode(request.message.as_slice())
                    .map_err(|_| denied())?;
                self.cancel(&q.token, mtls_principal)
                    .map_err(|_| denied())?;
                CancelDelegationTokenResponseProto {}.encode_to_vec()
            }
            _ => unreachable!(),
        };
        Ok(Some(bytes))
    }
    pub fn open(
        path: impl AsRef<Path>,
        service: impl Into<String>,
        policy: TokenPolicy,
    ) -> Result<Self, Error> {
        let service = service.into();
        if !valid(&service)
            || policy.renew_interval.as_millis() == 0
            || policy.renew_interval > policy.max_lifetime
            || policy.max_lifetime > Duration::from_secs(604800)
            || policy.max_tokens == 0
            || policy.max_journal_bytes < 8192
        {
            return Err(invalid("invalid delegation policy"));
        }
        let path = path.as_ref();
        let mut options = OpenOptions::new();
        options.create(true).truncate(false).read(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(path)?;
        file.try_lock()
            .map_err(|e| invalid(format!("delegation journal already locked: {e}")))?;
        if file.metadata()?.len() > policy.max_journal_bytes {
            return Err(invalid("delegation journal capacity exceeded"));
        }
        if file.metadata()?.len() == 0 {
            file.write_all(MAGIC)?;
            file.sync_all()?;
            #[cfg(unix)]
            File::open(path.parent().unwrap_or_else(|| Path::new(".")))?.sync_all()?;
        }
        file.seek(SeekFrom::Start(0))?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        if !bytes.starts_with(MAGIC) {
            return Err(invalid("invalid delegation journal header"));
        }
        let mut entries = BTreeMap::new();
        let mut offset = MAGIC.len();
        while offset < bytes.len() {
            if bytes.len() - offset < 4 {
                break;
            }
            let length =
                u32::from_be_bytes(bytes[offset..offset + 4].try_into().expect("four bytes"))
                    as usize;
            if length > 4096 {
                return Err(invalid("invalid delegation journal record size"));
            }
            let end = offset + 4 + length + 32;
            if end > bytes.len() {
                break;
            }
            let body = &bytes[offset + 4..offset + 4 + length];
            if !bool::from(Sha256::digest(body).as_slice().ct_eq(&bytes[end - 32..end])) {
                return Err(invalid("delegation journal checksum mismatch"));
            }
            let event = Event::decode(body)?;
            if event.service != service
                || event.id.len() != 32
                || event.password_hash.len() != 32
                || !valid(&event.owner)
                || !valid(&event.renewer)
                || event.expiry > event.deadline
                || event.expiry <= event.issued
            {
                return Err(invalid("invalid delegation journal event"));
            }
            match event.kind {
                1 => {
                    if entries.insert(event.id.clone(), event).is_some() {
                        return Err(invalid("duplicate delegation issuance"));
                    }
                }
                2 | 3 => {
                    let old: &Event = entries
                        .get(&event.id)
                        .ok_or_else(|| invalid("delegation event without issuance"))?;
                    if old.kind == 3
                        || old.password_hash != event.password_hash
                        || old.owner != event.owner
                        || old.renewer != event.renewer
                        || old.issued != event.issued
                        || old.deadline != event.deadline
                        || event.expiry < old.expiry
                    {
                        return Err(invalid("invalid delegation state transition"));
                    }
                    entries.insert(event.id.clone(), event);
                }
                _ => return Err(invalid("invalid delegation event kind")),
            }
            if entries.len() > policy.max_tokens {
                return Err(invalid("delegation token capacity exceeded"));
            }
            offset = end;
        }
        // Only an incomplete final append is recoverable; full corrupt records fail closed.
        if offset < bytes.len() {
            file.set_len(offset as u64)?;
            file.sync_all()?;
        }
        file.seek(SeekFrom::End(0))?;
        Ok(Self {
            file,
            entries,
            service,
            policy,
            failed: false,
        })
    }
    fn append(&mut self, event: Event) -> Result<(), Error> {
        if self.failed {
            return Err(invalid("delegation journal failed; reopen required"));
        }
        let body = event.encode_to_vec();
        if self
            .file
            .metadata()?
            .len()
            .saturating_add(body.len() as u64 + 36)
            > self.policy.max_journal_bytes
        {
            return Err(invalid(
                "delegation journal capacity exceeded; offline maintenance required",
            ));
        }
        let mut frame = Vec::with_capacity(body.len() + 36);
        frame.extend_from_slice(&(body.len() as u32).to_be_bytes());
        frame.extend_from_slice(&body);
        frame.extend_from_slice(&Sha256::digest(&body));
        if let Err(error) = self
            .file
            .write_all(&frame)
            .and_then(|()| self.file.sync_all())
        {
            self.failed = true;
            return Err(error.into());
        }
        self.entries.insert(event.id.clone(), event);
        Ok(())
    }
    /// `owner` MUST come from the verified mTLS transport, never a query/header.
    pub fn issue(&mut self, owner: &str, renewer: &str) -> Result<TokenProto, Error> {
        if !valid(owner) || !valid(renewer) || self.entries.len() >= self.policy.max_tokens {
            return Err(denied());
        }
        let issued = now()?;
        let mut id = vec![0; 32];
        let mut password = vec![0; 32];
        getrandom::fill(&mut id).map_err(|_| invalid("OS randomness unavailable"))?;
        getrandom::fill(&mut password).map_err(|_| invalid("OS randomness unavailable"))?;
        if self.entries.contains_key(&id) {
            return Err(invalid("delegation random identifier collision"));
        }
        let interval =
            u64::try_from(self.policy.renew_interval.as_millis()).map_err(|_| denied())?;
        let lifetime = u64::try_from(self.policy.max_lifetime.as_millis()).map_err(|_| denied())?;
        self.append(Event {
            kind: 1,
            id: id.clone(),
            password_hash: Sha256::digest(&password).to_vec(),
            owner: owner.into(),
            renewer: renewer.into(),
            service: self.service.clone(),
            issued,
            deadline: issued.checked_add(lifetime).ok_or_else(denied)?,
            expiry: issued.checked_add(interval).ok_or_else(denied)?,
        })?;
        Ok(TokenProto {
            identifier: id,
            password,
            kind: KIND.into(),
            service: self.service.clone(),
        })
    }
    fn record(&self, token: &TokenProto) -> Result<Event, Error> {
        if self.failed
            || token.kind != KIND
            || token.service != self.service
            || token.identifier.len() != 32
            || token.password.len() != 32
        {
            return Err(denied());
        }
        let record = self.entries.get(&token.identifier).ok_or_else(denied)?;
        if record.kind == 3
            || !bool::from(
                Sha256::digest(&token.password)
                    .as_slice()
                    .ct_eq(&record.password_hash),
            )
        {
            return Err(denied());
        }
        Ok(record.clone())
    }
    pub fn authenticate(&self, token: &TokenProto, mtls_principal: &str) -> Result<String, Error> {
        let record = self.record(token)?;
        let now = now()?;
        if record.owner != mtls_principal
            || now < record.issued
            || now >= record.expiry
            || now >= record.deadline
        {
            return Err(denied());
        }
        Ok(record.owner)
    }
    pub fn renew(&mut self, token: &TokenProto, mtls_principal: &str) -> Result<u64, Error> {
        let mut event = self.record(token)?;
        let now = now()?;
        if (event.owner != mtls_principal && event.renewer != mtls_principal)
            || now < event.issued
            || now >= event.expiry
            || now >= event.deadline
        {
            return Err(denied());
        }
        event.kind = 2;
        event.expiry = now
            .saturating_add(self.policy.renew_interval.as_millis() as u64)
            .min(event.deadline);
        let expiry = event.expiry;
        self.append(event)?;
        Ok(expiry)
    }
    pub fn cancel(&mut self, token: &TokenProto, mtls_principal: &str) -> Result<(), Error> {
        let mut event = self.record(token)?;
        if event.owner != mtls_principal && event.renewer != mtls_principal {
            return Err(denied());
        }
        event.kind = 3;
        self.append(event)
    }
}
// Hadoop Token.write uses WritableUtils VInt for positive lengths and Text strings.
fn write_bytes(value: &[u8], output: &mut Vec<u8>) {
    let len = value.len();
    if len <= 127 {
        output.push(len as u8);
    } else {
        let bytes = (usize::BITS - len.leading_zeros()).div_ceil(8) as usize;
        output.push((-(112i16 + bytes as i16)) as i8 as u8);
        for shift in (0..bytes).rev() {
            output.push((len >> (shift * 8)) as u8);
        }
    }
    output.extend_from_slice(value);
}
pub fn encode_url(token: &TokenProto) -> String {
    let mut out = Vec::new();
    for bytes in [
        token.identifier.as_slice(),
        token.password.as_slice(),
        token.kind.as_bytes(),
        token.service.as_bytes(),
    ] {
        write_bytes(bytes, &mut out);
    }
    URL_SAFE_NO_PAD.encode(out)
}
pub fn decode_url(value: &str) -> Result<TokenProto, Error> {
    if value.len() > 4096 {
        return Err(denied());
    }
    let decoded = URL_SAFE_NO_PAD.decode(value).map_err(|_| denied())?;
    let mut input = decoded.as_slice();
    fn read(input: &mut &[u8]) -> Result<Vec<u8>, Error> {
        let (&head, rest) = input.split_first().ok_or_else(denied)?;
        *input = rest;
        let signed = head as i8;
        let length = if signed >= 0 {
            signed as usize
        } else {
            if !(-120..=-113).contains(&signed) {
                return Err(denied());
            }
            let count = (-112i16 - i16::from(signed)) as usize;
            if count > 4 || input.len() < count {
                return Err(denied());
            }
            let mut n = 0usize;
            for byte in &input[..count] {
                n = (n << 8) | usize::from(*byte);
            }
            *input = &input[count..];
            n
        };
        if length > 1024 || input.len() < length {
            return Err(denied());
        }
        let result = input[..length].to_vec();
        *input = &input[length..];
        Ok(result)
    }
    let identifier = read(&mut input)?;
    let password = read(&mut input)?;
    let kind = String::from_utf8(read(&mut input)?).map_err(|_| denied())?;
    let service = String::from_utf8(read(&mut input)?).map_err(|_| denied())?;
    if !input.is_empty() {
        return Err(denied());
    }
    Ok(TokenProto {
        identifier,
        password,
        kind,
        service,
    })
}
