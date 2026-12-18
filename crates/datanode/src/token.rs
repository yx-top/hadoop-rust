//! Native short-lived block capabilities, carried in Hadoop's TokenProto envelope.
//! This identifier/MAC format is native-only, not Hadoop BlockTokenIdentifier.
use crate::{BlockId, DataNodeError, Result};
use hadoop_protocol::TokenProto;
use prost::Message;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{Arc, RwLock},
};
use subtle::ConstantTimeEq;
const KIND: &str = "NATIVE_HDFS_BLOCK_HMAC_SHA256_V1";
const KIND_V2: &str = "NATIVE_HDFS_BLOCK_HMAC_SHA256_V2";
#[derive(Clone)]
pub struct BlockTokenSigner(Arc<RwLock<KeyState>>);
#[derive(Clone)]
struct Key {
    secret: Vec<u8>,
    until: u64,
}
struct KeyState {
    raw: Option<Vec<u8>>,
    path: Option<PathBuf>,
    digest: Vec<u8>,
    revision: u64,
    current: u64,
    keys: BTreeMap<u64, Key>,
    legacy: Option<Key>,
    // Remember even removed IDs to forbid key-ID recycling while this process lives.
    seen: BTreeMap<u64, Vec<u8>>,
    legacy_seen: Option<Vec<u8>>,
    retired: std::collections::BTreeSet<u64>,
    legacy_retired: bool,
}
impl std::fmt::Debug for BlockTokenSigner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("BlockTokenSigner([redacted])")
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlockAccess {
    Read,
    Write,
}
#[derive(Clone, PartialEq, Message)]
struct Claims {
    #[prost(string, required, tag = "1")]
    user: String,
    #[prost(string, required, tag = "2")]
    pool: String,
    #[prost(uint64, required, tag = "3")]
    block: u64,
    #[prost(uint64, required, tag = "4")]
    generation: u64,
    #[prost(bool, required, tag = "5")]
    write: bool,
    #[prost(uint64, required, tag = "6")]
    expires: u64,
    #[prost(uint64, optional, tag = "7")]
    key_id: Option<u64>,
}
fn denied() -> DataNodeError {
    DataNodeError::InvalidMeta("block capability denied".into())
}
fn now() -> Result<u64> {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .map_err(|_| denied())
}
// RFC 2104 HMAC with SHA-256's 64-byte block. The verification comparison is constant-time.
fn mac(key: &[u8], bytes: &[u8]) -> Vec<u8> {
    let key = if key.len() > 64 {
        Sha256::digest(key).to_vec()
    } else {
        key.to_vec()
    };
    let mut inner = [0x36; 64];
    let mut outer = [0x5c; 64];
    for (i, byte) in key.iter().enumerate() {
        inner[i] ^= byte;
        outer[i] ^= byte;
    }
    let mut hash = Sha256::new();
    hash.update(inner);
    hash.update(bytes);
    let digest = hash.finalize();
    let mut hash = Sha256::new();
    hash.update(outer);
    hash.update(digest);
    hash.finalize().to_vec()
}
struct Parsed {
    revision: u64,
    current: u64,
    keys: BTreeMap<u64, Key>,
    legacy: Option<Key>,
}
fn parse_keyring(bytes: &[u8]) -> Result<Parsed> {
    let text = std::str::from_utf8(bytes).map_err(|_| denied())?;
    let mut lines = text
        .lines()
        .filter(|s| !s.trim().is_empty() && !s.trim_start().starts_with('#'));
    if lines.next() != Some("native-block-keyring-v1") {
        return Err(denied());
    }
    let (mut revision, mut current, mut legacy) = (None, None, None);
    let mut keys = BTreeMap::new();
    fn number(value: &str) -> Result<u64> {
        value.parse().map_err(|_| denied())
    }
    fn key(hex: &str, until: &str) -> Result<Key> {
        if !hex.len().is_multiple_of(2) || !(64..=8192).contains(&hex.len()) || !hex.is_ascii() {
            return Err(denied());
        }
        let secret = (0..hex.len())
            .step_by(2)
            .map(|p| u8::from_str_radix(&hex[p..p + 2], 16).map_err(|_| denied()))
            .collect::<Result<Vec<_>>>()?;
        Ok(Key {
            secret,
            until: number(until)?,
        })
    }
    for line in lines {
        let fields: Vec<_> = line.split_whitespace().collect();
        match fields.as_slice() {
            ["revision", v] if revision.is_none() => revision = Some(number(v)?),
            ["current", v] if current.is_none() => current = Some(number(v)?),
            ["key", id, hex, until] => {
                let id = number(id)?;
                if id == 0 || keys.insert(id, key(hex, until)?).is_some() {
                    return Err(denied());
                }
            }
            ["legacy", hex, until] if legacy.is_none() => legacy = Some(key(hex, until)?),
            _ => return Err(denied()),
        }
    }
    let revision = revision.ok_or_else(denied)?;
    let current = current.ok_or_else(denied)?;
    if revision == 0 || keys.is_empty() || keys.len() > 32 || !keys.contains_key(&current) {
        return Err(denied());
    }
    // Equal secrets under multiple version IDs defeat retirement semantics.
    let mut fingerprints = std::collections::BTreeSet::new();
    for value in keys.values().chain(legacy.iter()) {
        if !fingerprints.insert(Sha256::digest(&value.secret).to_vec()) {
            return Err(denied());
        }
    }
    Ok(Parsed {
        revision,
        current,
        keys,
        legacy,
    })
}
impl BlockTokenSigner {
    pub fn from_key(key: &[u8]) -> Result<Self> {
        if !(32..=4096).contains(&key.len()) {
            return Err(DataNodeError::InvalidMeta(
                "block token key must contain 32..4096 bytes".into(),
            ));
        }
        Ok(Self(Arc::new(RwLock::new(KeyState {
            raw: Some(key.to_vec()),
            path: None,
            digest: vec![],
            revision: 0,
            current: 0,
            keys: BTreeMap::new(),
            legacy: None,
            seen: BTreeMap::new(),
            legacy_seen: None,
            retired: Default::default(),
            legacy_retired: false,
        }))))
    }
    /// Strict versioned keyring, reloaded atomically before every use. Publish
    /// changes with an atomic rename and monotonically increasing revision.
    pub fn from_keyring_file(path: impl AsRef<Path>) -> Result<Self> {
        let signer = Self(Arc::new(RwLock::new(KeyState {
            raw: None,
            path: Some(path.as_ref().to_path_buf()),
            digest: vec![],
            revision: 0,
            current: 0,
            keys: BTreeMap::new(),
            legacy: None,
            seen: BTreeMap::new(),
            legacy_seen: None,
            retired: Default::default(),
            legacy_retired: false,
        })));
        signer.refresh()?;
        Ok(signer)
    }
    fn refresh(&self) -> Result<()> {
        let mut state = self.0.write().map_err(|_| denied())?;
        let Some(path) = &state.path else {
            return Ok(());
        };
        use std::io::Read;
        let mut bytes = Vec::new();
        std::fs::File::open(path)?
            .take(256 * 1024 + 1)
            .read_to_end(&mut bytes)?;
        if bytes.len() > 256 * 1024 {
            return Err(denied());
        }
        let digest = Sha256::digest(&bytes).to_vec();
        if digest == state.digest {
            return Ok(());
        }
        let parsed = parse_keyring(&bytes)?;
        if parsed.revision <= state.revision
            || (state.current > 0 && parsed.current < state.current)
        {
            return Err(denied());
        }
        for (id, key) in &parsed.keys {
            if state.retired.contains(id) {
                return Err(denied());
            }
            if state
                .seen
                .get(id)
                .is_some_and(|old| old != &Sha256::digest(&key.secret).to_vec())
            {
                return Err(denied());
            }
        }
        if let Some(key) = &parsed.legacy
            && (state.legacy_retired
                || state
                    .legacy_seen
                    .as_ref()
                    .is_some_and(|old| old != &Sha256::digest(&key.secret).to_vec()))
        {
            return Err(denied());
        }
        let removed: Vec<_> = state
            .keys
            .keys()
            .filter(|id| !parsed.keys.contains_key(id))
            .copied()
            .collect();
        state.retired.extend(removed);
        if state.legacy.is_some() && parsed.legacy.is_none() {
            state.legacy_retired = true;
        }
        for (id, key) in &parsed.keys {
            state.seen.insert(*id, Sha256::digest(&key.secret).to_vec());
        }
        if let Some(key) = &parsed.legacy {
            state.legacy_seen = Some(Sha256::digest(&key.secret).to_vec());
        }
        state.revision = parsed.revision;
        state.current = parsed.current;
        state.keys = parsed.keys;
        state.legacy = parsed.legacy;
        state.digest = digest;
        Ok(())
    }
    pub fn issue(
        &self,
        id: &BlockId,
        user: &str,
        access: BlockAccess,
        ttl_seconds: u64,
    ) -> Result<TokenProto> {
        if !(1..=900).contains(&ttl_seconds)
            || user.is_empty()
            || user.len() > 256
            || user.chars().any(char::is_control)
        {
            return Err(denied());
        }
        self.refresh()?;
        let state = self.0.read().map_err(|_| denied())?;
        let expires = now()?.checked_add(ttl_seconds).ok_or_else(denied)?;
        let (secret, key_id, kind) = if let Some(raw) = &state.raw {
            (raw.as_slice(), None, KIND)
        } else {
            let key = state.keys.get(&state.current).ok_or_else(denied)?;
            if key.until < expires {
                return Err(denied());
            }
            (key.secret.as_slice(), Some(state.current), KIND_V2)
        };
        let identifier = Claims {
            user: user.into(),
            pool: id.pool_id.clone(),
            block: id.block_id,
            generation: id.generation_stamp,
            write: access == BlockAccess::Write,
            expires,
            key_id,
        }
        .encode_to_vec();
        Ok(TokenProto {
            password: mac(secret, &identifier),
            identifier,
            kind: kind.into(),
            service: id.pool_id.clone(),
        })
    }
    pub fn verify(
        &self,
        token: &TokenProto,
        id: &BlockId,
        user: &str,
        access: BlockAccess,
    ) -> Result<()> {
        if ![KIND, KIND_V2].contains(&token.kind.as_str())
            || token.service != id.pool_id
            || token.identifier.len() > 1024
            || token.password.len() != 32
        {
            return Err(denied());
        }
        let c = Claims::decode(token.identifier.as_slice()).map_err(|_| denied())?;
        let now = now()?;
        self.refresh()?;
        let state = self.0.read().map_err(|_| denied())?;
        let secret = match (token.kind.as_str(), c.key_id) {
            (KIND, None) => {
                if let Some(raw) = &state.raw {
                    raw.as_slice()
                } else {
                    let key = state.legacy.as_ref().ok_or_else(denied)?;
                    if now >= key.until || c.expires > key.until {
                        return Err(denied());
                    }
                    key.secret.as_slice()
                }
            }
            (KIND_V2, Some(id)) => {
                let key = state.keys.get(&id).ok_or_else(denied)?;
                if now >= key.until || c.expires > key.until {
                    return Err(denied());
                }
                key.secret.as_slice()
            }
            _ => return Err(denied()),
        };
        if !bool::from(mac(secret, &token.identifier).ct_eq(&token.password)) {
            return Err(denied());
        }
        if c.user != user
            || c.pool != id.pool_id
            || c.block != id.block_id
            || c.generation != id.generation_stamp
            || c.write != (access == BlockAccess::Write)
            || c.expires <= now
            || c.expires > now.saturating_add(900)
        {
            return Err(denied());
        }
        Ok(())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    struct Temp(PathBuf);
    impl Temp {
        fn new() -> Self {
            static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
            let dir = std::env::temp_dir().join(format!(
                "block-rotation-{}-{}-{}",
                std::process::id(),
                now().unwrap(),
                NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            ));
            std::fs::create_dir(&dir).unwrap();
            Self(dir)
        }
        fn path(&self) -> PathBuf {
            self.0.join("keyring")
        }
        fn publish(&self, revision: u64, current: u64, keys: &[(u64, u8, u64)]) {
            let mut text =
                format!("native-block-keyring-v1\nrevision {revision}\ncurrent {current}\n");
            for (id, byte, until) in keys {
                text.push_str(&format!(
                    "key {id} {} {until}\n",
                    format!("{byte:02x}").repeat(32)
                ));
            }
            // Readers hold their lock only while loading a complete file.
            // Tests serialize publication against active readers where necessary.
            std::fs::write(self.path(), text).unwrap();
        }
    }
    impl Drop for Temp {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    #[test]
    fn staged_rotation_switches_shared_clones_and_retires_old_keys() {
        let dir = Temp::new();
        let until = now().unwrap() + 3600;
        dir.publish(1, 1, &[(1, 11, until)]);
        let nn = BlockTokenSigner::from_keyring_file(dir.path()).unwrap();
        let clone = nn.clone();
        let dn_dir = Temp::new();
        dn_dir.publish(1, 1, &[(1, 11, until)]);
        let dn = BlockTokenSigner::from_keyring_file(dn_dir.path()).unwrap();
        let id = BlockId::new("BP-rotation", 1, 2);
        let old = nn.issue(&id, "alice", BlockAccess::Read, 60).unwrap();
        assert_eq!(old.kind, KIND_V2);
        assert_eq!(
            Claims::decode(old.identifier.as_slice()).unwrap().key_id,
            Some(1)
        );
        dn_dir.publish(2, 1, &[(1, 11, until), (2, 22, until)]);
        dn.verify(&old, &id, "alice", BlockAccess::Read).unwrap();
        dir.publish(2, 2, &[(1, 11, until), (2, 22, until)]);
        let new = clone.issue(&id, "alice", BlockAccess::Read, 60).unwrap();
        assert_eq!(
            Claims::decode(new.identifier.as_slice()).unwrap().key_id,
            Some(2)
        );
        for token in [&old, &new] {
            dn.verify(token, &id, "alice", BlockAccess::Read).unwrap();
        }
        let mut relabeled = new.clone();
        let mut claims = Claims::decode(relabeled.identifier.as_slice()).unwrap();
        claims.key_id = Some(1);
        relabeled.identifier = claims.encode_to_vec();
        assert!(
            dn.verify(&relabeled, &id, "alice", BlockAccess::Read)
                .is_err()
        );
        relabeled = new.clone();
        relabeled.kind = KIND.into();
        assert!(
            dn.verify(&relabeled, &id, "alice", BlockAccess::Read)
                .is_err()
        );
        dn_dir.publish(3, 2, &[(2, 22, until)]);
        assert!(dn.verify(&old, &id, "alice", BlockAccess::Read).is_err());
        dn.verify(&new, &id, "alice", BlockAccess::Read).unwrap();
        dn_dir.publish(4, 2, &[(1, 11, until), (2, 22, until)]);
        assert!(dn.verify(&old, &id, "alice", BlockAccess::Read).is_err());
        // Original raw-key mode still emits and verifies its unchanged V1 token.
        let raw = BlockTokenSigner::from_key(&[11; 32]).unwrap();
        let legacy = raw.issue(&id, "alice", BlockAccess::Read, 60).unwrap();
        assert_eq!(legacy.kind, KIND);
        raw.verify(&legacy, &id, "alice", BlockAccess::Read)
            .unwrap();
    }
    #[test]
    fn malformed_rollback_reused_ids_and_expired_windows_fail_closed() {
        let dir = Temp::new();
        let until = now().unwrap() + 3600;
        dir.publish(1, 1, &[(1, 11, until)]);
        let signer = BlockTokenSigner::from_keyring_file(dir.path()).unwrap();
        let id = BlockId::new("BP-window", 1, 2);
        let old = signer.issue(&id, "alice", BlockAccess::Read, 60).unwrap();
        dir.publish(2, 2, &[(1, 11, until), (2, 22, until)]);
        signer.refresh().unwrap();
        dir.publish(1, 1, &[(1, 11, until)]);
        assert!(signer.issue(&id, "alice", BlockAccess::Read, 60).is_err());
        dir.publish(3, 2, &[(1, 33, until), (2, 22, until)]);
        assert!(
            signer
                .verify(&old, &id, "alice", BlockAccess::Read)
                .is_err()
        );
        dir.publish(3, 2, &[(1, 11, now().unwrap() - 1), (2, 22, until)]);
        assert!(
            signer
                .verify(&old, &id, "alice", BlockAccess::Read)
                .is_err()
        );
        let new = signer.issue(&id, "alice", BlockAccess::Read, 60).unwrap();
        signer
            .verify(&new, &id, "alice", BlockAccess::Read)
            .unwrap();
        dir.publish(4, 2, &[(2, 22, now().unwrap() + 10)]);
        assert!(signer.issue(&id, "alice", BlockAccess::Read, 60).is_err());
        std::fs::write(dir.path(), "SECRET invalid partial keyring").unwrap();
        let err = signer
            .issue(&id, "alice", BlockAccess::Read, 60)
            .unwrap_err()
            .to_string();
        assert!(!err.contains("SECRET"));
        assert_eq!(format!("{signer:?}"), "BlockTokenSigner([redacted])");
    }
    #[test]
    fn legacy_raw_tokens_have_an_explicit_retirement_window() {
        let dir = Temp::new();
        let until = now().unwrap() + 3600;
        dir.publish(1, 2, &[(2, 22, until)]);
        let mut config = std::fs::read_to_string(dir.path()).unwrap();
        config.push_str(&format!("legacy {} {until}\n", "0b".repeat(32)));
        std::fs::write(dir.path(), config).unwrap();
        let dn = BlockTokenSigner::from_keyring_file(dir.path()).unwrap();
        let raw = BlockTokenSigner::from_key(&[11; 32]).unwrap();
        let id = BlockId::new("BP-legacy", 1, 2);
        let token = raw.issue(&id, "alice", BlockAccess::Read, 60).unwrap();
        dn.verify(&token, &id, "alice", BlockAccess::Read).unwrap();
        dir.publish(2, 2, &[(2, 22, until)]);
        assert!(dn.verify(&token, &id, "alice", BlockAccess::Read).is_err());
    }
    #[test]
    fn concurrent_shared_clones_validate_both_versions_after_switch() {
        let dir = Temp::new();
        let until = now().unwrap() + 3600;
        dir.publish(1, 1, &[(1, 11, until), (2, 22, until)]);
        let signer = BlockTokenSigner::from_keyring_file(dir.path()).unwrap();
        let id = BlockId::new("BP-concurrent", 1, 2);
        let old = signer.issue(&id, "alice", BlockAccess::Read, 60).unwrap();
        dir.publish(2, 2, &[(1, 11, until), (2, 22, until)]);
        let threads: Vec<_> = (0..8)
            .map(|_| {
                let (signer, id, old) = (signer.clone(), id.clone(), old.clone());
                std::thread::spawn(move || {
                    for _ in 0..30 {
                        let new = signer.issue(&id, "alice", BlockAccess::Read, 60).unwrap();
                        assert_eq!(
                            Claims::decode(new.identifier.as_slice()).unwrap().key_id,
                            Some(2)
                        );
                        signer
                            .verify(&old, &id, "alice", BlockAccess::Read)
                            .unwrap();
                        signer
                            .verify(&new, &id, "alice", BlockAccess::Read)
                            .unwrap();
                    }
                })
            })
            .collect();
        for thread in threads {
            thread.join().unwrap();
        }
    }
    #[test]
    fn live_mtls_datanode_accepts_staged_keys_then_rejects_retired_token() {
        use hadoop_ipc::tls::{ClientIdentity, ServerIdentity, pem_fingerprint};
        let dir = Temp::new();
        let until = now().unwrap() + 3600;
        dir.publish(1, 1, &[(1, 11, until), (2, 22, until)]);
        let signer = BlockTokenSigner::from_keyring_file(dir.path()).unwrap();
        let ca = include_bytes!("../../ipc/tests/fixtures/ca.pem");
        let cert = include_bytes!("../../ipc/tests/fixtures/alice.pem");
        let client = ClientIdentity::from_pem(
            ca,
            cert,
            include_bytes!("../../ipc/tests/fixtures/alice.key"),
            "localhost",
        )
        .unwrap();
        let server = ServerIdentity::from_pem(
            ca,
            include_bytes!("../../ipc/tests/fixtures/server.pem"),
            include_bytes!("../../ipc/tests/fixtures/server.key"),
            [(pem_fingerprint(cert).unwrap(), "alice".into())]
                .into_iter()
                .collect(),
        )
        .unwrap();
        let store = crate::BlockStore::open(dir.0.join("data"), 512)
            .unwrap()
            .with_transfer_tls(server, client.clone())
            .with_block_token_signer(signer.clone());
        let id = BlockId::new("BP-hot-rotation", 1, 2);
        store
            .write_block(&id, b"rotation remains online", true)
            .unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let thread = std::thread::spawn(move || {
            for _ in 0..4 {
                let (stream, _) = listener.accept().unwrap();
                let _ = crate::transfer::handle_owned_connection(&store, stream);
            }
        });
        let old = signer.issue(&id, "alice", BlockAccess::Read, 60).unwrap();
        let read = |token: &TokenProto| {
            crate::transfer::read_block_authorized(address, &id, 0, 100, Some(&client), Some(token))
        };
        assert_eq!(read(&old).unwrap(), b"rotation remains online");
        dir.publish(2, 2, &[(1, 11, until), (2, 22, until)]);
        let new = signer.issue(&id, "alice", BlockAccess::Read, 60).unwrap();
        assert_eq!(read(&new).unwrap(), b"rotation remains online");
        dir.publish(3, 2, &[(2, 22, until)]);
        assert!(read(&old).is_err());
        assert_eq!(read(&new).unwrap(), b"rotation remains online");
        thread.join().unwrap();
    }
    #[test]
    fn rfc4231_hmac_vector() {
        assert_eq!(
            mac(&[0x0b; 20], b"Hi There"),
            [
                0xb0, 0x34, 0x4c, 0x61, 0xd8, 0xdb, 0x38, 0x53, 0x5c, 0xa8, 0xaf, 0xce, 0xaf, 0x0b,
                0xf1, 0x2b, 0x88, 0x1d, 0xc2, 0x00, 0xc9, 0x83, 0x3d, 0xa7, 0x26, 0xe9, 0x37, 0x6c,
                0x2e, 0x32, 0xcf, 0xf7
            ]
        );
    }
    #[test]
    fn capability_binds_user_block_generation_access_expiry_and_mac() {
        let signer = BlockTokenSigner::from_key(&[7; 32]).unwrap();
        let id = BlockId::new("BP-token", 1, 2);
        let token = signer.issue(&id, "alice", BlockAccess::Read, 60).unwrap();
        signer
            .verify(&token, &id, "alice", BlockAccess::Read)
            .unwrap();
        assert!(
            signer
                .verify(&token, &id, "bob", BlockAccess::Read)
                .is_err()
        );
        assert!(
            signer
                .verify(&token, &id, "alice", BlockAccess::Write)
                .is_err()
        );
        assert!(
            signer
                .verify(
                    &token,
                    &BlockId::new("BP-token", 1, 3),
                    "alice",
                    BlockAccess::Read
                )
                .is_err()
        );
        let mut bad = token.clone();
        bad.password[0] ^= 1;
        assert!(
            signer
                .verify(&bad, &id, "alice", BlockAccess::Read)
                .is_err()
        );
        let mut claims = Claims::decode(token.identifier.as_slice()).unwrap();
        claims.expires = now().unwrap() - 1;
        bad.identifier = claims.encode_to_vec();
        bad.password = mac(&[7; 32], &bad.identifier);
        assert!(
            signer
                .verify(&bad, &id, "alice", BlockAccess::Read)
                .is_err()
        );
    }
}
