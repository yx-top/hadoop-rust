//! Explicit native client encryption, AES-256-GCM envelope + authenticated frames.
//! This format is not Hadoop encryption zones/KMS or FileEncryptionInfoProto.
use super::*;
use ring::aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::File,
    io::{Seek, SeekFrom},
    sync::Arc,
};
use zeroize::{Zeroize, Zeroizing};
struct RawVersions(Vec<(String, [u8; 32])>);
impl Drop for RawVersions {
    fn drop(&mut self) {
        for (_, bytes) in &mut self.0 {
            bytes.zeroize();
        }
    }
}
const MAGIC: &[u8; 8] = b"NHENC001";
const RECORD: usize = 65536;
fn failed() -> Error {
    invalid("native encryption authentication failed")
}
fn io_failed() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "native encryption authentication failed",
    )
}
fn key(bytes: &[u8]) -> Result<LessSafeKey> {
    Ok(LessSafeKey::new(
        UnboundKey::new(&AES_256_GCM, bytes).map_err(|_| failed())?,
    ))
}
fn random<const N: usize>() -> Result<[u8; N]> {
    let mut bytes = [0; N];
    getrandom::fill(&mut bytes).map_err(|_| invalid("OS randomness unavailable"))?;
    Ok(bytes)
}
fn canonical(path: &str) -> Result<String> {
    if !path.starts_with('/')
        || path == "/"
        || path.len() > 4096
        || path.chars().any(char::is_control)
        || path[1..]
            .split('/')
            .any(|p| p.is_empty() || p == "." || p == "..")
    {
        return Err(invalid(
            "encryption requires a canonical absolute file path",
        ));
    }
    Ok(path.into())
}
pub struct EncryptionKeys {
    active: String,
    keys: BTreeMap<String, LessSafeKey>,
}
impl std::fmt::Debug for EncryptionKeys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncryptionKeys")
            .field("active", &self.active)
            .field("versions", &self.keys.keys().collect::<Vec<_>>())
            .finish()
    }
}
impl EncryptionKeys {
    pub fn from_keys(active: impl Into<String>, versions: Vec<(String, [u8; 32])>) -> Result<Self> {
        let active = active.into();
        let mut versions = RawVersions(versions);
        if versions.0.is_empty() || versions.0.len() > 64 {
            return Err(invalid("encryption keyring requires 1..64 versions"));
        }
        let mut keys = BTreeMap::new();
        for (id, bytes) in &mut versions.0 {
            let id = std::mem::take(id);
            if id.is_empty()
                || id.len() > 64
                || !id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
            {
                bytes.zeroize();
                return Err(invalid("invalid encryption key version"));
            }
            let parsed = key(bytes);
            bytes.zeroize();
            if keys.insert(id, parsed?).is_some() {
                return Err(invalid("duplicate encryption key version"));
            }
        }
        if !keys.contains_key(&active) {
            return Err(invalid("active encryption key version is missing"));
        }
        Ok(Self { active, keys })
    }
    /// Lines are VERSION followed by exactly 64 hex digits (32-byte KEK).
    pub fn from_file(path: impl AsRef<std::path::Path>, active: impl Into<String>) -> Result<Self> {
        let path = path.as_ref();
        if std::fs::metadata(path)?.len() > 16384 {
            return Err(invalid("encryption keyring too large"));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if std::fs::metadata(path)?.permissions().mode() & 0o077 != 0 {
                return Err(invalid(
                    "encryption keyring must deny group/other permissions",
                ));
            }
        }
        let mut text = Zeroizing::new(String::new());
        File::open(path)?.take(16385).read_to_string(&mut text)?;
        if text.len() > 16384 {
            return Err(invalid("encryption keyring too large"));
        }
        let result = (|| {
            let mut versions = RawVersions(vec![]);
            for line in text
                .lines()
                .filter(|l| !l.trim().is_empty() && !l.trim_start().starts_with('#'))
            {
                let fields: Vec<_> = line.split_whitespace().collect();
                if fields.len() != 2
                    || (fields[1].len() != 64 || !fields[1].bytes().all(|b| b.is_ascii_hexdigit()))
                {
                    return Err(invalid("invalid encryption keyring line"));
                }
                let mut bytes = [0; 32];
                for (i, b) in bytes.iter_mut().enumerate() {
                    *b = u8::from_str_radix(&fields[1][i * 2..i * 2 + 2], 16)
                        .map_err(|_| invalid("invalid encryption key hex"))?;
                }
                versions.0.push((fields[0].into(), bytes));
            }
            Self::from_keys(active, std::mem::take(&mut versions.0))
        })();
        text.zeroize();
        result
    }
}
#[derive(Clone, PartialEq, Message)]
struct Header {
    #[prost(uint32, required, tag = "1")]
    version: u32,
    #[prost(string, required, tag = "2")]
    key_id: String,
    #[prost(bytes = "vec", required, tag = "3")]
    file_id: Vec<u8>,
    #[prost(bytes = "vec", required, tag = "4")]
    wrap_nonce: Vec<u8>,
    #[prost(bytes = "vec", required, tag = "5")]
    wrapped_dek: Vec<u8>,
    #[prost(bytes = "vec", required, tag = "6")]
    nonce_prefix: Vec<u8>,
    #[prost(uint32, required, tag = "7")]
    record_size: u32,
}
fn wrap_aad(header: &Header, path: &str) -> Vec<u8> {
    let mut h = header.clone();
    h.wrapped_dek.clear();
    let mut out = MAGIC.to_vec();
    out.extend_from_slice(&(path.len() as u32).to_be_bytes());
    out.extend_from_slice(path.as_bytes());
    out.extend(h.encode_to_vec());
    out
}
fn nonce(prefix: &[u8], index: u64) -> Nonce {
    let mut n = [0; 12];
    n[..4].copy_from_slice(prefix);
    n[4..].copy_from_slice(&index.to_be_bytes());
    Nonce::assume_unique_for_key(n)
}
fn aad(hash: &[u8], index: u64, flag: u8, len: usize) -> Vec<u8> {
    let mut out = hash.to_vec();
    out.extend_from_slice(&index.to_be_bytes());
    out.push(flag);
    out.extend_from_slice(&(len as u32).to_be_bytes());
    out
}
pub(crate) struct EncryptReader<'a, R: Read> {
    reader: &'a mut R,
    key: LessSafeKey,
    prefix: Vec<u8>,
    hash: Vec<u8>,
    pending: Vec<u8>,
    cursor: usize,
    index: u64,
    total: u64,
    done: bool,
}
impl<'a, R: Read> EncryptReader<'a, R> {
    pub(crate) fn total(&self) -> u64 {
        self.total
    }
    pub(crate) fn new(reader: &'a mut R, path: &str, keys: &EncryptionKeys) -> Result<Self> {
        let path = canonical(path)?;
        let mut dek = Zeroizing::new(random::<32>()?);
        let file_key = key(dek.as_ref())?;
        let mut header = Header {
            version: 1,
            key_id: keys.active.clone(),
            file_id: random::<16>()?.to_vec(),
            wrap_nonce: random::<12>()?.to_vec(),
            wrapped_dek: vec![],
            nonce_prefix: random::<4>()?.to_vec(),
            record_size: RECORD as u32,
        };
        let mut wrapped = dek.to_vec();
        dek.zeroize();
        keys.keys[&keys.active]
            .seal_in_place_append_tag(
                Nonce::assume_unique_for_key(
                    header
                        .wrap_nonce
                        .as_slice()
                        .try_into()
                        .map_err(|_| failed())?,
                ),
                Aad::from(wrap_aad(&header, &path)),
                &mut wrapped,
            )
            .map_err(|_| failed())?;
        header.wrapped_dek = wrapped;
        let encoded = header.encode_to_vec();
        let hash = Sha256::digest(&encoded).to_vec();
        let mut pending = MAGIC.to_vec();
        pending.extend_from_slice(&(encoded.len() as u32).to_be_bytes());
        pending.extend(encoded);
        Ok(Self {
            reader,
            key: file_key,
            prefix: header.nonce_prefix,
            hash,
            pending,
            cursor: 0,
            index: 0,
            total: 0,
            done: false,
        })
    }
    fn next(&mut self) -> io::Result<()> {
        let mut plain = vec![0; RECORD];
        let n = fill_block(self.reader, &mut plain).map_err(|e| io::Error::other(e.to_string()))?;
        plain.truncate(n);
        let flag = if n == 0 {
            plain.extend_from_slice(&self.total.to_be_bytes());
            plain.extend_from_slice(&self.index.to_be_bytes());
            self.done = true;
            1
        } else {
            self.total = self.total.checked_add(n as u64).ok_or_else(io_failed)?;
            0
        };
        let len = plain.len();
        self.key
            .seal_in_place_append_tag(
                nonce(&self.prefix, self.index),
                Aad::from(aad(&self.hash, self.index, flag, len)),
                &mut plain,
            )
            .map_err(|_| io_failed())?;
        self.index = self.index.checked_add(1).ok_or_else(io_failed)?;
        self.pending = vec![flag];
        self.pending.extend_from_slice(&(len as u32).to_be_bytes());
        self.pending.extend(plain);
        self.cursor = 0;
        Ok(())
    }
}
impl<R: Read> Read for EncryptReader<'_, R> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        if self.cursor == self.pending.len() {
            if self.done {
                return Ok(0);
            }
            self.next()?;
        }
        let n = out.len().min(self.pending.len() - self.cursor);
        out[..n].copy_from_slice(&self.pending[self.cursor..self.cursor + n]);
        self.cursor += n;
        Ok(n)
    }
}
enum Phase {
    Prefix,
    Header(usize),
    Frame,
    Body(u8, usize),
    Done,
}
pub(crate) struct DecryptWriter {
    keys: Arc<EncryptionKeys>,
    path: String,
    phase: Phase,
    pending: Vec<u8>,
    key: Option<LessSafeKey>,
    prefix: Vec<u8>,
    hash: Vec<u8>,
    index: u64,
    total: u64,
    spool: File,
}
impl DecryptWriter {
    pub(crate) fn new(path: &str, keys: Arc<EncryptionKeys>) -> Result<Self> {
        Ok(Self {
            keys,
            path: canonical(path)?,
            phase: Phase::Prefix,
            pending: vec![],
            key: None,
            prefix: vec![],
            hash: vec![],
            index: 0,
            total: 0,
            spool: tempfile::tempfile()?,
        })
    }
    fn parse(&mut self) -> Result<()> {
        loop {
            let needed = match self.phase {
                Phase::Prefix => 12,
                Phase::Header(n) => n,
                Phase::Frame => 5,
                Phase::Body(_, n) => n + 16,
                Phase::Done => {
                    if !self.pending.is_empty() {
                        return Err(failed());
                    }
                    return Ok(());
                }
            };
            if self.pending.len() < needed {
                return Ok(());
            }
            let mut bytes: Vec<_> = self.pending.drain(..needed).collect();
            match self.phase {
                Phase::Prefix => {
                    if &bytes[..8] != MAGIC {
                        return Err(invalid(
                            "encryption enabled but file is not a native encrypted file",
                        ));
                    }
                    let n =
                        u32::from_be_bytes(bytes[8..].try_into().map_err(|_| failed())?) as usize;
                    if n == 0 || n > 4096 {
                        return Err(failed());
                    }
                    self.phase = Phase::Header(n);
                }
                Phase::Header(_) => {
                    let h = Header::decode(bytes.as_slice())?;
                    if h.version != 1
                        || h.file_id.len() != 16
                        || h.wrap_nonce.len() != 12
                        || h.wrapped_dek.len() != 48
                        || h.nonce_prefix.len() != 4
                        || h.record_size != RECORD as u32
                    {
                        return Err(failed());
                    }
                    let master = self.keys.keys.get(&h.key_id).ok_or_else(|| {
                        invalid("encrypted file requires unavailable key version")
                    })?;
                    let mut wrapped = h.wrapped_dek.clone();
                    let dek = master
                        .open_in_place(
                            Nonce::assume_unique_for_key(
                                h.wrap_nonce.as_slice().try_into().map_err(|_| failed())?,
                            ),
                            Aad::from(wrap_aad(&h, &self.path)),
                            &mut wrapped,
                        )
                        .map_err(|_| failed())?;
                    self.key = Some(key(dek)?);
                    wrapped.zeroize();
                    self.prefix = h.nonce_prefix;
                    self.hash = Sha256::digest(&bytes).to_vec();
                    self.phase = Phase::Frame;
                }
                Phase::Frame => {
                    let flag = bytes[0];
                    let n =
                        u32::from_be_bytes(bytes[1..].try_into().map_err(|_| failed())?) as usize;
                    if !((flag == 0 && n > 0 && n <= RECORD) || (flag == 1 && n == 16)) {
                        return Err(failed());
                    }
                    self.phase = Phase::Body(flag, n);
                }
                Phase::Body(flag, n) => {
                    let plain = self
                        .key
                        .as_ref()
                        .ok_or_else(failed)?
                        .open_in_place(
                            nonce(&self.prefix, self.index),
                            Aad::from(aad(&self.hash, self.index, flag, n)),
                            &mut bytes,
                        )
                        .map_err(|_| failed())?;
                    if flag == 1 {
                        let total =
                            u64::from_be_bytes(plain[..8].try_into().map_err(|_| failed())?);
                        let count =
                            u64::from_be_bytes(plain[8..].try_into().map_err(|_| failed())?);
                        if total != self.total || count != self.index {
                            return Err(failed());
                        }
                        self.phase = Phase::Done;
                    } else {
                        self.spool.write_all(plain)?;
                        self.total = self.total.checked_add(n as u64).ok_or_else(failed)?;
                        self.index = self.index.checked_add(1).ok_or_else(failed)?;
                        self.phase = Phase::Frame;
                    }
                    bytes.zeroize();
                }
                Phase::Done => unreachable!(),
            }
        }
    }
    pub(crate) fn finish(mut self, writer: &mut impl Write) -> Result<u64> {
        self.parse()?;
        if !matches!(self.phase, Phase::Done) || !self.pending.is_empty() {
            return Err(invalid(
                "encrypted file truncated before authenticated footer",
            ));
        }
        self.spool.seek(SeekFrom::Start(0))?;
        let n = io::copy(&mut self.spool, writer)?;
        if n != self.total {
            return Err(failed());
        }
        Ok(n)
    }
}
impl Write for DecryptWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        for chunk in bytes.chunks(4096) {
            self.pending.extend_from_slice(chunk);
            self.parse().map_err(|_| io_failed())?;
        }
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        self.spool.flush()
    }
}
impl HdfsClient {
    pub fn enable_encryption(&mut self, keys: EncryptionKeys) {
        self.encryption = Some(Arc::new(keys));
    }
    pub fn disable_encryption(&mut self) {
        self.encryption = None;
    }
    pub(crate) fn require_plain(&self, operation: &str) -> Result<()> {
        if self.encryption.is_some() {
            return Err(invalid(format!(
                "{operation} is unsupported while native encryption is enabled"
            )));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn keys(active: &str) -> Arc<EncryptionKeys> {
        Arc::new(
            EncryptionKeys::from_keys(active, vec![("v1".into(), [1; 32]), ("v2".into(), [2; 32])])
                .unwrap(),
        )
    }
    fn encrypt(data: &[u8], keys: &EncryptionKeys) -> Vec<u8> {
        let mut input = data;
        let mut reader = EncryptReader::new(&mut input, "/secret/file", keys).unwrap();
        let mut output = vec![];
        reader.read_to_end(&mut output).unwrap();
        assert_eq!(reader.total(), data.len() as u64);
        output
    }
    fn decrypt(
        data: &[u8],
        path: &str,
        keys: Arc<EncryptionKeys>,
        output: &mut Vec<u8>,
    ) -> Result<u64> {
        let mut writer = DecryptWriter::new(path, keys)?;
        for chunk in data.chunks(197) {
            writer.write_all(chunk)?;
        }
        writer.finish(output)
    }
    #[test]
    fn roundtrip_boundaries_and_randomness() {
        for n in [0, 1, 65535, 65536, 65537, 150003] {
            let input: Vec<_> = (0..n).map(|i| (i * 71) as u8).collect();
            let cipher = encrypt(&input, &keys("v1"));
            assert_ne!(cipher, encrypt(&input, &keys("v1")));
            let mut plain = vec![];
            assert_eq!(
                decrypt(&cipher, "/secret/file", keys("v1"), &mut plain).unwrap(),
                n as u64
            );
            assert_eq!(plain, input);
        }
    }
    #[test]
    fn rotation_keeps_old_version_required() {
        let old = encrypt(b"old", &keys("v1"));
        let new = encrypt(b"new", &keys("v2"));
        let mut out = vec![];
        decrypt(&old, "/secret/file", keys("v2"), &mut out).unwrap();
        assert_eq!(out, b"old");
        let only_new =
            Arc::new(EncryptionKeys::from_keys("v2", vec![("v2".into(), [2; 32])]).unwrap());
        out.clear();
        assert!(decrypt(&old, "/secret/file", only_new.clone(), &mut out).is_err());
        assert!(out.is_empty());
        decrypt(&new, "/secret/file", only_new, &mut out).unwrap();
        assert_eq!(out, b"new");
    }
    #[test]
    fn corruption_truncation_path_key_never_release_plaintext() {
        let cipher = encrypt(&vec![42; 70000], &keys("v1"));
        let mut out = vec![];
        assert!(decrypt(&cipher, "/other", keys("v1"), &mut out).is_err());
        let wrong =
            Arc::new(EncryptionKeys::from_keys("v1", vec![("v1".into(), [7; 32])]).unwrap());
        assert!(decrypt(&cipher, "/secret/file", wrong, &mut out).is_err());
        let hlen = u32::from_be_bytes(cipher[8..12].try_into().unwrap()) as usize;
        for at in [
            0,
            8,
            12,
            20,
            12 + hlen - 1,
            12 + hlen,
            12 + hlen + 5,
            65550,
            cipher.len() - 1,
        ] {
            let mut bad = cipher.clone();
            bad[at] ^= 1;
            assert!(
                decrypt(&bad, "/secret/file", keys("v1"), &mut out).is_err(),
                "tamper {at}"
            );
            assert!(out.is_empty());
        }
        for len in [
            0,
            1,
            11,
            12,
            12 + hlen - 1,
            12 + hlen,
            65550,
            cipher.len() - 1,
        ] {
            assert!(decrypt(&cipher[..len], "/secret/file", keys("v1"), &mut out).is_err());
            assert!(out.is_empty());
        }
        let mut bad = cipher.clone();
        bad.push(0);
        assert!(decrypt(&bad, "/secret/file", keys("v1"), &mut out).is_err());
        // Replay a fully authenticated first record at the next record index.
        let start = 12 + hlen;
        let end = start + 5 + RECORD + 16;
        let mut duplicate = cipher[..end].to_vec();
        duplicate.extend_from_slice(&cipher[start..]);
        assert!(decrypt(&duplicate, "/secret/file", keys("v1"), &mut out).is_err());
        assert!(out.is_empty());
    }
    #[test]
    fn malformed_paths_and_keyrings_are_rejected() {
        for path in ["relative", "/", "/a/", "/a//b", "/a/../b", "/a/./b", "/a\n"] {
            assert!(canonical(path).is_err());
        }
        assert!(EncryptionKeys::from_keys("missing", vec![("v1".into(), [1; 32])]).is_err());
        assert!(
            EncryptionKeys::from_keys("v1", vec![("v1".into(), [1; 32]), ("v1".into(), [2; 32])])
                .is_err()
        );
        let file = tempfile::NamedTempFile::new().unwrap();
        for text in [
            format!("v1 {}", "é".repeat(32)),
            "v1 deadbeef".into(),
            "v1 00 extra".into(),
        ] {
            std::fs::write(file.path(), text).unwrap();
            assert!(EncryptionKeys::from_file(file.path(), "v1").is_err());
        }
    }
}
