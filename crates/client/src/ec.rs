//! Native RS-6-3 containers on ordinary HDFS files. This does not impersonate
//! Hadoop LocatedStripedBlock or transparent Java EC file metadata.
use super::*;
use hadoop_datanode::erasure::ReedSolomon;
use sha2::{Digest, Sha256};
const FORMAT: &str = "native-hdfs-cauchy-rs-6-3-v1";
const MAX_MANIFEST: usize = 4 * 1024 * 1024;
#[derive(Debug, Clone)]
pub struct EcOptions {
    pub cell_size: usize,
    pub max_stripes: usize,
}
impl Default for EcOptions {
    fn default() -> Self {
        Self {
            cell_size: 1024 * 1024,
            max_stripes: 4096,
        }
    }
}
#[derive(Clone, PartialEq, Message)]
struct Manifest {
    #[prost(string, required, tag = "1")]
    format: String,
    #[prost(uint32, required, tag = "2")]
    cell_size: u32,
    #[prost(uint64, required, tag = "3")]
    length: u64,
    #[prost(message, repeated, tag = "4")]
    stripes: Vec<Stripe>,
}
#[derive(Clone, PartialEq, Message)]
struct Stripe {
    #[prost(uint32, required, tag = "1")]
    length: u32,
    #[prost(bytes = "vec", repeated, tag = "2")]
    hashes: Vec<Vec<u8>>,
}
fn shard_path(root: &str, stripe: usize, unit: usize) -> String {
    format!("{root}/stripe-{stripe:08}-unit-{unit}")
}
fn validate(manifest: &Manifest) -> Result<()> {
    if manifest.format != FORMAT
        || manifest.cell_size == 0
        || manifest.cell_size > 1024 * 1024
        || manifest.stripes.len() > 4096
    {
        return Err(invalid("invalid native EC manifest policy"));
    }
    let mut total = 0u64;
    for (index, stripe) in manifest.stripes.iter().enumerate() {
        if stripe.length == 0
            || stripe.length as usize > manifest.cell_size as usize * 6
            || stripe.hashes.len() != 9
            || stripe.hashes.iter().any(|h| h.len() != 32)
            || (index + 1 < manifest.stripes.len() && stripe.length != manifest.cell_size * 6)
        {
            return Err(invalid("invalid native EC stripe layout"));
        }
        total = total
            .checked_add(stripe.length as u64)
            .ok_or_else(|| invalid("EC length overflow"))?;
    }
    if total != manifest.length {
        return Err(invalid("EC manifest length mismatch"));
    }
    Ok(())
}
fn encode_cells(bytes: &[u8], cell_size: usize) -> Result<Vec<Vec<u8>>> {
    let cell = bytes.len().min(cell_size);
    let mut cells = vec![vec![0; cell]; 6];
    for (i, data) in bytes.chunks(cell_size).enumerate() {
        cells[i][..data.len()].copy_from_slice(data);
    }
    let parity = ReedSolomon::rs_6_3().encode(&cells)?;
    cells.extend(parity);
    Ok(cells)
}
fn write_stripe(
    stripe: &Stripe,
    mut cells: Vec<Option<Vec<u8>>>,
    writer: &mut impl Write,
) -> Result<()> {
    let rs = ReedSolomon::rs_6_3();
    rs.reconstruct(&mut cells)?;
    let cells: Vec<_> = cells.into_iter().map(Option::unwrap).collect();
    for (unit, cell) in cells.iter().enumerate() {
        if Sha256::digest(cell).as_slice() != stripe.hashes[unit] {
            return Err(invalid("reconstructed EC shard digest mismatch"));
        }
    }
    if !rs.verify(&cells)? {
        return Err(invalid("native EC parity mismatch"));
    }
    let mut remaining = stripe.length as usize;
    for cell in &cells[..6] {
        let n = remaining.min(cell.len());
        writer.write_all(&cell[..n])?;
        remaining -= n;
    }
    if remaining != 0 {
        return Err(invalid("EC stripe truncated"));
    }
    Ok(())
}
impl HdfsClient {
    /// Atomically publish a directory containing RS-6-3 shards and a manifest.
    /// Each shard is an ordinary replication-one HDFS file; NN permissions,
    /// block capabilities, checksums and immutable pipeline recovery still apply.
    pub fn put_ec(
        &mut self,
        path: &str,
        reader: &mut impl Read,
        options: &EcOptions,
    ) -> Result<u64> {
        self.require_plain("EC with native encryption")?;
        if options.cell_size == 0
            || options.cell_size > 1024 * 1024
            || options.max_stripes == 0
            || options.max_stripes > 4096
        {
            return Err(invalid("EC cell must be 1..1MiB and stripe limit 1..4096"));
        }
        let path = path.trim_end_matches('/');
        if !path.starts_with('/') || path.is_empty() {
            return Err(invalid("EC destination must be an absolute non-root path"));
        }
        match self.stat(path) {
            Err(Error::NotFound(_)) => {}
            Ok(_) => return Err(invalid("EC destination already exists")),
            Err(e) => return Err(e),
        }
        let (parent, _) = path
            .rsplit_once('/')
            .ok_or_else(|| invalid("invalid EC destination"))?;
        let mut random = [0; 16];
        getrandom::fill(&mut random).map_err(|_| invalid("OS randomness unavailable"))?;
        let nonce: String = random.iter().map(|b| format!("{b:02x}")).collect();
        let staging = format!("{parent}/.native-ec-{nonce}.staging");
        let created: MkdirsResponseProto = self.rpc(
            "mkdirs",
            &MkdirsRequestProto {
                src: staging.clone(),
                masked: FsPermissionProto { perm: 0o700 },
                create_parent: true,
                unmasked: None,
            },
        )?;
        if !created.result {
            return Err(invalid("cannot create native EC staging directory"));
        }
        let result = (|| {
            let mut manifest = Manifest {
                format: FORMAT.into(),
                cell_size: options.cell_size as u32,
                length: 0,
                stripes: vec![],
            };
            let write = WriteOptions {
                block_size: options.cell_size,
                replication: 1,
                permission: 0o600,
                ..Default::default()
            };
            let mut stripe = vec![0; options.cell_size * 6];
            loop {
                let n = fill_block(reader, &mut stripe)?;
                if n == 0 {
                    break;
                }
                if manifest.stripes.len() >= options.max_stripes {
                    return Err(invalid("native EC stripe limit exceeded"));
                }
                let cells = encode_cells(&stripe[..n], options.cell_size)?;
                let hashes = cells.iter().map(|c| Sha256::digest(c).to_vec()).collect();
                let index = manifest.stripes.len();
                for (unit, bytes) in cells.iter().enumerate() {
                    self.put(
                        &shard_path(&staging, index, unit),
                        &mut bytes.as_slice(),
                        &write,
                    )?;
                }
                manifest.stripes.push(Stripe {
                    length: n as u32,
                    hashes,
                });
                manifest.length += n as u64;
                if manifest.encoded_len() > MAX_MANIFEST {
                    return Err(invalid("native EC manifest too large"));
                }
            }
            validate(&manifest)?;
            let bytes = manifest.encode_to_vec();
            self.put(
                &format!("{staging}/_native_ec_manifest"),
                &mut bytes.as_slice(),
                &WriteOptions {
                    block_size: MAX_MANIFEST,
                    replication: 3,
                    permission: 0o600,
                    ..Default::default()
                },
            )?;
            self.rename(&staging, path, false)?;
            Ok(manifest.length)
        })();
        if result.is_err() {
            let _ = self.remove(&staging, true);
        }
        result
    }
    /// Verify each stripe before output and reconstruct up to three missing or
    /// checksum-invalid cells. Repair is in memory; the source files are unchanged.
    pub fn get_ec(&mut self, path: &str, writer: &mut impl Write) -> Result<u64> {
        self.require_plain("EC with native encryption")?;
        let root = path.trim_end_matches('/');
        let mut bytes = vec![];
        self.get_range(
            &format!("{root}/_native_ec_manifest"),
            0,
            MAX_MANIFEST as u64 + 1,
            &mut bytes,
        )?;
        if bytes.len() > MAX_MANIFEST {
            return Err(invalid("native EC manifest too large"));
        }
        let manifest = Manifest::decode(bytes.as_slice())?;
        validate(&manifest)?;
        for (index, stripe) in manifest.stripes.iter().enumerate() {
            let len = (stripe.length as usize).min(manifest.cell_size as usize);
            let mut cells = vec![];
            for unit in 0..9 {
                let mut bytes = vec![];
                let result = self.get_range(
                    &shard_path(root, index, unit),
                    0,
                    len as u64 + 1,
                    &mut bytes,
                );
                if result.is_ok()
                    && bytes.len() == len
                    && Sha256::digest(&bytes).as_slice() == stripe.hashes[unit]
                {
                    cells.push(Some(bytes));
                } else {
                    cells.push(None);
                }
            }
            write_stripe(stripe, cells, writer)?;
        }
        Ok(manifest.length)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn full_and_tail_stripes_reconstruct_three_erasures_without_padding_leaks() {
        for len in [1, 136, 137, 138, 821, 822] {
            let data: Vec<_> = (0..len).map(|i| (i % 251) as u8).collect();
            let cells = encode_cells(&data, 137).unwrap();
            let stripe = Stripe {
                length: len as u32,
                hashes: cells.iter().map(|c| Sha256::digest(c).to_vec()).collect(),
            };
            for erased in [[0, 1, 2], [0, 4, 8], [6, 7, 8]] {
                let mut input: Vec<_> = cells.iter().cloned().map(Some).collect();
                for i in erased {
                    input[i] = None;
                }
                let mut output = vec![];
                write_stripe(&stripe, input, &mut output).unwrap();
                assert_eq!(output, data);
            }
            let mut corrupted: Vec<_> = cells.into_iter().map(Some).collect();
            corrupted[0].as_mut().unwrap()[0] ^= 1;
            assert!(write_stripe(&stripe, corrupted, &mut vec![]).is_err());
        }
    }
    #[test]
    fn manifest_rejects_layout_mismatch_and_supports_empty_file() {
        let mut manifest = Manifest {
            format: FORMAT.into(),
            cell_size: 137,
            length: 0,
            stripes: vec![],
        };
        validate(&manifest).unwrap();
        manifest.length = 1;
        assert!(validate(&manifest).is_err());
        manifest.length = 0;
        manifest.format = "unknown".into();
        assert!(validate(&manifest).is_err());
    }
}
