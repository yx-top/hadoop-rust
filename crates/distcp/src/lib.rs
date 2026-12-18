//! Sequential, bounded HDFS copy. This is a focused tool, not full Hadoop DistCp.
use anyhow::{Context, Result, anyhow, bail, ensure};
use hadoop_client::{Error as ClientError, HdfsClient};
use hadoop_datanode::{BlockId, transfer};
use hadoop_protocol::*;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    fs::File,
    io::{self, Read, Seek, SeekFrom, Write},
    net::{SocketAddr, ToSocketAddrs},
    path::PathBuf,
    time::{Duration, Instant},
};

#[derive(Clone, Debug)]
pub struct HdfsLocation {
    pub authority: String,
    pub path: String,
    addresses: BTreeSet<SocketAddr>,
}
impl HdfsLocation {
    pub fn parse(uri: &str) -> Result<Self> {
        let rest = uri
            .strip_prefix("hdfs://")
            .context("only hdfs:// URLs are supported")?;
        ensure!(
            !rest.contains(['?', '#', '@']),
            "credentials, queries and fragments are unsupported"
        );
        let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
        ensure!(!authority.is_empty(), "missing NameNode authority");
        let authority = if authority.starts_with('[') {
            if authority.ends_with(']') {
                format!("{authority}:9000")
            } else {
                authority.into()
            }
        } else if authority.contains(':') {
            ensure!(
                authority.bytes().filter(|c| *c == b':').count() == 1,
                "IPv6 addresses require brackets"
            );
            authority.into()
        } else {
            format!("{authority}:9000")
        };
        let path = percent_encoding::percent_decode_str(path)
            .decode_utf8()
            .context("HDFS path must be UTF-8")?;
        let mut clean = String::new();
        for component in path.split('/').filter(|c| !c.is_empty()) {
            ensure!(
                component != "."
                    && component != ".."
                    && component.len() <= 255
                    && !component.contains(['\0', ':']),
                "invalid HDFS path component"
            );
            clean.push('/');
            clean.push_str(component);
        }
        if clean.is_empty() {
            clean.push('/');
        }
        ensure!(clean.len() <= 8000, "HDFS path is too long");
        let addresses: BTreeSet<_> = authority
            .to_socket_addrs()
            .context("resolve NameNode authority")?
            .collect();
        ensure!(
            !addresses.is_empty() && addresses.iter().all(|a| a.port() != 0),
            "invalid NameNode address"
        );
        Ok(Self {
            authority,
            path: clean,
            addresses,
        })
    }
    fn same_cluster(&self, other: &Self) -> bool {
        self.addresses
            .iter()
            .any(|address| other.addresses.contains(address))
    }
}
#[derive(Debug, Clone)]
pub struct CopyOptions {
    pub user: String,
    pub block_size: usize,
    pub replication: u32,
    pub max_temp_bytes: u64,
    pub max_entries: usize,
    pub spool_dir: Option<PathBuf>,
}
impl Default for CopyOptions {
    fn default() -> Self {
        Self {
            user: "hdfs".into(),
            block_size: 1 << 20,
            replication: 3,
            max_temp_bytes: 1 << 30,
            max_entries: 100_000,
            spool_dir: None,
        }
    }
}
#[derive(Debug, Default)]
pub struct CopyReport {
    pub files: u64,
    pub directories: u64,
    pub bytes: u64,
}
struct Entry {
    source: String,
    relative: String,
    status: HdfsFileStatusProto,
}
struct Owned {
    path: String,
    id: u64,
    directory: bool,
}
fn parent(path: &str) -> &str {
    path.rsplit_once('/')
        .map(|(parent, _)| if parent.is_empty() { "/" } else { parent })
        .unwrap_or("/")
}
fn join(root: &str, child: &str) -> String {
    if child.is_empty() {
        root.into()
    } else {
        format!("{}/{}", root.trim_end_matches('/'), child)
    }
}
fn inside(path: &str, root: &str) -> bool {
    root == "/"
        || path == root
        || path
            .strip_prefix(root)
            .is_some_and(|tail| tail.starts_with('/'))
}
fn unique() -> Result<String> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).map_err(|e| anyhow!("random temporary name: {e}"))?;
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}
fn absent(client: &mut HdfsClient, path: &str) -> Result<()> {
    match client.stat(path) {
        Err(ClientError::NotFound(_)) => Ok(()),
        Ok(_) => bail!("destination already exists: {path}"),
        Err(error) => Err(error.into()),
    }
}
fn identity(status: &HdfsFileStatusProto) -> Result<u64> {
    status
        .file_id
        .filter(|id| *id > 0)
        .context("NameNode must return a stable inode fileId")
}
fn unchanged(old: &HdfsFileStatusProto, current: &HdfsFileStatusProto) -> bool {
    old.file_id == current.file_id
        && old.file_type == current.file_type
        && old.length == current.length
        && old.modification_time == current.modification_time
}

fn manifest(client: &mut HdfsClient, root: &str, options: &CopyOptions) -> Result<Vec<Entry>> {
    let mut entries = vec![];
    let mut pending = vec![(root.to_string(), String::new())];
    while let Some((source, relative)) = pending.pop() {
        ensure!(
            entries.len() < options.max_entries,
            "source exceeds max-entries"
        );
        let status = client.stat(&source)?;
        identity(&status)?;
        ensure!(
            matches!(status.file_type, 1 | 2),
            "symlinks and special files are unsupported: {source}"
        );
        if status.file_type == 2 {
            ensure!(
                status.length <= options.max_temp_bytes,
                "source file exceeds max-temp-bytes: {source}"
            );
        } else {
            let mut after = vec![];
            loop {
                let page: GetListingResponseProto = client.rpc(
                    "getListing",
                    &GetListingRequestProto {
                        src: source.clone(),
                        start_after: after.clone(),
                        need_location: false,
                    },
                )?;
                let page = page
                    .dir_list
                    .context("source directory vanished during listing")?;
                ensure!(
                    entries
                        .len()
                        .saturating_add(pending.len())
                        .saturating_add(page.partial_listing.len())
                        < options.max_entries,
                    "source exceeds max-entries"
                );
                let next = page.partial_listing.last().map(|s| s.path.clone());
                for item in page.partial_listing {
                    let name = String::from_utf8(item.path).context("non-UTF8 source name")?;
                    ensure!(
                        !name.is_empty() && !name.contains('/') && name != "." && name != "..",
                        "invalid directory listing name"
                    );
                    pending.push((join(&source, &name), join_relative(&relative, &name)));
                }
                if page.remaining_entries == 0 {
                    break;
                }
                after = next
                    .filter(|next| *next > after)
                    .context("listing continuation did not advance")?;
            }
        }
        entries.push(Entry {
            source,
            relative,
            status,
        });
    }
    entries.sort_by(|a, b| a.relative.cmp(&b.relative));
    Ok(entries)
}
fn join_relative(parent: &str, name: &str) -> String {
    if parent.is_empty() {
        name.into()
    } else {
        format!("{parent}/{name}")
    }
}
fn make_directory(client: &mut HdfsClient, path: &str, owned: &mut Vec<Owned>) -> Result<()> {
    absent(client, path)?;
    client.mkdirs(path, false)?;
    let status = client.stat(path)?;
    ensure!(status.file_type == 1, "staging directory changed type");
    owned.push(Owned {
        path: path.into(),
        id: identity(&status)?,
        directory: true,
    });
    Ok(())
}
fn check_owned(client: &mut HdfsClient, owned: &Owned) -> Result<()> {
    let status = client.stat(&owned.path)?;
    ensure!(
        identity(&status)? == owned.id && (status.file_type == 1) == owned.directory,
        "staging inode was replaced: {}",
        owned.path
    );
    Ok(())
}
fn cleanup(client: &mut HdfsClient, owned: &mut [Owned]) -> Vec<String> {
    owned.sort_by_key(|entry| std::cmp::Reverse(entry.path.matches('/').count()));
    let mut failures = vec![];
    for entry in owned {
        match client.stat(&entry.path) {
            Err(ClientError::NotFound(_)) => (),
            Ok(status)
                if status.file_id == Some(entry.id)
                    && (status.file_type == 1) == entry.directory =>
            {
                if let Err(error) = client.remove(&entry.path, false) {
                    failures.push(format!("{}: {error}", entry.path));
                }
            }
            Ok(_) => failures.push(format!("{}: inode changed, retained", entry.path)),
            Err(error) => failures.push(format!("{}: {error}", entry.path)),
        }
    }
    failures
}

/// Copy exactly one file or directory tree to an absent destination path.
pub fn copy(
    source: &HdfsLocation,
    destination: &HdfsLocation,
    options: &CopyOptions,
) -> Result<CopyReport> {
    ensure!(
        !options.user.is_empty()
            && (1..=hadoop_client::MAX_BLOCK_SIZE).contains(&options.block_size)
            && options.replication > 0
            && options.replication <= u16::MAX as u32
            && options.max_entries > 0
            && options.max_temp_bytes > 0,
        "invalid copy options"
    );
    ensure!(
        !destination.path.split('/').any(|part| part == ".snapshot"),
        "snapshot destinations are read-only"
    );
    ensure!(
        !source.same_cluster(destination) || !inside(&destination.path, &source.path),
        "same-cluster destination is equal to or nested beneath source"
    );
    let mut src = HdfsClient::connect(&source.authority, &options.user)?;
    let mut dst = HdfsClient::connect(&destination.authority, &options.user)?;
    absent(&mut dst, &destination.path)?;
    ensure!(
        dst.stat(parent(&destination.path))?.file_type == 1,
        "destination parent must be an existing directory"
    );
    let entries = manifest(&mut src, &source.path, options)?;
    let root = &entries[0];
    let staging = join(parent(&destination.path), &format!(".distcp-{}", unique()?));
    let mut owned = vec![];
    let result = (|| -> Result<CopyReport> {
        let mut report = CopyReport::default();
        if root.status.file_type == 1 {
            make_directory(&mut dst, &staging, &mut owned)?;
        }
        for entry in &entries {
            ensure!(
                unchanged(&entry.status, &src.stat(&entry.source)?),
                "source metadata changed: {}",
                entry.source
            );
            if entry.status.file_type == 1 {
                if !entry.relative.is_empty() {
                    make_directory(&mut dst, &join(&staging, &entry.relative), &mut owned)?;
                }
                report.directories += 1;
                continue;
            }
            for directory in owned.iter().filter(|entry| entry.directory) {
                check_owned(&mut dst, directory)?;
            }
            let target = if root.status.file_type == 1 {
                join(&staging, &entry.relative)
            } else {
                staging.clone()
            };
            let temporary = join(parent(&target), &format!(".distcp-file-{}", unique()?));
            let mut spool = if let Some(directory) = &options.spool_dir {
                tempfile::NamedTempFile::new_in(directory)?
            } else {
                tempfile::NamedTempFile::new()?
            };
            let mut sink = HashWriter::new(Some(spool.as_file_mut()), options.max_temp_bytes);
            let read = src
                .get(&entry.source, &mut sink)
                .with_context(|| format!("download source {}", entry.source))?;
            ensure!(read == entry.status.length, "source size changed");
            let expected = sink.finish();
            ensure!(
                unchanged(&entry.status, &src.stat(&entry.source)?),
                "source changed during download: {}",
                entry.source
            );
            spool.as_file_mut().seek(SeekFrom::Start(0))?;
            upload(
                &mut dst,
                &temporary,
                spool.as_file_mut(),
                options,
                &mut owned,
            )?;
            let mut verify = HashWriter::new(None, entry.status.length);
            let copied = dst.get(&temporary, &mut verify)?;
            ensure!(
                copied == read && verify.finish() == expected,
                "SHA256 verification failed: {}",
                entry.source
            );
            let file = owned
                .last_mut()
                .context("missing uploaded inode ownership")?;
            check_owned(&mut dst, file)?;
            absent(&mut dst, &target)?;
            dst.rename(&temporary, &target, false)?;
            file.path = target;
            report.files += 1;
            report.bytes = report
                .bytes
                .checked_add(read)
                .context("copied byte count overflow")?;
        }
        for inode in &owned {
            check_owned(&mut dst, inode)?;
        }
        // Re-check sources before publishing the verified tree.
        for entry in &entries {
            ensure!(
                unchanged(&entry.status, &src.stat(&entry.source)?),
                "source changed before publication: {}",
                entry.source
            );
        }
        absent(&mut dst, &destination.path)?;
        dst.rename(&staging, &destination.path, false).context(
            "atomic destination publication; inspect destination if the RPC outcome is uncertain",
        )?;
        Ok(report)
    })();
    match result {
        Ok(report) => Ok(report),
        Err(error) => {
            let failures = cleanup(&mut dst, &mut owned);
            if failures.is_empty() {
                Err(error)
            } else {
                Err(error.context(format!(
                    "some staging artifacts retained safely: {}",
                    failures.join("; ")
                )))
            }
        }
    }
}

struct HashWriter<'a> {
    file: Option<&'a mut File>,
    hash: Sha256,
    bytes: u64,
    limit: u64,
}
impl<'a> HashWriter<'a> {
    fn new(file: Option<&'a mut File>, limit: u64) -> Self {
        Self {
            file,
            hash: Sha256::new(),
            bytes: 0,
            limit,
        }
    }
    fn finish(self) -> [u8; 32] {
        self.hash.finalize().into()
    }
}
impl Write for HashWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() as u64 > self.limit.saturating_sub(self.bytes) {
            return Err(io::Error::other("temporary file limit exceeded"));
        }
        if let Some(file) = &mut self.file {
            file.write_all(bytes)?;
        }
        self.hash.update(bytes);
        self.bytes += bytes.len() as u64;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        if let Some(file) = &mut self.file {
            file.flush()?;
        }
        Ok(())
    }
}
fn upload(
    client: &mut HdfsClient,
    path: &str,
    reader: &mut File,
    options: &CopyOptions,
    owned: &mut Vec<Owned>,
) -> Result<()> {
    let client_name = format!("distcp-{}", unique()?);
    let response: CreateResponseProto = client.rpc(
        "create",
        &CreateRequestProto {
            src: path.into(),
            masked: FsPermissionProto { perm: 0o600 },
            client_name: client_name.clone(),
            create_flag: 1,
            create_parent: false,
            replication: options.replication,
            block_size: options.block_size as u64,
            ..Default::default()
        },
    )?;
    let status = response.fs.with_context(|| {
        format!("NameNode omitted created inode ID; retained unknown temporary file {path}")
    })?;
    let id = identity(&status)?;
    owned.push(Owned {
        path: path.into(),
        id,
        directory: false,
    });
    let mut previous = None;
    let mut lease = Instant::now();
    loop {
        let mut bytes = Vec::new();
        reader
            .take(options.block_size as u64)
            .read_to_end(&mut bytes)?;
        if bytes.is_empty() {
            break;
        }
        if lease.elapsed() > Duration::from_secs(20) {
            let _: RenewLeaseResponseProto = client.rpc(
                "renewLease",
                &RenewLeaseRequestProto {
                    client_name: client_name.clone(),
                    namespaces: vec![],
                },
            )?;
            lease = Instant::now();
        }
        let response: AddBlockResponseProto = client.rpc(
            "addBlock",
            &AddBlockRequestProto {
                src: path.into(),
                client_name: client_name.clone(),
                previous: previous.clone(),
                file_id: Some(id),
                ..Default::default()
            },
        )?;
        let mut block = response.block.b;
        let addresses = response
            .block
            .locs
            .iter()
            .map(|node| {
                let port = u16::try_from(node.id.xfer_port)?;
                ensure!(port > 0, "invalid DataNode port");
                Ok(SocketAddr::new(node.id.ip_addr.parse()?, port))
            })
            .collect::<Result<Vec<_>>>()?;
        transfer::write_block(
            &addresses,
            &BlockId::new(&block.pool_id, block.block_id, block.generation_stamp),
            &bytes,
        )?;
        block.num_bytes = Some(bytes.len() as u64);
        previous = Some(block);
    }
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let response: CompleteResponseProto = client.rpc(
            "complete",
            &CompleteRequestProto {
                src: path.into(),
                client_name: client_name.clone(),
                last: previous.clone(),
                file_id: Some(id),
            },
        )?;
        if response.result {
            break;
        }
        ensure!(Instant::now() < deadline, "complete timed out");
        std::thread::sleep(Duration::from_millis(100));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn url_canonicalization_and_tree_boundaries() {
        let source = HdfsLocation::parse("hdfs://127.0.0.1:9000//data/").unwrap();
        let nested = HdfsLocation::parse("hdfs://localhost:9000/data/child").unwrap();
        assert!(source.same_cluster(&nested));
        assert!(inside(&nested.path, &source.path));
        assert!(!inside("/database", "/data"));
        assert_eq!(
            HdfsLocation::parse("hdfs://127.0.0.1:9000/data/file%20name")
                .unwrap()
                .path,
            "/data/file name"
        );
        for invalid in [
            "file:///tmp/a",
            "hdfs://127.0.0.1/data/%2e%2e/a",
            "hdfs://user@127.0.0.1/a",
            "hdfs://127.0.0.1/a?x=1",
        ] {
            assert!(HdfsLocation::parse(invalid).is_err());
        }
    }
    #[test]
    fn cleanup_retains_an_inode_replaced_by_another_writer() {
        let directory = tempfile::tempdir().unwrap();
        let node = std::sync::Arc::new(
            hadoop_namenode::NameNode::open(directory.path(), vec!["127.0.0.1:1".parse().unwrap()])
                .unwrap(),
        );
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let worker = std::thread::spawn(move || {
            hadoop_ipc::serve_connection(listener.accept().unwrap().0, &Default::default(), |r| {
                node.handle(r)
            })
            .unwrap();
        });
        let mut client = HdfsClient::connect(address, "hdfs").unwrap();
        let options = hadoop_client::WriteOptions {
            replication: 1,
            ..Default::default()
        };
        client
            .put("/temporary", &mut io::empty(), &options)
            .unwrap();
        let old = identity(&client.stat("/temporary").unwrap()).unwrap();
        client.remove("/temporary", false).unwrap();
        client
            .put("/temporary", &mut io::empty(), &options)
            .unwrap();
        let replacement = identity(&client.stat("/temporary").unwrap()).unwrap();
        assert_ne!(old, replacement);
        let retained = cleanup(
            &mut client,
            &mut [Owned {
                path: "/temporary".into(),
                id: old,
                directory: false,
            }],
        );
        assert_eq!(retained.len(), 1);
        assert_eq!(
            identity(&client.stat("/temporary").unwrap()).unwrap(),
            replacement
        );
        drop(client);
        worker.join().unwrap();
    }
}
