//! Local staging and atomic HDFS directory publication through native IPC/DataTransfer.
use anyhow::{Context, Result, bail, ensure};
use hadoop_client::{Error, HdfsClient, WriteOptions};
use hadoop_protocol::hdfs_file_status_proto::FileType;
use std::{
    fs,
    io::{BufWriter, Write},
    path::Path,
};

pub fn is_hdfs(path: &Path) -> bool {
    path.to_string_lossy().starts_with("hdfs://")
}
fn parse(uri: &Path) -> Result<(String, String)> {
    let text = uri.to_str().context("HDFS URI must be UTF-8")?;
    let rest = text.strip_prefix("hdfs://").context("invalid HDFS URI")?;
    let (authority, path) = rest
        .split_once('/')
        .context("HDFS URI must include a path")?;
    ensure!(
        !authority.is_empty() && !authority.contains(['@', '?', '#', '\\']) && !path.is_empty(),
        "invalid HDFS URI"
    );
    ensure!(
        !path.contains(['\0', '?', '#', '\\'])
            && path
                .split('/')
                .all(|part| !part.is_empty() && part != "." && part != ".."),
        "invalid HDFS path"
    );
    let addr = std::env::var("HADOOP_NAMENODE_ADDR").unwrap_or_else(|_| authority.to_owned());
    Ok((addr, format!("/{path}")))
}
fn connect(address: &str) -> Result<HdfsClient> {
    Ok(HdfsClient::connect(
        address,
        std::env::var("HADOOP_USER_NAME")
            .or_else(|_| std::env::var("USER"))
            .or_else(|_| std::env::var("USERNAME"))
            .unwrap_or_else(|_| "root".into()),
    )?)
}
fn visible(name: &str) -> bool {
    !name.starts_with(['.', '_'])
}
fn child_name(parent: &str, raw: &[u8]) -> Result<String> {
    // Hadoop returns local inode names. Native peers may return an absolute path.
    let path = std::str::from_utf8(raw).context("non-UTF8 HDFS child name")?;
    let name = path
        .strip_prefix(&format!("{}/", parent.trim_end_matches('/')))
        .unwrap_or(path);
    ensure!(
        !name.is_empty()
            && !name.contains(['/', '\\', '\0', ':'])
            && !name.ends_with(['.', ' '])
            && name != "."
            && name != "..",
        "invalid HDFS listing child"
    );
    Ok(name.to_owned())
}
fn fetch(client: &mut HdfsClient, remote: &str, local: &Path) -> Result<()> {
    let status = client.stat(remote)?;
    match status.file_type {
        kind if kind == FileType::IsDir as i32 => {
            fs::create_dir_all(local)?;
            let mut children = client.list(remote)?;
            children.sort_by(|a, b| a.path.cmp(&b.path));
            for child in children {
                let name = child_name(remote, &child.path)?;
                if !visible(&name) {
                    continue;
                }
                fetch(client, &format!("{remote}/{name}"), &local.join(name))?;
            }
        }
        kind if kind == FileType::IsFile as i32 => {
            if let Some(parent) = local.parent() {
                fs::create_dir_all(parent)?;
            }
            let mut out = BufWriter::new(fs::File::create(local)?);
            client.get(remote, &mut out)?;
            out.flush()?;
        }
        _ => bail!("symlinks and special HDFS inputs are unsupported"),
    }
    Ok(())
}
/// Flatten recursive visible files into deterministic names understood by the local engines.
fn flatten(source: &Path, destination: &Path, sequence: &mut u64) -> Result<()> {
    let mut entries = fs::read_dir(source)?.collect::<std::io::Result<Vec<_>>>()?;
    entries.sort_by_key(|entry| entry.file_name());
    for entry in entries {
        let kind = entry.file_type()?;
        if kind.is_dir() {
            flatten(&entry.path(), destination, sequence)?;
        } else {
            ensure!(kind.is_file(), "unexpected downloaded input type");
            fs::rename(
                entry.path(),
                destination.join(format!("part-{:020}", *sequence)),
            )?;
            *sequence += 1;
        }
    }
    Ok(())
}
pub fn download(uri: &Path, destination: &Path) -> Result<()> {
    let (address, remote) = parse(uri)?;
    let mut client = connect(&address)?;
    if client.stat(&remote)?.file_type == FileType::IsDir as i32 {
        let scratch = tempfile::tempdir()?;
        fetch(&mut client, &remote, scratch.path())?;
        fs::create_dir_all(destination)?;
        let mut sequence = 0;
        flatten(scratch.path(), destination, &mut sequence)?;
    } else {
        fetch(&mut client, &remote, destination)?;
    }
    Ok(())
}
trait Store {
    fn exists(&mut self, path: &str) -> Result<bool>;
    fn put_marker(&mut self, path: &str, value: &[u8]) -> Result<()>;
    fn put_file(&mut self, path: &str, local: &Path) -> Result<()>;
    fn read_marker(&mut self, path: &str) -> Result<Vec<u8>>;
    fn rename_no_replace(&mut self, source: &str, destination: &str) -> Result<()>;
    fn delete_tree(&mut self, path: &str) -> Result<()>;
}
impl Store for HdfsClient {
    fn exists(&mut self, path: &str) -> Result<bool> {
        match self.stat(path) {
            Ok(_) => Ok(true),
            Err(Error::NotFound(_)) => Ok(false),
            Err(error) => Err(error.into()),
        }
    }
    fn put_marker(&mut self, path: &str, value: &[u8]) -> Result<()> {
        self.put(path, &mut &value[..], &WriteOptions::default())?;
        Ok(())
    }
    fn put_file(&mut self, path: &str, local: &Path) -> Result<()> {
        self.put(path, &mut fs::File::open(local)?, &WriteOptions::default())?;
        Ok(())
    }
    fn read_marker(&mut self, path: &str) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        self.get(path, &mut bytes)?;
        Ok(bytes)
    }
    fn rename_no_replace(&mut self, source: &str, destination: &str) -> Result<()> {
        self.rename(source, destination, false)?;
        Ok(())
    }
    fn delete_tree(&mut self, path: &str) -> Result<()> {
        ensure!(self.remove(path, true)?, "staging removal failed");
        Ok(())
    }
}
fn publish(
    store: &mut impl Store,
    local: &Path,
    destination: &str,
    staging: &str,
    token: &[u8],
) -> Result<()> {
    ensure!(local.is_dir(), "job output must be a directory");
    ensure!(
        !store.exists(destination)?,
        "HDFS output already exists: {destination}"
    );
    ensure!(!store.exists(staging)?, "HDFS staging path already exists");
    let owner = format!("{staging}/_JOB_OWNER");
    // Only a successfully completed exclusive owner file authorizes cleanup of this staging path.
    store.put_marker(&owner, token)?;
    let result = (|| -> Result<()> {
        let mut entries = fs::read_dir(local)?.collect::<std::io::Result<Vec<_>>>()?;
        entries.sort_by_key(|entry| entry.file_name());
        for entry in entries {
            ensure!(
                entry.file_type()?.is_file(),
                "job output must contain regular files only"
            );
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| anyhow::anyhow!("non-UTF8 job output name"))?;
            ensure!(name != "_JOB_OWNER", "reserved output filename");
            store.put_file(&format!("{staging}/{name}"), &entry.path())?;
        }
        store.rename_no_replace(staging, destination)
    })();
    match result {
        Ok(()) => Ok(()),
        Err(error) => {
            if !store
                .read_marker(&owner)
                .is_ok_and(|actual| actual == token)
            {
                return Err(error.context(format!(
                    "ownership could not be verified; left staging {staging} untouched"
                )));
            }
            match store.delete_tree(staging) {
                Ok(()) => Err(error),
                Err(cleanup) => Err(error.context(format!(
                    "could not clean owned HDFS staging {staging}: {cleanup:#}"
                ))),
            }
        }
    }
}
/// Upload every part and metadata file into a unique sibling, then rename2(overwrite=false).
/// Failure cleanup checks ownership and never deletes the destination.
pub fn upload(local: &Path, uri: &Path) -> Result<()> {
    let (address, destination) = parse(uri)?;
    let mut client = connect(&address)?;
    let nonce = tempfile::Builder::new()
        .prefix("hadoop-job-")
        .rand_bytes(20)
        .tempdir()?;
    let name = nonce
        .path()
        .file_name()
        .context("missing nonce")?
        .to_string_lossy();
    let parent = destination
        .rsplit_once('/')
        .map(|(parent, _)| parent)
        .unwrap_or("");
    let staging = format!("{parent}/.{name}.staging");
    let token = format!("{}:{}", name, crate::new_id());
    publish(&mut client, local, &destination, &staging, token.as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    #[derive(Default)]
    struct Fake {
        files: BTreeMap<String, Vec<u8>>,
        deleted: Vec<String>,
        fail_file: bool,
        lose_owner: bool,
        race_destination: bool,
    }
    impl Store for Fake {
        fn exists(&mut self, path: &str) -> Result<bool> {
            Ok(self
                .files
                .keys()
                .any(|key| key == path || key.starts_with(&format!("{path}/"))))
        }
        fn put_marker(&mut self, path: &str, value: &[u8]) -> Result<()> {
            ensure!(!self.files.contains_key(path), "exists");
            self.files.insert(path.into(), value.into());
            Ok(())
        }
        fn put_file(&mut self, path: &str, local: &Path) -> Result<()> {
            ensure!(!self.fail_file, "injected upload failure");
            self.files.insert(path.into(), fs::read(local)?);
            Ok(())
        }
        fn read_marker(&mut self, path: &str) -> Result<Vec<u8>> {
            if self.lose_owner {
                return Ok(b"someone else".to_vec());
            }
            Ok(self.files.get(path).context("missing owner")?.clone())
        }
        fn rename_no_replace(&mut self, source: &str, destination: &str) -> Result<()> {
            if self.race_destination {
                self.files
                    .insert(format!("{destination}/foreign"), b"keep".to_vec());
            }
            ensure!(!self.exists(destination)?, "destination already exists");
            let changes = self
                .files
                .iter()
                .filter(|(key, _)| key.starts_with(&format!("{source}/")))
                .map(|(key, value)| {
                    (
                        key.clone(),
                        format!("{destination}{}", &key[source.len()..]),
                        value.clone(),
                    )
                })
                .collect::<Vec<_>>();
            for (old, new, value) in changes {
                self.files.remove(&old);
                self.files.insert(new, value);
            }
            Ok(())
        }
        fn delete_tree(&mut self, path: &str) -> Result<()> {
            self.deleted.push(path.into());
            self.files
                .retain(|key, _| !key.starts_with(&format!("{path}/")));
            Ok(())
        }
    }
    fn output() -> Result<tempfile::TempDir> {
        let dir = tempfile::tempdir()?;
        fs::write(dir.path().join("part-r-00000"), b"safe\t1\n")?;
        fs::write(dir.path().join("_SUCCESS"), b"job")?;
        Ok(dir)
    }
    #[test]
    fn successful_commit_and_existing_destination() -> Result<()> {
        let dir = output()?;
        let mut store = Fake::default();
        publish(
            &mut store,
            dir.path(),
            "/output",
            "/.unique.staging",
            b"owner",
        )?;
        assert!(store.files.contains_key("/output/part-r-00000"));
        assert!(store.files.contains_key("/output/_SUCCESS"));
        assert!(!store.exists("/.unique.staging")?);
        assert!(
            publish(
                &mut store,
                dir.path(),
                "/output",
                "/.second.staging",
                b"second"
            )
            .is_err()
        );
        assert!(store.deleted.is_empty());
        Ok(())
    }
    #[test]
    fn failed_upload_cleans_only_proven_owner() -> Result<()> {
        let dir = output()?;
        let mut store = Fake {
            fail_file: true,
            ..Default::default()
        };
        assert!(
            publish(
                &mut store,
                dir.path(),
                "/output",
                "/.mine.staging",
                b"owner"
            )
            .is_err()
        );
        assert_eq!(store.deleted, vec!["/.mine.staging"]);
        assert!(!store.exists("/output")?);
        let mut lost = Fake {
            fail_file: true,
            lose_owner: true,
            ..Default::default()
        };
        assert!(publish(&mut lost, dir.path(), "/output", "/.lost.staging", b"owner").is_err());
        assert!(lost.deleted.is_empty());
        let mut foreign = Fake::default();
        foreign
            .files
            .insert("/.foreign.staging/valuable".into(), b"keep".to_vec());
        assert!(
            publish(
                &mut foreign,
                dir.path(),
                "/output",
                "/.foreign.staging",
                b"owner"
            )
            .is_err()
        );
        assert_eq!(foreign.files["/.foreign.staging/valuable"], b"keep");
        assert!(foreign.deleted.is_empty());
        Ok(())
    }
    #[test]
    fn rename_race_preserves_destination() -> Result<()> {
        let dir = output()?;
        let mut store = Fake {
            race_destination: true,
            ..Default::default()
        };
        assert!(
            publish(
                &mut store,
                dir.path(),
                "/output",
                "/.mine.staging",
                b"owner"
            )
            .is_err()
        );
        assert_eq!(store.files["/output/foreign"], b"keep");
        assert_eq!(store.deleted, vec!["/.mine.staging"]);
        Ok(())
    }
    #[test]
    fn recursive_names_are_confined_and_metadata_skipped() -> Result<()> {
        assert_eq!(child_name("/input", b"part-00000")?, "part-00000");
        assert_eq!(child_name("/input", b"/input/part-00000")?, "part-00000");
        assert!(child_name("/input", b"../escape").is_err());
        assert!(child_name("/input", b"/elsewhere/part").is_err());
        assert!(child_name("/input", b"C:").is_err());
        for name in [
            "_SUCCESS",
            "_COUNTERS.json",
            "_JOB_OWNER",
            ".crc",
            ".hidden",
        ] {
            assert!(!visible(name));
        }
        assert!(visible("part-00001"));
        let source = tempfile::tempdir()?;
        let dest = tempfile::tempdir()?;
        fs::create_dir(source.path().join("nested"))?;
        fs::write(source.path().join("part"), b"first")?;
        fs::write(source.path().join("nested/part"), b"second")?;
        let mut sequence = 0;
        flatten(source.path(), dest.path(), &mut sequence)?;
        assert_eq!(sequence, 2);
        assert_eq!(
            fs::read(dest.path().join("part-00000000000000000000"))?,
            b"second"
        );
        for invalid in [
            "hdfs://host/../escape",
            "hdfs://host/path//child",
            "hdfs://host/path?x=1",
            "hdfs:///path",
        ] {
            assert!(parse(Path::new(invalid)).is_err());
        }
        Ok(())
    }
}
