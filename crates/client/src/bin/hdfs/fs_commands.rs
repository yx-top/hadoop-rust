//! Conservative file-level FsShell additions. See docs/cli-compatibility.md.
use super::*;
use std::io::{Read, Seek, SeekFrom};
use std::path::PathBuf;

fn require_plain(options: &Options, operation: &str) -> Result<()> {
    if options.encryption_keyring.is_some() {
        return Err(bad(format!(
            "{operation} is unsupported with native encryption enabled"
        )));
    }
    Ok(())
}
fn regular(status: &HdfsFileStatusProto) -> Result<()> {
    if status.file_type != 2 {
        return Err(bad(
            "operation requires a regular file; symlinks/directories are unsupported",
        ));
    }
    Ok(())
}
fn local_target(local: &Path) -> Result<tempfile::NamedTempFile> {
    if local.file_name().is_none() {
        return Err(bad("local destination must name a file"));
    }
    Ok(tempfile::NamedTempFile::new_in(
        local
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new(".")),
    )?)
}
fn publish_local(mut file: tempfile::NamedTempFile, local: &Path, overwrite: bool) -> Result<()> {
    file.as_file_mut().sync_all()?;
    if overwrite {
        file.persist(local).map_err(|e| e.error)?;
    } else {
        file.persist_noclobber(local).map_err(|e| e.error)?;
    }
    Ok(())
}
pub(super) fn download_local(
    client: &mut HdfsClient,
    remote: &str,
    local: &Path,
    overwrite: bool,
) -> Result<()> {
    regular(&client.stat(remote)?)?;
    let mut file = local_target(local)?;
    client.get(remote, file.as_file_mut())?;
    publish_local(file, local, overwrite)
}
fn rewind_plain(file: &mut File) -> Result<()> {
    file.seek(SeekFrom::Start(0))?;
    let mut magic = vec![];
    file.take(8).read_to_end(&mut magic)?;
    if magic == b"NHENC001" {
        return Err(bad(
            "native encrypted ciphertext cannot be copied/merged to another path; decrypt and explicitly re-encrypt",
        ));
    }
    file.seek(SeekFrom::Start(0))?;
    Ok(())
}
fn canonical_file(path: &str) -> Result<()> {
    if !path.starts_with('/')
        || path == "/"
        || path[1..]
            .split('/')
            .any(|p| p.is_empty() || p == "." || p == "..")
    {
        return Err(bad(
            "copy/move requires canonical absolute remote file paths",
        ));
    }
    Ok(())
}
fn upload_atomic(
    client: &mut HdfsClient,
    remote: &str,
    reader: &mut impl Read,
    options: &WriteOptions,
) -> Result<()> {
    canonical_file(remote)?;
    match client.stat(remote) {
        Ok(s) => {
            regular(&s)?;
            return Err(bad(
                "destination already exists; atomic copy refuses to replace existing permissions/ACLs",
            ));
        }
        Err(Error::NotFound(_)) => {}
        Err(e) => return Err(e.into()),
    }
    let parent = remote.rsplit_once('/').unwrap().0;
    let mut random = [0; 16];
    getrandom::fill(&mut random).map_err(|_| bad("OS randomness unavailable"))?;
    let id: String = random.iter().map(|b| format!("{b:02x}")).collect();
    let staging = format!("{parent}/.native-copy-{id}");
    let mut write = options.clone();
    write.overwrite = false;
    write.create_parent = false;
    write.permission = 0o600;
    // A failed create/upload can leave a private under-construction staging file.
    // Never delete an unproven path after a failed create response.
    client.put(&staging, reader, &write)?;
    let publish = (|| -> Result<()> {
        client.chmod(&staging, options.permission)?;
        client.rename(&staging, remote, false)?;
        Ok(())
    })();
    // A rename error may be an ambiguous lost response. Never unlink a path
    // that could have been recreated after the original staging inode moved.
    publish.map_err(|e| bad(format!("{e}; inspect staging path {staging} for recovery")))
}
fn move_from_local(
    client: &mut HdfsClient,
    options: &Options,
    local: &Path,
    remote: &str,
) -> Result<()> {
    if !std::fs::symlink_metadata(local)?.file_type().is_file() {
        return Err(bad(
            "moveFromLocal requires a regular file, not a symlink/directory",
        ));
    }
    // Capture by rename into an owner-only sibling directory. Never unlink the
    // original user pathname after uploading: another process may have replaced it.
    let parent = local
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let directory = tempfile::Builder::new()
        .prefix(".native-hdfs-move-")
        .tempdir_in(parent)?
        .keep();
    let captured = directory.join("source");
    if let Err(e) = std::fs::rename(local, &captured) {
        let _ = std::fs::remove_dir(&directory);
        return Err(e.into());
    }
    let upload = (|| -> Result<()> {
        if !std::fs::symlink_metadata(&captured)?.file_type().is_file() {
            return Err(bad("local source changed before capture"));
        }
        let mut file = File::open(&captured)?;
        rewind_plain(&mut file)?;
        upload_atomic(client, remote, &mut file, &options.write)
    })();
    if let Err(error) = upload {
        // hard_link is atomic and refuses to replace an existing original path.
        if restore_source(&captured, local).is_ok() {
            let _ = std::fs::remove_dir(&directory);
            return Err(error);
        }
        return Err(bad(format!(
            "{error}; source retained for recovery at {}",
            captured.display()
        )));
    }
    std::fs::remove_file(&captured).map_err(|e| {
        bad(format!(
            "upload completed; source retained at {}: {e}",
            captured.display()
        ))
    })?;
    std::fs::remove_dir(&directory)?;
    Ok(())
}
fn restore_source(captured: &Path, local: &Path) -> io::Result<()> {
    std::fs::hard_link(captured, local)?;
    std::fs::remove_file(captured)
}
fn children(client: &mut HdfsClient, path: &str) -> Result<Vec<(String, HdfsFileStatusProto)>> {
    let mut list = client.list(path)?;
    list.sort_by(|a, b| a.path.cmp(&b.path));
    list.into_iter()
        .map(|s| {
            let name = std::str::from_utf8(&s.path)?;
            if name.is_empty()
                || name == "."
                || name == ".."
                || name.contains('/')
                || name.contains('\0')
            {
                return Err(bad("invalid directory entry"));
            }
            Ok((format!("{}/{}", path.trim_end_matches('/'), name), s))
        })
        .collect()
}
fn wildcard(pattern: &str, value: &str) -> bool {
    let p: Vec<_> = pattern.chars().collect();
    let v: Vec<_> = value.chars().collect();
    let (mut i, mut j, mut star, mut retry) = (0, 0, None, 0);
    while j < v.len() {
        if i < p.len() && (p[i] == '?' || p[i] == v[j]) {
            i += 1;
            j += 1;
        } else if i < p.len() && p[i] == '*' {
            star = Some(i);
            i += 1;
            retry = j;
        } else if let Some(at) = star {
            retry += 1;
            j = retry;
            i = at + 1;
        } else {
            return false;
        }
    }
    while i < p.len() && p[i] == '*' {
        i += 1;
    }
    i == p.len()
}
pub(super) fn execute(
    client: &mut HdfsClient,
    options: &Options,
    command: &str,
    args: &[String],
) -> Result<bool> {
    match command {
        "-moveToLocal" => {
            return Err(bad(
                "moveToLocal is not implemented (matching Hadoop FsShell); use -get then explicitly verify before -rm",
            ));
        }
        "-cp" => {
            require_plain(options, "cp")?;
            let (_, paths) = arguments(args, &["-f"])?;
            required(&paths, 2)?;
            let source = options.remote(&paths[0])?;
            canonical_file(&source)?;
            regular(&client.stat(&source)?)?;
            let target = destination(client, options.remote(&paths[1])?, base(&source))?;
            canonical_file(&target)?;
            if source == target {
                return Err(bad("source and destination are identical"));
            }
            match client.stat(&target) {
                Err(Error::NotFound(_)) => {}
                Ok(_) => {
                    return Err(bad(
                        "destination already exists; -cp refuses to replace existing permissions/ACLs even with -f",
                    ));
                }
                Err(e) => return Err(e.into()),
            }
            let mut spool = tempfile::tempfile()?;
            client.get(&source, &mut spool)?;
            rewind_plain(&mut spool)?;
            upload_atomic(client, &target, &mut spool, &options.write)?;
        }
        "-moveFromLocal" => {
            require_plain(options, "moveFromLocal")?;
            let (_, paths) = arguments(args, &[])?;
            required(&paths, 2)?;
            let local = Path::new(&paths[0]);
            let name = local
                .file_name()
                .and_then(|n| n.to_str())
                .ok_or_else(|| bad("invalid local filename"))?;
            let remote = destination(client, options.remote(&paths[1])?, name)?;
            canonical_file(&remote)?;
            // Check before local capture; the later atomic publish still refuses a racing target.
            match client.stat(&remote) {
                Err(Error::NotFound(_)) => {}
                Ok(_) => return Err(bad("destination already exists")),
                Err(e) => return Err(e.into()),
            }
            move_from_local(client, options, local, &remote)?;
        }
        "-getmerge" => {
            require_plain(options, "getmerge")?;
            let (flags, paths) = arguments(args, &["-nl", "-skip-empty-file"])?;
            if paths.len() < 2 {
                return Err(bad("getmerge requires SOURCE... LOCAL"));
            }
            let newline = flags.iter().any(|f| f == "-nl");
            let skip_empty = flags.iter().any(|f| f == "-skip-empty-file");
            if skip_empty && !newline {
                return Err(bad("-skip-empty-file requires -nl"));
            }
            let local = PathBuf::from(paths.last().unwrap());
            if local.try_exists()? {
                return Err(bad("local destination already exists"));
            }
            let mut sources = vec![];
            for value in &paths[..paths.len() - 1] {
                let path = options.remote(value)?;
                let status = client.stat(&path)?;
                if status.file_type == 1 {
                    for (p, s) in children(client, &path)? {
                        if s.file_type == 1 {
                            continue;
                        }
                        regular(&s)?;
                        sources.push(p);
                    }
                } else {
                    regular(&status)?;
                    sources.push(path);
                }
            }
            let mut output = local_target(&local)?;
            for source in sources {
                let mut spool = tempfile::tempfile()?;
                let n = client.get(&source, &mut spool)?;
                rewind_plain(&mut spool)?;
                io::copy(&mut spool, output.as_file_mut())?;
                if newline && (!skip_empty || n > 0) {
                    output.write_all(b"\n")?;
                }
            }
            publish_local(output, &local, false)?;
        }
        "-head" => {
            require_plain(options, "head")?;
            let (_, paths) = arguments(args, &[])?;
            required(&paths, 1)?;
            let path = options.remote(&paths[0])?;
            regular(&client.stat(&path)?)?;
            let mut stdout = io::stdout().lock();
            client.get_range(&path, 0, 1024, &mut stdout)?;
            stdout.flush()?;
        }
        "-touch" => {
            require_plain(options, "touch")?;
            let (flags, paths) = arguments(args, &["-a", "-m", "-c"])?;
            nonempty(&paths)?;
            let only_a = flags.iter().any(|f| f == "-a");
            let only_m = flags.iter().any(|f| f == "-m");
            let now = u64::try_from(
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)?
                    .as_millis(),
            )?;
            for value in paths {
                let path = options.remote(&value)?;
                match client.stat(&path) {
                    Ok(s) => {
                        if s.file_type == 3 {
                            return Err(bad("touch does not follow symlinks"));
                        }
                    }
                    Err(Error::NotFound(_)) => {
                        if flags.iter().any(|f| f == "-c") {
                            continue;
                        }
                        let mut write = options.write.clone();
                        write.overwrite = false;
                        write.create_parent = false;
                        client.put(&path, &mut io::empty(), &write)?;
                    }
                    Err(e) => return Err(e.into()),
                }
                client.set_times(
                    &path,
                    (!only_a || only_m).then_some(now),
                    (!only_m || only_a).then_some(now),
                )?;
            }
        }
        "-find" => find(client, options, args)?,
        _ => return Ok(false),
    }
    Ok(true)
}
fn find(client: &mut HdfsClient, options: &Options, args: &[String]) -> Result<()> {
    let mut paths = vec![];
    let mut pattern = None;
    let mut insensitive = false;
    let mut zero = false;
    let mut expression = false;
    let mut action = false;
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "-name" | "-iname" => {
                if pattern.is_some() {
                    return Err(bad("find supports one name predicate"));
                }
                expression = true;
                insensitive = arg == "-iname";
                let p = iter.next().ok_or_else(|| bad("missing name pattern"))?;
                if p.contains(['[', ']', '\\']) {
                    return Err(bad(
                        "find name patterns support only literal characters, * and ?",
                    ));
                }
                pattern = Some(p.clone());
            }
            "-print" | "-print0" => {
                if action {
                    return Err(bad("find supports one print action"));
                }
                expression = true;
                action = true;
                zero = arg == "-print0";
            }
            _ if arg.starts_with('-') || expression => {
                return Err(bad(
                    "unsupported find expression (supports -name/-iname and -print/-print0)",
                ));
            }
            _ => paths.push(options.remote(arg)?),
        }
    }
    if paths.is_empty() {
        paths.push(options.remote(".")?);
    }
    if insensitive {
        pattern = pattern.map(|p| p.to_lowercase());
    }
    let mut stack: Vec<_> = paths.into_iter().rev().map(|p| (p, 0usize, None)).collect();
    let mut seen = 0usize;
    let mut stdout = io::stdout().lock();
    while let Some((path, depth, status)) = stack.pop() {
        seen += 1;
        if seen > 100000 || depth > 1024 {
            return Err(bad("find traversal exceeds 100000 entries or depth 1024"));
        }
        let status = match status {
            Some(s) => s,
            None => client.stat(&path)?,
        };
        let name = if insensitive {
            base(&path).to_lowercase()
        } else {
            base(&path).into()
        };
        if pattern.as_ref().is_none_or(|p| wildcard(p, &name)) {
            stdout.write_all(path.as_bytes())?;
            stdout.write_all(if zero { b"\0" } else { b"\n" })?;
        }
        if status.file_type == 1 {
            for (child, s) in children(client, &path)?.into_iter().rev() {
                stack.push((child, depth + 1, Some(s)));
            }
        }
    }
    stdout.flush()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use hadoop_protocol::*;
    use prost::Message;
    #[test]
    fn incompatible_commands_require_explicit_plain_configuration() {
        let options = Options::parse(
            [
                "--encryption-keyring",
                "keys",
                "--encryption-key-id",
                "v1",
                "fs",
                "-cp",
                "/source",
                "/target",
            ]
            .into_iter()
            .map(String::from),
        )
        .unwrap();
        for operation in ["cp", "moveFromLocal", "getmerge", "touch", "head"] {
            assert!(require_plain(&options, operation).is_err());
        }
    }
    #[test]
    fn touch_preserves_unselected_times_and_never_recreates_existing_file() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let calls = std::sync::Arc::new(std::sync::Mutex::new(vec![]));
        let saved = calls.clone();
        let worker = std::thread::spawn(move || {
            hadoop_ipc::serve_connection(
                listener.accept().unwrap().0,
                &hadoop_ipc::ServerConfig::default(),
                |r| {
                    Ok(match r.method.as_str() {
                        "getFileInfo" => GetFileInfoResponseProto {
                            fs: Some(HdfsFileStatusProto {
                                file_type: 2,
                                path: b"data".to_vec(),
                                length: 1234,
                                ..Default::default()
                            }),
                        }
                        .encode_to_vec(),
                        "setTimes" => {
                            saved
                                .lock()
                                .unwrap()
                                .push(SetTimesRequestProto::decode(r.message.as_slice()).unwrap());
                            SetTimesResponseProto {}.encode_to_vec()
                        }
                        other => panic!("touch must not mutate file contents: {other}"),
                    })
                },
            )
            .unwrap();
        });
        let mut client = HdfsClient::connect(address, "alice").unwrap();
        let options = Options::parse(["-touch".to_string(), "/data".to_string()]).unwrap();
        for flags in [
            vec!["-a", "/data"],
            vec!["-m", "/data"],
            vec!["-a", "-m", "/data"],
        ] {
            execute(
                &mut client,
                &options,
                "-touch",
                &flags.into_iter().map(String::from).collect::<Vec<_>>(),
            )
            .unwrap();
        }
        drop(client);
        worker.join().unwrap();
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 3);
        assert_eq!(calls[0].mtime, u64::MAX);
        assert_ne!(calls[0].atime, u64::MAX);
        assert_eq!(calls[1].atime, u64::MAX);
        assert_ne!(calls[1].mtime, u64::MAX);
        assert_ne!(calls[2].mtime, u64::MAX);
        assert_eq!(calls[2].mtime, calls[2].atime);
    }
    #[test]
    fn source_restore_does_not_remove_a_racing_replacement() {
        let dir = tempfile::tempdir().unwrap();
        let captured = dir.path().join("captured");
        let local = dir.path().join("original");
        std::fs::write(&captured, b"source").unwrap();
        std::fs::write(&local, b"replacement").unwrap();
        assert!(restore_source(&captured, &local).is_err());
        assert_eq!(std::fs::read(&captured).unwrap(), b"source");
        assert_eq!(std::fs::read(&local).unwrap(), b"replacement");
        std::fs::remove_file(&local).unwrap();
        restore_source(&captured, &local).unwrap();
        assert_eq!(std::fs::read(&local).unwrap(), b"source");
        assert!(!captured.exists());
    }
    #[test]
    fn glob_is_unicode_and_anchored() {
        for (p, v, yes) in [
            ("*", "", true),
            ("a?c", "a中c", true),
            ("a*c", "abcde", false),
            ("a*b*c", "abbbc", true),
            ("?.txt", "中.txt", true),
            ("a", "ba", false),
            ("*a*b", "aaab", true),
        ] {
            assert_eq!(wildcard(p, v), yes, "{p} {v}");
        }
    }
    #[test]
    fn local_publish_is_atomic_and_never_clobbers_without_force() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("output");
        std::fs::write(&target, b"original").unwrap();
        let mut staged = local_target(&target).unwrap();
        staged.write_all(b"new").unwrap();
        assert!(publish_local(staged, &target, false).is_err());
        assert_eq!(std::fs::read(&target).unwrap(), b"original");
        let mut staged = local_target(&target).unwrap();
        staged.write_all(b"new").unwrap();
        publish_local(staged, &target, true).unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), b"new");
        // Simulate a failed download by dropping its private temporary file.
        let mut staged = local_target(&target).unwrap();
        staged.write_all(b"partial").unwrap();
        drop(staged);
        assert_eq!(std::fs::read(&target).unwrap(), b"new");
    }
    #[test]
    fn reject_ciphertext_relocation_and_noncanonical_paths() {
        let mut spool = tempfile::tempfile().unwrap();
        spool.write_all(b"NHENC001payload").unwrap();
        assert!(rewind_plain(&mut spool).is_err());
        for p in ["/", "relative", "/a/../b", "/a//b", "/a/"] {
            assert!(canonical_file(p).is_err());
        }
        assert!(canonical_file("/valid/file").is_ok());
    }
}
