use super::*;
use std::time::Duration;

fn full_path(parent: &[u8], name: &[u8]) -> Result<String> {
    let parent = std::str::from_utf8(parent)?;
    let name = std::str::from_utf8(name)?;
    if !parent.starts_with('/')
        || parent.contains('\0')
        || name.contains(['/', '\0'])
        || name == "."
        || name == ".."
    {
        return Err(bad("invalid path in snapshot listing response"));
    }
    Ok(format!("{}/{}", parent.trim_end_matches('/'), name))
}
fn recover_options(args: &[String]) -> Result<(String, u32)> {
    let mut path = None;
    let mut retries = None;
    let mut args = args.iter();
    while let Some(flag) = args.next() {
        match flag.as_str() {
            "-path" if path.is_none() => {
                path = Some(
                    args.next()
                        .ok_or_else(|| bad("-path requires FILE"))?
                        .clone(),
                )
            }
            "-retries" if retries.is_none() => {
                retries = Some(
                    args.next()
                        .ok_or_else(|| bad("-retries requires N"))?
                        .parse::<u32>()?,
                )
            }
            _ => {
                return Err(bad(
                    "recoverLease accepts one -path FILE and optional -retries N",
                ));
            }
        }
    }
    let retries = retries.unwrap_or(1);
    if !(1..=100).contains(&retries) {
        return Err(bad("recoverLease retries must be 1..100"));
    }
    Ok((
        path.ok_or_else(|| bad("recoverLease requires -path FILE"))?,
        retries,
    ))
}
pub(super) fn execute(
    client: &mut HdfsClient,
    options: &Options,
    out: &mut impl Write,
) -> Result<bool> {
    let command = options.command[0].as_str();
    let args = &options.command[1..];
    if options.admin {
        return Ok(false);
    }
    match command {
        "lsSnapshottableDir" => {
            required(args, 0)?;
            let mut rows = vec![];
            for row in client.snapshottable_directories()? {
                let path = full_path(&row.parent_fullpath, &row.dir_status.path)?;
                rows.push((path, row));
            }
            rows.sort_by(|a, b| a.0.cmp(&b.0));
            for (path, row) in rows {
                writeln!(
                    out,
                    "{} {} {} {} {} {} {}",
                    mode(row.dir_status.permission.perm),
                    row.dir_status.owner,
                    row.dir_status.group,
                    row.dir_status.modification_time,
                    row.snapshot_number,
                    row.snapshot_quota,
                    path
                )?;
            }
        }
        "lsSnapshot" => {
            required(args, 1)?;
            let path = options.remote(&args[0])?;
            let mut rows = vec![];
            for row in client.snapshots(&path)? {
                rows.push((full_path(&row.parent_fullpath, &row.dir_status.path)?, row));
            }
            rows.sort_by(|a, b| a.0.cmp(&b.0));
            for (path, row) in rows {
                writeln!(
                    out,
                    "{} {} {}",
                    row.snapshot_id,
                    if row.is_deleted { "DELETED" } else { "ACTIVE" },
                    path
                )?;
            }
        }
        "debug" => {
            if args.first().map(String::as_str) != Some("recoverLease") {
                return Err(bad(
                    "supported debug command: recoverLease -path FILE [-retries N]",
                ));
            }
            let (path, retries) = recover_options(&args[1..])?;
            let path = options.remote(&path)?;
            if options.encryption_keyring.is_some() {
                return Err(bad(
                    "recoverLease is unsupported with native encryption enabled",
                ));
            }
            if client.stat(&path)?.file_type != 2 {
                return Err(bad("recoverLease requires a regular file"));
            }
            for attempt in 0..retries {
                // Only explicit false responses are polled. Permission errors,
                // active-lease errors and ambiguous lost responses propagate.
                if client.recover_lease(&path)? {
                    writeln!(out, "recoverLease SUCCEEDED on {path}")?;
                    return Ok(true);
                }
                if attempt + 1 < retries {
                    std::thread::sleep(Duration::from_secs(1));
                }
            }
            return Err(bad(format!(
                "recoverLease did not complete after {retries} attempt(s): {path}"
            )));
        }
        "-rmdir" => {
            let (flags, paths) = arguments(args, &["--ignore-fail-on-non-empty"])?;
            nonempty(&paths)?;
            for path in paths {
                let path = options.remote(&path)?;
                if path == "/" || path.split('/').any(|part| part == "." || part == "..") {
                    return Err(bad("cannot remove the filesystem root"));
                }
                if client.stat(&path)?.file_type != 1 {
                    return Err(bad("rmdir requires a directory"));
                }
                if !client.list(&path)?.is_empty() {
                    if flags.is_empty() {
                        return Err(bad(format!("directory is not empty: {path}")));
                    }
                    continue;
                }
                // A racing child is protected by recursive=false on the server.
                match client.remove(&path, false) {
                    Ok(true) => {}
                    Ok(false) => return Err(Box::new(Error::NotFound(path))),
                    Err(Error::Ipc(hadoop_ipc::Error::Remote(e)))
                        if !flags.is_empty()
                            && e.class_name
                                == "org.apache.hadoop.fs.PathIsNotEmptyDirectoryException" => {}
                    Err(e) => return Err(e.into()),
                }
            }
        }
        "-df" => {
            let (flags, mut paths) = arguments(args, &["-h"])?;
            if paths.is_empty() {
                paths.push("/".into());
            }
            for path in paths {
                client.stat(&options.remote(&path)?)?;
            }
            let stats = client.fs_stats()?;
            let percent = if stats.capacity == 0 {
                0
            } else {
                (stats.used as u128 * 100 / stats.capacity as u128).min(100) as u64
            };
            writeln!(out, "Filesystem Size Used Available Use%")?;
            writeln!(
                out,
                "hdfs://{} {} {} {} {}%",
                options.address,
                super::size(stats.capacity, !flags.is_empty()),
                super::size(stats.used, !flags.is_empty()),
                super::size(stats.remaining, !flags.is_empty()),
                percent
            )?;
        }
        _ => return Ok(false),
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use hadoop_protocol::*;
    use prost::Message;
    #[test]
    fn rmdir_never_recurses_or_deletes_nonempty_and_df_uses_server_stats() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let deletes = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = deletes.clone();
        let worker = std::thread::spawn(move || {
            hadoop_ipc::serve_connection(
                listener.accept().unwrap().0,
                &hadoop_ipc::ServerConfig::default(),
                |r| {
                    Ok(match r.method.as_str() {
                        "getFileInfo" => GetFileInfoResponseProto {
                            fs: Some(HdfsFileStatusProto {
                                file_type: 1,
                                ..Default::default()
                            }),
                        }
                        .encode_to_vec(),
                        "getListing" => {
                            let q = GetListingRequestProto::decode(r.message.as_slice()).unwrap();
                            GetListingResponseProto {
                                dir_list: Some(DirectoryListingProto {
                                    partial_listing: if q.src == "/nonempty" {
                                        vec![HdfsFileStatusProto {
                                            path: b"child".to_vec(),
                                            ..Default::default()
                                        }]
                                    } else {
                                        vec![]
                                    },
                                    remaining_entries: 0,
                                }),
                            }
                            .encode_to_vec()
                        }
                        "delete" => {
                            let q = DeleteRequestProto::decode(r.message.as_slice()).unwrap();
                            assert_eq!(q.src, "/empty");
                            assert!(!q.recursive);
                            count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            DeleteResponseProto { result: true }.encode_to_vec()
                        }
                        "getFsStats" => GetFsStatsResponseProto {
                            capacity: 128,
                            used: 64,
                            remaining: 64,
                            ..Default::default()
                        }
                        .encode_to_vec(),
                        other => panic!("unexpected {other}"),
                    })
                },
            )
            .unwrap();
        });
        let mut client = HdfsClient::connect(address, "alice").unwrap();
        let mut out = vec![];
        for args in [
            vec!["fs", "-rmdir", "/empty"],
            vec!["fs", "-rmdir", "--ignore-fail-on-non-empty", "/nonempty"],
            vec!["fs", "-df", "/"],
        ] {
            execute(
                &mut client,
                &Options::parse(args.into_iter().map(String::from)).unwrap(),
                &mut out,
            )
            .unwrap();
        }
        assert!(String::from_utf8(out).unwrap().contains("128 64 64 50%"));
        assert!(
            execute(
                &mut client,
                &Options::parse(["fs", "-rmdir", "/nonempty"].into_iter().map(String::from))
                    .unwrap(),
                &mut vec![]
            )
            .is_err()
        );
        assert_eq!(deletes.load(std::sync::atomic::Ordering::Relaxed), 1);
        drop(client);
        worker.join().unwrap();
    }
    #[test]
    fn management_commands_send_real_rpc_and_preserve_false_errors() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let calls = std::sync::Arc::new(std::sync::Mutex::new(vec![]));
        let saved = calls.clone();
        let worker = std::thread::spawn(move || {
            hadoop_ipc::serve_connection(
                listener.accept().unwrap().0,
                &hadoop_ipc::ServerConfig::default(),
                |r| {
                    saved.lock().unwrap().push(r.method.clone());
                    Ok(match r.method.as_str() {
                        "getSnapshottableDirListing" => GetSnapshottableDirListingResponseProto {
                            snapshottable_dir_list: Some(SnapshottableDirectoryListingProto {
                                snapshottable_dir_listing: vec![
                                    SnapshottableDirectoryStatusProto {
                                        dir_status: HdfsFileStatusProto {
                                            path: b"snap".to_vec(),
                                            ..Default::default()
                                        },
                                        parent_fullpath: b"/".to_vec(),
                                        snapshot_number: 1,
                                        snapshot_quota: 65536,
                                    },
                                ],
                            }),
                        }
                        .encode_to_vec(),
                        "getSnapshotListing" => {
                            assert_eq!(
                                GetSnapshotListingRequestProto::decode(r.message.as_slice())
                                    .unwrap()
                                    .snapshot_root,
                                "/snap"
                            );
                            GetSnapshotListingResponseProto {
                                snapshot_list: Some(SnapshotListingProto {
                                    snapshot_listing: vec![SnapshotStatusProto {
                                        dir_status: HdfsFileStatusProto {
                                            path: b"s1".to_vec(),
                                            ..Default::default()
                                        },
                                        parent_fullpath: b"/snap/.snapshot".to_vec(),
                                        snapshot_id: 7,
                                        is_deleted: false,
                                    }],
                                }),
                            }
                            .encode_to_vec()
                        }
                        "getFileInfo" => GetFileInfoResponseProto {
                            fs: Some(HdfsFileStatusProto {
                                file_type: 2,
                                ..Default::default()
                            }),
                        }
                        .encode_to_vec(),
                        "recoverLease" => {
                            let q = RecoverLeaseRequestProto::decode(r.message.as_slice()).unwrap();
                            assert_eq!(q.src, "/file");
                            assert!(!q.client_name.is_empty());
                            RecoverLeaseResponseProto { result: false }.encode_to_vec()
                        }
                        "checkAccess" => {
                            let q = CheckAccessRequestProto::decode(r.message.as_slice()).unwrap();
                            assert_eq!(q.mode, 4);
                            return Err(hadoop_ipc::RpcError::new(
                                "org.apache.hadoop.security.AccessControlException",
                                "denied",
                            ));
                        }
                        other => panic!("unexpected method {other}"),
                    })
                },
            )
            .unwrap();
        });
        let mut client = HdfsClient::connect(address, "alice").unwrap();
        let mut out = vec![];
        for args in [vec!["lsSnapshottableDir"], vec!["lsSnapshot", "/snap"]] {
            let options = Options::parse(args.into_iter().map(String::from)).unwrap();
            execute(&mut client, &options, &mut out).unwrap();
        }
        let text = String::from_utf8(out).unwrap();
        assert!(text.contains("/snap"));
        assert!(text.contains("7 ACTIVE /snap/.snapshot/s1"));
        let options = Options::parse(
            ["debug", "recoverLease", "-path", "/file"]
                .into_iter()
                .map(String::from),
        )
        .unwrap();
        assert!(execute(&mut client, &options, &mut vec![]).is_err());
        assert!(!client.access_test("/file", 4).unwrap());
        assert!(client.check_access("/file", 8).is_err());
        drop(client);
        worker.join().unwrap();
        assert_eq!(
            calls
                .lock()
                .unwrap()
                .iter()
                .filter(|m| m.as_str() == "recoverLease")
                .count(),
            1
        );
    }
    #[test]
    fn lease_options_and_listing_paths_are_strict() {
        for args in [
            vec![],
            vec!["-path", "/f", "-path", "/g"],
            vec!["-path", "/f", "-retries", "0"],
            vec!["-path", "/f", "-retries", "101"],
        ] {
            assert!(
                recover_options(&args.into_iter().map(String::from).collect::<Vec<_>>()).is_err()
            );
        }
        assert!(full_path(b"/snap", b"../bad").is_err());
        assert!(full_path(b"relative", b"name").is_err());
    }
}
