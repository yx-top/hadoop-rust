//! Explicit local Hadoop XML resources plus programmatic command-line overlays.
use super::*;
use hadoop_common::Configuration;

const SETTINGS: &[&str] = &[
    "fs.defaultFS",
    "dfs.replication",
    "dfs.blocksize",
    "fs.permissions.umask-mode",
    "hadoop.security.authentication",
    "hadoop.rpc.protection",
    "dfs.data.transfer.protection",
    "dfs.encrypt.data.transfer",
    "ipc.client.fallback-to-simple-auth-allowed",
    "hadoop.ssl.enabled",
];

fn validate_security(config: &Configuration) -> Result<()> {
    if let Some(value) = config.try_get("hadoop.security.authentication")?
        && !value.trim().eq_ignore_ascii_case("simple")
    {
        return Err(bad(
            "native client cannot satisfy configured Hadoop authentication (Kerberos/SASL unsupported); refusing SIMPLE downgrade",
        ));
    }
    for key in ["hadoop.rpc.protection", "dfs.data.transfer.protection"] {
        if let Some(value) = config.try_get(key)?
            && !value.trim().is_empty()
            && !value.trim().eq_ignore_ascii_case("authentication")
        {
            return Err(bad(format!(
                "{key} requires unsupported Hadoop SASL protection; native TLS does not imply SASL compatibility"
            )));
        }
    }
    for key in ["dfs.encrypt.data.transfer", "hadoop.ssl.enabled"] {
        if config.get_bool(key)? == Some(true) {
            return Err(bad(format!(
                "{key} requires Hadoop security protocols unsupported by the native client; refusing insecure fallback"
            )));
        }
    }
    // Validate even false/true settings that do not change the native transport.
    config.get_bool("ipc.client.fallback-to-simple-auth-allowed")?;
    Ok(())
}
fn supported(key: &str) -> Result<()> {
    if !SETTINGS.contains(&key) {
        return Err(bad(format!("unsupported -D property: {key}")));
    }
    Ok(())
}
fn merge_resource(resources: &mut Configuration, path: &Path) -> Result<()> {
    let xml = std::fs::read_to_string(path)?;
    let source = Some(path.display().to_string());
    let resource = Configuration::from_xml(&xml, source.clone())?;
    validate_security(&resource)?;
    resources.merge_xml(&xml, source)?;
    Ok(())
}
pub(super) fn prepare(
    args: impl IntoIterator<Item = String>,
) -> Result<(Vec<String>, Configuration)> {
    let mut retained = vec![];
    let mut overlays = vec![];
    let mut dedicated = vec![];
    let mut resources = Configuration::new();
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "-conf" => {
                let path = args.next().ok_or_else(|| bad("-conf needs XML FILE"))?;
                // Check each resource before merging, so later resources or -D
                // cannot silently downgrade a security requirement.
                merge_resource(&mut resources, Path::new(&path))?;
            }
            "--config" => {
                let path = args.next().ok_or_else(|| bad("--config needs DIR"))?;
                if !Path::new(&path).is_dir() {
                    return Err(bad("--config requires an existing directory"));
                }
                for stem in ["core", "hdfs"] {
                    for kind in ["default", "site"] {
                        let file = Path::new(&path).join(format!("{stem}-{kind}.xml"));
                        if file.try_exists()? {
                            merge_resource(&mut resources, &file)?;
                        }
                    }
                }
            }
            "-D" => overlays.push(args.next().ok_or_else(|| bad("-D needs name=value"))?),
            "-fs" | "-replication" | "--replication" | "-block-size" | "--block-size" => {
                let key = match arg.as_str() {
                    "-fs" => "fs.defaultFS",
                    "-replication" | "--replication" => "dfs.replication",
                    _ => "dfs.blocksize",
                };
                dedicated.push((
                    key.to_string(),
                    args.next()
                        .ok_or_else(|| bad(format!("{arg} needs a value")))?,
                ));
            }
            _ if arg.starts_with("-D") => overlays.push(arg[2..].into()),
            _ => retained.push(arg),
        }
    }
    validate_security(&resources)?;
    for value in overlays {
        let (key, value) = value
            .split_once('=')
            .ok_or_else(|| bad("-D needs name=value"))?;
        supported(key)?;
        // Validate a security request before a later overlay can weaken it.
        let mut request = Configuration::new();
        request.set(key, value);
        validate_security(&request)?;
        resources.set(key, value);
    }
    // Dedicated CLI switches outrank -D, independently of argument placement.
    for (key, value) in dedicated {
        resources.set(key, value);
    }
    validate_security(&resources)?;
    Ok((retained, resources))
}
pub(super) fn apply(options: &mut Options, config: &Configuration) -> Result<()> {
    if let Some(value) = config.try_get("fs.defaultFS")? {
        options.address = authority(value.trim())?;
    }
    if let Some(value) = config.try_get("dfs.replication")? {
        let replication: u32 = value.trim().parse()?;
        if replication == 0 || replication > 65535 {
            return Err(bad("dfs.replication must be 1..65535"));
        }
        options.write.replication = replication;
    }
    if let Some(value) = config.try_get("dfs.blocksize")? {
        let size = value.trim().parse::<usize>()?;
        if size == 0 || size > hadoop_client::MAX_BLOCK_SIZE {
            return Err(bad("dfs.blocksize must be 1..128MiB"));
        }
        options.write.block_size = size;
    }
    if let Some(value) = config.try_get("fs.permissions.umask-mode")? {
        let value = value.trim();
        if value.is_empty() || value.len() > 4 || !value.bytes().all(|b| (b'0'..=b'7').contains(&b))
        {
            return Err(bad(
                "fs.permissions.umask-mode must be octal 000..777; symbolic masks unsupported",
            ));
        }
        let mask = u32::from_str_radix(value, 8)?;
        if mask > 0o777 {
            return Err(bad("umask exceeds 0777"));
        }
        options.write.permission = 0o666 & !mask;
        options.directory_permission = 0o777 & !mask;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use hadoop_protocol::*;
    use prost::Message;
    #[test]
    fn configured_umask_reaches_real_mkdir_and_create_rpc() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let worker = std::thread::spawn(move || {
            hadoop_ipc::serve_connection(
                listener.accept().unwrap().0,
                &hadoop_ipc::ServerConfig::default(),
                |r| {
                    Ok(match r.method.as_str() {
                        "mkdirs" => {
                            let q = MkdirsRequestProto::decode(r.message.as_slice()).unwrap();
                            assert_eq!(q.masked.perm, 0o750);
                            MkdirsResponseProto { result: true }.encode_to_vec()
                        }
                        "create" => {
                            let q = CreateRequestProto::decode(r.message.as_slice()).unwrap();
                            assert_eq!(q.masked.perm, 0o640);
                            assert_eq!(q.replication, 2);
                            assert_eq!(q.block_size, 4096);
                            CreateResponseProto { fs: None }.encode_to_vec()
                        }
                        "complete" => CompleteResponseProto { result: true }.encode_to_vec(),
                        other => panic!("unexpected RPC {other}"),
                    })
                },
            )
            .unwrap();
        });
        let options = parse(vec![
            "-Dfs.permissions.umask-mode=027".into(),
            "-Ddfs.replication=2".into(),
            "-Ddfs.blocksize=4096".into(),
        ])
        .unwrap();
        let mut client = HdfsClient::connect(address, "alice").unwrap();
        client
            .mkdirs_with_permission("/directory", false, options.directory_permission)
            .unwrap();
        client
            .put("/file", &mut io::empty(), &options.write)
            .unwrap();
        drop(client);
        worker.join().unwrap();
    }
    fn xml(properties: &[(&str, &str, bool)]) -> String {
        let mut out = "<configuration>".to_string();
        for (key, value, final_) in properties {
            out.push_str(&format!("<property><name>{key}</name><value>{value}</value><final>{final_}</final></property>"));
        }
        out.push_str("</configuration>");
        out
    }
    fn parse(args: Vec<String>) -> Result<Options> {
        Options::parse(
            args.into_iter()
                .chain(["fs".into(), "-ls".into(), "/".into()]),
        )
    }
    #[test]
    fn explicit_resources_finals_substitution_and_cli_priority() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("core-site.xml"),
            xml(&[
                ("fs.defaultFS", "hdfs://localhost:8020", false),
                ("dfs.replication", "2", true),
                ("fs.permissions.umask-mode", "077", false),
                ("size", "4096", false),
            ]),
        )
        .unwrap();
        std::fs::write(
            dir.path().join("hdfs-site.xml"),
            xml(&[
                ("dfs.replication", "5", false),
                ("dfs.blocksize", "${size}", false),
            ]),
        )
        .unwrap();
        let dir = dir.path().to_str().unwrap().to_string();
        let options = parse(vec!["--config".into(), dir.clone()]).unwrap();
        assert_eq!(options.address, "localhost:8020");
        assert_eq!(options.write.replication, 2);
        assert_eq!(options.write.block_size, 4096);
        assert_eq!(options.write.permission, 0o600);
        assert_eq!(options.directory_permission, 0o700);
        for args in [
            vec!["-replication", "4", "-Ddfs.replication=3", "--config", &dir],
            vec!["--config", &dir, "-Ddfs.replication=3", "-replication", "4"],
        ] {
            assert_eq!(
                parse(args.into_iter().map(String::from).collect())
                    .unwrap()
                    .write
                    .replication,
                4
            );
        }
        assert_eq!(
            parse(vec!["--config".into(), dir, "-Ddfs.replication=3".into()])
                .unwrap()
                .write
                .replication,
            3
        );
    }
    #[test]
    fn config_security_cannot_be_downgraded_by_overlay() {
        let file = tempfile::NamedTempFile::new().unwrap();
        for (key, value) in [
            ("hadoop.security.authentication", "kerberos"),
            ("hadoop.rpc.protection", "privacy"),
            ("dfs.encrypt.data.transfer", "true"),
            ("dfs.data.transfer.protection", "integrity"),
        ] {
            std::fs::write(file.path(), xml(&[(key, value, false)])).unwrap();
            assert!(
                parse(vec![
                    "-conf".into(),
                    file.path().to_str().unwrap().into(),
                    "-Dhadoop.security.authentication=simple".into()
                ])
                .is_err()
            );
        }
        assert!(
            parse(vec![
                "-Dhadoop.security.authentication=kerberos".into(),
                "-Dhadoop.security.authentication=simple".into()
            ])
            .is_err()
        );
    }
    #[test]
    fn reject_invalid_uri_values_and_missing_resources() {
        for property in [
            "fs.defaultFS=file:///tmp",
            "fs.defaultFS=s3a://bucket",
            "dfs.replication=0",
            "dfs.blocksize=0",
            "fs.permissions.umask-mode=888",
            "fs.permissions.umask-mode=1777",
        ] {
            assert!(parse(vec![format!("-D{property}")]).is_err());
        }
        assert!(
            parse(vec![
                "-conf".into(),
                "/nonexistent/native-config-test.xml".into()
            ])
            .is_err()
        );
        let options = parse(vec![]).unwrap();
        assert_eq!(options.write.permission, 0o644);
        assert_eq!(options.directory_permission, 0o755);
        for path in [
            "file:///tmp",
            "s3a://bucket/key",
            "s3a:bucket",
            "hdfs:broken",
        ] {
            assert!(options.remote(path).is_err());
        }
    }
    #[test]
    fn explicit_conf_order_and_final_resource_protection() {
        let first = tempfile::NamedTempFile::new().unwrap();
        let second = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(
            first.path(),
            xml(&[
                ("dfs.replication", "2", true),
                ("dfs.blocksize", "1024", false),
            ]),
        )
        .unwrap();
        std::fs::write(
            second.path(),
            xml(&[
                ("dfs.replication", "5", false),
                ("dfs.blocksize", "4096", false),
            ]),
        )
        .unwrap();
        let args = vec![
            "-conf".into(),
            first.path().to_str().unwrap().into(),
            "-conf".into(),
            second.path().to_str().unwrap().into(),
        ];
        let options = parse(args).unwrap();
        assert_eq!(options.write.replication, 2);
        assert_eq!(options.write.block_size, 4096);
        std::fs::write(first.path(), "<configuration><property>").unwrap();
        assert!(parse(vec!["-conf".into(), first.path().to_str().unwrap().into()]).is_err());
    }
}
