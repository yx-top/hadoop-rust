#[path = "hdfs/configuration.rs"]
mod configuration;
#[path = "hdfs/fs_commands.rs"]
mod fs_commands;
#[path = "hdfs/management_commands.rs"]
mod management_commands;
use base64::Engine as _;
use hadoop_client::{Error, HdfsClient, PathTest, WriteOptions};
use hadoop_protocol::{
    ContentSummaryProto, DatanodeReportTypeProto, HdfsFileStatusProto, SafeModeActionProto,
};
use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::path::Path;

const HELP: &str = "Native HDFS client (SIMPLE compatibility or mutual TLS 1.3)
Usage: hdfs [--config DIR] [-conf FILE] [-Dname=value] [--encryption-keyring FILE --encryption-key-id VERSION] [--namenode-peer IP:PORT] [--tls-dir DIR --tls-name DNS_NAME] [--transfer-tls-name DNS_NAME] [-fs hdfs://HOST:PORT] [-user USER] [-block-size BYTES] [-replication N] fs COMMAND
       hdfs dfs COMMAND (alias)
       hdfs dfsadmin -safemode enter|leave|get|forceExit|wait
       hdfs dfsadmin -report [-live|-dead|-decommissioning|-enteringmaintenance|-inmaintenance]
       hdfs dfsadmin -setQuota N PATH... / -clrQuota PATH...
       hdfs dfsadmin -setSpaceQuota N[k|m|g|t|p|e] PATH... / -clrSpaceQuota PATH...
       hdfs dfsadmin -getQuotaUsage PATH...
       hdfs dfsadmin -allowSnapshot PATH / -disallowSnapshot PATH
       hdfs lsSnapshottableDir
       hdfs lsSnapshot SNAPSHOTTABLE_DIRECTORY
       hdfs debug recoverLease -path FILE [-retries N]
Commands:
  -rmdir [--ignore-fail-on-non-empty] DIR...  Remove empty directories only
  -df [-h] [PATH...]       Filesystem capacity, used, available and use percentage
  -putEC LOCAL DIRECTORY [CELL_BYTES]  Upload native RS-6-3 container (not Java EC metadata)
  -getEC DIRECTORY LOCAL    Verify/reconstruct native EC container
  -catEC DIRECTORY          Stream verified native EC container
  -mkdir [-p] PATH...       Create directories
  -put [-f] LOCAL REMOTE    Upload one local file (- reads stdin)
  -appendToFile LOCAL... REMOTE  Append local files in order (- reads stdin)
  -get [-f] REMOTE LOCAL    Download one file
  -cat PATH...             Write file contents to stdout
  -ls [PATH...]            List directories or files
  -stat [FORMAT] PATH...   Stat (%b bytes, %n name, %o block size, %r replication,
                                 %u owner, %g group, %a mode, %y modification date)
  -cp [-f] SOURCE DEST     Copy one regular file atomically (existing targets refused even with -f)
  -moveFromLocal LOCAL REMOTE  Move one regular local file; no overwrite
  -moveToLocal             Explicitly unsupported, as in Hadoop's FsShell
  -getmerge [-nl] [-skip-empty-file] SOURCE... LOCAL  Merge sorted directory files
  -touch [-a] [-m] [-c] PATH...  Update current times; create unless -c
  -find [PATH...] [-name|-iname GLOB] [-print|-print0]  Walk without following links
  -head PATH               First 1024 bytes
  -mv SOURCE DEST          Rename (rename2)
  -rm [-r|-R] [-f] PATH... Delete paths; -f ignores missing paths
  -chmod OCTAL PATH...     Set permission bits
  -getfacl PATH...         Show ACLs
  -setfacl -m SPEC PATH... Modify ACL entries
  -setfacl -x SPEC PATH... Remove named entries (SPEC omits permissions)
  -setfacl --set SPEC PATH Replace ACLs; -b removes all, -k removes defaults
  -chown OWNER[:GROUP] PATH... / -chgrp GROUP PATH...
  -setrep N PATH...        Change replication
  -touchz PATH...          Create empty files
  -count [-q] [-u] [-h] [-v] PATH...  Counts and optional quotas
  -du [-s] [-h] [-v] PATH...          Logical and replicated space
  -test -e|-d|-f|-s|-z|-r|-w PATH           Exit 0 if condition holds, 1 otherwise
  -tail [-f] PATH                    Last 1024 bytes; -f follows growth
  -getContentSummary PATH... / -getQuotaUsage PATH...
  -setfattr -n NAME [-v VALUE] PATH / -setfattr -x NAME PATH
  -getfattr [-n NAME|-d] [-e text|hex|base64] PATH
  -createSnapshot DIR [NAME] / -renameSnapshot DIR OLD NEW / -deleteSnapshot DIR NAME
  -concat TARGET SOURCE... / -truncate [-w] LENGTH PATH...
Global options may appear before or after fs/dfs. Defaults: hdfs://127.0.0.1:9000,
current OS user, block size 1048576, replication 3. -Ddfs.blocksize=N and
-Ddfs.replication=N are accepted. Explicit --config DIR loads core/hdfs XML;
-conf FILE adds XML resources. XML final protects against later XML; -D overrides
XML and dedicated CLI switches override -D. No automatic environment config load.
HDFS relative paths use /user/USER.
";

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
fn bad(message: impl Into<String>) -> Box<dyn std::error::Error> {
    io::Error::new(io::ErrorKind::InvalidInput, message.into()).into()
}

struct Options {
    address: String,
    directory_permission: u32,
    namenode_peers: Vec<std::net::SocketAddr>,
    user: String,
    write: WriteOptions,
    command: Vec<String>,
    admin: bool,
    tls_dir: Option<String>,
    tls_name: Option<String>,
    transfer_tls_name: Option<String>,
    encryption_keyring: Option<String>,
    encryption_key_id: Option<String>,
}
impl Options {
    fn parse(args: impl IntoIterator<Item = String>) -> Result<Self> {
        let (args, configuration) = configuration::prepare(args)?;
        let mut out = Self {
            address: "127.0.0.1:9000".into(),
            directory_permission: 0o755,
            namenode_peers: vec![],
            user: std::env::var("HADOOP_USER_NAME")
                .or_else(|_| std::env::var("USER"))
                .or_else(|_| std::env::var("USERNAME"))
                .unwrap_or_else(|_| "hdfs".into()),
            write: WriteOptions::default(),
            command: vec![],
            admin: false,
            tls_dir: None,
            tls_name: None,
            transfer_tls_name: None,
            encryption_keyring: None,
            encryption_key_id: None,
        };
        configuration::apply(&mut out, &configuration)?;
        let mut args = args.into_iter();
        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--encryption-keyring" => {
                    out.encryption_keyring = Some(
                        args.next()
                            .ok_or_else(|| bad("--encryption-keyring needs FILE"))?,
                    )
                }
                "--encryption-key-id" => {
                    out.encryption_key_id = Some(
                        args.next()
                            .ok_or_else(|| bad("--encryption-key-id needs VERSION"))?,
                    )
                }
                "--namenode-peer" => out.namenode_peers.push(
                    args.next()
                        .ok_or_else(|| bad("--namenode-peer needs numeric IP:PORT"))?
                        .parse()?,
                ),
                "--transfer-tls-name" => {
                    out.transfer_tls_name = Some(
                        args.next()
                            .ok_or_else(|| bad("--transfer-tls-name needs a server name"))?,
                    )
                }
                "--tls-dir" => {
                    out.tls_dir = Some(
                        args.next()
                            .ok_or_else(|| bad("--tls-dir needs a directory"))?,
                    )
                }
                "--tls-name" => {
                    out.tls_name = Some(
                        args.next()
                            .ok_or_else(|| bad("--tls-name needs a server DNS name"))?,
                    )
                }
                "-user" | "--user" => {
                    out.user = args.next().ok_or_else(|| bad("-user needs a name"))?
                }
                _ => out.command.push(arg),
            }
        }
        if out.encryption_keyring.is_some() != out.encryption_key_id.is_some() {
            return Err(bad(
                "--encryption-keyring and --encryption-key-id must be used together",
            ));
        }
        if out.tls_dir.is_some() != out.tls_name.is_some() {
            return Err(bad("--tls-dir and --tls-name must be used together"));
        }
        if out.transfer_tls_name.is_some() && out.tls_dir.is_none() {
            return Err(bad("--transfer-tls-name requires --tls-dir"));
        }
        if out.user.is_empty() || out.user.contains('/') {
            return Err(bad("invalid user name"));
        }
        if out.command.first().is_some_and(|s| s == "fs" || s == "dfs") {
            out.command.remove(0);
        }
        if out.command.first().is_some_and(|s| s == "dfsadmin") {
            out.command.remove(0);
            out.admin = true;
        }
        if out.command.is_empty() {
            return Err(bad("missing fs command"));
        }
        Ok(out)
    }
    fn remote(&self, value: &str) -> Result<String> {
        let value = if let Some(uri) = value.strip_prefix("hdfs://") {
            let (host, path) = uri.split_once('/').unwrap_or((uri, ""));
            if authority(host)? != self.address {
                return Err(bad(
                    "path URI refers to a different NameNode; select it with -fs",
                ));
            }
            format!("/{path}")
        } else {
            value.to_owned()
        };
        let uri_scheme = value.split_once(':').is_some_and(|(scheme, _)| {
            scheme
                .bytes()
                .next()
                .is_some_and(|b| b.is_ascii_alphabetic())
                && scheme
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"+.-".contains(&b))
        });
        if value.contains("://") || uri_scheme {
            return Err(bad(
                "remote paths must use this HDFS filesystem; non-HDFS or malformed URIs are unsupported",
            ));
        }
        if value.contains('\0') || value.is_empty() {
            return Err(bad("invalid empty/NUL path"));
        }
        if value.starts_with('/') {
            Ok(value)
        } else {
            Ok(format!("/user/{}/{}", self.user, value))
        }
    }
}
fn authority(value: &str) -> Result<String> {
    if (value.contains("://") && !value.starts_with("hdfs://"))
        || value.contains(['?', '#'])
        || value.chars().any(char::is_control)
    {
        return Err(bad("only HDFS authorities are supported"));
    }
    let value = value
        .strip_prefix("hdfs://")
        .unwrap_or(value)
        .trim_end_matches('/');
    if value.is_empty() || value.contains('/') || value.contains('@') {
        return Err(bad("expected hdfs://host:port"));
    }
    let address = if value.starts_with('[') {
        let close = value
            .find(']')
            .ok_or_else(|| bad("invalid bracketed IPv6 authority"))?;
        value[1..close].parse::<std::net::Ipv6Addr>()?;
        if close + 1 == value.len() {
            format!("{value}:9000")
        } else {
            if !value[close + 1..].starts_with(':') {
                return Err(bad("invalid IPv6 authority suffix"));
            }
            value.into()
        }
    } else {
        if value.chars().any(char::is_whitespace) || value.contains(['[', ']']) {
            return Err(bad("invalid HDFS authority"));
        }
        if value.contains(':') {
            value.into()
        } else {
            format!("{value}:9000")
        }
    };
    let (host, port) = address
        .rsplit_once(':')
        .ok_or_else(|| bad("invalid HDFS authority"))?;
    if host.is_empty()
        || (!host.starts_with('[') && host.contains(':'))
        || port.parse::<u16>().ok().filter(|p| *p > 0).is_none()
    {
        return Err(bad("HDFS authority requires a host and port 1..65535"));
    }
    Ok(address)
}
fn arguments(args: &[String], flags: &[&str]) -> Result<(Vec<String>, Vec<String>)> {
    let mut selected = vec![];
    let mut paths = vec![];
    let mut positional = false;
    for arg in args {
        if !positional && arg == "--" {
            positional = true;
        } else if !positional && flags.contains(&arg.as_str()) {
            selected.push(arg.clone());
        } else if !positional && arg.starts_with('-') && arg != "-" {
            return Err(bad(format!("unknown option {arg}")));
        } else {
            paths.push(arg.clone());
        }
    }
    Ok((selected, paths))
}
fn required(paths: &[String], count: usize) -> Result<()> {
    if paths.len() != count {
        Err(bad(format!(
            "expected {count} argument(s), got {}",
            paths.len()
        )))
    } else {
        Ok(())
    }
}
fn nonempty(paths: &[String]) -> Result<()> {
    if paths.is_empty() {
        Err(bad("missing path"))
    } else {
        Ok(())
    }
}
fn base(path: &str) -> &str {
    path.trim_end_matches('/')
        .rsplit('/')
        .next()
        .unwrap_or(path)
}
fn destination(client: &mut HdfsClient, destination: String, source_name: &str) -> Result<String> {
    match client.stat(&destination) {
        Ok(s) if s.file_type == 1 => Ok(format!(
            "{}/{}",
            destination.trim_end_matches('/'),
            source_name
        )),
        Ok(_) | Err(Error::NotFound(_)) => Ok(destination),
        Err(e) => Err(e.into()),
    }
}
fn date(millis: u64) -> String {
    i64::try_from(millis)
        .ok()
        .and_then(chrono::DateTime::from_timestamp_millis)
        .map(|date| date.format("%Y-%m-%d %H:%M:%S").to_string())
        .unwrap_or_else(|| millis.to_string())
}
fn mode(permission: u32) -> String {
    let mut out = String::new();
    for shift in [6, 3, 0] {
        for (mask, c) in [(4, 'r'), (2, 'w'), (1, 'x')] {
            out.push(if (permission >> shift) & mask != 0 {
                c
            } else {
                '-'
            });
        }
    }
    out
}
fn print_status(status: &HdfsFileStatusProto, path: &str) {
    println!(
        "{}{} {:>3} {} {} {:>12} {} {}",
        if status.file_type == 1 { 'd' } else { '-' },
        mode(status.permission.perm),
        status.block_replication.unwrap_or(0),
        status.owner,
        status.group,
        status.length,
        date(status.modification_time),
        path
    );
}
fn stat_format(format: &str, status: &HdfsFileStatusProto, path: &str) -> Result<String> {
    let mut result = String::new();
    let mut chars = format.chars();
    while let Some(c) = chars.next() {
        if c != '%' {
            result.push(c);
            continue;
        }
        let value = match chars
            .next()
            .ok_or_else(|| bad("trailing % in stat format"))?
        {
            '%' => "%".into(),
            'b' => status.length.to_string(),
            'n' => base(path).into(),
            'o' => status.blocksize.unwrap_or(0).to_string(),
            'r' => status.block_replication.unwrap_or(0).to_string(),
            'u' => status.owner.clone(),
            'g' => status.group.clone(),
            'a' => format!("{:o}", status.permission.perm),
            'A' => mode(status.permission.perm),
            'F' => if status.file_type == 1 {
                "directory"
            } else {
                "regular file"
            }
            .into(),
            'y' => date(status.modification_time),
            'Y' => status.modification_time.to_string(),
            'x' => date(status.access_time),
            'X' => status.access_time.to_string(),
            other => return Err(bad(format!("unknown stat format %{other}"))),
        };
        result.push_str(&value);
    }
    Ok(result)
}

fn run(options: Options) -> Result<()> {
    let mut client = if !options.namenode_peers.is_empty() {
        use std::net::ToSocketAddrs;
        let mut addresses: Vec<_> = options.address.to_socket_addrs()?.collect();
        addresses.extend(options.namenode_peers.iter().copied());
        let tls = match (&options.tls_dir, &options.tls_name) {
            (Some(dir), Some(name)) => Some(hadoop_ipc::tls::ClientIdentity::from_dir(dir, name)?),
            _ => None,
        };
        HdfsClient::connect_failover(
            addresses,
            &options.user,
            hadoop_ipc::ClientConfig {
                read_timeout: Some(std::time::Duration::from_secs(5)),
                write_timeout: Some(std::time::Duration::from_secs(5)),
                ..Default::default()
            },
            tls,
        )?
    } else if let (Some(dir), Some(name)) = (&options.tls_dir, &options.tls_name) {
        HdfsClient::connect_tls(
            &options.address,
            &options.user,
            &hadoop_ipc::tls::ClientIdentity::from_dir(dir, name)?,
        )?
    } else {
        HdfsClient::connect(&options.address, &options.user)?
    };
    if let Some(name) = &options.transfer_tls_name {
        let dir = options
            .tls_dir
            .as_ref()
            .ok_or_else(|| bad("--transfer-tls-name requires --tls-dir"))?;
        client.set_transfer_tls(hadoop_ipc::tls::ClientIdentity::from_dir(dir, name)?);
    }
    if let (Some(path), Some(version)) = (&options.encryption_keyring, &options.encryption_key_id) {
        client.enable_encryption(hadoop_client::encryption::EncryptionKeys::from_file(
            path, version,
        )?);
    }
    if management_commands::execute(&mut client, &options, &mut io::stdout().lock())? {
        return Ok(());
    }
    if options.admin {
        return run_admin(&mut client, &options);
    }
    let command = &options.command[0];
    let args = &options.command[1..];
    if fs_commands::execute(&mut client, &options, command, args)? {
        return Ok(());
    }
    match command.as_str() {
        "-putEC" => {
            if !(2..=3).contains(&args.len()) {
                return Err(bad("-putEC requires LOCAL DIRECTORY [CELL_BYTES]"));
            }
            let mut ec = hadoop_client::ec::EcOptions::default();
            if let Some(cell) = args.get(2) {
                ec.cell_size = cell.parse()?;
            }
            client.put_ec(&options.remote(&args[1])?, &mut File::open(&args[0])?, &ec)?;
        }
        "-getEC" => {
            required(args, 2)?;
            let mut output = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&args[1])?;
            if let Err(e) = client.get_ec(&options.remote(&args[0])?, &mut output) {
                drop(output);
                let _ = std::fs::remove_file(&args[1]);
                return Err(e.into());
            }
            output.sync_all()?;
        }
        "-catEC" => {
            required(args, 1)?;
            client.get_ec(&options.remote(&args[0])?, &mut io::stdout().lock())?;
        }
        "-mkdir" => {
            let (flags, paths) = arguments(args, &["-p"])?;
            nonempty(&paths)?;
            for path in paths {
                client.mkdirs_with_permission(
                    &options.remote(&path)?,
                    !flags.is_empty(),
                    options.directory_permission,
                )?;
            }
        }
        "-put" | "-copyFromLocal" => {
            let (flags, paths) = arguments(args, &["-f"])?;
            required(&paths, 2)?;
            let name = Path::new(&paths[0])
                .file_name()
                .and_then(|s| s.to_str())
                .ok_or_else(|| bad("invalid local filename"))?;
            let remote = destination(&mut client, options.remote(&paths[1])?, name)?;
            let mut write = options.write.clone();
            write.overwrite = !flags.is_empty();
            if paths[0] == "-" {
                client.put(&remote, &mut io::stdin().lock(), &write)?;
            } else {
                client.put(&remote, &mut File::open(&paths[0])?, &write)?;
            }
        }
        "-appendToFile" => {
            let (_, paths) = arguments(args, &[])?;
            if paths.len() < 2 {
                return Err(bad("appendToFile requires LOCAL... REMOTE"));
            }
            let remote = options.remote(paths.last().unwrap())?;
            // Open every local file before acquiring the remote append lease. Chain readers
            // so several input files use one append/complete transaction and one block stream.
            let mut readers: Vec<Box<dyn io::Read>> = Vec::new();
            let mut stdin_seen = false;
            for local in &paths[..paths.len() - 1] {
                if local == "-" {
                    if stdin_seen {
                        return Err(bad("stdin may appear only once"));
                    }
                    stdin_seen = true;
                    readers.push(Box::new(io::stdin()));
                } else {
                    readers.push(Box::new(File::open(local)?));
                }
            }
            let mut reader: Box<dyn io::Read> = Box::new(io::empty());
            for next in readers {
                reader = Box::new(io::Read::chain(reader, next));
            }
            client.append(&remote, &mut reader, options.write.completion_timeout)?;
        }
        "-get" | "-copyToLocal" => {
            let (flags, paths) = arguments(args, &["-f"])?;
            required(&paths, 2)?;
            let remote = options.remote(&paths[0])?;
            let mut local = Path::new(&paths[1]).to_path_buf();
            if local.is_dir() {
                local.push(base(&remote));
            }
            fs_commands::download_local(&mut client, &remote, &local, !flags.is_empty())?;
        }
        "-cat" => {
            let (_, paths) = arguments(args, &[])?;
            nonempty(&paths)?;
            let mut stdout = io::stdout().lock();
            for path in paths {
                client.get(&options.remote(&path)?, &mut stdout)?;
            }
            stdout.flush()?;
        }
        "-ls" => {
            let (_, mut paths) = arguments(args, &[])?;
            if paths.is_empty() {
                paths.push(".".into());
            }
            for path in paths {
                let path = options.remote(&path)?;
                let status = client.stat(&path)?;
                if status.file_type != 1 {
                    print_status(&status, &path);
                    continue;
                }
                let listing = client.list(&path)?;
                println!("Found {} items", listing.len());
                for item in listing {
                    let name = String::from_utf8_lossy(&item.path);
                    print_status(&item, &format!("{}/{}", path.trim_end_matches('/'), name));
                }
            }
        }
        "-stat" => {
            let (_, mut paths) = arguments(args, &[])?;
            nonempty(&paths)?;
            let format = if paths.len() > 1 && paths[0].contains('%') {
                paths.remove(0)
            } else {
                "%y".into()
            };
            for path in paths {
                let path = options.remote(&path)?;
                let status = client.stat(&path)?;
                println!("{}", stat_format(&format, &status, &path)?);
            }
        }
        "-mv" => {
            let (_, paths) = arguments(args, &[])?;
            required(&paths, 2)?;
            let source = options.remote(&paths[0])?;
            let destination = destination(&mut client, options.remote(&paths[1])?, base(&source))?;
            client.rename(&source, &destination, false)?;
        }
        "-rm" => {
            let (flags, paths) = arguments(args, &["-r", "-R", "-f", "-skipTrash"])?;
            nonempty(&paths)?;
            for path in paths {
                let path = options.remote(&path)?;
                if !client.remove(&path, flags.iter().any(|f| f == "-r" || f == "-R"))?
                    && !flags.iter().any(|f| f == "-f")
                {
                    return Err(Box::new(Error::NotFound(path)));
                }
            }
        }
        "-getfacl" => {
            let (_, paths) = arguments(args, &[])?;
            nonempty(&paths)?;
            for path in paths {
                let path = options.remote(&path)?;
                let status = client.get_acl_status(&path)?;
                let mode = status.permission.map_or(0, |p| p.perm);
                println!(
                    "# file: {path}\n# owner: {}\n# group: {}",
                    status.owner, status.group
                );
                println!(
                    "user::{}",
                    hadoop_client::acl::permission_text((mode >> 6) & 7)
                );
                for entry in status
                    .entries
                    .iter()
                    .filter(|e| e.scope == 0 && e.r#type == 0)
                {
                    println!("{}", hadoop_client::acl::format_acl_entry(entry)?);
                }
                let group = status
                    .entries
                    .iter()
                    .find(|e| e.scope == 0 && e.r#type == 1 && e.name.is_none())
                    .map_or((mode >> 3) & 7, |e| e.permissions as u32);
                println!("group::{}", hadoop_client::acl::permission_text(group));
                for entry in status
                    .entries
                    .iter()
                    .filter(|e| e.scope == 0 && e.r#type == 1 && e.name.is_some())
                {
                    println!("{}", hadoop_client::acl::format_acl_entry(entry)?);
                }
                if status.entries.iter().any(|e| e.scope == 0) {
                    println!(
                        "mask::{}",
                        hadoop_client::acl::permission_text((mode >> 3) & 7)
                    );
                }
                println!("other::{}", hadoop_client::acl::permission_text(mode & 7));
                for entry in status.entries.iter().filter(|e| e.scope == 1) {
                    println!("{}", hadoop_client::acl::format_acl_entry(entry)?);
                }
                println!();
            }
        }
        "-setfacl" => {
            let action = args
                .first()
                .ok_or_else(|| bad("-setfacl needs -m, -x, --set, -b or -k"))?;
            let (spec, start) = match action.as_str() {
                "-m" | "-x" | "--set" => {
                    let text = args
                        .get(1)
                        .ok_or_else(|| bad("missing ACL specification"))?;
                    (
                        Some(hadoop_client::acl::parse_acl_spec(text, action != "-x")?),
                        2,
                    )
                }
                "-b" | "-k" => (None, 1),
                _ => {
                    return Err(bad(
                        "unsupported ACL action; recursive ACL changes are not supported",
                    ));
                }
            };
            if args.len() <= start {
                return Err(bad("missing ACL path"));
            }
            for path in &args[start..] {
                let path = options.remote(path)?;
                match action.as_str() {
                    "-m" => client.modify_acl_entries(&path, spec.clone().unwrap())?,
                    "-x" => client.remove_acl_entries(&path, spec.clone().unwrap())?,
                    "--set" => client.set_acl(&path, spec.clone().unwrap())?,
                    "-b" => client.remove_acl(&path)?,
                    "-k" => client.remove_default_acl(&path)?,
                    _ => unreachable!(),
                }
            }
        }
        "-chmod" => {
            let (_, paths) = arguments(args, &[])?;
            if paths.len() < 2 {
                return Err(bad("-chmod requires OCTAL PATH..."));
            }
            let permission = u32::from_str_radix(&paths[0], 8)?;
            for path in &paths[1..] {
                client.chmod(&options.remote(path)?, permission)?;
            }
        }
        "-chown" | "-chgrp" => {
            let (_, paths) = arguments(args, &[])?;
            if paths.len() < 2 {
                return Err(bad("owner/group and path required"));
            }
            let (owner, group) = if command == "-chgrp" {
                (None, Some(paths[0].clone()))
            } else {
                let (owner, group) = paths[0].split_once(':').unwrap_or((&paths[0], ""));
                (
                    (!owner.is_empty()).then(|| owner.into()),
                    (!group.is_empty()).then(|| group.into()),
                )
            };
            for path in &paths[1..] {
                client.chown(&options.remote(path)?, owner.clone(), group.clone())?;
            }
        }
        "-setrep" => {
            let (_, paths) = arguments(args, &[])?;
            if paths.len() < 2 {
                return Err(bad("replication and path required"));
            }
            let replication = paths[0].parse()?;
            for path in &paths[1..] {
                if !client.set_replication(&options.remote(path)?, replication)? {
                    return Err(bad("setReplication returned false"));
                }
            }
        }
        "-touchz" => {
            let (_, paths) = arguments(args, &[])?;
            nonempty(&paths)?;
            for path in paths {
                let path = options.remote(&path)?;
                match client.stat(&path) {
                    Ok(status) if status.file_type == 2 && status.length == 0 => {}
                    Ok(_) => return Err(bad("touchz requires nonexistent or empty regular file")),
                    Err(Error::NotFound(_)) => {
                        let mut write = options.write.clone();
                        write.overwrite = false;
                        client.put(&path, &mut io::empty(), &write)?;
                    }
                    Err(e) => return Err(e.into()),
                }
            }
        }
        "-count" => {
            let (flags, paths) = arguments(args, &["-q", "-u", "-h", "-v"])?;
            nonempty(&paths)?;
            let quota = flags.iter().any(|f| f == "-q" || f == "-u");
            let only_quota = flags.iter().any(|f| f == "-u");
            let human = flags.iter().any(|f| f == "-h");
            if flags.iter().any(|f| f == "-v") {
                println!(
                    "{}{}PATHNAME",
                    if quota {
                        "QUOTA REM_QUOTA SPACE_QUOTA REM_SPACE_QUOTA "
                    } else {
                        ""
                    },
                    if only_quota {
                        ""
                    } else {
                        "DIR_COUNT FILE_COUNT CONTENT_SIZE "
                    }
                );
            }
            for path in paths {
                let path = options.remote(&path)?;
                let s = client.content_summary(&path)?;
                let q = if quota {
                    format!(
                        "{} ",
                        quota_columns(
                            s.quota,
                            s.file_count.saturating_add(s.directory_count),
                            s.space_quota,
                            s.space_consumed,
                            human
                        )
                    )
                } else {
                    String::new()
                };
                let counts = if only_quota {
                    String::new()
                } else {
                    format!(
                        "{} {} {} ",
                        size(s.directory_count, human),
                        size(s.file_count, human),
                        size(s.length, human)
                    )
                };
                println!("{q}{counts}{path}");
            }
        }
        "-du" => {
            let (flags, paths) = arguments(args, &["-s", "-h", "-v"])?;
            nonempty(&paths)?;
            let human = flags.iter().any(|f| f == "-h");
            if flags.iter().any(|f| f == "-v") {
                println!("SIZE DISK_SPACE_CONSUMED_WITH_ALL_REPLICAS FULL_PATH_NAME");
            }
            for path in paths {
                let path = options.remote(&path)?;
                let status = client.stat(&path)?;
                if status.file_type == 1 && !flags.iter().any(|f| f == "-s") {
                    for entry in client.list(&path)? {
                        let name = String::from_utf8(entry.path)?;
                        let child = format!("{}/{}", path.trim_end_matches('/'), name);
                        print_du(&client.content_summary(&child)?, &child, human);
                    }
                } else {
                    print_du(&client.content_summary(&path)?, &path, human);
                }
            }
        }
        "-getQuotaUsage" | "-getContentSummary" => {
            print_usage(&mut client, &options, args, command == "-getQuotaUsage")?;
        }
        "-createSnapshot" => {
            let (_, paths) = arguments(args, &[])?;
            if paths.is_empty() || paths.len() > 2 {
                return Err(bad("createSnapshot requires DIR [NAME]"));
            }
            println!(
                "Created snapshot {}",
                client.create_snapshot(
                    &options.remote(&paths[0])?,
                    paths.get(1).map(String::as_str)
                )?
            );
        }
        "-renameSnapshot" => {
            let (_, paths) = arguments(args, &[])?;
            required(&paths, 3)?;
            client.rename_snapshot(&options.remote(&paths[0])?, &paths[1], &paths[2])?;
        }
        "-deleteSnapshot" => {
            let (_, paths) = arguments(args, &[])?;
            required(&paths, 2)?;
            client.delete_snapshot(&options.remote(&paths[0])?, &paths[1])?;
        }
        "-concat" => {
            let (_, paths) = arguments(args, &[])?;
            if paths.len() < 2 {
                return Err(bad("concat requires TARGET SOURCE..."));
            }
            let paths = paths
                .iter()
                .map(|p| options.remote(p))
                .collect::<Result<Vec<_>>>()?;
            let sources = paths[1..].iter().map(String::as_str).collect::<Vec<_>>();
            client.concat(&paths[0], &sources)?;
        }
        "-truncate" => {
            let (flags, paths) = arguments(args, &["-w"])?;
            if paths.len() < 2 {
                return Err(bad("truncate requires LENGTH PATH..."));
            }
            let length = paths[0].parse()?;
            for path in &paths[1..] {
                let path = options.remote(path)?;
                let complete = client.truncate(&path, length)?;
                if !complete && !flags.is_empty() {
                    while !client.is_file_closed(&path)? {
                        std::thread::sleep(std::time::Duration::from_millis(500));
                    }
                }
                println!(
                    "{} {} to {length} bytes",
                    if complete || !flags.is_empty() {
                        "Truncated"
                    } else {
                        "Started truncating"
                    },
                    path
                );
            }
        }
        "-setfattr" => {
            let mut name = None;
            let mut remove = None;
            let mut value = None;
            let mut paths = Vec::new();
            let mut args = args.iter();
            while let Some(arg) = args.next() {
                match arg.as_str() {
                    "-n" => name = Some(args.next().ok_or_else(|| bad("-n requires a name"))?),
                    "-x" => remove = Some(args.next().ok_or_else(|| bad("-x requires a name"))?),
                    "-v" => value = Some(args.next().ok_or_else(|| bad("-v requires a value"))?),
                    _ if arg.starts_with('-') => {
                        return Err(bad(format!("unknown setfattr option {arg}")));
                    }
                    _ => paths.push(arg.clone()),
                }
            }
            required(&paths, 1)?;
            let path = options.remote(&paths[0])?;
            match (name, remove) {
                (Some(name), None) => client.set_xattr(
                    &path,
                    name,
                    &decode_xattr_value(value.map_or("", String::as_str))?,
                    3,
                )?,
                (None, Some(name)) if value.is_none() => client.remove_xattr(&path, name)?,
                _ => return Err(bad("choose -n NAME [-v VALUE] or -x NAME")),
            }
        }
        "-getfattr" => {
            let mut name = None;
            let mut dump = false;
            let mut encoding = "text";
            let mut paths = Vec::new();
            let mut args = args.iter();
            while let Some(arg) = args.next() {
                match arg.as_str() {
                    "-n" => name = Some(args.next().ok_or_else(|| bad("-n requires a name"))?),
                    "-d" => dump = true,
                    "-e" => {
                        encoding = args
                            .next()
                            .ok_or_else(|| bad("-e requires text|hex|base64"))?
                    }
                    _ if arg.starts_with('-') => {
                        return Err(bad(format!("unknown getfattr option {arg}")));
                    }
                    _ => paths.push(arg.clone()),
                }
            }
            required(&paths, 1)?;
            if dump == name.is_some() {
                return Err(bad("choose -n NAME or -d"));
            }
            if !matches!(encoding, "text" | "hex" | "base64") {
                return Err(bad("encoding must be text|hex|base64"));
            }
            let path = options.remote(&paths[0])?;
            let names = name.map_or_else(Vec::new, |name| vec![name.as_str()]);
            let attrs = client.get_xattrs(&path, &names)?;
            println!("# file: {path}");
            for (name, value) in attrs {
                println!("{name}={}", encode_xattr_value(&value, encoding)?);
            }
        }
        "-test" => {
            if args.len() != 2 {
                return Err(bad("-test requires one condition and one path"));
            }
            if args[0] == "-r" || args[0] == "-w" {
                if !client.access_test(
                    &options.remote(&args[1])?,
                    if args[0] == "-r" { 4 } else { 2 },
                )? {
                    return Err(Box::new(TestFalse));
                }
                return Ok(());
            }
            let condition = match args[0].as_str() {
                "-e" => PathTest::Exists,
                "-d" => PathTest::Directory,
                "-f" => PathTest::File,
                "-s" => PathTest::NonEmpty,
                "-z" => PathTest::ZeroLength,
                _ => return Err(bad("unsupported -test condition")),
            };
            if !client.test(&options.remote(&args[1])?, condition)? {
                return Err(Box::new(TestFalse));
            }
        }
        "-tail" => {
            let (flags, paths) = arguments(args, &["-f"])?;
            required(&paths, 1)?;
            let path = options.remote(&paths[0])?;
            let mut stdout = io::stdout().lock();
            let status = client.stat(&path)?;
            let mut cursor = status.length;
            if status.file_type != 2 {
                return Err(bad("tail requires a regular file"));
            }
            let start = cursor.saturating_sub(1024);
            client.get_range(&path, start, cursor - start, &mut stdout)?;
            stdout.flush()?;
            if !flags.is_empty() {
                loop {
                    std::thread::sleep(std::time::Duration::from_secs(1));
                    let status = client.stat(&path)?;
                    if status.length < cursor {
                        cursor = 0;
                    }
                    if status.length > cursor {
                        client.get_range(&path, cursor, status.length - cursor, &mut stdout)?;
                        cursor = status.length;
                        stdout.flush()?;
                    }
                }
            }
        }
        _ => return Err(bad(format!("unknown fs command: {command}\n{HELP}"))),
    }
    Ok(())
}
#[derive(Debug)]
struct TestFalse;
fn decode_xattr_value(value: &str) -> Result<Vec<u8>> {
    if let Some(hex) = value.strip_prefix("0x") {
        if hex.len() % 2 != 0 || !hex.is_ascii() {
            return Err(bad("hex xattr value needs an even number of digits"));
        }
        hex.as_bytes()
            .chunks(2)
            .map(|pair| Ok(u8::from_str_radix(std::str::from_utf8(pair)?, 16)?))
            .collect()
    } else if let Some(encoded) = value.strip_prefix("0s") {
        Ok(base64::engine::general_purpose::STANDARD.decode(encoded)?)
    } else {
        Ok(value
            .strip_prefix('"')
            .and_then(|s| s.strip_suffix('"'))
            .unwrap_or(value)
            .as_bytes()
            .to_vec())
    }
}
fn encode_xattr_value(value: &[u8], encoding: &str) -> Result<String> {
    match encoding {
        "hex" => Ok(format!(
            "0x{}",
            value.iter().map(|b| format!("{b:02x}")).collect::<String>()
        )),
        "base64" => Ok(format!(
            "0s{}",
            base64::engine::general_purpose::STANDARD.encode(value)
        )),
        "text" => {
            let mut out = String::from("\"");
            for c in String::from_utf8_lossy(value).chars() {
                match c {
                    '"' => out.push_str("\\\""),
                    '\\' => out.push_str("\\\\"),
                    '\n' => out.push_str("\\n"),
                    '\r' => out.push_str("\\r"),
                    '\t' => out.push_str("\\t"),
                    c if c.is_control() => out.push_str(&format!("\\x{:02x}", c as u32)),
                    c => out.push(c),
                }
            }
            out.push('"');
            Ok(out)
        }
        _ => Err(bad("encoding must be text|hex|base64")),
    }
}
impl std::fmt::Display for TestFalse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "test condition is false")
    }
}
impl std::error::Error for TestFalse {}
fn size(value: u64, human: bool) -> String {
    if !human || value < 1024 {
        return value.to_string();
    }
    let mut number = value as f64;
    let mut unit = "";
    for next in ["K", "M", "G", "T", "P", "E"] {
        number /= 1024.0;
        unit = next;
        if number < 1024.0 {
            break;
        }
    }
    format!("{number:.1} {unit}")
}
fn quota_columns(namespace: u64, count: u64, space: u64, consumed: u64, human: bool) -> String {
    fn columns(quota: u64, used: u64, human: bool) -> String {
        if quota == u64::MAX {
            "none inf".into()
        } else {
            format!(
                "{} {}",
                size(quota, human),
                if used > quota {
                    format!("-{}", size(used - quota, human))
                } else {
                    size(quota - used, human)
                }
            )
        }
    }
    format!(
        "{} {}",
        columns(namespace, count, human),
        columns(space, consumed, human)
    )
}
fn print_du(s: &ContentSummaryProto, path: &str, human: bool) {
    println!(
        "{} {} {path}",
        size(s.length, human),
        size(s.space_consumed, human)
    );
}
fn print_usage(
    client: &mut HdfsClient,
    options: &Options,
    args: &[String],
    quota: bool,
) -> Result<()> {
    let (_, paths) = arguments(args, &[])?;
    nonempty(&paths)?;
    for path in paths {
        let path = options.remote(&path)?;
        if quota {
            let q = client.quota_usage(&path)?;
            println!(
                "{} {} {} {} {} {path}",
                q.file_and_directory_count,
                q.quota as i64,
                q.space_consumed,
                q.space_quota as i64,
                quota_columns(
                    q.quota,
                    q.file_and_directory_count,
                    q.space_quota,
                    q.space_consumed,
                    false
                )
            );
        } else {
            let s = client.content_summary(&path)?;
            println!(
                "{} {} {} {} {} {} {path}",
                s.directory_count,
                s.file_count,
                s.length,
                s.quota as i64,
                s.space_consumed,
                s.space_quota as i64
            );
        }
    }
    Ok(())
}
fn parse_space_quota(value: &str) -> Result<i64> {
    if value.is_empty() || !value.is_ascii() {
        return Err(bad("invalid space quota"));
    }
    let (last, rest) = value.split_at(value.len().saturating_sub(1));
    let power = match rest.to_ascii_lowercase().as_str() {
        "k" => 1,
        "m" => 2,
        "g" => 3,
        "t" => 4,
        "p" => 5,
        "e" => 6,
        _ => 0,
    };
    let number: u64 = if power == 0 {
        value.parse()?
    } else {
        last.parse()?
    };
    let number = number
        .checked_mul(1024u64.pow(power))
        .ok_or_else(|| bad("space quota overflow"))?;
    if number == 0 || number >= i64::MAX as u64 {
        return Err(bad("quota must be positive and below Long.MAX_VALUE"));
    }
    Ok(number as i64)
}
fn run_admin(client: &mut HdfsClient, options: &Options) -> Result<()> {
    let command = &options.command[0];
    let args = &options.command[1..];
    match command.as_str() {
        "-allowSnapshot" | "-disallowSnapshot" => {
            let (_, paths) = arguments(args, &[])?;
            required(&paths, 1)?;
            let path = options.remote(&paths[0])?;
            if command == "-allowSnapshot" {
                client.allow_snapshot(&path)?;
            } else {
                client.disallow_snapshot(&path)?;
            }
            println!(
                "{} snapshots for {path}",
                if command == "-allowSnapshot" {
                    "Allowed"
                } else {
                    "Disallowed"
                }
            );
        }
        "-safemode" => {
            required(args, 1)?;
            let action = match args[0].as_str() {
                "enter" => SafeModeActionProto::SafemodeEnter,
                "leave" => SafeModeActionProto::SafemodeLeave,
                "get" | "wait" => SafeModeActionProto::SafemodeGet,
                "forceExit" => SafeModeActionProto::SafemodeForceExit,
                _ => return Err(bad("safemode expects enter|leave|get|forceExit|wait")),
            };
            let mut active = client.safe_mode(action)?;
            if args[0] == "wait" {
                while active {
                    std::thread::sleep(std::time::Duration::from_secs(1));
                    active = client.safe_mode(SafeModeActionProto::SafemodeGet)?;
                }
            }
            println!("Safe mode is {}", if active { "ON" } else { "OFF" });
        }
        "-report" => {
            if args.len() > 1 {
                return Err(bad("report accepts at most one filter"));
            }
            let kind = match args.first().map(String::as_str) {
                None => "ALL",
                Some("-live") => "LIVE",
                Some("-dead") => "DEAD",
                Some("-decommissioning") => "DECOMMISSIONING",
                Some("-enteringmaintenance") => "ENTERING_MAINTENANCE",
                Some("-inmaintenance") => "IN_MAINTENANCE",
                _ => return Err(bad("unknown report filter")),
            };
            let stats = client.fs_stats()?;
            println!(
                "Configured Capacity: {}\nPresent Capacity: {}\nDFS Remaining: {}\nDFS Used: {}\nUnder replicated blocks: {}\nBlocks with corrupt replicas: {}\nMissing blocks: {}",
                stats.capacity,
                stats.used.saturating_add(stats.remaining),
                stats.remaining,
                stats.used,
                stats.under_replicated,
                stats.corrupt_blocks,
                stats.missing_blocks
            );
            let nodes = client.datanode_report(
                DatanodeReportTypeProto::from_str_name(kind)
                    .ok_or_else(|| bad("invalid report type"))?,
            )?;
            println!("\n{kind} datanodes ({}):", nodes.len());
            for node in nodes {
                println!(
                    "\nName: {}:{} ({})\nHostname: {}\nDatanode UUID: {}\nConfigured Capacity: {}\nDFS Used: {}\nDFS Remaining: {}\nLast contact: {}",
                    node.id.ip_addr,
                    node.id.xfer_port,
                    node.id.host_name,
                    node.id.host_name,
                    node.id.datanode_uuid,
                    node.capacity.unwrap_or(0),
                    node.dfs_used.unwrap_or(0),
                    node.remaining.unwrap_or(0),
                    date(node.last_update.unwrap_or(0))
                );
            }
        }
        "-setQuota" | "-setSpaceQuota" | "-clrQuota" | "-clrSpaceQuota" => {
            let clear = command.starts_with("-clr");
            let space = command.contains("Space");
            let value = if clear {
                -1
            } else {
                if args.len() < 2 {
                    return Err(bad("quota value and path required"));
                }
                if space {
                    parse_space_quota(&args[0])?
                } else {
                    let n: i64 = args[0].parse()?;
                    if n <= 0 || n == i64::MAX {
                        return Err(bad("invalid namespace quota"));
                    }
                    n
                }
            };
            let paths = if clear { args } else { &args[1..] };
            nonempty(paths)?;
            for path in paths {
                client.set_quota(
                    &options.remote(path)?,
                    if space { None } else { Some(value) },
                    if space { Some(value) } else { None },
                )?;
            }
        }
        "-getQuotaUsage" | "-getContentSummary" => {
            print_usage(client, options, args, command == "-getQuotaUsage")?
        }
        _ => return Err(bad(format!("unknown dfsadmin command: {command}"))),
    }
    Ok(())
}
fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.is_empty() || args.iter().any(|arg| arg == "--help" || arg == "-help") || args == ["-h"]
    {
        print!("{HELP}");
        return;
    }
    if let Err(error) = Options::parse(args).and_then(run) {
        if !error.is::<TestFalse>() {
            eprintln!("hdfs: {error}");
        }
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn official_and_native_option_positions() {
        let o = Options::parse(
            [
                "dfs",
                "-fs",
                "hdfs://localhost:8020",
                "-Ddfs.blocksize=512",
                "-user",
                "alice",
                "-ls",
                "/",
            ]
            .map(String::from),
        )
        .unwrap();
        assert_eq!(o.address, "localhost:8020");
        assert_eq!(o.write.block_size, 512);
        assert_eq!(o.remote("x").unwrap(), "/user/alice/x");
        assert_eq!(o.command, ["-ls", "/"]);
        assert!(o.remote("hdfs://other:8020/x").is_err());
        assert_eq!(authority("hdfs://[::1]:8020/").unwrap(), "[::1]:8020");
    }
    #[test]
    fn stat_format_handles_literal_percent_and_bits() {
        let s = HdfsFileStatusProto {
            length: 12,
            owner: "alice".into(),
            permission: hadoop_protocol::FsPermissionProto { perm: 0o640 },
            ..Default::default()
        };
        assert_eq!(
            stat_format("%b %n %a %A %%", &s, "/a/x").unwrap(),
            "12 x 640 rw-r----- %"
        );
        assert!(stat_format("%q", &s, "x").is_err());
    }
    #[test]
    fn admin_and_human_flags_preserve_namespace() {
        let options = Options::parse(
            [
                "dfsadmin",
                "-fs",
                "localhost:9000",
                "-setSpaceQuota",
                "2g",
                "/data",
            ]
            .map(String::from),
        )
        .unwrap();
        assert!(options.admin);
        assert_eq!(options.command, ["-setSpaceQuota", "2g", "/data"]);
        assert_eq!(parse_space_quota("2g").unwrap(), 2 * 1024 * 1024 * 1024);
        assert!(parse_space_quota("99999999999999999999e").is_err());
        assert!(parse_space_quota("配额").is_err());
        assert!(parse_space_quota("0").is_err());
        assert_eq!(size(2048, true), "2.0 K");
        assert_eq!(
            quota_columns(u64::MAX, 3, u64::MAX, 100, false),
            "none inf none inf"
        );
        assert_eq!(quota_columns(10, 12, 20, 25, false), "10 -2 20 -5");
        let options = Options::parse(["dfs", "-du", "-h", "/"].map(String::from)).unwrap();
        assert!(!options.admin);
        assert_eq!(options.command, ["-du", "-h", "/"]);
    }
    #[test]
    fn xattr_value_codecs_roundtrip_binary() {
        let value = [0, 255, 128, 1];
        for encoding in ["hex", "base64"] {
            let encoded = encode_xattr_value(&value, encoding).unwrap();
            assert_eq!(decode_xattr_value(&encoded).unwrap(), value);
        }
        assert_eq!(
            encode_xattr_value(b"hello\n\"", "text").unwrap(),
            "\"hello\\n\\\"\""
        );
        assert_eq!(decode_xattr_value("hello").unwrap(), b"hello");
        assert!(decode_xattr_value("0x1").is_err());
        assert!(decode_xattr_value("0xGG").is_err());
        assert!(decode_xattr_value("0s***").is_err());
    }
}
