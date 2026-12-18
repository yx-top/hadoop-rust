use super::*;
use namespace::*;

const MAX_XATTRS: usize = 32;
const MAX_XATTR_SIZE: usize = 16 * 1024;

fn key(attr: &XAttrProto, user: &str) -> Result<String> {
    let prefix = match attr.namespace {
        0 => "user",
        1 => {
            require(
                admin(user),
                DENIED,
                "trusted xattrs require an administrator",
            )?;
            "trusted"
        }
        _ => {
            return Err(RpcError::new(
                UNSUPPORTED,
                "only user and trusted xattr namespaces are supported",
            )
            .into());
        }
    };
    require(
        !attr.name.is_empty() && attr.name.len() <= 255 && !attr.name.contains(char::is_control),
        INVALID,
        "xattr name must contain 1..255 non-control UTF-8 bytes",
    )?;
    Ok(format!("{prefix}.{}", attr.name))
}

fn visible_proto(name: &str, value: &[u8], user: &str, include_value: bool) -> Option<XAttrProto> {
    let (prefix, name) = name.split_once('.')?;
    let namespace = match prefix {
        "user" => 0,
        "trusted" if admin(user) => 1,
        _ => return None,
    };
    Some(XAttrProto {
        namespace,
        name: name.into(),
        value: include_value.then(|| value.to_vec()),
    })
}

impl Namespace {
    pub(crate) fn xattr_query(&self, r: &Request, u: &str) -> Result<Option<Vec<u8>>> {
        let result = match r.method.as_str() {
            "getXAttrs" => {
                let query = read::decode::<GetXAttrsRequestProto>(r)?;
                let p = read_path(&query.src)?;
                self.traverse(&p, u)?;
                let inode = self.inode(&p)?;
                inode.check(u, 4)?;
                let attrs = if query.x_attrs.is_empty() {
                    inode
                        .xattrs
                        .iter()
                        .filter_map(|(name, value)| visible_proto(name, value, u, true))
                        .collect()
                } else {
                    require(
                        query.x_attrs.len() <= MAX_XATTRS,
                        INVALID,
                        "too many requested xattrs",
                    )?;
                    let mut selected = BTreeMap::new();
                    for attr in query.x_attrs {
                        let name = key(&attr, u)?;
                        let value = inode
                            .xattrs
                            .get(&name)
                            .ok_or_else(|| RpcError::new(IO, format!("xattr not found: {name}")))?;
                        selected.insert(
                            name.clone(),
                            visible_proto(&name, value, u, true)
                                .expect("validated xattr namespace"),
                        );
                    }
                    selected.into_values().collect()
                };
                GetXAttrsResponseProto { x_attrs: attrs }.encode_to_vec()
            }
            "listXAttrs" => {
                let query = read::decode::<ListXAttrsRequestProto>(r)?;
                let p = read_path(&query.src)?;
                self.traverse(&p, u)?;
                let inode = self.inode(&p)?;
                inode.check(u, 4)?;
                ListXAttrsResponseProto {
                    x_attrs: inode
                        .xattrs
                        .iter()
                        .filter_map(|(name, value)| visible_proto(name, value, u, false))
                        .collect(),
                }
                .encode_to_vec()
            }
            _ => return Ok(None),
        };
        Ok(Some(result))
    }

    pub(crate) fn xattr_apply(&mut self, r: &Request, u: &str) -> Result<Option<Vec<u8>>> {
        if !matches!(r.method.as_str(), "setXAttr" | "removeXAttr") {
            return Ok(None);
        }
        require(
            !self.safe,
            "org.apache.hadoop.hdfs.server.namenode.SafeModeException",
            "safe mode",
        )?;
        let (src, attr, flags) = if r.method == "setXAttr" {
            let query = read::decode::<SetXAttrRequestProto>(r)?;
            (query.src, query.x_attr, Some(query.flag.unwrap_or(0)))
        } else {
            let query = read::decode::<RemoveXAttrRequestProto>(r)?;
            (query.src, query.x_attr, None)
        };
        let attr = attr.ok_or_else(|| RpcError::new(INVALID, "xattr is required"))?;
        let name = key(&attr, u)?;
        let p = path(&src)?;
        self.traverse(&p, u)?;
        let inode = self.inode(&p)?;
        inode.check(u, 2)?;
        require(
            !inode.dir() || inode.mode & 0o1000 == 0 || inode.owner == u || admin(u),
            DENIED,
            "only the owner or administrator may change xattrs on a sticky directory",
        )?;
        let exists = inode.xattrs.contains_key(&name);
        if let Some(flags) = flags {
            require(
                (1..=3).contains(&flags),
                INVALID,
                "xattr flags must contain CREATE, REPLACE or both",
            )?;
            require(
                !exists || flags & 2 != 0,
                IO,
                "xattr already exists; REPLACE is required",
            )?;
            require(
                exists || flags & 1 != 0,
                IO,
                "xattr does not exist; CREATE is required",
            )?;
            let value = attr.value.unwrap_or_default();
            require(
                name.len().saturating_add(value.len()) <= MAX_XATTR_SIZE,
                INVALID,
                "xattr name and value exceed 16KiB",
            )?;
            require(
                exists || inode.xattrs.len() < MAX_XATTRS,
                IO,
                "inode has reached the 32 xattr limit",
            )?;
            self.files
                .get_mut(&p)
                .expect("checked inode")
                .xattrs
                .insert(name, value);
            Ok(Some(SetXAttrResponseProto {}.encode_to_vec()))
        } else {
            require(exists, IO, "xattr does not exist")?;
            self.files
                .get_mut(&p)
                .expect("checked inode")
                .xattrs
                .remove(&name);
            Ok(Some(RemoveXAttrResponseProto {}.encode_to_vec()))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn request(method: &str, message: impl Message) -> Request {
        Request {
            protocol: CLIENT_PROTOCOL.into(),
            protocol_version: 1,
            method: method.into(),
            user: Some("alice".into()),
            real_user: None,
            client_id: vec![1; 16],
            call_id: 0,
            retry_count: -1,
            message: message.encode_to_vec(),
        }
    }
    fn attr(namespace: i32, name: &str, value: Option<Vec<u8>>) -> XAttrProto {
        XAttrProto {
            namespace,
            name: name.into(),
            value,
        }
    }
    fn set(
        ns: &mut Namespace,
        user: &str,
        namespace: i32,
        name: &str,
        value: Vec<u8>,
        flag: u32,
    ) -> Result<Option<Vec<u8>>> {
        ns.xattr_apply(
            &request(
                "setXAttr",
                SetXAttrRequestProto {
                    src: "/f".into(),
                    x_attr: Some(attr(namespace, name, Some(value))),
                    flag: Some(flag),
                },
            ),
            user,
        )
    }
    fn fresh() -> Namespace {
        let mut ns = Namespace::fresh();
        ns.files.insert("/f".into(), Inode::new(1, "alice", 0o700));
        ns
    }

    #[test]
    fn flags_binary_values_visibility_and_serialization() {
        let mut ns = fresh();
        set(&mut ns, "alice", 0, "binary", vec![0, 255, 1], 1).unwrap();
        assert!(set(&mut ns, "alice", 0, "binary", vec![2], 1).is_err());
        assert!(set(&mut ns, "alice", 0, "missing", vec![], 2).is_err());
        set(&mut ns, "alice", 0, "binary", vec![3], 2).unwrap();
        set(&mut ns, "hdfs", 1, "secret", vec![4], 3).unwrap();
        let query = request(
            "getXAttrs",
            GetXAttrsRequestProto {
                src: "/f".into(),
                x_attrs: vec![],
            },
        );
        let bytes = ns.xattr_query(&query, "alice").unwrap().unwrap();
        let got = GetXAttrsResponseProto::decode(bytes.as_slice()).unwrap();
        assert_eq!(got.x_attrs.len(), 1);
        assert_eq!(got.x_attrs[0].value, Some(vec![3]));
        let bytes = ns.xattr_query(&query, "hdfs").unwrap().unwrap();
        assert_eq!(
            GetXAttrsResponseProto::decode(bytes.as_slice())
                .unwrap()
                .x_attrs
                .len(),
            2
        );
        let query = request(
            "getXAttrs",
            GetXAttrsRequestProto {
                src: "/f".into(),
                x_attrs: vec![attr(1, "secret", None)],
            },
        );
        assert!(ns.xattr_query(&query, "alice").is_err());
        let query = request("listXAttrs", ListXAttrsRequestProto { src: "/f".into() });
        let bytes = ns.xattr_query(&query, "alice").unwrap().unwrap();
        assert!(
            ListXAttrsResponseProto::decode(bytes.as_slice())
                .unwrap()
                .x_attrs[0]
                .value
                .is_none()
        );
        let saved = serde_json::to_vec(&ns).unwrap();
        let mut loaded: Namespace = serde_json::from_slice(&saved).unwrap();
        assert_eq!(
            loaded.inode("/f").unwrap().xattrs["trusted.secret"],
            vec![4]
        );
        let remove = request(
            "removeXAttr",
            RemoveXAttrRequestProto {
                src: "/f".into(),
                x_attr: Some(attr(0, "binary", None)),
            },
        );
        loaded.xattr_apply(&remove, "alice").unwrap();
        assert!(loaded.xattr_apply(&remove, "alice").is_err());
        let mut old = serde_json::to_value(&ns).unwrap();
        old["files"]["/f"].as_object_mut().unwrap().remove("xattrs");
        let migrated: Namespace = serde_json::from_value(old).unwrap();
        assert!(migrated.inode("/f").unwrap().xattrs.is_empty());
    }

    #[test]
    fn permissions_sticky_safemode_and_namespace_rejections() {
        let mut ns = fresh();
        assert!(set(&mut ns, "bob", 0, "x", vec![], 3).is_err());
        assert!(
            ns.xattr_query(
                &request(
                    "getXAttrs",
                    GetXAttrsRequestProto {
                        src: "/f".into(),
                        x_attrs: vec![]
                    }
                ),
                "bob"
            )
            .is_err()
        );
        assert!(set(&mut ns, "alice", 1, "x", vec![], 3).is_err());
        for namespace in [2, 3, 4, 99] {
            assert!(set(&mut ns, "hdfs", namespace, "x", vec![], 3).is_err());
        }
        ns.files.get_mut("/f").unwrap().mode = 0o1777;
        assert!(set(&mut ns, "bob", 0, "x", vec![], 3).is_err());
        set(&mut ns, "alice", 0, "x", vec![], 3).unwrap();
        ns.safe = true;
        assert!(set(&mut ns, "hdfs", 0, "x", vec![1], 3).is_err());
        assert!(
            ns.xattr_apply(&request("unrelated", SetXAttrResponseProto {}), "alice")
                .unwrap()
                .is_none()
        );
        assert!(ns.inode("/f").unwrap().xattrs["user.x"].is_empty());
    }

    #[test]
    fn size_and_count_limits_do_not_mutate_on_failure() {
        let mut ns = fresh();
        assert!(set(&mut ns, "alice", 0, "", vec![], 3).is_err());
        assert!(set(&mut ns, "alice", 0, "x", vec![0; MAX_XATTR_SIZE], 3).is_err());
        assert!(set(&mut ns, "alice", 0, "x", vec![], 0).is_err());
        for n in 0..MAX_XATTRS {
            set(&mut ns, "alice", 0, &format!("x{n}"), vec![], 1).unwrap();
        }
        assert!(set(&mut ns, "alice", 0, "overflow", vec![], 3).is_err());
        set(&mut ns, "alice", 0, "x0", vec![9], 2).unwrap();
        assert_eq!(ns.inode("/f").unwrap().xattrs.len(), MAX_XATTRS);
    }

    #[test]
    fn sdk_tcp_permissions_and_database_reopen() {
        let root = std::env::temp_dir().join(format!("nn-xattr-{}-{}", std::process::id(), now()));
        let target = "127.0.0.1:9866".parse().unwrap();
        let nn = Arc::new(NameNode::open(&root, vec![target]).unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = nn.clone();
        let worker = thread::spawn(move || {
            for _ in 0..2 {
                let (stream, _) = listener.accept().unwrap();
                hadoop_ipc::serve_connection(stream, &ServerConfig::default(), |r| {
                    server.handle(r)
                })
                .unwrap();
            }
        });
        let mut client = hadoop_client::HdfsClient::connect(addr, "hdfs").unwrap();
        client.mkdirs("/x", true).unwrap();
        client.chown("/x", Some("alice".into()), None).unwrap();
        client
            .set_xattr("/x", "trusted.secret", &[255, 0], 3)
            .unwrap();
        drop(client);
        let mut client = hadoop_client::HdfsClient::connect(addr, "alice").unwrap();
        client
            .set_xattr("/x", "user.value", &[0, 1, 255], 1)
            .unwrap();
        assert_eq!(client.get_xattrs("/x", &[]).unwrap().len(), 1);
        assert_eq!(client.list_xattrs("/x").unwrap(), ["user.value"]);
        assert!(client.get_xattrs("/x", &["trusted.secret"]).is_err());
        assert!(client.set_xattr("/x", "user.value", &[], 1).is_err());
        assert_eq!(
            client.get_xattrs("/x", &["user.value"]).unwrap()["user.value"],
            [0, 1, 255]
        );
        drop(client);
        worker.join().unwrap();
        drop(nn);
        let reopened = NameNode::open(&root, vec![target]).unwrap();
        let state = reopened.state.lock().unwrap();
        assert_eq!(
            state.inode("/x").unwrap().xattrs["trusted.secret"],
            [255, 0]
        );
        assert_eq!(state.inode("/x").unwrap().xattrs["user.value"], [0, 1, 255]);
        drop(state);
        drop(reopened);
        std::fs::remove_dir_all(root).unwrap();
    }
}
