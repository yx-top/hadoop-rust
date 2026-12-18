//! Conservative failover: lost mutation responses are never replayed.
use super::*;
pub(crate) struct Failover {
    addresses: Vec<SocketAddr>,
    user: String,
    config: ClientConfig,
    tls: Option<hadoop_ipc::tls::ClientIdentity>,
    current: usize,
    reconnect: bool,
}

fn read_only(method: &str) -> bool {
    matches!(
        method,
        "getFileInfo"
            | "getFileLinkInfo"
            | "getListing"
            | "getBlockLocations"
            | "getContentSummary"
            | "getFsStats"
            | "getAclStatus"
            | "getXAttrs"
            | "listXAttrs"
            | "getServerDefaults"
            | "getPreferredBlockSize"
            | "getEZForPath"
            | "getSnapshottableDirListing"
            | "getSnapshotListing"
            | "checkAccess"
            | "isFileClosed"
    )
}
fn retryable(error: &hadoop_ipc::Error) -> bool {
    matches!(error, hadoop_ipc::Error::Io(_))
        || matches!(error, hadoop_ipc::Error::Protocol(s) if s == "server closed before response")
        || standby(error)
}
fn standby(error: &hadoop_ipc::Error) -> bool {
    matches!(error, hadoop_ipc::Error::Remote(e) if e.class_name.ends_with("StandbyException"))
}
impl Failover {
    fn connect(&self, index: usize) -> std::result::Result<Client, hadoop_ipc::Error> {
        match &self.tls {
            Some(tls) => Client::connect_tls(
                self.addresses[index],
                CLIENT_PROTOCOL,
                &self.user,
                self.config.clone(),
                tls,
            ),
            None => Client::connect(
                self.addresses[index],
                CLIENT_PROTOCOL,
                &self.user,
                self.config.clone(),
            ),
        }
    }
}
impl HdfsClient {
    /// Connect to an explicit ordered NameNode set. Only read RPCs and explicit
    /// StandbyException rejections are automatically replayed on another node.
    pub fn connect_failover(
        addresses: Vec<SocketAddr>,
        user: impl Into<String>,
        config: ClientConfig,
        tls: Option<hadoop_ipc::tls::ClientIdentity>,
    ) -> Result<Self> {
        if addresses.is_empty() || addresses.len() > 32 {
            return Err(invalid("NameNode set must contain 1..32 endpoints"));
        }
        let mut state = Failover {
            addresses,
            user: user.into(),
            config,
            tls,
            current: 0,
            reconnect: false,
        };
        let mut last = None;
        for index in 0..state.addresses.len() {
            match state.connect(index) {
                Ok(rpc) => {
                    state.current = index;
                    let hex: String = rpc.client_id().iter().map(|b| format!("{b:02x}")).collect();
                    return Ok(Self {
                        rpc,
                        client_name: format!("DFSClient_RUST_{hex}"),
                        transfer_tls: state.tls.clone(),
                        failover: Some(state),
                        encryption: None,
                    });
                }
                Err(e) => last = Some(e),
            }
        }
        Err(last.expect("nonempty endpoint set").into())
    }
    pub(crate) fn call_failover(
        &mut self,
        method: &str,
        request: &[u8],
    ) -> std::result::Result<Vec<u8>, hadoop_ipc::Error> {
        let Some(state) = &mut self.failover else {
            return self.rpc.call(method, request);
        };
        if state.reconnect {
            let mut last = None;
            for step in 1..=state.addresses.len() {
                let index = (state.current + step) % state.addresses.len();
                match state.connect(index) {
                    Ok(rpc) => {
                        self.rpc = rpc;
                        state.current = index;
                        state.reconnect = false;
                        break;
                    }
                    Err(e) => last = Some(e),
                }
            }
            if state.reconnect {
                return Err(last.expect("nonempty endpoints"));
            }
        }
        let mut last = match self.rpc.call(method, request) {
            Ok(r) => return Ok(r),
            Err(e) => e,
        };
        if !retryable(&last) {
            return Err(last);
        }
        state.reconnect = true;
        // An I/O error may have followed a committed mutation. Return the error
        // unchanged; reconnect on the caller's next explicit operation.
        if !read_only(method) && !standby(&last) {
            return Err(last);
        }
        for step in 1..=state.addresses.len() {
            let index = (state.current + step) % state.addresses.len();
            let mut rpc = match state.connect(index) {
                Ok(c) => c,
                Err(e) => {
                    last = e;
                    continue;
                }
            };
            match rpc.call(method, request) {
                Ok(response) => {
                    self.rpc = rpc;
                    state.current = index;
                    state.reconnect = false;
                    return Ok(response);
                }
                Err(e) => {
                    let again = retryable(&e) && (read_only(method) || standby(&e));
                    last = e;
                    if !again {
                        return Err(last);
                    }
                }
            }
        }
        Err(last)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        net::{Shutdown, TcpListener},
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };
    fn config() -> ClientConfig {
        ClientConfig {
            read_timeout: Some(Duration::from_secs(2)),
            write_timeout: Some(Duration::from_secs(2)),
            ..Default::default()
        }
    }
    #[test]
    fn dropped_read_response_retries_another_namenode() {
        let a = TcpListener::bind("127.0.0.1:0").unwrap();
        let b = TcpListener::bind("127.0.0.1:0").unwrap();
        let addresses = vec![a.local_addr().unwrap(), b.local_addr().unwrap()];
        let first = std::thread::spawn(move || {
            let (s, _) = a.accept().unwrap();
            let close = s.try_clone().unwrap();
            let _ = hadoop_ipc::serve_connection(s, &config(), |r| {
                assert_eq!(r.method, "getFileInfo");
                close.shutdown(Shutdown::Both).unwrap();
                Ok(vec![])
            });
        });
        let next = std::thread::spawn(move || {
            hadoop_ipc::serve_connection(b.accept().unwrap().0, &config(), |r| {
                assert_eq!(r.method, "getFileInfo");
                Ok(GetFileInfoResponseProto {
                    fs: Some(HdfsFileStatusProto {
                        length: 41,
                        ..Default::default()
                    }),
                }
                .encode_to_vec())
            })
            .unwrap();
        });
        let mut client = HdfsClient::connect_failover(addresses, "alice", config(), None).unwrap();
        assert_eq!(client.stat("/file").unwrap().length, 41);
        drop(client);
        first.join().unwrap();
        next.join().unwrap();
    }
    #[test]
    fn ambiguous_mutation_is_not_replayed_but_next_explicit_read_reconnects() {
        let a = TcpListener::bind("127.0.0.1:0").unwrap();
        let b = TcpListener::bind("127.0.0.1:0").unwrap();
        let addresses = vec![a.local_addr().unwrap(), b.local_addr().unwrap()];
        let count = Arc::new(AtomicUsize::new(0));
        let seen = count.clone();
        let first = std::thread::spawn(move || {
            let (s, _) = a.accept().unwrap();
            let close = s.try_clone().unwrap();
            let _ = hadoop_ipc::serve_connection(s, &config(), |r| {
                assert_eq!(r.method, "mkdirs");
                seen.fetch_add(1, Ordering::Relaxed);
                close.shutdown(Shutdown::Both).unwrap();
                Ok(vec![])
            });
        });
        let next = std::thread::spawn(move || {
            hadoop_ipc::serve_connection(b.accept().unwrap().0, &config(), |r| {
                assert_eq!(
                    r.method, "getFileInfo",
                    "mutation was replayed after an ambiguous response"
                );
                Ok(GetFileInfoResponseProto {
                    fs: Some(HdfsFileStatusProto {
                        length: 7,
                        ..Default::default()
                    }),
                }
                .encode_to_vec())
            })
            .unwrap();
        });
        let mut client = HdfsClient::connect_failover(addresses, "alice", config(), None).unwrap();
        assert!(client.mkdirs("/maybe-created", true).is_err());
        assert_eq!(count.load(Ordering::Relaxed), 1);
        assert_eq!(client.stat("/file").unwrap().length, 7);
        drop(client);
        first.join().unwrap();
        next.join().unwrap();
    }
    #[test]
    fn explicit_standby_rejection_can_retry_mutation_safely() {
        let a = TcpListener::bind("127.0.0.1:0").unwrap();
        let b = TcpListener::bind("127.0.0.1:0").unwrap();
        let addresses = vec![a.local_addr().unwrap(), b.local_addr().unwrap()];
        let first = std::thread::spawn(move || {
            hadoop_ipc::serve_connection(a.accept().unwrap().0, &config(), |_| {
                Err(hadoop_ipc::RpcError::new(
                    "org.apache.hadoop.ipc.StandbyException",
                    "not active",
                ))
            })
            .unwrap();
        });
        let next = std::thread::spawn(move || {
            hadoop_ipc::serve_connection(b.accept().unwrap().0, &config(), |r| {
                assert_eq!(r.method, "mkdirs");
                Ok(MkdirsResponseProto { result: true }.encode_to_vec())
            })
            .unwrap();
        });
        let mut client = HdfsClient::connect_failover(addresses, "alice", config(), None).unwrap();
        client.mkdirs("/safe", true).unwrap();
        drop(client);
        first.join().unwrap();
        next.join().unwrap();
    }
}
