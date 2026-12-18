//! Native Hadoop IPC version 9, protobuf RPC and SIMPLE authentication.
//!
//! Payloads exposed to applications exclude the protobuf length delimiter.
//! SIMPLE carries a claimed user name and provides no authentication or encryption.
pub mod delegation;
pub mod rotation;
pub mod sasl;
pub mod tls;
use prost::Message;
use std::fmt;
use std::io::{self, Read, Write};
use std::net::{TcpListener, TcpStream, ToSocketAddrs};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub const IPC_VERSION: u8 = 9;
pub const CONNECTION_CONTEXT_CALL_ID: i32 = -3;
pub const PING_CALL_ID: i32 = -4;

/// Protobuf definitions from Hadoop's RpcHeader, IpcConnectionContext and ProtobufRpcEngine.
pub mod proto {
    #[derive(Clone, PartialEq, prost::Message)]
    pub struct RpcRequestHeader {
        #[prost(int32, optional, tag = "1")]
        pub rpc_kind: Option<i32>,
        #[prost(int32, optional, tag = "2")]
        pub rpc_op: Option<i32>,
        #[prost(sint32, required, tag = "3")]
        pub call_id: i32,
        #[prost(bytes = "vec", required, tag = "4")]
        pub client_id: Vec<u8>,
        #[prost(sint32, optional, tag = "5")]
        pub retry_count: Option<i32>,
    }
    #[derive(Clone, PartialEq, prost::Message)]
    pub struct RpcResponseHeader {
        #[prost(uint32, required, tag = "1")]
        pub call_id: u32,
        #[prost(int32, required, tag = "2")]
        pub status: i32,
        #[prost(uint32, optional, tag = "3")]
        pub server_ipc_version_num: Option<u32>,
        #[prost(string, optional, tag = "4")]
        pub exception_class_name: Option<String>,
        #[prost(string, optional, tag = "5")]
        pub error_msg: Option<String>,
        #[prost(int32, optional, tag = "6")]
        pub error_detail: Option<i32>,
        #[prost(bytes = "vec", optional, tag = "7")]
        pub client_id: Option<Vec<u8>>,
        #[prost(sint32, optional, tag = "8")]
        pub retry_count: Option<i32>,
    }
    #[derive(Clone, PartialEq, prost::Message)]
    pub struct UserInformation {
        #[prost(string, optional, tag = "1")]
        pub effective_user: Option<String>,
        #[prost(string, optional, tag = "2")]
        pub real_user: Option<String>,
    }
    #[derive(Clone, PartialEq, prost::Message)]
    pub struct ConnectionContext {
        #[prost(message, optional, tag = "2")]
        pub user_info: Option<UserInformation>,
        #[prost(string, optional, tag = "3")]
        pub protocol: Option<String>,
    }
    #[derive(Clone, PartialEq, prost::Message)]
    pub struct RequestHeader {
        #[prost(string, required, tag = "1")]
        pub method_name: String,
        #[prost(string, required, tag = "2")]
        pub declaring_class_protocol_name: String,
        #[prost(uint64, required, tag = "3")]
        pub client_protocol_version: u64,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum ErrorCode {
    Application = 1,
    NoSuchMethod = 2,
    NoSuchProtocol = 3,
    RpcServer = 4,
    SerializingResponse = 5,
    RpcVersionMismatch = 6,
    FatalUnknown = 10,
    UnsupportedSerialization = 11,
    InvalidRpcHeader = 12,
    DeserializingRequest = 13,
    VersionMismatch = 14,
    Unauthorized = 15,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RpcError {
    pub class_name: String,
    pub message: String,
    pub code: ErrorCode,
    pub fatal: bool,
}
impl RpcError {
    pub fn new(class_name: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            class_name: class_name.into(),
            message: message.into(),
            code: ErrorCode::Application,
            fatal: false,
        }
    }
    pub fn no_such_method(method: &str) -> Self {
        Self {
            code: ErrorCode::NoSuchMethod,
            ..Self::new("org.apache.hadoop.ipc.RpcNoSuchMethodException", method)
        }
    }
}
impl fmt::Display for RpcError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.class_name, self.message)
    }
}
impl std::error::Error for RpcError {}

#[derive(Debug)]
pub enum Error {
    Io(io::Error),
    Protocol(String),
    Remote(RpcError),
    FrameTooLarge { size: usize, limit: usize },
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => e.fmt(f),
            Self::Protocol(e) => write!(f, "IPC protocol: {e}"),
            Self::Remote(e) => e.fmt(f),
            Self::FrameTooLarge { size, limit } => {
                write!(f, "IPC frame {size} exceeds limit {limit}")
            }
        }
    }
}
impl std::error::Error for Error {}
impl From<io::Error> for Error {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}
impl From<prost::DecodeError> for Error {
    fn from(e: prost::DecodeError) -> Self {
        Self::Protocol(e.to_string())
    }
}

#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub max_frame_len: usize,
    pub max_requests_per_connection: usize,
    pub read_timeout: Option<Duration>,
    pub write_timeout: Option<Duration>,
}
impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            max_frame_len: 64 * 1024 * 1024,
            max_requests_per_connection: 100_000,
            read_timeout: Some(Duration::from_secs(60)),
            write_timeout: Some(Duration::from_secs(60)),
        }
    }
}
pub type ClientConfig = ServerConfig;

#[derive(Debug, Clone)]
pub struct Request {
    pub protocol: String,
    pub protocol_version: u64,
    pub method: String,
    pub user: Option<String>,
    pub real_user: Option<String>,
    pub client_id: Vec<u8>,
    pub call_id: i32,
    pub retry_count: i32,
    pub message: Vec<u8>,
}

fn invalid(s: impl Into<String>) -> Error {
    Error::Protocol(s.into())
}
fn take_delimited<'a>(input: &mut &'a [u8]) -> Result<&'a [u8], Error> {
    let n = prost::decode_length_delimiter(&mut *input)?;
    if n > input.len() {
        return Err(invalid("truncated delimited protobuf"));
    }
    let (body, rest) = input.split_at(n);
    *input = rest;
    Ok(body)
}
fn decode<M: Message + Default>(input: &mut &[u8]) -> Result<M, Error> {
    Ok(M::decode(take_delimited(input)?)?)
}
fn append_bytes(body: &[u8], out: &mut Vec<u8>) {
    prost::encode_length_delimiter(body.len(), out).expect("Vec has capacity");
    out.extend_from_slice(body);
}
fn append<M: Message>(message: &M, out: &mut Vec<u8>) {
    append_bytes(&message.encode_to_vec(), out);
}
fn read_frame(stream: &mut (impl Read + Write), max: usize) -> Result<Option<Vec<u8>>, Error> {
    let mut len = [0; 4];
    match stream.read(&mut len[..1])? {
        0 => return Ok(None),
        1 => (),
        _ => unreachable!(),
    }
    stream.read_exact(&mut len[1..])?;
    let n = i32::from_be_bytes(len);
    if n < 0 {
        return Err(invalid("negative frame length"));
    }
    let n = n as usize;
    if n > max {
        return Err(Error::FrameTooLarge {
            size: n,
            limit: max,
        });
    }
    let mut data = vec![0; n];
    stream.read_exact(&mut data)?;
    Ok(Some(data))
}
fn write_frame(stream: &mut (impl Read + Write), body: &[u8], max: usize) -> Result<(), Error> {
    if body.len() > max || body.len() > i32::MAX as usize {
        return Err(Error::FrameTooLarge {
            size: body.len(),
            limit: max.min(i32::MAX as usize),
        });
    }
    stream.write_all(&(body.len() as i32).to_be_bytes())?;
    stream.write_all(body)?;
    Ok(())
}
fn configure(stream: &TcpStream, config: &ServerConfig) -> Result<(), Error> {
    stream.set_read_timeout(config.read_timeout)?;
    stream.set_write_timeout(config.write_timeout)?;
    stream.set_nodelay(true)?;
    Ok(())
}
/// Bound each numeric-address connection attempt by write_timeout (at most 60s).
/// DNS resolution remains the platform ToSocketAddrs resolver.
fn connect_socket(addr: impl ToSocketAddrs, config: &ClientConfig) -> Result<TcpStream, Error> {
    let timeout = config
        .write_timeout
        .unwrap_or(Duration::from_secs(60))
        .min(Duration::from_secs(60));
    let mut last = None;
    for address in addr.to_socket_addrs()?.take(16) {
        match TcpStream::connect_timeout(&address, timeout) {
            Ok(stream) => return Ok(stream),
            Err(error) => last = Some(error),
        }
    }
    Err(last
        .unwrap_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "no destination address"))
        .into())
}
fn response(
    stream: &mut (impl Read + Write),
    header: &proto::RpcRequestHeader,
    result: Result<Vec<u8>, RpcError>,
    max: usize,
) -> Result<bool, Error> {
    let mut h = proto::RpcResponseHeader {
        call_id: header.call_id as u32,
        status: 0,
        server_ipc_version_num: Some(9),
        exception_class_name: None,
        error_msg: None,
        error_detail: None,
        client_id: Some(header.client_id.clone()),
        retry_count: header.retry_count,
    };
    let mut payload = None;
    match result {
        Ok(body) => payload = Some(body),
        Err(e) => {
            h.status = if e.fatal { 2 } else { 1 };
            h.exception_class_name = Some(e.class_name);
            h.error_msg = Some(e.message);
            h.error_detail = Some(e.code as i32);
        }
    }
    let mut frame = Vec::new();
    append(&h, &mut frame);
    if let Some(body) = payload {
        append_bytes(&body, &mut frame);
    }
    write_frame(stream, &frame, max)?;
    Ok(h.status == 2)
}

/// Serve one connection. Each callback returns a raw serialized protobuf message.
/// Frames are processed in order; the caller chooses threading and listener lifetime.
pub fn serve_connection<F>(
    stream: TcpStream,
    config: &ServerConfig,
    handler: F,
) -> Result<(), Error>
where
    F: FnMut(Request) -> Result<Vec<u8>, RpcError>,
{
    configure(&stream, config)?;
    serve_transport(stream, config, None, handler)
}
fn serve_transport<F>(
    mut stream: impl Read + Write,
    config: &ServerConfig,
    principal: Option<&str>,
    mut handler: F,
) -> Result<(), Error>
where
    F: FnMut(Request) -> Result<Vec<u8>, RpcError>,
{
    let mut preamble = [0; 7];
    stream.read_exact(&mut preamble)?;
    if &preamble[..4] != b"hrpc" {
        return Err(invalid("invalid hrpc magic"));
    }
    if preamble[4] != 9 || preamble[6] != 0 {
        let code = if preamble[4] != 9 {
            ErrorCode::VersionMismatch
        } else {
            ErrorCode::Unauthorized
        };
        response(
            &mut stream,
            &proto::RpcRequestHeader {
                call_id: -1,
                ..Default::default()
            },
            Err(RpcError {
                class_name: "org.apache.hadoop.ipc.RpcFatalException".into(),
                message: "requires IPC version 9 and SIMPLE authentication".into(),
                code,
                fatal: true,
            }),
            config.max_frame_len,
        )?;
        return Err(invalid("unsupported version or authentication"));
    }
    let mut context: Option<proto::ConnectionContext> = None;
    let mut client_id: Option<Vec<u8>> = None;
    for _ in 0..config.max_requests_per_connection {
        let Some(frame) = read_frame(&mut stream, config.max_frame_len)? else {
            return Ok(());
        };
        let mut input = frame.as_slice();
        let h: proto::RpcRequestHeader = decode(&mut input)?;
        let parsed = (|| -> Result<Option<Request>, Error> {
            if h.rpc_kind != Some(2) || h.rpc_op != Some(0) {
                return Err(invalid("requires protobuf final packet"));
            }
            if !h.client_id.is_empty() && h.client_id.len() != 16 {
                return Err(invalid("client id must contain 16 bytes"));
            }
            if h.call_id == CONNECTION_CONTEXT_CALL_ID {
                if context.is_some() {
                    return Err(invalid("duplicate connection context"));
                }
                let c: proto::ConnectionContext = decode(&mut input)?;
                if !input.is_empty() || c.protocol.as_deref().unwrap_or("").is_empty() {
                    return Err(invalid("invalid connection context"));
                }
                if let Some(principal) = principal {
                    let info = c
                        .user_info
                        .as_ref()
                        .ok_or_else(|| invalid("missing authenticated user"))?;
                    if info.effective_user.as_deref() != Some(principal) || info.real_user.is_some()
                    {
                        return Err(invalid(
                            "SIMPLE user does not match authenticated certificate principal",
                        ));
                    }
                }
                context = Some(c);
                return Ok(None);
            }
            if h.call_id == PING_CALL_ID {
                if !input.is_empty() {
                    return Err(invalid("ping payload"));
                }
                return Ok(None);
            }
            if h.call_id < 0 {
                return Err(invalid("invalid call id"));
            }
            if h.retry_count.is_some_and(|count| count < -1) {
                return Err(invalid("invalid retry count"));
            }
            let c = context
                .as_ref()
                .ok_or_else(|| invalid("missing connection context"))?;
            if h.client_id.len() != 16 {
                return Err(invalid("missing client id"));
            }
            if client_id.as_ref().is_some_and(|id| *id != h.client_id) {
                return Err(invalid("client id changed on connection"));
            }
            client_id = Some(h.client_id.clone());
            let method: proto::RequestHeader = decode(&mut input)?;
            let message = take_delimited(&mut input)?.to_vec();
            if !input.is_empty()
                || method.method_name.is_empty()
                || method.declaring_class_protocol_name.is_empty()
            {
                return Err(invalid("invalid protobuf RPC request"));
            }
            let user = c.user_info.as_ref();
            Ok(Some(Request {
                protocol: method.declaring_class_protocol_name,
                protocol_version: method.client_protocol_version,
                method: method.method_name,
                user: user.and_then(|u| u.effective_user.clone()),
                real_user: user.and_then(|u| u.real_user.clone()),
                client_id: h.client_id.clone(),
                call_id: h.call_id,
                retry_count: h.retry_count.unwrap_or(-1),
                message,
            }))
        })();
        match parsed {
            Ok(None) => continue,
            Ok(Some(request)) => {
                if response(&mut stream, &h, handler(request), config.max_frame_len)? {
                    return Ok(());
                }
            }
            Err(e) => {
                response(
                    &mut stream,
                    &h,
                    Err(RpcError {
                        class_name: "org.apache.hadoop.ipc.RpcFatalException".into(),
                        message: e.to_string(),
                        code: ErrorCode::InvalidRpcHeader,
                        fatal: true,
                    }),
                    config.max_frame_len,
                )?;
                return Err(e);
            }
        }
    }
    Err(invalid("connection request limit reached"))
}

/// Synchronous convenience accept loop. Use `serve_connection` for custom concurrency.
pub fn serve_listener<F>(
    listener: TcpListener,
    config: &ServerConfig,
    mut handler: F,
) -> Result<(), Error>
where
    F: FnMut(Request) -> Result<Vec<u8>, RpcError>,
{
    for stream in listener.incoming() {
        serve_connection(stream?, config, &mut handler)?;
    }
    Ok(())
}

pub struct Client {
    stream: Box<dyn tls::Transport>,
    config: ClientConfig,
    protocol: String,
    protocol_version: u64,
    client_id: Vec<u8>,
    next_call_id: i32,
}
impl Drop for Client {
    fn drop(&mut self) {
        let _ = self.stream.shutdown();
    }
}
impl Client {
    pub fn connect(
        addr: impl ToSocketAddrs,
        protocol: impl Into<String>,
        user: impl Into<String>,
        config: ClientConfig,
    ) -> Result<Self, Error> {
        Self::from_stream(connect_socket(addr, &config)?, protocol, user, config)
    }
    pub fn from_stream(
        stream: TcpStream,
        protocol: impl Into<String>,
        user: impl Into<String>,
        config: ClientConfig,
    ) -> Result<Self, Error> {
        configure(&stream, &config)?;
        Self::from_transport(Box::new(stream), protocol.into(), user.into(), config)
    }
    fn from_transport(
        stream: Box<dyn tls::Transport>,
        protocol: String,
        user: String,
        config: ClientConfig,
    ) -> Result<Self, Error> {
        Self::from_authenticated_transport(stream, protocol, user, config, true)
    }
    fn from_authenticated_transport(
        mut stream: Box<dyn tls::Transport>,
        protocol: String,
        user: String,
        config: ClientConfig,
        write_preamble: bool,
    ) -> Result<Self, Error> {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        static PROCESS_PREFIX: OnceLock<[u8; 8]> = OnceLock::new();
        let prefix = PROCESS_PREFIX.get_or_init(|| {
            let timestamp = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos() as u64;
            (timestamp ^ (u64::from(std::process::id()) << 32)).to_be_bytes()
        });
        let mut client_id = prefix.to_vec();
        client_id.extend_from_slice(&COUNTER.fetch_add(1, Ordering::Relaxed).to_be_bytes());
        if write_preamble {
            stream.write_all(b"hrpc\x09\x00\x00")?;
        }
        let h = proto::RpcRequestHeader {
            rpc_kind: Some(2),
            rpc_op: Some(0),
            call_id: CONNECTION_CONTEXT_CALL_ID,
            client_id: client_id.clone(),
            retry_count: Some(-1),
        };
        let c = proto::ConnectionContext {
            protocol: Some(protocol.clone()),
            user_info: Some(proto::UserInformation {
                effective_user: Some(user),
                real_user: None,
            }),
        };
        let mut frame = Vec::new();
        append(&h, &mut frame);
        append(&c, &mut frame);
        write_frame(&mut stream, &frame, config.max_frame_len)?;
        Ok(Self {
            stream,
            config,
            protocol,
            protocol_version: 1,
            client_id,
            next_call_id: 0,
        })
    }
    pub fn client_id(&self) -> &[u8] {
        &self.client_id
    }
    pub fn set_protocol_version(&mut self, version: u64) {
        self.protocol_version = version;
    }
    pub fn call(&mut self, method: &str, message: &[u8]) -> Result<Vec<u8>, Error> {
        let id = self.next_call_id;
        self.next_call_id = self
            .next_call_id
            .checked_add(1)
            .ok_or_else(|| invalid("call id exhausted"))?;
        self.call_with_retry(id, -1, method, message)
    }
    /// Caller controls retry identity. Retrying mutations requires a server retry cache.
    pub fn call_with_retry(
        &mut self,
        call_id: i32,
        retry_count: i32,
        method: &str,
        message: &[u8],
    ) -> Result<Vec<u8>, Error> {
        if call_id < 0 || retry_count < -1 {
            return Err(invalid("invalid call id or retry count"));
        }
        let h = proto::RpcRequestHeader {
            rpc_kind: Some(2),
            rpc_op: Some(0),
            call_id,
            client_id: self.client_id.clone(),
            retry_count: Some(retry_count),
        };
        let r = proto::RequestHeader {
            method_name: method.into(),
            declaring_class_protocol_name: self.protocol.clone(),
            client_protocol_version: self.protocol_version,
        };
        let mut frame = Vec::new();
        append(&h, &mut frame);
        append(&r, &mut frame);
        append_bytes(message, &mut frame);
        write_frame(&mut self.stream, &frame, self.config.max_frame_len)?;
        let frame = read_frame(&mut self.stream, self.config.max_frame_len)?
            .ok_or_else(|| invalid("server closed before response"))?;
        let mut input = frame.as_slice();
        let h: proto::RpcResponseHeader = decode(&mut input)?;
        if h.call_id != call_id as u32 && h.status != 2 {
            return Err(invalid("response call id mismatch"));
        }
        if h.client_id
            .as_ref()
            .is_some_and(|id| !id.is_empty() && *id != self.client_id)
        {
            return Err(invalid("response client id mismatch"));
        }
        if h.retry_count.is_some_and(|count| count != retry_count) {
            return Err(invalid("response retry count mismatch"));
        }
        if h.status != 0 {
            if h.status != 1 && h.status != 2 {
                return Err(invalid("unknown response status"));
            }
            return Err(Error::Remote(RpcError {
                class_name: h.exception_class_name.unwrap_or_default(),
                message: h.error_msg.unwrap_or_default(),
                code: error_code(h.error_detail.unwrap_or(1)),
                fatal: h.status == 2,
            }));
        }
        let result = take_delimited(&mut input)?.to_vec();
        if !input.is_empty() {
            return Err(invalid("trailing response bytes"));
        }
        Ok(result)
    }
}
fn error_code(value: i32) -> ErrorCode {
    match value {
        2 => ErrorCode::NoSuchMethod,
        3 => ErrorCode::NoSuchProtocol,
        4 => ErrorCode::RpcServer,
        5 => ErrorCode::SerializingResponse,
        6 => ErrorCode::RpcVersionMismatch,
        10 => ErrorCode::FatalUnknown,
        11 => ErrorCode::UnsupportedSerialization,
        12 => ErrorCode::InvalidRpcHeader,
        13 => ErrorCode::DeserializingRequest,
        14 => ErrorCode::VersionMismatch,
        15 => ErrorCode::Unauthorized,
        _ => ErrorCode::Application,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    fn pair() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let server = listener.accept().unwrap().0;
        (client, server)
    }

    #[test]
    fn hadoop_header_golden_wire() {
        // Hadoop proto2 uses sint32 for callId/retryCount; negative ids are zigzag.
        let h = proto::RpcRequestHeader {
            rpc_kind: Some(2),
            rpc_op: Some(0),
            call_id: -3,
            client_id: vec![],
            retry_count: Some(-1),
        };
        assert_eq!(h.encode_to_vec(), [8, 2, 16, 0, 24, 5, 34, 0, 40, 1]);
        let h = proto::RpcResponseHeader {
            call_id: 7,
            status: 0,
            server_ipc_version_num: None,
            exception_class_name: None,
            error_msg: None,
            error_detail: None,
            client_id: None,
            retry_count: Some(-1),
        };
        assert_eq!(h.encode_to_vec(), [8, 7, 16, 0, 64, 1]);
    }

    #[test]
    fn independent_java_style_packet_and_response() {
        let (mut client, server) = pair();
        let worker = thread::spawn(move || {
            serve_connection(server, &ServerConfig::default(), |r| {
                assert_eq!(r.protocol, "p");
                assert_eq!(r.method, "m");
                assert_eq!(r.user.as_deref(), Some("u"));
                assert_eq!(r.client_id, [0x11; 16]);
                assert_eq!(r.call_id, 7);
                assert_eq!(r.retry_count, -1);
                assert_eq!(r.message, [8, 42]);
                Ok(vec![8, 43])
            })
        });
        client.write_all(b"hrpc\x09\x00\x00").unwrap();
        // Header: context call=-3, empty client id, retry=-1. User=u, protocol=p.
        let context = [
            10, 8, 2, 16, 0, 24, 5, 34, 0, 40, 1, 8, 18, 3, 10, 1, b'u', 26, 1, b'p',
        ];
        write_frame(&mut client, &context, 1024).unwrap();
        let mut request = vec![26, 8, 2, 16, 0, 24, 14, 34, 16];
        request.extend_from_slice(&[0x11; 16]);
        request.extend_from_slice(&[40, 1, 8, 10, 1, b'm', 18, 1, b'p', 24, 1, 2, 8, 42]);
        write_frame(&mut client, &request, 1024).unwrap();
        let response = read_frame(&mut client, 1024).unwrap().unwrap();
        let mut expected = vec![26, 8, 7, 16, 0, 24, 9, 58, 16];
        expected.extend_from_slice(&[0x11; 16]);
        expected.extend_from_slice(&[64, 1, 2, 8, 43]);
        assert_eq!(response, expected);
        drop(client);
        worker.join().unwrap().unwrap();
    }

    #[test]
    fn native_client_reuses_connection_after_application_error() {
        let (client, server) = pair();
        let worker = thread::spawn(move || {
            serve_connection(server, &ServerConfig::default(), |r| {
                if r.method == "missing" {
                    return Err(RpcError::no_such_method(&r.method));
                }
                assert_eq!(r.retry_count, 2);
                assert_eq!(r.call_id, 44);
                Ok(r.message)
            })
        });
        let mut client =
            Client::from_stream(client, "p", "alice", ClientConfig::default()).unwrap();
        let error = client.call("missing", &[]).unwrap_err();
        assert!(matches!(
            error,
            Error::Remote(RpcError {
                code: ErrorCode::NoSuchMethod,
                fatal: false,
                ..
            })
        ));
        assert_eq!(
            client.call_with_retry(44, 2, "echo", &[10, 1, 65]).unwrap(),
            [10, 1, 65]
        );
        drop(client);
        worker.join().unwrap().unwrap();
    }

    #[test]
    fn rejects_oversized_frame_before_allocation() {
        let (mut client, server) = pair();
        let worker = thread::spawn(move || {
            serve_connection(
                server,
                &ServerConfig {
                    max_frame_len: 32,
                    ..Default::default()
                },
                |_| unreachable!(),
            )
        });
        client
            .write_all(b"hrpc\x09\x00\x00\x7f\xff\xff\xff")
            .unwrap();
        assert!(matches!(
            worker.join().unwrap(),
            Err(Error::FrameTooLarge {
                size: 2_147_483_647,
                limit: 32
            })
        ));
    }

    #[test]
    fn rejects_sasl_and_reports_fatal() {
        let (mut client, server) = pair();
        let worker = thread::spawn(move || {
            serve_connection(server, &ServerConfig::default(), |_| unreachable!())
        });
        client.write_all(b"hrpc\x09\x00\xdf").unwrap();
        let frame = read_frame(&mut client, 4096).unwrap().unwrap();
        let h: proto::RpcResponseHeader = decode(&mut frame.as_slice()).unwrap();
        assert_eq!(h.status, 2);
        assert_eq!(h.error_detail, Some(15));
        assert!(worker.join().unwrap().is_err());
    }

    #[test]
    fn truncated_delimited_and_overflow_varints_are_errors() {
        assert!(take_delimited(&mut &[5, 1, 2][..]).is_err());
        assert!(take_delimited(&mut &[255; 11][..]).is_err());
        assert_eq!(take_delimited(&mut &[0][..]).unwrap(), []);
    }

    #[test]
    fn request_limit_terminates_idle_reuse() {
        let (client, server) = pair();
        let worker = thread::spawn(move || {
            serve_connection(
                server,
                &ServerConfig {
                    max_requests_per_connection: 2,
                    ..Default::default()
                },
                |r| Ok(r.message),
            )
        });
        let mut client =
            Client::from_stream(client, "p", "alice", ClientConfig::default()).unwrap();
        assert_eq!(client.call("echo", &[]).unwrap(), []);
        assert!(worker.join().unwrap().is_err());
        assert!(client.call("echo", &[]).is_err());
    }
}
