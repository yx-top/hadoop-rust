//! Actual Hadoop IPC SASL negotiation framing with mature rsasl SCRAM-SHA-256.
//! This native extension REQUIRES mTLS and authenticates a second credential.
//! Hadoop Java 3.5.0 supports TOKEN/DIGEST-MD5 or KERBEROS/GSSAPI, not SCRAM:
//! it must reject this offer. This is NOT a GSSAPI/Kerberos implementation.
use crate::tls::{ClientIdentity, ServerIdentity, Transport};
use crate::{
    Client, ClientConfig, Error, Request, RpcError, ServerConfig, append, configure, decode,
    invalid, proto, read_frame, serve_transport, write_frame,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use prost::Message;
use rsasl::{
    callback::{Context, Request as SaslRequest, SessionCallback, SessionData},
    mechanisms::scram::{self, properties::ScramStoredPassword},
    mechname::Mechname,
    prelude::{SASLClient, SASLConfig, SASLServer, SessionError},
    property::{AuthId, AuthzId},
    validate::{Validate, Validation, ValidationError},
};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    io::{Cursor, Read, Write},
    net::{TcpStream, ToSocketAddrs},
    sync::Arc,
};
const CALL: i32 = -33;
const LIMIT: usize = 65536;
const MECH: &str = "SCRAM-SHA-256";
const MIN_ITERATIONS: u32 = 100_000;
const MAX_ITERATIONS: u32 = 2_000_000;
/// Validate before rsasl performs PBKDF2. Its upstream SCRAM client accepts any
/// nonzero u32 work factor; network read timeouts cannot bound that CPU work.
fn validate_server_first(token: &[u8]) -> Result<(), Error> {
    if token.len() > 4096 {
        return Err(invalid("SCRAM server challenge exceeds policy"));
    }
    let text = std::str::from_utf8(token).map_err(|_| invalid("invalid SCRAM server challenge"))?;
    let fields: Vec<_> = text.split(',').collect();
    if fields.len() != 3 {
        return Err(invalid("invalid SCRAM server challenge attributes"));
    }
    let nonce = fields[0]
        .strip_prefix("r=")
        .ok_or_else(|| invalid("invalid SCRAM nonce attribute"))?;
    let salt = fields[1]
        .strip_prefix("s=")
        .ok_or_else(|| invalid("invalid SCRAM salt attribute"))?;
    let iterations = fields[2]
        .strip_prefix("i=")
        .ok_or_else(|| invalid("invalid SCRAM iteration attribute"))?;
    if nonce.is_empty()
        || nonce.len() > 1024
        || !nonce.bytes().all(|b| b.is_ascii_graphic() && b != b',')
    {
        return Err(invalid("SCRAM nonce exceeds policy"));
    }
    if salt.len() > 88 {
        return Err(invalid("SCRAM salt exceeds policy"));
    }
    let salt = STANDARD
        .decode(salt)
        .map_err(|_| invalid("invalid SCRAM salt"))?;
    if !(16..=64).contains(&salt.len()) {
        return Err(invalid("SCRAM salt exceeds policy"));
    }
    if iterations.is_empty()
        || iterations.len() > 7
        || !iterations.bytes().all(|b| b.is_ascii_digit())
        || iterations.starts_with('0')
    {
        return Err(invalid("invalid SCRAM work factor"));
    }
    let iterations: u32 = iterations
        .parse()
        .map_err(|_| invalid("invalid SCRAM work factor"))?;
    if !(MIN_ITERATIONS..=MAX_ITERATIONS).contains(&iterations) {
        return Err(invalid("SCRAM work factor exceeds policy"));
    }
    Ok(())
}
#[derive(Clone, PartialEq, Message)]
pub struct SaslAuth {
    #[prost(string, required, tag = "1")]
    pub method: String,
    #[prost(string, required, tag = "2")]
    pub mechanism: String,
    #[prost(string, optional, tag = "3")]
    pub protocol: Option<String>,
    #[prost(string, optional, tag = "4")]
    pub server_id: Option<String>,
    #[prost(bytes = "vec", optional, tag = "5")]
    pub challenge: Option<Vec<u8>>,
}
#[derive(Clone, PartialEq, Message)]
pub struct SaslMessage {
    #[prost(uint32, optional, tag = "1")]
    pub version: Option<u32>,
    #[prost(int32, required, tag = "2")]
    pub state: i32,
    #[prost(bytes = "vec", optional, tag = "3")]
    pub token: Option<Vec<u8>>,
    #[prost(message, repeated, tag = "4")]
    pub auths: Vec<SaslAuth>,
}
#[derive(Clone)]
pub struct ScramVerifier {
    iterations: u32,
    salt: Vec<u8>,
    stored: [u8; 32],
    server: [u8; 32],
}
impl std::fmt::Debug for ScramVerifier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ScramVerifier([redacted])")
    }
}
impl ScramVerifier {
    /// Binary verifier database record. Protect it like a password database:
    /// possession permits offline guessing. This contains no plaintext password.
    pub fn export(&self) -> Vec<u8> {
        let mut out = b"SCRAM256\x01".to_vec();
        out.extend_from_slice(&self.iterations.to_be_bytes());
        out.extend_from_slice(&self.salt);
        out.extend_from_slice(&self.stored);
        out.extend_from_slice(&self.server);
        out
    }
    pub fn import(record: &[u8]) -> Result<Self, Error> {
        if record.len() != 93 || !record.starts_with(b"SCRAM256\x01") {
            return Err(invalid("invalid SCRAM verifier record"));
        }
        let iterations = u32::from_be_bytes(record[9..13].try_into().expect("four bytes"));
        if !(MIN_ITERATIONS..=MAX_ITERATIONS).contains(&iterations) {
            return Err(invalid("invalid SCRAM work factor"));
        }
        Ok(Self {
            iterations,
            salt: record[13..29].to_vec(),
            stored: record[29..61].try_into().expect("32 bytes"),
            server: record[61..93].try_into().expect("32 bytes"),
        })
    }
    /// Registration-time derivation. Persist the verifier securely; do not retain
    /// plaintext passwords. A random 128-bit salt and PBKDF2 work factor are used.
    pub fn from_password(password: &[u8], iterations: u32) -> Result<Self, Error> {
        if password.len() < 16
            || password.len() > 4096
            || !(MIN_ITERATIONS..=MAX_ITERATIONS).contains(&iterations)
        {
            return Err(invalid("invalid SCRAM credential policy"));
        }
        let mut salt = vec![0; 16];
        getrandom::fill(&mut salt).map_err(|_| invalid("OS randomness unavailable"))?;
        let mut salted = sha2::digest::Output::<Sha256>::default();
        scram::tools::hash_password::<Sha256>(password, iterations, &salt, &mut salted);
        let (client, server) = scram::tools::derive_keys::<Sha256>(&salted);
        Ok(Self {
            iterations,
            salt,
            stored: Sha256::digest(client).into(),
            server: server.into(),
        })
    }
}
#[derive(Clone, Debug)]
pub struct ScramServer {
    users: Arc<BTreeMap<String, ScramVerifier>>,
}
impl ScramServer {
    pub fn new(users: BTreeMap<String, ScramVerifier>) -> Result<Self, Error> {
        if users.is_empty()
            || users.len() > 100_000
            || users
                .keys()
                .any(|u| u.is_empty() || u.len() > 256 || u.chars().any(char::is_control))
        {
            return Err(invalid("invalid SCRAM user database"));
        }
        Ok(Self {
            users: Arc::new(users),
        })
    }
}
struct Verified;
impl Validation for Verified {
    type Value = Option<String>;
}
struct Callback {
    server: ScramServer,
    principal: String,
}
impl SessionCallback for Callback {
    fn callback(
        &self,
        _: &SessionData,
        context: &Context,
        request: &mut SaslRequest,
    ) -> Result<(), SessionError> {
        if context.get_ref::<AuthId>() == Some(self.principal.as_str())
            && let Some(v) = self.server.users.get(&self.principal)
        {
            request.satisfy::<ScramStoredPassword>(&ScramStoredPassword::new(
                v.iterations,
                &v.salt,
                &v.stored,
                &v.server,
            ))?;
        }
        Ok(())
    }
    fn validate(
        &self,
        _: &SessionData,
        context: &Context,
        validation: &mut Validate<'_>,
    ) -> Result<(), ValidationError> {
        let auth = context.get_ref::<AuthId>();
        let authz = context.get_ref::<AuthzId>();
        validation.finalize::<Verified>(
            (auth == Some(self.principal.as_str())
                && authz.is_none_or(|value| Some(value) == auth))
            .then(|| self.principal.clone()),
        );
        Ok(())
    }
}
fn auth() -> SaslAuth {
    SaslAuth {
        method: "NATIVE".into(),
        mechanism: MECH.into(),
        protocol: Some("hadoop".into()),
        server_id: Some("native-mtls".into()),
        challenge: None,
    }
}
fn send_request(stream: &mut impl Write, message: SaslMessage) -> Result<(), Error> {
    let mut body = Vec::new();
    append(
        &proto::RpcRequestHeader {
            rpc_kind: Some(2),
            rpc_op: Some(0),
            call_id: CALL,
            client_id: Vec::new(),
            retry_count: Some(-1),
        },
        &mut body,
    );
    append(&message, &mut body);
    write_frame(&mut WriteRead(stream), &body, LIMIT)
}
// write_frame historically takes Read+Write; never read from this adapter.
struct WriteRead<'a, T>(&'a mut T);
impl<T: Write> Write for WriteRead<'_, T> {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.0.write(b)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.0.flush()
    }
}
impl<T> Read for WriteRead<'_, T> {
    fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
        Err(std::io::Error::other("write-only adapter"))
    }
}
fn send_response(stream: &mut (impl Read + Write), message: SaslMessage) -> Result<(), Error> {
    let mut body = Vec::new();
    append(
        &proto::RpcResponseHeader {
            call_id: CALL as u32,
            status: 0,
            ..Default::default()
        },
        &mut body,
    );
    append(&message, &mut body);
    write_frame(stream, &body, LIMIT)
}
fn receive(stream: &mut (impl Read + Write), server: bool) -> Result<SaslMessage, Error> {
    let frame = read_frame(stream, LIMIT)?.ok_or_else(|| invalid("SASL peer disconnected"))?;
    let mut input = frame.as_slice();
    if server {
        let h: proto::RpcRequestHeader = decode(&mut input)?;
        if h.call_id != CALL || h.rpc_kind != Some(2) || h.rpc_op != Some(0) {
            return Err(invalid("invalid SASL RPC header"));
        }
    } else {
        let h: proto::RpcResponseHeader = decode(&mut input)?;
        if h.call_id != CALL as u32 || h.status != 0 {
            return Err(invalid("SASL authentication rejected"));
        }
    }
    let message: SaslMessage = decode(&mut input)?;
    if !input.is_empty() {
        return Err(invalid("trailing SASL bytes"));
    }
    if message.version.is_some_and(|version| version != 1) {
        return Err(invalid("unsupported SASL framing version"));
    }
    Ok(message)
}
struct Prefix<S> {
    prefix: Cursor<[u8; 7]>,
    stream: S,
}
impl<S: Read> Read for Prefix<S> {
    fn read(&mut self, b: &mut [u8]) -> std::io::Result<usize> {
        if self.prefix.position() < 7 {
            self.prefix.read(b)
        } else {
            self.stream.read(b)
        }
    }
}
impl<S: Write> Write for Prefix<S> {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.stream.write(b)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.stream.flush()
    }
}
pub fn serve_tls_scram_connection<F>(
    stream: TcpStream,
    config: &ServerConfig,
    identity: &ServerIdentity,
    server: &ScramServer,
    handler: F,
) -> Result<(), Error>
where
    F: FnMut(Request) -> Result<Vec<u8>, RpcError>,
{
    configure(&stream, config)?;
    let (mut stream, principal) = identity.accept(stream)?;
    let mut preamble = [0; 7];
    stream.read_exact(&mut preamble)?;
    if preamble != *b"hrpc\x09\x00\xdf" {
        return Err(invalid("SASL listener rejects plaintext SIMPLE/downgrade"));
    }
    let negotiate = receive(&mut stream, true)?;
    if negotiate.state != 1 || negotiate.token.is_some() || !negotiate.auths.is_empty() {
        return Err(invalid("SASL NEGOTIATE required"));
    }
    send_response(
        &mut stream,
        SaslMessage {
            state: 1,
            auths: vec![auth()],
            ..Default::default()
        },
    )?;
    let config_sasl = SASLConfig::builder()
        .with_defaults()
        .with_callback(Callback {
            server: server.clone(),
            principal: principal.clone(),
        })
        .map_err(|e| invalid(e.to_string()))?;
    let mechanism = Mechname::parse(MECH.as_bytes()).map_err(|e| invalid(e.to_string()))?;
    let sasl = SASLServer::<Verified>::new(config_sasl);
    let mut session = sasl
        .start_suggested(mechanism)
        .map_err(|e| invalid(e.to_string()))?;
    let mut done = false;
    for step in 0..8 {
        let message = receive(&mut stream, true)?;
        if (step == 0 && (message.state != 2 || message.auths != vec![auth()]))
            || (step > 0 && (message.state != 4 || !message.auths.is_empty()))
        {
            return Err(invalid("invalid SASL state transition"));
        }
        let mut output = Vec::new();
        let state = session
            .step(message.token.as_deref(), &mut output)
            .map_err(|_| invalid("SASL credential rejected"))?;
        if !state.is_running() {
            if session.validation().flatten().as_deref() != Some(&principal) {
                return Err(invalid("SASL identity rejected"));
            }
            done = true;
        }
        send_response(
            &mut stream,
            SaslMessage {
                state: if done { 0 } else { 3 },
                token: Some(output),
                ..Default::default()
            },
        )?;
        if done {
            break;
        }
    }
    if !done {
        return Err(invalid("SASL step limit exceeded"));
    }
    let result = serve_transport(
        Prefix {
            prefix: Cursor::new(*b"hrpc\x09\x00\x00"),
            stream: &mut stream,
        },
        config,
        Some(&principal),
        handler,
    );
    let _ = stream.shutdown();
    result
}
impl Client {
    pub fn connect_tls_scram(
        addr: impl ToSocketAddrs,
        protocol: impl Into<String>,
        user: impl Into<String>,
        password: String,
        config: ClientConfig,
        identity: &ClientIdentity,
    ) -> Result<Self, Error> {
        let user = user.into();
        let socket = crate::connect_socket(addr, &config)?;
        configure(&socket, &config)?;
        let mut stream = identity.connect_stream(socket)?;
        stream.write_all(b"hrpc\x09\x00\xdf")?;
        send_request(
            &mut stream,
            SaslMessage {
                state: 1,
                ..Default::default()
            },
        )?;
        let message = receive(&mut stream, false)?;
        if message.state != 1 || message.auths != vec![auth()] || message.token.is_some() {
            return Err(invalid("unsupported SASL mechanism; downgrade forbidden"));
        }
        let config_sasl = SASLConfig::with_credentials(None, user.clone(), password)
            .map_err(|e| invalid(e.to_string()))?;
        let sasl = SASLClient::new(config_sasl);
        let mechanism = Mechname::parse(MECH.as_bytes()).map_err(|e| invalid(e.to_string()))?;
        let mut session = sasl
            .start_suggested(&[mechanism])
            .map_err(|e| invalid(e.to_string()))?;
        let mut output = Vec::new();
        session
            .step(None, &mut output)
            .map_err(|_| invalid("SASL client start failed"))?;
        send_request(
            &mut stream,
            SaslMessage {
                state: 2,
                token: Some(output),
                auths: vec![auth()],
                ..Default::default()
            },
        )?;
        for step in 0..2 {
            let message = receive(&mut stream, false)?;
            if message.state != if step == 0 { 3 } else { 0 } || !message.auths.is_empty() {
                return Err(invalid("invalid SASL server state"));
            }
            let token = message
                .token
                .as_deref()
                .filter(|value| !value.is_empty())
                .ok_or_else(|| invalid("missing SASL proof token"))?;
            if step == 0 {
                validate_server_first(token)?;
            }
            let mut output = Vec::new();
            let state = session
                .step(Some(token), &mut output)
                .map_err(|_| invalid("SASL server proof rejected"))?;
            if message.state == 0 {
                if state.is_running() || !output.is_empty() {
                    return Err(invalid("premature SASL SUCCESS"));
                }
                return Self::from_authenticated_transport(
                    stream,
                    protocol.into(),
                    user,
                    config,
                    false,
                );
            }
            if !state.is_running() {
                return Err(invalid("premature SASL completion"));
            }
            send_request(
                &mut stream,
                SaslMessage {
                    state: 4,
                    token: Some(output),
                    ..Default::default()
                },
            )?;
        }
        Err(invalid("SASL step limit exceeded"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;
    use std::time::Duration;
    fn malicious_server(challenge: SaslMessage, negotiate_token: bool) -> String {
        let ca = include_bytes!("../tests/fixtures/ca.pem");
        let alice = include_bytes!("../tests/fixtures/alice.pem");
        let server = ServerIdentity::from_pem(
            ca,
            include_bytes!("../tests/fixtures/server.pem"),
            include_bytes!("../tests/fixtures/server.key"),
            BTreeMap::from([(crate::tls::pem_fingerprint(alice).unwrap(), "alice".into())]),
        )
        .unwrap();
        let client = ClientIdentity::from_pem(
            ca,
            alice,
            include_bytes!("../tests/fixtures/alice.key"),
            "localhost",
        )
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let thread = std::thread::spawn(move || {
            let (socket, _) = listener.accept().unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            socket
                .set_write_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let (mut stream, _) = server.accept(socket).unwrap();
            let mut preamble = [0; 7];
            stream.read_exact(&mut preamble).unwrap();
            assert_eq!(&preamble, b"hrpc\x09\x00\xdf");
            assert_eq!(receive(&mut stream, true).unwrap().state, 1);
            send_response(
                &mut stream,
                SaslMessage {
                    state: 1,
                    auths: vec![auth()],
                    token: negotiate_token.then(|| vec![1]),
                    ..Default::default()
                },
            )
            .unwrap();
            if !negotiate_token {
                assert_eq!(receive(&mut stream, true).unwrap().state, 2);
                send_response(&mut stream, challenge).unwrap();
            }
            // No application context or password-derived response may be sent.
            let mut unexpected = [0; 1];
            match stream.read(&mut unexpected) {
                Ok(0) | Err(_) => {}
                Ok(_) => panic!("client sent bytes after rejecting malicious challenge"),
            }
        });
        let error = match Client::connect_tls_scram(
            addr,
            "test",
            "alice",
            "test credential password".into(),
            ClientConfig::default(),
            &client,
        ) {
            Ok(_) => panic!("malicious server authenticated"),
            Err(error) => error.to_string(),
        };
        thread.join().unwrap();
        error
    }
    fn challenge(text: &str) -> SaslMessage {
        SaslMessage {
            state: 3,
            token: Some(text.as_bytes().to_vec()),
            ..Default::default()
        }
    }
    #[test]
    fn hostile_work_factors_are_rejected_on_actual_mtls_client_before_kdf() {
        for iterations in [
            "0",
            "99999",
            "2000001",
            "4294967295",
            "0100000",
            "-1",
            "100000000000000000000",
        ] {
            let error = malicious_server(
                challenge(&format!(
                    "r=servernonce,s=AAAAAAAAAAAAAAAAAAAAAA==,i={iterations}"
                )),
                false,
            );
            assert!(error.contains("work factor"), "{iterations}: {error}");
        }
    }
    #[test]
    fn malformed_and_out_of_order_sasl_server_frames_fail_closed() {
        let mut invalid_version = challenge("r=n,s=AAAAAAAAAAAAAAAAAAAAAA==,i=100000");
        invalid_version.version = Some(2);
        let mut extra_auth = challenge("r=n,s=AAAAAAAAAAAAAAAAAAAAAA==,i=100000");
        extra_auth.auths.push(auth());
        for frame in [
            SaslMessage {
                state: 0,
                token: Some(b"v=forged".to_vec()),
                ..Default::default()
            },
            SaslMessage {
                state: 3,
                ..Default::default()
            },
            invalid_version,
            extra_auth,
            challenge("r=n,s=AA==,i=100000"),
            challenge("r=n,s=AAAAAAAAAAAAAAAAAAAAAA==,i=100000,i=100000"),
            challenge("r=n,s=AAAAAAAAAAAAAAAAAAAAAA==,i=100000,m=extension"),
        ] {
            let error = malicious_server(frame, false);
            assert!(!error.is_empty());
        }
        assert!(malicious_server(challenge("unused"), true).contains("downgrade forbidden"));
    }
    #[test]
    fn policy_accepts_only_bounded_canonical_server_first() {
        for iterations in [MIN_ITERATIONS, MAX_ITERATIONS] {
            assert!(
                validate_server_first(
                    format!("r=nonce,s=AAAAAAAAAAAAAAAAAAAAAA==,i={iterations}").as_bytes()
                )
                .is_ok()
            );
        }
        assert!(
            validate_server_first(
                format!("r={},s=AAAAAAAAAAAAAAAAAAAAAA==,i=100000", "a".repeat(1025)).as_bytes()
            )
            .is_err()
        );
        assert!(validate_server_first(&vec![b'a'; 4097]).is_err());
    }
    #[test]
    fn forged_server_final_proof_never_sends_application_context() {
        let ca = include_bytes!("../tests/fixtures/ca.pem");
        let alice = include_bytes!("../tests/fixtures/alice.pem");
        let server = ServerIdentity::from_pem(
            ca,
            include_bytes!("../tests/fixtures/server.pem"),
            include_bytes!("../tests/fixtures/server.key"),
            BTreeMap::from([(crate::tls::pem_fingerprint(alice).unwrap(), "alice".into())]),
        )
        .unwrap();
        let identity = ClientIdentity::from_pem(
            ca,
            alice,
            include_bytes!("../tests/fixtures/alice.key"),
            "localhost",
        )
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let thread = std::thread::spawn(move || {
            let (socket, _) = listener.accept().unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(20)))
                .unwrap();
            let (mut stream, _) = server.accept(socket).unwrap();
            let mut preamble = [0; 7];
            stream.read_exact(&mut preamble).unwrap();
            receive(&mut stream, true).unwrap();
            send_response(
                &mut stream,
                SaslMessage {
                    state: 1,
                    auths: vec![auth()],
                    ..Default::default()
                },
            )
            .unwrap();
            let initiate = receive(&mut stream, true).unwrap();
            let text = String::from_utf8(initiate.token.unwrap()).unwrap();
            let nonce = text.split(',').find_map(|v| v.strip_prefix("r=")).unwrap();
            send_response(
                &mut stream,
                challenge(&format!(
                    "r={nonce}serverextension,s=AAAAAAAAAAAAAAAAAAAAAA==,i=100000"
                )),
            )
            .unwrap();
            assert_eq!(receive(&mut stream, true).unwrap().state, 4);
            send_response(
                &mut stream,
                SaslMessage {
                    state: 0,
                    token: Some(b"v=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=".to_vec()),
                    ..Default::default()
                },
            )
            .unwrap();
            let mut unexpected = [0; 1];
            match stream.read(&mut unexpected) {
                Ok(0) | Err(_) => {}
                Ok(_) => panic!("application context sent before verified server proof"),
            }
        });
        let error = match Client::connect_tls_scram(
            addr,
            "test",
            "alice",
            "test credential password".into(),
            ClientConfig::default(),
            &identity,
        ) {
            Ok(_) => panic!("forged server proof authenticated"),
            Err(error) => error.to_string(),
        };
        assert!(error.contains("server proof rejected"), "{error}");
        thread.join().unwrap();
    }
}
