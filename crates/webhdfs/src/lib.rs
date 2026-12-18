//! WebHDFS gateway for isolated networks. SIMPLE user names are not authentication.
pub mod security;
use axum::{
    Router,
    body::to_bytes,
    extract::{Request, State},
    http::{HeaderMap, HeaderValue, Method, StatusCode, Uri, header},
    response::{IntoResponse, Response},
};
use hadoop_client::{HdfsClient, WriteOptions};
use hadoop_protocol::*;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    hash::{BuildHasher, RandomState},
    io::{self, Write},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::Semaphore;

type Params = HashMap<String, String>;
type Result<T> = std::result::Result<T, HttpError>;

#[derive(Clone, Debug)]
pub struct Config {
    pub delegation: Option<Arc<Mutex<hadoop_ipc::delegation::TokenStore>>>,
    pub audit: Arc<dyn security::AuditSink>,
    pub rate_limit: security::RateLimitPolicy,
    pub backend_rotating_tls:
        std::collections::BTreeMap<String, hadoop_ipc::rotation::ReloadableClientIdentity>,
    pub backend_rotating_transfer_tls:
        std::collections::BTreeMap<String, hadoop_ipc::rotation::ReloadableClientIdentity>,
    /// Secure mode requires a native mTLS listener and a certificate for every
    /// permitted backend principal. Missing identity never falls back to SIMPLE.
    pub require_authenticated: bool,
    pub backend_tls: std::collections::BTreeMap<String, hadoop_ipc::tls::ClientIdentity>,
    pub backend_transfer_tls: std::collections::BTreeMap<String, hadoop_ipc::tls::ClientIdentity>,
    pub namenode: String,
    pub default_user: String,
    pub max_payload_bytes: usize,
    pub max_inflight: usize,
    pub max_listing_entries: usize,
    /// Optional externally reachable origin such as `http://localhost:9870`.
    pub public_url: Option<String>,
    pub redirect_lifetime: Duration,
    pub body_timeout: Duration,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            delegation: None,
            audit: Arc::new(security::StderrAudit),
            rate_limit: Default::default(),
            backend_rotating_tls: Default::default(),
            backend_rotating_transfer_tls: Default::default(),
            require_authenticated: false,
            backend_tls: Default::default(),
            backend_transfer_tls: Default::default(),
            namenode: "127.0.0.1:9000".into(),
            default_user: "hdfs".into(),
            max_payload_bytes: 64 * 1024 * 1024,
            max_inflight: 8,
            max_listing_entries: 10_000,
            public_url: None,
            redirect_lifetime: Duration::from_secs(60),
            body_timeout: Duration::from_secs(30),
        }
    }
}

#[derive(Clone)]
struct AuthenticatedPrincipal(String);
#[derive(Clone)]
struct AuthenticationEpoch(hadoop_ipc::rotation::ReloadableServerIdentity, u64);
#[derive(Clone)]
struct PeerAddress(std::net::SocketAddr);

/// Serve native mutual TLS, deriving the principal from verified certificates.
/// This function rejects a legacy router configuration rather than downgrading.
pub async fn serve_tls(
    listener: tokio::net::TcpListener,
    config: Config,
    identity: hadoop_ipc::tls::ServerIdentity,
) -> io::Result<()> {
    serve_rotating_tls(
        listener,
        config,
        hadoop_ipc::rotation::ReloadableServerIdentity::new(identity),
    )
    .await
}
pub async fn serve_rotating_tls(
    listener: tokio::net::TcpListener,
    config: Config,
    identities: hadoop_ipc::rotation::ReloadableServerIdentity,
) -> io::Result<()> {
    if !config.require_authenticated
        || (config.backend_tls.is_empty() && config.backend_rotating_tls.is_empty())
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "TLS requires authenticated mode and backend certificate identities",
        ));
    }
    if config
        .public_url
        .as_ref()
        .is_some_and(|url| !url.starts_with("https://"))
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "TLS public URL must use https",
        ));
    }
    let connections = Arc::new(Semaphore::new(config.max_inflight.max(1)));
    let router = router(config);
    loop {
        let (socket, peer) = listener.accept().await?;
        let Ok(permit) = connections.clone().try_acquire_owned() else {
            drop(socket);
            continue;
        };
        let (generation, identity) = identities
            .snapshot()
            .map_err(|e| io::Error::other(e.to_string()))?;
        let acceptor = tokio_rustls::TlsAcceptor::from(identity.rustls_config());
        let epoch = AuthenticationEpoch(identities.clone(), generation);
        let router = router.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let Ok(Ok(stream)) =
                tokio::time::timeout(Duration::from_secs(30), acceptor.accept(socket)).await
            else {
                return;
            };
            let Ok(principal) = identity.peer_principal(stream.get_ref().1.peer_certificates())
            else {
                return;
            };
            let service = hyper_util::service::TowerToHyperService::new(
                router
                    .layer(axum::Extension(AuthenticatedPrincipal(principal)))
                    .layer(axum::Extension(epoch))
                    .layer(axum::Extension(PeerAddress(peer))),
            );
            let mut builder =
                hyper_util::server::conn::auto::Builder::new(hyper_util::rt::TokioExecutor::new());
            builder
                .http1()
                .timer(hyper_util::rt::TokioTimer::new())
                .header_read_timeout(Duration::from_secs(30))
                .keep_alive(false);
            let _ = builder
                .serve_connection(hyper_util::rt::TokioIo::new(stream), service)
                .await;
        });
    }
}
struct Ticket {
    path: String,
    params: Params,
    expires: Instant,
}
struct Gateway {
    config: Config,
    slots: Arc<Semaphore>,
    tickets: Mutex<HashMap<String, Ticket>>,
    random: RandomState,
    sequence: AtomicU64,
    limiter: security::Limiter,
}

/// Construct an HTTP router. Bind the listener explicitly to control exposure.
pub fn router(config: Config) -> Router {
    let gateway = Arc::new(Gateway {
        limiter: security::Limiter::new(config.rate_limit.clone()),
        slots: Arc::new(Semaphore::new(config.max_inflight.max(1))),
        config,
        tickets: Mutex::new(HashMap::new()),
        random: RandomState::new(),
        sequence: AtomicU64::new(0),
    });
    Router::new().fallback(handle).with_state(gateway)
}

#[derive(Debug)]
pub struct HttpError {
    pub status: StatusCode,
    pub class: String,
    pub message: String,
}
impl HttpError {
    fn new(status: StatusCode, class: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            status,
            class: class.into(),
            message: message.into(),
        }
    }
    fn bad(message: impl Into<String>) -> Self {
        Self::new(
            StatusCode::BAD_REQUEST,
            "java.lang.IllegalArgumentException",
            message,
        )
    }
    fn internal(message: impl Into<String>) -> Self {
        Self::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "java.io.IOException",
            message,
        )
    }
    fn limit(message: impl Into<String>) -> Self {
        Self::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "java.io.IOException",
            message,
        )
    }
}
impl IntoResponse for HttpError {
    fn into_response(self) -> Response {
        let short = self.class.rsplit('.').next().unwrap_or(&self.class);
        (self.status, axum::Json(json!({"RemoteException":{"exception":short,"javaClassName":self.class,"message":self.message}}))).into_response()
    }
}
impl From<hadoop_client::Error> for HttpError {
    fn from(error: hadoop_client::Error) -> Self {
        use hadoop_client::Error as E;
        match error {
            E::NotFound(path) => {
                Self::new(StatusCode::NOT_FOUND, "java.io.FileNotFoundException", path)
            }
            E::Ipc(hadoop_ipc::Error::Remote(e)) => {
                let status = if e.class_name.ends_with("FileNotFoundException") {
                    StatusCode::NOT_FOUND
                } else if e.class_name.ends_with("IllegalArgumentException")
                    || e.class_name.ends_with("UnsupportedOperationException")
                {
                    StatusCode::BAD_REQUEST
                } else if e.class_name.ends_with("AccessControlException")
                    || e.class_name.ends_with("FileAlreadyExistsException")
                    || e.class_name.ends_with("IOException")
                    || matches!(
                        e.class_name.rsplit('.').next(),
                        Some(
                            "PathIsNotEmptyDirectoryException"
                                | "ParentNotDirectoryException"
                                | "NSQuotaExceededException"
                                | "DSQuotaExceededException"
                                | "SafeModeException"
                                | "LeaseExpiredException"
                                | "SnapshotException"
                        )
                    )
                {
                    StatusCode::FORBIDDEN
                } else {
                    StatusCode::INTERNAL_SERVER_ERROR
                };
                Self::new(status, e.class_name, e.message)
            }
            E::Invalid(message) => Self::bad(message),
            E::Ipc(hadoop_ipc::Error::Io(e)) => Self::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "java.net.ConnectException",
                e.to_string(),
            ),
            e => Self::internal(e.to_string()),
        }
    }
}

async fn handle(State(gateway): State<Arc<Gateway>>, request: Request) -> Response {
    let started = Instant::now();
    let principal = request
        .extensions()
        .get::<AuthenticatedPrincipal>()
        .map(|p| p.0.clone());
    let peer = request
        .extensions()
        .get::<PeerAddress>()
        .map(|p| p.0.ip().to_string());
    let operation = request
        .uri()
        .query()
        .and_then(|q| serde_urlencoded::from_str::<Params>(q).ok())
        .and_then(|p| p.get("op").cloned())
        .filter(|s| s.len() <= 64 && s.bytes().all(|b| b.is_ascii_alphabetic()))
        .map(|s| s.to_ascii_uppercase());
    let seq = gateway.sequence.fetch_add(1, Ordering::Relaxed);
    let mut event = security::AuditEvent {
        request_id: format!("{:016x}-{seq}", gateway.random.hash_one(seq)),
        phase: "admit",
        timestamp_ms: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64,
        principal: principal.clone(),
        peer: peer.clone(),
        method: request.method().to_string(),
        path: request.uri().path().chars().take(2048).collect(),
        operation,
        status: None,
        elapsed_ms: 0,
    };
    let epoch_valid = request
        .extensions()
        .get::<AuthenticationEpoch>()
        .is_none_or(|epoch| epoch.0.generation().ok() == Some(epoch.1));
    let admitted = gateway.limiter.admit(format!(
        "{}@{}",
        principal.as_deref().unwrap_or("unauthenticated"),
        peer.as_deref().unwrap_or("unknown")
    ));
    let mut response = if !epoch_valid {
        HttpError::new(
            StatusCode::UNAUTHORIZED,
            "org.apache.hadoop.security.AccessControlException",
            "TLS identity rotated; reconnect required",
        )
        .into_response()
    } else if !admitted {
        let mut response = HttpError::new(
            StatusCode::TOO_MANY_REQUESTS,
            "java.io.IOException",
            "request rate limit exceeded",
        )
        .into_response();
        response
            .headers_mut()
            .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
        response
    } else if audit(&gateway, event.clone()).await.is_err() {
        HttpError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "java.io.IOException",
            "audit unavailable",
        )
        .into_response()
    } else {
        match dispatch(gateway.clone(), request).await {
            Ok(response) => response,
            Err(error) => error.into_response(),
        }
    };
    event.phase = "complete";
    event.status = Some(response.status().as_u16());
    event.elapsed_ms = started.elapsed().as_millis() as u64;
    if audit(&gateway, event).await.is_err() {
        response = HttpError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "java.io.IOException",
            "audit completion unavailable; outcome may have committed",
        )
        .into_response();
    }
    response
}
async fn audit(gateway: &Gateway, event: security::AuditEvent) -> io::Result<()> {
    let sink = gateway.config.audit.clone();
    tokio::task::spawn_blocking(move || sink.record(&event))
        .await
        .map_err(|e| io::Error::other(e.to_string()))?
}
fn parse_uri(uri: &Uri) -> Result<(String, Params)> {
    let path = uri.path().strip_prefix("/webhdfs/v1").ok_or_else(|| {
        HttpError::new(
            StatusCode::NOT_FOUND,
            "java.io.FileNotFoundException",
            "expected /webhdfs/v1/",
        )
    })?;
    if !path.is_empty() && !path.starts_with('/') {
        return Err(HttpError::bad("invalid WebHDFS path"));
    }
    let path = percent_encoding::percent_decode_str(path)
        .decode_utf8()
        .map_err(|_| HttpError::bad("path must be UTF-8"))?
        .into_owned();
    if path.contains('\0') {
        return Err(HttpError::bad("NUL in path"));
    }
    let path = if path.is_empty() { "/".into() } else { path };
    let pairs: Vec<(String, String)> = serde_urlencoded::from_str(uri.query().unwrap_or(""))
        .map_err(|e| HttpError::bad(e.to_string()))?;
    let mut params = Params::new();
    for (key, value) in pairs {
        if params.insert(key, value).is_some() {
            return Err(HttpError::bad("duplicate query parameter"));
        }
    }
    Ok((path, params))
}
fn number<T: std::str::FromStr>(params: &Params, key: &str, default: T) -> Result<T> {
    params.get(key).map_or(Ok(default), |v| {
        v.parse()
            .map_err(|_| HttpError::bad(format!("invalid {key}")))
    })
}
fn boolean(params: &Params, key: &str, default: bool) -> Result<bool> {
    params.get(key).map_or(Ok(default), |v| match v.as_str() {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(HttpError::bad(format!(
            "invalid {key}; expected true/false"
        ))),
    })
}
fn required<'a>(params: &'a Params, key: &str) -> Result<&'a str> {
    params
        .get(key)
        .map(String::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| HttpError::bad(format!("missing {key}")))
}
fn permission(params: &Params, default: u32) -> Result<u32> {
    let value = params.get("permission").map_or(Ok(default), |v| {
        u32::from_str_radix(v, 8).map_err(|_| HttpError::bad("invalid octal permission"))
    })?;
    if value > 0o7777 {
        return Err(HttpError::bad("permission exceeds 07777"));
    }
    Ok(value)
}
fn method_for(op: &str) -> Option<Method> {
    match op {
        "GETDELEGATIONTOKEN" => Some(Method::GET),
        "RENEWDELEGATIONTOKEN" | "CANCELDELEGATIONTOKEN" => Some(Method::PUT),
        "OPEN" | "LISTSTATUS" | "GETFILESTATUS" | "GETCONTENTSUMMARY" => Some(Method::GET),
        "CREATE" | "MKDIRS" | "RENAME" | "SETPERMISSION" | "SETOWNER" | "SETREPLICATION" => {
            Some(Method::PUT)
        }
        "DELETE" => Some(Method::DELETE),
        _ => None,
    }
}
fn redirect(
    gateway: &Gateway,
    path: &str,
    params: &Params,
    uri: &Uri,
    headers: &HeaderMap,
) -> Result<Response> {
    let mut tickets = gateway
        .tickets
        .lock()
        .map_err(|_| HttpError::internal("redirect lock poisoned"))?;
    tickets.retain(|_, ticket| ticket.expires > Instant::now());
    if tickets.len() >= 1024 {
        return Err(HttpError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "java.io.IOException",
            "too many pending redirects",
        ));
    }
    let seed = (
        gateway.sequence.fetch_add(1, Ordering::Relaxed),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos(),
        path,
    );
    let token = format!("{:016x}", gateway.random.hash_one(seed));
    let mut canonical = params.clone();
    canonical.remove("noredirect");
    canonical.remove("gateway_token");
    tickets.insert(
        token.clone(),
        Ticket {
            path: path.into(),
            params: canonical.clone(),
            expires: Instant::now() + gateway.config.redirect_lifetime,
        },
    );
    drop(tickets);
    canonical.insert("gateway_token".into(), token);
    let query =
        serde_urlencoded::to_string(canonical).map_err(|e| HttpError::internal(e.to_string()))?;
    let origin = if let Some(origin) = &gateway.config.public_url {
        origin.trim_end_matches('/').to_owned()
    } else {
        let host = headers
            .get(header::HOST)
            .and_then(|h| h.to_str().ok())
            .ok_or_else(|| HttpError::bad("Host header required"))?;
        let authority: axum::http::uri::Authority = host
            .parse()
            .map_err(|_| HttpError::bad("invalid Host header"))?;
        if authority.as_str().contains('@') {
            return Err(HttpError::bad("invalid Host header"));
        }
        format!(
            "{}://{authority}",
            if gateway.config.require_authenticated {
                "https"
            } else {
                "http"
            }
        )
    };
    let location = format!("{origin}{}?{query}", uri.path());
    if boolean(params, "noredirect", false)? {
        return Ok(axum::Json(json!({"Location":location})).into_response());
    }
    let mut response = StatusCode::TEMPORARY_REDIRECT.into_response();
    response.headers_mut().insert(
        header::LOCATION,
        HeaderValue::from_str(&location)
            .map_err(|_| HttpError::bad("invalid redirect location"))?,
    );
    Ok(response)
}

async fn dispatch(gateway: Arc<Gateway>, request: Request) -> Result<Response> {
    let (path, mut params) = parse_uri(request.uri())?;
    let op = required(&params, "op")?.to_ascii_uppercase();
    let expected =
        method_for(&op).ok_or_else(|| HttpError::bad(format!("unsupported operation: {op}")))?;
    if request.method() != expected {
        let mut response = HttpError::new(
            StatusCode::METHOD_NOT_ALLOWED,
            "java.lang.UnsupportedOperationException",
            format!("{op} requires {expected}"),
        )
        .into_response();
        response.headers_mut().insert(
            header::ALLOW,
            HeaderValue::from_str(expected.as_str())
                .map_err(|e| HttpError::internal(e.to_string()))?,
        );
        return Ok(response);
    }
    if params.contains_key("doas") {
        return Err(HttpError::bad(
            "proxy users and delegation tokens are unsupported",
        ));
    }
    let user = params
        .get("user.name")
        .cloned()
        .unwrap_or_else(|| gateway.config.default_user.clone());
    let user = if gateway.config.require_authenticated {
        let principal = request
            .extensions()
            .get::<AuthenticatedPrincipal>()
            .ok_or_else(|| {
                HttpError::new(
                    StatusCode::UNAUTHORIZED,
                    "org.apache.hadoop.security.AccessControlException",
                    "mutual TLS certificate required",
                )
            })?;
        if params
            .get("user.name")
            .is_some_and(|user| user != &principal.0)
        {
            return Err(HttpError::new(
                StatusCode::FORBIDDEN,
                "org.apache.hadoop.security.AccessControlException",
                "user.name differs from certificate principal",
            ));
        }
        principal.0.clone()
    } else {
        user
    };
    if params.contains_key("delegation") || op.ends_with("DELEGATIONTOKEN") {
        if !gateway.config.require_authenticated {
            return Err(HttpError::new(
                StatusCode::UNAUTHORIZED,
                "org.apache.hadoop.security.AccessControlException",
                "delegation requires mutual TLS",
            ));
        }
        let store = gateway
            .config
            .delegation
            .clone()
            .ok_or_else(|| HttpError::bad("delegation service not configured"))?;
        if !gateway.config.backend_tls.contains_key(&user)
            && !gateway.config.backend_rotating_tls.contains_key(&user)
        {
            return Err(HttpError::new(
                StatusCode::FORBIDDEN,
                "org.apache.hadoop.security.AccessControlException",
                "no backend identity for delegation principal",
            ));
        }
        if let Some(value) = params.get("delegation") {
            let token = hadoop_ipc::delegation::decode_url(value).map_err(|_| {
                HttpError::new(
                    StatusCode::FORBIDDEN,
                    "org.apache.hadoop.security.AccessControlException",
                    "delegation capability denied",
                )
            })?;
            store
                .lock()
                .map_err(|_| HttpError::internal("delegation lock poisoned"))?
                .authenticate(&token, &user)
                .map_err(|_| {
                    HttpError::new(
                        StatusCode::FORBIDDEN,
                        "org.apache.hadoop.security.AccessControlException",
                        "delegation capability denied",
                    )
                })?;
        }
        if op.ends_with("DELEGATIONTOKEN") {
            let op = op.clone();
            let params = params.clone();
            let actor = user.clone();
            return tokio::task::spawn_blocking(move||{
                let mut store=store.lock().map_err(|_|HttpError::internal("delegation lock poisoned"))?;
                let denied=|_:hadoop_ipc::Error|HttpError::new(StatusCode::FORBIDDEN,"org.apache.hadoop.security.AccessControlException","delegation capability denied");
                match op.as_str(){
                    "GETDELEGATIONTOKEN"=>{let renewer=params.get("renewer").map(String::as_str).unwrap_or(&actor);let token=store.issue(&actor,renewer).map_err(denied)?;Ok(axum::Json(json!({"Token":{"urlString":hadoop_ipc::delegation::encode_url(&token)}})).into_response())},
                    "RENEWDELEGATIONTOKEN"=>{let token=hadoop_ipc::delegation::decode_url(required(&params,"token")?).map_err(denied)?;let expiry=store.renew(&token,&actor).map_err(denied)?;Ok(axum::Json(json!({"long":expiry})).into_response())},
                    "CANCELDELEGATIONTOKEN"=>{let token=hadoop_ipc::delegation::decode_url(required(&params,"token")?).map_err(denied)?;store.cancel(&token,&actor).map_err(denied)?;Ok(axum::Json(json!({})).into_response())},
                    _=>Err(HttpError::bad("unsupported delegation operation")),
                }
            }).await.map_err(|e|HttpError::internal(e.to_string()))?;
        }
    }
    if gateway.config.require_authenticated {
        params.insert("user.name".into(), user.clone());
    }
    if user.is_empty() || user.contains(['/', '\0']) {
        return Err(HttpError::bad("invalid user.name"));
    }
    if op == "CREATE" || op == "OPEN" {
        if let Some(token) = params.remove("gateway_token") {
            params.remove("noredirect");
            let ticket = gateway
                .tickets
                .lock()
                .map_err(|_| HttpError::internal("redirect lock poisoned"))?
                .remove(&token)
                .ok_or_else(|| HttpError::bad("unknown or already used redirect token"))?;
            if ticket.expires <= Instant::now() || ticket.path != path || ticket.params != params {
                return Err(HttpError::bad("redirect expired or parameters changed"));
            }
        } else {
            return redirect(&gateway, &path, &params, request.uri(), request.headers());
        }
    }
    let permit = gateway.slots.clone().try_acquire_owned().map_err(|_| {
        HttpError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "java.io.IOException",
            "gateway concurrency limit reached",
        )
    })?;
    let body = if op == "CREATE" {
        tokio::time::timeout(
            gateway.config.body_timeout,
            to_bytes(request.into_body(), gateway.config.max_payload_bytes),
        )
        .await
        .map_err(|_| {
            HttpError::new(
                StatusCode::REQUEST_TIMEOUT,
                "java.io.IOException",
                "upload body timed out",
            )
        })?
        .map_err(|error| {
            use std::error::Error;
            if error
                .source()
                .is_some_and(|source| source.is::<http_body_util::LengthLimitError>())
            {
                HttpError::limit("upload exceeds configured limit")
            } else {
                HttpError::bad(format!("incomplete request body: {error}"))
            }
        })?
        .to_vec()
    } else {
        Vec::new()
    };
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let mut client = if gateway.config.require_authenticated {
            let rotating = gateway
                .config
                .backend_rotating_tls
                .get(&user)
                .map(|store| store.snapshot())
                .transpose()
                .map_err(|e| HttpError::internal(e.to_string()))?;
            let identity = rotating
                .as_ref()
                .map(|(_, identity)| identity.as_ref())
                .or_else(|| gateway.config.backend_tls.get(&user))
                .ok_or_else(|| {
                    HttpError::new(
                        StatusCode::FORBIDDEN,
                        "org.apache.hadoop.security.AccessControlException",
                        "no backend certificate for principal",
                    )
                })?;
            let mut client = HdfsClient::connect_tls(&gateway.config.namenode, &user, identity)?;
            let rotating_transfer = gateway
                .config
                .backend_rotating_transfer_tls
                .get(&user)
                .map(|store| store.snapshot())
                .transpose()
                .map_err(|e| HttpError::internal(e.to_string()))?;
            if let Some(transfer) = rotating_transfer
                .as_ref()
                .map(|(_, identity)| identity.as_ref())
                .or_else(|| gateway.config.backend_transfer_tls.get(&user))
            {
                client.set_transfer_tls(transfer.clone());
            }
            client
        } else {
            HdfsClient::connect(&gateway.config.namenode, user)?
        };
        execute(&mut client, &gateway.config, &path, &op, &params, body)
    })
    .await
    .map_err(|e| HttpError::internal(e.to_string()))?
}

fn status_json(s: &HdfsFileStatusProto, suffix: &str) -> Value {
    json!({"accessTime":s.access_time,"blockSize":s.blocksize.unwrap_or(0),"childrenNum":s.children_num.unwrap_or(0),"fileId":s.file_id.unwrap_or(0),"group":s.group,"length":s.length,"modificationTime":s.modification_time,"owner":s.owner,"pathSuffix":suffix,"permission":format!("{:o}",s.permission.perm),"replication":s.block_replication.unwrap_or(0),"storagePolicy":s.storage_policy.unwrap_or(0),"type":match s.file_type {1=>"DIRECTORY",3=>"SYMLINK",_=>"FILE"}})
}
fn json_response(value: Value, limit: usize) -> Result<Response> {
    let body = serde_json::to_vec(&value).map_err(|e| HttpError::internal(e.to_string()))?;
    if body.len() > limit {
        return Err(HttpError::limit(
            "metadata response exceeds configured limit",
        ));
    }
    Ok(([(header::CONTENT_TYPE, "application/json")], body).into_response())
}
fn execute(
    client: &mut HdfsClient,
    config: &Config,
    path: &str,
    op: &str,
    params: &Params,
    body: Vec<u8>,
) -> Result<Response> {
    let value = match op {
        "CREATE" => {
            let options = WriteOptions {
                overwrite: boolean(params, "overwrite", false)?,
                permission: permission(params, 0o644)?,
                block_size: number(params, "blocksize", hadoop_client::DEFAULT_BLOCK_SIZE)?,
                replication: number(params, "replication", 3)?,
                ..Default::default()
            };
            client.put(path, &mut body.as_slice(), &options)?;
            return Ok(StatusCode::CREATED.into_response());
        }
        "OPEN" => {
            let stat = client.stat(path)?;
            if stat.file_type != 2 {
                return Err(HttpError::new(
                    StatusCode::FORBIDDEN,
                    "java.io.IOException",
                    "OPEN requires a regular file",
                ));
            }
            let offset = number(params, "offset", 0u64)?;
            if offset > stat.length {
                return Err(HttpError::bad("offset exceeds file length"));
            }
            let length = number(params, "length", stat.length - offset)?.min(stat.length - offset);
            if length > config.max_payload_bytes as u64 {
                return Err(HttpError::limit(
                    "download exceeds configured limit; request offset/length ranges",
                ));
            }
            let mut writer = LimitedBuffer {
                data: Vec::new(),
                limit: config.max_payload_bytes,
            };
            client.get_range(path, offset, length, &mut writer)?;
            return Ok((
                [(header::CONTENT_TYPE, "application/octet-stream")],
                writer.data,
            )
                .into_response());
        }
        "MKDIRS" => {
            let r: MkdirsResponseProto = client.rpc(
                "mkdirs",
                &MkdirsRequestProto {
                    src: path.into(),
                    masked: FsPermissionProto {
                        perm: permission(params, 0o755)?,
                    },
                    create_parent: true,
                    unmasked: None,
                },
            )?;
            json!({"boolean":r.result})
        }
        "GETFILESTATUS" => json!({"FileStatus":status_json(&client.stat(path)?,"")}),
        "LISTSTATUS" => {
            let mut after = vec![];
            let mut statuses = Vec::new();
            loop {
                let r: GetListingResponseProto = client.rpc(
                    "getListing",
                    &GetListingRequestProto {
                        src: path.into(),
                        start_after: after.clone(),
                        need_location: false,
                    },
                )?;
                let page = r.dir_list.ok_or_else(|| {
                    HttpError::new(StatusCode::NOT_FOUND, "java.io.FileNotFoundException", path)
                })?;
                if statuses.len().saturating_add(page.partial_listing.len())
                    > config.max_listing_entries
                {
                    return Err(HttpError::limit("listing exceeds configured entry limit"));
                }
                let next = page.partial_listing.last().map(|s| s.path.clone());
                for s in page.partial_listing {
                    let suffix = String::from_utf8_lossy(&s.path);
                    statuses.push(status_json(&s, &suffix));
                }
                if page.remaining_entries == 0 {
                    break;
                }
                after = next
                    .filter(|next| *next > after)
                    .ok_or_else(|| HttpError::internal("listing continuation did not advance"))?;
            }
            json!({"FileStatuses":{"FileStatus":statuses}})
        }
        "DELETE" => json!({"boolean":client.remove(path,boolean(params,"recursive",false)?)?}),
        "RENAME" => {
            let r: RenameResponseProto = client.rpc(
                "rename",
                &RenameRequestProto {
                    src: path.into(),
                    dst: required(params, "destination")?.into(),
                },
            )?;
            json!({"boolean":r.result})
        }
        "GETCONTENTSUMMARY" => {
            let r: GetContentSummaryResponseProto = client.rpc(
                "getContentSummary",
                &GetContentSummaryRequestProto { path: path.into() },
            )?;
            let s = r.summary;
            json!({"ContentSummary":{"directoryCount":s.directory_count,"fileCount":s.file_count,"length":s.length,"quota":s.quota as i64,"spaceConsumed":s.space_consumed,"spaceQuota":s.space_quota as i64,"erasureCodingPolicy":s.erasure_coding_policy.unwrap_or_else(||"Replicated".into())}})
        }
        "SETPERMISSION" => {
            client.chmod(path, permission(params, 0o755)?)?;
            return Ok(StatusCode::OK.into_response());
        }
        "SETOWNER" => {
            client.chown(
                path,
                params.get("owner").cloned(),
                params.get("group").cloned(),
            )?;
            return Ok(StatusCode::OK.into_response());
        }
        "SETREPLICATION" => {
            json!({"boolean":client.set_replication(path,number(params,"replication",3)?)?})
        }
        _ => return Err(HttpError::bad("unsupported operation")),
    };
    json_response(value, config.max_payload_bytes)
}
struct LimitedBuffer {
    data: Vec<u8>,
    limit: usize,
}
impl Write for LimitedBuffer {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        if data.len() > self.limit.saturating_sub(self.data.len()) {
            return Err(io::Error::other("download exceeds configured limit"));
        }
        self.data.extend_from_slice(data);
        Ok(data.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
