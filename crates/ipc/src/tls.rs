//! Native TLS 1.3 transport. Mutual CA validation and an explicit certificate-to-user
//! allowlist authenticate identity; the Hadoop SIMPLE context must match that user.
//! There is no automatic fallback to plaintext and no Kerberos/SASL interoperability.
use crate::{
    Client, ClientConfig, Error, Request, RpcError, ServerConfig, configure, invalid,
    serve_transport,
};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, pem::PemObject};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    io::{Read, Write},
    net::{TcpStream, ToSocketAddrs},
    path::Path,
    sync::Arc,
};

#[allow(deprecated)]
fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

pub trait Transport: Read + Write + Send {
    fn shutdown(&mut self) -> std::io::Result<()> {
        self.flush()
    }
}
impl Transport for TcpStream {}
impl<T: Transport + ?Sized> Transport for Box<T> {
    fn shutdown(&mut self) -> std::io::Result<()> {
        (**self).shutdown()
    }
}
impl<T: Transport + ?Sized> Transport for &mut T {
    fn shutdown(&mut self) -> std::io::Result<()> {
        (**self).shutdown()
    }
}
impl Transport for rustls::StreamOwned<rustls::ClientConnection, TcpStream> {
    fn shutdown(&mut self) -> std::io::Result<()> {
        self.conn.send_close_notify();
        self.flush()
    }
}
impl Transport for rustls::StreamOwned<rustls::ServerConnection, TcpStream> {
    fn shutdown(&mut self) -> std::io::Result<()> {
        self.conn.send_close_notify();
        self.flush()
    }
}

#[derive(Clone, Debug)]
pub struct ServerIdentity {
    config: Arc<rustls::ServerConfig>,
    principals: Arc<BTreeMap<[u8; 32], String>>,
    material: [u8; 32],
}
#[derive(Clone, Debug)]
pub struct ClientIdentity {
    config: Arc<rustls::ClientConfig>,
    server_name: ServerName<'static>,
    material: [u8; 32],
}
fn certs(pem: &[u8]) -> Result<Vec<CertificateDer<'static>>, Error> {
    let certificates = CertificateDer::pem_slice_iter(pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| invalid(e.to_string()))?;
    if certificates.is_empty() {
        return Err(invalid("empty certificate PEM"));
    }
    Ok(certificates)
}
fn roots(pem: &[u8]) -> Result<rustls::RootCertStore, Error> {
    let mut roots = rustls::RootCertStore::empty();
    for certificate in certs(pem)? {
        roots.add(certificate).map_err(|e| invalid(e.to_string()))?;
    }
    Ok(roots)
}
pub fn certificate_fingerprint(der: &[u8]) -> [u8; 32] {
    Sha256::digest(der).into()
}
pub fn pem_fingerprint(pem: &[u8]) -> Result<[u8; 32], Error> {
    Ok(certificate_fingerprint(certs(pem)?[0].as_ref()))
}
fn material_hash(ca: &[u8], certificate: &[u8], key: &[u8]) -> [u8; 32] {
    let mut hash = Sha256::new();
    for part in [ca, certificate, key] {
        hash.update((part.len() as u64).to_be_bytes());
        hash.update(part);
    }
    hash.finalize().into()
}
impl ServerIdentity {
    pub(crate) fn same_material(&self, other: &Self) -> bool {
        self.material == other.material && self.principals == other.principals
    }
    pub fn rustls_config(&self) -> Arc<rustls::ServerConfig> {
        self.config.clone()
    }
    pub fn peer_principal(
        &self,
        certificates: Option<&[CertificateDer<'_>]>,
    ) -> Result<String, Error> {
        let certificate = certificates
            .and_then(|c| c.first())
            .ok_or_else(|| invalid("client certificate required"))?;
        self.principals
            .get(&certificate_fingerprint(certificate.as_ref()))
            .cloned()
            .ok_or_else(|| invalid("client certificate has no authorized principal"))
    }
    pub fn accept_stream(&self, stream: TcpStream) -> Result<(Box<dyn Transport>, String), Error> {
        let (stream, principal) = self.accept(stream)?;
        Ok((Box::new(stream), principal))
    }
    /// `principals` contains one `SHA256_HEX USER` pair per line; blank lines
    /// and comments starting with # are ignored. Duplicate fingerprints fail closed.
    pub fn from_dir(path: impl AsRef<Path>) -> Result<Self, Error> {
        let path = path.as_ref();
        let mut principals = BTreeMap::new();
        for line in std::fs::read_to_string(path.join("principals"))?.lines() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let parts: Vec<_> = line.split_whitespace().collect();
            if parts.len() != 2 || parts[0].len() != 64 || !parts[0].is_ascii() {
                return Err(invalid("principals requires SHA256_HEX USER"));
            }
            let mut fingerprint = [0; 32];
            for (index, byte) in fingerprint.iter_mut().enumerate() {
                *byte = u8::from_str_radix(&parts[0][index * 2..index * 2 + 2], 16)
                    .map_err(|_| invalid("invalid SHA256 fingerprint"))?;
            }
            if principals
                .insert(fingerprint, parts[1].to_owned())
                .is_some()
            {
                return Err(invalid("duplicate principal fingerprint"));
            }
        }
        Self::from_pem(
            &std::fs::read(path.join("ca.pem"))?,
            &std::fs::read(path.join("cert.pem"))?,
            &std::fs::read(path.join("key.pem"))?,
            principals,
        )
    }
    /// Each trusted leaf certificate is explicitly assigned one principal, including
    /// administrator identities. Trusting a CA alone never grants a user name.
    pub fn from_pem(
        ca: &[u8],
        certificate: &[u8],
        key: &[u8],
        principals: BTreeMap<[u8; 32], String>,
    ) -> Result<Self, Error> {
        if principals.is_empty()
            || principals
                .values()
                .any(|p| p.is_empty() || p.len() > 256 || p.chars().any(char::is_control))
        {
            return Err(invalid("invalid certificate principal allowlist"));
        }
        let provider = provider();
        let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
            Arc::new(roots(ca)?),
            provider.clone(),
        )
        .build()
        .map_err(|e| invalid(e.to_string()))?;
        let config = rustls::ServerConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(|e| invalid(e.to_string()))?
            .with_client_cert_verifier(verifier)
            .with_single_cert(
                certs(certificate)?,
                PrivateKeyDer::from_pem_slice(key).map_err(|e| invalid(e.to_string()))?,
            )
            .map_err(|e| invalid(e.to_string()))?;
        Ok(Self {
            config: Arc::new(config),
            principals: Arc::new(principals),
            material: material_hash(ca, certificate, key),
        })
    }
    pub fn accept(
        &self,
        stream: TcpStream,
    ) -> Result<
        (
            rustls::StreamOwned<rustls::ServerConnection, TcpStream>,
            String,
        ),
        Error,
    > {
        let connection = rustls::ServerConnection::new(self.config.clone())
            .map_err(|e| invalid(e.to_string()))?;
        let mut stream = rustls::StreamOwned::new(connection, stream);
        while stream.conn.is_handshaking() {
            stream.conn.complete_io(&mut stream.sock)?;
        }
        let certificate = stream
            .conn
            .peer_certificates()
            .and_then(|c| c.first())
            .ok_or_else(|| invalid("client certificate required"))?;
        let principal = self
            .principals
            .get(&certificate_fingerprint(certificate.as_ref()))
            .ok_or_else(|| invalid("client certificate has no authorized principal"))?
            .clone();
        Ok((stream, principal))
    }
}
impl ClientIdentity {
    pub(crate) fn same_material(&self, other: &Self) -> bool {
        self.material == other.material && self.server_name == other.server_name
    }
    pub fn with_server_name(&self, server_name: &str) -> Result<Self, Error> {
        Ok(Self {
            config: self.config.clone(),
            material: self.material,
            server_name: ServerName::try_from(server_name.to_owned())
                .map_err(|e| invalid(e.to_string()))?,
        })
    }
    pub fn connect_stream(&self, mut stream: TcpStream) -> Result<Box<dyn Transport>, Error> {
        let mut connection =
            rustls::ClientConnection::new(self.config.clone(), self.server_name.clone())
                .map_err(|e| invalid(e.to_string()))?;
        while connection.is_handshaking() {
            connection.complete_io(&mut stream)?;
        }
        Ok(Box::new(rustls::StreamOwned::new(connection, stream)))
    }
    pub fn from_dir(path: impl AsRef<Path>, server_name: &str) -> Result<Self, Error> {
        let path = path.as_ref();
        Self::from_pem(
            &std::fs::read(path.join("ca.pem"))?,
            &std::fs::read(path.join("cert.pem"))?,
            &std::fs::read(path.join("key.pem"))?,
            server_name,
        )
    }
    pub fn from_pem(
        ca: &[u8],
        certificate: &[u8],
        key: &[u8],
        server_name: impl Into<String>,
    ) -> Result<Self, Error> {
        let config = rustls::ClientConfig::builder_with_provider(provider())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(|e| invalid(e.to_string()))?
            .with_root_certificates(roots(ca)?)
            .with_client_auth_cert(
                certs(certificate)?,
                PrivateKeyDer::from_pem_slice(key).map_err(|e| invalid(e.to_string()))?,
            )
            .map_err(|e| invalid(e.to_string()))?;
        Ok(Self {
            config: Arc::new(config),
            material: material_hash(ca, certificate, key),
            server_name: ServerName::try_from(server_name.into())
                .map_err(|e| invalid(e.to_string()))?,
        })
    }
}
pub fn serve_tls_connection<F>(
    stream: TcpStream,
    config: &ServerConfig,
    identity: &ServerIdentity,
    handler: F,
) -> Result<(), Error>
where
    F: FnMut(Request) -> Result<Vec<u8>, RpcError>,
{
    configure(&stream, config)?;
    let (mut stream, principal) = identity.accept(stream)?;
    let result = serve_transport(&mut stream, config, Some(&principal), handler);
    let _ = stream.shutdown();
    result
}
impl Client {
    pub fn connect_tls(
        addr: impl ToSocketAddrs,
        protocol: impl Into<String>,
        user: impl Into<String>,
        config: ClientConfig,
        identity: &ClientIdentity,
    ) -> Result<Self, Error> {
        let mut stream = crate::connect_socket(addr, &config)?;
        configure(&stream, &config)?;
        let mut connection =
            rustls::ClientConnection::new(identity.config.clone(), identity.server_name.clone())
                .map_err(|e| invalid(e.to_string()))?;
        while connection.is_handshaking() {
            connection.complete_io(&mut stream)?;
        }
        Self::from_transport(
            Box::new(rustls::StreamOwned::new(connection, stream)),
            protocol.into(),
            user.into(),
            config,
        )
    }
}
