//! Atomic, validated certificate/key/CA/allowlist replacement without plaintext fallback.
//! A generation snapshot keeps a handshake's TLS config and principal map consistent.
use crate::tls::{ClientIdentity, ServerIdentity, Transport};
use crate::{
    Client, ClientConfig, Error, Request, RpcError, ServerConfig, configure, invalid,
    serve_transport,
};
use std::{
    net::{TcpStream, ToSocketAddrs},
    path::Path,
    sync::{Arc, RwLock},
};

#[derive(Debug)]
struct Version<T> {
    generation: u64,
    identity: Arc<T>,
}
#[derive(Clone, Debug)]
pub struct ReloadableServerIdentity(Arc<RwLock<Version<ServerIdentity>>>);
#[derive(Clone, Debug)]
pub struct ReloadableClientIdentity(Arc<RwLock<Version<ClientIdentity>>>);
macro_rules! slot {
    ($name:ident,$identity:ty) => {
        impl $name {
            pub fn new(identity: $identity) -> Self {
                Self(Arc::new(RwLock::new(Version {
                    generation: 1,
                    identity: Arc::new(identity),
                })))
            }
            pub fn snapshot(&self) -> Result<(u64, Arc<$identity>), Error> {
                let value = self
                    .0
                    .read()
                    .map_err(|_| invalid("TLS identity lock poisoned"))?;
                Ok((value.generation, value.identity.clone()))
            }
            pub fn generation(&self) -> Result<u64, Error> {
                Ok(self.snapshot()?.0)
            }
            /// Publish only a fully parsed certificate/key/CA configuration. Failure
            /// leaves the current generation intact. No filesystem polling is hidden.
            pub fn replace(&self, identity: $identity) -> Result<u64, Error> {
                let mut value = self
                    .0
                    .write()
                    .map_err(|_| invalid("TLS identity lock poisoned"))?;
                if value.identity.same_material(&identity) {
                    return Ok(value.generation);
                }
                let generation = value
                    .generation
                    .checked_add(1)
                    .ok_or_else(|| invalid("TLS identity generation exhausted"))?;
                *value = Version {
                    generation,
                    identity: Arc::new(identity),
                };
                Ok(generation)
            }
        }
    };
}
slot!(ReloadableServerIdentity, ServerIdentity);
slot!(ReloadableClientIdentity, ClientIdentity);
impl ReloadableServerIdentity {
    pub fn from_dir(path: impl AsRef<Path>) -> Result<Self, Error> {
        Ok(Self::new(ServerIdentity::from_dir(path)?))
    }
    pub fn reload_from_dir(&self, path: impl AsRef<Path>) -> Result<u64, Error> {
        self.replace(ServerIdentity::from_dir(path)?)
    }
}
impl ReloadableClientIdentity {
    pub fn from_dir(path: impl AsRef<Path>, name: &str) -> Result<Self, Error> {
        Ok(Self::new(ClientIdentity::from_dir(path, name)?))
    }
    pub fn reload_from_dir(&self, path: impl AsRef<Path>, name: &str) -> Result<u64, Error> {
        self.replace(ClientIdentity::from_dir(path, name)?)
    }
}
/// Each request checks the identity generation before application dispatch. A
/// rotation rejects further requests on old sessions, including TLS resumption
/// sessions; an already executing handler may finish. Reconnect explicitly.
pub fn serve_rotating_tls_connection<F>(
    stream: TcpStream,
    config: &ServerConfig,
    identities: &ReloadableServerIdentity,
    mut handler: F,
) -> Result<(), Error>
where
    F: FnMut(Request) -> Result<Vec<u8>, RpcError>,
{
    configure(&stream, config)?;
    let (generation, identity) = identities.snapshot()?;
    let (mut stream, principal) = identity.accept(stream)?;
    let result = serve_transport(&mut stream, config, Some(&principal), |request| {
        if identities.generation().ok() != Some(generation) {
            return Err(RpcError {
                code: crate::ErrorCode::Unauthorized,
                fatal: true,
                ..RpcError::new(
                    "org.apache.hadoop.security.AccessControlException",
                    "TLS identity rotated; reconnect required",
                )
            });
        }
        handler(request)
    });
    let _ = stream.shutdown();
    result
}
impl Client {
    pub fn connect_rotating_tls(
        addr: impl ToSocketAddrs,
        protocol: impl Into<String>,
        user: impl Into<String>,
        config: ClientConfig,
        identity: &ReloadableClientIdentity,
    ) -> Result<Self, Error> {
        let (_, snapshot) = identity.snapshot()?;
        Self::connect_tls(addr, protocol, user, config, &snapshot)
    }
}
