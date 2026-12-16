//! All-or-nothing mutual TLS on the one client/Raft listener. Only a configured
//! leaf can assume a role. No TLS negotiation, fallback, or trust-on-first-use.
use crate::{invalid, protocol::Principal};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio_rustls::{
    rustls::{
        client::{danger::ServerCertVerifier, WebPkiServerVerifier},
        pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer, ServerName, UnixTime},
        server::WebPkiClientVerifier,
        version::TLS13,
        ClientConfig, RootCertStore, ServerConfig,
    },
    TlsAcceptor, TlsConnector,
};

pub trait Socket: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Socket for T {}
type Stream = Box<dyn Socket>;
type Pin = [u8; 32];

#[derive(Default)]
pub struct Transport(Option<Box<Mutual>>);

struct Mutual {
    acceptor: TlsAcceptor,
    connector: TlsConnector,
    destinations: BTreeMap<String, Pin>,
    inbound: BTreeMap<Pin, Identity>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Identity {
    Local,
    Role(Principal),
    Voter(u64),
}

impl Identity {
    pub fn allows(self, role: Principal, from: Option<u64>) -> bool {
        match self {
            Self::Local => true, // only returned by an unconfigured plaintext listener
            Self::Role(r) => r == role && role != Principal::Peer,
            Self::Voter(id) => role == Principal::Peer && Some(id) == from,
        }
    }
}

fn server_name(endpoint: &str) -> io::Result<ServerName<'static>> {
    if let Ok(addr) = endpoint.parse::<SocketAddr>() {
        return Ok(ServerName::IpAddress(addr.ip().into()));
    }
    let (host, _) = endpoint.rsplit_once(':').ok_or_else(|| invalid("Missing peer port"))?;
    ServerName::try_from(host.to_owned()).map_err(|_| invalid("Invalid TLS peer name"))
}

fn pin(s: &str) -> io::Result<Pin> {
    let bad = || invalid("Expected 64 hex digits for a SHA-256 certificate fingerprint");
    if s.len() != 64 || !s.bytes().all(|b| b.is_ascii_hexdigit()) { return Err(bad()); }
    let mut result = [0; 32];
    for (i, dst) in result.iter_mut().enumerate() {
        *dst = u8::from_str_radix(&s[i*2..i*2+2],16).map_err(|_| bad())?;
    }
    Ok(result)
}

fn fingerprint(chain: Option<&[CertificateDer<'_>]>) -> io::Result<Pin> {
    let leaf = chain.and_then(|c| c.first()).ok_or_else(|| invalid("Missing authenticated certificate"))?;
    Ok(Sha256::digest(leaf.as_ref()).into())
}

fn chain(path: &str) -> io::Result<Vec<CertificateDer<'static>>> {
    let bad = |_| invalid("Could not read PEM certificate chain");
    let certs = CertificateDer::pem_file_iter(path).map_err(bad)?
        .collect::<Result<Vec<_>, _>>().map_err(bad)?;
    if certs.is_empty() { return Err(invalid("Empty PEM certificate chain")); }
    Ok(certs)
}

impl Transport {
    pub fn enabled(&self) -> bool { self.0.is_some() }

    pub fn from_env(
        id: u64,
        peers: &BTreeMap<u64, String>,
        reader: bool,
        writer: bool,
    ) -> io::Result<Self> {
        const NAMES: [&str; 5] = [
            "TITAN_TLS_CERT", "TITAN_TLS_KEY", "TITAN_TLS_CA", "TITAN_TLS_PEER_PINS", "TITAN_TLS_ROLE_PINS"
        ];
        let require = match env::var("TITAN_REQUIRE_TLS") {
            Err(env::VarError::NotPresent) => false,
            Ok(s) if s == "0" => false,
            Ok(s) if s == "1" => true,
            _ => return Err(invalid("TITAN_REQUIRE_TLS must be 0 or 1")),
        };
        // A typo in the TLS namespace is a startup error, never a downgrade.
        for (k, _) in env::vars_os() {
            if let Some(key) = k.to_str() {
                if (key.starts_with("TITAN_READER_") || key.starts_with("TITAN_WRITER_")) && !matches!(key, "TITAN_READER_TOKEN" | "TITAN_READER_TABLES" | "TITAN_WRITER_TOKEN" | "TITAN_WRITER_TABLES") {
                    return Err(invalid("Unknown TITAN_READER_ / TITAN_WRITER_ configuration key"));
                }
                if key.starts_with("TITAN_TLS_") && !NAMES.contains(&key) {
                    return Err(invalid("Unknown TITAN_TLS_ configuration key"));
                }
            }
        }
        if !require && NAMES.iter().all(|n| env::var_os(n).is_none()) { return Ok(Self::default()); }
        let required = |key| env::var(key).map_err(|_| invalid("Incomplete TITAN_TLS_CERT/KEY/CA/PEER_PINS/ROLE_PINS configuration"));
        let certs = chain(&required("TITAN_TLS_CERT")?)?;
        let key = PrivateKeyDer::from_pem_file(required("TITAN_TLS_KEY")?)
            .map_err(|_| invalid("Could not read TLS private key PEM"))?;
        let mut roots = RootCertStore::empty();
        for cert in chain(&required("TITAN_TLS_CA")?)? {
            roots.add(cert).map_err(|_| invalid("Invalid TLS CA certificate"))?;
        }
        let roots = Arc::new(roots);
        let provider = Arc::new(tokio_rustls::rustls::crypto::ring::default_provider());
        let verifier = WebPkiClientVerifier::builder_with_provider(roots.clone(),provider.clone()).build()
            .map_err(|_| invalid("Invalid TLS client trust root"))?;
        let now = UnixTime::now();
        verifier.verify_client_cert(&certs[0], &certs[1..], now)
            .map_err(|_| invalid("Node certificate fails client trust or validity checks"))?;
        let here = peers.get(&id).ok_or_else(|| invalid("Unknown local node ID"))?;
        WebPkiServerVerifier::builder_with_provider(roots.clone(),provider.clone()).build()
            .map_err(|_| invalid("Invalid TLS server trust root"))?
            .verify_server_cert(&certs[0], &certs[1..], &server_name(here)?, &[], now)
            .map_err(|_| invalid("Node certificate fails server endpoint, trust or validity checks"))?;
        let server = ServerConfig::builder_with_provider(provider.clone()).with_protocol_versions(&[&TLS13])
            .map_err(|_| invalid("TLS 1.3 provider unavailable"))?
            .with_client_cert_verifier(verifier)
            .with_single_cert(certs.clone(), key.clone_key())
            .map_err(|_| invalid("Invalid or mismatched TLS certificate/key pair"))?;
        let client = ClientConfig::builder_with_provider(provider).with_protocol_versions(&[&TLS13])
            .map_err(|_| invalid("TLS 1.3 provider unavailable"))?
            .with_root_certificates((*roots).clone())
            .with_client_auth_cert(certs.clone(), key)
            .map_err(|_| invalid("Invalid TLS peer client credentials"))?;
        let mut inbound = BTreeMap::new();
        let mut destinations = BTreeMap::new();
        let peer_pins = crate::protocol::unique_map::<String>(required("TITAN_TLS_PEER_PINS")?.as_bytes())
            .map_err(|_| invalid("Invalid TITAN_TLS_PEER_PINS JSON object"))?;
        let role_pins = crate::protocol::unique_map::<String>(required("TITAN_TLS_ROLE_PINS")?.as_bytes())
            .map_err(|_| invalid("Invalid TITAN_TLS_ROLE_PINS JSON object"))?;
        let mut roles = BTreeSet::from(["admin"]);
        if reader { roles.insert("reader"); }
        if writer { roles.insert("writer"); }
        if peer_pins.len() != peers.len() || role_pins.keys().map(String::as_str).collect::<BTreeSet<_>>() != roles {
            return Err(invalid("TLS pins must match every configured peer and enabled role"));
        }
        for (&node, endpoint) in peers {
            server_name(endpoint)?;
            let digest = pin(peer_pins.get(&node.to_string()).ok_or_else(|| invalid("Missing voter pin"))?)?;
            if node == id && digest != fingerprint(Some(&certs))? {
                return Err(invalid("Local voter certificate does not match pin"));
            }
            if inbound.insert(digest, Identity::Voter(node)).is_some() {
                return Err(invalid("Each voter must have a distinct certificate"));
            }
            destinations.insert(endpoint.clone(), digest);
        }
        for (role, p) in role_pins {
            let principal = match role.as_str() {
                "admin" => Principal::Admin, "writer" => Principal::Writer, "reader" => Principal::Reader,
                _ => return Err(invalid("Unexpected TLS role pin")),
            };
            if inbound.insert(pin(&p)?, Identity::Role(principal)).is_some() {
                return Err(invalid("Voter and role certificates must all be distinct"));
            }
        }
        Ok(Self(Some(Box::new(Mutual {
            acceptor: TlsAcceptor::from(Arc::new(server)),
            connector: TlsConnector::from(Arc::new(client)),
            destinations, inbound,
        }))))
    }

    pub async fn accept(&self, tcp: TcpStream) -> io::Result<(Stream, Identity)> {
        let Some(tls) = self.0.as_ref() else { return Ok((Box::new(tcp), Identity::Local)) };
        let stream = tls.acceptor.accept(tcp).await?;
        let digest = fingerprint(stream.get_ref().1.peer_certificates())?;
        let identity = *tls.inbound.get(&digest).ok_or_else(|| invalid("Unknown client certificate"))?;
        Ok((Box::new(stream), identity))
    }

    pub async fn connect(&self, endpoint: &str, tcp: TcpStream) -> io::Result<Stream> {
        let Some(tls) = self.0.as_ref() else { return Ok(Box::new(tcp)) };
        let expected = tls.destinations.get(endpoint).ok_or_else(|| invalid("Unpinned destination"))?;
        let stream = tls.connector.connect(server_name(endpoint)?, tcp).await?;
        if expected != &fingerprint(stream.get_ref().1.peer_certificates())? {
            return Err(invalid("Unexpected voter certificate"));
        }
        Ok(Box::new(stream))
    }
}
