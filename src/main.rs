//! TITAN node executable. All mutation happens in a single consensus actor.
#[cfg(not(feature = "convergence-typed-sql-lab"))]
mod node;
#[cfg(not(feature = "convergence-typed-sql-lab"))]
mod protocol;
#[cfg(not(feature = "convergence-typed-sql-lab"))]
mod security;

#[cfg(not(feature = "convergence-typed-sql-lab"))]
use protocol::Credentials;
#[cfg(not(feature = "convergence-typed-sql-lab"))]
use std::collections::{BTreeMap, BTreeSet};
#[cfg(not(feature = "convergence-typed-sql-lab"))]
use std::env;
#[cfg(not(feature = "convergence-typed-sql-lab"))]
use std::io::{self, ErrorKind};
#[cfg(not(feature = "convergence-typed-sql-lab"))]
use std::net::{IpAddr, SocketAddr};
#[cfg(not(feature = "convergence-typed-sql-lab"))]
use std::path::PathBuf;

#[cfg(not(feature = "convergence-typed-sql-lab"))]
const HELP: &str = "\
titan --id 1 --peers 1=127.0.0.1:9411,2=127.0.0.1:9412 --data /path/to/node1
      [--bind 127.0.0.1:9411]
Set TITAN_TOKEN and TITAN_PEER_TOKEN to distinct high-entropy secrets (16–256 printable
non-space ASCII characters). Optional TITAN_READER_TOKEN provides SELECT-only access.
Only numeric loopback endpoints are accepted by default. TITAN_ALLOW_PRIVATE_BIND=1
also permits a private container network and the wildcard container listener.
Plaintext by default: never publish these ports on a public interface.
Optional TITAN_WRITER_TOKEN enables delegated DML. For mutual TLS set
TITAN_TLS_CERT, TITAN_TLS_KEY, TITAN_TLS_CA, TITAN_TLS_PEER_PINS and TITAN_TLS_ROLE_PINS;
set TITAN_REQUIRE_TLS=1 to reject incomplete TLS configuration.
TITAN_INCREMENTAL_SQL=1 enables experimental local point SQL persistence.
With the node stopped: titan migrate-incremental --data PATH.
For experimental V4 metadata: titan migrate-metadata --data PATH.";

#[cfg(not(feature = "convergence-typed-sql-lab"))]
fn invalid(reason: &str) -> io::Error {
    io::Error::new(ErrorKind::InvalidInput, reason)
}

#[cfg(not(feature = "convergence-typed-sql-lab"))]
fn allowed(ip: IpAddr, internal: bool) -> bool {
    ip.is_loopback()
        || (internal
            && match ip {
                IpAddr::V4(v) => v.is_private(),
                IpAddr::V6(v) => v.is_unique_local(),
            })
}

#[cfg(not(feature = "convergence-typed-sql-lab"))]
struct Config {
    id: u64,
    peers: BTreeMap<u64, String>,
    bind: SocketAddr,
    data: PathBuf,
    internal: bool,
}

#[cfg(not(feature = "convergence-typed-sql-lab"))]
impl Config {
    fn parse(args: &[String], internal: bool) -> io::Result<Self> {
        let mut options = BTreeMap::new();
        for pair in args.chunks(2) {
            if pair.len() != 2
                || !matches!(pair[0].as_str(), "--id" | "--peers" | "--bind" | "--data")
                || options.insert(pair[0].as_str(), pair[1].as_str()).is_some()
            {
                return Err(invalid(
                    "Expected unique --id, --peers, --data, optionally --bind",
                ));
            }
        }
        let required = |key| {
            options
                .get(key)
                .copied()
                .filter(|v| !v.is_empty())
                .ok_or_else(|| invalid(HELP))
        };
        let id = required("--id")?
            .parse::<u64>()
            .map_err(|_| invalid("Invalid node ID"))?;
        let data = PathBuf::from(required("--data")?);
        let mut peers = BTreeMap::new();
        let mut addrs = BTreeSet::new();
        for peer in required("--peers")?.split(',') {
            let (n, addr) = peer
                .split_once('=')
                .ok_or_else(|| invalid("Expected id=host:port"))?;
            let n: u64 = n.parse().map_err(|_| invalid("Invalid peer id"))?;
            if let Ok(socket) = addr.parse::<SocketAddr>() {
                if socket.port() == 0 || !allowed(socket.ip(), internal) {
                    return Err(invalid(
                        "Peer must be a loopback or permitted private endpoint",
                    ));
                }
            } else {
                let (host, port) = addr
                    .rsplit_once(':')
                    .ok_or_else(|| invalid("Invalid peer"))?;
                // Only single-component container DNS names. Validate *resolved* IP before sending.
                if !internal
                    || host.is_empty()
                    || host.len() > 63
                    || !host.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
                    || port.parse::<u16>().unwrap_or_default() == 0
                {
                    return Err(invalid(
                        "DNS peer must be a private container name and port",
                    ));
                }
            }
            if !addrs.insert(addr.to_ascii_lowercase())
                || peers.insert(n, addr.to_owned()).is_some()
            {
                return Err(invalid("Duplicate peer ID or address"));
            }
        }
        if peers.len() > 31 {
            return Err(invalid("Maximum 31 voters"));
        }
        let local = peers
            .get(&id)
            .ok_or_else(|| invalid("This node must occur in --peers"))?;
        let bind = options
            .get("--bind")
            .copied()
            .unwrap_or(local)
            .parse::<SocketAddr>()
            .map_err(|_| invalid("--bind must specify a numeric address"))?;
        if bind.port() == 0
            || !(allowed(bind.ip(), internal) || internal && bind.ip().is_unspecified())
        {
            return Err(invalid("Only loopback listeners permitted by default"));
        }
        Ok(Self {
            id,
            peers,
            bind,
            data,
            internal,
        })
    }
}

#[cfg(not(feature = "convergence-typed-sql-lab"))]
#[tokio::main(worker_threads = 2)]
async fn main() -> io::Result<()> {
    let args: Vec<_> = env::args().skip(1).collect();
    if args.iter().any(|a| a == "--help" || a == "-h") {
        println!("{HELP}");
        return Ok(());
    }
    let metadata = args.first().is_some_and(|s| s == "migrate-metadata");
    if metadata || args.first().is_some_and(|s| s == "migrate-incremental") {
        let [_, flag, data] = args.as_slice() else {
            return Err(invalid("usage: titan {migrate-incremental|migrate-metadata} --data PATH"));
        };
        if flag != "--data" || data.is_empty() {
            return Err(invalid("usage: titan {migrate-incremental|migrate-metadata} --data PATH"));
        }
        let data = PathBuf::from(data);
        node::reject_typed_lab_node_dir(&data)?;
        let engine = data.join("engine");
        if !engine.is_dir() {
            return Err(invalid("existing node engine directory required"));
        }
        let _lock = node::lock_data_dir(&data)?;
        let mut db = titan::tx::Engine::open(engine)?;
        return if metadata { db.migrate_metadata() } else { db.migrate_incremental() };
    }
    let cfg = Config::parse(
        &args,
        env::var("TITAN_ALLOW_PRIVATE_BIND").as_deref() == Ok("1"),
    )?;
    node::reject_typed_lab_node_dir(&cfg.data)?;
    let credentials = Credentials::from_env(cfg.id, &cfg.peers)?;
    node::run(cfg, credentials).await
}

#[cfg(all(test, not(feature = "convergence-typed-sql-lab")))]
mod tests {
    use super::*;
    fn config(peers: &str, bind: &str, internal: bool) -> io::Result<Config> {
        Config::parse(
            &[
                "--id", "1", "--data", "data", "--peers", peers, "--bind", bind,
            ]
            .map(str::to_owned),
            internal,
        )
    }

    #[test]
    fn listeners_and_membership_are_explicit() {
        assert!(config("1=127.0.0.1:1", "127.0.0.1:1", false).is_ok());
        assert!(config("1=127.0.0.1:1", "0.0.0.0:1", false).is_err());
        assert!(config("1=titan1:1", "0.0.0.0:1", false).is_err());
        assert!(config("1=titan1:1", "0.0.0.0:1", true).is_ok());
        assert!(config("1=8.8.8.8:1", "0.0.0.0:1", true).is_err());
        assert!(config("1=127.0.0.1:1,2=127.0.0.1:1", "127.0.0.1:1", false).is_err());
        assert!(config("2=127.0.0.1:1", "127.0.0.1:1", false).is_err());
    }
}

#[cfg(feature = "convergence-typed-sql-lab")]
fn main() -> std::process::ExitCode {
    eprintln!("TITAN combined typed SQL build is an offline Engine laboratory; this binary cannot serve or access a store");
    std::process::ExitCode::from(78)
}
