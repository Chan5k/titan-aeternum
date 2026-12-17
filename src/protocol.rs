//! Single request/response per TCP connection. Commands use bounded UTF-8 NDJSON.
//! The bearer credential is removed before Raft replication and never enters diagnostics.
use crate::security::{Identity, Transport};
use serde::de::{DeserializeOwned, Error as _, MapAccess, Visitor};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::env;
use std::io;
use subtle::ConstantTimeEq;
use titan::raft::Rpc;
use titan::sql::permissions::{allows, Tables};
use titan::tx::retry_window;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt};

pub const INPUT_LIMIT: usize = 2 * 1024 * 1024;
pub const OUTPUT_LIMIT: usize = 8 * 1024 * 1024;
const SQL_LIMIT: usize = 1024 * 1024;

// Reject ambiguous top-level fields before serde_json::Value can collapse them.
// Also used for the TLS voter and client policy maps.
pub fn unique_map<T: DeserializeOwned>(input: &[u8]) -> serde_json::Result<BTreeMap<String, T>> {
    struct Unique<T>(std::marker::PhantomData<T>);
    impl<'de, T: DeserializeOwned> Visitor<'de> for Unique<T> {
        type Value = BTreeMap<String, T>;
        fn expecting(&self, f:&mut std::fmt::Formatter) -> std::fmt::Result { f.write_str("object with distinct keys") }
        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            let mut out = BTreeMap::new();
            while let Some((k,v)) = map.next_entry()? {
                if out.insert(k,v).is_some() { return Err(A::Error::custom("Duplicate field")); }
            }
            Ok(out)
        }
    }
    let mut d = serde_json::Deserializer::from_slice(input);
    let result = serde::Deserializer::deserialize_map(&mut d, Unique(std::marker::PhantomData))?;
    d.end()?;
    Ok(result)
}

pub struct Credentials {
    admin: [u8;32],
    pub peer: String,
    peer_hash: [u8;32],
    reader: Option<[u8;32]>,
    writer: Option<[u8;32]>,
    read_tables: Option<Tables>,
    write_tables: Option<Tables>,
    pub transport: Transport,
}

fn digest(token: &str) -> [u8;32] { Sha256::digest(token.as_bytes()).into() }

fn optional(key:&str) -> io::Result<Option<String>> {
    match env::var(key) {
        Ok(v) => Ok(Some(v)), Err(env::VarError::NotPresent) => Ok(None),
        Err(_) => Err(crate::invalid("Role configuration must be valid UTF-8")),
    }
}

fn table_grants(key: &str, enabled: bool) -> io::Result<Option<Tables>> {
    let Some(s) = optional(key)? else {return Ok(None)};
    let invalid = || crate::invalid("Table grants require an enabled role and a JSON array of unique table names");
    let names = serde_json::from_str::<Vec<String>>(&s).map_err(|_| invalid())?;
    let count = names.len();
    let grants = Tables::from_iter(names);
    if !enabled || count != grants.len() || grants.iter().any(|name| name.is_empty() || name.len()>256 || name.chars().any(char::is_control)) {
        return Err(invalid());
    }
    Ok(Some(grants))
}

impl Credentials {
    pub fn from_env(id:u64, peers: &BTreeMap<u64,String>) -> io::Result<Self> {
        let mut keys = Self::roles(env::var("TITAN_TOKEN").unwrap_or_default(),
            env::var("TITAN_PEER_TOKEN").unwrap_or_default(),
            optional("TITAN_READER_TOKEN")?, optional("TITAN_WRITER_TOKEN")?)?;
        keys.read_tables = table_grants("TITAN_READER_TABLES", keys.reader.is_some())?;
        keys.write_tables = table_grants("TITAN_WRITER_TABLES", keys.writer.is_some())?;
        keys.transport = Transport::from_env(id, peers, keys.reader.is_some(), keys.writer.is_some())?;
        Ok(keys)
    }

    #[cfg(test)]
    pub fn new(admin: String, peer: String, reader: Option<String>) -> io::Result<Self> {
        Self::roles(admin,peer,reader,None)
    }

    fn roles(admin:String, peer:String, reader:Option<String>, writer:Option<String>) -> io::Result<Self> {
        let mut seen = std::collections::BTreeSet::new();
        for token in [Some(&admin), Some(&peer), reader.as_ref(),writer.as_ref()].into_iter().flatten() {
            if !(16..=256).contains(&token.len()) || !token.bytes().all(|b| b.is_ascii_graphic()) || !seen.insert(token) {
                return Err(crate::invalid("Set distinct TITAN_TOKEN, TITAN_PEER_TOKEN and optional TITAN_READER_TOKEN/TITAN_WRITER_TOKEN, each 16-256 non-space printable ASCII bytes"));
            }
        }
        Ok(Self {
            admin: digest(&admin), peer_hash:digest(&peer), peer,
            reader: reader.as_deref().map(digest), writer: writer.as_deref().map(digest),
            read_tables:None, write_tables:None, transport:Transport::default(),
        })
    }

    pub fn status(&self) -> Value {
        let tls = self.transport.enabled();
        json!({"transport": if tls { "mutual_tls" } else { "plaintext" }, "peer_pinning":tls,
            "reader": self.reader.is_some(), "writer":self.writer.is_some(),
            "reader_table_scope":self.read_tables.is_some(), "writer_table_scope":self.write_tables.is_some()})
    }

    fn authenticate(&self, token: &str) -> Option<Principal> {
        if !(16..=256).contains(&token.len()) { return None; }
        let candidate = digest(token);
        let matches = |s: &[u8;32]| bool::from(candidate.ct_eq(s));
        let roles = [
            (Principal::Admin,matches(&self.admin)),
            (Principal::Peer,matches(&self.peer_hash)),
            (Principal::Reader,self.reader.as_ref().is_some_and(matches)),
            (Principal::Writer,self.writer.as_ref().is_some_and(matches)),
        ];
        roles.into_iter().find(|r| r.1).map(|r| r.0)
    }

    fn permits(&self, role:Principal, text:&str, query:bool, transaction:bool) -> bool {
        match role {
            Principal::Admin => !query || titan::sql::is_read(text),
            Principal::Reader => !transaction && allows(text, false, self.read_tables.as_ref()),
            Principal::Writer => (!query && transaction && titan::tx::is_control(text))
                || allows(text, !query, self.write_tables.as_ref()),
            Principal::Peer => false,
        }
    }

    fn scoped(&self, role:Principal, id:String) -> Option<String> {
        let (prefix, grants) = match role {
            Principal::Admin => return (!id.starts_with("reader:") && !id.starts_with("writer:")).then_some(id),
            Principal::Writer => ("writer", &self.write_tables),
            Principal::Reader => ("reader", &self.read_tables),
            Principal::Peer => return None,
        };
        // Tightening grants invalidates old sessions/receipts. Hashing the
        // length-delimited tuple also keeps the engine's 192-byte ID budget.
        let digest = Sha256::digest(serde_json::to_vec(&(prefix, grants, &id)).ok()?);
        Some(format!("{prefix}:{digest:x}"))
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Principal {
    Admin,
    Reader,
    Writer,
    Peer,
}

#[derive(Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Direction {
    #[default]
    Both,
    In,
    Out,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum Request {
    Query {
        sql: String,
        #[serde(default)]
        params: Vec<Value>,
    },
    Sql {
        sql: String,
        #[serde(default)]
        params: Vec<Value>,
        #[serde(alias = "session")]
        tx: Option<String>,
        request_id: Option<String>,
        guarded_request_id: Option<String>,
        timeout_entries: Option<u64>,
    },
    Status {},
    Checkpoint {},
    MaintenanceStatus {},
    EngineCheckpoint {},
    Partition {
        peer: u64,
        blocked: bool,
        #[serde(default)]
        direction: Direction,
        #[serde(default)]
        delay_ms: u64,
        #[serde(default)]
        drop_pct: u8,
    },
    Replay {
        seed: u64,
    },
    Raft {
        from: u64,
        rpc: Rpc,
    },
}

pub enum Command {
    Query(Value),
    Sql(Value),
    Status,
    Checkpoint,
    MaintenanceStatus,
    EngineCheckpoint,
    Partition {
        peer: u64,
        blocked: bool,
        direction: Direction,
        delay_ms: u64,
        drop_pct: u8,
    },
    Replay(u64),
    Raft(u64, Rpc),
}

pub fn error(code: &str, msg: &str) -> Value {
    json!({"ok":false, "code":code, "error":msg})
}

pub fn ok(result: impl serde::Serialize) -> Value {
    json!({"ok":true, "result":result})
}

fn valid_tag(s: &str) -> bool {
    !s.trim().is_empty() && s.len() <= 192 && !s.chars().any(char::is_control)
}

#[cfg(test)]
pub fn decode(bytes: &[u8], credentials: &Credentials) -> Result<Command, Value> {
    decode_authenticated(bytes, credentials, Identity::Local)
}

pub fn decode_authenticated(bytes: &[u8], credentials: &Credentials, identity:Identity) -> Result<Command, Value> {
    let bad = || error("BAD_REQUEST", "Expected one valid TITAN JSON command");
    let denied = || {
        error(
            "UNAUTHORIZED",
            "Invalid credential or insufficient privileges",
        )
    };
    if bytes.len() > INPUT_LIMIT {
        return Err(error("FRAME_LIMIT", "Input exceeds 2 MiB"));
    }
    let mut raw = unique_map::<Value>(bytes).map_err(|_| bad())?;
    let token = raw.remove("token").ok_or_else(denied)?;
    let role = credentials.authenticate(token.as_str().ok_or_else(denied)?).ok_or_else(denied)?;
    let kind = raw.get("type").and_then(Value::as_str).ok_or_else(bad)?;
    if !identity.allows(role, raw.get("from").and_then(Value::as_u64))
        || (kind == "raft") != (role == Principal::Peer)
        || matches!(role, Principal::Reader | Principal::Writer) && !matches!(kind, "sql" | "query")
    {
        return Err(denied());
    }
    let raw = Value::Object(raw.into_iter().collect());
    let request = serde_json::from_value::<Request>(raw).map_err(|_| bad())?;
    Ok(match request {
        Request::Query{sql,params} => {
            if sql.trim().is_empty() || params.iter().any(|v| v.is_array() || v.is_object()) {
                return Err(bad());
            }
            if !credentials.permits(role, &sql, true, false) { return Err(denied()); }
            let query = json!({"type":"sql","sql":sql,"params":params});
            if serde_json::to_vec(&query).map_err(|_| bad())?.len() > SQL_LIMIT {
                return Err(error("FRAME_LIMIT", "SQL command exceeds 1 MiB"));
            }
            Command::Query(query)
        }
        Request::Sql {
            sql,
            params,
            tx,
            request_id,
            guarded_request_id,
            timeout_entries,
        } => {
            if sql.trim().is_empty()
                || params.iter().any(|v| v.is_array() || v.is_object())
                || tx.as_deref().is_some_and(|v| !valid_tag(v))
                || request_id.as_deref().is_some_and(|v| !valid_tag(v))
            {
                return Err(error(
                    "BAD_REQUEST",
                    "Expected nonempty SQL, scalar parameters and short transaction/request IDs",
                ));
            }
            if guarded_request_id.is_some()
                && (request_id.is_some() || tx.is_some() || timeout_entries.is_some()
                    || titan::tx::is_control(&sql) || titan::sql::is_read(&sql))
            {
                return Err(error("BAD_REQUEST", "guarded_request_id is standalone mutating SQL only and cannot be combined with request_id, a session or lease"));
            }
            if !credentials.permits(role, &sql, false, tx.is_some()) {
                return Err(denied());
            }
            let mut query = json!({"type":"sql","sql":sql,"params":params});
            if let Some(entries) = timeout_entries {
                if !(2..=65_536).contains(&entries) {
                    return Err(error("BAD_REQUEST", "timeout_entries must be 2..65536"));
                }
                query["timeout_entries"] = Value::from(entries);
            }
            if let Some(tx) = tx {
                query["tx"] = Value::String(credentials.scoped(role,tx).ok_or_else(bad)?);
            }
            if let Some(id) = request_id {
                query["request_id"] = Value::String(credentials.scoped(role,id).ok_or_else(bad)?);
            }
            if let Some(id) = guarded_request_id {
                // Stable authorization scope for the existing shared role model.
                // Credentials and grants are deliberately absent: rotating them
                // within a role must not create a new logical request identity.
                let scope = match role {
                    Principal::Admin => "admin",
                    Principal::Reader => "reader",
                    Principal::Writer => "writer",
                    Principal::Peer => return Err(denied()),
                };
                let hash = Sha256::digest(serde_json::to_vec(&("titan-guarded-sql/v1",scope,&id)).map_err(|_| bad())?);
                let tagged = retry_window::scope_public(&id,&format!("{hash:x}"))
                    .map_err(|e| error(e.code(),e.message()))?
                    .ok_or_else(|| error("REQUEST_ID_MALFORMED","Expected r1.<index>.<32 lowercase hex>"))?;
                query["guarded_request"] = Value::Bool(true);
                query["request_id"] = Value::String(tagged);
            }
            if serde_json::to_vec(&query).map_err(|_| bad())?.len() > SQL_LIMIT {
                return Err(error("FRAME_LIMIT", "SQL command exceeds 1 MiB"));
            }
            Command::Sql(query)
        }
        Request::Status {} => Command::Status,
        Request::Checkpoint {} => Command::Checkpoint,
        Request::MaintenanceStatus {} => Command::MaintenanceStatus,
        Request::EngineCheckpoint {} => Command::EngineCheckpoint,
        Request::Partition {
            peer,
            blocked,
            direction,
            delay_ms,
            drop_pct,
        } => {
            if delay_ms > 2000 || drop_pct > 100 {
                return Err(error(
                    "BAD_REQUEST",
                    "Expected delay_ms 0..2000 and drop_pct 0..100",
                ));
            }
            Command::Partition {
                peer,
                blocked,
                direction,
                delay_ms,
                drop_pct,
            }
        }
        Request::Replay { seed } => Command::Replay(seed),
        Request::Raft { from, rpc } => Command::Raft(from, rpc),
    })
}

/// Limit before allocation. An unterminated partial command must never take effect.
pub async fn read_line(reader: impl AsyncBufRead + Unpin) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    let mut limited = reader.take((INPUT_LIMIT + 1) as u64);
    limited.read_until(b'\n', &mut bytes).await?;
    if bytes.pop() != Some(b'\n') {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Missing newline or oversized frame",
        ));
    }
    Ok(bytes)
}

pub fn response(result: Value) -> Vec<u8> {
    // Cap the wire buffer *while* encoding. Results themselves are still
    // materialized upstream; a response cap is not a query memory guarantee.
    struct Bounded(Vec<u8>);
    impl io::Write for Bounded {
        fn write(&mut self, buf:&[u8]) -> io::Result<usize> {
            if self.0.len().saturating_add(buf.len()) >= OUTPUT_LIMIT {
                return Err(io::Error::other("Result exceeds response limit"));
            }
            self.0.extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> { Ok(()) }
    }
    let mut out = Bounded(Vec::new());
    let ok = serde_json::to_writer(&mut out,&result).is_ok();
    let mut bytes = out.0;
    if !ok || bytes.is_empty() {
        bytes = br#"{"ok":false,"code":"RESULT_LIMIT","error":"Result exceeds the response limit; the command may have committed. Use LIMIT."}"#.to_vec();
    }
    bytes.push(b'\n');
    bytes
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    const KEY: &str = "local-test-admin-123";
    const PEER: &str = "local-test-peers-456";
    const READER: &str = "local-test-reader-789";
    fn creds() -> Credentials {
        Credentials::new(KEY.into(), PEER.into(), Some(READER.into())).unwrap()
    }
    fn parse(value: Value) -> Result<Command, Value> {
        decode(&serde_json::to_vec(&value).unwrap(), &creds())
    }

    #[test]
    fn guarded_ids_are_explicit_and_never_accepted_as_transaction_handles() {
        let id = "r1.120.00112233445566778899aabbccddeeff";
        let sql = "UPDATE t SET id=2 WHERE id=1";
        let Command::Sql(payload) = parse(json!({"type":"sql","token":KEY,"sql":sql,"guarded_request_id":id})).unwrap_or_else(|e| panic!("{e}"))
        else { panic!("guarded SQL must use replicated SQL"); };
        assert_eq!(payload["guarded_request"], true);
        let scoped = payload["request_id"].as_str().unwrap();
        assert_ne!(scoped, id);
        assert!(scoped.starts_with("r1.120."));
        assert!(retry_window::parse_public(scoped).is_err());
        assert!(retry_window::parse_internal(scoped).unwrap().is_some());
        assert!(parse(json!({"type":"sql","token":KEY,"sql":sql,"guarded_request_id":id,"request_id":"legacy"})).is_err());
        assert!(parse(json!({"type":"sql","token":KEY,"sql":sql,"guarded_request_id":id,"tx":"ordinary-tx"})).is_err());
        assert!(parse(json!({"type":"sql","token":KEY,"sql":"SELECT 1","guarded_request_id":id})).is_err());
        assert!(parse(json!({"type":"sql","token":KEY,"sql":"BEGIN","guarded_request_id":id})).is_err());
        assert!(parse(json!({"type":"sql","token":KEY,"sql":sql,"guarded_request_id":scoped})).is_err());
        let Command::Sql(legacy) = parse(json!({"type":"sql","token":KEY,"sql":sql,"request_id":id})).unwrap_or_else(|e| panic!("{e}"))
        else { panic!("legacy must still execute separately"); };
        assert_eq!(legacy["request_id"], id);
        assert!(legacy.get("guarded_request").is_none());
    }

    #[test]
    fn maintenance_rpcs_authenticate_admin_and_accept_no_arguments() {
        let writer = "test-dml-writer-secret";
        let keys = Credentials::roles(
            KEY.into(), PEER.into(), Some(READER.into()), Some(writer.into())
        ).unwrap();
        let decode_request = |v: Value| decode(&serde_json::to_vec(&v).unwrap(), &keys);
        for kind in ["maintenance_status", "engine_checkpoint"] {
            for other in [PEER, READER, writer, "wrong"] {
                let Err(e) = decode_request(json!({"type":kind,"token":other})) else {
                    panic!("unauthorized maintenance command accepted")
                };
                assert_eq!(e["code"], "UNAUTHORIZED");
            }
            assert!(decode_request(json!({"type":kind,"token":KEY,"force":true})).is_err());
            assert!(decode_request(json!({"type":kind,"token":KEY})).is_ok());
        }
    }

    #[test]
    fn separate_privileges_and_fail_closed() {
        assert!(Credentials::new(KEY.into(), KEY.into(), None).is_err());
        assert!(Credentials::new("weak".into(), PEER.into(), None).is_err());
        for v in [
            json!({"type":"status"}),
            json!({"type":"status","token":"wrong"}),
            json!({"type":"status","token":PEER}),
            json!({"type":"raft","token":KEY}),
            json!({"type":"checkpoint","token":READER}),
            json!({"type":"partition","token":READER,"peer":2,"blocked":true}),
            json!({"type":"sql","token":READER,"sql":"DELETE FROM t"}),
            json!({"type":"sql","token":READER,"sql":"SELECT * FROM t; DELETE FROM t"}),
            json!({"type":"sql","token":READER,"sql":"SELECT * FROM t","tx":"user"}),
            json!({"type":"sql","token":KEY,"sql":"something","params":[{}]}),
            json!({"type":"sql","token":KEY,"sql":"test","request_id":"reader:reserved"}),
            json!({"type":"status","token":KEY,"extra":false}),
            json!({"type":"partition","token":KEY,"peer":2,"blocked":false,"delay_ms":2001}),
        ] {
            assert!(parse(v.clone()).is_err(), "unexpected acceptance: {v}");
        }
        assert!(parse(json!({"type":"sql","token":READER,"sql":"SELECT * FROM t"})).is_ok());
    }

    #[test]
    fn credentials_are_not_replicated() {
        let input = json!({"type":"sql","token":KEY,"sql":"BEGIN","session":"abc","request_id":"request-1"});
        let Ok(Command::Sql(payload)) = parse(input) else {
            panic!("valid SQL rejected")
        };
        assert_eq!(
            payload,
            json!({"type":"sql","sql":"BEGIN","params":[],"tx":"abc","request_id":"request-1"})
        );
    }

    #[tokio::test]
    async fn framing() {
        assert_eq!(read_line(&b"{}\nignored"[..]).await.unwrap(), b"{}");
        assert!(read_line(&b"{}"[..]).await.is_err());
        assert!(read_line(&vec![b'x'; INPUT_LIMIT + 1][..]).await.is_err());
    }

    #[test]
    fn ambiguous_fields_and_empty_ids_never_reach_apply() {
        for raw in [
             format!(r#"{{"type":"status","token":"{KEY}","token":"{KEY}"}}"#),
             format!(r#"{{"type":"sql","sql":"SELECT 1","sql":"SELECT 2","token":"{KEY}"}}"#),
             format!(r#"{{"type":"status","token":"{KEY}"}} {{}}"#),
        ] {
            let Err(err) = decode(raw.as_bytes(),&creds()) else { panic!("ambiguous input accepted") };
            assert_eq!(err["code"],"BAD_REQUEST");
            assert!(!err.to_string().contains(KEY));
        }
        for field in ["tx", "request_id"] {
            let mut raw = json!({"type":"sql","sql":"SELECT 1","token":KEY});
            raw[field] = json!("   ");
            assert!(parse(raw).is_err());
        }
    }

    #[test]
    fn writer_authorization_and_query_contract() {
        const WRITER: &str = "test-dml-writer-secret";
        assert!(Credentials::roles(KEY.into(), PEER.into(), Some(READER.into()),Some(READER.into())).is_err());
        let mut keys = Credentials::roles(KEY.into(), PEER.into(), Some(READER.into()),Some(WRITER.into())).unwrap();
        keys.write_tables = Some(Tables::from(["t".into()]));
        let command = |v:&Value| decode(&serde_json::to_vec(v).unwrap(), &keys);
        for sql in ["INSERT INTO t VALUES (1)", "SELECT * FROM t", "DELETE FROM t", "UPDATE t SET id=2"] {
            assert!(command(&json!({"type":"sql","sql":sql,"token":WRITER})).is_ok());
        }
        for v in [
            json!({"type":"status","token":WRITER}),
            json!({"type":"checkpoint","token":WRITER}),
            json!({"type":"sql","sql":"DROP TABLE t","token":WRITER}),
            json!({"type":"sql","sql":"INSERT INTO u VALUES (1)","token":WRITER}),
            json!({"type":"query","sql":"UPDATE t SET id=2","token":WRITER}),
            json!({"type":"query","sql":"UPDATE t SET id=2","token":KEY}),
            json!({"type":"query","sql":"SELECT * FROM t","request_id":"r","token":KEY}),
            json!({"type":"query","sql":"SELECT * FROM t","tx":null,"token":KEY}),
            json!({"type":"query","sql":"SELECT * FROM u","token":WRITER}),
        ] {
            assert!(command(&v).is_err());
        }
        let Ok(Command::Sql(payload)) = command(&json!({"type":"sql","sql":"BEGIN","token":WRITER,"tx":"mine","request_id":"r"})) else {panic!("writer begin rejected")};
        assert!(payload["tx"].as_str().unwrap().starts_with("writer:"));
        assert!(!payload.to_string().contains(WRITER));
        assert!(command(&json!({"type":"sql","sql":"COMMIT","token":KEY,"tx":payload["tx"]})).is_err());
        assert!(matches!(command(&json!({"type":"query","sql":"SELECT * FROM t","token":READER})), Ok(Command::Query(_))));
        let old = payload["tx"].clone();
        keys.write_tables=Some(Tables::from(["other".into()]));
        assert_ne!(keys.scoped(Principal::Writer,"mine".into()).unwrap(), old);
    }

    #[test]
    fn certificate_must_match_role_or_claimed_voter() {
        let v = serde_json::to_vec(&json!({"type":"status","token":KEY})).unwrap();
        for identity in [Identity::Voter(1),Identity::Role(Principal::Reader),Identity::Role(Principal::Writer)] {
            assert!(decode_authenticated(&v,&creds(),identity).is_err());
        }
        assert!(Identity::Voter(1).allows(Principal::Peer,Some(1)));
        assert!(!Identity::Voter(1).allows(Principal::Peer,Some(2)));
        assert!(!Identity::Voter(1).allows(Principal::Peer,None));
    }

    #[test]
    fn encoded_result_budget_has_exact_boundary() {
        let allowed = response(json!("x".repeat(OUTPUT_LIMIT-3)));
        assert_eq!(allowed.len(),OUTPUT_LIMIT);
        let rejected = response(json!("x".repeat(OUTPUT_LIMIT-2)));
        let v:Value=serde_json::from_slice(&rejected).unwrap();
        assert_eq!(v["code"],"RESULT_LIMIT");
    }

    proptest! {
        #[test]
        fn decoder_rejects_malformed_frames_without_panics(bytes in proptest::collection::vec(any::<u8>(),0..1024)) {
            let _ = decode(&bytes, &creds());
            let _ = parse(json!({"type":"sql","token":KEY,"sql":"BEGIN","tx":String::from_utf8_lossy(&bytes)}));
        }
    }
}
