//! Serializable multi-version transaction state machine. See docs/transactions.md.
//!
//! Only the consensus apply loop calls Engine::apply. No wall clock, background
//! mutation or per-connection state influences the replicated decisions.
use crate::{
    sql::{self, Database},
    storage::{images::Blocks, Store},
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io;
use std::path::Path;
use std::sync::{Arc, OnceLock};

pub mod history;
mod incremental;
#[cfg(feature = "convergence-typed-one-voter-lab")]
pub(crate) mod lab;
mod metadata;
mod group;
use incremental::Overlay;
pub mod retry_window;
#[cfg(test)]
mod tests;

const META: &[u8] = b"tx/state/1";
const GUARDED_META: &[u8] = b"tx/state/2";
const RETRIES: usize = retry_window::RECEIPT_CAPACITY;
const HISTORY: usize = 64;
const MAX_ACTIVE: usize = 128;
const MAX_SAVEPOINTS: usize = 32;
const MAX_TOKEN: usize = 192;
const DEFAULT_LEASE: u64 = 512;
const MAX_LEASE: u64 = 65_536;
type Outcome = Result<Value, String>;
type Images = BTreeMap<u64, Arc<Database>>;
type Batch = Vec<(Vec<u8>, Option<Vec<u8>>)>;

fn bad(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}
fn encode(v: &impl Serialize) -> io::Result<Vec<u8>> {
    serde_json::to_vec(v).map_err(|e| bad(e.to_string()))
}
fn canonical_digest(db: &Database) -> io::Result<[u8; 32]> {
    struct Sink(Sha256);
    impl io::Write for Sink {
        fn write(&mut self, data: &[u8]) -> io::Result<usize> {
            self.0.update(data);
            Ok(data.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let mut writer = io::BufWriter::with_capacity(64 * 1024, Sink(Sha256::new()));
    serde_json::to_writer(&mut writer, db).map_err(|e| bad(e.to_string()))?;
    let sink = writer.into_inner().map_err(|e| e.into_error())?;
    Ok(sink.0.finalize().into())
}

fn decode<T: DeserializeOwned>(v: &[u8]) -> io::Result<T> {
    serde_json::from_slice(v).map_err(|e| bad(e.to_string()))
}
fn is_false(value: &bool) -> bool {
    !*value
}
fn image_key(index: u64) -> Vec<u8> {
    format!("tx/image/{index}").into_bytes()
}
fn result_key(index: u64) -> Vec<u8> {
    format!("tx/result/{index}").into_bytes()
}
fn required(store: &Store, key: &[u8]) -> io::Result<Vec<u8>> {
    store
        .try_get(key)?
        .ok_or_else(|| bad(format!("missing {}", String::from_utf8_lossy(key))))
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Session {
    base: u64,       // committed image id at BEGIN
    snapshot: u64,   // committed logical timestamp at BEGIN
    current: u64,    // image visible to the next statement
    expires_at: u64, // absolute log index, exclusive
    failed: bool,
    reads: u64,
    points: Vec<(String, u64)>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Receipt {
    id: String,
    #[serde(default, skip_serializing_if = "is_false")]
    guarded: bool,
    index: u64,
    hash: [u8; 32],
    // Old stores had no result digest. Validate their bytes and accept
    // them until the bounded retry window naturally rotates.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    result_hash: Option<[u8; 32]>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Event {
    index: u64,
    tx: String,
    status: String,
    version: u64,
}

#[derive(Default, Clone, Debug, Serialize, Deserialize)]
struct State {
    #[serde(default, skip_serializing_if = "is_false")]
    guarded_format: bool,
    applied: u64,
    head: u64,
    version: u64,
    active: BTreeMap<String, Session>,
    receipts: VecDeque<Arc<Receipt>>,
    history: VecDeque<Arc<Event>>,
    committed: u64,
    aborted: u64,
    conflicts: u64,
    expired: u64,
    reads: u64,
    writes: u64,
    deduplicated: u64,
}

impl State {
    fn event(&mut self, tx: &str, status: &str) {
        if self.history.len() >= HISTORY {
            self.history.pop_front();
        }
        self.history.push_back(Arc::new(Event {
            index: self.applied,
            tx: tx.into(),
            status: status.into(),
            version: self.version,
        }));
    }

    fn reachable(&self) -> BTreeSet<u64> {
        let mut ids = BTreeSet::from([self.head]);
        for s in self.active.values() {
            ids.insert(s.base);
            ids.insert(s.current);
            ids.extend(s.points.iter().map(|p| p.1));
        }
        ids
    }

    fn expire(&mut self) {
        let now = self.applied;
        let expired: Vec<_> = self
            .active
            .iter()
            .filter(|(_, s)| s.expires_at <= now)
            .map(|(id, _)| id.clone())
            .collect();
        for id in expired {
            self.active.remove(&id);
            self.expired += 1;
            self.aborted += 1;
            self.event(&id, "expired");
        }
    }

    fn check(&self) -> io::Result<()> {
        let valid = (self.head == 0) == (self.version == 0)
            && self.head <= self.version
            && self
                .history
                .iter()
                .all(|e| e.index > 0 && e.index <= self.applied && e.version <= e.index)
            && self
                .receipts
                .iter()
                .zip(self.receipts.iter().skip(1))
                .all(|(a, b)| a.index < b.index)
            && self.version <= self.applied
            && self.active.len() <= MAX_ACTIVE
            && self.receipts.len() <= RETRIES
            && self.history.len() <= HISTORY
            && self.active.iter().all(|(name, s)| {
                valid_id(name)
                    && (s.base == 0) == (s.snapshot == 0)
                    && s.base <= s.snapshot
                    && (s.current == s.base || s.current > s.snapshot)
                    && s.points.iter().all(|(n, v)| {
                        !n.is_empty() && n.len() <= 64 && (*v == s.base || *v > s.snapshot)
                    })
                    && s.snapshot <= self.version
                    && s.current <= self.applied
                    && s.expires_at > self.applied
                    && s.points.len() <= MAX_SAVEPOINTS
                    && s.points.iter().all(|(_, v)| *v <= self.applied)
            })
            && self.receipts.iter().all(|r| {
                valid_id(&r.id)
                    && r.index <= self.applied
                    && r.index > 0
                    && (!r.guarded
                        || self.guarded_format
                            && r.result_hash.is_some()
                            && retry_window::parse_internal(&r.id)
                                .ok()
                                .flatten()
                                .is_some_and(|tag| tag.admit_new(r.index).is_ok()))
            })
            && self
                .receipts
                .iter()
                .map(|r| (r.guarded, &r.id))
                .collect::<BTreeSet<_>>()
                .len()
                == self.receipts.len();
        if valid {
            Ok(())
        } else {
            Err(bad("invalid transaction metadata"))
        }
    }

    fn begin(&mut self, id: &str, command: &Value) -> Outcome {
        if self.active.contains_key(id) {
            return Err("25001 transaction already active".into());
        }
        if self.active.len() >= MAX_ACTIVE {
            return Err("53300 transaction quota reached".into());
        }
        let lease = match command.get("timeout_entries") {
            None => DEFAULT_LEASE,
            Some(v) => v
                .as_u64()
                .filter(|n| (2..=MAX_LEASE).contains(n))
                .ok_or("22023 timeout_entries must be 2..65536")?,
        };
        let expires_at = self
            .applied
            .checked_add(lease)
            .ok_or("22003 lease overflow")?;
        self.active.insert(
            id.into(),
            Session {
                base: self.head,
                snapshot: self.version,
                current: self.head,
                expires_at,
                failed: false,
                reads: 0,
                points: vec![],
            },
        );
        self.event(id, "begin");
        Ok(
            json!({"status":"BEGIN","snapshot":self.version,"expires_at":expires_at,"rows":[],"columns":[],"affected":0}),
        )
    }

    fn end(&mut self, id: &str, commit: bool) -> Outcome {
        let s = self
            .active
            .remove(id)
            .ok_or("25P01 no active transaction (expired or closed)")?;
        if !commit || s.failed {
            self.aborted += 1;
            self.event(id, if commit { "aborted" } else { "rollback" });
            if commit {
                return Err("25P02 failed transaction rolled back; start a new transaction".into());
            }
            return control("ROLLBACK");
        }
        // Every snapshot covers the whole database, including absent keys and
        // predicates. A successful writer validates this entire read/write set.
        if s.current != s.base {
            if s.snapshot != self.version {
                self.aborted += 1;
                self.conflicts += 1;
                self.event(id, "conflict");
                return Err("40001 serialization conflict; retry the entire transaction with new request IDs".into());
            }
            self.head = s.current;
            self.version = self.applied;
        }
        self.committed += 1;
        self.event(id, "commit");
        Ok(
            json!({"status":"COMMIT","snapshot":s.snapshot,"version":self.version,"rows":[],"columns":[],"affected":0}),
        )
    }

    fn execute(&mut self, command: &Value, images: &mut Images) -> Outcome {
        if command.is_null() {
            return Ok(Value::Null);
        }
        if command.get("type").and_then(Value::as_str) != Some("sql") {
            return Err("unsupported command type".into());
        }
        let id = optional_id(command, "tx")?;
        let text = command
            .get("sql")
            .and_then(Value::as_str)
            .ok_or("sql string required")?;
        let params = match command.get("params") {
            None | Some(Value::Null) => &[][..],
            Some(Value::Array(v)) => v.as_slice(),
            _ => return Err("params must be an array".into()),
        };
        let op = parse_control(text)?;
        if let Some(op) = op {
            let id = id.ok_or("25000 transaction control requires a tx string")?;
            if !params.is_empty() {
                return Err("transaction control does not accept SQL parameters".into());
            }
            return match op {
                Control::Begin => self.begin(id, command),
                Control::Commit => self.end(id, true),
                Control::Rollback => self.end(id, false),
                _ => {
                    let s = self
                        .active
                        .get_mut(id)
                        .ok_or("25P01 no active transaction (expired or closed)")?;
                    match op {
                        Control::Restore(name) => {
                            let at = locate(&s.points, &name)?;
                            s.current = s.points[at].1;
                            s.points.truncate(at + 1);
                            s.failed = false;
                            control("ROLLBACK TO")
                        }
                        _ if s.failed => Err(
                            "25P02 transaction failed; roll back to a savepoint or abort".into(),
                        ),
                        Control::Save(name) => {
                            if s.points.len() >= MAX_SAVEPOINTS {
                                return Err("54000 savepoint quota reached".into());
                            }
                            s.points.push((name, s.current));
                            control("SAVEPOINT")
                        }
                        Control::Release(name) => {
                            let at = locate(&s.points, &name)?;
                            s.points.truncate(at);
                            control("RELEASE")
                        }
                        _ => Err("invalid transaction operation".into()),
                    }
                }
            };
        }

        let source = match id {
            Some(id) => {
                let s = self
                    .active
                    .get(id)
                    .ok_or("25P01 no active transaction (expired or closed)")?;
                if s.failed {
                    return Err(
                        "25P02 transaction failed; roll back to a savepoint or abort".into(),
                    );
                }
                s.current
            }
            None => self.head,
        };
        let readonly = sql::is_read(text);
        // Never allow a failed statement (including DDL) to leak a partial
        // table change. The SQL catalog uses clone-on-write table snapshots.
        let mut db = images[&source].as_ref().clone();
        let result = sql::run(&mut db, text, params);
        if result.is_err() {
            if let Some(id) = id {
                self.active.get_mut(id).unwrap().failed = true;
            } else {
                self.aborted += 1;
                self.event("autocommit", "error");
            }
            return result;
        }
        if readonly {
            self.reads += 1;
            if let Some(id) = id {
                self.active.get_mut(id).unwrap().reads += 1;
            }
        } else {
            self.writes += 1;
            images.insert(self.applied, Arc::new(db));
            if let Some(id) = id {
                self.active.get_mut(id).unwrap().current = self.applied;
            } else {
                self.head = self.applied;
                self.version = self.applied;
                self.committed += 1;
                self.event("autocommit", "commit");
            }
        }
        result
    }
}

/// One predicate for ACL checks and the replicated executor, including the
/// exact accepted control grammar and statement-count restrictions.
pub fn is_control(text: &str) -> bool {
    matches!(parse_control(text), Ok(Some(_)))
}

const SNAP_MAGIC: &[u8; 8] = b"TITNSM01";
const GUARDED_SNAP_MAGIC: &[u8; 8] = b"TITNSM02";
const SNAP_LIMIT: usize = 1 << 30;

fn reserve_to(out: &mut Vec<u8>, total: usize) -> io::Result<()> {
    out.try_reserve_exact(total.saturating_sub(out.len()))
        .map_err(|_| io::Error::other("could not reserve transaction snapshot memory"))
}

struct SnapshotPart<'a> {
    out: &'a mut Vec<u8>,
    end: usize,
}

impl io::Write for SnapshotPart<'_> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        if data.len() > self.end.saturating_sub(self.out.len()) {
            return Err(bad("transaction image differs from its encoded length"));
        }
        self.out.extend_from_slice(data);
        Ok(data.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn take_part<'a>(cursor: &mut &'a [u8]) -> io::Result<&'a [u8]> {
    let (size, rest) = cursor
        .split_at_checked(8)
        .ok_or_else(|| bad("truncated transaction snapshot"))?;
    let size = usize::try_from(u64::from_le_bytes(size.try_into().unwrap()))
        .map_err(|_| bad("oversized transaction snapshot field"))?;
    let (part, tail) = rest
        .split_at_checked(size)
        .ok_or_else(|| bad("bad transaction snapshot length"))?;
    *cursor = tail;
    Ok(part)
}

fn validate_receipt(r: &Receipt, bytes: &[u8]) -> io::Result<Outcome> {
    if r.result_hash
        .is_some_and(|hash| hash[..] != Sha256::digest(bytes)[..])
    {
        return Err(bad("retry result hash mismatch"));
    }
    decode(bytes)
}

enum Control {
    Begin,
    Commit,
    Rollback,
    Save(String),
    Release(String),
    Restore(String),
}

fn parse_control(sql: &str) -> Result<Option<Control>, String> {
    let text = sql.trim();
    let text = text.strip_suffix(';').unwrap_or(text);
    let mut parts = text.split_ascii_whitespace();
    let Some(verb) = parts.next() else {
        return Err("empty statement".into());
    };
    let verb = verb.to_ascii_uppercase();
    if !matches!(
        verb.as_str(),
        "BEGIN" | "COMMIT" | "ROLLBACK" | "SAVEPOINT" | "RELEASE" | "START" | "CANCEL"
    ) {
        return Ok(None);
    }
    let rest = parts
        .take(4)
        .map(str::to_ascii_uppercase)
        .collect::<Vec<_>>();
    let words = rest.iter().map(String::as_str).collect::<Vec<_>>();
    let name = |s: &str| -> Result<String, String> {
        if s.len() <= 64
            && s.bytes()
                .enumerate()
                .all(|(i, b)| b.is_ascii_alphabetic() || b == b'_' || (i > 0 && b.is_ascii_digit()))
        {
            Ok(s.into())
        } else {
            Err("invalid savepoint identifier".into())
        }
    };
    Ok(Some(match (verb.as_str(), words.as_slice()) {
        ("BEGIN", [] | ["TRANSACTION"] | ["WORK"]) | ("START", ["TRANSACTION"]) => Control::Begin,
        ("COMMIT", [] | ["TRANSACTION"] | ["WORK"]) => Control::Commit,
        ("ROLLBACK" | "CANCEL", [] | ["TRANSACTION"] | ["WORK"]) => Control::Rollback,
        ("ROLLBACK", ["TO", n] | ["TO", "SAVEPOINT", n]) => Control::Restore(name(n)?),
        ("SAVEPOINT", [n]) => Control::Save(name(n)?),
        ("RELEASE", [n] | ["SAVEPOINT", n]) => Control::Release(name(n)?),
        _ => {
            return Err("invalid transaction control syntax; send one statement per request".into())
        }
    }))
}

fn control(status: &str) -> Outcome {
    Ok(json!({"status":status,"rows":[],"columns":[],"affected":0}))
}

fn locate(points: &[(String, u64)], name: &str) -> Result<usize, String> {
    points
        .iter()
        .rposition(|(n, _)| n == name)
        .ok_or_else(|| "3B001 unknown savepoint".into())
}
fn valid_id(id: &str) -> bool {
    !id.trim().is_empty() && id.len() <= MAX_TOKEN && !id.chars().any(char::is_control)
}
fn optional_id<'a>(command: &'a Value, key: &str) -> Result<Option<&'a str>, String> {
    match command.get(key) {
        None|Some(Value::Null)=>Ok(None),
        Some(Value::String(id)) if valid_id(id)=>Ok(Some(id.as_str())),
        _=>Err(format!("{key} must be a non-empty string of at most {MAX_TOKEN} bytes without control characters")),
    }
}

// Observational wall-clock only. Never staged, hashed or replicated.
#[derive(Serialize)]
struct ApplyProfile {
    index: u64,
    clone_and_expire_us: u64,
    execute_and_receipt_us: u64,
    logical_image_encode_us: u64,
    logical_image_bytes: usize,
    incremental: bool,
    incremental_payload_bytes: usize,
    incremental_reanchored: bool,
    image_hash_and_dedup_us: u64,
    gc_and_metadata_us: u64,
    metadata_value_bytes: usize,
    metadata_key_bytes: usize,
    durable_store_us: u64,
    publish_us: u64,
}

/// A single owner serializes application of the committed Raft prefix. Clients
/// may concurrently hold many transactions, never references to this object.
pub struct Engine {
    store: Store,
    #[cfg(feature = "convergence-typed-one-voter-lab")]
    lab_scope: Option<String>,
    state: State,
    images: Images,
    blocks: Blocks,
    last_apply: Option<ApplyProfile>,
    // Observability only; no digest affects SQL or Raft decisions.
    image_hashes: BTreeMap<u64, [u8; 32]>,
    image_sizes: BTreeMap<u64, usize>,
    overlay: Option<Overlay>,
    metadata: Option<metadata::Inventory>,
    incremental_enabled: bool,
    status_digest: OnceLock<[u8; 32]>,
    // Volatile, serial-quorum reads only. Never serialized or shared with apply.
    prepared_reads: Option<sql::ReadPlans>,
}

enum EngineMode {
    Ordinary,
    #[cfg(feature = "convergence-typed-one-voter-lab")]
    Lab { scope: String, init: bool },
}

impl Engine {
    pub fn open(dir: impl AsRef<Path>) -> io::Result<Self> {
        Self::open_mode(dir, EngineMode::Ordinary)
    }

    fn open_mode(dir: impl AsRef<Path>, mode: EngineMode) -> io::Result<Self> {
        let store = Store::open(dir)?;
        let ordinary = matches!(&mode, EngineMode::Ordinary);
        #[cfg(feature = "convergence-typed-one-voter-lab")]
        let lab_scope = match &mode {
            EngineMode::Ordinary => None,
            EngineMode::Lab { scope, .. } => Some(scope.clone()),
        };
        let (state, overlay, metadata) = match mode {
            EngineMode::Ordinary => incremental::read_meta(&store)?,
            #[cfg(feature = "convergence-typed-one-voter-lab")]
            EngineMode::Lab { scope, init } => {
                let mut store = store;
                let state = lab::boot(&mut store, &scope, init)?;
                return Self::load(store, state, None, None, ordinary, lab_scope);
            }
        };
        #[cfg(feature = "convergence-typed-one-voter-lab")]
        return Self::load(store, state, overlay, metadata, ordinary, lab_scope);
        #[cfg(not(feature = "convergence-typed-one-voter-lab"))]
        return Self::load(store, state, overlay, metadata, ordinary);
    }

    fn load(
        store: Store,
        state: State,
        overlay: Option<Overlay>,
        metadata: Option<metadata::Inventory>,
        ordinary: bool,
        #[cfg(feature = "convergence-typed-one-voter-lab")] lab_scope: Option<String>,
    ) -> io::Result<Self> {
        state.check()?;
        for r in &state.receipts {
            let _ = validate_receipt(r, &required(&store, &result_key(r.index))?)?;
        }
        let mut images = Images::new();
        let mut blocks = Blocks::default();
        for index in state.reachable() {
            let db = if let Some(overlay) = &overlay {
                overlay.load(&store, &mut blocks)?
            } else if index == 0 {
                Database::default()
            } else {
                decode(&blocks.load(&store, index, required(&store, &image_key(index))?)?)?
            };
            db.check()
                .map_err(|why| bad(format!("invalid database image {index}: {why}")))?;
            images.insert(index, Arc::new(db));
        }
        let mut image_hashes = BTreeMap::new();
        let mut image_sizes = BTreeMap::new();
        for (index, db) in &images {
            let bytes = encode(db)?;
            image_hashes.insert(*index, Sha256::digest(&bytes).into());
            image_sizes.insert(*index, bytes.len());
        }
        Ok(Self {
            store,
            #[cfg(feature = "convergence-typed-one-voter-lab")]
            lab_scope,
            state,
            images,
            blocks,
            last_apply: None,
            image_hashes,
            image_sizes,
            incremental_enabled: overlay.is_some() || metadata.is_some(),
            metadata,
            overlay,
            status_digest: OnceLock::new(),
            prepared_reads: (ordinary && std::env::var("TITAN_PREPARED_READS").as_deref() == Ok("1"))
                .then(sql::ReadPlans::default),
        })
    }

    fn is_lab(&self) -> bool {
        #[cfg(feature = "convergence-typed-one-voter-lab")]
        { self.lab_scope.is_some() }
        #[cfg(not(feature = "convergence-typed-one-voter-lab"))]
        { false }
    }

    fn unsupported_in_lab(&self) -> io::Result<()> {
        if self.is_lab() {
            Err(bad("this physical or snapshot operation is unavailable in typed one-voter mode"))
        } else {
            Ok(())
        }
    }

    /// Enable the experimental physical row projection on this local voter.
    /// This changes no replicated decisions or logical snapshot bytes.
    pub fn enable_incremental(&mut self) {
        if !self.is_lab() { self.incremental_enabled = true; }
    }

    fn read_args(command: &Value) -> Result<(&str, &[Value]), String> {
        if command.get("type").is_some_and(|t| t != "sql")
            || optional_id(command, "tx")?.is_some()
            || optional_id(command, "request_id")?.is_some()
            || ["guarded_request", "guarded_request_id", "session", "timeout_entries"]
                .iter()
                .any(|key| command.get(key).is_some())
        {
            return Err("only untagged autocommit queries can use a read barrier".into());
        }
        let text = command
            .get("sql")
            .and_then(Value::as_str)
            .ok_or("sql string required")?;
        if !sql::is_read(text) {
            return Err("read barrier requires read-only SQL".into());
        }
        let params = match command.get("params") {
            None | Some(Value::Null) => &[][..],
            Some(Value::Array(v)) => v.as_slice(),
            _ => return Err("params must be an array".into()),
        };
        Ok((text, params))
    }

    /// Requires the same fresh, applied fence as read_committed. Capture
    /// exactly one committed head, never a transaction's private image.
    /// No Arc<Database> or Arc<Table> leaves the actor.
    pub fn capture_indexed_read(&self, command: &Value) -> Option<(u64, sql::IndexedView)> {
        let (text, params) = Self::read_args(command).ok()?;
        let head = self.state.head;
        let view = self.images[&head].capture_indexed(text, params)?;
        Some((head, view))
    }

    /// Evaluate only a verified autocommit read on this visible image. The
    /// caller must establish leadership with a fresh quorum AND apply the
    /// resulting read barrier before invoking this, in the same actor turn.
    /// No transaction, lease entry, tagged retry, or side effect is implied.
    pub fn read_committed(&self, command: &Value) -> Outcome {
        let (text, params) = Self::read_args(command)?;
        let db = self.images[&self.state.head].as_ref();
        #[cfg(feature = "convergence-typed-one-voter-lab")]
        if self.is_lab() {
            return sql::typed_serving_read(db, text, params);
        }
        if let Some(cache) = &self.prepared_reads {
            return cache.read(db, text, params);
        }
        sql::run(&mut db.clone(), text, params)
    }

    /// Canonical logical image, independent of physical page placement,
    /// WAL/checkpoint state, local telemetry, and Arc sharing. The actor owns
    /// the committed-prefix barrier; an in-progress transaction is replicated
    /// state too and must survive compaction along with its savepoints.
    pub fn export_snapshot(&self) -> io::Result<Vec<u8>> {
        self.export_snapshot_with_limit(SNAP_LIMIT)?
            .ok_or_else(|| bad("transaction snapshot exceeds storage limit"))
    }

    /// Produce the identical canonical image, or defer exclusively for size.
    /// Preflight pinned image lengths without encoding/copying those images.
    /// All unexpected encode, storage, and integrity errors remain errors.
    pub fn export_snapshot_with_limit(&self, max_bytes: usize) -> io::Result<Option<Vec<u8>>> {
        self.unsupported_in_lab()?;
        self.state.check()?;
        let limit = max_bytes.min(SNAP_LIMIT);
        let versions = self.state.reachable();
        let meta = encode(&self.state)?;
        let mut minimum = SNAP_MAGIC
            .len()
            .saturating_add(32 + 8)
            .saturating_add(meta.len());
        for v in versions.iter().copied().filter(|v| *v != 0) {
            let size = self
                .image_sizes
                .get(&v)
                .ok_or_else(|| bad("missing snapshot image length"))?;
            if !self.images.contains_key(&v) {
                return Err(bad("missing in-memory snapshot image"));
            }
            minimum = minimum.saturating_add(8).saturating_add(*size);
        }
        // Even a refused checkpoint must not mask receipt corruption. Read
        // and validate each bounded receipt, releasing its payload before the
        // next; no collection of large receipts is kept for preflight.
        for r in &self.state.receipts {
            let bytes = required(&self.store, &result_key(r.index))?;
            let _ = validate_receipt(r, &bytes)?;
            minimum = minimum.saturating_add(8).saturating_add(bytes.len());
        }
        if minimum > limit {
            return Ok(None);
        }
        let mut out = Vec::new();
        reserve_to(&mut out, minimum)?;
        out.extend_from_slice(if self.state.guarded_format {
            GUARDED_SNAP_MAGIC
        } else {
            SNAP_MAGIC
        });
        out.extend_from_slice(&(meta.len() as u64).to_le_bytes());
        out.extend_from_slice(&meta);
        for v in versions.into_iter().filter(|v| *v != 0) {
            let size = self.image_sizes[&v];
            out.extend_from_slice(&(size as u64).to_le_bytes());
            let end = out.len() + size;
            serde_json::to_writer(
                SnapshotPart { out: &mut out, end },
                self.images[&v].as_ref(),
            )
            .map_err(|e| bad(format!("cannot encode transaction snapshot: {e}")))?;
            if out.len() != end {
                return Err(bad("short transaction snapshot image"));
            }
        }
        for r in &self.state.receipts {
            let bytes = required(&self.store, &result_key(r.index))?;
            let _ = validate_receipt(r, &bytes)?;
            if bytes.len() > limit.saturating_sub(out.len().saturating_add(8 + 32)) {
                return Err(bad(
                    "transaction receipt changed size after snapshot preflight",
                ));
            }
            let needed = out.len() + 8 + bytes.len() + 32;
            reserve_to(&mut out, needed)?;
            out.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
            out.extend_from_slice(&bytes);
        }
        let digest = Sha256::digest(&out);
        out.extend_from_slice(&digest);
        Ok(Some(out))
    }

    /// Atomically replace the local transaction projection. The Raft store
    /// must persist its snapshot first, then retry this step during recovery
    /// when its snapshot index exceeds the engine's durable applied index.
    pub fn install_snapshot(&mut self, index: u64, data: &[u8]) -> io::Result<()> {
        self.unsupported_in_lab()?;
        if index < self.state.applied {
            return Err(bad("snapshot predates applied index"));
        }
        if data.len() < SNAP_MAGIC.len() + 32
            || data.len() > SNAP_LIMIT
            || (!data.starts_with(SNAP_MAGIC) && !data.starts_with(GUARDED_SNAP_MAGIC))
        {
            return Err(bad("unsupported transaction snapshot"));
        }
        let guarded_snapshot = data.starts_with(GUARDED_SNAP_MAGIC);
        if self.state.guarded_format && !guarded_snapshot {
            return Err(bad(
                "cannot replace guarded receipt state with a legacy snapshot",
            ));
        }
        let (body, digest) = data.split_at(data.len() - 32);
        if Sha256::digest(body)[..] != *digest {
            return Err(bad("bad transaction snapshot checksum"));
        }
        if index == self.state.applied {
            return if self.export_snapshot()? == data {
                Ok(())
            } else {
                Err(bad("conflicting snapshot at applied index"))
            };
        }
        let mut cursor = &body[SNAP_MAGIC.len()..];
        let meta = take_part(&mut cursor)?;
        let state: State = decode(meta)?;
        state.check()?;
        if state.applied != index
            || state.guarded_format != guarded_snapshot
            || encode(&state)? != meta
        {
            return Err(bad("snapshot metadata or index mismatch"));
        }
        let mut images = Images::new();
        let mut blocks = Blocks::default();
        let mut image_hashes = BTreeMap::new();
        let mut image_sizes = BTreeMap::new();
        let mut batch = Batch::new();
        for version in state.reachable() {
            let db = if version == 0 {
                Database::default()
            } else {
                let bytes = take_part(&mut cursor)?;
                let db: Database = decode(bytes)?;
                db.check()
                    .map_err(|why| bad(format!("invalid snapshot image {version}: {why}")))?;
                if encode(&db)? != bytes {
                    return Err(bad("non-canonical snapshot image"));
                }
                let digest = Sha256::digest(bytes).into();
                let record = blocks.stage(version, bytes.to_vec(), digest, &mut batch)?;
                batch.push((image_key(version), Some(record)));
                db
            };
            let bytes = encode(&db)?;
            image_hashes.insert(version, Sha256::digest(&bytes).into());
            image_sizes.insert(version, bytes.len());
            images.insert(version, Arc::new(db));
        }
        for receipt in &state.receipts {
            let bytes = take_part(&mut cursor)?;
            let _ = validate_receipt(receipt, bytes)?;
            batch.push((result_key(receipt.index), Some(bytes.to_vec())));
        }
        if !cursor.is_empty() {
            return Err(bad("trailing bytes in transaction snapshot"));
        }
        if let Some(overlay) = &self.overlay {
            overlay.clear(&self.store, &mut batch)?;
        }
        let old_physical: Vec<u64> = match &self.overlay {
            Some(o) => vec![o.anchor],
            None => self.images.keys().copied().collect(),
        };
        for version in old_physical {
            if version != 0 && !images.contains_key(&version) {
                batch.push((image_key(version), None));
            }
        }
        for r in &self.state.receipts {
            if !state.receipts.iter().any(|next| r.index == next.index) {
                batch.push((result_key(r.index), None));
            }
        }
        blocks.reclaim(&self.blocks, &state.reachable(), &mut batch);
        let next_overlay = if self.overlay.is_some() && state.head != 0 && state.active.is_empty() {
            Some(Overlay::new(state.head, image_hashes[&state.head]))
        } else {
            None
        };
        let next_metadata = if self.metadata.is_some() {
            Some(metadata::replace(&self.store, &state, next_overlay.as_ref(), &mut batch)?)
        } else {
            if let Some(overlay) = &next_overlay {
                overlay.write_meta(&state, &mut batch)?;
            } else {
                self.write_meta(&state, meta.to_vec(), &mut batch)?;
            }
            None
        };
        self.store.apply(&batch)?;
        self.metadata = next_metadata;
        self.blocks = blocks;
        self.last_apply = None;
        self.overlay = next_overlay;
        self.status_digest = OnceLock::new();
        self.images = images;
        self.image_hashes = image_hashes;
        self.image_sizes = image_sizes;
        self.state = state;
        Ok(())
    }

    pub fn applied_index(&self) -> u64 {
        self.state.applied
    }
    pub fn enable_checkpoint_generations(&mut self) -> io::Result<()> {
        self.unsupported_in_lab()?;
        self.store.enable_checkpoint_generations()
    }

    pub fn begin_checkpoint_generation(
        &mut self,
        budget: crate::storage::CheckpointBudget,
    ) -> io::Result<crate::storage::CheckpointCapture> {
        self.store.begin_checkpoint_generation(budget)
    }

    pub fn publish_checkpoint_generation(
        &mut self,
        prepared: crate::storage::PreparedCheckpoint,
    ) -> io::Result<crate::storage::CheckpointResult> {
        self.store.publish_checkpoint_generation(prepared)
    }

    pub fn checkpoint_status(&self) -> crate::storage::CheckpointStatus {
        self.store.checkpoint_status()
    }

    pub fn note_checkpoint_cleanup_pending(&mut self) {
        self.store.note_checkpoint_cleanup_pending();
    }

    pub fn publish_checkpoint_deferred(
        &mut self,
        prepared: crate::storage::PreparedCheckpoint,
    ) -> (
        io::Result<crate::storage::CheckpointResult>,
        crate::storage::CheckpointRetirement,
    ) {
        self.store.publish_checkpoint_deferred(prepared)
    }

    pub fn abort_checkpoint_generation(&mut self) -> io::Result<()> {
        self.store.abort_checkpoint_generation()
    }

    pub fn checkpoint(&mut self) -> io::Result<()> {
        self.unsupported_in_lab()?;
        self.store.checkpoint()
    }

    pub fn checkpoint_if_needed(&mut self, max_wal_bytes: u64) -> io::Result<bool> {
        self.unsupported_in_lab()?;
        self.store.checkpoint_if_needed(max_wal_bytes)
    }

    pub fn stats(&self) -> Value {
        let s = &self.state;
        let (page_layout, inspector_error) = match self.store.page_layout(64) {
            Ok(pages) => (pages, None),
            Err(error) => (vec![], Some(error.to_string())),
        };
        let active = s
            .active
            .iter()
            .map(|(id, t)| {
                json!({
                    "id":id,"snapshot":t.snapshot,"expires_at":t.expires_at,"reads":t.reads,
                    "writes":t.current!=t.base,"failed":t.failed,"savepoints":t.points.len()
                })
            })
            .collect::<Vec<_>>();
        let hash = match self.image_hashes.get(&s.head).copied() {
            Some(hash) => Ok(hash),
            None => match self.status_digest.get() {
                Some(hash) => Ok(*hash),
                None => canonical_digest(self.images[&s.head].as_ref()).map(|hash| {
                    let _ = self.status_digest.set(hash);
                    hash
                }),
            },
        };
        let (hash, hash_error) = match hash {
            Ok(hash) => (Some(hash.iter().map(|b| format!("{b:02x}")).collect::<String>()), None),
            Err(error) => (None, Some(error.to_string())),
        };
        json!({
            "data_sha256":hash,"data_hash_error":hash_error,
            "incremental_sql":self.incremental_enabled,
            "incremental_metadata":self.metadata.is_some(),
            "prepared_reads":self.prepared_reads.as_ref().map(sql::ReadPlans::stats),
            "incremental_overlay":self.overlay.as_ref().map(|o| json!({"anchor":o.anchor,"rows":o.rows,"indexes":o.indexes,"payload_bytes":o.payload_bytes})),
            "applied_index":s.applied,"version":s.version,"versions":self.images.len(),
            "committed":s.committed,"aborted":s.aborted,"expired":s.expired,"conflicts":s.conflicts,
            "reads":s.reads,"writes":s.writes,"deduplicated":s.deduplicated,
            "isolation":"serializable","locks":[],"active":active,"history":s.history,
            "index_layout":self.store.index_layout(64),"page_layout":page_layout,"inspector_error":inspector_error,
            "last_local_apply": self.last_apply, "storage":self.store.stats(),"catalog":self.images[&s.head].catalog()
        })
    }

    // Publish the format marker in the same atomic batch as the first guarded
    // result and its effects. Old readers see no v1 metadata and fail closed.
    fn write_meta(&self, state: &State, data: Vec<u8>, batch: &mut Batch) -> io::Result<()> {
        #[cfg(feature = "convergence-typed-one-voter-lab")]
        if let Some(scope) = &self.lab_scope {
            return lab::push(scope, state, batch);
        }
        if state.guarded_format && !self.state.guarded_format {
            batch.push((META.to_vec(), None));
        }
        let key = if state.guarded_format {
            GUARDED_META
        } else {
            META
        };
        batch.push((key.to_vec(), Some(data)));
        Ok(())
    }

    fn plan_incremental(
        &self,
        state: &State,
        command: &Value,
    ) -> Option<Result<(Value, Option<sql::PointWrite>), String>> {
        if !self.incremental_enabled
            || self.state.head == 0
            || !self.state.active.is_empty()
            || !state.active.is_empty()
            || command.get("type").and_then(Value::as_str) != Some("sql")
            || optional_id(command, "tx").ok()?.is_some()
        {
            return None;
        }
        let text = command.get("sql").and_then(Value::as_str)?;
        // SQL statements resembling transaction controls must still use the
        // engine's original control parser, including its error handling.
        if !matches!(parse_control(text), Ok(None)) {
            return None;
        }
        let params = match command.get("params") {
            None | Some(Value::Null) => &[][..],
            Some(Value::Array(v)) => v.as_slice(),
            _ => return None,
        };
        if self.overlay.as_ref().is_some_and(Overlay::should_reanchor) {
            return None;
        }
        let planned = self.images[&self.state.head].plan_point(text, params)?;
        if let Ok((_, Some(write))) = &planned {
            if !Overlay::supports(write) {
                return None;
            }
        }
        Some(planned)
    }

    fn cached(&self, receipt: &Receipt, command: &Value) -> io::Result<Outcome> {
        let hash: [u8; 32] = Sha256::digest(encode(command)?).into();
        if hash != receipt.hash {
            return Ok(Err("request_id reused with a different command".into()));
        }
        validate_receipt(receipt, &required(&self.store, &result_key(receipt.index))?)
    }

    /// The outer error is fatal: stop serving, reopen storage and reconcile with
    /// the committed log. The inner error is a durable logical rejection.
    pub fn apply(&mut self, index: u64, command: &Value) -> io::Result<Outcome> {
        #[cfg(feature = "convergence-typed-one-voter-lab")]
        if self.is_lab() && !command.is_null() {
            crate::typed_lab::protocol::validate_engine_command(command)?;
        }
        let guarded = command.get("guarded_request").and_then(Value::as_bool) == Some(true);
        let id = optional_id(command, "request_id");
        let window = if guarded {
            (|| -> Result<Option<retry_window::RetryWindow<'_>>, String> {
                let raw = id
                    .as_ref()
                    .map_err(Clone::clone)?
                    .ok_or("REQUEST_ID_MALFORMED: missing guarded ID")?;
                if command.get("type").and_then(Value::as_str) != Some("sql")
                    || command.get("tx").is_some()
                    || command.get("timeout_entries").is_some()
                    || command
                        .get("sql")
                        .and_then(Value::as_str)
                        .is_none_or(|sql| is_control(sql) || sql::is_read(sql))
                {
                    return Err(
                        "REQUEST_ID_MALFORMED: expected a standalone mutating SQL statement".into(),
                    );
                }
                retry_window::parse_internal(raw)
                    .map_err(|e| e.to_string())?
                    .map(Some)
                    .ok_or_else(|| retry_window::GuardError::Malformed.to_string())
            })()
        } else {
            Ok(None)
        };
        let previous = id.as_ref().ok().and_then(|id| *id).and_then(|id| {
            self.state
                .receipts
                .iter()
                .find(|r| r.guarded == guarded && r.id == id)
        });
        if index <= self.state.applied {
            return match previous {
                Some(r) if r.index <= index => self.cached(r, command),
                _ => Ok(Err("entry already applied; receipt unavailable".into())),
            };
        }
        if self.state.applied.checked_add(1) != Some(index) {
            return Err(bad(format!(
                "non-contiguous applied index: expected {}, got {index}",
                self.state.applied + 1
            )));
        }
        use std::time::Instant;
        let start = Instant::now();
        let mut state = self.state.clone();
        let mut images = self.images.clone();
        let mut batch = Batch::new();
        state.applied = index;
        state.expire();
        let prepared = Instant::now();
        let admission = window.and_then(|w| {
            if previous.is_none() {
                if let Some(window) = w {
                    window.admit_new(index).map_err(|e| e.to_string())?;
                }
            }
            Ok(())
        });
        let mut point = None;
        let result = match (previous, id, admission) {
            (_, Err(message), _) | (_, _, Err(message)) => Err(message),
            (Some(receipt), _, _) => {
                let answer = self.cached(receipt, command)?;
                state.deduplicated += 1;
                answer
            }
            (None, id, Ok(())) => {
                if guarded {
                    state.guarded_format = true;
                }
                let answer = match self.plan_incremental(&state, command) {
                    Some(Ok((result, write))) => {
                        state.writes += 1;
                        state.head = index;
                        state.version = index;
                        state.committed += 1;
                        state.event("autocommit", "commit");
                        point = Some(write);
                        Ok(result)
                    }
                    Some(Err(error)) => {
                        state.aborted += 1;
                        state.event("autocommit", "error");
                        Err(error)
                    }
                    None => state.execute(command, &mut images),
                };
                if let Ok(Some(id)) = id {
                    let hash = Sha256::digest(encode(command)?).into();
                    if state.receipts.len() >= RETRIES {
                        if let Some(old) = state.receipts.pop_front() {
                            batch.push((result_key(old.index), None));
                        }
                    }
                    // Wall-clock timings are node-local data, not a replicated
                    // decision. Keep them out of replayable responses.
                    let mut durable = answer.clone();
                    if let Ok(value) = &mut durable {
                        if let Some(plan) = value.get_mut("plan").and_then(Value::as_array_mut) {
                            for step in plan {
                                if let Some(obj) = step.as_object_mut() {
                                    obj.remove("elapsed_us");
                                    // Local temporary I/O may trigger a physical
                                    // retry without changing rows or semantics.
                                    if obj.get("operator").and_then(Value::as_str)
                                        == Some("External Merge Sort")
                                    {
                                        obj.insert("operator".into(), Value::from("Sort"));
                                    }
                                    if let Some(Value::String(detail)) = obj.get_mut("detail") {
                                        if let Some(base) = detail.strip_suffix(
                                            " | in-memory retry after temporary sort I/O failure",
                                        ) {
                                            *detail = base.into();
                                        }
                                        if detail.ends_with(" spill runs") {
                                            if let Some((base, _)) = detail.rsplit_once(" | ") {
                                                *detail = base.into();
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                    let bytes = encode(&durable)?;
                    state.receipts.push_back(Arc::new(Receipt {
                        id: id.to_owned(),
                        guarded,
                        index,
                        hash,
                        result_hash: Some(Sha256::digest(&bytes).into()),
                    }));
                    batch.push((result_key(index), Some(bytes)));
                }
                answer
            }
        };
        let executed = Instant::now();
        let mut encoded = executed;
        let mut logical_image_bytes = 0;
        let mut incremental_payload_bytes = 0;
        let mut incremental_reanchored = false;
        let is_incremental = point.is_some();
        let old_head = self.state.head;
        let mut image_hashes = self.image_hashes.clone();
        let mut image_sizes = self.image_sizes.clone();
        let mut blocks = self.blocks.clone();
        let mut overlay = self.overlay.clone();
        let live = state.reachable();

        if let Some(write) = &point {
            // Validate and stage against the old visible image. No row, index
            // or logical-version change is visible to the caller before fsync.
            let db = self.images[&old_head].as_ref();
            let size = image_sizes[&old_head];
            let next_size = match write {
                Some(write) => db.point_image_size(size, write).map_err(bad)?,
                None => size,
            };
            if next_size > SNAP_LIMIT {
                return Err(bad("transaction image exceeds storage limit"));
            }
            image_sizes.insert(index, next_size);
            if let Some(digest) = image_hashes.get(&old_head).copied().filter(|_| write.is_none()) {
                image_hashes.insert(index, digest);
            }
            let target = overlay.get_or_insert_with(|| Overlay::new(old_head, self.image_hashes[&old_head]));
            incremental_payload_bytes = target.stage(&self.store, db, write.as_ref(), &mut batch)?;
        } else {
            // A successful BEGIN pins the current logical image; a non-point
            // write creates another. Re-anchor atomically before either is
            // made visible. No-op controls, replays or errors keep V3 intact.
            let materialize = overlay.is_some() && (state.head != old_head || !state.active.is_empty());
            let mut store_images = Vec::new();
            if images.contains_key(&index) {
                store_images.push(index);
            }
            let old_physical = match &overlay {
                Some(current) if materialize => {
                    incremental_reanchored = true;
                    current.clear(&self.store, &mut batch)?;
                    if live.contains(&old_head) && current.anchor != old_head {
                        store_images.push(old_head);
                    }
                    let anchor = current.anchor;
                    overlay = None;
                    vec![anchor]
                }
                Some(_) => vec![],
                None => self.images.keys().copied().collect(),
            };
            for version in store_images {
                let data = encode(images[&version].as_ref())?;
                logical_image_bytes += data.len();
                encoded = Instant::now();
                let digest = Sha256::digest(&data).into();
                image_hashes.insert(version, digest);
                image_sizes.insert(version, data.len());
                let data = blocks.stage(version, data, digest, &mut batch)?;
                batch.push((image_key(version), Some(data)));
            }
            if overlay.is_none() {
                let mut reclaim = materialize;
                for version in old_physical {
                    if !live.contains(&version) && version != 0 {
                        reclaim = true;
                        batch.push((image_key(version), None));
                    }
                }
                if reclaim {
                    blocks.reclaim(&self.blocks, &live, &mut batch);
                }
                if materialize && state.head != 0 && state.active.is_empty() {
                    let digest = image_hashes.get(&state.head).copied()
                        .ok_or_else(|| bad("missing materialized anchor digest"))?;
                    overlay = Some(Overlay::new(state.head, digest));
                }
            }
        }
        let staged = Instant::now();
        let meta_start = batch.len();
        let next_metadata = if self.metadata.is_some() {
            Some(metadata::stage(self, &state, overlay.as_ref(), &mut batch)?)
        } else {
            if let Some(overlay) = &overlay {
                overlay.write_meta(&state, &mut batch)?;
            } else {
                self.write_meta(&state, encode(&state)?, &mut batch)?;
            }
            None
        };
        // Include tombstone keys. Results and row/index records are
        // separate; the WAL frame size is measured at the Store boundary.
        let metadata_value_bytes = batch[meta_start..].iter()
            .map(|(_, v)| v.as_ref().map_or(0, Vec::len)).sum();
        let metadata_key_bytes = batch[meta_start..].iter().map(|(k, _)| k.len()).sum();
        let serialized = Instant::now();
        // Ordinary calls are durable here. A consumed, privately staged
        // engine cannot be observed again until the whole group is fenced.
        self.store.stage_or_apply(batch)?;
        let persisted = Instant::now();
        if let Some(write) = point {
            // The point branch is allowed only with no remaining user snapshot
            // pins; no Arc is exposed to clients. Drop the self-owned shadow
            // reference so applying a point never clones the table or its rows.
            let mut db = images.remove(&old_head).ok_or_else(|| bad("missing point source"))?;
            self.images.clear();
            if let Some(write) = write {
                Arc::get_mut(&mut db)
                    .ok_or_else(|| bad("incremental database image unexpectedly shared"))?
                    .apply_point(&write)
                    .map_err(bad)?;
            }
            images.insert(index, db);
        }
        images.retain(|version, _| live.contains(version));
        image_hashes.retain(|version, _| live.contains(version));
        image_sizes.retain(|version, _| live.contains(version));
        self.image_hashes = image_hashes;
        self.image_sizes = image_sizes;
        self.blocks = blocks;
        self.overlay = overlay;
        self.metadata = next_metadata;
        if state.head != old_head {
            self.status_digest = OnceLock::new();
        }
        self.images = images;
        self.state = state;
        self.last_apply = Some(ApplyProfile {
            index,
            clone_and_expire_us: prepared.duration_since(start).as_micros() as u64,
            execute_and_receipt_us: executed.duration_since(prepared).as_micros() as u64,
            logical_image_encode_us: encoded.duration_since(executed).as_micros() as u64,
            logical_image_bytes,
            incremental: is_incremental,
            incremental_payload_bytes,
            incremental_reanchored,
            image_hash_and_dedup_us: staged.duration_since(encoded).as_micros() as u64,
            metadata_value_bytes,
            metadata_key_bytes,
            gc_and_metadata_us: serialized.duration_since(staged).as_micros() as u64,
            durable_store_us: persisted.duration_since(serialized).as_micros() as u64,
            publish_us: persisted.elapsed().as_micros() as u64,
        });
        Ok(result)
    }
}
