//! Private process driver for a bounded, single-group replicated point engine.
//! Not a network server. The trusted parent owns authenticated pipe routing,
//! failpoint controls and diagnostics. See docs/phase5_replicated_points.md.
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, BufRead, Write};
use std::path::Path;
use titan::phase4_storage::{RecordStore, Transaction};
use titan::raft::{Entry, Raft, Role, Rpc, Stable};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const VOTERS: [u64; 3] = [1, 2, 3];
const MAX_LOG: u64 = 256;
const MAX_OPS: usize = 8;
const META: &[u8] = b"P5/point/1";
fn key(namespace: u8, id: u64) -> [u8; 9] {
    let mut k = [namespace; 9];
    k[1..].copy_from_slice(&id.to_be_bytes());
    k
}
fn read<T: serde::de::DeserializeOwned>(t: &mut Transaction, k: &[u8]) -> Result<Option<T>> {
    Ok(t.get(k)?.map(|v| serde_json::from_slice(&v)).transpose()?)
}
fn put<T: Serialize>(t: &mut Transaction, k: &[u8], v: &T) -> Result<()> {
    Ok(t.put(k, &serde_json::to_vec(v)?)?)
}

#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum Op {
    Read { key: u64 },
    Check { key: u64, value: i64 },
    Absent { key: u64 },
    Set { key: u64, value: i64 },
    Delete { key: u64 },
    Transfer { from: u64, to: u64, amount: i64 },
}
#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
struct Command {
    id: u64,
    ops: Vec<Op>,
}
type Values = BTreeMap<u64, Option<i64>>;
#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
struct Receipt {
    id: u64,
    first_index: u64,
    status: String,
    values: Values,
}
#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
struct Saved {
    command: Command,
    receipt: Receipt,
}

impl Command {
    fn valid(&self) -> bool {
        self.id != 0 && !self.ops.is_empty() && self.ops.len() <= MAX_OPS
    }
    fn decode(value: &Value) -> Result<Self> {
        let c: Self = serde_json::from_value(value.clone())?;
        if !c.valid() {
            return Err("invalid log command".into());
        }
        Ok(c)
    }
    fn keys(&self) -> BTreeSet<u64> {
        let mut keys = BTreeSet::new();
        for op in &self.ops {
            match *op {
                Op::Read { key }
                | Op::Check { key, .. }
                | Op::Absent { key }
                | Op::Set { key, .. }
                | Op::Delete { key } => {
                    keys.insert(key);
                }
                Op::Transfer { from, to, .. } => {
                    keys.extend([from, to]);
                }
            }
        }
        keys
    }
    // A transaction runs on a private overlay. Abort discards every earlier
    // mutation, including a successful transfer before a failing assertion.
    fn execute(&self, first_index: u64, before: &Values) -> Receipt {
        let mut v = before.clone();
        let mut status = "ok";
        for op in &self.ops {
            match *op {
                Op::Read { .. } => {}
                Op::Check { key, value } => {
                    if v[&key] != Some(value) {
                        status = "conflict";
                        break;
                    }
                }
                Op::Absent { key } => {
                    if v[&key].is_some() {
                        status = "conflict";
                        break;
                    }
                }
                Op::Set { key, value } => {
                    v.insert(key, Some(value));
                }
                Op::Delete { key } => {
                    v.insert(key, None);
                }
                Op::Transfer { from, to, amount } => {
                    let (Some(a), Some(b)) = (v[&from], v[&to]) else {
                        status = "missing";
                        break;
                    };
                    if amount <= 0 || from == to || a < amount || b < 0 {
                        status = "invalid_transfer";
                        break;
                    }
                    let Some(sum) = b.checked_add(amount) else {
                        status = "overflow";
                        break;
                    };
                    v.insert(from, Some(a - amount));
                    v.insert(to, Some(sum));
                }
            }
        }
        Receipt {
            id: self.id,
            first_index,
            status: status.to_owned(),
            values: if status == "ok" { v } else { before.clone() },
        }
    }
    fn apply(self, index: u64, t: &mut Transaction) -> Result<Receipt> {
        let rid = key(b'r', self.id);
        if let Some(old) = read::<Saved>(t, &rid)? {
            if old.command == self {
                return Ok(old.receipt);
            }
            return Ok(Receipt {
                id: self.id,
                first_index: old.receipt.first_index,
                status: "id_reused".into(),
                values: BTreeMap::new(),
            });
        }
        let mut before = Values::new();
        for id in self.keys() {
            before.insert(id, read(t, &key(b'd', id))?);
        }
        let receipt = self.execute(index, &before);
        for (&id, value) in &receipt.values {
            if value != &before[&id] {
                let k = key(b'd', id);
                match value {
                    Some(v) => put(t, &k, v)?,
                    None => t.delete(&k)?,
                }
            }
        }
        put(
            t,
            &rid,
            &Saved {
                command: self,
                receipt: receipt.clone(),
            },
        )?;
        Ok(receipt)
    }
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Meta {
    group: u64,
    voter: u64,
    term: u64,
    vote: Option<u64>,
    commit: u64,
    last: u64,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Boundary {
    BeforeAppend,
    AfterAppend,
    BeforeApply,
    AfterApply,
}
#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum Input {
    Tick,
    Deliver { from: u64, rpc: Rpc },
    Propose { command: Command },
    Audit,
    Arm { boundary: Boundary },
}
struct Worker {
    group: u64,
    db: RecordStore,
    raft: Raft,
    pending: BTreeMap<u64, (u64, Value)>,
    armed: Option<Boundary>,
}
impl Worker {
    fn open(path: &Path, group: u64, voter: u64, mode: &str) -> Result<Self> {
        if group == 0 || !VOTERS.contains(&voter) {
            return Err("invalid voter identity".into());
        }
        match mode {
            "init" => {
                std::fs::create_dir(path)?;
                #[cfg(unix)]
                std::fs::File::open(path.canonicalize()?.parent().ok_or("no parent")?)?
                    .sync_all()?;
            }
            "recover" if path.join("titan.meta").is_file() && path.join("titan.wal").is_file() => {}
            _ => {
                return Err(
                    "choose init for an absent directory or recover for existing data".into(),
                )
            }
        }
        let db = RecordStore::open(path)?;
        let mut t = db.begin()?;
        let mut stable = Stable::default();
        if mode == "init" {
            if db.stats()?.keys != 1 {
                return Err("not an empty voter store".into());
            }
            put(
                &mut t,
                META,
                &Meta {
                    group,
                    voter,
                    term: 0,
                    vote: None,
                    commit: 0,
                    last: 0,
                },
            )?;
        } else {
            let m: Meta = read(&mut t, META)?.ok_or("no voter metadata")?;
            if m.group != group || m.voter != voter || m.last > MAX_LOG {
                return Err("wrong group, voter or log length".into());
            }
            stable.current_term = m.term;
            stable.voted_for = m.vote;
            stable.commit_index = m.commit;
            for i in 1..=m.last {
                let e: Entry = read(&mut t, &key(b'l', i))?.ok_or("missing durable entry")?;
                if !e.command.is_null() {
                    Command::decode(&e.command)?;
                }
                stable.log.push(e);
            }
        }
        t.commit()?;
        let raft = Raft::try_new(voter, VOTERS.to_vec(), stable, group)?;
        let w = Self {
            group,
            db,
            raft,
            pending: BTreeMap::new(),
            armed: None,
        };
        w.audit()?;
        Ok(w)
    }

    fn header(&self) -> Meta {
        let s = &self.raft.stable;
        Meta {
            group: self.group,
            voter: self.raft.id,
            term: s.current_term,
            vote: s.voted_for,
            commit: s.commit_index,
            last: s.last_index(),
        }
    }
    // Deliberately O(log length), only for recovery and explicit diagnostics.
    // Verify every physically persisted record against the committed prefix.
    fn audit(&self) -> Result<Value> {
        let s = &self.raft.stable;
        s.validate(&VOTERS)?;
        let mut t = self.db.begin()?;
        if read::<Meta>(&mut t, META)? != Some(self.header()) {
            return Err("metadata mismatch".into());
        }
        let mut data = BTreeMap::<u64, i64>::new();
        let mut saved = BTreeMap::<u64, Saved>::new();
        for (off, e) in s.log.iter().enumerate() {
            let i = off as u64 + 1;
            if read::<Entry>(&mut t, &key(b'l', i))?.as_ref() != Some(e) {
                return Err("log mismatch".into());
            }
            if i > s.commit_index || e.command.is_null() {
                continue;
            }
            let command = Command::decode(&e.command)?;
            if saved.contains_key(&command.id) {
                continue;
            }
            let before = command
                .keys()
                .into_iter()
                .map(|k| (k, data.get(&k).copied()))
                .collect();
            let receipt = command.execute(i, &before);
            for (&k, &v) in &receipt.values {
                match v {
                    Some(value) => {
                        data.insert(k, value);
                    }
                    None => {
                        data.remove(&k);
                    }
                }
            }
            saved.insert(command.id, Saved { command, receipt });
        }
        for (&id, expected) in &saved {
            if read::<Saved>(&mut t, &key(b'r', id))?.as_ref() != Some(expected) {
                return Err("receipt mismatch".into());
            }
        }
        for (&id, &expected) in &data {
            if read::<i64>(&mut t, &key(b'd', id))? != Some(expected) {
                return Err("value mismatch".into());
            }
        }
        if self.db.stats()?.keys != 2 + s.log.len() + data.len() + saved.len() {
            return Err("extra durable keys".into());
        }
        t.commit()?;
        Ok(
            json!({"log":s.log,"data":data,"receipts":saved.values().map(|v|&v.receipt).collect::<Vec<_>>()}),
        )
    }

    fn step(&mut self, input: Input) -> Result<Value> {
        let old = self.header();
        let mut replaced = None;
        let mut proposal = None;
        let mut audit = None;
        let mut error = None;
        let packets = match input {
            Input::Audit => {
                audit = Some(self.audit()?);
                vec![]
            }
            Input::Arm { boundary } => {
                self.armed = Some(boundary);
                vec![]
            }
            Input::Tick => self.raft.tick(),
            Input::Deliver { from, rpc } => {
                if !VOTERS.contains(&from) || from == old.voter {
                    return Err("unknown sender".into());
                }
                match &rpc {
                    Rpc::InstallSnapshot { .. } | Rpc::SnapshotAck { .. } => {
                        return Err("point snapshots unsupported".into())
                    }
                    Rpc::AppendEntries {
                        prev_index,
                        entries,
                        ..
                    } => {
                        if entries.len() > 32
                            || prev_index.saturating_add(entries.len() as u64) > MAX_LOG
                        {
                            return Err("append exceeds point bound".into());
                        }
                        // Retain at most the first candidate replacement;
                        // a rejected RPC changing only term rewrites zero entries.
                        for (offset, entry) in entries.iter().enumerate() {
                            if !entry.command.is_null() {
                                Command::decode(&entry.command)?;
                            }
                            let i = prev_index + offset as u64 + 1;
                            if let Some(local) = self.raft.stable.entry(i) {
                                if entry != local && replaced.is_none() {
                                    replaced = Some((i, local.clone()));
                                }
                            }
                        }
                    }
                    _ => {}
                }
                self.raft.step(from, rpc)
            }
            Input::Propose { command } => {
                if !command.valid() {
                    error = Some("invalid_command");
                    vec![]
                } else if old.last >= MAX_LOG - 12 {
                    error = Some("capacity");
                    vec![]
                } else {
                    let v = serde_json::to_value(command)?;
                    match self.raft.propose(v.clone()) {
                        Some((i, p)) => {
                            self.pending.insert(i, (old.term, v));
                            proposal = Some(i);
                            p
                        }
                        None => {
                            error = Some("not_leader");
                            vec![]
                        }
                    }
                }
            }
        };
        let m = self.header();
        if m.last > MAX_LOG || m.commit < old.commit || m.commit > m.last {
            return Err("log bound or commit invariant".into());
        }
        if self.raft.role != Role::Leader || m.term != old.term {
            self.pending.clear();
        }
        let mut completed = vec![];
        let mut appended = 0;
        let mut removed = 0;
        if self.raft.take_dirty() {
            let s = &self.raft.stable;
            let mut first = old.last + 1;
            if let Some((i, prev)) = replaced {
                if s.entry(i) != Some(&prev) {
                    first = i;
                }
            }
            if first <= old.commit || m.last < old.commit {
                return Err("would truncate committed prefix".into());
            }
            let mut tx = self.db.begin()?;
            put(&mut tx, META, &m)?;
            for i in first..=m.last {
                put(
                    &mut tx,
                    &key(b'l', i),
                    s.entry(i).ok_or("missing new entry")?,
                )?;
                appended += 1;
            }
            for i in m.last + 1..=old.last {
                tx.delete(&key(b'l', i))?;
                removed += 1;
            }
            for i in old.commit + 1..=m.commit {
                let e = s.entry(i).ok_or("committing a hole")?;
                if e.command.is_null() {
                    continue;
                }
                let outcome = Command::decode(&e.command)?.apply(i, &mut tx)?;
                if let Some((term, v)) = self.pending.remove(&i) {
                    if term != m.term || e.term != term || v != e.command {
                        return Err("pending proposal mismatch".into());
                    }
                    completed.push(json!({"index":i,"receipt":outcome}));
                }
            }
            // Never send packets or publish an acknowledgment before the
            // entire delta (including dedup and commit index) is durable.
            let apply = m.commit > old.commit;
            let append = appended > 0;
            match self.armed {
                Some(Boundary::BeforeAppend) if append => std::process::exit(81),
                Some(Boundary::BeforeApply) if apply => std::process::exit(83),
                _ => {}
            }
            tx.commit()?;
            match self.armed {
                Some(Boundary::AfterAppend) if append => std::process::exit(82),
                Some(Boundary::AfterApply) if apply => std::process::exit(84),
                _ => {}
            }
        } else if old != m {
            return Err("stable change without dirty flag".into());
        }
        let stats = self.db.stats()?;
        Ok(json!({"state":m,"role":self.raft.role,"packets":packets,
                  "proposal":proposal,"completed":completed,"error":error,
                  "audit":audit,"appended":appended,"removed":removed,
                  "sequence":stats.sequence,"wal_bytes":stats.wal_bytes}))
    }
}

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if args.len() != 4 {
        return Err(
            "usage: phase5_replicated_points init|recover DIRECTORY GROUP_ID VOTER_ID".into(),
        );
    }
    let mut w = Worker::open(
        Path::new(&args[1]),
        args[2].parse()?,
        args[3].parse()?,
        &args[0],
    )?;
    let mut output = io::stdout().lock();
    for line in io::stdin().lock().lines() {
        let line = line?;
        if line.len() > 1024 * 1024 {
            return Err("control input too large".into());
        }
        let result = w.step(serde_json::from_str(&line)?)?;
        serde_json::to_writer(&mut output, &result)?;
        output.write_all(b"\n")?;
        output.flush()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;
    #[test]
    fn refuses_wrong_identity_missing_files_and_orphan_records() -> Result<()> {
        let root = tempdir()?;
        let path = root.path().join("v1");
        assert!(Worker::open(&path, 44, 1, "recover").is_err());
        let w = Worker::open(&path, 44, 1, "init")?;
        assert!(Worker::open(&path, 44, 1, "init").is_err());
        drop(w);
        assert!(Worker::open(&path, 45, 1, "recover").is_err());
        assert!(Worker::open(&path, 44, 2, "recover").is_err());
        let w = Worker::open(&path, 44, 1, "recover")?;
        let mut t = w.db.begin()?;
        put(&mut t, &key(b'd', 1), &100i64)?;
        t.commit()?;
        drop(w);
        assert!(Worker::open(&path, 44, 1, "recover").is_err());
        Ok(())
    }

    #[test]
    fn invalid_command_does_not_consume_a_log_slot() -> Result<()> {
        let root = tempdir()?;
        let mut w = Worker::open(&root.path().join("v"), 33, 1, "init")?;
        let before = w.db.stats()?.sequence;
        for cmd in [
            Command {
                id: 0,
                ops: vec![Op::Read { key: 1 }],
            },
            Command { id: 1, ops: vec![] },
            Command {
                id: 1,
                ops: vec![Op::Read { key: 1 }; MAX_OPS + 1],
            },
        ] {
            let reply = w.step(Input::Propose { command: cmd })?;
            assert_eq!(reply["error"], "invalid_command");
            assert_eq!(reply["sequence"], before);
            assert_eq!(reply["state"]["last"], 0);
        }
        Ok(())
    }
    #[test]
    fn same_fence_atomic_overlay_and_dedup_survive_reopen() -> Result<()> {
        let root = tempdir()?;
        let db = RecordStore::open(root.path())?;
        let mut t = db.begin()?;
        let init = Command {
            id: 1,
            ops: vec![Op::Set { key: 1, value: 20 }, Op::Set { key: 2, value: 40 }],
        };
        init.apply(1, &mut t)?;
        let move_funds = Op::Transfer {
            from: 1,
            to: 2,
            amount: 10,
        };
        let rejected = Command {
            id: 2,
            ops: vec![move_funds.clone(), Op::Check { key: 1, value: 20 }],
        };
        let original = rejected.clone().apply(2, &mut t)?;
        assert_eq!(original.status, "conflict");
        assert_eq!(original.values[&1], Some(20));
        let send = Command {
            id: 3,
            ops: vec![move_funds],
        };
        let first = send.clone().apply(3, &mut t)?;
        assert_eq!(first.values[&1], Some(10));
        assert_eq!(send.clone().apply(4, &mut t)?, first);
        t.commit()?;
        drop(db);
        let db = RecordStore::open(root.path())?;
        let mut t = db.begin()?;
        assert_eq!(send.apply(5, &mut t)?, first);
        assert_eq!(rejected.apply(6, &mut t)?, original);
        assert_eq!(read::<i64>(&mut t, &key(b'd', 1))?, Some(10));
        assert_eq!(read::<i64>(&mut t, &key(b'd', 2))?, Some(50));
        assert_eq!(
            Command {
                id: 2,
                ops: vec![Op::Delete { key: 2 }]
            }
            .apply(7, &mut t)?
            .status,
            "id_reused"
        );
        assert_eq!(read::<i64>(&mut t, &key(b'd', 2))?, Some(50));
        t.commit()?;
        Ok(())
    }

    #[test]
    fn operation_bounds_fit_one_atomic_publish_batch() -> Result<()> {
        // Exercise the overlay and Store limit, NOT an assertion that Raft
        // replicated this many entries. All 4,096 referenced keys are distinct.
        let root = tempdir()?;
        let db = RecordStore::open(root.path())?;
        let mut seed = db.begin()?;
        for i in 1..=MAX_LOG {
            for k in 0..MAX_OPS as u64 {
                let from = 2 * (i * MAX_OPS as u64 + k);
                put(&mut seed, &key(b'd', from), &i64::MAX)?;
                put(&mut seed, &key(b'd', from + 1), &0i64)?;
            }
        }
        seed.commit()?;
        let mut t = db.begin()?;
        put(&mut t, META, &vec![0u8; 256])?;
        for i in 1..=MAX_LOG {
            let cmd = Command {
                id: i,
                ops: (0..MAX_OPS as u64)
                    .map(|k| {
                        let from = 2 * (i * MAX_OPS as u64 + k);
                        Op::Transfer {
                            from,
                            to: from + 1,
                            amount: i64::MAX,
                        }
                    })
                    .collect(),
            };
            put(&mut t, &key(b'l', i), &cmd)?;
            assert_eq!(cmd.apply(i, &mut t)?.status, "ok");
        }
        t.commit()?;
        assert_eq!(db.stats()?.keys, 2 + (2 + 2 * MAX_OPS) * MAX_LOG as usize);
        Ok(())
    }
}
