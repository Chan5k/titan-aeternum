//! Serializable **point** transactions over an independent TITAN byte store.
//!
//! The only durable data is a format marker and the current value of each key.
//! An ordinary commit writes one Store frame for the final write set, not a
//! database image. Undo records are volatile: they serve registered snapshots
//! in this process only. No uncommitted value is ever sent to Store.
//!
//! This is an opt-in embedded API, not a replacement for the SQL/Raft image
//! protocol. Use a separate directory. Do not mix raw Store writes into it.

use crate::storage::{BatchOp, StorageStats, Store};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io::{self, ErrorKind, Result};
use std::ops::Bound::{Excluded, Unbounded};
use std::path::Path;
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};

/// 4050 bytes fit the existing page header; one byte selects our namespace.
pub const MAX_KEY_BYTES: usize = 4049;
pub const MAX_VALUE_BYTES: usize = 1 << 20;
pub const MAX_TOUCHED_KEYS: usize = 8192;
/// Sum of final non-deleted *values*; keys are bounded separately.
pub const MAX_WRITE_BYTES: usize = 16 << 20;
/// Backpressure rather than invalidating a slow reader or growing indefinitely.
/// Bytes count the retained physical keys and values, not allocator overhead.
pub const MAX_HISTORY_BYTES: usize = 64 << 20;
pub const MAX_HISTORY_VERSIONS: usize = 65_536;
const FORMAT_KEY: &[u8] = &[0];
const FORMAT: &[u8] = b"TITAN/point-mvcc/1";

fn invalid(msg: &'static str) -> io::Error {
    io::Error::new(ErrorKind::InvalidInput, msg)
}
fn retry(msg: &'static str) -> io::Error {
    io::Error::new(ErrorKind::WouldBlock, msg)
}
fn unavailable() -> io::Error {
    io::Error::other("record store unavailable; drop all handles and recover before retry")
}

type Value = Option<Vec<u8>>; // None means absent. Some(vec![]) is a real record.
type Key = Arc<[u8]>;
type Versions = BTreeMap<u64, Value>;
fn bytes(key: &[u8], value: &Value) -> usize {
    key.len() + value.as_ref().map_or(0, Vec::len)
}

struct State {
    disk: Store,
    epoch: u64,
    failed: bool,
    // Snapshot sequence -> number of transactions (including read-only).
    pins: BTreeMap<u64, usize>,
    // Key -> (sequence which replaced this value -> *previous* value).
    history: BTreeMap<Key, Versions>,
    // Every retained entry appears once, ordered by replacement sequence.
    retire: VecDeque<(u64, Key)>,
    history_bytes: usize,
}

impl State {
    fn unpin(&mut self, snapshot: u64) {
        let n = self.pins.get_mut(&snapshot).expect("registered snapshot");
        *n -= 1;
        if *n == 0 {
            self.pins.remove(&snapshot);
        }
        let floor = self.pins.first_key_value().map_or(self.epoch, |(&s, _)| s);
        while self.retire.front().is_some_and(|(seq, _)| *seq <= floor) {
            let (seq, k) = self.retire.pop_front().expect("checked retirement");
            let chain = self.history.get_mut(&k).expect("retained key");
            let prev = chain.remove(&seq).expect("retained value");
            self.history_bytes -= bytes(&k, &prev);
            if chain.is_empty() {
                self.history.remove(&k);
            }
        }
    }

    fn changed_after(&self, key: &[u8], snapshot: u64) -> bool {
        self.history
            .get(key)
            .and_then(Versions::last_key_value)
            .is_some_and(|(&seq, _)| seq > snapshot)
    }

    fn read_at(&self, key: &[u8], snapshot: u64) -> Result<Value> {
        // The first change strictly AFTER the snapshot saved the value seen
        // at the snapshot, including absence. Otherwise latest is still valid.
        if let Some((_, old)) = self
            .history
            .get(key)
            .and_then(|chain| chain.range((Excluded(snapshot), Unbounded)).next())
        {
            return Ok(old.clone());
        }
        self.disk.try_get(key)
    }

    fn publish(&mut self, writes: Vec<BatchOp>) -> Result<u64> {
        let next = self
            .epoch
            .checked_add(1)
            .ok_or_else(|| io::Error::other("record sequence exhausted"))?;
        let mut old = Vec::new();
        let mut size = self.history_bytes;
        if let Some((&newest, _)) = self.pins.last_key_value() {
            for (key, _) in &writes {
                // All remaining readers already have a saved predecessor?
                // No snapshot needs another copy, even on a hot key.
                if self.changed_after(key, newest) {
                    continue;
                }
                let value = self.disk.try_get(key)?;
                size += bytes(key, &value);
                if size > MAX_HISTORY_BYTES || old.len() + self.retire.len() >= MAX_HISTORY_VERSIONS
                {
                    return Err(retry("history full; release older snapshots before retry"));
                }
                old.push((Key::from(key.as_slice()), value));
            }
        }
        // No volatile history or publication before the existing WAL sync
        // and sequence fence. An I/O error can mean outcome unknown.
        self.failed = true;
        self.disk.apply(&writes)?;
        for (k, v) in old {
            self.history.entry(k.clone()).or_default().insert(next, v);
            self.retire.push_back((next, k));
        }
        self.history_bytes = size;
        self.epoch = next;
        self.failed = false;
        Ok(next)
    }
}

/// Clones share a process-local reader/writer latch and the Store's file lock.
/// Transactions can overlap. Point reads share a read lock; begin, validation,
/// durable commits, pin retirement and explicit checkpoints are exclusive.
#[derive(Clone)]
pub struct RecordStore(Arc<RwLock<State>>);

impl RecordStore {
    /// Initialize a fresh store or recover a previously marked one. A raw
    /// Store including an older SQL snapshot is not implicitly reinterpreted.
    pub fn open(dir: impl AsRef<Path>) -> Result<Self> {
        let mut disk = Store::open(dir)?;
        match disk.try_get(FORMAT_KEY)?.as_deref() {
            Some(FORMAT) => {}
            None if disk.stats().sequence == 0 && disk.stats().keys == 0 => {
                disk.apply(&[(FORMAT_KEY.to_vec(), Some(FORMAT.to_vec()))])?;
            }
            _ => {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    "not a TITAN point store; use a separate directory",
                ))
            }
        }
        Ok(Self(Arc::new(RwLock::new(State {
            epoch: disk.stats().sequence,
            disk,
            failed: false,
            history: BTreeMap::new(),
            pins: BTreeMap::new(),
            retire: VecDeque::new(),
            history_bytes: 0,
        }))))
    }

    fn read(&self) -> Result<RwLockReadGuard<'_, State>> {
        let guard = self.0.read().map_err(|_| unavailable())?;
        if guard.failed {
            return Err(unavailable());
        }
        Ok(guard)
    }

    fn write(&self) -> Result<RwLockWriteGuard<'_, State>> {
        let guard = self.0.write().map_err(|_| unavailable())?;
        if guard.failed {
            return Err(unavailable());
        }
        Ok(guard)
    }

    pub fn begin(&self) -> Result<Transaction> {
        let mut s = self.write()?;
        let snapshot = s.epoch;
        *s.pins.entry(snapshot).or_default() += 1;
        Ok(Transaction {
            db: self.clone(),
            snapshot,
            pinned: true,
            touched: BTreeSet::new(),
            writes: BTreeMap::new(),
            value_bytes: 0,
        })
    }

    /// Physical statistics; includes one marker key and its initial commit.
    pub fn stats(&self) -> Result<StorageStats> {
        Ok(self.read()?.disk.stats())
    }

    pub fn retained_versions(&self) -> Result<usize> {
        Ok(self.read()?.retire.len())
    }

    /// Explicit full-generation checkpoint. No read snapshot depends on the
    /// old pages, so the existing Store may replace them while pins exist.
    pub fn checkpoint(&self) -> Result<()> {
        let mut s = self.write()?;
        s.failed = true;
        s.disk.checkpoint()?;
        s.failed = false;
        Ok(())
    }
}

/// Dropping without committing aborts. InvalidInput rejects only that operation,
/// leaving previously staged changes intact. No range/predicate reads.
#[must_use = "dropping a transaction without commit aborts its writes"]
pub struct Transaction {
    db: RecordStore,
    snapshot: u64,
    pinned: bool,
    touched: BTreeSet<Vec<u8>>,
    writes: BTreeMap<Vec<u8>, Value>,
    value_bytes: usize,
}

impl Transaction {
    pub fn snapshot(&self) -> u64 {
        self.snapshot
    }

    fn key(&self, key: &[u8]) -> Result<Vec<u8>> {
        if key.len() > MAX_KEY_BYTES {
            return Err(invalid("record key exceeds page limit"));
        }
        let mut physical = Vec::with_capacity(key.len() + 1);
        physical.push(1);
        physical.extend_from_slice(key);
        if self.touched.len() == MAX_TOUCHED_KEYS && !self.touched.contains(&physical) {
            return Err(invalid("transaction point-key limit exceeded"));
        }
        Ok(physical)
    }

    pub fn get(&mut self, key: &[u8]) -> Result<Value> {
        let k = self.key(key)?;
        let s = self.db.read()?;
        if let Some(v) = self.writes.get(&k) {
            return Ok(v.clone());
        }
        let v = s.read_at(&k, self.snapshot)?;
        self.touched.insert(k);
        Ok(v)
    }

    pub fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        self.stage(key, Some(value))
    }

    pub fn delete(&mut self, key: &[u8]) -> Result<()> {
        self.stage(key, None)
    }

    fn stage(&mut self, key: &[u8], value: Option<&[u8]>) -> Result<()> {
        let k = self.key(key)?;
        let n = value.map_or(0, <[u8]>::len);
        if n > MAX_VALUE_BYTES {
            return Err(invalid("value exceeds record limit"));
        }
        let replaced = self
            .writes
            .get(&k)
            .and_then(Option::as_ref)
            .map_or(0, Vec::len);
        let total = self.value_bytes - replaced + n;
        if total > MAX_WRITE_BYTES {
            return Err(invalid("transaction value budget exceeded"));
        }
        self.value_bytes = total;
        self.touched.insert(k.clone());
        self.writes.insert(k, value.map(<[u8]>::to_vec));
        Ok(())
    }

    /// A read-only transaction serializes at begin and returns that sequence.
    /// A writer validates every point (even blind writes and absent reads).
    /// WouldBlock means no commit: retry the entire transaction with a fresh
    /// snapshot. After an uncertain disk error reopen and reconcile first.
    pub fn commit(mut self) -> Result<u64> {
        let mut s = self.db.write()?;
        let changed = !self.writes.is_empty()
            && self
                .touched
                .iter()
                .any(|k| s.changed_after(k, self.snapshot));
        // Validate BEFORE releasing the pin: it might be the only reference
        // to an intervening delete/insert. Do not retain undo for ourselves.
        self.pinned = false;
        s.unpin(self.snapshot);
        if changed {
            return Err(retry("serializable point conflict"));
        }
        if self.writes.is_empty() {
            return Ok(self.snapshot);
        }
        s.publish(std::mem::take(&mut self.writes).into_iter().collect())
    }
}

impl Drop for Transaction {
    fn drop(&mut self) {
        if self.pinned {
            if let Ok(mut s) = self.db.0.write() {
                s.unpin(self.snapshot);
            }
        }
    }
}
