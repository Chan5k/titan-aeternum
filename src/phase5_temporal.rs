//! Bounded bitemporal point history on the embedded Phase IV RecordStore.
//! One correction = one immutable event, one updated per-key interval index,
//! and one head update, in a single committed transaction. No SQL or Raft.
//! Never access a temporal directory with another writer, including raw
//! RecordStore or Store. Clone this handle for concurrent use.

use crate::phase4_storage::{RecordStore, Transaction};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::io::{self, ErrorKind, Result};
use std::path::Path;

pub const MAX_KEY_BYTES: usize = 256;
pub const MAX_VALUE_BYTES: usize = 4096;
pub const MAX_CORRECTIONS_PER_KEY: usize = 256;
pub const MAX_REVISIONS: u64 = 8192;

// Logical keys inside RecordStore, not raw Store keys. Namespaces never overlap.
const HEAD: &[u8] = &[0];
const INDEX: u8 = 1;
const EVENT: u8 = 2;
const FORMAT: &[u8] = b"TITAN/temporal/1";
// RecordStore's format marker and our initial head, each one WAL transaction.
// Checkpointing does not advance this sequence.
const INITIAL_SEQUENCE: u64 = 2;
const STAMP_BYTES: usize = 24;

/// revision is commit order in this directory, NOT Unix time.
/// The payload applies on [valid_from, valid_to) in the caller's own unit.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TemporalEntry {
    pub revision: u64,
    pub valid_from: i64,
    pub valid_to: i64,
    pub value: Vec<u8>,
}

/// All fields refer to the same snapshot. None is absence, not an empty value.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TemporalLookup {
    pub watermark: u64,
    pub as_of: u64,
    pub entry: Option<TemporalEntry>,
}

/// Ordered by binary key. Rows are (key, winning correction) pairs.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TemporalProjection {
    pub watermark: u64,
    pub as_of: u64,
    pub valid_at: i64,
    pub rows: Vec<(Vec<u8>, TemporalEntry)>,
}

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
struct Stamp {
    revision: u64,
    from: i64,
    to: i64,
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(ErrorKind::InvalidInput, message)
}

fn corrupt(message: &'static str) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, message)
}

fn read_number<const N: usize>(data: &mut &[u8]) -> Result<[u8; N]> {
    let (field, rest) = data
        .split_first_chunk::<N>()
        .ok_or_else(|| corrupt("truncated temporal field"))?;
    *data = rest;
    Ok(*field)
}

impl Stamp {
    fn covers(self, valid_at: i64) -> bool {
        self.from <= valid_at && valid_at < self.to
    }

    fn encode(self, bytes: &mut Vec<u8>) {
        bytes.extend(self.revision.to_be_bytes());
        bytes.extend(self.from.to_be_bytes());
        bytes.extend(self.to.to_be_bytes());
    }

    fn decode(bytes: &mut &[u8], watermark: u64) -> Result<Self> {
        let stamp = Self {
            revision: u64::from_be_bytes(read_number(bytes)?),
            from: i64::from_be_bytes(read_number(bytes)?),
            to: i64::from_be_bytes(read_number(bytes)?),
        };
        if !(1..=watermark).contains(&stamp.revision) || stamp.from >= stamp.to {
            return Err(corrupt("invalid temporal stamp"));
        }
        Ok(stamp)
    }
}

fn index_key(key: &[u8]) -> Result<Vec<u8>> {
    if !(1..=MAX_KEY_BYTES).contains(&key.len()) {
        return Err(invalid("temporal key must be 1..=256 bytes"));
    }
    Ok([&[INDEX][..], key].concat())
}

fn event_key(revision: u64) -> [u8; 9] {
    let mut bytes = [EVENT; 9];
    bytes[1..].copy_from_slice(&revision.to_be_bytes());
    bytes
}

fn write_head(tx: &mut Transaction, revision: u64) -> Result<()> {
    tx.put(HEAD, &[FORMAT, &revision.to_be_bytes()].concat())
}

fn read_head(tx: &mut Transaction) -> Result<u64> {
    let raw = tx
        .get(HEAD)?
        .ok_or_else(|| corrupt("missing temporal head"))?;
    let mut tail = raw
        .strip_prefix(FORMAT)
        .ok_or_else(|| corrupt("not a supported TITAN temporal directory"))?;
    let revision = u64::from_be_bytes(read_number(&mut tail)?);
    if !tail.is_empty() || revision > MAX_REVISIONS || revision + INITIAL_SEQUENCE != tx.snapshot()
    {
        return Err(corrupt("temporal head and physical sequence disagree"));
    }
    Ok(revision)
}

fn resolve_as_of(watermark: u64, as_of: Option<u64>) -> Result<u64> {
    let revision = as_of.unwrap_or(watermark);
    if revision > watermark {
        return Err(invalid(
            "requested revision is newer than the committed watermark",
        ));
    }
    Ok(revision)
}

fn read_index(tx: &mut Transaction, index: &[u8], watermark: u64) -> Result<Vec<Stamp>> {
    let Some(raw) = tx.get(index)? else {
        return Ok(Vec::new());
    };
    if raw.is_empty()
        || raw.len() > STAMP_BYTES * MAX_CORRECTIONS_PER_KEY
        || raw.len() % STAMP_BYTES != 0
    {
        return Err(corrupt("invalid temporal index length"));
    }
    let mut bytes = raw.as_slice();
    let mut stamps = Vec::with_capacity(bytes.len() / STAMP_BYTES);
    let mut previous = 0;
    while !bytes.is_empty() {
        let stamp = Stamp::decode(&mut bytes, watermark)?;
        if stamp.revision <= previous {
            return Err(corrupt("out-of-order temporal index"));
        }
        previous = stamp.revision;
        stamps.push(stamp);
    }
    Ok(stamps)
}

struct Event {
    key: Vec<u8>,
    stamp: Stamp,
    value: Vec<u8>,
}

impl Event {
    fn entry(self) -> TemporalEntry {
        TemporalEntry {
            revision: self.stamp.revision,
            valid_from: self.stamp.from,
            valid_to: self.stamp.to,
            value: self.value,
        }
    }

    fn load(tx: &mut Transaction, revision: u64) -> Result<Self> {
        let raw = tx
            .get(&event_key(revision))?
            .ok_or_else(|| corrupt("missing temporal event"))?;
        let mut bytes = raw.as_slice();
        let stamp = Stamp::decode(&mut bytes, revision)?;
        let key_len = usize::from(u16::from_be_bytes(read_number(&mut bytes)?));
        if revision != stamp.revision
            || !(1..=MAX_KEY_BYTES).contains(&key_len)
            || bytes.len() < key_len
            || bytes.len() - key_len > MAX_VALUE_BYTES
        {
            return Err(corrupt("invalid temporal event"));
        }
        let (key, value) = bytes.split_at(key_len);
        Ok(Self {
            key: key.to_vec(),
            stamp,
            value: value.to_vec(),
        })
    }

    fn indexed(tx: &mut Transaction, key: &[u8], stamp: Stamp) -> Result<TemporalEntry> {
        let event = Self::load(tx, stamp.revision)?;
        if event.key != key || event.stamp != stamp {
            return Err(corrupt("temporal event and interval index disagree"));
        }
        Ok(event.entry())
    }
}

#[derive(Clone)]
pub struct TemporalStore(RecordStore);

impl TemporalStore {
    /// Opens an exclusive local store. An unrelated nonempty point store is rejected.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let store = RecordStore::open(path)?;
        let mut tx = store.begin()?;
        if tx.snapshot() == 1 && store.stats()?.keys == 1 {
            write_head(&mut tx, 0)?;
        } else {
            read_head(&mut tx)?;
        }
        tx.commit()?;
        Ok(Self(store))
    }

    pub fn watermark(&self) -> Result<u64> {
        read_head(&mut self.0.begin()?)
    }

    /// The physical snapshot retains the entirety of the immutable event log.
    pub fn checkpoint(&self) -> Result<()> {
        self.0.checkpoint()
    }

    /// Latest matching revision wins; non-overlapping intervals remain valid.
    /// Writers serialize via HEAD validation. A conflict returns WouldBlock.
    pub fn correct(&self, key: &[u8], valid_from: i64, valid_to: i64, value: &[u8]) -> Result<u64> {
        self.append(key, valid_from, valid_to, value, None)
    }

    /// Compare-and-append against the *global* head. A stale expected head
    /// rejects even after changes to other keys. Never retry I/O errors blindly:
    /// drop all handles, reopen and reconcile history after an uncertain result.
    pub fn correct_if_current(
        &self,
        key: &[u8],
        valid_from: i64,
        valid_to: i64,
        value: &[u8],
        expected_watermark: u64,
    ) -> Result<u64> {
        self.append(key, valid_from, valid_to, value, Some(expected_watermark))
    }

    fn append(
        &self,
        key: &[u8],
        from: i64,
        to: i64,
        value: &[u8],
        expected: Option<u64>,
    ) -> Result<u64> {
        let index = index_key(key)?;
        if from >= to {
            return Err(invalid("valid_from must precede valid_to"));
        }
        if value.len() > MAX_VALUE_BYTES {
            return Err(invalid("temporal value exceeds 4096 bytes"));
        }
        let mut tx = self.0.begin()?;
        let head = read_head(&mut tx)?;
        if expected.is_some_and(|e| e != head) {
            return Err(io::Error::new(
                ErrorKind::WouldBlock,
                "temporal head changed; refresh before retry",
            ));
        }
        if head == MAX_REVISIONS {
            return Err(invalid("temporal store is full; no revisions evicted"));
        }
        let stamps = read_index(&mut tx, &index, head)?;
        if stamps.len() == MAX_CORRECTIONS_PER_KEY {
            return Err(invalid(
                "temporal key history is full; no revisions evicted",
            ));
        }
        let revision = head + 1;
        let stamp = Stamp { revision, from, to };
        let id = event_key(revision);
        if tx.get(&id)?.is_some() {
            return Err(corrupt("temporal revision already occupied"));
        }
        let mut record = Vec::with_capacity(STAMP_BYTES + 2 + key.len() + value.len());
        stamp.encode(&mut record);
        record.extend((key.len() as u16).to_be_bytes());
        record.extend_from_slice(key);
        record.extend_from_slice(value);
        let mut encoded = Vec::with_capacity(STAMP_BYTES * (stamps.len() + 1));
        for previous in stamps {
            previous.encode(&mut encoded);
        }
        stamp.encode(&mut encoded);
        tx.put(&id, &record)?;
        tx.put(&index, &encoded)?;
        write_head(&mut tx, revision)?;
        tx.commit()?;
        Ok(revision)
    }

    /// Some(0) is empty prehistory. None resolves to the current snapshot.
    /// Reject future revisions, even for a missing key, rather than silently
    /// returning the latest state. No history is evicted at capacity.
    pub fn lookup(&self, key: &[u8], valid_at: i64, as_of: Option<u64>) -> Result<TemporalLookup> {
        let index = index_key(key)?;
        let mut tx = self.0.begin()?;
        let watermark = read_head(&mut tx)?;
        let as_of = resolve_as_of(watermark, as_of)?;
        let stamps = read_index(&mut tx, &index, watermark)?;
        let end = stamps.partition_point(|s| s.revision <= as_of);
        let entry = stamps[..end]
            .iter()
            .rev()
            .copied()
            .find(|s| s.covers(valid_at))
            .map(|s| Event::indexed(&mut tx, key, s))
            .transpose()?;
        Ok(TemporalLookup {
            watermark,
            as_of,
            entry,
        })
    }

    pub fn query(
        &self,
        key: &[u8],
        valid_at: i64,
        as_of: Option<u64>,
    ) -> Result<Option<TemporalEntry>> {
        Ok(self.lookup(key, valid_at, as_of)?.entry)
    }

    /// All original corrections for one key in ascending transaction order.
    pub fn history(&self, key: &[u8]) -> Result<Vec<TemporalEntry>> {
        let index = index_key(key)?;
        let mut tx = self.0.begin()?;
        let watermark = read_head(&mut tx)?;
        read_index(&mut tx, &index, watermark)?
            .into_iter()
            .map(|stamp| Event::indexed(&mut tx, key, stamp))
            .collect()
    }

    /// Rebuild the business-time view of *all* keys at one sealed revision.
    /// No interval index is consulted. Short read transactions only visit
    /// immutable log keys <= as_of; subsequent commits cannot affect this prefix.
    pub fn reconstruct(&self, valid_at: i64, as_of: Option<u64>) -> Result<TemporalProjection> {
        let watermark = self.watermark()?;
        let as_of = resolve_as_of(watermark, as_of)?;
        let mut rows = BTreeMap::new();
        for start in (1..=as_of).step_by(256) {
            let mut tx = self.0.begin()?;
            for revision in start..=(start + 255).min(as_of) {
                let mut event = Event::load(&mut tx, revision)?;
                if event.stamp.covers(valid_at) {
                    rows.insert(std::mem::take(&mut event.key), event.entry());
                }
            }
        }
        Ok(TemporalProjection {
            watermark,
            as_of,
            valid_at,
            rows: rows.into_iter().collect(),
        })
    }
}
