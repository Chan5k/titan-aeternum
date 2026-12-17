//! Physical V3 is a local encoding of a single committed SQL image. An
//! immutable, already durable V1/V2 image is its anchor. There is at most
//! one changed record per (table, PK) and per (table, UNIQUE, value), NOT
//! one record per mutation. Each carries its net transition from the anchor;
//! restoring an anchor value deletes the overlay entry. The serving indexes
//! are materialized from these records at open, not by re-executing SQL.
//!
//! The owner stages these operations together with the ordinary result records
//! and the transaction state in *one* Store::apply. No database or Store
//! mutation occurs here before its durability boundary. A pinned transaction,
//! schema change, or snapshot replacement can instead retire the overlay and
//! publish the regular logical image in the same batch.

use super::{
    bad, decode, encode, image_key, required, Batch, Blocks, Database, Engine, State, Store,
    GUARDED_META, META,
};
use crate::sql::PointWrite;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::io;

const V3: &[u8] = b"tx/state/3";
const RECORDS: &[u8] = b"tx/overlay/";
const ROW: &[u8] = b"tx/overlay/3/r/";
const UNIQUE: &[u8] = b"tx/overlay/3/i/";
const MAX_RECORDS: usize = 32_768;
const MAX_PAYLOAD_BYTES: u64 = 64 << 20;
const MAX_POINT_BYTES: usize = 128 << 10;
const MAX_TABLE_BYTES: usize = 256;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Metadata {
    format: u8,
    state: State,
    overlay: Overlay,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Overlay {
    pub(super) anchor: u64,
    pub(super) anchor_hash: [u8; 32],
    pub(super) rows: u64,
    pub(super) indexes: u64,
    pub(super) payload_bytes: u64,
    // Order-independent drift check over the current set of net records.
    // Not a signed commitment, not used as the logical data_sha256.
    pub(super) sums: [u64; 4],
}

#[derive(Serialize, Deserialize, PartialEq, Eq, Debug)]
#[serde(deny_unknown_fields)]
struct IndexChange {
    table: String,
    column: usize,
    value: String,
    before: Option<i64>,
    after: Option<i64>,
}

pub(super) fn canonical<T: DeserializeOwned + Serialize>(data: &[u8]) -> io::Result<T> {
    let v = decode(data)?;
    if encode(&v)? != data {
        return Err(bad("non-canonical incremental storage record"));
    }
    Ok(v)
}

// A bounded physical key also supports text UNIQUE values longer than a
// Store key. Compare the complete identity on every merge and at recovery.
fn record_key(prefix: &[u8], identity: &impl Serialize) -> io::Result<Vec<u8>> {
    let mut key = Vec::with_capacity(prefix.len() + 32);
    key.extend_from_slice(prefix);
    key.extend_from_slice(&Sha256::digest(encode(identity)?));
    Ok(key)
}

fn row_key(change: &PointWrite) -> io::Result<Vec<u8>> {
    record_key(ROW, &(&change.table, change.key))
}

impl IndexChange {
    fn key(&self) -> io::Result<Vec<u8>> {
        record_key(UNIQUE, &(&self.table, self.column, &self.value))
    }
    fn same_identity(&self, other: &Self) -> bool {
        self.table == other.table && self.column == other.column && self.value == other.value
    }
}

// Combine all "before" and all "after" owners independently: two rows
// can legitimately have exchanged a unique value by way of a third one.
// The iteration order of the physical keys must not constrain recovery.
fn index_changes(
    db: &Database,
    writes: &[PointWrite],
) -> io::Result<BTreeMap<Vec<u8>, IndexChange>> {
    let mut changes = BTreeMap::new();
    for write in writes {
        for (row, old) in [(&write.before, true), (&write.after, false)] {
            if let Some(row) = row {
                for (column, value) in db.point_indexes(&write.table, row).map_err(bad)? {
                    let change = IndexChange {
                        table: write.table.clone(),
                        column,
                        value,
                        before: None,
                        after: None,
                    };
                    let entry = changes.entry(change.key()?).or_insert_with(|| IndexChange {
                        table: change.table.clone(),
                        column: change.column,
                        value: change.value.clone(),
                        before: None,
                        after: None,
                    });
                    if !entry.same_identity(&change) {
                        return Err(bad("incremental index identity collision"));
                    }
                    let owner = if old {
                        &mut entry.before
                    } else {
                        &mut entry.after
                    };
                    if owner.replace(write.key).is_some() {
                        return Err(bad("duplicate incremental unique index owner"));
                    }
                }
            }
        }
    }
    changes.retain(|_, entry| entry.before != entry.after);
    Ok(changes)
}

pub(super) fn read_meta(
    store: &Store,
) -> io::Result<(State, Option<Overlay>, Option<super::metadata::Inventory>)> {
    use super::metadata;
    let records = store.prefix(b"tx/state/")?;
    let mut inventory = None;
    let (state, overlay) = match records.as_slice() {
        [(key, data)] if key == metadata::V4 => {
            let (state, overlay, inv) = metadata::load(store, data)?;
            inventory = Some(inv);
            (state, overlay)
        }
        [] => {
            if !store.prefix_keys(b"tx/", 1)?.is_empty() {
                return Err(bad("transaction state missing or unsupported format"));
            }
            (State::default(), None)
        }
        [(key, data)] if key == META => {
            let state: State = decode(data)?;
            if state.guarded_format {
                return Err(bad("guarded receipt metadata stored with legacy key"));
            }
            (state, None)
        }
        [(key, data)] if key == GUARDED_META => {
            let state: State = decode(data)?;
            if !state.guarded_format || encode(&state)? != *data {
                return Err(bad("non-canonical guarded receipt metadata"));
            }
            (state, None)
        }
        [(key, data)] if key == V3 => {
            let meta: Metadata = canonical(data)?;
            if meta.format != 3 {
                return Err(bad("unsupported incremental metadata version"));
            }
            meta.overlay.validate(&meta.state)?;
            (meta.state, Some(meta.overlay))
        }
        [_] => return Err(bad("unsupported transaction metadata version")),
        _ => return Err(bad("conflicting transaction metadata versions")),
    };
    if overlay.is_none() && !store.prefix_keys(RECORDS, 1)?.is_empty() {
        return Err(bad("orphaned incremental transaction records"));
    }
    if inventory.is_none() && !store.prefix_keys(metadata::RECORDS, 1)?.is_empty() {
        return Err(bad("orphaned transaction metadata records"));
    }
    Ok((state, overlay, inventory))
}

impl Overlay {
    pub(super) fn new(anchor: u64, anchor_hash: [u8; 32]) -> Self {
        Self {
            anchor,
            anchor_hash,
            ..Self::default()
        }
    }

    /// Before planning a new point, move the next modifying statement to
    /// the materialized path when the coalesced inventory reaches either
    /// soft bound. These are local storage decisions, not SQL rejections.
    pub(super) fn should_reanchor(&self) -> bool {
        self.rows.saturating_add(self.indexes) >= (MAX_RECORDS / 2) as u64
            || self.payload_bytes >= MAX_PAYLOAD_BYTES / 2
    }

    /// One edit can introduce at most one row and 2 * 255 index records.
    /// The table name is repeated in each index record; the total encoded
    /// values are drawn from the one bounded before/after pair. Account for
    /// escaped names as well as payloads. Scope misses use regular SQL.
    pub(super) fn supports(write: &PointWrite) -> bool {
        write.table.len() <= MAX_TABLE_BYTES
            && encode(write).is_ok_and(|bytes| bytes.len() <= MAX_POINT_BYTES)
    }

    pub(super) fn validate(&self, state: &State) -> io::Result<()> {
        if self.anchor == 0
            || self.anchor > state.head
            || !state.active.is_empty()
            || self.rows > state.head - self.anchor
            || self.indexes > self.rows.saturating_mul(2 * 255)
            || self.rows.saturating_add(self.indexes) > MAX_RECORDS as u64
            || self.payload_bytes > MAX_PAYLOAD_BYTES
        {
            return Err(bad("invalid incremental SQL image metadata"));
        }
        Ok(())
    }

    pub(super) fn write_meta(&self, state: &State, batch: &mut Batch) -> io::Result<()> {
        self.validate(state)?;
        let bytes = encode(&Metadata {
            format: 3,
            state: state.clone(),
            overlay: self.clone(),
        })?;
        // Never allow an older engine to reopen the anchor as a fresh head.
        batch.push((META.to_vec(), None));
        batch.push((GUARDED_META.to_vec(), None));
        batch.push((V3.to_vec(), Some(bytes)));
        Ok(())
    }

    fn account(&mut self, key: &[u8], bytes: &[u8], add: bool) -> io::Result<()> {
        let count = if key.starts_with(ROW) {
            &mut self.rows
        } else {
            &mut self.indexes
        };
        *count = if add {
            count.checked_add(1)
        } else {
            count.checked_sub(1)
        }
        .ok_or_else(|| bad("incremental record count overflow"))?;
        self.payload_bytes = if add {
            self.payload_bytes.checked_add(bytes.len() as u64)
        } else {
            self.payload_bytes.checked_sub(bytes.len() as u64)
        }
        .filter(|&n| n <= MAX_PAYLOAD_BYTES)
        .ok_or_else(|| bad("invalid incremental payload byte count"))?;
        let hash = Sha256::new()
            .chain_update(key)
            .chain_update(bytes)
            .finalize();
        for (sum, chunk) in self.sums.iter_mut().zip(hash.chunks_exact(8)) {
            let word = u64::from_le_bytes(chunk.try_into().unwrap());
            *sum = if add {
                sum.wrapping_add(word)
            } else {
                sum.wrapping_sub(word)
            };
        }
        Ok(())
    }

    fn replace(
        &mut self,
        key: Vec<u8>,
        old: Option<Vec<u8>>,
        new: Option<Vec<u8>>,
        batch: &mut Batch,
    ) -> io::Result<usize> {
        if old == new {
            return Ok(0);
        }
        if let Some(bytes) = &old {
            self.account(&key, bytes, false)?;
        }
        let bytes = new.as_ref().map_or(0, Vec::len);
        if let Some(value) = &new {
            self.account(&key, value, true)?;
        }
        batch.push((key, new));
        Ok(bytes)
    }

    /// The caller stages against its private copy of this descriptor. Return
    /// the row + index payload bytes only; WAL framing and state are separate.
    pub(super) fn stage(
        &mut self,
        store: &Store,
        db: &Database,
        write: Option<&PointWrite>,
        batch: &mut Batch,
    ) -> io::Result<usize> {
        let Some(write) = write else { return Ok(0) };
        let key = row_key(write)?;
        let old = store.try_get(&key)?;
        let mut net = write.clone();
        if let Some(bytes) = &old {
            let previous: PointWrite = canonical(bytes)?;
            if previous.table != write.table
                || previous.key != write.key
                || encode(&previous.after)? != encode(&write.before)?
            {
                return Err(bad("incremental row does not match the current SQL image"));
            }
            net.before = previous.before;
        }
        // Value::eq treats -0.0 and 0.0 as equal. Compare canonical encodings
        // so recovery also preserves the exact snapshot and logical digest.
        let new = if encode(&net.before)? == encode(&net.after)? {
            None
        } else {
            Some(encode(&net)?)
        };
        let mut encoded = self.replace(key, old, new, batch)?;
        for (key, mut change) in index_changes(db, std::slice::from_ref(write))? {
            let old = store.try_get(&key)?;
            if let Some(bytes) = &old {
                let previous: IndexChange = canonical(bytes)?;
                if !previous.same_identity(&change) || previous.after != change.before {
                    return Err(bad("incremental unique index owner mismatch"));
                }
                change.before = previous.before;
            }
            let new = if change.before == change.after {
                None
            } else {
                Some(encode(&change)?)
            };
            encoded = encoded
                .checked_add(self.replace(key, old, new, batch)?)
                .ok_or_else(|| bad("oversized incremental edit"))?;
        }
        Ok(encoded)
    }

    /// Verify the anchor, inventory, before-images and independent net index
    /// ownership. Do this at cold-open only. No such scan runs on a point edit.
    pub(super) fn load(&self, store: &Store, blocks: &mut Blocks) -> io::Result<Database> {
        let mut db: Database = decode(&blocks.load(
            store,
            self.anchor,
            required(store, &image_key(self.anchor))?,
        )?)?;
        if Sha256::digest(encode(&db)?)[..] != self.anchor_hash {
            return Err(bad("incremental anchor digest mismatch"));
        }
        db.check().map_err(bad)?;
        let mut actual = Self::new(self.anchor, self.anchor_hash);
        let mut writes = Vec::new();
        let mut indexes = BTreeMap::new();
        for key in store.prefix_keys(RECORDS, MAX_RECORDS)? {
            let bytes = required(store, &key)?;
            actual.account(&key, &bytes, true)?;
            if key.starts_with(ROW) {
                let row: PointWrite = canonical(&bytes)?;
                if row_key(&row)? != key || encode(&row.before)? == encode(&row.after)? {
                    return Err(bad("bad incremental row key or redundant change"));
                }
                writes.push(row);
            } else if key.starts_with(UNIQUE) {
                let change: IndexChange = canonical(&bytes)?;
                if change.key()? != key || change.before == change.after {
                    return Err(bad("bad incremental index key or redundant change"));
                }
                indexes.insert(key, change);
            } else {
                return Err(bad("unsupported incremental SQL record"));
            }
        }
        if &actual != self {
            return Err(bad("incremental SQL record inventory mismatch"));
        }
        db.recover_points(&writes).map_err(bad)?;
        if indexes != index_changes(&db, &writes)? {
            return Err(bad("incremental SQL index records disagree with rows"));
        }
        Ok(db)
    }

    /// The caller stages the new image, its metadata and any required anchor
    /// image/block reclamation. This part removes only the local overlay.
    pub(super) fn clear(&self, store: &Store, batch: &mut Batch) -> io::Result<()> {
        let keys = store.prefix_keys(RECORDS, MAX_RECORDS)?;
        if keys.len() as u64 != self.rows + self.indexes
            || keys.iter().any(|k| k.len() != ROW.len() + 32)
        {
            return Err(bad("invalid incremental cleanup inventory"));
        }
        for key in keys {
            batch.push((key, None));
        }
        batch.push((V3.to_vec(), None));
        Ok(())
    }
}

impl Engine {
    /// Local, offline physical promotion. There is no log entry or logical
    /// edit: the existing image is initially the entire V3 anchor. The Store
    /// lock excludes a running server. Back up the stopped data directory
    /// before upgrading; an active overlay is not readable by V1/V2 binaries.
    pub fn migrate_incremental(&mut self) -> io::Result<()> {
        if cfg!(feature = "convergence-fk-lab") {
            return Err(bad("physical migration is disabled in offline FK lab"));
        }
        if self.metadata.is_some() {
            // V4 already implies incremental SQL, including across pins.
            return Ok(());
        }
        if self.overlay.is_none() {
            if self.state.head == 0 || !self.state.active.is_empty() {
                return Err(bad(
                    "incremental migration needs a committed image and no active sessions",
                ));
            }
            self.state.check()?;
            let digest = self
                .image_hashes
                .get(&self.state.head)
                .ok_or_else(|| bad("missing migration anchor digest"))?;
            let overlay = Overlay::new(self.state.head, *digest);
            let mut batch = Batch::new();
            overlay.write_meta(&self.state, &mut batch)?;
            self.store.apply(&batch)?;
            self.overlay = Some(overlay);
        }
        #[cfg(not(feature = "convergence-fk-lab"))]
        self.enable_incremental();
        Ok(())
    }
}
