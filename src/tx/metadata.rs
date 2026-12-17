//! V4 is a LOCAL projection. The only commit is the caller's Store batch.
//! No new logical fields, receipt identities, clocks or Raft commands.
//! A scan (migration, snapshot replacement, cold open) is bounded by the
//! existing session, history and receipt caps. Ordinary updates never scan
//! or serialize retained receipt bodies. tx/result/<index> remains unchanged.

use super::{
    bad, encode, incremental::canonical, required, Batch, Engine, Event, Overlay, Receipt, Session,
    State, Store, HISTORY, MAX_ACTIVE, RETRIES,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;

pub(super) const V4: &[u8] = b"tx/state/4";
pub(super) const RECORDS: &[u8] = b"tx/meta/";
const PREFIX: &[u8] = b"tx/meta/4/";
const LIMIT: usize = 5 + RETRIES + HISTORY + 2 * MAX_ACTIVE;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Seal {
    count: usize,
    sums: [u64; 4],
}

// Detect missing, misplaced, stale and mixed records independently of the
// containing page/WAL CRC. Not an authenticated commitment. The prefix and
// key length domain-separate record identities from their variable contents.
impl Seal {
    fn account(&mut self, key: &[u8], value: &[u8], add: bool) -> io::Result<()> {
        self.count = if add {
            self.count.checked_add(1)
        } else {
            self.count.checked_sub(1)
        }
        .ok_or_else(|| bad("V4 inventory count overflow"))?;
        let hash = Sha256::new()
            .chain_update((key.len() as u64).to_le_bytes())
            .chain_update(key)
            .chain_update(value)
            .finalize();
        for (sum, chunk) in self.sums.iter_mut().zip(hash.chunks_exact(8)) {
            let item = u64::from_le_bytes(chunk.try_into().unwrap());
            *sum = if add {
                sum.wrapping_add(item)
            } else {
                sum.wrapping_sub(item)
            };
        }
        Ok(())
    }

    fn change<T: Serialize + PartialEq>(
        &mut self,
        batch: &mut Batch,
        tag: u8,
        suffix: &[u8],
        old: Option<T>,
        next: Option<T>,
    ) -> io::Result<()> {
        if old == next {
            return Ok(());
        }
        let key = key(tag, suffix);
        if let Some(old) = old {
            self.account(&key, &encode(&old)?, false)?;
        }
        let bytes = next.as_ref().map(encode).transpose()?;
        if let Some(value) = bytes.as_ref() {
            self.account(&key, value, true)?;
        }
        batch.push((key, bytes));
        Ok(())
    }
}

fn key(tag: u8, suffix: &[u8]) -> Vec<u8> {
    [PREFIX, &[tag], suffix].concat()
}

#[derive(Clone, Default)]
pub(super) struct Inventory {
    seal: Seal,
    first: usize,
}

type SessionFields = (u64, u64, u64, u64, bool, u64);
fn fields(s: &Session) -> SessionFields {
    (
        s.base,
        s.snapshot,
        s.current,
        s.expires_at,
        s.failed,
        s.reads,
    )
}

fn counters(s: &State) -> [u64; 7] {
    [
        s.committed,
        s.aborted,
        s.conflicts,
        s.expired,
        s.reads,
        s.writes,
        s.deduplicated,
    ]
}

fn points(s: &Session) -> Option<&Vec<(String, u64)>> {
    (!s.points.is_empty()).then_some(&s.points)
}

fn history_at(s: &State, first: usize, slot: usize) -> Option<&Event> {
    s.history
        .get((slot + HISTORY - first) % HISTORY)
        .map(Arc::as_ref)
}

/// None is used only to build a complete replacement. An incremental call
/// must span exactly one applied index. Receipt insertion is append-only by
/// index; a full queue removes its oldest item in the very same batch.
fn project(
    previous: Option<(&State, Option<&Overlay>, &Inventory)>,
    state: &State,
    overlay: Option<&Overlay>,
    batch: &mut Batch,
) -> io::Result<Inventory> {
    if let Some(o) = overlay {
        o.validate(state)?;
    }
    let old = previous.map(|p| p.0);
    let anchor = previous.and_then(|p| p.1);
    let mut inv = previous.map(|p| p.2.clone()).unwrap_or_default();
    let seal = &mut inv.seal;
    let first = inv.first;
    if let Some(old) = old {
        if old.applied.checked_add(1) != Some(state.applied) {
            return Err(bad("non-contiguous V4 projection"));
        }
        // Every newly retained event belongs to this index. A single log
        // entry can expire >64 sessions, displacing the entire ring.
        let added = state
            .history
            .iter()
            .rev()
            .take_while(|e| e.index == state.applied)
            .count();
        let dropped = (old.history.len() + added)
            .checked_sub(state.history.len())
            .ok_or_else(|| bad("unexpected V4 history growth"))?;
        inv.first = (first + dropped) % HISTORY;
    }
    seal.change(
        batch,
        b'a',
        &[],
        old.map(|s| (s.applied, s.guarded_format, first, s.history.len())),
        Some((
            state.applied,
            state.guarded_format,
            inv.first,
            state.history.len(),
        )),
    )?;
    seal.change(
        batch,
        b'h',
        &[],
        old.map(|s| (s.head, s.version)),
        Some((state.head, state.version)),
    )?;
    seal.change(batch, b'c', &[], old.map(counters), Some(counters(state)))?;
    let identity = |o: &Overlay| (o.anchor, o.anchor_hash);
    let inventory = |o: &Overlay| (o.rows, o.indexes, o.payload_bytes, o.sums);
    seal.change(
        batch,
        b'b',
        &[],
        anchor.map(identity),
        overlay.map(identity),
    )?;
    seal.change(
        batch,
        b'i',
        &[],
        anchor.map(inventory),
        overlay.map(inventory),
    )?;

    // Each session owns its pins, including an independently ordered
    // savepoint vector. No duplicate persistent reachability list to drift.
    for id in state.active.keys().chain(
        old.into_iter()
            .flat_map(|s| s.active.keys())
            .filter(|id| !state.active.contains_key(*id)),
    ) {
        let before = old.and_then(|s| s.active.get(id));
        let after = state.active.get(id);
        seal.change(
            batch,
            b's',
            id.as_bytes(),
            before.map(fields),
            after.map(fields),
        )?;
        seal.change(
            batch,
            b'p',
            id.as_bytes(),
            before.and_then(points),
            after.and_then(points),
        )?;
    }
    for slot in 0..HISTORY {
        let before = old.and_then(|s| history_at(s, first, slot));
        let after = history_at(state, inv.first, slot);
        seal.change(batch, b'e', &[slot as u8], before, after)?;
    }
    if let Some(old) = old {
        if let Some(r) = state.receipts.back().filter(|r| r.index == state.applied) {
            if old.receipts.len() == RETRIES {
                let evicted = &old.receipts[0];
                seal.change(
                    batch,
                    b'r',
                    &evicted.index.to_be_bytes(),
                    Some(evicted),
                    None,
                )?;
            }
            seal.change(batch, b'r', &r.index.to_be_bytes(), None, Some(r))?;
        }
    } else {
        for r in &state.receipts {
            seal.change(batch, b'r', &r.index.to_be_bytes(), None, Some(r))?;
        }
    }
    if seal.count > LIMIT {
        return Err(bad("V4 inventory limit exceeded"));
    }
    batch.push((V4.to_owned(), Some(encode(seal)?)));
    Ok(inv)
}

pub(super) fn stage(
    engine: &Engine,
    state: &State,
    overlay: Option<&Overlay>,
    batch: &mut Batch,
) -> io::Result<Inventory> {
    let inv = engine
        .metadata
        .as_ref()
        .ok_or_else(|| bad("missing V4 inventory"))?;
    project(
        Some((&engine.state, engine.overlay.as_ref(), inv)),
        state,
        overlay,
        batch,
    )
}

pub(super) fn replace(
    store: &Store,
    state: &State,
    overlay: Option<&Overlay>,
    batch: &mut Batch,
) -> io::Result<Inventory> {
    // Includes non-overlapping old records (e.g. installation with fewer
    // savepoints or the same index and different snapshot receipt bytes).
    for key in store.prefix_keys(RECORDS, LIMIT)? {
        batch.push((key, None));
    }
    project(None, state, overlay, batch)
}

fn exact_results(store: &Store, state: &State) -> io::Result<()> {
    // Engine::open validates every required result, digest and outcome.
    // A count check also rules out obsolete unreferenced result records.
    if store.prefix_keys(b"tx/result/", RETRIES)?.len() != state.receipts.len() {
        return Err(bad("V4 result inventory mismatch"));
    }
    Ok(())
}

pub(super) fn load(
    store: &Store,
    marker: &[u8],
) -> io::Result<(State, Option<Overlay>, Inventory)> {
    let expected: Seal = canonical(marker)?;
    let mut seal = Seal::default();
    let mut map = BTreeMap::new();
    for k in store.prefix_keys(RECORDS, LIMIT)? {
        let value = required(store, &k)?;
        seal.account(&k, &value, true)?;
        map.insert(k, value);
    }
    if expected != seal {
        return Err(bad("V4 transaction inventory mismatch"));
    }
    let mut get = |tag| {
        map.remove(&key(tag, &[]))
            .ok_or_else(|| bad("missing V4 header"))
    };
    let (applied, guarded_format, first, count): (u64, bool, usize, usize) =
        canonical(&get(b'a')?)?;
    let (head, version) = canonical(&get(b'h')?)?;
    let [committed, aborted, conflicts, expired, reads, writes, deduplicated] =
        canonical(&get(b'c')?)?;
    let mut state = State {
        applied,
        guarded_format,
        head,
        version,
        committed,
        aborted,
        conflicts,
        expired,
        reads,
        writes,
        deduplicated,
        ..State::default()
    };
    if first >= HISTORY || count > HISTORY {
        return Err(bad("invalid V4 history bounds"));
    }
    for i in 0..count {
        let slot = (first + i) % HISTORY;
        let bytes = map
            .remove(&key(b'e', &[slot as u8]))
            .ok_or_else(|| bad("missing V4 event"))?;
        state.history.push_back(Arc::new(canonical(&bytes)?));
    }
    let overlay = if let Some(bytes) = map.remove(&key(b'b', &[])) {
        let (anchor, anchor_hash) = canonical(&bytes)?;
        let bytes = map
            .remove(&key(b'i', &[]))
            .ok_or_else(|| bad("missing V4 inventory"))?;
        let (rows, indexes, payload_bytes, sums) = canonical(&bytes)?;
        Some(Overlay {
            anchor,
            anchor_hash,
            rows,
            indexes,
            payload_bytes,
            sums,
        })
    } else {
        None
    };
    // Big-endian index keys are the FIFO order. BTreeMap iteration also
    // orders receipt and session leaf decoding independently of insertion.
    let mut savepoints = BTreeMap::new();
    for (k, bytes) in map {
        let (&kind, suffix) = k
            .strip_prefix(PREFIX)
            .and_then(|s| s.split_first())
            .ok_or_else(|| bad("bad V4 record version"))?;
        match kind {
            b'r' => {
                let r: Receipt = canonical(&bytes)?;
                if suffix != r.index.to_be_bytes() {
                    return Err(bad("misplaced V4 receipt"));
                }
                state.receipts.push_back(Arc::new(r));
            }
            b's' | b'p' => {
                let id =
                    String::from_utf8(suffix.to_vec()).map_err(|_| bad("bad V4 session ID"))?;
                if kind == b'p' {
                    let points: Vec<(String, u64)> = canonical(&bytes)?;
                    if points.is_empty() {
                        return Err(bad("empty V4 savepoint record"));
                    }
                    savepoints.insert(id, points);
                } else {
                    let (base, snapshot, current, expires_at, failed, reads): SessionFields =
                        canonical(&bytes)?;
                    state.active.insert(
                        id,
                        Session {
                            base,
                            snapshot,
                            current,
                            expires_at,
                            failed,
                            reads,
                            points: vec![],
                        },
                    );
                }
            }
            _ => return Err(bad("unexpected V4 record")),
        }
    }
    for (id, points) in savepoints {
        state
            .active
            .get_mut(&id)
            .ok_or_else(|| bad("orphaned V4 savepoints"))?
            .points = points;
    }
    if let Some(o) = &overlay {
        o.validate(&state)?;
    }
    exact_results(store, &state)?;
    Ok((state, overlay, Inventory { seal, first }))
}

impl Engine {
    /// Offline opt-in. Preserve exact logical state, individual result
    /// records, image reachability and any extant V3 net row/index overlay.
    /// No Raft index or FIFO slot consumed; never downgrade on reanchor.
    pub fn migrate_metadata(&mut self) -> io::Result<()> {
        if cfg!(feature = "convergence-fk-lab") {
            return Err(bad("physical migration is disabled in offline FK lab"));
        }
        if self.metadata.is_some() {
            return Ok(());
        }
        if self.state.applied == 0 {
            return Err(bad("metadata migration needs an existing applied state"));
        }
        self.state.check()?;
        exact_results(&self.store, &self.state)?;
        let mut batch = Batch::new();
        for key in self.store.prefix_keys(b"tx/state/", 1)? {
            batch.push((key, None));
        }
        let metadata = replace(&self.store, &self.state, self.overlay.as_ref(), &mut batch)?;
        self.store.apply(&batch)?;
        self.metadata = Some(metadata);
        #[cfg(not(feature = "convergence-fk-lab"))]
        self.enable_incremental();
        Ok(())
    }
}
