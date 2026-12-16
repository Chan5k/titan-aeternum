# Embedded TITAN point transactions

This module is a standalone, opt-in API for an exclusively owned Store directory. It does **not** change how the SQL engine, Raft nodes, SQL indexes, cross-shard transactions, or HTTP service persist their state. The embedded module must not be pointed at an active SQL database or modified through a raw Store. An existing unmarked store with previous commits is rejected rather than silently converted.

```rust
use titan::phase4_storage::RecordStore;

fn transfer(db: &RecordStore) -> std::io::Result<u64> {
    let mut tx = db.begin()?;
    if tx.get(b"from")?.as_deref() == Some(b"1") && tx.get(b"to")?.is_none() {
        tx.delete(b"from")?;
        tx.put(b"to", b"1")?;
    }
    tx.commit()
}
```

Open a fresh or previously initialized directory via `RecordStore::open(path)`. Clone the handle to share one engine. Dropping a transaction without committing aborts all writes. An invalid operation returns InvalidInput without undoing previous successful operations. For an all-or-nothing unit of work, propagate errors (as above) so the failed transaction is dropped. A write conflict or history capacity rejection returns WouldBlock before any write: retry from a new begin after the conflicting writer or long-running reader finishes. Use bounded retries. An uncertain I/O failure during publication requires dropping all handles, reopening and reconciling; do not assume the previous attempt aborted.

## Invariants and limits

* The existing Store's committed sequence is the epoch. Physical key 00 stores a format marker, so physical statistics include one additional key and its initial commit. User records are stored as 01 followed by their key, including an empty key. A delete is distinct from a zero-length value.
* Begin registers a snapshot under an exclusive latch. A commit saves the old value (including absence) of each modified key under the sequence that replaced it if any registered reader could still need that value. When a predecessor already exists strictly after the newest pin, no pinned reader can need another predecessor for that key. The first replacement strictly after a reader's snapshot is its value at begin. If none exists, the latest Store value is still correct.
* Read-only transactions serialize at begin. Writers validate **every** touched point (including blind writes, missing keys and deleted/reinserted keys) against intervening changes before releasing their pin. Validation and publication share the exclusive latch, preventing another commit in between. A writer that passes has the same observed values it would see immediately before its own publication. This argument covers point operations only: there is no predicate scan, phantom tracking, or SQL serializability claim.
* Normal read locks are shared, but the Store page pool internally uses a mutex. Pin changes, writes, validation, retirement and checkpoints use the exclusive latch. Retiring a snapshot drains the queue up to the oldest active epoch, not the database. A long-lived reader can cause a retirement spike or backpressure. No background GC thread or latch-free B-link traversal is claimed.
* Per transaction: 8,192 distinct touched points, 4,049 user bytes/key, 1 MiB/value and 16 MiB of staged value bytes after replacing duplicates. Pinned history is capped at 65,536 versions and 64 MiB of physical key + old value payload. These are not limits on process RSS, the dirty Store, or the number of concurrent transactions.
* Commit sends one ordered batch of final writes through Store's existing WAL and sequence fence. Recovery analyzes the matching checkpoint, frames and local fence, replays complete newer batches and rejects missing acknowledged data when the fence survives. No transaction-local writes reach disk before submission, so no uncommitted record undo is needed; process-local readers and their history do not survive restart. Unacknowledged complete frames may recover. **Rolling back every file, including the fence, to an older consistent image is not detectable internally.** Detecting that requires an independent monotonic witness or replica.
* `checkpoint()` is a full-generation Store checkpoint. It can block all operations. Restart rebuilds the in-memory B+ tree. Ordinary commits are incremental; this is not incremental checkpointing, group commit, fine-grained multi-writer storage, resumable historical snapshots, or an end-to-end migration of the SQL database. Durability inherits the underlying filesystem, Store syncs and platform directory-flush limits.

## Reproduction

```sh
rustfmt --edition 2021 --check src/phase4_storage.rs tests/phase4_storage.rs
cargo test --release --locked --test phase4_storage --test phase2_storage -- --test-threads=1 --nocapture
```

See `evidence/phase4-storage-tests.txt`. The unclean-exit test runs a child process that exits without destructors after a durable pair and an uncommitted delete. It is not a power-loss test. The size regression loads and checkpoints separate databases, reads and modifies the same eight-byte key and eight-byte value, inspects WAL file length, and reopens the store. WAL growth is **82 bytes** at both 10,000 and 100,000 rows (32-byte header, 16-byte footer, 4-byte count, 13-byte operation metadata, 9-byte physical key, 8-byte value). This does **not** measure device write amplification: Store also rewrites a 4,096-byte fence slot, and filesystem and device overheads are not included. No latency or SQL throughput is inferred from this result.
