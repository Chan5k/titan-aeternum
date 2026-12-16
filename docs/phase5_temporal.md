# Phase V: bounded bitemporal point history

`titan::phase5_temporal::TemporalStore` is a dedicated embedded point database,
**not time travel on the running SQL/Raft service**. Use a separate directory.
Open once and clone the handle for concurrent use. Do not mix in writes from
`RecordStore` or `Store`. Never reuse a directory with a different data model.

## Reproduce

From the repository root with its locked Rust toolchain/dependencies:

```sh
cargo test --locked --test phase5_temporal --test phase5_temporal_capacity -- --nocapture
rustfmt --edition 2021 --check src/phase5_temporal.rs tests/phase5_temporal.rs tests/phase5_temporal_capacity.rs
```

All test directories are disposable. The capacity test performs 8,192
individual durable commits; give it time on slow synchronous filesystems.

## Two clocks, two independent reads

```rust
use titan::phase5_temporal::TemporalStore;
fn example(empty_path: &std::path::Path) -> std::io::Result<()> {
    let db = TemporalStore::open(empty_path)?;
    let first = db.correct(b"rate", 1, 32, b"100")?;
    let second = db.correct_if_current(b"rate", 10, 15, b"120", first)?;
    assert_eq!(db.query(b"rate", 12, Some(first))?.unwrap().value, b"100");
    assert_eq!(db.query(b"rate", 12, Some(second))?.unwrap().value, b"120");
    assert_eq!(db.query(b"rate", 15, Some(second))?.unwrap().value, b"100");
    assert!(db.query(b"rate", 32, None)?.is_none());
    db.checkpoint()?;
    drop(db);
    let db = TemporalStore::open(empty_path)?;
    assert_eq!(db.reconstruct(12, Some(first))?.rows[0].1.value, b"100");
    Ok(())
}
```

* **System transaction time** is a contiguous, monotonically increasing
  revision scoped to this directory. Not a UTC timestamp, Raft index or
  distributed clock. Zero is empty prehistory. A future revision is rejected,
  even on a missing key. `None` selects the snapshot's latest revision.
* **Business time** is the caller's signed 64-bit integer axis (choose and
  preserve one unit). A correction is valid over `[from,to)`, requiring
  `from < to`. At business instant **v** and revision **r**, return the highest
  revision ≤ **r** covering **v** for the key. Uncovered instants stay absent.
  Empty bytes are a real value, not deletion. A returned interval belongs to
  the winning original correction, **not** a new assertion that it still wins
  everywhere in that interval.
* `lookup` returns the snapshot watermark, resolved revision and winner
  together. `history` lists the original corrections, earliest first.
  `reconstruct` returns all keys with a winner in binary-key order at a fixed
  business instant and sealed revision. It reads immutable events in groups
  of 256 without relying on the per-key index. Later writers cannot change
  an already-sealed prefix. For separate calls that must agree, pass a shared
  explicit revision instead of assuming successive latest reads are identical.
* `correct_if_current` compares the supplied **global** head, not just the
  entity revision. Even an update to another key can make an expected head
  stale. A `WouldBlock` conflict requires a fresh read and decision. Ordinary
  older **reads** are allowed: there is no moving history floor.

## Durability, costs and limits

One correction updates three logical records in one Phase IV transaction:
an immutable revision event containing key, validity and payload; that key's
ordered list of 24-byte interval descriptors; and the formatted head. The
read/write conflict on the common head serializes **all** corrections,
including disjoint keys. A record-store physical sequence of 1 is its format
marker and 2 initializes the temporal head. Later openings require
`temporal revision + 2 == physical sequence`. A checkpoint does not advance
either clock. Physical CRC/fence checks come from the underlying Store; this
is not authenticated or tamper-proof storage. An I/O error can mean outcome
unknown: drop all handles, reopen, inspect history and reconcile before retry.
There is no exactly-once protocol for client retries.

Limits are enforced before committing: key 1–256 bytes, value 0–4,096 bytes,
256 corrections per key, 8,192 total. No silent aging, expiry or eviction.
Queries validate and search one key's bounded descriptor list and read at
most one winning payload. Appends rewrite the affected descriptor list, not
prior payloads. Both are O(corrections for that key) worst case plus storage
accesses. History reads up to 256 payloads. Reconstruction visits the full
requested prefix and builds a sorted map of winners in memory; payload alone
can reach 32 MiB at the global limit. The durable WAL grows until checkpoint.

## What the tests establish

* Boundary, retroactive overlap, historical correction, binary key/value,
  invalid write, future AS OF, stale writer, and foreign store regressions.
* Six-way compare-and-append, plus 16 rounds of four concurrent writers
  with lookups, reconstruction and periodic checkpoints. Verify each winner
  against its actual acknowledged revision after reopening.
* A controlled disk-image test checks every short prefix of a real correction
  WAL frame against the previous fence, a complete frame before fence update,
  and a truncated acknowledged frame. This tests recovery logic, **not** power
  loss on physical hardware.
* A seeded dense calendar writes the expected value to each business day
  independently of the interval implementation. It compares 5,120 indexed
  lookups and 640 whole-state projections over 320 commits, 8 reopens and
  4 checkpoints. The separate capacity test reconstructs 8,192 distinct keys
  and checks each immediately before and at its revision after checkpoint
  and reopen. These finite samples are not a formal proof.

Not implemented here: multi-key corrections, deletes, retention/GC policies,
schema-version interpretation, SQL syntax, historical relational joins or
aggregates, distributed replication, backups, or a wall-clock-to-revision
mapping. This module does not change the live SQL engine.
