# Incremental serving SQL foundation (experimental)

The native JSON SQL service can use a row-level durable projection for
eligible writes. This is separate from the embedded record prototype. It
does not change Raft membership, authorization, SQL isolation, retry
deadlines, or the canonical logical V1/V2 snapshot format.

## Run and upgrade

The feature is off for a new store unless the local voter is started with
`TITAN_INCREMENTAL_SQL=1`. Set it on every voter for an experimental
homogeneous cluster. The setting is local physical policy and is not
encoded in consensus commands or canonical snapshots.

For an existing node, back up the offline directory and upgrade all voters
to the same build. With the node stopped, the operator can explicitly
promote one non-empty, unpinned legacy engine:

```sh
titan migrate-incremental --data /path/to/node-directory
```

This does not modify the Raft log or advance the applied index. It takes the
same node-directory lock as serving, then the storage lock. A V3 store cold
opens in the newer engine even without the flag so live row effects can never
be ignored. Keep the environment setting on every restart; a pinned legacy
transaction projection can require a full V1/V2 representation. Do not mix
binary versions or attempt a downgrade based on a feature-flag change.

## Scope and invariants

- One SQL statement and one integer primary key; typed parameters and values,
  single-row INSERT, primary-key UPDATE or DELETE, and existing indexed
  SELECT. No primary-key reassignment, incoming or outgoing foreign key, or
  large point record. Secondary UNIQUE indexes supported by existing SQL
  semantics share the same batch.
- Existing general SQL/DDL and explicit transactions still operate on a
  consistent database image. A BEGIN can pin a materialized image; point
  optimization suspends while a session is pinned. Reads use the same
  committed image, never an old anchor. The design is not row-level MVCC.
- Latest-row and UNIQUE-owner deltas are planned by the existing parser,
  binder and SQL write staging. The in-memory projection is published only
  after the same atomic Store batch durably records the deltas, logical index,
  receipt, and FIFO change. A late I/O error remains fail-stop.
- Guarded replays, conflicts, expired attempts, errors and successful zero-row
  mutations retain legacy logical behavior. Failure, promotion, transition
  and I/O paths do not change the guarded 128-entry FIFO contract.
- Every canonical snapshot after the same command history should be byte
  identical across representations. Snapshot generation and cold reopen may
  still visit the entire database. Store checkpointing also remains full
  physical work. This is not a capacity or online-upgrade guarantee.
- The physical overlay is bounded. Upon pressure or unsupported mutation the
  service re-anchors atomically rather than creating an unbounded deletion
  batch. See [the format reference](incremental-storage-format.md) for
  cap arithmetic and limitations. Near the old full-frame limit, legacy
  image publication can still fail, as before; no availability claim is made.
- `engine.last_local_apply` separates physical row/index bytes, full-image
  encoded bytes, and re-anchor events. A write that produces identical
  bytes or returns a key to its anchor state may emit zero new payload bytes.
  Diagnostic logical SHA-256 is filled lazily for the current head; requesting
  status after each update can synchronously perform one full hash per new
  version. Status sampling is excluded from timed mutation calls, and
  separately reported maintenance must not be hidden from throughput.

## Verification

Run the existing PR #1 tests and the added V3 acceptance/diagnostic tests:

```sh
cargo build --locked --release
cargo test --locked --release --test core_guarded_receipts --test core_incremental_overlay
cargo test --locked --release --lib sql::point -- --nocapture
cargo test --locked --release --lib storage::phase5_failpoints::incremental_sql::sql_crash_matrix -- --exact --nocapture
python -B tests/core_incremental_three_voter.py --binary target/release/titan --work-parent /path/to/test-disk
```

The Linux crash matrix and the three-voter test use isolated temporary
data and processes. They exercise explicit process interruption rather than
power loss or independent failure domains. The included PostgreSQL and
benchmark tools compare overlapping SQL semantics and local execution costs,
not general compatibility or production performance. See the candidate
evidence for the precise binary digests, operating environment, filters,
commands, and failures or unmeasured scenarios.
