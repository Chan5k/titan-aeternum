# Velocity 2 — incremental transaction metadata (physical V4, experimental)

**Activation is explicit and offline.** Stop all voters, back up every complete
node directory (including Raft, engine and generation files), use matching new
binaries, then run `titan migrate-metadata --data /path/to/node` per voter.
The node lock and Store lock must both be available. The node must already
have an applied entry; the first election no-op is sufficient. Restart only
after successful migration. Check `status.engine.incremental_metadata` and
`incremental_sql` are true. No environment flag is required to maintain V4;
`TITAN_INCREMENTAL_SQL=1` alone does **not** activate it. Do not mix versions,
edit format keys, downgrade in place or restore an older backup to a live group.
A full, consistent pre-upgrade backup is the rollback point, not a way to
preserve later writes. Reopen after any outer I/O error and reconcile the
committed Raft prefix before serving.

## What changes on disk

`src/tx/metadata.rs` projects the same logical State to a set of bounded records.
There is exactly one `tx/state/4` marker, a count plus four wrapping 64-bit sums
over length-delimited-key and canonical-value SHA-256 digests. This is a drift
check, not authentication. Cold open verifies the marker, canonical encodings,
key/record identity, bounds, live results and existing image/overlay invariants.
Old V1, V2, V3 engines remain readable by this binary. The exact predecessor
refused startup on V4 rather than serving an old anchor.

| Under `tx/meta/4/` | Stored independently |
| --- | --- |
| `a` | Applied index, guarded snapshot flag, first history slot and length |
| `h`, `c` | Logical head/version and seven counters |
| `b`, `i` | Physical anchor identity/digest and net row/index inventory, only while an overlay exists |
| `s` + session ID, `p` + session ID | Active session fields and its ordered nonempty savepoint vector (up to 32 entries) |
| `e` + one byte | History ring slot, up to 64; multiple events may share an index |
| `r` + 8-byte big-endian index | One receipt, guarded or legacy, including role-scoped ID, fingerprint and result digest when present |

The maximum is 453 leaves: 5 + 2×128 + 64 + 128. Receipt key order **is**
FIFO; the established `tx/result/<index>` records continue to hold normalized
outcomes. No separately committed queue or second reachability list exists.
Live images are derived from head, active session base/current and savepoint
pins. The existing overlay still owns row and UNIQUE keys. At full FIFO a
new admission removes exactly the oldest receipt and result. The ordinary
delta serializes the admitted receipt and re-encodes the evicted one to subtract
its digest; it does not serialize the entire retained FIFO. On full history
turnover (e.g. 128 simultaneous expirations), every slot is replaced. Its
physical start is arbitrary but must reconstruct the exact last 64 events.

`Engine::apply` stages these records after the SQL and retry decision, in
the **same** Store batch as row/index changes, result insertion and eviction.
The in-memory inventory advances only after the durable Store call succeeds.
A single delta is defined for exactly one new applied index. Migration and
snapshot replacement instead rebuild the complete bounded projection in one
batch. Migration changes no logical index, image, history event or receipt;
a second migration is a no-op. Materialization, DDL, pins, checkpointing and
snapshot installation do not downgrade V4. The logical export remains
`TITNSM01` or `TITNSM02`, including active pins and outcomes. Guarded hit,
conflict, deterministic rejection and deadline logic is unchanged: at most
one new receipt per index, deadline ≤ first admission + 127 and earliest
normal eviction at +128. See [guarded receipts](core-guarded-receipts.md).

## Measured, not projected

Linux x86-64, Rust 1.100.1, release, locked dependencies on shared cloud
hardware. These are **one-row** experiments, not a repeat of the 1M-row
benchmark. Each column has 64 measured guarded point updates after 128
retained admissions. The micro case uses full-length internal guarded IDs;
the native case reuses the same stopped prior image with a mixed guarded
and legacy FIFO. Two independent directories, same candidate executable
for each native pair. All entries use one local Store frame per SQL apply.

| Median per apply | Micro V3 | Micro V4 | Native 1 voter V3 | Native 1 voter V4 |
| --- | ---: | ---: | ---: | ---: |
| Serialized metadata values, B | 50,480 | 661.5 | 46,748 | 660 |
| Metadata keys including deletion keys, B | 30 | 104 | 30 | 104 |
| Row payload, B | 57 | 57 | 56 | 56 |
| Entire engine WAL growth, B | 50,943 | 1,263 | 47,210 | 1,261 |
| Metadata staging elapsed, µs | 82 | 10 | 58 | 6 |

The micro probe parses each real WAL frame, verifies its payload CRC, counts
one receipt put plus one receipt deletion in V4, and cross-checks the status
fields. Native runs compare file growth to Store telemetry. Metadata fields
measure just the metadata publication slice, not results, images, overlay
records, old marker cleanup from reanchoring, or Store framing. WAL includes
all operations and framing but not fence sectors, Raft WAL or device-level
writes. Staging times are wall-clock spans (not CPU counters), noisy, with
no throughput or general speedup claim. The sub-1-KiB result is for the
measured metadata, **not** full WAL. New anchors, savepoints, many simultaneous
expirations, long IDs, migration and snapshot installation can cost more.

The example counts allocator calls and requested bytes for the entire local
`Engine::apply` (including reallocations, not live heap/RSS). Immutable
receipt/event bodies are shared with Arc on both candidate paths. Cloning
the in-memory queue handles, scanning IDs, cloning active state and checking
history still cost work. The candidate V4 median was 283 calls / 21,823 B
versus the candidate V3's 224 / 248,446 B: fewer bytes but **more calls**
for per-key persistence when the clone improvement is held constant.
The separately rebuilt unchanged stage-1 library, under the same test-only
allocator and WAL probe, took **734 calls / 300,095 B** median. Its 64 frame
sizes and final canonical SHA-256 matched the candidate V3 exactly. This
comparison includes the clone improvement; it is not attribution to the
V4 record format alone. These counts are not native-server allocator counts.

## Verification and limits

- [Archived evidence](../evidence/velocity-metadata): default release suite
  236 passed, 0 failed, 9 ignored (not passes). Original Rust warning about
  the TLS provider remains. The log replaces the absolute checkout path with
  a relative one. Snapshot trace records are 689 comparisons including setup,
  repeated checks and reopen, not 689 distinct workloads.
- `tests/core_metadata.rs`: exact canonical bytes across migration, pins,
  nested savepoints, errors, DDL, index edits, snapshots, mixed identities,
  inclusive deadlines, FIFO rollover, conflicts and corruption refusal.
- Linux process crash suite: 14 boundaries each for migration, receipt
  insertion, eviction and snapshot installation; nine generation cuts.
  Checks the old or new logical and physical state at two cold opens, then
  repeats guarded operations. Separately, a real checkpoint builder paused
  after its first record while two writes displaced guarded and legacy
  receipts. This verifies recovery across an actual overlapping suffix;
  SIGKILL is not power failure, controller reordering or a formal proof.
- `tests/core_metadata_live.py`: prior release startup rejection after
  conversion, credential rotation and revocation/restoration, three-voter
  uncertain reply, follower snapshot installation, failover, eviction,
  restart, 132 observed point applies and three matching data digests at 148.
  The measured byte tables above concern the **single-voter** and engine
  probes only. No claims for group commit or subsequent stages.

## Reproduce

Use two separate checkouts, with the old one at
`e61b9149a831d0ae9f5953164170dee65b202cad`. Keep the prior tree's exact
line endings. On Linux, run from the V4 checkout:

```sh
prior=/path/to/old-checkout
work=/existing/private/disk-backed/directory
(cd "$prior" && cargo build --locked --release --bin titan)
cargo build --locked --release --bin titan
cargo test --locked --release --all-targets -- --test-threads=2
cargo test --locked --release --test core_metadata -- --nocapture --test-threads=1
cargo test --locked --release --lib phase5_failpoints::metadata -- --nocapture --test-threads=1
cargo run --locked --release --example velocity_metadata -- "$work"
python3 -B tools/velocity_metadata_prior.py --prior "$prior" --work-parent "$work"
python3 -B tests/core_metadata_live.py --binary target/release/titan \
  --legacy-binary "$prior/target/release/titan" --work-parent "$work"
python3 -B tools/verify_velocity_metadata.py
```

Adjust binary paths if using custom Cargo targets. The two test executables
print `META_COMPARE:`, `META_CRASH:` and `META_OVERLAP:` JSON payloads; the
archive stores their payloads without the test runner prefixes. The final
Python command cross-checks archived trace coverage, pairing and medians;
it does not itself rerun TITAN. `SHA256SUMS` pins the inputs and raw traces
for this stage only. The binaries themselves are not checked in.
