# Phase IV | Independent point-store review

**Scope.** The review exercises the public `RecordStore` and `Transaction` API from a separate Cargo integration test. The verifier did not implement the audited module or modify the server. It ran against the Phase III storage baseline plus `src/phase4_storage.rs` (SHA-256 `5fa7006dcd626ae82b4d8be17eeec08387aa5dafe53249e24e77251d9c58e1b8`). This is **one embedded store**, not a verification of SQL, remote clients, predicates, distributed transactions or the consensus layer. All test databases, files, corruptions and process terminations were confined to temporary directories and test-owned children.

## Decision and counterexamples

The bounded point-transaction histories matched the independent models. No violation of the advertised point-key conflict and snapshot semantics was observed in the cases below. Do **not** infer universal serializability, rollback resistance, exactly-once retries or production durability from this result.

1. **A failed commit is not necessarily a rollback.** On Linux a file-size cap applied to one child process stopped an 8 KiB payload after 512 bytes of WAL; commit returned an I/O error and the old image survived. With a complete 104-byte WAL frame, the cap prevented the metadata fence write instead. Commit again returned an I/O error, but all three changes were recovered. Neither case acknowledged success. In both, new transactions were refused before reopening. Recovery must reconcile an operation identity or externally verifiable outcome before retrying; blindly retrying non-idempotent work is unsafe. This was an actual write rejection, not a simulated fsync failure.
2. **An internally coherent stale disk is accepted.** Restoring the previous checkpoint and metadata with its matching empty WAL opened at epoch 2, despite the harness having observed acknowledgment 3. No internally consistent local image can itself prove it is latest without outside evidence. Retain an independent high-water mark with store identity or consult a trusted replica before serving a restored image. This harness detects the discrepancy; it does not add that facility to the engine.
3. **Snapshot resources and liveness are limited.** After a long-lived reader pinned 65,536 predecessors, a mixed write requiring one more was rejected without partially publishing; updates on an already covered key still worked. Releasing the reader allowed a new write. The snapshot API uses an exclusive commit/checkpoint latch; no conclusion follows about writer fairness, checkpoint latency under load, background collection or starvation.

## Reproduce

From the repository root, using the locked Rust dependencies and a writable local filesystem:

```sh
mkdir -p target/point-review
TITAN_RECORD_HISTORY_DIR=target/point-review cargo test --locked --test phase4_storage_audit -- --nocapture --test-threads=1
python3 tests/phase4_storage_audit_replay.py target/point-review
```

To audit the **recorded** histories without compiling or opening any database:

```sh
python3 tests/phase4_storage_audit_replay.py evidence
```

The recorded run used Linux, Rust 1.100.1, Python 3.12.16 and the debug test profile, with dependencies cached and Cargo offline. The file-limit test runs only on Linux and requires /bin/sh with the XFSZ trap and ulimit. The killed-writer case spawns a copy of the running test executable. The portable tests do not establish Windows power-loss or directory-sync behavior. A pre-existing rustls provider deprecation warning remains visible. Timestamps, recovery timing and the winning threads vary. Hashes of the generated histories are in the run log.

## Evidence and bounds

| Test or file | What was actually exercised |
|---|---|
| `all_two_client_api_schedules` | All 70 order-preserving interleavings of two Begin → Read → Write → Commit programs in each of two key layouts: reciprocal read/write skew and common blind write. 140 executions, 136 observed conflicts. Each run reopened and read the complete three-key universe. Not an exploration of instruction scheduling or atomic memory orders. |
| `randomized_multiversion_history` | Eight fixed seeds, eight transaction slots, sixteen logical keys including binary and empty encodings. Each seed has four segments of 512 generated steps plus closure/reopen/full-key probes. 17,174 events including 4,730 reads, 4,235 staged writes/deletes, 886 writer commits, 1,461 read-only commits, 686 conflicts, 121 checkpoints and 32 reopens. |
| `negative_controls_and_aba` | A real trace including missing → present-empty → missing, blind writes, abort, read-your-writes, checkpoint and reopen. Seven deliberately wrong **reference** behaviors diverged: latest reads, ignored reads, ignored blind writes, ignored deletes, lost commit on reopen, duplicate commit, lost own writes. A false acknowledgment substituted into the observed history was also rejected. These are not seven mutations to deployed engine code. |
| `synchronized_ring_transfers` | 48 sequential waves of four real writer threads with a barrier after staging transfers, a pinned reader across all waves and six explicit checkpoints. 96 commits and 96 conflicts. For each wave the verifier searched possible serial orders of committed transactions subject to real-time intervals and checked the exact final balances, not merely conservation. It rejected 96 negative controls: balance-preserving misallocations and histories declaring all writers successful. The final state was checked after reopen. |
| `every_wal_prefix_and_corruption` | One three-change, 104-byte frame after checkpoint: each shorter prefix rejected with a current fence; each such prefix safely removed with a prior fence, followed by a fresh update and reopen. One independent bit flip at each byte position, all-zero fence, three selected page-byte faults, incomplete staging file, complete unacknowledged WAL and coherent rollback probe. Does not cover arbitrary media faults. |
| `kill_after_acknowledgment` | After a child reported epoch 3 outside the database, a second open was refused, then the parent killed that child without graceful shutdown. The acknowledged put, empty value and delete survived; another uncommitted key did not. The log shows one small-store reopen plus four reads, not a general RTO or power-cut benchmark. |
| `failed_checkpoint_fences_until_recovery` | An occupied staging path made a checkpoint fail. Begin, pending read and commit failed; acknowledged data recovered after removing only the fixture obstruction and reopening. |
| `legal_limits_and_rejected_operations_are_atomic`, `pinned_history_budget_and_retirement` | 4,049-byte keys, 1 MiB values, 16 MiB final staged value cap, 8,192 distinct touched keys, 65,536 retained predecessors. Rechecked legal replacements and new writes after rejected operations. The independent suite did not fill every combination of allocator and payload limits. |
| `write_limits_produce_real_io_errors` | Child-only Linux file-size limits applied to two distinct write phases; exact counterexamples above. No global limit changes, block-device manipulation or full-disk test. |

### How to interpret the traces

All files use the prefix `evidence/phase4-storage-review-`. The `run.txt` log includes compiler versions and hashes. The `model.jsonl` file contains one [seed, events] pair per seed. The `witness.jsonl` file is one directed history. Each observed event has slot, operation and result. Set-null deletes, 0 stores empty bytes and n > 0 stores [255,n,0]. Reads distinguish null from []. Epoch 1 is the format marker. The Rust checker reconstructs an ordered change log; Python independently copies the small map at begin, then checks writes against per-key last-change stamps, including deletions.

The `ring.jsonl` records [wave, input balances, client intervals and outcomes, read-back balances]. Python independently checks the synchronized reads, disjoint winners, sequential successful epochs, operation amounts and outputs. A negative-control pass changes observations only in memory. The deterministic model, process-kill, corruption and threaded runs cover different claims. They are not interchangeable with each other, with a large-scale benchmark, or with an operating-system crash.
