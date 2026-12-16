# Transactions: single-group guarantees and boundaries

TITAN's `src/tx.rs` applies a **contiguous, committed, non-Byzantine Raft prefix**, one entry at a time. This module is not a second consensus mechanism. It must not be used by a follower to serve unreplicated SQL reads. The outer `io::Result` represents storage/recovery failures; stop serving on error, reopen and reconcile against the Raft prefix. The inner `Result<Value, String>` is a SQL/transaction result (including logical failure). Returning an inner error does not undo consumption of a log index.

## Interface and behavior

Representative internal commands after authentication (the network protocol additionally requires a bearer token):

```json
{"type":"sql","sql":"BEGIN","tx":"a0be","request_id":"r1"}
{"type":"sql","sql":"SAVEPOINT before_debit","tx":"a0be","request_id":"r2"}
{"type":"sql","sql":"UPDATE accounts SET amount=amount-? WHERE id=?","params":[10,1],"tx":"a0be","request_id":"r3"}
{"type":"sql","sql":"ROLLBACK TO before_debit","tx":"a0be","request_id":"r4"}
{"type":"sql","sql":"COMMIT","tx":"a0be","request_id":"r5"}
```

- Send one statement per request. No `tx` means autocommit. A supplied `tx` must identify an open transaction except for BEGIN. No implicit autocommit fallback is allowed for missing, expired or cancelled sessions.
- Use unpredictable, unique transaction IDs. The transaction ID is not a security principal. This single-administrator lab does not isolate clients sharing an administrator token.
- Control grammar: BEGIN [TRANSACTION | WORK], START TRANSACTION, COMMIT [TRANSACTION | WORK], ROLLBACK [TRANSACTION | WORK], CANCEL, SAVEPOINT name, RELEASE [SAVEPOINT] name, ROLLBACK TO [SAVEPOINT] name. Names are case-insensitive ASCII identifiers, up to 64 bytes. One trailing semicolon is accepted. Transaction controls are recognized before general SQL parsing; do not prepend SQL comments or pass bind parameters to them.
- Nest up to 32 savepoints; a name resolves to its latest occurrence. RELEASE removes that point and newer points. ROLLBACK TO retains the named point, drops later ones and clears the failed-statement marker.
- SQL execution errors discard the statement's candidate image and mark an explicit transaction failed. Only rollback can restore it; COMMIT on a failed transaction aborts it with `25P02`. Invalid control syntax and invalid request envelopes do not execute SQL. CANCEL is a replicated transaction rollback, not asynchronous interruption of an already executing statement.
- At most 128 transactions are open. Default lifetime: 512 committed log indexes, measured from BEGIN. At the exclusive deadline the transaction is aborted before processing that entry. All committed entries, even no-ops, rejected requests and retries, advance the clock. Idle clusters do **not** expire sessions by wall time. This avoids nondeterministic replica decisions. Engine-level `timeout_entries` may select 2–65,536 on BEGIN; the client API may expose a smaller surface.
- Optional request IDs: the last 128 **distinct tagged** requests have durable receipts. Send the exact same request ID and payload to reconcile uncertain outcomes inside that window. Reuse with a different payload is rejected. First responses can include local plan timing; replay omits node-local elapsed time and normalizes spill-specific sort diagnostics. Expired receipts provide **no** exactly-once guarantee. Do not retry an uncertain non-idempotent operation after eviction without reconciliation. Prefer a unique business ledger key.
- On `40001` the losing writer is closed and must retry the **entire** transaction, including reads, with fresh request IDs. Network timeouts are different: the commit might have succeeded. On `25P01` no active transaction was found; do not blindly repeat only the last statement. Never reuse a previous transaction ID for a different logical transaction.

## Serializability and lifetime

A database image is immutable once published. BEGIN pins the committed image and its monotonically increasing commit timestamp. Each successful staged write gets an image ID equal to its log index, and is visible only to the transaction. Reads see the last staged write or the initial snapshot. SQL catalog tables and invariant rows are shared in memory via reference counting and cloned on write. Savepoints pin image IDs.

Every writer conservatively treats **the entire database**, including absent keys and predicates, as its read/write conflict domain. Commit validates that the current committed timestamp still equals the transaction's initial timestamp. A mismatch aborts that writer without publishing changes. A validated writer publishes its last staged image with the new commit index. Thus each surviving writer is equivalent to executing atomically at commit against its actual input snapshot. A transaction with no surviving writes can serialize at BEGIN, including after a concurrent writer has committed. Autocommit statements serialize at their apply step. No writer waits for another transaction to release locks, so there is no lock wait cycle or deadlock manager. Disjoint writes can conflict; starvation is possible without client backoff. There is no multi-group atomicity or two-phase commit in this module.

The active version set is the union of the committed head, active base/current images and savepoint references. The same durable batch deletes image records unreachable after an entry. Physical WAL and old snapshot bytes are reclaimed by storage checkpointing, not immediately on release. Memory/disk costs matter: images are currently serialized in full per successful mutating statement, not as row deltas. Reads and savepoint/commit boundaries do not rewrite database images. Even a one-row UPDATE incurs full-image serialization and WAL write cost. Batch inserts amortize this. This engine requires in-memory images and each encoded batch must fit the storage limit (1 GiB including overhead); this is not a production database size guarantee.

## Persistent record layout

For a same-build comparison, status field `data_sha256` hashes the visible SQL image, not active snapshots, transaction metadata, cached results or timing. Compare it only at a common applied index and alongside replica log checks. It is not a storage integrity or safety proof.

The storage engine supplies atomic checked byte records:

- `tx/state/1`: JSON metadata including applied index, heap head ID, commit timestamp, active sessions, named savepoints, lease deadlines, counters, last 64 lifecycle events, and the FIFO receipt window. Counters track successful read/write statements even when their enclosing transaction later aborts; committed counts explicit commits plus autocommitted writes, not individual autocommit SELECTs.
- `tx/image/<decimal-index>`: JSON-serialized SQL catalog/data image. Image 0 is the implicit empty database. Recovery loads each reachable image and fails closed on missing/corrupt records. Before accepting requests, `Database::check` validates the schema, primary-key mapping, row shape, secondary uniqueness and foreign-key references for each reachable image. This adds a data-dependent startup scan.
- `tx/result/<decimal-index>`: serialized tagged logical result. Receipt metadata stores the SHA-256 of the normalized, token-stripped JSON command. Replaying a previous index cannot mutate the database. A replay without an available receipt reports a non-executing rejection.

Apply builds candidate metadata, immutable image references and result bytes first. One atomic storage batch writes the new metadata, new image if any, receipt and deletions. The engine publishes in-memory state only after the durable batch succeeds. A crash before acknowledgment can leave an unknown outcome; a recovered valid batch wins, otherwise the committed entry is replayed. A discontinuous index is a fatal error, never a request to silently skip committed operations.

## Independent checks

`src/tx/history.rs` verifies histories of integer register reads, writes, deletes and half-open range scans without invoking SQL or the transaction engine. It enumerates schedules with memoization by (applied set, register state), optionally enforces real-time precedence, honors read-your-writes, discards aborted writes, and can compare a known final state. A violation includes a longest consistent prefix and conflicting observations at its frontier. Enumeration is bounded at 32 transactions and a caller-supplied state budget; budget exhaustion returns Inconclusive, not success. This is a bounded history oracle, not proof for arbitrary SQL.

```text
cargo test --locked --lib tx::
cargo test --locked --release --test tx_amplification -- --ignored --nocapture
```

- `dirty_nonrepeatable_and_phantom_reads` checks snapshot visibility before and after a concurrent publish, plus version reclamation.
- `concurrent_writers_same_snapshot_exactly_one_publishes` starts six client threads with a barrier; message application is serialized as it is in the node.
- `lost_update_conflict_is_durable_and_retry_resnapshots` covers failed commit recovery and whole-transaction retry.
- `write_skew_disjoint_keys_and_serial_history` feeds the independent verifier actual observations, then supplies a deliberately invalid double-commit history as negative control.
- `history_oracle_distinguishes_strict_order_budget_abort_and_ranges` checks verdicts, including inconclusive.
- `savepoints_recover_through_checkpoints_and_statement_failures`, `statement_and_transaction_atomicity` and `deterministic_expiry_and_lease_reclamation` cover branch restoration, cancellation, abort and expiry.
- `idempotent_receipts_are_scoped_to_payload_and_survive_restart` checks tagged idempotency, invalid payload reuse and gaps.
- `replay_after_crash_before_commit_fence` reconstructs seven cuts of a real commit WAL frame with the prior durable fence in disposable directories. This is a deterministic byte-level crash simulation, **not** a physical power-loss test.
- `tests/tx_amplification.rs` is a manual, single-engine, 100,000-row durability benchmark; its throughput cannot be compared to end-to-end replicated client requests.

- `seeded_five_client_sql_histories_match_independent_serial_oracle` exercises the production decision function on seeds 0 through 255 with independent strict schedule checking. It deliberately omits WAL I/O for that test only.
- `tag_eviction_reclaims_receipts` and `replica_digest_excludes_private_changes_and_local_timings` cover FIFO reclamation and checksum scope.

- `recovery_rejects_a_checksummed_image_with_a_bad_primary_mapping` injects a malformed primary-key mapping through a correctly checksummed storage write to prove recovery checks more than byte integrity.

### Local benchmark observation

The manual release test on the development PC's Docker engine (Rust 1.100.1, Linux x86-64, disposable container filesystem) inserted 100,000 rows as 100 parameterized statements and verified the row count and changed value after a checkpoint and reopen. A run after adding the committed-image checksum, but **before** enabling the additional SQL integrity scan at reopen, reported:

```text
100000 rows in 100 batches: 2.139779477s, WAL 168564867 bytes. Single-row update: 26.788862ms, WAL delta 3345580 bytes. Checkpoint: 3403776 bytes. Reopen: 40.700011ms.
```

This is one observation under concurrent development load. In an earlier run before adding the SHA-256 status field, the same workload took 2.868155253 seconds and the one-row update took 36.712461 ms; do not infer a performance improvement from the different wall times. The identical 3,345,580-byte WAL delta illustrates the cost of the full-image format.
