# TITAN V3: physical storage for point SQL

**Experimental, opt in.** This is a local write-set projection of the native SQL engine, not a standalone database, a new SQL dialect or a different replication protocol. Native SQL remains authoritative. It does not convert an entire table into a new physical layout up front.

## Operation

1. Stop the node and back up its complete data directory. Use a matching release on every voter; this is not a rolling upgrade procedure. For an existing catalog, commit or abort outstanding sessions before stopping.
2. Run `titan migrate-incremental --data /path/to/node` against the **node** directory, not its `engine` child. The tool opens the real `engine` Store and takes its exclusive writer lock. It refuses missing engine directories, empty heads and active sessions. An already active V3 call is a no-op. No Raft index or SQL version changes.
3. Start the server with `TITAN_INCREMENTAL_SQL=1` for continuing opt-in on each boot. This also permits lazy activation from a legacy image on the first eligible successful point edit; a new database can create its schema normally first. An active V3 projection automatically reopens in incremental mode. A restart while a transaction is pinned may instead encounter ordinary V1/V2 metadata, so keep the configuration enabled.
4. Inspect the native status response. `incremental_sql` is the current local preference. `incremental_overlay` is null if there is no projection, or reports its physical anchor image ID, net row and secondary index record counts, and serialized payload bytes. These are not database row counts or bytes written per operation.

An earlier engine recognizes neither the V3 marker nor its overlay. No V1/V2 metadata key is kept while V3 is active: the preceding engine's nonempty-transaction-namespace check refuses to serve a stale anchor as the head. Do not remove the marker or change key names by hand. There is no in-place downgrade command. An old pre-upgrade backup excludes later writes; never substitute that backup into a live group or assume it preserves later retry outcomes.

## Publication and recovery

- `src/sql/point.rs` obtains a typed point change from native constraint validation. It covers ordinary single-row INSERT and indexed single-key UPDATE or DELETE on tables with integer primary keys, unchanged PK, and no incoming or outgoing foreign keys. A point miss is a successful zero-row operation. The primary and secondary maps used for SELECT remain those of the native committed SQL image; no separate read store is exposed.
- `src/tx/incremental.rs` stages a bounded-key net change per affected identity, not a mutation history. The physical key suffix is SHA-256 over JSON encoding of `(table, integer_pk)` under `tx/overlay/3/r/` or `(table, column_ordinal, encoded_unique_value)` under `tx/overlay/3/i/`. Payloads retain the full identity for comparison. Row payloads contain the typed anchor and latest rows (null for absence); index payloads contain the anchor and latest integer owners. NULL does not allocate a UNIQUE key. Returning to the anchor deletes the corresponding entry. Bytewise comparison preserves the sign of floating-point zero.
- `tx/state/3` stores the complete logical transaction state plus physical format version 3 and an overlay descriptor. The descriptor identifies the unchanged baseline `tx/image/<anchor>` and its canonical SHA-256 digest. The anchor is an **image ID**, not a commit timestamp: these can differ after an explicit transaction. Metadata includes inventory counts, serialized value bytes and an order-independent checksum (four wrapping sums of 64-bit words from SHA-256 of each key and value). The checksum detects inventory drift; it is neither an authenticated commitment nor the logical data digest.
- `src/tx.rs` places the typed mutations, UNIQUE changes, request outcomes, FIFO updates and applied index in the **same ordered Store batch**. `src/storage.rs` and `src/storage/wal.rs` persist the checksummed WAL frame and advance the durable fence before in-memory publication. There is no secondary commit or background write needed for visibility. On a fatal I/O/invariant error stop serving and reconcile by reopening; do not treat an interrupted acknowledgement as proof of rollback.
- Cold open validates format, physical counts, canonical records, baseline digest, before-images, constraints, index owners and retained outcomes. It removes all displaced keys before applying the final rows, so UNIQUE handoffs do not depend on scan order. It independently derives the expected net UNIQUE changes from rows and compares them with the stored index inventory. The complete logical image is checked and materialized in memory. SQL is not replayed from the overlay.
- Raft snapshots deliberately remain canonical logical `TITNSM01` or guarded `TITNSM02`, not a dump of local records. Installation over an active overlay clears the replaced keys in the same batch, keeping an empty V3 descriptor when there is a nonzero, unpinned replacement. A successful BEGIN materializes a conventional image before pinning; transactions and savepoints then use the existing MVCC path. An unsupported successful mutation over V3 re-anchors the new, unpinned head. Reads, rejected statements and retries do not force a new full image.

## Limits and interpretation

The local fast path allows a table name up to 256 bytes and a canonical point change (including both rows) of at most 128 KiB. At 16,384 total net records or 32 MiB of current encoded payload, the next modifying statement takes the materialized path. A single supported edit can add at most 511 records: one row plus two distinct keys per each of at most 255 secondary UNIQUE columns. The descriptor rejects more than 32,768 records or 64 MiB payload. This leaves slack for a single edit at the soft limit. Cleanup enumerates bounded keys only, never copying all values solely for deletion; each delete adds 13 bytes of operation framing and a 47-byte physical key. The existing Store frame maximum still applies to the **whole batch**, including materialized data, transaction state and results. These limits do not bound total disk usage, checkpoint cost, or available memory.

`last_local_apply.incremental` means the point plan ran; `incremental_payload_bytes` counts newly serialized row/index values staged for that operation, not keys, deletes, framing, state or receipts. `incremental_reanchored` distinguishes a materialization of a prior overlay. Count WAL bytes separately. Checkpoints, real Raft snapshots, recovery, explicit status digest calculation and fallback can still do whole-image work; this design targets ordinary admitted point changes, **not** constant-time whole-system performance or fully incremental checkpointing. Guarded SQL retry limitations from [the guarded contract](core-guarded-receipts.md) still apply.

## Focused reproduction

From a clean checkout with the Rust toolchain and locked dependencies:

```sh
cargo test --locked --test core_incremental_overlay
cargo test --locked --test core_guarded_receipts
```

The overlay suite checks CLI promotion, locking, V1 and V2 logical identity, cold reopen, checkpoint, index transfers and coalescing, long UNIQUE keys, signed zero, pinned reads, replacement snapshots, valid-WAL corruption fixtures, oversized fallback, and rollover at the real record-count threshold. These focused tests are not evidence of physical power-loss behavior or a distributed proof.

