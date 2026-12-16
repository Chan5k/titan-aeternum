# TITAN Phase IV: PROJECT LEVIATHAN

Phase IV is a qualification lab in its own checkout. It begins at Phase III commit 0ae634a. The earlier cluster, credentials, data directory and console never become a Phase IV dependency.

## Running on Windows

Run **Run TITAN.cmd** from this folder. It uses Ubuntu WSL with separate, private Linux-voter state at ~/.local/share/titan-phase4. The inherited MONOLITH console is at [127.0.0.1:3093](http://127.0.0.1:3093/) with native TITAN JSON voters only on loopback TCP 9571 through 9575. **Stop TITAN.cmd** stops only Phase IV. No Docker restart, public binding or external exposure occurs. The launcher checks the running native binary against a release SHA-256 and confirms a real quorum read before reporting ready.

Use the [Leviathan browser workspace](phase4-browser.md) to work with native sandbox records, run isolated labs, and inspect proof reports from the same MONOLITH interface.

The Windows demo's cluster runs TITAN's existing replicated SQL engine. The new record store, PostgreSQL protocol lab and tenant qualification are separate, explicitly scoped components; the old SQL engine is not transparently backed by them.

On source-only Linux, build using cargo build --locked --release --bin titan. Deployed Windows binary and hash are under the ignored .titan-local cache. Original Phase I to III docs are historical; their loopback numbers and supervisor must not be used by this checkout.

## New components

- **Record MVCC**: small-transaction point-record API, atomic durable ordered batches, transaction-local writes, bounded snapshots, fine-grained updates without rewriting a full SQL image. It is not a switch for general SQL. Proofs and API semantics are limited to that point model.
- **Migration**: phase4_migrate is a logical **offline** one-table migration from the old native SQL engine directory, not arbitrary schemas, indexes, SQL-to-SQL compatibility, an in-place migration, or a method to transform a running node. Start from a complete, verified offline engine copy. Never point it at active node data. The exclusive engine fence guards the source once open; an existing destination always fails closed. It preserves value arrays/column metadata and validates every value after reopen. The destination format does not automatically enforce the source's foreign keys or constraints.
- **Mutation scaling**: phase4_record_bench creates new temporary stores, syncs its record commits, records WAL deltas and wall-clock latencies, and reopens/validates updated values. Linux process I/O counters are not an independent hardware read amplification oracle. Mutations of a compact point record are not equivalent timings to full SQL parsing and constraints.
- **PostgreSQL compatibility**: the separate PostgreSQL wire endpoint bridges to the real TITAN engine. Consult the compatibility matrix for exactly what existing clients and SQL shapes were verified. Do not treat it as a drop-in PostgreSQL server or expose it publicly.

## Reproduction

Use a fresh private Linux working directory with native disk-backed ext4/xfs for durability experiments. On WSL, /tmp may be tmpfs; set TMPDIR to a known disk directory or use the checked wrapper. The normal Windows console has no real customer data.

~~~bash
cargo test --locked --release
cargo test --locked --release --example phase4_migrate
cargo run --locked --release --example phase4_record_bench -- 10000 100000 1000000
cargo run --locked --release --example phase4_migrate -- DISPOSABLE_OFFLINE_COPY ABSENT_RECORD_TARGET my_table id
~~~

Any output folder without MIGRATION-VERIFIED.json is not a completed migration. Choose a new empty target name after a failed migration, after inspection. For a database group the original Phase III offline backup/restore procedure is distinct and remains supported for the replicated SQL engine.

To reproduce the combined five-drill qualification using the checked binaries:

~~~bash
python3 -B tools/phase4_qualification.py --binary .titan-local/titan-phase4-linux --migrator .titan-local/titan-phase4-migrate-linux --output evidence/phase4-my-new-run.jsonl
~~~

This command needs native Linux or Ubuntu WSL, OpenSSL and taskset for the private tenant fixtures, and a fresh output filename. The PostgreSQL migration/client matrix needs separate dependencies from its own guide. Read the [scope report](phase4-results.md), [agent roster](phase4-agents.md) and [coverage matrix](phase4-coverage.md) before drawing production conclusions.
