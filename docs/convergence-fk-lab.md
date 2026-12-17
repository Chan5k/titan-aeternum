# Operation Convergence: isolated foreign-key cascade experiment

**Do not switch Bastion from PostgreSQL.** This is a separate, opt-in local engine branch, not a feature of the default TITAN binary, a supported cluster migration, or a recommendation to use this storage format. The experiment is based on TITAN `5b4bf4a1ef61514a93887a06670e369e253b8d22`, code commit `6f4e76dd3f15562581207e319851ad7e48b14101`, tree `4ced45c06db0513d2025b89ebf4ee3f5fb3b9599`.

The pinned Bastion source audit found 59 historical `ON DELETE CASCADE` declarations; at least 52 inline declarations use UUID. This experiment covers only TITAN's existing 64-bit integer representation, with PostgreSQL comparisons restricted to actual `BIGINT`. Separate UUID work has not been combined or qualified with these cascades. Deployed schema, `SET NULL`, wider PostgreSQL dialect, and actual application semantics remain unqualified.

## Accepted behavior

- At `CREATE TABLE`, an inline or table-level single-column reference to a matching integer primary key may end in `ON DELETE CASCADE`. An unqualified reference retains the existing immediate NO ACTION-like behavior. NULL references are unrelated. Multiple cascade edges to the same child row are deduplicated.
- A DELETE computes the full transitive set before mutating any table. It evaluates ordinary inbound references against the planned final state: a child already planned for deletion does not block; a retained child does. Table/key work is deterministically ordered, and only the rows actually matched by the original DELETE contribute to its affected count. Publication updates secondary uniqueness indexes and preserves row-sequence state.
- The budget includes at most **8,192 distinct deleted rows** (root plus cascaded), **32,768 row visits** (root predicate candidates and dependent edge/row inspections, including repeated visits), and **128 MiB of estimated logical row bytes** charged by the existing write accounting. Exceeding any budget rejects the statement before publication. These are bounded research defaults, not performance or total process-memory guarantees.
- Existing inserts/updates still verify referenced rows. A parent-key UPDATE does not trigger a cascade, and DDL restrictions do not change to cascading deletion. Unsupported here: composite, self/cyclic or deferred FKs; multiple references on one column; SET NULL, SET DEFAULT, ON UPDATE actions; adding a cascade with ALTER; TEXT, UUID and other non-integer cascade keys.
- The SQL executor uses the existing copy-on-write transaction snapshots and local durable full-image path. No new replication/durability claim is made. A failed statement in an explicit transaction marks that transaction failed until rollback or savepoint recovery; no partial cascade enters the working or committed snapshot.

## Deployment and storage boundary

No-option Cargo builds do not accept this grammar. That build retains the normal entry point and prior JSON reference shape `["parent","key"]`. The lab build writes cascade references as a distinct typed `{"cascade":["parent","key"]}` variant; the legacy representation cannot decode it, rather than silently treating it as NO ACTION. The dedicated feature binary excludes serving modules and exits 78 on normal CLI commands before touching a data path. Local Rust tests create a new lab-marked directory, and the feature build refuses to open unmarked paths or use incremental layouts and physical promotions. Do not copy lab files to a normal store or use a different binary to open them. Binary rollback, snapshot interoperability, mixed-version handling, Rust library use outside this fixture, and release distribution are not qualified.

## Reproduce

From the repository root using a Rust toolchain with the locked dependencies already cached and a separate build directory:

~~~sh
export CARGO_TARGET_DIR=/tmp/titan-convergence-fk-target
cargo test --locked --offline --test convergence_fk --test sql --test phase2_sql --test core_incremental_overlay
cargo test --locked --offline --features convergence-fk-lab --test convergence_fk
cargo build --locked --offline --features convergence-fk-lab --example convergence_fk_oracle
python3 -B tests/convergence_fk_pg16.py --oracle-bin "$CARGO_TARGET_DIR/debug/examples/convergence_fk_oracle"
~~~

The comparator requires the exact local PostgreSQL image ID in the [recorded result](../evidence/convergence/fk-cascade-pg16.json). It does not pull an image, accepts no database URL, starts one generated non-networked PostgreSQL instance and verifies the actual image ID and server major. Use `--docker docker.exe` when WSL reaches Docker Desktop via its Windows CLI. The TITAN executable used here is the fixed example, which accepts no path or fixture arguments. No preexisting databases are accessed.

## Observed results

- **6/6 offline FK tests**, including a blocked descendant not in the closure, an ordinary FK whose referencing row is inside the closure, multi-path and transitive deletes, multiple root matches, NULL, secondary unique-index reuse, explicit rollback/savepoint recovery (including rejection that did mark the transaction failed), commit and local reopen. Separate tests exercised both count limits and intact state after refusal, legacy JSON behavior and CLI/store guards.
- **23/23 default regressions**, across the legacy reference control, SQL, Phase II SQL and incremental overlay suites. This is not a full engine release qualification.
- **10/10 independent SQL observations** matched PostgreSQL **16.15** (server number `160015`) in a fixed four-table, twelve-row initial synthetic fixture. PostgreSQL also rejected retained-FK delete and key update with SQLSTATE 23503 and DROP with 2BP01. TITAN's durable store was closed and re-opened with a new Engine handle; PostgreSQL used a fresh psql connection, not a PostgreSQL restart. This is not hardware power loss, process-kill recovery or multi-voter evidence.

The archived synthetic result describes only this code commit and compiled example. The exact checkout rerun matched the first developmental run's canonical logical observations. Setup attempts where the WSL executable path or Docker CLI was unavailable did not reach either database and are not counted as fixture runs.
