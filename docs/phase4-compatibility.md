# Phase IV · PostgreSQL interoperability

**Not a PostgreSQL replacement.** Ten real clients/libraries exercised; three GUI products untested. A check below refers only to the named path. It does not certify full SQL, metadata, or operational compatibility. The gateway reports TITAN's actual version, not a fictional PostgreSQL release.

## Client matrix

| Client | Observed scope | Boundary |
|---|---|---|
| psql 17.12 | TLS verify-full, simple DDL, DML, BEGIN/ROLLBACK, SELECT, COPY text via piped EOF and script terminator; tab, newline, backslash, NULL round trip | No interactive catalog commands verified |
| psycopg 3.3.10, libpq 18.7 | SCRAM/TLS; wrong password and no-TLS rejected. Extended prepared reads in text and binary, writes, transaction states, six-table comparison, cancel_safe on a stalled quorum read with 57014, same session after restart | **Partial:** prepared-cache cleanup after rollback emits a warning. See trace below. No general executor preemption proof. |
| asyncpg 0.32.0 | Prepared lookup with bound integer and exact Unicode result | No pool/reset or ORM certification |
| node-postgres 8.23.1 | Named prepared lookup, bound UPDATE, read own write, rollback and read again | One connection |
| PostgreSQL JDBC 42.7.7 | JDK 21, JVM timezone UTC, prepared lookup, verify-full | Non-UTC environment was rejected; no catalog checks |
| SQLx 0.8.6 | Rust PostgreSQL driver bound lookup decoded as String | No compile-time schema queries |
| Diesel 2.4.1 | PostgreSQL connection, typed bind and QueryableByName over sql_query | Not proof that generated ORM SQL works |
| Prisma 6.19.0, adapter-pg | Bound $queryRaw read succeeds | Generated findUniqueOrThrow fails with TITAN UNAUTHORIZED. No permission workarounds. |
| SQLAlchemy 2.1.10 | Failed during initialization | pg_catalog.version() rejected; application SQL did not run |
| Django ORM 6.1.4 | Failed during initialization | Requires PostgreSQL 15+, rejects TITAN's version |
| DataGrip, DBeaver, pgAdmin | **Not run** | GUI compatibility unknown. JDBC alone is not evidence. |

The probe compares actual returned values, including an apostrophe and non-ASCII text, rather than counting a successful connection. All third-party probes use stock client software. No PostgreSQL server runs during the target application/driver phase. Native quorum reads bypass the wire gateway.

**Remaining cleanup defect:** libpq trace after intentionally detecting destination drift shows CommandComplete ROLLBACK, then a separate DEALLOCATE ALL error (0A000). Psycopg logs rolled_back_with_error. The session reports IDLE and independent reconnection confirms the expected contents. The warning is real; client-side prepared-cache cleanup is unsupported. Trace is restricted to post-authentication control responses. See evidence/phase4-pgclients.jsonl, especially rollback-trace.

## Bounded migration challenge

- tests/phase4_pgclients_migrate.py is the importer. Call capture(source, names) on a fresh autocommit psycopg connection, import_snapshot(target, tables, report), then reconcile(target, capture(source, names)) after quiescing writes. Use only a fresh private destination. No implicit production credentials or network targets.
- PostgreSQL 16.2 source isolated on loopback with fresh SCRAM secrets. One repeatable-read, read-only capture obtains catalog definitions and rows from explicitly selected plain public tables. Only simple lower-case names, BIGINT primary keys, BIGINT/TEXT values, NOT NULL, single-column UNIQUE (including associated indexes) and acyclic simple REFERENCES to a primary key are in scope. TITAN recreates its own indexes; physical PostgreSQL index files, names, ACLs, collations, views, sequences, triggers and extensions are not transferred. NUMERIC and an independent secondary index were explicitly rejected.
- Six tables, 128 rows apiece, deterministic seed 7731. Each table's DDL, inserts, ordered readback and manifest progress commit together. The test deliberately interrupts the importer after two committed tables, reconnects and resumes against an identical capture, checking both completed digests. This is a controlled interruption, not a mid-commit power-loss test. Changed snapshots cannot resume. Divergent destination state is rejected.
- Reconcile rescans both sides in memory and applies changed rows in one target transaction. One insert, update and deletion verified, then zero row changes on repeat. This is **not WAL-based CDC**, live replication or a large database utility. Constraint-sensitive reorderings can fail rather than being rewritten. Keep writers stopped through final validation. Do not expose a partially migrated database.
- Four small psycopg workflows in tests/phase4_pgclients_apps.py: stock reservation and receipt, paired ledger posting, idempotent renewal and queued event processing. One identical suite on the same initial data, first on the PG reference, then on TITAN after stopping PostgreSQL. Actual commits, failed constraints (23505, 23503, 23502), aborted transaction (25P02) and rollback. This is a workload fixture, not four deployed services.
- Compare all ordered application rows, not just totals. SHA-256 of canonical JSON for the six final tables: a3b6936cc1d696e94686ad91f8ef48506797b6c8ebe14b08583ce4fab73cf778. Same on both clients and via native read before and after all five disposable voters are killed and restarted. Individual voter engine hashes include additional test tables, so they differ from the application hash.
- Cutover procedure: fence writes, capture and reconcile, verify every digest and validate client features before changing a DSN. Before permitting target writes, rollback means retain the PostgreSQL source and restore its DSN, keeping the partial destination offline. After independent target writes, stop both, reconcile those changes separately and validate before failback. No reverse replication or automated live cutover claim.

## Repeat from repository root

Linux x86_64, non-root, Python 3.12 with pip, Node 24, JDK 21, OpenSSL, Rust/Cargo, libpq development files, SSL-enabled psql and PostgreSQL 16 initdb/postgres. Ports 28541–28545 must be free. Only children started by this runner are killed. The evidence used the release TITAN SHA-256 recorded on line one. No running cluster is needed.

```bash
set -euo pipefail
export LAB="$(mktemp -d)"
python3 -m pip install --only-binary=:all: --target "$LAB/py" 'psycopg[binary]==3.3.10' asyncpg==0.32.0 SQLAlchemy==2.1.10 Django==6.1.4
export PYTHONPATH="$LAB/py" NODE_PATH="$LAB/node_modules"
cp tests/phase4_pgclients_node/package*.json "$LAB/"
cp tests/phase4_pgclients.prisma "$LAB/schema.prisma"
(cd "$LAB" && npm ci --ignore-scripts --no-audit --no-fund && PRISMA_GENERATE_SKIP_AUTOINSTALL=1 CHECKPOINT_DISABLE=1 ./node_modules/.bin/prisma generate --schema schema.prisma)
curl -fsSL https://repo.maven.apache.org/maven2/org/postgresql/postgresql/42.7.7/postgresql-42.7.7.jar -o "$LAB/jdbc.jar"
echo "157963d60ae66d607e09466e8c0cdf8087e9cb20d0159899ffca96bca2528460  $LAB/jdbc.jar" | sha256sum -c -
cargo build --manifest-path tests/phase4_pgclients_rs/Cargo.toml --locked --target-dir "$LAB/rs"
cargo build --release --locked --bin titan
python3 -B tests/phase4_pgclients.py --binary target/release/titan \
  --pg-bin /usr/lib/postgresql/16/bin --psql "$(command -v psql)" \
  --jdbc "$LAB/jdbc.jar" --rust "$LAB/rs/debug/titan-pgclients" | tee "$LAB/results.jsonl"
```

For the exact reference PostgreSQL used here, install pgserver==0.1.4 with --no-deps --only-binary=:all: --target "$LAB/pg" on CPython 3.12 x86_64 and set --pg-bin "$LAB/pg/pgserver/pginstall/bin" instead. Wheel SHA-256: 1a5d07c61d51f2abfef4ef61e2ef5cd014b994f7e09de8d3c140d2cf370e84a8. Use a separate TLS-capable psql (the bundled 16.2 client lacks SSL). Debian PostgreSQL client 17.12-0+deb13u1 used here. Version and file hashes are recorded. The runner exits nonzero for a failed baseline path or incorrect returned data. **--strict** additionally fails on any unsupported ORM path; the current matrix is intentionally not all green. Review driver failures even when baseline succeeds.

