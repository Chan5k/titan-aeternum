# Convergence: native UUID v1 (experimental)

Base: `5b4bf4a1ef61514a93887a06670e369e253b8d22`. This addition does not convert an existing database or qualify a Bastion migration.

## Enforced offline boundary

The default Cargo build rejects UUID DDL with the baseline parser error and rejects the Uuid serde variant on store reopen or snapshot install. Only the explicit `convergence-uuid-lab` build supports in-process Engine/SQL experiments. In that build the native binary omits its node, protocol and serving modules altogether and exits 78 before argument parsing, sockets, Tokio setup, maintenance handlers or storage access, regardless of topology or environment. No network service is offered for UUID. The library exports no server, the baseline examples open no listening sockets, and the PostgreSQL gateway cannot reach a lab node. Its OID mapping lacks UUID: do not claim OID 2950, pgwire, mixed binaries, or cluster readiness. Use separate disposable data paths. A future serving implementation requires an independent version/consensus/storage compatibility design and review.

## Contract

- New native SQL type `UUID`. Non-null inputs encode exactly 16 octets; case, outer braces, omitted hyphens, and hyphens after four-digit groups are accepted. Input is not a float, integer or arbitrary string; malformed values are rejected even in predicates on empty tables. Native JSON SQL inputs are text or null, not user-supplied tagged objects. Native result strings are always lowercase 8-4-4-4-12.
- In the existing native snapshot/row format, the column kind is a new enum variant `Uuid`, and the payload is a tagged object with exactly one `$uuid` field containing 32 lower-case hex digits. The 16 octets are **hex encoded**, not packed on disk. A native index has its own `u` key prefix; lexical order on equal-width normalized nibbles is unsigned byte order. No preexisting TEXT/REAL/DECIMAL values or earlier schema variants are reinterpreted.
- New code reads old schema representations. An old binary does not implement the new enum/payload. Do not mix versions across a cluster, downgrade a UUID-bearing store, or restore a UUID-bearing snapshot on an old binary. No protocol feature negotiation or mixed-version support is implemented.
- Qualified shapes: native single-table insert/update/delete; UUID PK/UNIQUE; nullable values, NOT NULL; matching single-column FK with restrictive deletion; literal UUID defaults; direct named/wildcard projections and COUNT(*); literal/bound UUID equality, inequalities, is [not] null, compound and/or/not; order by source columns. Assignment of a non-UUID column to a UUID column or implicit UUIDâ†”TEXT column comparisons are rejected.
- Deliberately fail closed on UUID-bearing tables for joins/CTEs/subqueries, generated defaults (`gen_random_uuid()`), general functions/computed projections, grouped queries, implicit casts, IN lists and other unqualified shapes. No attempt to change the PG-facing type OID/binary format/ORM support. Client-generated UUIDs are for isolated rehearsals only, not a substitute for Bastion's database defaults.
- Native prepared templates and delegated indexed-read workers decline UUID-bearing tables. The ordinary typed interpreter handles them. Physical incremental point edits also decline these tables; the engine's existing full-image fallback handles the DML. No performance or throughput claim.
- `NUMERIC/DECIMAL` remains **blocked** for a Bastion migration. Unconstrained NUMERIC appears in usage quantity and four credit/ledger balance fields. This patch does not change legacy native numeric semantics. Do not turn old floating values into purported exact decimals.

The ordinary build can continue to serve its existing SQL dialect; an invalid UUID command may still consume a command index as a logical rejection, just as on its pinned predecessor. It cannot change SQL state through that command. The laboratory feature cannot start a server; it is not a switch for heterogeneous deployment.

## Reproduce

From this checkout in Linux/WSL with the locked dependencies available:

```sh
cargo test --locked --offline --jobs 2 --features convergence-uuid-lab --test convergence_uuid --test convergence_uuid_boundary
cargo test --locked --offline --jobs 2 --test sql --test phase2_sql --test phase3_query
cargo test --release --locked --offline --jobs 2 -- --test-threads=2
```

The public tests use the actual SQL executor and physical Engine, not a mock. They exercise PK and unique lookups, 128-bit ordering against an independent unsigned-integer oracle, rollback on malformed/duplicate/referenced edits, old unchanged table representation, tagged snapshot validation, WAL cold reopen, checkpoint, snapshot install into a fresh store, and the incremental-format fallback. An Engine reopen in these tests is not a hardware power-loss test, mid-write interruption, or a distributed/five-node qualification. The lab preflight and source PostgreSQL remain unchanged.
