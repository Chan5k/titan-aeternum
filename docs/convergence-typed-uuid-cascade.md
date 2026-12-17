# Combined offline UUID-cascade design

Base: f6d973202bf93d9cd596392f640dfdffaa8cc5d8. Standalone FK reference: 27da596bc2193d67e9c21fce55088897d5892aa6. This is a separate private, offline-only laboratory.

1. Keep only the existing convergence-typed-sql-lab feature. The executable must remain non-serving. Place the two-way isolated-store marker at Store's first open, also preflight native node paths in ordinary builds before locks or writes. Mark only newly created disposable combined lab directories; ordinary unmarked stores still work. Do not treat earlier builds or other paths as guarded.
2. Keep the existing canonical UUID cell (tagged 128-bit representation) and index address (u + normalized hex). Accept explicit single-column ON DELETE CASCADE only for existing integer or UUID keys of exactly matching Kind. Reuse typed binding rather than converting row values to text. Continue rejecting decimal keys/FKs and composite, deferred or SET NULL actions.
3. Before mutation, compute the deterministic closure and reject retained ordinary FK references, catalog cycles containing any cascade edge, or an over-budget plan. Keep top-level affected counts. Use the same exclusive in-process copy-on-write transaction publication, with the verified scopes of rollback, commit, and full-image reopen. Retain the existing typed incremental controls; do not extend their qualification to cascade or claim a serving layout.
4. Prove a synthetic UUID parent and UUID/decimal child, ordinary inbound and in-closure references, alternative UUID input, null predicates/references, wrong types, exact retained decimal values, checked index reuse, count, savepoint rollback and durable reopen. Compare a fresh independently executed PostgreSQL 16 data set after the exclusive native workload window closes. No data migration.

## Boundary confirmed by the Bastion catalog

Bastion remains on PostgreSQL. The separately rehearsed effective schema uses UUID foreign keys, including six composite FKs. Its strongly connected group of projects, protection profiles and signing keys contains both CASCADE and SET NULL relationships. This branch intentionally rejects a strongly connected component containing any CASCADE edge. It does not flatten that graph, widen a UUID key, introduce deferred constraints, or substitute NO ACTION for SET NULL. A later exact final-action graph design and independent test is a separate migration gate. None of those real relations or records is used by this fixture.

## Implementation and compatibility boundaries

- A typed SQL value already successfully bound as UUID uses its existing canonical 16-byte address, represented internally as normalized tagged hexadecimal. The cascade planner compares the original encoded FK value against the selected parent index addresses. It never uses the printable UUID as an untyped comparison value. NULL does not create an edge between rows. A child may carry exact NUMERIC(38,12) values but those columns are not eligible as keys or references.
- The previous no-action reference JSON pair is unchanged. CASCADE has an explicit new tagged reference shape that the ordinary decoder does not accept. SQL ordinary mode still does not expose UUID, exact NUMERIC(38,12), or the new action. Unmarked ordinary stores remain usable. This patched Store refuses a lab marker before locks/WAL; the ordinary native node and migration commands check the root and its conventional engine child. Earlier builds and unrelated filesystem consumers do not gain this protection. The single opt-in feature build omits serving modules and cannot be configured to accept network clients.
- The lab uses a newly marked directory. It does not adopt original #19 unmarked stores or standalone marked FK stores. The copied UUID/decimal controls still exercise their earlier typed fallback/checkpoint/re-install behavior with disposable marked paths. The combined UUID-cascade proofs target durable full-image storage only and do not qualify new cascade behavior in physical incremental layouts. No mixed-version, production, throughput, replication, general PostgreSQL compatibility or application cutover claim.
- The ordered planner checks the complete transitive deletion set and retained NO ACTION references before applying any change. Bounds are 8,192 distinct selected+descendant rows, 32,768 row visits, and 128 MiB estimated legacy row cost plus serialized typed object payload. Neither the selected IDs nor the descendant set is coerced. Only original target rows count in the command result. The application preserves untouched decimal bits and existing secondary indexes; allocation/order do not imply latency guarantees.
- Ordinary references form a dependency graph. Any component with an internal cascade edge is rejected on decoded-image validation and prospective CREATE/ALTER before publication. Pure ordinary cycles retain previously accepted behavior. Existing restrictions on ALTER of typed tables remain; the separate ordinary mixed back-edge regression exercises the prospective check. The decoded-catalog case is a generated typed JSON fixture plus the integrity function used by native snapshot/open paths, not a crafted physical disk or process interruption witness.

## Reproduce

From the checkout root and cached Rust dependencies, using a distinct build target directory:

~~~sh
export CARGO_TARGET_DIR=/tmp/titan-combined-uuid-fk-target
cargo test --locked --offline --jobs 2 --features convergence-typed-sql-lab \
  --test convergence_typed_fk --test convergence_combined_typed \
  --test convergence_combined_uuid_control --test convergence_combined_decimal_control
cargo test --locked --offline --jobs 2 --test convergence_typed_fk \
  --test convergence_combined_typed --test convergence_combined_decimal_control \
  --test sql --test phase2_sql --test core_incremental_overlay
cargo build --locked --offline --jobs 2 --features convergence-typed-sql-lab --example convergence_typed_uuid_fk_oracle
python3 -B tests/convergence_typed_uuid_fk_pg16.py --oracle-bin "$CARGO_TARGET_DIR/debug/examples/convergence_typed_uuid_fk_oracle"
~~~

The comparator uses a local Docker endpoint and requires the exact immutable, already-installed PG16 image ID written in the runner. It does not pull or use an existing database; the PostgreSQL source runs in a newly created networkless container. In WSL use `--docker docker.exe` if needed. No user database URL, credential, row, or file is accepted by the example.

## Recorded qualification

Exact code: `8453b2d95e04c12a1c1af7449dba85866491ae0d`; tree `344e61ed6ddcbe7365529959de2cfa3e59ac147f`. The [sanitized PostgreSQL16 result](../evidence/convergence/typed-uuid-cascade-pg16.json) pins the example checksum and all observed comparisons.

- **24 feature-mode tests passed; two separate ignored cross-build procedures were not run here.** This includes the four new UUID-cascade/marker/type/capability checks and the inherited combined, decimal and UUID controls, including physically incremental tests for typed SQL **without** the new cascade semantics.
- **27 default-build regressions passed; two separate ignored cross-build procedures were not run here.** An ordinary engine/Store/native node refuses both recognized marker types, including marker-only roots and nested engine directories. Invalid default-mode CASCADE grammar/metadata and normal unmarked operation were checked.
- The fresh exact-code comparator matched **12 observations** against PostgreSQL **16.15** (160015): four tables and twelve starting rows, target DELETE affected **2** parents (no cascade rows counted in that number), NULL predicate affected **0**, restrictive delete stayed atomic, savepoint rollback and commit matched, and unrelated child decimal retained `99999999999999999999999999.999999999999` exactly through close and reopen. An old UUID unique slot could be used again and the native index returned the correct row. PostgreSQL compared the logical row result, not an EXPLAIN/index performance measurement. The actual Rust Engine closed its store and reopened it; PostgreSQL did not restart, and power-loss and replicated-failure behavior were not tested.

Canonical observation SHA-256: `9fae7264171c75db17fa8396c4958df179e74e934b809ac158a667db54627c2a`. The prior #19 and standalone integer-FK evidence are unchanged. This branch is an isolated candidate for review, not production or cutover approval.
