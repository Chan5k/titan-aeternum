# Combined offline UUID and exact NUMERIC(38,12) SQL experiment

This is an isolated in-process `Engine`/SQL laboratory based on TITAN commit `5b4bf4a1ef61514a93887a06670e369e253b8d22`. It composes **two qualified encodings**, not two deployable or generally compatible products. It neither migrates Bastion nor enables a database server.

## Feature and compatibility boundary

- `convergence-typed-sql-lab` is the only feature for this experiment and is off by default. In that build the `titan` binary omits its node, wire protocol and serving transport modules entirely. It exits 78 before normal parsing, maintenance, filesystem or socket operations. Do not mix builds or use this as a server opt-in.
- The ordinary build still rejects UUID DDL and `NUMERIC(38,12)`; its decoder lacks both laboratory schema kinds. Bare `NUMERIC` and `DECIMAL` retain their existing binary-f64 semantics in both builds. Old SQL values are not reinterpreted. No real data, PostgreSQL OID/binary format, driver/ORM or wire compatibility, distributed qualification, or production cutover.
- On-disk schemas and values reuse the exact standalone UUID and decimal lab representations. `Uuid` stores a one-key `$uuid` object with its 16 network-order octets as 32 normalized hex digits and its own index key prefix. `Numeric38x12` stores a separate `$numeric_38_12` object containing a canonical base-10 encoding of its checked scaled i128. The vendored scalar is byte-identical to blob `b07f679d3d75c35900ab87013feb96fb10c7fa32` from standalone core commit `6df7ab217182eb5f6786c1e42e5958f48b7a3730`. Results returned by the library are canonical **text** values, not numeric conversion.
- The single typed binder uses declared columns and an explicit constructor to type each operand before planning or execution. UUID strings are recognized only from a literal or bound parameter in a UUID context. A TEXT column containing a well-formed UUID is still TEXT. `DECIMAL('...')` / `DECIMAL($1)` is an explicit **lab-only** constructor taking text (not JSON numbers); non-null exact operations use the checked core, and mixed exact/ordinary/UUID operands are rejected rather than promoted. Case/format normalization is UUID only; decimal parsing rejects exponents, NaN, infinity, excess scale, rounding and out-of-range values. SQL NULL follows three-valued predicates and column nullability.

## Supported lab subset and composition limits

```sql
CREATE TABLE wallet (
  id UUID PRIMARY KEY,
  receipt UUID UNIQUE,
  qty NUMERIC(38,12),
  credits NUMERIC(38,12) NOT NULL,
  memo TEXT
);
INSERT INTO wallet VALUES (
  '01234567-89ab-cdef-0123-456789abcdef',
  NULL,
  DECIMAL('9007199254740993.000000000001'),
  DECIMAL('1'),
  'synthetic'
);
SELECT id, qty, credits + DECIMAL('0.000000000001')
  FROM wallet
  WHERE id = '01234567-89AB-CDEF-0123-456789ABCDEF'
    AND qty > DECIMAL('1');
```

- Supports one base table per read, mixed-typed CREATE and INSERT, direct UPDATE and DELETE, UUID PK/UNIQUE, `COUNT(*)`, direct projections and source-column ordering, guarded UUID and decimal comparisons in the **same predicate**, and checked exact-decimal add/sub. UUID equality may use its primary/unique index; exact decimal sorting uses the numeric order of the scaled integer and has no index claim.
- The prior standalone public API regression cases are included as composition controls with only the Cargo feature name changed. General `ALTER` on any typed table is intentionally unsupported in this combined build. The original combined UUID+decimal evidence did not include CASCADE. The separate [offline UUID cascade follow-up](convergence-typed-uuid-cascade.md) extends only single-column delete cascades; cross-table typed joins, composite and deferred constraints remain outside scope.
- Both typed suites retain generated-default exclusions; UUID can have a validated literal default. Exact-decimal columns have no explicit defaults (enforced both at DDL and at snapshot/schema ingress), no primary/unique keys, and no explicit reference. Joins/CTEs/subqueries, group/distinct, arbitrary functions, casts, IN lists, multiplying/dividing exact values and implicit promotions are deliberately not implemented. Direct typed columns, decimal checked add/sub, and the explicit constructor are the only nontrivial scalar subset.
- Prepared physical read templates, worker read capture and incremental point mutation paths decline typed tables. Engine DML uses the existing full-image fallback, including in an incremental-format store. No speed/throughput claim. The original typed controls cover WAL replay, checkpointing and snapshot reinstall. In the follow-up, private combined lab directories must be created with the explicit marker; the ordinary Store/CLI refuses those paths before touching files, and the ordinary snapshot decoder still rejects typed contents. Those controls do not establish incremental or wire qualification for the new cascade behavior.

## Reproduce

From the repository root with the checked-in dependency lock and local dependency cache:

```sh
cargo test --release --locked --offline --jobs 2 --features convergence-typed-sql-lab \
  --test convergence_combined_typed --test convergence_combined_uuid_control \
  --test convergence_combined_decimal_control -- --test-threads=2
cargo test --release --locked --offline --jobs 2 -- --test-threads=2

export TITAN_COMBINED_TEST_HANDOFF="$(mktemp -d)"
cargo test --release --locked --offline --jobs 2 --features convergence-typed-sql-lab \
  --test convergence_combined_typed -- --ignored --exact cross_build_rejects_mixed_store_and_snapshot
cargo test --release --locked --offline --jobs 2 --test convergence_combined_typed \
  -- --ignored --exact cross_build_rejects_mixed_store_and_snapshot
unset TITAN_COMBINED_TEST_HANDOFF
```

The two-artifact test uses one new disposable directory, lab producer first. It tests a real mixed store and snapshot. Never point either build at application data. Standalone-decimal artifact rejection can also be rerun through the copied decimal control fixture's documented environment variable and ignored test.
