# Offline exact NUMERIC(38,12) SQL experiment

This is an isolated in-process `Engine`/SQL experiment pinned to TITAN base `5b4bf4a1ef61514a93887a06670e369e253b8d22`. It is not a deployable TITAN mode, PostgreSQL dialect/driver, production finance implementation, or Bastion migration.

## Activation and compatibility

- The feature is `convergence-decimal-lab`, off by default. When enabled the `titan` binary contains no native node, serving protocol, or transport and exits with code 78 before handling any CLI/subcommand, reading or creating storage or binding an endpoint. This is enforced independently of argument, peer count, and environment.
- In the ordinary build `NUMERIC(38,12)` remains unavailable and the new stored column kind cannot be decoded. Bare `NUMERIC` and bare `DECIMAL` **keep their existing f64** semantics in both builds. Old snapshots and row bytes are not silently retyped. The ordinary build also rejects a lab store or snapshot rather than reading or serving an incompatible table.
- Only a new `NUMERIC(38,12)` declaration activates exact finite fixed-point semantics. The lab-only `DECIMAL('text')` or `DECIMAL($1)` constructor is **not PostgreSQL syntax or type coercion**: it accepts explicit ASCII decimal text with optional sign, 0 to 12 explicit fractional digits and a finite signed scaled magnitude at most 10^38−1. It rejects JSON numbers, explicit excess scale (even trailing zeros), exponents, NaN, infinity, whitespace, and input requiring rounding. Negative zero normalizes to zero.
- SQL scalars are represented internally by a private single-field object `{"$numeric_38_12":"<canonical signed scaled i128>"}`. Durable snapshots keep `Numeric38x12` in column metadata, and the scaled integer in unambiguous canonical base-10 form, not f64 or untyped numerics. The wire result through the library is canonical decimal **text**, with exactly twelve fractional digits. No server protocol, PG OID, automatic coercion, or compatibility claim.
- The scalar core is vendored unchanged from standalone commit `6df7ab217182eb5f6786c1e42e5958f48b7a3730`, blob `b07f679d3d75c35900ab87013feb96fb10c7fa32`, SHA-256 `902ac08078e114779a9c9499d501e4600211e64bdcac377a796a19f4f5bd7eeb`. Scalar arithmetic uses checked i128 add/sub and rejects both machine overflow and out-of-domain results.

## Bounded SQL

```sql
CREATE TABLE wallet (id BIGINT PRIMARY KEY, bal NUMERIC(38,12) NOT NULL);
INSERT INTO wallet VALUES (1, DECIMAL('9007199254740993.000000000001'));
SELECT bal, bal + DECIMAL('0.000000000001') FROM wallet WHERE id = 1;
UPDATE wallet SET bal = bal - DECIMAL('0.000000000001') WHERE id = 1;
```

Supported: one base table; ordinary BIGINT identifier keys; table CREATE, INSERT, direct UPDATE, DELETE; exact same-type comparison and ordering, checked +/−, three-valued predicates and NULL propagation; direct columns/wildcards and COUNT(*). Explicit typed add/sub supports exact operands and literal SQL NULL; casts, unsupported assignments and parameters, computed expressions outside the declared subset, and illegal shapes are rejected before scanning when resolvable at bind time. SQL NULL is passed as `NULL` rather than `DECIMAL(NULL)`. Runtime overflow atomically rejects DML without changing logical rows or the head data version; the existing Engine still records a committed command's applied index.

Deliberately excluded: DECIMAL PK/UNIQUE/FK, ALTER on decimal tables, decimal defaults, grouping/distinct/aggregating beyond COUNT(*), joins/CTEs/subqueries, multiplication/division, implicit numeric promotions, exponent syntax, precision/scale rounding, and every PostgreSQL protocol/ORM and distributed configuration. The regular interpreter handles the typed guard. Prepared templates, delegated indexed workers, and physical incremental point edits decline exact decimal tables; in an incremental-format store the engine falls back to its full logical image. No performance guarantee. This does not cover the unconstrained NUMERIC in Bastion; the migration gate must stay closed.

## Reproduce

Use the locked dependency cache from the repository root in an isolated Linux/WSL worktree:

```sh
cargo test --release --locked --offline --jobs 2 --features convergence-decimal-lab --test convergence_decimal_sql
cargo test --release --locked --offline --jobs 2 -- --test-threads=2

export TITAN_DECIMAL_TEST_HANDOFF="$(mktemp -d)"
cargo test --release --locked --offline --jobs 2 --features convergence-decimal-lab \
  --test convergence_decimal_sql -- --ignored --exact cross_build_decimal_store_and_snapshot
cargo test --release --locked --offline --jobs 2 --test convergence_decimal_sql -- \
  --ignored --exact cross_build_decimal_store_and_snapshot
unset TITAN_DECIMAL_TEST_HANDOFF
```

The two commands share one new synthetic test directory, in order (lab produces, default refuses). Do not point either at application data. Physical evidence covers WAL reopen, checkpoint, snapshot install into a fresh lab store, and refusal by the ordinary build. It is not a power-loss qualification or cluster test.
