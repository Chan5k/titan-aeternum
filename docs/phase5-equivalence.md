# Phase V • Finite equivalence checks for the TITAN SQL engine

**Research result, not a proof.** This exercises the real Rust SQL engine via
`examples/phase2_pg_sql.rs` on an isolated in-memory catalog, at the SQL source
revision carried into Phase V (`179bc09`, LF-normalized query SHA-256
`75832c74f1c2245058d556bdf6059d0862a922cc3f2ee3342e59e838d2677b46`).
It validates two existing optimizer decisions, not a new native compiler, a
runtime certification gate, a distributed test, or a new rewrite installed in
the optimizer. Some pairs test candidate SQL identities, not optimizer internals.

## Run

From the repository root with a working Rust toolchain and Python 3.10+ with
SQLite (only standard library modules are used):

```sh
cargo build --locked --release --example phase2_pg_sql
python3 tests/phase5_equivalence.py --out evidence/phase5-equivalence-local.json
```

With a different Cargo target directory, pass `--adapter PATH_TO_phase2_pg_sql`.
The adapter must be rebuilt from the checkout being assessed: the report records
the binary hash and local source hashes separately, not a build attestation.
SQL opened here never contacts a live cluster. At EOF the adapter invokes its
catalog audit; a nonzero exit, incomplete fixture or protocol failure aborts
the run. Check the process status before reading any existing output file.
A completed mismatch run exits nonzero and includes the first twelve diagnostics
with reconstruction SQL. Without `--out`, the full JSON goes to stdout.

## Bounds and oracles

| Family | Input domain | Fixtures | SQL pairs |
|---|---|---:|---:|
| Fused versus general scalar COUNT/SUM | Ordered lengths 0–4 over NULL, −1, 0, 1, i64::MIN, i64::MAX, −2⁵³ and 2⁵³+1 | 4,681 | 4,681 |
| Sparse primary/unique probes and identities | Ordered left lengths 0–3 over NULL, 0, 1, 2 × two independent right keys (each absent, NULL payload, −1 or 1) | 1,360 | 9,520 |
| Unpadded derived join and inner predicate pushdown | Same left domain, lengths 0–2 × right lengths 0–2 with NULL, −1 or 1 payloads | 273 | 546 |
| Truth table and scalar guards | All nine TRUE/FALSE/UNKNOWN pairs in a relation; constant and error expressions | 1 | 5 |
| Numeric guards | Ten targeted probe values including signed zero and rounded large integers, REAL and INTEGER keys, plus incompatible TEXT | 10 | 30 |

1. The Python oracle independently computes expected bags by nested iteration,
   SQL three-valued predicates, or exact integer folds. Canonical JSON sorting
   preserves duplicates, column names and distinctions between booleans,
   integer and floating results. No result-order assertion is intended.
2. Both candidate and baseline run on TITAN and must match the independent
   oracle **and** one another. The adapter exposes plans on its last repeat;
   only read-only queries request two executions. Only the returned result
   counts, not two independent observations. A successful check also needs
   measured plan nodes, including required probes, hit counts and exclusions.
3. SQLite executes both texts where semantics coincide. It is not the oracle
   for TITAN's Boolean values, incompatible-key errors, division by zero or
   final-only i64 overflow. Native SQLite SUM is checked only when every partial
   sum is guaranteed representable. An empty/all-NULL SUM must be NULL.
4. Adding `WHERE true` prevents scalar fusion. Wrapping the indexed side in a
   derived query prevents adaptive base-table probes. In sparse fixtures 48
   nonmatching keys intentionally alter cost selection, two with NULL unique
   tickets. Unique tickets invert key order; three-way queries check that
   rebinding still projects the correct aliases. Unpadded cases include empty
   tables on either side. The numeric tests check matches, not preservation of
   signed-zero bits in floating result transport.
5. The validator requires actual distinguishing witnesses for ten **invalid**
   rewrites, including dropping unmatched rows, replacing IN with a join over
   duplicates, moving a division ahead of its guard, checking overflow before
   cancellation, and reassociating floating-point addition. Each witness is
   replayed on a fresh TITAN process using its recorded setup. These examples
   are intentional negative controls, not ten engine defects.

## Captured result

`evidence/phase5-equivalence.json`: Linux x86-64, rustc 1.100.1, release,
Python 3.12.16 and SQLite 3.55.0. Two runs produced byte-identical JSON, with
6,325 fixtures, 14,782 pairs, 29,564 TITAN outcomes and 24,660 SQLite
outcomes. Ten negative controls produced and replayed distinct counterexamples;
zero unexpected failures. The 2,902 expected integer-overflow outcomes represent
1,451 pairs. Dry EXPLAIN additionally checks that neither aggregate path
evaluates those totals while planning. Successful execution plans include
3,230 Streaming Aggregate and 3,230 Hash Aggregate nodes. Counts are operator
occurrences, not independent trials or benchmarks.

The `comparable_transcript_sha256` hashes canonicalized fixtures and TITAN
comparison outcomes without timings or environment identities. Compare it and
the status, counts, source hashes and witnesses across reruns. This is bounded
evidence for the stated inputs only. No claims about arbitrary SQL, unordered
LIMIT, storage, concurrency, PgWire, machine code, JIT or production safety.
