# Phase II • Independent SQL audit

## What broke, and what was checked

The original SQLite lane had 43 read comparisons (small mutable fixture, one join). It was a real but narrow oracle, not PostgreSQL coverage. This lane bypasses the SDK and calls the real parser, binder, planner, executor and catalog checker via [the release adapter](../examples/phase2_pg_sql.rs). [PostgreSQL 16.15](../evidence/phase2-pg-fixed.json) is a separate, disposable process used **only** by the Python verifier. No port is published. Each run starts empty; the PostgreSQL data directory is tmpfs. The Rust executable receives statements, not expected answers, through its stdin. These comparisons do **not** exercise Raft, persistence, transaction isolation, authentication or TCP.

Seed **6312026** produced 5,000 randomized cases in 17 template families plus 291 full-state checks after updates and 25 setup/directed statements: **5,316 statements** per run, not 5,316 distinct queries. Random data contains negative and null keys/values, false and unknown booleans, quoted strings, and duplicates. Ordered results use a total tie-breaker. Coverage includes filters, expressions, subqueries, CTEs, nullable joins, three-way joins, grouping, aggregate/HAVING, mutation, errors and rollback. Matching requires row order and values, DML affected counts and declared PostgreSQL SQLSTATE vs TITAN error class. Only float-vs-float comparisons use 1e-12 relative/absolute tolerance. Column metadata, exact diagnostic text and plans are not cross-database comparison criteria.

The initial replay had **7 mismatches**. All were from directed probes, not the 5,000 random templates. After repairs **0 mismatches** on exactly the same SQL corpus and PostgreSQL answers. Offline checker SHA-256 for the unchanged case stream: `e7de3678c5b28bf400ee09c0ef721b6075fac6697ed8dc4d01d5b053bf785108`.

| Trace index (0-based) | Baseline result | Repair |
|---|---|---|
| 6 | Signed minimum literal rejected before parsing unary minus | Accept magnitude 2^63 only after unary minus or negative DEFAULT. Reject positive overflow. |
| 7 | BIGINT minimum modulo -1 incorrectly reported overflow | Return zero remainder. Division by -1 at the minimum still fails. |
| 15 | LIMIT NULL / OFFSET NULL rejected | Use no bound / zero, including parameterized nulls. |
| 16, 17 | GROUP BY ordinal and output alias failed | Resolve valid ordinals and aliases, preserve input-name precedence and reject aggregates as grouping keys. |
| 18 | DISTINCT accepted ORDER BY an unprojected column | Reject the ambiguous ordering. |
| 24 | AVG(min_i64, max_i64) silently returned 0 instead of -0.5 | Accumulate signed integer inputs exactly in i128 before converting AVG to float or narrowing the final SUM. |

[Regression tests](../tests/phase2_sql.rs) cover all seven defects and additional wrong-answer or overflow controls. PostgreSQL NUMERIC exceeds TITAN's i64 final SUM range, and TITAN AVG returns f64, not arbitrary precision. No broad equivalence claim: this is a bounded overlapping grammar using BIGINT and C collation, not all PostgreSQL features, type resolution or collation behavior.

## Independent checks on the second build

- [Four new and ten original Rust SQL tests](../evidence/phase2-pg-native-regressions.txt) passed on prebuilt native release test binaries. Tests were run separately from the Raft campaign.
- [Native replay](../evidence/phase2-pg-native-replay.txt): the separately built Linux executable produced 5,316 answers matching the stored PostgreSQL trace. This is the **same corpus**, not another 5,316 random cases or a second live PostgreSQL run.
- [Ten negative controls](../evidence/phase2-pg-controls.txt) modified real results in memory and were all rejected. A corruption test is evidence for the verifier, not for the SQL implementation itself.

## Indexed access profile

Single-process, release Rust, 100,000 in-memory rows (id, n); one warmup, 31 measured repetitions per fixed query. Clock brackets only `titan::sql::run`: parsing, planning, execution and result construction, not parsing JSON input, serialization to wire, MVCC admission, I/O, consensus, TCP or Docker startup. Plans and raw nanoseconds are in the summary JSON. No CPU pinning; concurrent machine activity can affect timings. Results below are microseconds, median / p95, NOT replicated requests per second.

| Query shape | Baseline µs | Repaired µs |
|---|---:|---:|
| id = 34567 | 2.615 / 3.917 | 2.675 / 3.918 |
| 34567 = id | 4,391.784 / 5,011.162 | 2.645 / 2.955 |
| 50000 ≤ id < 50017, ordered | 3,558.797 / 4,087.524 | 8.607 / 26.141 |
| id > 1234, descending, LIMIT 10 OFFSET 4 | 44,443.510 / 49,739.534 | 6.032 / 9.478 |
| ascending PK, LIMIT 10 | 44,579.039 / 48,269.751 | 4.128 / 10.590 |

The ordinary primary-key lookup was **already** fast locally and did not improve. It cannot explain the earlier end-to-end tens-of-milliseconds gap by itself. Reversed predicates previously forced a full scan. Two-sided index searches previously scanned one side and discarded the other candidates; now compatible bounds intersect, with explicit handling of contradictory ranges. A single-table PK order can scan either direction, without a redundant sort, stopping after OFFSET + LIMIT *matches*. This fast path is forbidden through joins, DISTINCT, grouping, derived inputs and unrelated sort keys. Costs and selectivities remain heuristic. The tests do not establish planner optimality or a production throughput claim.

## Reproduction on the Phase II machine

From the project directory using PowerShell, Docker Desktop Linux containers and Python 3.12. The script uses the local `rust:1-bookworm` image and the populated `titan-local-cargo-registry` crate cache with `cargo build --offline --locked`. The output volume `titan-phase2-pg-target` is separate. The locked cargo dependencies and Docker images must already be cached for an offline run. Image IDs and input hashes are in the evidence. Run sequentially, not against an actively changing source tree.

```powershell
# Recompute the verdicts and confirm exact baseline/fixed oracle equality, no Docker.
python -B tools/phase2_pg_verify.py baseline fixed
python -B tools/phase2_pg_controls.py

# Optional: run a native, freshly built release adapter against the saved oracle.
cargo test --release --locked --test sql --test phase2_sql
cargo build --release --locked --example phase2_pg_sql
python -B tools/phase2_pg_verify.py --native fixed

# Rebuild from current sources and re-run both engines, preserving prior evidence.
python tools/phase2_pg_diff.py --seed 6312026 --count 5000 --tag replay
python -B tools/phase2_pg_verify.py replay
docker run --rm --network none --mount "type=bind,source=$($PWD.Path),target=/work,readonly" --mount "type=volume,source=titan-local-cargo-registry,target=/usr/local/cargo/registry" --mount "type=volume,source=titan-phase2-pg-target,target=/target" -w /work -e CARGO_TARGET_DIR=/target rust:1-bookworm cargo test --locked --offline --release --test sql --test phase2_sql
```

[Verifier](../tools/phase2_pg_diff.py) • [Offline checker](../tools/phase2_pg_verify.py) • [Before](../evidence/phase2-pg-baseline.json) • [After](../evidence/phase2-pg-fixed.json) • [Before trace](../evidence/phase2-pg-baseline.jsonl.gz) • [After trace](../evidence/phase2-pg-fixed.jsonl.gz).

Each gzip trace contains every numbered query, expected status, both actual replies and verdict, including failures. The offline checker rebuilds the seeded cases, checks the trace digest, recomputes comparison verdicts and sample statistics, and checks current optimizer, lexer, evaluator and harness hashes for the repaired run. The summaries also record other source hashes that may differ as unrelated phases evolve. Hashes detect inadvertent drift; they are not independent attestation. The original source is preserved in the original project, not overwritten with the repaired version.
