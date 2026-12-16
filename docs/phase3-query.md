# Phase III · Runtime-adaptive unique-key joins

**Scope:** OMEGA §§5.2, 8 (a bounded subset). See `src/sql/query.rs` (`choose_probe`, `Probe::execute`, `join_shape`, `push_join`). The optimizer now decides whether to open the right table at all, after left filtering/materialization, on a single immutable TITAN SQL snapshot. There is no learning agent, external DB in the engine, native-code JIT, historical plan cache, or automatic DDL in this path.

## Decision and semantics

* Eligible: a simple cross-input equality on a right base table's primary or UNIQUE key without a pushed right filter. Both INNER and LEFT are supported. Filtering an entire right input can raise an expression error even on rows never matched; those plans keep their previous behavior. Non-unique, non-equality and derived right sides keep ordinary plans.
* Estimate one search for a primary key, two for a secondary key. Compare `left_rows × searches × (1 + floor(log2(max(1, right_rows))))` against a full right scan's row count. Prefer probes only if strictly cheaper in these heuristic units, with at most 8,192 left rows. The comparison does not account for string length, cache locality, or tie sorting. Actual left cardinality replaces the estimate at execution. The planner uses no clock, stochastic trial, or local historical state for this decision.
* Verify every non-null outer key's encoding before probing; e.g., integer and real SQL equality is not bytewise equality. Otherwise use the existing join and its comparison checks. NULL never probes or matches. Missing LEFT hits emit a null-extended row. The same row/byte join budgets are charged. Probe hits are borrowed references until projected, not full-table materialization. The scan budget only applies to scans actually performed.
* Phase II's swapped hash join probes in right row-storage order. Preserve this order by stably sorting at most 8,192 borrowed hits by the right storage key when appropriate; this also handles repeated keys and indexes whose order differs from the primary key. The legacy `order_weight` carries only the old order/shape heuristic across multiple joins, derived queries and CTEs. The probe plan itself instead estimates at most one hit per input row, using current left cardinality when available. This avoids reporting a 100,000-row forecast for a one-row outer probe and avoids changing subsequent hash build sides. SQL clients should still specify a total ORDER BY when order matters.
* EXPLAIN does not execute data or populate timings. It reports a provisional choice; EXPLAIN ANALYZE shows the selected plan, cost comparison, observed outer cardinality, and probe/hit counts (repeated keys included). Timings are inclusive for the index join and its probe child; do not sum them. Probe selection is not separately timed. Only scan/probe counts, not buffer or disk reads, are inferred from plan nodes.

## Reproduction and limits

Linux x86-64, Rust 1.100.1, Cargo --release --locked. These are isolated SQL engine measurements on the Phase II source plus this query change, not the integrated network service. Use two private checkouts, taking the prior query source from baseline ba92e13 and the same benchmark harness on both. No test databases, binaries or credentials need to be copied.

```sh
# Both trees after copying examples/phase3_query_bench.rs to the baseline.
cargo build --locked --release --example phase2_pg_sql --example phase3_query_bench
# Current tree only.
cargo test --locked --release --test sql --test phase2_sql --test phase3_query
python3 tools/phase3_query_diff.py ../prior/target/release/examples/phase2_pg_sql ./target/release/examples/phase2_pg_sql
# Capture outputs separately. ABBA order reduces simple warm-up/order bias.
../prior/target/release/examples/phase3_query_bench > prior-1.json
./target/release/examples/phase3_query_bench > current-1.json
./target/release/examples/phase3_query_bench > current-2.json
../prior/target/release/examples/phase3_query_bench > prior-2.json
```

**SQL checks:** 7 new tests and 14 existing passed. Includes 400 generated expected-result comparisons using a nested-loop reference, signed zero, NULLs, aliasing and repeated keys, bindings, post-join WHERE, eligibility guards, both runtime switch directions, changed index contents, stable order across view boundaries. The separate seed-117 differential corpus produced 3,005 statement responses with zero differences vs the Phase II adapter, including 2,900 SELECTs. Of those, the 2,050 with an explicit total order matched Python SQLite 3.55.0 rows as an additional oracle; the unordered LIMIT cases use Phase II only. This is bounded evidence, not proof.

**Local microbenchmark:** 10,000-row outer and 100,000-row indexed inner. Two warmups, then 21 timed statements per query per process; all results checked. For each revision pool both runs (42 samples). Times include parsing, planning, and returning the in-memory JSON value; not data creation, JSON wire encoding, Raft, persistence, RPC, or client time. Median uses the midpoint of the two center observations; p95 is nearest-rank.

| Query | Prior median / p95 (ms) | Adaptive median / p95 (ms) |
| --- | ---: | ---: |
| 1 key, primary | 20.835 / 24.777 | 0.00846 / 0.01066 |
| 1 key, secondary UNIQUE | 21.881 / 30.044 | 0.00796 / 0.01061 |
| 5 rows after filtering 10,000 | 16.656 / 23.229 | 0.457 / 0.542 |
| All 10,000 rows, hash control | 20.558 / 26.039 | 22.101 / 26.274 |

The sparse cases skip the right scan entirely. Dense control median was **7.5% slower** in this small sample with overlapping run ranges; both used the hash path. This is not a general throughput gain, nor an isolated CPU benchmark. Background compiler/test activity was not controlled. An initial candidate with the old displayed row estimate also regressed on the dense median (23.46 to 27.18 ms); its pair is separate from the ABBA samples.

Evidence under `evidence/phase3-query-*`: `prior-{1,2}` and `current-{1,2}` for matched results, `before` and `first-candidate` for the exploratory pair, `tests` for Rust checks, `diff` for the independent query corpus, `manifest` for query-source, binary and harness SHA256s. The existing security module's rustls deprecation warning was unrelated and not silenced.
