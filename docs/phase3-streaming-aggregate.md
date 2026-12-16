# Phase III: bounded-state scalar aggregation

## Failure and scope

The unfiltered `SELECT COUNT(*), SUM(amount) FROM ledger` reads every ledger row but
returns only one. The former scan cloned projected values into a vector and
charged each row to the 192 MiB scan materialization limit **before** the
aggregate could start. With three fixed-width fields, this charges 144 bytes
per row (48 + 3 × 32), exceeding the cap at row 1,398,102. A successful
ingest, checkpoint and reopen therefore did not imply the verification query
could finish.

The physical planner in `src/sql/query.rs` now considers a fused scan after
ordinary name binding and grouping validation. It accepts a single unfiltered
base table and a projection consisting entirely of `COUNT(*)`, `COUNT(column)`
and/or `SUM(integer_column)`. Bound aliases and duplicates stay in output order.
Multiple folds share one traversal. A single fixed-width fold keeps the old
plan if its projected scan fits a 64 KiB planning threshold; single text counts
stream without estimating strings by slot size. This is a conservative plan
selection policy, not a measured optimal crossover.

CTEs in scope, joins, derived inputs, filters, DISTINCT, grouping, HAVING,
ORDER BY, LIMIT/OFFSET and unsupported aggregates/expressions use the normal
operators. Each nested query is planned on its own merits. The 192 MiB limit
still applies to scans that materialize input, including a semantically
equivalent query with `WHERE true`. This is not a general spill-to-disk solution.

## Execution and measurement

The iterator borrows actual rows from the current snapshot in primary storage
order. It increments the shared row counter for each observed row, excluding
NULLs from column counts and integer sums. A separate optional i128 sum
distinguishes all-NULL input from zero; final conversion to signed i64 reports
integer overflow, allowing cancellation before conversion. An empty table
returns one row with zero counts and NULL sums. No input-sized vector, row
clones, persisted summary, row-count shortcut or additional I/O is used.
For N rows and K aggregate expressions the fold takes O(N × K) work and
O(K) additional accumulator state. Existing table, WAL, checkpoint, reopen and
replication storage costs are **not** reduced by this change.

`EXPLAIN` does not scan and has null actual fields. `EXPLAIN ANALYZE` and
normal execution measure the **Sequential Scan** child (observed input rows)
and **Streaming Aggregate** parent (one output row). The operators are fused:
scan time includes updating the folds; parent time includes the scan and
finalization. Do not sum those elapsed times.

## Reproduction

Run in the project root on a filesystem suitable for the durability tests:

```sh
cargo test --release --locked --test phase3_streaming_aggregate -- --include-ignored --nocapture
cargo test --release --locked --test sql --test phase2_sql --test phase3_query
```

The manual scan-cap regression inserts 25,000 real, 256-column rows. It first
requires the materializing path to fail with the original limit, then verifies
the streaming total of 312,487,500 and the measured row count. Allow roughly
400 MiB transient memory for this test. The other regressions cover empty,
NULL and zero totals, both directions of integer overflow and cancellation,
aliases, snapshot visibility, EXPLAIN vs execution, fallback operators and
comparison against independent totals and the general evaluator.

The separate scale test is a single-engine storage check, not replicated
throughput. Only run this command with sufficient free disk and memory:

```sh
TITAN_SCALE_ROWS=10000000 cargo test --release --locked --test phase3_scale -- --ignored --nocapture
```

The test checks the aggregate after reopening the checkpoint and validates
2,048 point reads. A row-ingest milestone alone is not a pass. Require the
final verified row count, aggregate assertion and test runner success.
