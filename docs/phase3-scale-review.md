# Phase III | Independent scalar aggregate verification

**Decision:** no semantic blocker observed in the tested COUNT/SUM path.
This is not a storage, crash-recovery or distributed-cluster certification.

The original WSL run in `evidence/phase3-scale-wsl.txt` inserted 10,000,000
records in 216.65 seconds, then failed at `tests/phase3_scale.rs:61` on
`SELECT COUNT(*), SUM(amount) FROM ledger` after reopening. The scan attempted
to materialize rows, exceeding its 192 MiB guard. That failure remains
evidence of the original defect, not a successful scale test.

## Independent comparison

I compiled the candidate in an isolated Linux copy, comparing SQL results
with both DuckDB 1.4.4 in memory and the pre-change TITAN release adapter.
DuckDB only acted as an external reference, never a TITAN execution backend.
No live database or cluster was used. Plan samples and elapsed times are
removed before comparing TITAN output; the script retains assertions against
actual operator names, measured row counts and absent EXPLAIN-only metrics.

- 13 sizes from 0 to 16,384 rows. Seed 917483, 22 randomized aggregate
  projections per size, plus fixed cases. Responses are counted per SQL
  request, not per timed internal execution.
- 565 SELECT result sets matched DuckDB. Two further SELECTs crossed the
  signed 64-bit SUM limit in opposite directions: TITAN correctly rejected
  both just as before, while DuckDB returned a wider integer. These are
  intentional type differences, not two extra matching result sets.
- 370 SELECTs used Streaming Aggregate. The fixture includes repeated
  aggregates, aliases, COUNT on TEXT and nullable columns, an empty table,
  all-NULL and mixed groups, signed cancellation, and the 512/513 projection
  boundary. Five invalid expressions or excessive-width cases were rejected.
  All 13 EXPLAIN-only plans had absent actual counts and timings.
- At a four-column estimate of 176 bytes/row (48 + 4 x 32), the one-output
  scalar COUNT(*) and integer SUM crossed from the prior plan at 372 rows
  (65,472 bytes) to streaming at 373 (65,648 bytes). COUNT(text) and mixed
  eligible aggregates streamed even on small inputs.
- Guard controls exercised LIMIT/OFFSET, HAVING, ORDER BY, GROUP BY, DISTINCT,
  filters, self-join, CTE, derived table, expressions and REAL SUM.
  These do not acquire a general streaming guarantee: materializing scans
  can still fail on larger inputs. Memory is proportional to the projection
  width for the new fold state, not for the underlying stored table.
- No output or error mismatch against the inherited adapter. The scalar
  aggregate and child scan measurements overlap: do not sum their timings.

## Reproduction

From the repository root, with Python 3.12 and Rust in PATH:

```sh
python3 -m venv .venv-review
.venv-review/bin/python -m pip install duckdb==1.4.4
cargo build --release --locked --example phase2_pg_sql
.venv-review/bin/python evidence/phase3-scale-review/scale_differential.py target/release/examples/phase2_pg_sql
```

Append the path of a separately built pre-change adapter to perform the
additional exact comparison of inherited TITAN columns, rows, errors and
affected counts. Without it, `inherited_adapter` is false. Use normal Python
with assertions enabled. Expected result digest and counts are in
`evidence/phase3-scale-review/scale_differential.json`.

Tested SHA-256 values:

- Candidate src/sql/query.rs: `75832c74f1c2245058d556bdf6059d0862a922cc3f2ee3342e59e838d2677b46`
- Inherited src/sql/query.rs: `239802f9b01efa182306c3984f6375e3248e8b3b2bf449454116395018e42f00`
- Candidate Linux adapter: `db733c1d978d531d6d6e479c83abcccd72d35df368af927b9f3a64349127e754`
- Inherited Linux adapter: `15f0b2f13d916a1395b87d32faf2b88511683ceee4692ff6fb8b9e9fc11e34b4`

The 10-million-row restart probe is separate: rerun it on a machine with
sufficient capacity before claiming that end-to-end milestone.
