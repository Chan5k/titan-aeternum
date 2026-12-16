# Incremental SQL qualification evidence

Base: `8da0e9d82a75eb1d0a8e268a020371493891b3ce`. The merged PR #1 release
used for control/compatibility is SHA-256
`973ddd5a52bea1e013f712e13bdb28b4f5b671444ca30262bbb2ddd1c1f9c6eb`.
Candidate native release binary SHA-256:
`68ba45aea68b4ea5b911667379510174f01b424d4d205d9987aa84edac763db6`.
The release build used the pinned Cargo.lock and the Rust toolchain in
`rustc.txt`. Verify `candidate-source.sha256` from repository root.
This bundle changes source and adds evidence; native executables and
build caches are not distributed.

| Gate | Final result | Reproduce / inspect |
|---|---|---|
| Rust suite and examples | 179 passed, 0 failed, 9 pre-existing manual ignored tests; one pre-existing TLS deprecation warning | `cargo test --locked --release --all-targets --no-fail-fast`; `rust-all-targets.log` |
| PR #1 Python client | 10 passed | `python3 -B -m unittest discover -s tests -p test_core_guarded_client.py -v`; `python-guarded.txt` |
| Physical and logical equivalence | 8 Rust integration cases, included above; checks V1/V2 byte equality, fallback/pinned sessions, signed zero, unique handoff, migration, corruption and real cap | `cargo test --locked --release --test core_incremental_overlay` |
| Interrupted durable Store operations | 113 separate process interruption histories across 7 operation types; release matrix passed | `process-interruption-release.jsonl.gz`; `python3 -B tests/core_incremental_crash_verify.py evidence/core-incremental/process-interruption-release.jsonl.gz` |
| Real three-voter SQL | 132 observed incremental apply profiles, 129 distinct receipt-pressure writes, four expired retries with identical protected rows; all voters at index 147 with same logical digest after replacement and restart | `three-voter.jsonl`; `tests/core_incremental_three_voter.py` |
| CLI and authentication | Real PR #1 binary refuses V3; live lock rejects migration; writer rotation/grant changes, reader denial and shared-role receipt behavior tested through native TCP | `cli-acceptance.jsonl`; `tests/core_incremental_cli_acceptance.py` |
| Independent SQL reference | 2,000 randomized cases against PostgreSQL 16.2; 4,480 PG statements, 4,737 TITAN exchanges, 445 matched errors, 257 retained replays, 47 exact optimized path checks and one cold reopen. All comparable normalized legacy/candidate native observations match. | `pg-*.json`, `pg-*.jsonl.gz`; `python3 -B tests/core_incremental_pg_verify.py evidence/core-incremental/pg-control-pr1.json evidence/core-incremental/pg-final.json` |
| Native performance | 1,000 random-key acknowledgements per size/mode at 10K, 100K and 1M, plus 9,000 candidate-only hot/random/insert-delete operations across the same three sizes. Raw loopback TCP, fence, WAL, peak memory, checkpoints, and forced materialization recorded. | `bench-comparison.json`, `bench-*.jsonl.gz`, `bench-integrity.jsonl`; see benchmark documentation |

The full reproduction recipe is `bash tools/core_incremental_verify.sh
BASELINE_BIN POSTGRES_BIN_DIR WORK_PARENT NEW_EVIDENCE_PARENT` on Linux
with Python, psycopg, a PostgreSQL server installation, Rust and disk
space for disposable native databases. The component commands were run
against the pinned candidate; the convenience wrapper was syntax checked
but was not executed as a second complete qualification.

Representative median client ACK for guarded random writes: 5.32 → 2.82
ms at 10K rows, 55.38 → 2.96 ms at 100K, 253.86 → 2.21 ms at 1M. At 1M
the legacy median encoded logical image was 34,889,178 bytes; the candidate
encoded zero whole-image bytes and 78 median changed-row bytes per apply.
Total measured engine + Raft mutation WAL for 1,000 requests was
125,613,919 → 48,715,674 bytes. These are one sequential run per mode on
shared cloud hardware, not production throughput or a clean machine
isolation claim. Large checkpoints and fallback still cost real work;
the candidate-only forced-cycle trace retains that cost separately.

Unqualified: 10M baseline/candidate (resource preflight), power loss,
separate physical failure domains, mixed-version deployment, general
incremental SQL, cross-shard transactions, and production readiness. An
offline evidence checker verifies consistency of archived observations,
not a new native execution. Reproduction requires fresh commands.
