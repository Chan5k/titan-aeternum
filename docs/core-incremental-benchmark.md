# Guarded point writes on a native TITAN voter

**Experimental, single machine.** This compares the merged guarded-receipt baseline
(`8da0e9d82a75eb1d0a8e268a020371493891b3ce`) with the opt-in incremental
candidate. Both use the normal release server, a fresh directory per size, one
voter, one client, the authenticated newline-JSON TCP API on numeric loopback,
no TLS and no durability overrides. This is not a KV microbenchmark, a
replicated/networked throughput claim, a concurrency test or a device power-loss
test. The test data is synthetic; the database work is real.

## Read the evidence first

From the repository root, recompute the comparison from the 15,000 individual
mutation samples without running a server:

```bash
set -euo pipefail
d=evidence/core-incremental
python3 -B tools/core_incremental_report.py "$d/bench-baseline.jsonl.gz" \
    "$d/bench-incremental.jsonl.gz" --workloads "$d/bench-workloads.jsonl.gz" \
    | cmp - "$d/bench-comparison.json"
```

The verifier reconstructs keys, amounts, cardinalities and percentiles, checks
the paired fixture, hash, fence and recovery evidence, and requires complete
mandatory tiers. It checks consistency, **not** authenticity. The raw traces are
JSON Lines in gzip; SHA-256 values in the comparison refer to decompressed bytes.
`bench-integrity.jsonl` records two intact native streams accepted and 23
negative controls rejected by the observer (wrong workload/format/sequence or
damaged CRC, footer or fence). Only disposable post-shutdown copies were damaged.
These checks are not TITAN fault-injection results. WALs and test DBs are
temporary; rerun to observe them rather than treating a JSON summary as a WAL.

## Paired results

Each tier has 1,000 timed, acknowledged guarded SQL updates to distinct keys.
Numbers are a **single run** on a shared VM, Linux 6.18.64 x86-64, 9 logical
CPUs exposed (AMD EPYC 9V45), 10,206,448 KiB RAM, ext4, CPython 3.12.16.
There was other work on the VM during baseline measurements. The candidate ran
later, not interleaved or CPU/IO-isolated. Do not treat ratios as portable
speedups or infer that larger databases are faster.

| Rows | Path | p50 / p95 / p99 ACK ms | Timed / observed writes/s | Both WALs, bytes | Peak KiB | Four checkpoints, ms |
|---:|:---|---:|---:|---:|---:|---:|
| 10K | baseline | 5.315 / 9.419 / 27.150 | 153.98 / 143.15 | 90,683,475 | 11,224 | 78.89 |
| 10K | candidate | 2.823 / 6.227 / 11.181 | 294.86 / 253.83 | 48,616,711 | 10,856 | 67.99 |
| 100K | baseline | 55.384 / 107.799 / 199.277 | 16.09 / 15.84 | 97,673,088 | 53,824 | 289.67 |
| 100K | candidate | 2.961 / 7.919 / 24.906 | 249.12 / 210.73 | 48,629,136 | 49,416 | 172.18 |
| 1M | baseline | 253.855 / 447.145 / 559.733 | 3.60 / 3.57 | 125,613,919 | 477,312 | 1,199.87 |
| 1M | candidate | 2.214 / 3.711 / 5.615 | 411.29 / 198.40 | 48,715,674 | 467,896 | 1,731.78 |

The candidate's observed p50 ratio from 100K to 1M was 0.75, below 3.
**Checkpointing still scales with size**; the four candidate calls took
1.73 s at 1M vs 0.17 s at 100K. **10M was not run**: both traces record a
conservative preflight skip below 12 GiB available memory or 10 GiB free disk.
This is a harness safety policy, not a measured TITAN limit. The largest
fixture actually persisted and reopened here was 1M rows.

* Fixture: `ledger(id INTEGER PRIMARY KEY, amount INTEGER NOT NULL)`, keys
  0 through N−1, amount 10,000. Seed via SQL batches of at most 40,000; verify
  COUNT and SUM. Activate with one untimed guarded update on N−1. For i=1…1000
  use `UPDATE ledger SET amount=amount+? WHERE id=?`, parameters 1 and
  `(499729*i + 1234) % N`. This is a fixed stride, not random. Every new
  request has a distinct guard, deadline expected index + 8. No client retries
  during measurement.
* Nanoseconds via `perf_counter_ns`, nearest-rank percentiles. ACK includes
  JSON, socket connect, write, durable server response and client decode.
  Timed rate is 1,000 divided by the summed duration of four 250-operation
  segments, including client loop overhead. Observed rate also includes the
  checkpoint before each segment (snapshot + store checkpoints), status,
  independent WAL parsing and trace emission. Neither includes seeding,
  election or final recovery. Peak is Linux VmHWM on the serving process up
  to the last segment, including seeding, **not** a per-request allocation.
* Inspection is outside the ACK timer. For every mutation, check both
  TWL1 frame sequences, checksums, footers, physical file lengths and TFNC
  commit-fence CRCs; compare Raft command and commit index, SQL applied index,
  guard, receipt hash and expected overlay edit. Reconcile WAL byte counters
  with native status at every segment boundary. After the final uncheckpointed
  segment, SIGKILL and re-elect; retry the same last guard, verify aggregate
  and all 1,001 affected primary keys through quorum queries, and match the
  pre-kill and recovered logical digests. Both modes recovered identical
  logical digests at each size.
* WAL is the sum of actual engine **and** Raft frame bytes across resets, not
  whole-device IO. Excludes fence-sector rewrites, snapshots, checkpoints and
  filesystem amplification. Baseline median encoded image lengths are
  329,178 / 3,389,178 / 34,889,178 bytes (logical lengths from image manifests,
  **not** physical WAL bytes; chunks are deduplicated). The candidate persisted
  one row value per operation (median 72 / 75 / 78 bytes); its median metadata
  alone is still 50,581 / 50,564 / 50,598 bytes. The retry window and metadata
  dominate. A 78-byte row is **not** a 78-byte commit.

## Supplemental patterns: candidate only

One new voter per size, in order: 1,000 hot updates at N/2; 1,000 Python
Random(438912) uniform updates with replacement; 500 inserts of N…N+499 with
amount 5353 alternating with deletes of 0…499. Each phase starts at a
materialized logical anchor, retaining prior committed values and receipt
history; the first phase includes cold receipt growth. There is **no matched
baseline for these three patterns**. The baseline above is fixed stride only.

| Rows | Pattern | Net overlay rows | p50 / p95 / p99 ACK ms | Timed / cycle writes/s | Both mutation WALs, bytes | Peak KiB | V3 checkpoint / materializing BEGIN / rollback / next checkpoint, ms |
|---:|:---|---:|---:|---:|---:|---:|---:|
| 10K | hot | 1 | 2.348 / 4.865 / 7.096 | 378.37 / 320.16 | 48,517,272 | 11,136 | 24.65 / 4.17 / 2.19 / 8.25 |
| 10K | random | 941 | 1.958 / 2.909 / 7.114 | 459.98 / 383.38 | 51,997,722 | 12,072 | 18.93 / 6.07 / 2.63 / 7.74 |
| 10K | insert/delete | 1,000 | 2.012 / 3.035 / 6.751 | 458.75 / 382.73 | 52,155,327 | 12,140 | 22.02 / 9.22 / 2.02 / 7.33 |
| 100K | hot | 1 | 1.989 / 3.214 / 6.379 | 443.79 / 367.19 | 48,545,088 | 49,444 | 44.24 / 13.09 / 2.97 / 26.64 |
| 100K | random | 996 | 1.988 / 3.103 / 6.978 | 437.73 / 358.87 | 52,029,795 | 51,748 | 41.85 / 23.00 / 1.97 / 28.06 |
| 100K | insert/delete | 1,000 | 2.289 / 4.897 / 9.156 | 363.56 / 302.99 | 52,127,421 | 51,748 | 50.46 / 21.24 / 3.73 / 36.95 |
| 1M | hot | 1 | 2.226 / 3.135 / 4.620 | 421.83 / 272.22 | 48,635,776 | 469,924 | 461.73 / 128.66 / 2.86 / 228.37 |
| 1M | random | 999 | 2.093 / 2.900 / 5.099 | 444.69 / 252.41 | 52,048,966 | 469,924 | 430.55 / 170.69 / 3.41 / 464.31 |
| 1M | insert/delete | 1,000 | 2.067 / 2.827 / 5.160 | 433.04 / 260.69 | 52,141,539 | 469,928 | 482.04 / 136.68 / 2.72 / 449.64 |

Cycle rate includes timed calls plus status, inspection and a forced
maintenance cycle after **each** phase, not normal automatic cadence. BEGIN
pins and materializes; ROLLBACK releases the pin. The combined checkpoint RPC
is not a standalone snapshot time. Separate BEGIN/ROLLBACK WAL lengths are in
`maintenance.begin_rollback_wal_B`. Peak includes maintenance and prior
phases. Post-cycle full aggregates and indexed checks on every changed key,
trace output and final SIGKILL/restart digest check are outside both rates.

**Measured vs inferred.** The observer found a full logical image record in
each of 3,000 baseline writes and a single changed row record, no new image
or block, in each of 12,000 candidate writes. The schema has no secondary
index. Supplemental raw operation counts include tombstones: engine five
operations on 384 writes, six on 8,616, three puts each; Raft two puts each.
Final overlay cardinality and net payload bytes are distinct from cumulative
writes. Native last-apply profiles sample the last request of each paired
segment and pattern only (21 candidate observations, all incremental, zero
logical image bytes, no re-anchor). All nine forced BEGIN profiles show a
re-anchor and nonzero logical image bytes. See `src/tx.rs` (`Engine::apply`,
`stats`), `src/tx/incremental.rs` (`Overlay::stage`), `src/sql/point.rs`,
`src/node.rs` and `src/storage/wal.rs`. The point branch bypasses full-image
encode/hash and publishes through `Arc::get_mut`; that is **code-path
evidence**, not independent counters of all hash calls, materialized rows
or allocations. The profile bucket named `image_hash_and_dedup_us` includes
incremental staging as well. Status digest computation, snapshots, recovery
and materialization can all process an entire image. No soft-cap rollover,
oversize writes, non-PK tables, secondary indexes, multi-voter performance,
long soak, or permanent size-independence is established by this benchmark.

## Reproduce from source

Use Linux with a durable local work directory, Python 3.10+ and locked Rust
release builds. Run from the candidate checkout with the baseline commit in
local Git history. Build hashes may differ with toolchain, path and flags.
Compare identities in the raw headers; neither executable is bundled.

```bash
set -euo pipefail
out=$(mktemp -d "$PWD/titan-bench.XXXXXXXX")
mkdir "$out/base" "$out/work"
git archive 8da0e9d82a75eb1d0a8e268a020371493891b3ce | tar -xf - -C "$out/base"
cargo build --locked --release --bin titan --manifest-path "$out/base/Cargo.toml" --target-dir "$out/base-target"
cargo build --locked --release --bin titan --target-dir "$out/candidate-target"
base="$out/base-target/release/titan"
candidate="$out/candidate-target/release/titan"
sha256sum "$base" "$candidate"
python3 -B tools/core_incremental_bench.py --mode baseline --binary "$base" \
  --work-parent "$out/work" --rows 10000 100000 1000000 10000000 > "$out/base.jsonl"
python3 -B tools/core_incremental_bench.py --mode incremental --binary "$candidate" \
  --work-parent "$out/work" --rows 10000 100000 1000000 10000000 > "$out/candidate.jsonl"
python3 -B tools/core_incremental_workloads.py --binary "$candidate" \
  --work-parent "$out/work" > "$out/patterns.jsonl"
python3 -B tests/core_incremental_bench_integrity.py --binary "$candidate" \
  --work-parent "$out/work" > "$out/integrity.jsonl"
python3 -B tools/core_incremental_report.py "$out/base.jsonl" "$out/candidate.jsonl" \
  --workloads "$out/patterns.jsonl" > "$out/comparison.json"
echo "$out"
```

Measured release SHA-256:
baseline `973ddd5a52bea1e013f712e13bdb28b4f5b671444ca30262bbb2ddd1c1f9c6eb`;
candidate `68ba45aea68b4ea5b911667379510174f01b424d4d205d9987aa84edac763db6`.
