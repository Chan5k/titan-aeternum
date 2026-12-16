# Performance and reproduction | 16 December 2026

**A batched row is not a request.** On five local replicas the 100,000-row failure drill loaded **8,810.1 rows/s**. That is 100 sequential SQL inserts of 1,000 rows, not 8,810 independent commits per second. The client benchmark below is the measure to use for individual requests.

## Five-replica run

[Raw run 117032cc](../evidence/demo-117032cc.jsonl) ended with `pass` in **33.957 s**. The timers below cover different phases; do not sum them to estimate service downtime.

| Phase | Observed | What was timed or checked |
| --- | ---: | --- |
| Load | 11.351 s | Generate parameters, submit 100 batches, then verify the count. About 8.81 batch inserts/s including the count; excludes schema setup. |
| Leader loss | 0.839 s | From starting Compose SIGKILL of node 1 until status polling observed node 5 as the sole leader among respondents. Includes Docker and polling overhead; not the time to the first successful post-failure write. |
| Two concurrent writers | 110.22 ms median; 663.18 ms p99 | 16 individual inserts per client across the leader change; SQL retries included. The local acknowledgement journal flush and 140 ms sleep after each call are **not** in the latency. With only 32 samples p99 is the maximum. |
| 2:3 split | Majority succeeded | Peer RPCs were filtered in both directions. Node 2 in {2,3,4} acknowledged value 31415 for key 8000001. The conflicting write on node 5 in {5,1} timed out. A timeout alone does not establish rollback; the post-heal and restart checks matter. |
| All five stopped mid-transaction | 8.954 s | From starting Compose up through election, convergence, reading and matching the acknowledgement table, verifying 100,000 ledger rows in 100 ranges and attempting transaction cleanup. This is **restart plus verification**, not just WAL replay. |

The five nodes reported matching commit/applied indexes of 863 at the recovery check, before more verification SQL advanced the log. The harness requires equal, valid committed-image SHA-256 values at convergence. Its ordered result check matched **33 acknowledged rows** (32 writer inserts and one majority insert) to an independently flushed client journal. The private uncommitted row was absent from those results. All ledger triples matched their deterministic formula, and the final two balances matched five seeded transfers and summed to 200,000. These checks cover one observed failure schedule, not all failure histories or all physical files.

## Replicated point reads

[Benchmark of ledger_117032cc](../evidence/benchmark.json) after the failure drill:

| Workers | Checked reads | Wall time | Aggregate queries/s | Median | p99 |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 128 | 8.9390 s | 14.3 | 67.946 ms | 92.105 ms |
| 8 | 128 | 6.9494 s | 18.4 | 430.830 ms | 745.491 ms |

Eight clients delivered about **29% more aggregate throughput**, but median latency was **6.34 times** as high and p99 **8.09 times** as high. These observations favor limiting outstanding interactive requests rather than maximizing parallelism on this workload.

[Client workload](../tools/benchmark.py): each run draws the same sequence of random keys with replacement (seed 632), splits the work by striding across workers, and checks `SELECT amount FROM ledger_<id> WHERE id = ?` against `(id * 17) % 173`. Counts are **total**, not per worker. Each thread reuses a client with a cached leader but opens a fresh loopback TCP connection per attempt. It waits for one result before issuing the next. The wall rate includes pool startup and result checks; per-call latency includes serialization, routing, retries, quorum, durable application and response decoding. There is no independent arrival stream, separate warm-up or repeated-trial confidence interval. p99 is nearest-rank (observation 127 of 128 at that sample size).

**Earlier runs, not interchangeable with the failure drill:** [6e32fc52](../evidence/demo-6e32fc52.jsonl) loaded 100,000 rows in 9.551 s (10,469.6 rows/s) **without** the failure sequence. The [initial benchmark](../evidence/benchmark-initial.json) of this ledger measured 13.8 queries/s at one worker (70.238/99.216 ms p50/p99), 17.5 at eight (450.952/493.580 ms), 128 calls per setting. [3e2a42e0](../evidence/demo-3e2a42e0.jsonl) was a 1,000-row rehearsal. Different data volumes, code revisions and concurrent development activity preclude attributing the differences to any individual change.

## Cost model and next experiments

1. **Write amplification is directly measured.** The [isolated engine test](../tests/tx_amplification.rs) in the [release output](../evidence/rust-release-tests.txt) reported 168,564,867 WAL bytes after 100 batches. Updating **one row** added 3,345,580 bytes, nearly the size of the 3,403,776-byte checkpoint file. This is a separate temporary, single-engine database, not the cluster. [Transaction apply](../src/tx.rs) encodes and hashes full changed images. [Raft persistence](../src/node/durable.rs) instead writes the changed suffix and header. First compare page/row deltas with the full-image baseline at fixed cardinality and fixed batch sizes. Track bytes per mutation and re-run crash, rollback, digest and serializability checks.
2. **Trace the gap before tuning.** The example primary-key scan took 10 microseconds inside one EXPLAIN ANALYZE. It excludes the network and replication path and is not a client latency sample. [Node processing](../src/node.rs) serializes journal persistence, application and maintenance. Even SELECT goes through Raft and stores metadata and a receipt. Measure queue wait, journal sync, quorum wait, SQL, durable apply, checkpoint stalls and SDK attempts separately. Compare the same release with and without dashboard polling. Do not assign a percentage of latency to fsync without those traces.
3. **Reduce round trips and flushes safely.** Test bounded group commit with the same durability-before-reply ordering, followed by reusable framed connections on both SDK and server. For ordinary reads, evaluate a current-term quorum read barrier and local apply fence only after specifying transaction, expiry and receipt semantics. A follower-local read or removing syncs is not an equivalent benchmark.

Node status is supplementary: `metrics.latency_us_p99` uses up to 1,024 local completions, not end-to-end logical requests. Check timeouts, rejections and pending separately. CPU is expressed relative to one core; RSS is process memory, not Docker's total memory. `engine.storage` and top-level `storage` refer to separate state-machine and Raft stores. Checkpoint rotation means a current WAL size is not cumulative bytes written.

## Reproduce from the repository root

Windows host, AMD Ryzen 9 9900X (12 cores / 24 logical CPUs), Python 3.12.10, Docker Desktop Linux x86-64 engine 29.7.2 (24 CPUs, 32,388,071,424 bytes of Docker RAM). [Compose](../compose.yaml) gives each replica a separate named volume, 512 MiB memory limit and 48-PID limit. Two Tokio workers per node. The [release build](../Dockerfile) uses Cargo.lock and `rust:1-bookworm`; the tag floats, so record the actual image ID, compiler version, dataset and machine on reruns. The benchmark's environment string is hard-coded, **not** hardware discovery.

Use an isolated local TITAN lab with nobody else connected. **The chaos command deliberately stops and restarts the five project nodes.** It creates new test tables, not a clean database. Existing tables affect full-image costs. Do not delete volumes or rerun against a shared instance. Keep Python assertions enabled. Save an existing benchmark first because the script replaces `benchmark.json`.

```powershell
.\tools\start-titan.ps1
docker image inspect titan-local:dev --format '{{.Id}}'
docker info --format '{{.Architecture}} cpus={{.NCPU}} ram={{.MemTotal}} version={{.ServerVersion}}'
python -B tools/titan_client.py status
python -B tools/demo.py --records 100000 --batch 1000 --writes 16 --chaos
if ($LASTEXITCODE -ne 0) { throw 'Demo failed; inspect its partial journal' }
$run = Get-ChildItem evidence/demo-*.jsonl | Sort-Object LastWriteTime -Descending | Select-Object -First 1
$events = Get-Content -LiteralPath $run.FullName | ForEach-Object { $_ | ConvertFrom-Json }
if ($events[-1].event -ne 'pass' -or $events[-1].records -ne 100000) { throw 'No completed 100k run' }
if (Test-Path evidence/benchmark.json) {
    Copy-Item evidence/benchmark.json ("evidence/benchmark-{0}.json" -f [guid]::NewGuid())
}
$ledger = $events[0].ledger_table
python -B tools/benchmark.py $ledger --records 100000 --ops 128
if ($LASTEXITCODE -ne 0) { throw 'Read benchmark failed' }
.\tools\cargo-docker.ps1 test --locked --release --test tx_amplification -- --ignored --nocapture
```

**Limits:** five containers share one host and disk subsystem. This does not establish multi-host durability, production throughput, a guaranteed sub-two-second failover, 10,000 independent SQL operations/s, sub-10 ms p99, 1,000 concurrent clients or 10 million rows. The supplied demo caps records at 100,000; the client benchmark caps each setting at 2,000 operations. A meaningful scale test would vary concurrency and read/write mix over sustained intervals, measure achieved versus offered load including failed attempts, and repeat across independently hosted replicas.

