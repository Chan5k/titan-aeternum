# Velocity: bounded parallel execution for native quorum reads

**Status: opt-in research path, not a throughput or production claim.**
The default remains serial. The worker pool is only for the existing native
`type=query` request, not replicated `type=sql`, session statements or writes.
The consensus protocol, on-disk format and wire result shape are unchanged.

## Boundary and invariants

1. `protocol::decode_authenticated` verifies the credential, role and table
   grants on the original SQL before creating `Command::Query`. The ticket is
   single-use, with fixed SQL, parameters, one private reply and no capability
   to issue other commands. No cached role, raw token, session or mutable
   database handle is forwarded. Grants are static for the life of the node.
2. In `Node::finish_read` the leader needs the existing fresh current-term
   read quorum and an applied index at least as high as its read barrier.
   In this actor turn `Engine::capture_indexed_read` chooses the committed
   head (never an explicit transaction image) and binds the WHERE clause.
   The actor retains a unique ticket with term, applied index and head.
   The point of the read is this captured committed prefix, **not** when the
   client receives it. An overlapping acknowledged write may legitimately
   be newer. A read invoked after an acknowledgement cannot omit its effect.
3. `Database::capture_indexed` uses the ordinary access selector and native
   index iterator. Only immutable row versions, a small local schema,
   selected path + bounds, original cardinality, syntax tree and parameters
   leave the actor. A replaced row remains alive via its own Arc. Neither
   the source Database nor Table obtains a new strong **or weak** link.
   No file, store page, journal, checkpoint or transaction image is pinned.
   V3 may still take unique ownership after durability; the worker does not
   force table-wide copy-on-write. Dropping the view releases its old rows.
4. Workers run the normal SQL binder, predicate, projection, optional sort,
   aggregate, limit and result conversion. The scan substitutes the captured
   candidates, not a different SQL interpreter. It checks the independently
   chosen access path and exact encoded bounds using **original** table
   cardinality. A mismatch fails closed. Only a single base table with
   no nested sources can reach this branch; it cannot ask the actor to
   fill in missing data. A range is complete or not delegated at all.
5. The actor matches the ticket, checks the current leader and term again,
   rejects a regressed applied frontier, closed reply or expired deadline,
   and labels a successful answer with the **captured** index. A higher term
   invalidates a finished-but-not-yet-consumed answer too. A result cannot
   authorize a second read, proposal or log acknowledgement.

## Controls and resource model

| Setting | Default | Meaning when enabled |
| --- | --- | --- |
| `TITAN_QUERY_WORKERS` | 0 | 1–24 or `auto`: half the available logical parallelism, clamped to 1–8. This is a conservative heuristic, not physical-core discovery. |
| `TITAN_QUERY_LIMIT` | twice worker count | Between the worker count and 64 outstanding reservations, including queued, executing, awaiting actor delivery and cancelled work not yet reclaimed. |
| `TITAN_QUERY_BYTES` | 16 MiB | Decimal bytes, 65,536 through 67,108,864, shared logical admission budget. |

A shared FIFO gives first-arrived admitted work first access to idle threads;
it does not reserve a share per client or promise execution/completion order.
There are bounded request and completion mailboxes, fixed-size OS worker
pool, and a 64-read global ceiling including quorum waiters. Eligible work
over pool capacity returns `BUSY` rather than running on the actor. The
existing 3-second deadline includes the pre-delegation quorum wait. The
worker checks before evaluation, between rows and after execution. The actor
also checks on polling, term transitions and delivery. A cancelled slot
remains charged until worker completion; there is no silent early reuse.
Cancellation is cooperative (not hard real-time preemption). Dropping the
internal reply receiver is detected; a disconnected TCP client is **not**
guaranteed to be detected immediately because transport waits for a reply.
A caught per-query unwind yields `QUERY_WORKER_FAILED`, no automatic retry
or mutation. A mismatched completion or closed pool is a node error.
Teardown cancels, closes channels and joins threads before lock release.

Eligible: one-table indexed primary/UNIQUE equality or bounded primary
range, residual predicates, projections including one wildcard, simple
filtered aggregates, at most one order key and limit/offset. No CTE,
subquery, join, distinct, GROUP BY, HAVING, EXPLAIN or unfiltered scan.
At most 128 candidate rows, 32 schema columns, 16 projection expressions,
64 expression nodes, 2 KiB SQL and 32 parameters, along with text/name
and charge checks in `src/sql/query/parallel.rs`. Unsupported or oversized
views retain the existing serial behavior, including the original actor
blocking and memory characteristics.

The 2 MiB per-view charge caps an **admission estimate**, not measured RSS.
It counts statement/parameter expansion, pinned capacity, projection
duplication, sort/scan buffers and reply allowance. There is one bounded
temporary capture on the actor before reservation. TLS, protocol buffers,
thread stacks, allocator overhead, exception machinery, serial fallbacks
and transport-owned results after handoff are not in the pool budget.
The actor still does parsing, index traversal and capture. This approach
may cost more than serial for tiny lookups. There is no throughput win
assumed or claimed.

Admin `status.parallel_reads` reports actual active and peak worker jobs,
reserved and peak charged bytes, limits, submitted/completed (including
drained cancellations), serial fallback, busy, cancellation, timeout,
stale and worker-failure counters. `capture_ns` includes unsuccessful
capture attempts. `queue_ns` and `execute_ns` are cumulative work intervals,
not latency percentiles. Peak active is in-flight concurrency, not a CPU
measurement. The existing transport's 2,000 admitted client requests per
second per voter limits any one-leader native throughput experiment.

## Reproduce and inspect

With dependencies available and no pre-set TITAN options, on Linux:

```sh
cargo build --locked
cargo test --locked --lib --bin titan -- --test-threads=2
mkdir -p target/parallel-work
python3 tests/core_parallel_reads_live.py --binary target/debug/titan --work-parent target/parallel-work >target/native.jsonl
python3 tests/core_parallel_worker_matrix.py --binary target/debug/titan --work-parent target/parallel-work >target/workers.jsonl
python3 tests/core_parallel_verify.py --native target/native.jsonl --matrix target/workers.jsonl --binary target/debug/titan
python3 tests/core_parallel_verify.py --native evidence/velocity-parallel/native.jsonl --matrix evidence/velocity-parallel/workers.jsonl
```

The two live fixtures start only self-owned disposable loopback voters,
with random credentials and new temporary directories. The trace checker
independently checks version labels and values, coverage and bounds; it
does not authenticate a log's provenance. Missing history observations,
a changed value, missing worker counts or a lost recovered effect fail.
Test-only pause and panic injection are compiled only into Rust test
binaries, never enabled by a network command or runtime environment.

**Evidence scope.** The isolated lane uses the stage-1 tree
`f15fe7672b11d67cf4f1330f66afd9ca3bb4c678` plus the changed source files
hashed in `evidence/velocity-parallel/lane.sha256`. These captures are
not measurements of a later integrated stack. The logged build used
Rust 1.100.1 (20ddd0171), Linux x86_64, dev profile debug=0, one Cargo
build job, locked offline dependencies, and a shared nine-vCPU environment.
The binary hash is in each JSONL header. Local source and target paths
were abbreviated in the test log.

- Rust lib/bin: 126 pass, 0 fail, 3 pre-existing extended Raft tests ignored.
  8 new targeted tests include 157 result/plan/error comparisons with the
  serial path (only elapsed times removed); row lifetime and table
  ownership assertions; two actual workers stopped inside the scanner
  while a V3 mutation, compaction and checkpoint proceed; a deterministic
  five-voter Raft replacement during execution with stale reply rejection;
  deadline, cancellation, resource refusal, panic and shutdown cases.
- Authenticated loopback three-voter run: 140 delegated reads, peak four
  workers, six serial comparisons, two fallback cases and two authorization
  denials. Explicit transactions saw their own dirty row while quorum reads
  did not. Six readers produced 108 captured histories racing 24 guarded
  writes, with 24 separate post-ack checks. The final mutation reported
  V3 and zero logical image bytes. The leader was killed **after** the
  history and checkpoint, then replaced and reopened. In-flight replacement
  is covered in-process, not asserted for this live run.
- One-voter worker smoke: disabled, 1, 2, 4, 8, 12, 16 and 24 workers.
  Each case used 160 rows, eight readers, 288 queries and 12 guarded
  mutations. Four or more configured threads need not all be active.

This is not a scaling, p99, sustained-load or multi-million-row result.
For exploratory timing on a quiet host, use a release binary and append
`--measure` to the matrix command. It adds a point-only workload and
records raw client end-to-end nanoseconds, wall time, operation counts,
process CPU and Linux peak RSS. Workload includes TCP client overhead,
authentication, admission and durable writes, not just worker time.
Compare repeated like-for-like runs, retaining failures, before calling
anything a speedup. Controlled long-run performance, per-tenant fairness,
formal correctness, allocator profiling and independent review remain open.
