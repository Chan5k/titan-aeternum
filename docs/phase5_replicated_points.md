# TITAN V • Replicated points: one fixed voter group

This is a **separate native research path**. The unchanged TITAN Raft core orders
bounded point transactions in three Linux processes. Each has an independent
RecordStore directory. The trusted Python parent advances logical clocks and
forwards serialized Raft messages through inherited private pipes. It does not
grant votes, choose a committed prefix, apply writes, or edit the data files.
All three run on **one host**. This path does not replace the replicated SQL
engine or claim cross-shard execution, snapshot support, or production service.

## Reproduce

From the repository root, Linux with Rust/Cargo and Python 3.10+; use a
writable local filesystem where file and directory fsync are honored. No
cluster, port, account, Docker daemon or external service is needed.

```sh
cargo test --locked --release --example phase5_replicated_points
cargo build --locked --release --example phase5_replicated_points
mkdir -p .test-temp
python3 tools/phase5_replicated_witness.py \
  --binary target/release/examples/phase5_replicated_points \
  --work-parent .test-temp --trace .test-temp/points-fresh.jsonl
python3 tools/phase5_replicated_witness.py --verify .test-temp/points-fresh.jsonl
python3 tools/phase5_replicated_witness.py --verify evidence/phase5_replicated_points.jsonl
```

The witness refuses to overwrite an existing trace. For a different scheduling seed
use `--group 50002` and a **new** trace path. Process IDs, timestamps, build
hashes and trace hashes can differ. The raw archived run and the JSON report
with its SHA-256 are in `evidence/phase5_replicated_points.{jsonl,json}`.
Recorded on Linux, Rust 1.100.1, Python 3.12.16 using the Phase IV Raft,
RecordStore and WAL baseline. The executable hash in the trace identifies that
specific local build; use a fresh trace to qualify subsequent source changes.

## Interface and protocol

`phase5_replicated_points init|recover DIRECTORY GROUP_ID VOTER_ID`.
Use a fresh voter directory for `init` and the same persistent identity for
`recover`. Group is a nonzero u64; the fixed voters are 1, 2 and 3. An open
with missing metadata, the wrong identity, a non-contiguous log or inconsistency
between retained log, receipts and data fails closed. Never point this worker
at a SQL or existing standalone point directory. Pipes are privileged; never
expose them to an untrusted client or mix Raft messages between groups.

One line of JSON in, one line out. See the executable Python driver for full
orchestration. An example conditional transfer for an already-elected leader:

```json
{"op":"propose","command":{"id":100,"ops":[{"op":"check","key":1,"value":1000},{"op":"transfer","from":1,"to":2,"amount":25}]}}
```

- A command carries a globally unique, nonzero u64 client request ID. Keys are
  u64; values are signed 64-bit integers. Up to eight operations run in order:
  `read`, `check`, `absent`, `set`, `delete`, `transfer`. The receipt
  returns final values for every touched key (null = absent), not a stream
  of intermediate reads. A failing predicate, invalid or underfunded transfer,
  missing account or overflow aborts **all** effects and returns the original
  values. Raw set/delete are trusted KV operations, not a financial policy.
- A proposal index indicates *local staging only*. The driver must forward
  emitted packets using `deliver` with the actual pipe sender and run `tick`.
  Only `completed` conveys client results. A pending result requires exactly
  the proposed command at that index in the same leader term after durable
  commit. A lost result has an **unknown** outcome. Retry the identical ID
  and body: the first durable receipt is returned, including earlier aborts.
  A changed body for a retained ID returns `id_reused` with no effects.
  Read-only commands also use the committed log. Use fresh IDs for fresh reads.
- `audit` is a local, potentially stale full replay for diagnostics; **not**
  a quorum read. `arm` is a private test-only failpoint, not an operator API.
  Pipes cannot distinguish a Byzantine controller, and the controller must
  keep group identity and packet provenance intact. There is no network auth.

## Persistence contract

Per dirty Raft event, one RecordStore commit holds (1) group/voter, term,
vote, commit and tail metadata, (2) just new or conflicting log entries plus
tombstones for an overwritten tail, (3) committed point changes, and (4)
their request IDs, full typed commands and first results. The durable commit
index is simultaneously the applied frontier. No RPC, vote or receipt leaves
the process before this batch returns. I/O failure terminates the worker;
reopen and reconcile rather than retrying the in-memory actor. No stable
state clone or database image is serialized per mutation. Startup and
diagnostic audits intentionally replay the entire retained prefix.

The hard cap is 256 positions including no-ops, with new client proposals
rejected at a tail of 244 to reserve 12 slots for leadership changes. Exhausting
that reserve can stop progress. No log or dedup eviction is attempted. These
bounds allow one atomic publication even under large commit jumps: at most
256 × 16 data keys + 256 request slots + 256 log slots + 1 metadata record
fit the 8,192-key Store transaction bound. A Rust regression test stages the
maximum distinct-key overlay in a single batch; it is **not** a throughput
or Raft capacity benchmark. The four Rust tests must be run with the explicit
`--example` flag.

## Recorded experiment and negative controls

The archived schedule emitted 1,654 JSONL events: 8 leadership elections,
72 client invocations, 65 observed acknowledgments, 61 unique durable
requests (57 successful and 4 aborted), and 76 committed positions including
no-ops. The other seven invocations were one follower rejection, two isolated
proposals later overwritten and four process exits with no client reply.
All three final voters retained exactly 926 and 1,074 units from the initial
2,000, including successful transfers whose replies were lost.

- An isolated leader staged two writes but returned neither as committed.
  A majority election replaced the first and removed the second tail key.
- Exit codes 81/82 stop the voter before/after persistence of an uncommitted
  command; 83/84 stop it before/after persistence of a quorum commit. These
  are process exits without unwinding, **not** simulated power loss. Recovery
  distinguishes never-persisted from retained-but-uncertain requests.
- A SIGKILL occurs immediately after the first client result and before commit
  propagation. Another three kill all voters before restart. The last three
  SIGKILLs are teardown only. Eight recovered stores are checked on open.
- Six outstanding proposals overlap at a time with reordered packet delivery.
  This is **not** evidence of six simultaneous CPU workers or production load.
- Offline verification reconstructs log suffixes from the packet source,
  checks durable two-of-three prefixes, ballot and commit monotonicity,
  ordered acknowledgments, atomic persistence sequence changes and recovered
  observations. An independently implemented Python integer model replays
  every transaction. Altered acknowledgment, peer message, minority commit,
  crash code and recovery data are independently rejected on the archived run.
  This is concrete trace conformance, not a general linearizability proof,
  Byzantine detection, arbitrary history search or exhaustive exploration.
- In this run the local proposal-stage WAL delta ranged from 244–316 bytes.
  This excludes later commit/application, followers, metadata fences and
  filesystem amplification. The fsynced witness is intentionally intrusive;
  the trace supports no throughput or production latency claim.
