# OMEGA / transactional outbox and event-time windows

**Section 12: partial.** A Python 3.10+ application using real, replicated TITAN SQL.
All five tables live in TITAN, not a local cache, a second database, or a sidecar
file. This is a bounded counter-change stream, not a hook into arbitrary SQL,
an audit trail of admin activity, or general database CDC.

## Run

Use the trusted local loopback client from this checkout, on a dedicated group
with an authorized TITAN_TOKEN. For other local ports add --port-base BASE
**before** the verb (voters listen on BASE+1 through BASE+5). Do not point
this plaintext client at remote or untrusted listeners. Use a fresh project
dataset: install intentionally refuses tables of the same name. The following
example creates two fixed consumer groups and two logical partitions.

    python -B tools/phase3_stream.py install risk ops --partitions 2 --max-lag 128
    python -B tools/phase3_stream.py publish order-1 cable 0 120000 20
    python -B tools/phase3_stream.py publish order-2 cable 0 115000 4
    python -B tools/phase3_stream.py publish order-3 cable 0 114999 -5
    python -B tools/phase3_stream.py status
    python -B tools/phase3_stream.py follow risk 0 --events 3
    python -B tools/phase3_stream.py watch risk 0 --once
    python -B tools/phase3_stream.py view risk 0
    python -B tools/phase3_stream.py consume ops 0

Omit --events to continuously process one subscription, or --once to keep a
read-only terminal dashboard refreshing once per second. Stop with Ctrl+C.
One process per group/partition is sufficient. Workers may safely compete for
a subscription via optimistic transaction conflicts but have no lease assignment
service. Each watch frame comes from **one** quorum SELECT joining the current
counter table, window table, stream heads and group checkpoints. It displays the
latest 30 nonempty windows by end time, not an extrapolation. While a worker is
behind, current quantity can be newer than its windows. Idle follow polls a
quorum status query every 500 ms. A nonzero exit means investigate and restart;
there is no autonomous supervisor. No credentials in CLI arguments.

## Invariants and limits

- A producer uses an explicit TITAN transaction. A signed nonzero integer delta
  to one counter in omega_source, an immutable before/after record in omega_events
  and an update to omega_heads commit together. Partition ID is supplied by the
  publisher and fixed for the life of each entity. The first quantity is zero,
  negatives are permitted. Every request is parameterized.
- The order is the strictly contiguous per-partition sequence, starting at 1.
  Slot and event ID are independently unique. The digest includes the prior
  digest, version, sequence, partition, entity, event ID, event timestamp,
  delta and both quantities. Digests detect inconsistent records in this
  trusted application; they are not signatures or an independent root of trust.
  A consumer only fetches the next expected slot. A missing slot, invalid
  transition, broken chain or tail mismatch aborts without advancing the cursor.
  The consumer does not rescan previously processed history.
- Use one fixed event ID per business mutation. A matching retry returns the
  previous record; reusing the ID for a different payload is rejected. Unlike
  request receipts, retained event IDs do not rotate. The underlying SDK may
  retry a SQL command with the same request ID; whole transactions here retry
  only explicit 40001 serialization aborts, with capped backoff and fresh
  transaction IDs. Never interpret a timeout or unknown commit as a rejection:
  republish the **same ID and payload**, or check durable group progress.
- Up to four groups and four partitions. Slowest group controls backpressure:
  publishing fails before the mutation if a lag limit would be exceeded. A hard
  ceiling of 1,024 retained events per partition stops new appends even if
  caught up. There is no eviction, unsafe automatic truncation, or crossing this
  limit by retrying. Plan a separate export/new stream migration before the cap.
  Each delta is bounded by 10^12. Counters and window totals fit signed 64-bit.
- One worker transaction advances one ordinal for one group/partition. Updates
  to omega_windows and the corresponding omega_offsets checkpoint (ordinal,
  digest, maximum observed event time and late count) commit together.
  A worker that dies before commit may leave private transaction state until
  TITAN expires it after the engine's logical lease; it did not publish.
  A worker that dies after commit can lose its response; a subsequent worker
  continues from the committed cursor. No exactly-once claim for client output,
  arbitrary callbacks, network delivery, or external effects. Follow output is
  diagnostic, and a view printed after consume can include concurrent commits.
- Event timestamps are supplied by the application, nonnegative UTC epoch
  milliseconds. Each subscription has its own watermark: maximum consumed
  timestamp minus 5,000 ms. It does not advance on idle. An event strictly
  below the **previous** watermark is counted as late; retained and reflected in
  the source, but intentionally omitted from analytical windows. Equality is
  on-time. A far-future timestamp can cause subsequent events to be late.
  Windows use [start,end), 60 s tumbling and 60 s sliding every 30 s, aligned
  to epoch zero without negative starts. A window is closed at end <= watermark.
  Aggregates are count and signed sum by entity and group/partition.
- Assumes trusted writers exclusively use this code, TITAN's single-group
  serializable transaction contract and valid durable state. Direct SQL writers
  can bypass these invariants. No general stream SQL compiler, active-active
  processing, distributed partition assignment, or global watermark. Whole-DB
  write validation can cause contention. No claim of production throughput.

## Reproduction and evidence

    cargo build --locked --release --bin titan
    python3 -B tests/phase3_stream_live.py
    python3 -B tests/phase3_stream_live.py --binary target/release/titan

The integration harness requires free loopback ports 28501-28505. It starts
five private native children with random tokens in an isolated temporary
directory, kills only those children, and never uses an existing cluster.
Set TMPDIR to an existing ext4 directory for on-disk runs. The final deliberate
gap is injected **only** into this disposable test dataset.

The recorded Linux/ext4 run in evidence/phase3-stream-live.jsonl used the
Phase II release binary 4edf6bc4eaa5dd161028ee9d132eb21e64f29b5fa2f48a9f376f6f81ae2bf75c
with the new application and integration tests. This is not a new binary
benchmark. Three unit tests are recorded in evidence/phase3-stream-unit.txt.
The live test used two groups, two partitions and seven unique changes, with
three abrupt worker exits (including post-commit/pre-return), a duplicate
publisher race, competing consumers, slow-group backpressure and a complete
five-process kill/restart with backlog. Independent recomputation in the test
checked all 28 final aggregate rows, source balances and offsets. All five
voters converged on one logical hash at index 320 in this run. A separate
injected missing ordinal was rejected. Two additional changes were used for
that negative control. This is a bounded process-failure test with a separately
implemented expected-value calculation, not physical power-loss testing or a
proof of correctness. A subsequent integrated build must run this harness
against its own binary before claiming the same result.
