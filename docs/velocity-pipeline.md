# Velocity 4: a bounded Raft stream (experimental)

**Default off.** Set `TITAN_RAFT_PIPELINE=1` on **all voters before starting**
the same build. Omit it or use `0` for the one-message transport. Other
values fail startup. Change modes only with a coordinated restart. There
is no negotiation or rolling, mixed-mode compatibility claim. Mixed modes can
fail to make progress.

## Scope of the evidence

These are **isolated lane** results: stage-1 GitHub head
`e61b9149a831d0ae9f5953164170dee65b202cad`, tree
`f15fe7672b11d67cf4f1330f66afd9ca3bb4c678`, plus the files identified
in [lane-inputs.sha256](../evidence/velocity-pipeline/lane-inputs.sha256).
They are **not** tests of a subsequent stacked GitHub head, group commit,
a mixed configuration, a different platform or a production rollout.
The archived digests identify the actual executables, not a promise of
bit-identical builds. Raw evidence: [velocity-pipeline](../evidence/velocity-pipeline).

## Design and review boundaries

The old dispatch path opened a TCP/TLS connection for each request and
another for each reply. A proposal broadcast could rebuild the same
unconfirmed prefix for every follower; a full four-send semaphore discarded
new actions. This compounded serialization and authentication costs without
increasing confirmed progress. Follower journals, ordered SQL application,
and leader durability still serialize work; this change does not batch fsyncs
in the state machine.

1. [Raft](../src/raft.rs) exposes a pull mode for the serving driver.
   The normal log packet builder accepts an optimistic cursor, but mutates
   neither match nor next. A single entry no longer needs a speculative
   serialization pass for batch sizing. The current-term quorum rule and
   the dirty-state protocol are unchanged. Static membership only.
2. [The actor](../src/node.rs) schedules streams after journal persistence
   and snapshot restoration, not before. Follower stream replies go out
   only after `flush` succeeds, including any ordered committed apply.
   The leader's successful writes still require committed and applied
   entries matching their proposal term. Failed persistence is fail-stop;
   a TCP write is **not** a durable ACK. Read probes and elections stay
   on their existing authenticated one-message path.
3. [The transport](../src/node/transport.rs) retains the existing RPC
   variants, JSON fields, frame bounds, bearer check, endpoint policy and
   optional mutual TLS with pinned voter identities. **Compatibility review
   required:** in streaming mode Appends and InstallSnapshot use repeated
   request/response pairs on one socket. An independently dialled reply
   is rejected. Each frame is authenticated and bound to the same expected
   peer. TLS remains essential for endpoint authentication; shared plaintext
   secrets are not individual cryptographic identities.
4. [The window](../src/node/transport/pipeline.rs) has at most four requests
   and 3 MiB of encoded, unacknowledged request bytes per peer, not a bound
   on all task, serialization, TLS or kernel memory. One background worker
   per active link splits the socket into sender/reader halves. TCP ordering
   and exactly one in-order response per frame bind each local ticket to its
   reply. Missing responses terminate the connection, not a FIFO slot.
   The server waits for one durable actor result at a time; OS buffering
   permits the sender to overlap later packets. The actor never awaits
   another peer's network I/O. Backoff for repeated failures doubles
   from 10 to 200 ms; deadlines are 850 ms and the actor polls on ticks
   or other flushes. Idle leaders aim for a 100 ms heartbeat, not a lease.
5. The actor requires a live ticket with peer, stream generation, request
   sequence, current term, expected predecessor and predecessor term, and
   exact success index. Previously completed, replaced or delayed tickets
   cannot advance match. A later successful interval proves its prefix;
   earlier tickets retire without double counting. A conflict retires the
   speculative window. The existing Raft logic alone validates hints, never
   rewinding confirmed match. A matching higher-term rejection steps down.
   Changes to leadership, term, compacted base or link policy invalidate
   the old window. [Snapshots](../src/raft/snapshot.rs) serialize chunks;
   index, digest, offset and final size must match, and no speculative
   append crosses a pending chunk.

Failure model: crash/restart of fixed, authenticated, non-Byzantine voters,
durable storage honoring its fences, arbitrary missing/delayed messages
with eventual healthy delivery for progress. No protection claim for
Byzantine replies, credential compromise, arbitrary disk corruption,
unbounded stalls, clock-based reads, or live membership changes. This
experiment does not prove availability on high-latency links. The shared
listener, actor mailbox and local disks remain potential bottlenecks.

## What was observed

* Linux x86_64, kernel 6.18.64, Rust/Cargo 1.100.1, Python 3.12.16.
  Release lib and binary tests: **126 passed, 0 failed, 3 pre-existing
  extended tests ignored**. This count excludes unrelated integration
  suites. In the archived test log only the absolute target prefix is
  normalized. The existing rustls provider deprecation warning remains.
* [Deterministic tests](../src/node/transport/pipeline/tests.rs) enumerate
  all 720 permutations of three completed appends from each of two
  followers in a five-voter configuration, duplicating every delivery.
  Seeds 0–99,999 separately exercise a three-voter leader + one follower
  with four real Raft packets (election no-op and three proposals), eight
  scheduled reply choices with replacement, generation resets, loss and
  prefix retry. Distinct tests cover conflict, prior-term commitment,
  higher-term rejection, stale connections, compaction, chunked snapshots,
  identity, byte and count bounds. These are bounded state-machine checks,
  **not** 100,000 independent cluster outages or a proof of Raft.
* [Native drill](../tests/velocity_pipeline_live.py): three private
  plaintext voters passed the existing guarded lost-reply, lagging
  snapshot, receipt eviction, leadership and full-reopen scenario. A
  separate three-voter mTLS run and five-voter plaintext run each observed
  48 successful mixed guarded/legacy calls representing 24 distinct
  receipts. Each identity contributes a different power of three; the
  balance distinguishes 0/1/2 applications of every operation. With
  follower responses withheld, every peer recorded **four additional
  complete frame writes**, unchanged socket generation, no new connection
  and no additional received response bytes before leader termination.
  The two sampled pending proposal counts were six and five. Six guarded
  identities were retried, then four minority proposals were staged with
  no client response and replaced after a second leader loss. After
  another committed increment and full restart, both clusters returned
  `102945566047325` with matching replica digests.
* [Offline verifier](../tools/verify_velocity_pipeline.py) checks the
  fixture, real-time precedence of non-overlapping mixed calls, recorded
  counters, restart and balance witnesses; rejects 11 targeted corruptions.
  It cannot authenticate the origin of the trace.
* The separate checkpoint-hook build reran the stage-1 held-worker drill
  with streaming, including leader loss, cancellation, failure injection,
  automatic debt control and replay. The existing independent checker
  counted **18 canonical and 14 physical comparisons**, 18 held guarded
  writes and 99 held quorum reads, through index 250. Physical comparisons
  can vary with the elected leader and checkpoint ownership.
* Early development: a compile while the stream module was being added
  failed on missing definitions. The first minority harness treated raw
  TLS socket readability as a client response (TLS 1.3 tickets can also
  trigger it). The final harness checks for no decrypted application
  bytes and no EOF on every pending request, plus unchanged commit/apply
  and recovered balances. The initial incomplete trials are not successes.

## Short matched loopback probe

One fixed-order observation per setting, same optimized non-hook binary,
private loopback, plaintext, one indexed row, incremental SQL on,
96 distinct guarded increments, eight clients, default maintenance.
This **is not a capacity estimate**. No real network, warmup campaign,
multi-host run, steady state or 5,000/s result. No term changes observed
in the timed intervals. Throughput spans first serialization through last
decoded client ACK. Resource, lag and wire observations are separate windows.

| Voters | Stream | ACK/s | Median ms | p95 ms | Replication frame bytes | Restart-to-catch-up ms |
| ---: | :--- | ---: | ---: | ---: | ---: | ---: |
| 1 | off | 659.25 | 11.77 | 12.89 | 0 | n/a |
| 1 | on | 574.02 | 13.15 | 18.05 | 0 | n/a |
| 3 | off | 283.91 | 27.67 | 31.08 | 583,038 | 68.15 |
| 3 | on | 325.51 | 23.83 | 32.44 | 97,531 | 67.43 |
| 5 | off | 213.51 | 36.13 | 43.31 | 1,295,577 | 52.48 |
| 5 | on | 231.02 | 32.70 | 53.51 | 190,332 | 96.81 |

The multi-voter stream observations sent fewer redundant bytes and
persisted fewer follower journal batches. Both replicated medians were
lower, but **p95 was higher in every enabled trial** and the five-voter
restart observation was slower. Single-voter performance varied despite
there being no replication traffic. With 96 observations tail percentiles
collapse to the maximum; this small experiment cannot isolate causes or
predict general improvement. Larger balanced repetitions and per-stage
disk/queue profiling are needed before any default change.

The [summary](../evidence/velocity-pipeline/loopback-summary.json) includes
per-follower dispatch-weighted depth (not time-weighted), post-client
match lag, process CPU ticks as percent of one core, process-lifetime peak
RSS, term checks and restart timings. Restart includes process startup and
polling after 16 additional writes, outside the timed interval. Replication
bytes count successful application frames including ACKs and heartbeats
through observed drain; not packet headers, TLS, or SQL client bytes.
The synchronization estimate is **derived**, not syscall tracing:
twice the sum of Engine and Raft Store sequence deltas for this legacy
WAL/fence, no-checkpoint fixture. It must not be extrapolated to other
durability backends.

## Reproduce from a clean checkout

Use a private Linux scratch directory, locked dependencies and OpenSSL.
Run release and instrumented fixtures in separate target directories.
Do not enable test hooks in a deployment.

```sh
set -eu
d=$(mktemp -d)
export CARGO_TARGET_DIR="$d/normal"
cargo test --release --locked --lib --bin titan
cargo build --release --locked --bin titan
python3 -B tests/velocity_pipeline_live.py --binary "$d/normal/release/titan" \
  --work-parent "$d" > "$d/native.jsonl"
python3 -B tools/verify_velocity_pipeline.py "$d/native.jsonl"
python3 -B tools/velocity_pipeline_bench.py --binary "$d/normal/release/titan" \
  --work-parent "$d" > "$d/probe.jsonl"
python3 -B tools/velocity_pipeline_bench.py --verify "$d/probe.jsonl"
export CARGO_TARGET_DIR="$d/held"
cargo build --release --locked --features velocity-checkpoint-test-hooks \
  --bin titan --example core_serving_snapshot_replay
python3 -B tests/velocity_pipeline_live.py --binary "$d/held/release/titan" \
  --checkpoint-oracle "$d/held/release/examples/core_serving_snapshot_replay" \
  --work-parent "$d" > "$d/checkpoint.jsonl"
python3 -B tools/verify_serving_checkpoint_trace.py "$d/checkpoint.jsonl"
```

Check archived evidence independently, without a running cluster:

```sh
set -eu
d=$(mktemp -d)
e=evidence/velocity-pipeline
python3 -B tools/verify_velocity_pipeline.py "$e/native.jsonl" > "$d/live.json"
cmp "$d/live.json" "$e/native-audit.json"
gzip -dc "$e/checkpoint.jsonl.gz" > "$d/checkpoint.jsonl"
python3 -B tools/verify_serving_checkpoint_trace.py "$d/checkpoint.jsonl" > "$d/cp.json"
cmp "$d/cp.json" "$e/checkpoint-audit.json"
gzip -dc "$e/loopback.jsonl.gz" > "$d/probe.jsonl"
python3 -B tools/velocity_pipeline_bench.py --verify "$d/probe.jsonl" > "$d/probe.json"
cmp "$d/probe.json" "$e/loopback-summary.json"
```
