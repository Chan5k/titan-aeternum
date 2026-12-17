# VELOCITY: native checkpoint impact

This is a **three-process, one-host, experimental measurement**, not a
production performance claim. Do not rank engine-only calls and full admin
checkpoints together.

## Reproduce

From the repository root on Linux, using Python 3.10+ and the release binary:

```bash
set -euo pipefail
cargo build --release --locked --bin titan
d="$(mktemp -d)"
for size in 100000 1000000; do
  for mode in legacy-sync generation-sync background; do
    python3 -B tools/velocity_native_bench.py --binary target/release/titan \
      --work-parent "$d" --mode "$mode" --rows "$size" --pairs 100 \
      --checkpoint-after 50 > "$d/$size.$mode.jsonl"
    python3 -B tests/velocity_native_bench_integrity.py "$d/$size.$mode.jsonl"
  done
  python3 -B tools/velocity_native_report.py "$d/$size."*.jsonl > "$d/$size.report.json"
done
```

For an archived release built in another checkout, pass
`--source-root /path/to/that/checkout --binary /path/to/release/titan --mode full`.
The source root supplies only the two existing PR2 fixtures, whose SHA-256
digests are recorded alongside the actual executable and harness. Use
`--checkpoint-after 50` for one forced checkpoint between pairs 50 and 51;
**omit** it for the same foreground workload without a manual checkpoint.
Repeat with multiple increasing positions for longer trials; a second trigger
while the previous job is unfinished fails the trial instead of quietly
shifting the offered workload. The fixture creates fresh per-run directories
under the named work parent, generates private credentials and ephemeral
loopback ports, and never accepts a remote endpoint or preloaded database.

## What is timed

* Authenticated newline JSON over fresh loopback TCP connections, no TLS.
  One foreground client alternates guarded +1 SQL mutations and
  quorum-confirmed indexed SELECTs of the same key. All three native servers
  run with opt-in incremental SQL and actual durable writes. The SQL fixture
  loads rows 0 through N−1 at 10000 each; the warmup increments row N−1.
  Pair i (1-based) increments (499729 × i + 1234) mod N; its unique guarded
  ID expires eight indices past expected commit. Setup and verification are
  **outside** the timed interval. No retries occur in the timed region.
* The client starts its clock before serialization and stops after JSON
  decode. Raw nanosecond stamps split client serialization, TCP connection,
  send, response wait and decode. None is labeled as a server-only stage.
  Throughput counts both writes and reads. The second rate includes final
  maintenance drain, not restart or replay validation. Inter-ACK gap is a
  client-visible stall, not isolated actor blocking. This is closed-loop;
  coordinated omission can hide a backlog. There is no open-loop saturation,
  cross-host or concurrent multiwriter claim.
* Full mode uses the original native `checkpoint`: logical Raft snapshot,
  compaction and both physical stores. Prior PR3 support for a local
  generational store does **not** make this RPC a synchronous generation
  comparator. Full-mode overlap is only between client RPC intervals.
* Candidate `legacy-sync`, `generation-sync`, and `background` all send
  `engine_checkpoint`, not the original full command. Set the engine
  threshold and debt watermark to 0 in these controlled runs to isolate
  explicit triggers. Raft maintenance, journal policy, WAL and fence
  synchronization are not bypassed. The synchronous modes wait for
  completion; a background trigger ACK alone is **not** completion.
  A completed run needs the corresponding published job, retirement drain,
  stable term and matching state after reopening.
* The actor clock is calibrated from the intersection of possible offsets
  for local admin probes bracketing the workload. Count a foreground ACK
  as definitely **during construction** only if it is in the build interval
  for every feasible offset. Possible counts include the definite ones.
  Missing phase timestamps (e.g. original full RPC) yield no isolated
  phase result, not an invented zero. Trigger and build intervals can differ.
* Every timed pair checks same-term contiguous write ACK, one changed row,
  indexed access, current frontier and expected value. Setup and post-run
  checks require matching engine digests on all three voters at one applied
  index and inspect the latest V3 profile (not every historical WAL frame).
  SIGKILL all three children, restart on the same stores, replay the last
  guarded mutation and require the retained semantic result, a new replicated
  log index but **no** SQL reapplication. Check all affected values, total,
  row count, digests and deduplication counter again. This is a process
  restart test, not device power-loss certification or a full independent
  logical snapshot oracle.
* Failures exit nonzero. A timeout does not determine whether an operation
  committed. Preserve partial JSONL and do not aggregate it with verified
  throughput. `velocity_native_report.py` rejects incomplete, mixed-scope
  or unmatched runs. It verifies observer consistency, not authenticity.
  The integrity controls mutate copies in memory, never real data files.

## Interpreting observability

Nearest-rank p50/p95/p99/p99.9 are computed separately for reads and
writes; with 100 observations p99.9 is just the maximum, **not** a
well-estimated tail. Repeat longer paired trials in alternating order
on dedicated hardware before extrapolation. The shared VM is not pinned
or isolated. The JSONL records visible CPUs, affinity, RAM, filesystem,
load, Python, monotonic client timestamps, executable and fixture digests.
CPU core-equivalent and /proc PID I/O deltas include the maintenance drain
and instrumentation window. Network byte-counter deltas between voter
status observations include control traffic, background messages and
status queries. RSS high water marks are per-process since launch and
must not be summed as a simultaneous peak. Sampled aggregate RSS and
path-visible disk bytes are lower-bound observations; file sampling can
miss short-lived, renamed, deleted-open or transient files. Sampled
allocated growth includes ordinary WAL growth, **not** just scratch space.

Actual native `timing_phases` counters, the latest local application and
the most recent storage write profiles appear in frontier records.
The rolling timing windows include setup and may overlap one another;
endpoint profiles are not distributions. Do not subtract quantiles,
interpret cache-page hits as hardware counters, or infer individual
SQL parser, lock, network or filesystem intervals from an aggregate
RPC. Full per-stage server histograms, allocation and contention traces,
hardware counters, flamegraphs, and isolated temporary-file peaks are
not supplied by this client.

## Frozen comparison matrix

For the matched repeated comparison use the matrix runner, **not** a
comparison between the full RPC and engine-only work. The runner requires
a new output directory, checks the release executable before and after each
trial, and rotates mode order once per repetition (L/G/B, G/B/L, B/L/G).
Each size is run three times per mode. It preserves failed JSONL runs and
exits nonzero on any failure. A timing run is ineligible if the measured
capture index or engine sequence differs from the intended checkpoint cut.
Use the binary digest recorded in the archive when auditing existing traces.

```bash
set -euo pipefail
binary=target/release/titan
sha=$(sha256sum "$binary" | cut -d' ' -f1)
work=$(mktemp -d)
python3 -B tools/velocity_native_matrix.py --binary "$binary" \
  --binary-sha256 "$sha" --work-parent "$work" --directory "$work/matrix" \
  > "$work/summary.json"
python3 -B tools/velocity_native_matrix.py --verify-only \
  --binary-sha256 "$sha" --directory "$work/matrix" | cmp - "$work/summary.json"
```

The phase timing map separates total retirement from overlapping subspans
for destruction and cleanup, where the release records both. Runtime swap
is a **subset** of publication. Summing parent and child timings would
double count. `velocity_native_report.py` additionally derives four native
phase count/time deltas between equal-frontier probes, JSON/TCP client
stage percentiles, CPU core equivalents and per-voter I/O counter deltas.
The maximum client ACK duration, maximum inter-ACK gap, and trigger duration
measure different things.
