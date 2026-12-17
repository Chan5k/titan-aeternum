# BLACKOUT S1 — one voter, real SQL, no production changes

## Contract and predeclared gates

Use a fresh disposable loopback native server, new TCP connections and ephemeral
authorization. No actual user directory, no mutation/reuse of existing runs, no
other processes targeted. Reuse the stock status/election and socket helper,
not the engine's interpretation of correctness. Linux (including WSL; procfs,
SIGKILL). A fixed PRNG seed chooses the SQL workload. Concurrent requests
within a batch may linearize differently. Reproducibility means deterministic
choices, not deterministic wall time, arrival order or response order.

1. Establish a **sequential** baseline. Exercise a guarded write, retained retry,
   deterministic secondary unique violation and retry, explicit commit and
   rollback with before-/after-visibility probes. Stop the process, migrate
   legacy structured metadata via the actual offline CLI, then verify quiescent
   full rows and a pre-migration guarded receipt in the new process.
2. Run alternating closed-loop batches, writes only or reads only, through
   the same SQL protocol and single authenticated scope. Preserve request
   (without tokens), response, operation label, monotonic start/end, disposition
   and batch boundary for every attempt. Abort on any ambiguity in this lane.
   Demand one applied index per SQL request, including rejected applications,
   and quorum reads at the acknowledged frontier, never a stale or future
   index. Admit no real-time inversion inside a concurrent batch.
3. Exercise grouped guarded SQL mutations, secondary index changes, retained
   and expired retries including beyond FIFO capacity, deterministic failures,
   explicit transactions, prepared aggregation, parallel indexed reads and
   actual background checkpoint publication. Require native counters for
   grouped persistence, worker completion, prepared hits, aggregates and at
   least one published maintenance generation, plus V4 after restart.
4. Force a quiescent process kill and full reopen. Require unchanged ordered
   client-visible rows, exact retained-retry behavior, a fresh final quorum
   snapshot and consistent application frontiers. An independent verifier
   must additionally replay all application batches from the raw transcript.
5. Keep all failed traces. Report actual elapsed time and measured outcomes,
   not target durations. A timed run must meet its requested interval; a
   smoke run cannot substitute for a 10-minute or longer campaign.

Not a power-loss model; not a multi-voter claim. This lane does not inject
partial-durability faults or claim linearizability of arbitrary histories.
A batch fence between pure reads and pure writes is intentional: it admits
a complete independent SQL state comparison without solving arbitrary
overlapping read/write histories. SQLite replay is a separate gate; the native
runner completing on its own is not independent approval.

## Companion acceptance checks (runner-owned, *not* the independent SQL oracle)

A second transcript is emitted by the unmodified server to stderr/stdout.
Use these records, without trusting application outcome counters, to impose
the following checks on the client trace:

* Every native SQL slot and election noop appears exactly once, in order, at the
  correct term, with the observed statement verb and logical disposition. No
  extra SQL slots remain. Startup must recover the previous quiescent frontier.
* A batch of concurrently submitted requests is reconstructed in application
  order. The server-reported committed frontier at each slot identifies the end
  of its single-voter proposal group. Count the resulting group sizes and
  verify the exported histogram, grouped commands and journal frames; pure
  quorum reads generate no SQL slots. This is not a count of physical syncs.
* The server's per-boot request/completion/error totals must match the trace at
  every quiescent status observation, along with guarded singleton and grouped
  totals, indexed worker completions, and prepared aggregates. Require complete
  phase coverage, distinct V3/4 format observations, the two restart witnesses
  and a populated checkpoint publication metric. Reject incomplete campaigns.
* Mutate copies of actual evidence to demonstrate detection of an impossible
  native commit, a missing native slot, an incorrect restart frontier, an
  incorrect SQL aggregate counter, a changed request identity and truncation.
  These negative controls are verifier checks, not executions against TITAN.

## Reproduction

From the checkout containing this directory, let `BASE` be the pinned,
clean VELOCITY source tree (see the top-level review request), `BIN` that
tree's uninstrumented release `titan` executable, and `LAB` this directory's
parent. Run on a Linux host with Python ≥3.11 and a writable persistent test
filesystem. The output directory must **not** already exist. Existing
`TITAN_*` environment variables are deliberately removed from the server
environment. The code uses the pinned tree's existing, trusted
`tests/core_qualification_guarded_live.py` TCP/election helper.

```sh
set -eu
cd "$LAB"
OUT="$PWD/trial-new"
python3 -B runner/single.py --binary "$BIN" --tests-dir "$BASE/tests" \
    --out "$OUT" --seed 4301 --seconds 600
python3 -B runner/verify_native.py "$OUT"
python3 -B oracle/verify.py "$OUT/events.jsonl.gz"
python3 -B perf/measure.py report "$OUT/events.jsonl.gz" --minimum-seconds 600
python3 -B runner/test_native.py "$OUT"
```

Replaying stored evidence does not require the binary. Skip the first Python
command and set `OUT` to an archived run directory. The crosscheck reads
either `native.log.gz` or `native.log` (same raw newline-delimited server
records); only compressed logs need be checked into Git. The database is
disposed after the process is reaped. The CLI and output traces use no
persistent user credentials. Process launch: `titan --id 1 --peers
1=127.0.0.1:<ephemeral> --data <new run-local temp dir>/data`.
Per-process environment overrides are recorded on the `run` line, excluding
random admin/peer credentials. A stopped-data offline `titan migrate-metadata
--data <same temp data path>` occurs between boot 1 and boot 2. This
tests a real V4 metadata conversion with prior receipts, not an upgrade
from a previous binary or an interrupted upgrade.

### Workload and boundary conditions

* 16 seeded rows plus one transient record. Eight worker threads max,
  fresh authenticated loopback connections, no TLS. One quiescent
  single-process restart for offline V4 metadata conversion; another
  SIGKILL/reopen after the timed interval. No multi-host inference.
* Each closed-loop cycle: eight guarded DML calls (five balance updates,
  one UNIQUE retag, one insert, one deliberately rejected retag); eight
  quorum reads (four PK, two secondary, two COUNT/SUM); four guarded calls
  (delete, retained success replay, retained failure replay, expired miss);
  one secondary absence check. Every fourth cycle targets a single hot
  balance; other cycles choose uniform ledger keys. Every sixteenth cycle
  starting at zero includes an explicit transaction, private and public
  visibility probes, alternate commit/rollback, and a full ordered
  snapshot. Every 128th cycle creates/drops an unrelated sentinel table.
  This is a fixed small, high-churn working set, not a scale-out or
  large-dataset benchmark.
* Fresh guarded IDs encode a 64-bit run seed, monotonically increasing
  nonce, and deadline 32 slots after the pre-batch frontier. The warmup of
  the final runner exercises conflicting body, admission one slot too far,
  retained success and deterministic error **after** deadlines and,
  after 128 newer receipts, explicit expiry of both. No retry on uncertainty.
* The window includes SQL generation, assertions, all thread-pool dispatch,
  log handling, normal maintenance and status probes. Per-RPC times are
  monotonic from immediately before socket open to receiving the newline,
  excluding request queueing in the Python pool and JSON response decode.
  Recovery is spawn through a validated full quorum snapshot (including
  result decode and comparison); not engine-only replay. SQL ACK counts
  include read-only operations, retries, controls, and private statements;
  never interpret them as distinct committed writes. No targets inferred.
* The default actor and maintenance limits remain except explicitly exported
  options. A 1 MiB Engine checkpoint trigger creates repeated maintenance
  pressure. A short run may request a background checkpoint **after** its
  window if it did not reach that trigger. The optional control is explicitly
  recorded; it cannot be claimed as a timed publication. Background generation
  publication proves no SQL overlap at a specific internal instruction.
* The `fs_type` field comes from GNU `stat -f -c %T`, which can report the
  ext-family string `ext2/ext3` on an ext4 mount. Use the separately
  collected mount evidence to distinguish filesystems. Disk safety
  reserve: 256 MiB available before the run, during samples, and every
  32 cycles. A low-space abort is not a successful duration.
* A closed-loop run cannot rule out coordinated omission. No claim about
  CPU isolation, stronger fault modes, hardware power loss, open-loop rates,
  long-running reads, Zipf or larger concurrency levels is made here.
  The native log check corroborates slots and disposition, not SQL bodies,
  device barriers, group frame contents, response-release ordering or causal
  origins of latency; use the other independent gates alongside it.

### Trace provenance

An initial non-authoritative cloud smoke and subsequent 600-second attempt
started before the move to the Windows host. The cloud workspace reset
during the latter run. No raw trace from that environment survived and **the
600-second attempt was interrupted, not a pass**. Neither trial supplies
qualification data. The runner was restored and its exact original SHA-256
rechecked: `f07e91c5195ec4bba68870c81c4276b80656227cb3583b5df8acab7a858ef11a`.
