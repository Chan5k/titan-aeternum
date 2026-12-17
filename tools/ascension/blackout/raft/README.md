# BLACKOUT S1 · Native 3- and 5-voter qualification

These are two different experiments. The [fault drill](CONTRACT.md) exercises
disruption and recovery at a few known frontiers. The [paced campaign](SOAK.md)
measures a mixed, steady workload with migration before the timed window and
cold restart afterwards. A failure during either arm is not discarded or
converted into a passing retry. Neither arm modifies the engine.

## Reproduce

Linux with procfs, Python 3.10+ and the native Linux release binary are required.
Run from a private workspace with the unmodified baseline checked out as
`base/`, its release build under `target/`, this directory as `stage/raft`,
and sibling harnesses `stage/runner`, `stage/oracle` and `stage/perf`.
Use a fresh output directory for each attempt; the example refuses to
overwrite an existing capture. The harness binds ephemeral loopback ports,
creates temporary synthetic stores, uses throwaway fixture credentials and
terminates only the processes it spawned. Do not point it at customer data.
Use a clean shell without inherited TITAN configuration.

```bash
set -euo pipefail
umask 077
mkdir -p runs
for n in 3 5; do
  d="runs/raft-fault-${n}-local"
  mkdir "$d"
  python3 -B stage/raft/native_raft.py --source-root base --binary target/release/titan \
    --voters "$n" --seed 4301 --out "$d/capture"
  f="$d/capture/events.jsonl"
  sha256sum "$f"
  python3 -B stage/raft/verify_raft.py --voters "$n" "$f"
  python3 -B stage/raft/audit_schedule.py "$f"
  python3 -B stage/oracle/verify.py "$f"
  python3 -B stage/raft/audit_privacy.py "$d"
done
for n in 3 5; do
  d="runs/raft-soak-${n}-local"
  mkdir "$d"
  python3 -B stage/raft/soak_raft.py --source-root base --binary target/release/titan \
    --voters "$n" --seed 4301 --seconds 600 --out "$d/capture"
  f="$d/capture/events.jsonl.gz"
  sha256sum "$f"
  python3 -B stage/raft/verify_soak.py --voters "$n" --seconds 600 "$f"
  python3 -B stage/raft/audit_schedule.py "$f"
  python3 -B stage/raft/reject_invalid.py --voters "$n" --seconds 600 "$f"
  python3 -B stage/oracle/verify.py "$f"
  python3 -B stage/perf/measure.py report "$f" --minimum-seconds 600
  python3 -B stage/raft/audit_privacy.py "$d"
done
```

For offline review omit all driver launches, verify the archived input and
capture SHA-256 files relative to the original workspace layout (or compare
the expected digests manually if relocated), then invoke the offline checks
on the existing files. The SQL oracle and the protocol/configuration gates
are complementary; neither replaces the other. The negative controls
mutate only in-memory evidence and do **not** simulate database operations.
The privacy audit blocks unexpected files and suspicious text, but does not
replace a manual review before sharing. Do not distribute local stores,
keys, process logs or diagnostics.

## Interpretation

- Seed 4301 governs workload choices, not timing, leader identity, worker
  interleavings or election schedules. Exact output bytes will differ.
  The source tree used for the recorded WSL runs was
  `e229925faddcabf80c0d48889ece2ec96da59035`. The WSL release SHA-256 was
  `9745c604747e3bb91e1baadd085a3c1b5b6954a0eb911336da7950d54d01044d`.
- For the fault drill, the load window is an eight-request burst under
  deliberate 40 ms follower delays. Do not compare it with steady throughput.
  The old leader's isolated client supplied no observable response at the
  pre-termination check. It is counted as **ambiguous**, not acknowledged.
  The displaced slot is checked before retry against a higher-term committed
  entry and an unchanged SQL image. `snapshot_catchup` measures follower launch
  to observed application through the suffix and the install event;
  `leader_replacement` includes termination, election, old-leader rejoin and a
  quorum read plus convergence; `full_restart` includes all launches, election,
  retained guarded retry, quorum read and convergence. None is a pure election
  or disk-read latency.
- For paced trials there is an intentional 100 ms cycle floor with closed-loop
  client batches and periodic quiescent samples. Query mixes, intentional SQL
  rejections, client startup overhead and pacing must be reported separately
  from successful writes. Pipeline peak counters are per-process high-water
  marks and can include warm-up. Publication deltas show completed background
  maintenance, not a particular interleaving within every build. The restart
  timer includes the retained retry, expired-ID rejection, quorum read and
  convergence. No multi-voter grouped commit or unlimited throughput inference.
- Executions on a single WSL host do not demonstrate multi-host isolation,
  physical power-loss safety, or arbitrary fault tolerance. No one-, six- or
  twenty-four-hour result follows from a ten-minute run.

## Evidence custody

Earlier disposable cloud pilots lost their raw traces during a workspace
reset. Those pilots do not count as review evidence. The two retained WSL
fault runs used fresh directories while a separate compile was active; no
capacity claim is made. Their outer shell's auxiliary status-file expansion
failed after the native client returned. Blank status files are excluded:
use terminal trace records, input hashes, replay, gate and negative-control
results, not an inferred shell exit code. The timed-run wrapper instead uses
a conditional process-exit check. Keep failed attempts separate from successes.
