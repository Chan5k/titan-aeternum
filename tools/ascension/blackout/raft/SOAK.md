# Stage 1 · sustained pipelined 3/5-voter workloads

## Predeclared scope

Run three then five static plaintext loopback voters, a fresh disposable
filesystem tree per run. Use the same release and stock partition-free
transport; do not overlap one timed campaign with the other. The 3 s fault
drills test disruptions separately. These soaks test coexistence and sustained
progress, not sustained fault injection. There is no cross-voter group commit.

Reuse the one-voter campaign's operation generation, validation and
transactions under a separately owned multi-voter launch, election, recovery
and telemetry protocol. The new driver stably targets the elected leader for
one epoch at a time. Abort on a term change during steady load, an ambiguous
operation, an unexpected outcome or an unmatched committed slot.

For bounded storage use closed-loop batches of up to eight, at least 100 ms
between cycle starts. The floor is pacing, not a deadline or an open-loop
arrival stream; never attribute intentional idle time to TITAN. No capacity
ranking against differently paced runs. Reserve at least 256 MiB filesystem
headroom; fail closed on insufficient space. Keep the compressed client trace
even if a run fails. Only child data directories and native log files created
exclusively for these trials are temporary. Procfs RSS and file lengths are
sampled, not cumulative. Preserve per-boot counters. Never infer claims about
host hardware, synchronization syscalls or device failure.

## Acceptance gates, before driver implementation

- Require exact duration floor for independent steady windows (5 s config
  pilot, 600 s qualification per topology); never sum disjoint intervals.
  Exercise guarded updates/inserts/deletes, deterministic UNIQUE rejections,
  retained and expired retries, explicit commit/rollback, schema changes,
  indexed and aggregate quorum reads via the tested SQL endpoint.
- Before load: seed a guarded ledger, SIGKILL all members, offline-migrate
  their transaction metadata and prove a retained receipt after migration.
  During load use V4, pipelined replication, singleton durability, two read
  workers, prepared reads and background generation checkpoints. Require
  positively increasing leader worker/aggregate/cache hits, per-peer traffic
  and bounded observed stream overlap, no invalid completions, per-voter
  background generation publication and no maintenance failure. Do not equate
  publication with a foreground write observed inside its construction.
- Every recorded all-voter barrier follows an ordered native quorum snapshot.
  Include before/after load and a cold SIGKILL/reopen followed by retry of a
  successful guard and an expired ID. Require no lost effects, final full
  replica convergence and oracle-checked canonical image hashes. A successful
  driver alone is not qualification; independently replay the complete SQL
  stream, verify campaign conditions, and recompute metrics from timestamps.
- No performance claim from the configuration pilot. No one-hour, six-hour
  or full-day milestone from shorter runs.
