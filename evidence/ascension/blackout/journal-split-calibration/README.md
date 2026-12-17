# BLACKOUT targeted Journal split calibration

A narrow, local test on an isolated release build of TITAN, based on
5b4bf4a1ef61514a93887a06670e369e253b8d22. The non-default feature stack is diagnostic
only; no release default or published checkout was changed. Do not treat this short
fixture as sustained liveness, a timing-neutral benchmark, or recovery of the five
ambiguous guarded writes from the separate 600-second diagnostic.

## Final result

- The observation-only control arms an index-4 Journal measurement with configured
  pause zero: term-1 acknowledgment at index 4 after 0.930 ms and no leader change.
  It records the natural Journal metadata preparation, WAL encoding/write/sync, and
  fence write/sync. It is not representative of the sustained workload.
- The known 1,200 ms sleep is a test-only delay before persist, not inside a storage
  call. It was separately measured at 1,200.099 ms; the WAL write/sync and fence
  write/sync spans were each below 10 microseconds in this *specific* small trial.
  The old leader recorded a 1,223.265 ms tick gap and an old-term TIMEOUT at
  1,200.928 ms. Another leader won term 2 after the higher-term vote.
- In the injected arm, the replacement's quorum read gave value 0 before retry.
  The exact same newly created synthetic guard ID/body was retried twice, using
  the existing semantic result normalization (only plan elapsed_us ignored).
  The value was 7, not 14. Both arms had canonical agreement across five voters
  before and after a complete cold restart. Only the new synthetic request was
  reconciled. The earlier five remain unresolved.
- WSL reported /proc/sys/kernel/sched_schedstats = 0. Observed zeros in the
  run-queue field cannot exclude guest or host scheduling delay. Per-thread
  cumulative CPU snapshots are coarse and may not advance for tiny syscall
  spans. An unattributed wall interval can include sleep, I/O wait, virtual host
  preemption and sampling effects. These measurements do not identify the
  spontaneous 741.769 ms Journal delay as storage, fsync, or scheduler loss.

The two earlier calibration harness outcomes are explicitly retained as failures.
The initial strict fixture did not save its paused-arm detail; the second saved
the known pause and vote transition but failed the reply comparison. The corrected
fixture only arms on a non-noop proposal so it cannot pause a replacement's
initial no-op at the same index, and uses the existing reply normalization while
retaining exact logical comparisons and cold reopen. All arms used fresh data
directories and fresh synthetic guard IDs; no production defaults were changed.

## Reproduce privately

In a disposable Linux/WSL checkout pinned to the base commit, apply the three
patches in order: blackout-flight-recorder.patch, journal-split-addon.patch,
journal-split-fixture-fixup.patch. Use a new target directory. Then run:

    cargo build --release --locked --offline --jobs 2 --features blackout-journal-split --bin titan
    python3 -B <packet>/source/journal_split_fixture_v3.py --source <isolated-checkout> --binary <isolated-target>/release/titan

The runner uses five owned native loopback voters and hard-gates semantic replay,
canonical all-voter agreement and cold reopen. It performs only a short matched
control and a deterministic healthy-storage Journal pause before one proposal.
Do not run it against any production hostname/data directory or set the feature
by default. Leave scheduler parameters unchanged. To collect an observation-only
split on other short local workloads, select a single known non-noop index within
4..64 and use TITAN_LAB_JOURNAL_PROBE=<index>:0 with the feature binary, on fresh
five-voter loopback data only. No injected delay fires at zero. Unlike v3's tiny
observation-only arm, a longer control still needs authorization and should have
a separate label. If runqueue attribution is important, use a separate disposable
host where scheduler accounting is already enabled and compare at the same
split boundaries; do not treat disabled accounting as zero wait.
