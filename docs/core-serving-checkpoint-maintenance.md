# Experimental serving Engine checkpoints

Opt in per native TITAN voter on Unix. This extends the [fixed-sequence Store
design](core-checkpoint-generations-design.md) to the SQL-serving Engine. It
does **not** make logical Raft snapshot export/installation, Journal persistence
or Journal checkpoints asynchronous. Those operations, suffix replay, selector
publication, filesystem syncs and ordinary SQL work can still stall the actor.
There is no production availability, hard-RSS, hard-disk or latency guarantee.

## Start safely

For a fresh, disposable node use the normal authenticated, loopback-only launch
command with `TITAN_CHECKPOINT_MODE=background` in its environment. Set
`TITAN_INCREMENTAL_SQL=1` separately to test the incremental SQL path. Keep
each voter in a dedicated local directory with exclusive access. Leave space
for the selected checkpoint, a new full staged checkpoint, WAL, Raft files,
retired state, filesystem metadata and recovery. No shared writable replicas.

For **nonempty legacy data**, stop the owner and independently verify an
offline backup **before** starting a generation mode. Only then add
`TITAN_CHECKPOINT_ALLOW_MIGRATION=1` to that startup. Remove it afterward.
The conversion runs under node and Store ownership, before accepting clients.
It is one-way; a crash before the first selector becomes durable can require
offline recovery. Do not edit the selector, discard files manually or try an
older binary on a converted Store. Restart using a compatible build. Reverting
the scheduling mode is not a storage downgrade.

| `TITAN_CHECKPOINT_MODE` | Engine behavior |
| --- | --- |
| Unset or `legacy` | Original synchronous automatic and operator path on legacy format. On an existing generation Store, the same synchronous scheduling uses the fenced generation-maintenance state machine. Does not convert. No worker, debt gate or engine-only trigger. |
| `legacy-sync` | Blocking comparator on legacy format only. Checks format before Engine recovery and after acquiring ownership. No downgrade. |
| `generation-sync` | Fixed-sequence capture, build, select and retirement, all inline for comparison. Same-generation algorithm with instrumentation, **not** a historical binary. |
| `background` | One persistent worker for construction and retirement. Actor alone rotates, validates the handoff, replays the suffix and publishes. |

These modes apply to the **Engine**, not to the Raft Journal. An engine-only
comparison is not a timing for the combined manual checkpoint RPC. Unknown
mode values fail startup. The following options use the prefix
`TITAN_CHECKPOINT_`. Values are unsigned decimal integers; sizes are bytes.
Defaults written in MiB/GiB below use powers of two. Options for inactive
modes are ignored. The default `legacy` policy does not take overrides.

| Suffix | Default | Scope and interpretation |
| --- | ---: | --- |
| `THRESHOLD_BYTES` | (128 + 4 × (voter ID mod 7)) MiB | All explicit comparators and background; automatic Engine threshold. Zero disables automatic scheduling. |
| `MAX_DEBT_BYTES` | max(threshold, 192 MiB), or 0 if threshold is 0 | New local leader proposals only. Zero disables the watermark. Nonzero requires 0 < threshold ≤ watermark. |
| `ALLOW_MIGRATION` | 0 | Generation modes: required acknowledgement for nonempty legacy data; 0 or 1. |
| `RETRY_MS` | 1000 | Generation modes: positive minimum backoff after safe failure. |
| `MAX_WORKERS`, `RETIRE_LIMIT` | 1 each | Background only. Exactly 1 each is supported. A single shared slot, not one build plus a second concurrent retirement. |
| `CANCEL_MS` | 0 | Background only. Zero disables the watchdog. Otherwise request cancellation on a maintenance tick or before handling completion, measured from capture start. Not an I/O interrupt or publication deadline. |
| `RETIRE_BYTES` | 2 GiB | Generation modes: maximum conservative retirement charge. |
| `MAX_PREFIX_BYTES`, `MAX_FRAMES` | 256 MiB, 262144 | Generation modes: sealed prefix including physical headers, and frame count. |
| `MAX_FRAME_BYTES`, `MAX_VALUE_BYTES` | 16 MiB each | Serialized frame payload, individual value. WAL format restrictions still apply. |
| `MAX_CHANGED_KEYS`, `MAX_CHANGED_BYTES` | 262144, 128 MiB | Distinct prefix effects including tombstones, and retained key/value payload. |
| `MAX_INDEX_BYTES`, `MAX_STAGING_BYTES` | 512 MiB, 2 GiB | Builder clean-index estimate and physical staged output, not total directory usage. |
| `MAX_SUFFIX_BYTES`, `MAX_SUFFIX_FRAMES`, `MAX_SUFFIX_EFFECTS` | 16 MiB, 4096, 32768 | Active suffix replay at publication. |

## Protocol and telemetry

Use the existing native JSON-lines transport with the normal admin credential
and matching TLS identity where required. Do not put credentials in evidence.
The request shapes below omit the required `token` field. Neither new verb
accepts other arguments. Reader, writer and peer credentials cannot invoke them.

* `{"type":"maintenance_status"}` returns the local maintenance object in
  `result`, also available as `result.maintenance` in ordinary `status`.
  This lightweight verb avoids the normal catalog/hash/page walk. It is not a
  quorum read. The scheduler uses only bounded Store counters. `mode` reports
  configuration; `execution` reports `inline-legacy`, `inline-generation`,
  or `background-generation` for the actual format and policy. A converted
  node restarted without environment overrides shows `mode:"legacy"` with
  `execution:"inline-generation"`.
* `{"type":"engine_checkpoint"}` triggers only local Engine work. Background
  returns `{id, accepted:true, completed:false}` under `result`; **this is not
  durable completion**. The two explicit blocking comparators return
  `completed:true` on success. A later `last.id` must match, `last.failure`
  must be null and `last.complete_ns` present to establish completion via
  status. IDs and counters reset per process. Only the most recent attempt is
  retained; a later attempt can overwrite it. No result history is promised.
* `{"type":"checkpoint"}` remains the combined operator path. It checks busy
  state and known reservation refusal before Raft compaction. It then compacts
  through the applied index, checkpoints the Engine and finally checkpoints
  the Journal. The original ACK reports the initiating applied/commit indices
  only after completion, even if subsequent foreground writes have advanced
  them. A successful durable selection with failed obsolete-file cleanup still
  returns success, with `result.cleanup_pending:true`. A subsequent call
  while suspended returns `MAINTENANCE_BLOCKED` before Raft compaction or
  Engine rotation. Raft compaction can already have succeeded if a later
  stage fails. This is **not** atomic rollback. The fixed-sequence cut may be older than
  current state at the sealed-segment limit; retained suffix frames remain
  authoritative. Consult physical and logical sequence fields separately.
  A disconnected or timed-out RPC (including the existing 8-second reply
  timeout) can still finish. Do not infer completion or rollback from timeout.

The maintenance phases are `idle`, `building`, `cancelling`, `retiring`,
`retry` and `blocked`. Generation attempts use an exclusive slot until
retirement completes. `selector_commits` and `last_selector_commit_ns` reflect
successful checkpoint selection plus runtime swap **before** retirement; they
exclude WAL-rotation selector changes. `published` counts successfully finished
maintenance attempts after retirement, including the blocking comparator, not
every selector replacement. Check `last.cleanup_pending` independently.

All `*_ns` timestamps share a monotonic origin local to this process;
`now_ns` can bracket external observations but cannot synchronize voters.
`last.capture_applied_index` and `last.prepublish_applied_index` are Raft
indices. `capture_sequence`, `checkpoint_sequence`, `durable_sequence` are
physical Store sequences, not transaction counts or client ACKs. Capture,
build, publish, retirement and total `checkpoint_ns` spans are separate;
`runtime_swap_ns` is **inside** publication. `destruction_ns` and `cleanup_ns`
are parts of retirement, not additional durations to sum with it. Unavailable
stages are null, including legacy component times. Timings are local elapsed
times, not CPU profiles. Never subtract clocks on different machines.

## Progress, bounds and recovery

The native actor never sends an Engine or mutable index to the worker. A
capacity-one command channel and capacity-one reply channel alternate; no
capture is allowed until the previous slot is released. The worker builds
from the immutable cut only. The actor rechecks cancellation, expected phase,
attempt identity, ownership charges and Store validation before selecting.
Snapshot installation requests cancellation before replacing logical state.
Late successful builds after cancellation are retired without being selected.
Mismatched internal replies fail closed, retaining large payloads for blocking
teardown. Background SIGINT and Unix SIGTERM stop serving, cancel the capture,
join the worker and keep the directory lock through final disposal. Ordinary
filesystem calls are not preemptible. A hard kill requires normal recovery.

Retirement admission reserves the larger of the old live state and a bounded
rejected candidate, then rechecks before publication. If the live state grew
past budget, keep it selected and retire only the unselected candidate.
`reserved_bytes`, `retirement_count`, `retirement_bytes` and their limits
report ownership charges, **not** allocator/RSS measurements. See
[the charge model](../src/storage/generation_runtime/retirement.rs). The
worker retains the old file fence through reclamation, including file deletion
and directory synchronization. No next attempt overlaps that process.

`debt_bytes` counts the recoverable WAL chain excluding segment headers. At
the watermark, an incoming leader `sql` request receives `code:"BUSY"`,
`reason:"MAINTENANCE_DEBT"`, `proposed:false` **before** Raft proposal.
It says nothing about a previous attempt with the same request ID. Preserve
the original guarded token and body; reconcile expired or unknown outcomes.
The existing TypeScript SDK treats BUSY as retryable; Python mTLS reports
a rejection. The raw admin verbs are not new SDK methods. Quorum `query`
remains available. Already accepted proposals, a single large write, recovery,
elections and follower apply can overshoot the watermark; it is not a hard
WAL cap. No committed apply is converted into ordinary maintenance refusal.

* `MAINTENANCE_DISABLED`, `MAINTENANCE_BUSY`, `MAINTENANCE_FAILED` and
  `MAINTENANCE_BLOCKED` distinguish operator outcomes. Inspect the local
  status. Safe typed output-file I/O failures, resource refusals, worker
  contention, stale candidates and cancellations never authorize selection.
  Backoff restores eligibility; automatic retries still require threshold
  debt. Eight consecutive unsuccessful attempts suspend further maintenance.
* Unverified orphan cleanup or retirement cleanup pending suspends Engine
  checkpointing immediately, including the default synchronous schedule on
  a generation Store. A published checkpoint is not rolled back. The
  constant-time `cleanup_pending:true`, `state:"blocked"` and
  `blocked_reason:"cleanup_pending"` distinguish a healthy selected Store
  with maintenance suspended from durability poison. Startup revalidates
  selected state; an unresolved orphan detected during cleanup latches the
  same suspension before the first attempt. Foreground SQL may continue
  under normal rules. Check free space, filesystem permissions and integrity,
  retain evidence, correct the underlying problem and reopen under exclusive
  ownership. A restart is not proof of successful cleanup. Do not repeatedly
  restart to bypass limits. Raft and Journal rules are unaffected.
* Unknown I/O, selected-input corruption, fence/invariant errors and uncertain
  durable transitions are not retryable while serving. A poisoned Store
  requires recovery. Stop and inspect the validated selector, WAL and fence
  using a compatible recovery build. Never reconstruct authority from names.

## Verification entry points

From this package root, run `cargo test --release --locked --bin titan maintenance`
and `cargo test --release --locked --lib storage`. Use the separate
[three-voter native harness](../tests/core_serving_checkpoint_live.py) for
real SQL, elections, barriers, signal and interruption checks. Compile its
isolated binary with `--features velocity-checkpoint-test-hooks` and keep it
out of ordinary deployments. The ordinary build has no test marker controls.
The qualified observations and limitations belong to the recorded evidence,
not to this description of the API.
