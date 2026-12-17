# BLACKOUT natural Journal phase observer (review candidate only)

This is a non-default instrumentation addon against TITAN base
5b4bf4a1ef61514a93887a06670e369e253b8d22 after the existing flight-recorder
prerequisite. No production or published checkout was changed. There was no
native run, natural stall reproduction, or performance claim. The five
original ambiguous guarded writes remain unresolved.

## What it records

When explicitly armed on a Linux five-voter loopback fixture, measure every
dirty Journal persist, not a selected early index. Numeric before/proposed
frontiers and vote-changed flag distinguish tail append, commit header,
term/vote and snapshot work without commands or receipts. Phase timings split
metadata/encoding, WAL framing/write/sync, fence prepare+seek/write/sync,
index publish and snapshot stage/retirement. Existing flight data places
these beside actual tick gaps and elections. Retain the latest 128 and eight
longest Journal events per voter, only when >=100 ms or failed; no event
allocation or JSON/disk/procfs operations along the observed Journal path,
with fixed-size timestamp arrays. Sequential slow successes are at most
about ten records per second per voter. Successful subthreshold operations
are counted but not retained. Failure records are bounded by the same ring.
Overflow count is explicit, and the terminal payload may be unavailable.

An admin-authenticated, loopback-only gated command returns one capped
terminal snapshot per voter after timed completion (before any cold
restart) or on strict failure (before fixture disposal), never in ordinary
periodic status. There is no auto-follow, retry, timer change, or injected
sleep. The separate opt-in collector requires exact binary/driver/validator
hashes and screens numeric/fixed-label data; plan-only is the default.
Capture loss or schema refusal is not evidence that an event did not occur.

## Attribution rules before any live approval

Wall durations say where the actor was, not why it was off CPU. The Linux
thread CPU clock measures consumed CPU; it is not device or runqueue wait.
A genuinely long metadata/encode/index-publish phase with measured CPU
covering most of that span supports internal work for that observation. A
long write/sync span with low CPU only establishes delay in that call.
Evidence for a device wait would additionally require scoped, correlated
block/FS observations; total disk counters cannot establish phase identity.
Evidence for runnable descheduling would require matched thread scheduler
accounting covering that interval. Otherwise classify as unattributed/mixed.
Never infer disk failure, guest scheduling, physical durability, or a root
cause for the earlier stall from the new wall timer alone.

The WSL read-only preflight found scheduler stats disabled, block tracepoint
access denied, and no perf/strace/pidstat/iostat installed. The recorder writes
guest_runqueue_ns as null even when scheduling accounting is configured,
because it does not collect it. Do not change settings to fill the gap.
A native Linux control is optional only on a separately authorized,
actually comparable quiet host with existing scheduler/IO observability,
matching CPU quota, kernel/filesystem/device class, binary and workload
profile. A managed cloud VM/overlay should not be labelled an equivalent
bare-metal control. An absent recurrence does not exonerate or convict WSL.

## Exact prospective bound, not executed

After separate review and explicit timing-window approval, run one fresh,
non-injected 240s, five-voter 100ms-paced WSL fixture with new deterministic
seed 0xB10C05, existing strict gate/timers, and pinned harness v2 failure
retention. Stop on first gate failure, or after the 240s load window plus
its normal bounded drain/restart. Do not rerun repeatedly on a miss.
Report the first >=500 ms overlap or actual role change as a candidate,
separate threshold captures, and record a censored/inconclusive miss.
At a strict failure keep owner-private v2 retained stores and screened
unresolved guard witnesses after stop; compare only verified stopped
synthetic copies after audit. A new approved recovery or retry on copies
does not retroactively show the original operation's pre-failure outcome.
No original IDs or datastores are used.

## Reproduce ordinary verification only

Apply the exact prior flight-recorder patch, then this addon in an isolated
checkout. Use a new target directory. Commands run:

    cargo test --locked --offline --jobs 1 --features blackout-natural-phases --lib storage::natural_phase::tests
    cargo test --locked --offline --jobs 1 --features blackout-natural-phases --bin titan natural_
    cargo test --locked --offline --jobs 1 --no-default-features --bin titan natural_phase_snapshot_is_test_only_and_admin_local
    python3 -B -m unittest -v test_natural_phase_capture

The first three are six focused Rust checks. The final is seven stubbed
collector/schema checks from the packet source directory. No Rust service
was launched. The feature-on admin command gate and feature-off rejection
are compiled and tested, but native terminal-wire integration is unverified.
The prospective collector is intentionally not invoked with --execute.

Semantics references: Linux kernel Scheduler Statistics at
https://docs.kernel.org/scheduler/sched-stats.html, Linux CPU clocks at
https://man7.org/linux/man-pages/man3/clock_gettime.3.html, and the Linux
kernel Tracepoint API at https://docs.kernel.org/core-api/tracepoint.html.

Publication allowlist for owner-approved private review: this README,
verification.json, the manifest and the three exact source files. Exclude
raw terminal/build logs, binaries, voter data, real or synthetic exact
request bodies, credential values and personal host paths. Do not push this
packet until separately authorized.
