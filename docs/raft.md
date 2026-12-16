# Raft: protocol, test boundary and safe next steps

## What runs today

Each process owns one fixed voter in one group. In the five-voter configuration,
a quorum is three. The group is not a set of independent shards. Do **not**
reconfigure the list of voters on disk, launch two processes claiming the same
voter identity, or replace a crashed voter's durable state with an empty store.
Assumptions: authenticated, honest peers; crash/restart rather than Byzantine
faults; durable writes survive restart. A single host with several containers
is not several failure domains.

The pure Rust transition function lives in **src/raft.rs**; it owns no wall
clock, disk or socket. The production actor and deterministic laboratory use
the same **tick**, **step**, and **propose** methods.

- The log is one-based. Index 0 is an implicit sentinel with term 0. Real
  entries have a positive term and JSON payload. A null payload is reserved
  for the leader's election barrier.
- After every input, the driver must test **take_dirty()**. If dirty, persist
  term, vote, changed log suffix and commit index atomically, before publishing
  **any** packet, client acknowledgement or state-machine effect. An uncertain
  write is fatal to that incarnation. Never continue from unpersisted RAM.
- The journal header binds node ID and voter list to the durable directory.
  On startup reject a vote for a nonmember, duplicate IDs, decreasing log
  terms, missing records or a commit past the durable log tail.
- Local election timeouts use 10–19 ticks, with 50 ms/tick in the intended
  production driver. Leaders send a heartbeat every two ticks and step down
  after a twenty-tick window without recent quorum contact. These are liveness
  aids, **not** read leases or a wall-clock failover guarantee.
- Each voter may choose only one candidate per term. Freshness compares last
  log term first, then last log index. A higher term demotes an incumbent;
  responses from stale terms cannot advance the log.
- Leaders track per-follower next and match indices. Replication batches hold
  up to 32 entries and target 512 KiB serialized payload; a larger single
  entry is indivisible, so the ingress limit must leave room for its envelope.
  Conflicting terms are skipped in groups. Delayed rejections never rewind
  below a known match. A follower never truncates on a matching heartbeat
  and never commits beyond that particular request's verified prefix.
- A leader counts only current-term entries for majority commitment. Committing
  a newly elected leader's no-op also commits any preceding inherited prefix.
  Client success requires applying its exact committed command; an index from
  propose alone is not success. Timeouts have ambiguous outcomes.
- The persistence journal in **src/node/durable.rs** stores the complete log.
  Rejoining voters catch up with ordinary AppendEntries, not a snapshot. Storage
  engine checkpointing and WAL reclamation do **not** compact the Raft log.

## Peer RPCs

The enclosing TCP frame identifies the sender and authenticates a peer. Inside
the frame, each **Rpc** is a tagged JSON object with a **type** and **term**:

| Type | Additional fields | Meaning |
| --- | --- | --- |
| RequestVote | last_index, last_term | Candidate's tail position |
| Vote | granted | One response per requester; duplicates do not add votes |
| AppendEntries | prev_index, prev_term, entries, leader_commit | Verify predecessor, then install only the differing suffix |
| AppendReply | prev_index, success, index | Last verified index on success; next-index hint on rejection |

A network write is not a quorum acknowledgement. Vote and AppendReply are
independent authenticated messages. The protocol is crash-fault tolerant, not
Byzantine fault tolerant. A shared peer credential cannot establish individual
peer identity against another compromised voter. Invalid shapes are rejected
by serde; the core ignores nonmembers, self-delivery and invalid term/index
relationships. Rate limits and the frame cap belong to the transport.

## Deterministic verification

Run from the root of the source tree:

    cargo test --locked --release --lib raft:: -- --include-ignored --nocapture
    cargo run --locked --release --example raft_sim -- 90 > trace-90.json

The extended unit test explicitly covers seeds 0 through 9,999. No network
ports, processes or production data are required for these runs. Captured
events are enabled only for replay; the short test checks trace and non-trace
results agree. A failing schedule returns its seed and tick, and the example
prints the full trace plus a greedy fault-family reduction. The example exits
nonzero on a violation. Preserve the source revision with the seed: schedules
are reproducible for this implementation, not across arbitrary code changes.

The model has five voters. It varies timers, scheduling, delivery order,
duplication, loss and latency. It injects a two-voter partition, one-way loss,
an offline leader, random additional crashes, a failed durable write and a
whole-cluster restart. Overlapping client proposals are sent even to isolated
leaders. A successful write atomically replaces an independent durable image;
a failed write discards the transition and all queued outputs of that
transition. After healing, a new replicated marker must complete and all
voters must converge on the same committed log and application state within
the bounded virtual-clock window.

The checker compares durable votes and terms, leader uniqueness, leader
completeness, majority copies at first observed commit, preservation of every
applied prefix, unique command IDs and the same final state. A separate
**single-register** specification analyzes a history of unique writes,
reads, invocations and acknowledged responses without access to the Raft log.
It allows operations with unknown outcome under standard incomplete-history
semantics. A brute-force sequential-specification oracle checks this algorithm
on small complete histories. This is **not** a proof of SQL linearizability,
network security, a real disk or wall-clock latency. No real fsync is performed
by the simulation. The byte-mutation corpus is a regression test, not exhaustive
coverage-guided fuzzing. The reducer removes fault families while preserving
an identical violation message; it does not claim global minimality, and
changing families can also change RNG consumption.

## Explicitly not implemented: snapshot installation and log compaction

Retention is unbounded, so observe disk and memory growth and limit workloads.
Simply deleting old entries would break one-based addressing, freshness checks
and catch-up. A separate migration should first introduce a versioned hard-state
record containing base_index, base_term and an immutable snapshot generation.
All indexes in commands, acknowledgements and durable application state remain
absolute. Read the base term at the compacted boundary, never assume zero there.

1. Freeze a consistent state-machine image at an **applied and committed** index
   S, including schema, rows, transaction/version state, request deduplication
   results and the effective voter configuration. Store format version,
   group identity, index, term, length and authenticated digest in its manifest.
2. Write, verify and fsync a fresh generation before atomically switching the
   manifest. Retain the old generation and log until the new selection is
   durably recoverable. Only then reclaim entries through S. A crash must
   select one whole generation, not an image and a base from different commits.
3. For next_index at or below S, use bounded, resumable InstallSnapshot chunks.
   Reject stale terms, foreign groups, stale snapshots, invalid offsets or
   length/digest mismatches. Receiving a chunk is not an acknowledgement that
   the snapshot is installed. Publish the installed generation atomically
   with the new base and application metadata after durable verification.
4. Keep a local suffix only when the boundary's index and term agree. Never
   discard a committed entry. Confirm installation before advancing the leader's
   match index, then continue with AppendEntries. Test restarts at every file
   transition, duplicate/reordered chunks, leader changes and lagging recovery.

## Explicitly not implemented: online membership changes

Changing a static peers file is unsafe: a majority of an old configuration
can be disjoint from a majority of a new one. Do not treat successful
container startup with different flags as reconfiguration.

A future change must add fenced, durable cluster and node identities,
non-voting learners and configuration entries. Transfer history to a learner
first. Admit only one configuration transition at a time. Use joint consensus:
a joint configuration requires independent quorums of both old and new sets
for election and commitment. Track the latest applicable configuration in
each log, including uncommitted changes, restoring the previous configuration
on truncation. Commit the joint entry before proposing the final new-only
configuration. Retire removed voters safely, including a removed leader, and
persist membership in every snapshot. Before release, test failures during
both configuration stages, old-majority/new-minority and inverse partitions,
log truncation, snapshot recovery and a removed node attempting to rejoin.
