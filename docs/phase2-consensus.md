# Phase II | Raft verification

## What the simulator proves and does not prove

The original 10,000-seed runner is retained (seeds 0 through 9,999). The
100,000-seed gate includes those seeds; these counts do **not** add up to
110,000 independent seeds. It exercises the production fixed-voter Raft core,
not a TCP cluster. Its five-node scheduler has deterministic partitions, packet
loss, duplication and reordering, clock variations, crashes and failures of
atomic persistence. A successful simulated persist also models atomic register
application. It does not model torn sectors, real network timings, SQL, disk
latencies, power loss or multi-group consensus.

The snapshot variant uses the same seed numbers but injects compactions during
partitions and recovery. Each image contains the simulated register and a hash
chain over applied entries. The checker compares both against the independently
retained global committed sequence and initial client calls before accepting a
base change. It checks election uniqueness, committed-prefix preservation,
durable majority at newly committed positions, leader completeness, post-heal
convergence and completed register histories. It does not count retried chunks
or compacted commands as new client commits.

## Measured results

The release run in `evidence/phase2-raft-schedules.txt` passed all 24
selected tests. Seeds 0–99,999 produced these aggregate counts:

| Campaign | Ticks | Deliveries | Crashes | Failed persists | Committed commands | Image compactions | Image installs |
|---|---:|---:|---:|---:|---:|---:|---:|
| Original | 17,459,431 | 47,109,737 | 960,379 | 96,083 | 1,499,026 | 0 | 0 |
| Snapshot variant | 17,467,227 | 47,119,077 | 960,577 | 96,087 | 1,496,056 | 739,046 | 69,238 |

The original 10,000-seed totals remained unchanged. The live regression in
`evidence/phase2-raft-restart.txt` observed old index 2, compacted index 3
and recovered index 5. This run used temporary local files, not a Docker
bind mount. Neither result is evidence of universal correctness.

## Findings and changes

* The old journal accepted a same-term change or removal of a persisted vote
  when called directly. The production transition logic already protected the
  vote; this was a missing second fence, **not** an observed split brain.
  The new journal rejects that write before publication. Startup also refuses
  the reserved maximum term. Tests: `stable_vote_cannot_change_or_disappear_within_one_term`
  and `compacted_log_is_absolute_and_reboots_with_correct_election_tail`.
* V1 encoded last index as vector length. V2 stores a descriptor and an absolute
  tail; durable keys retain absolute positions. V1 headers without descriptors
  open with a zero base. First subsequent persist upgrades the header. Old
  binaries cannot read v2. Stop all replicas and back up the cluster before
  upgrading; this is **not** a rolling protocol upgrade.
* A submitted snapshot must advance into the committed range. The actor is
  responsible for exporting exactly the durable applied state. The Raft
  checksum binds index, term, size and image bytes. On Linux, file sync,
  rename and directory sync precede one WAL batch publishing the descriptor,
  vote, term, commit and absolute suffix updates. Old image retirement is
  after that durable transaction. An interrupted attempt can leave an orphan
  file; no orphan is replayed. Missing, invalid or corrupt referenced images
  fail closed. Native Windows lacks a portable directory sync in this path.
* Snapshot installation is a separate, bounded 64 KiB stop-and-wait RPC with
  retry, offset and image checks. Partial staging is volatile. Only a
  completely validated image changes stable state. Stale images cannot rewind
  commitment. A suffix survives only when the boundary term matches. The actor
  must persist first, restore a lagging engine on startup or install, and only
  then send success. A leading engine is never rewound. An ordinary Store
  checkpoint reclaims WAL bytes for deleted keys; compaction is not itself a
  proof of immediate physical disk reduction.
* Tests cover restart on both sides of descriptor publication, descriptor
  upgrade, invalid and missing files, matching/conflicting suffixes, retained
  absolute index, interrupted and repeated chunks, lost acknowledgment,
  corruption, stale terms, installation beyond the old physical tail and
  elections with empty retained suffixes.
* Read probes are not votes or append acknowledgements. They use no timing
  lease. The leader captures a commit index only after a current-term commit;
  a follower must recognize that leader in that term. The caller must enforce
  fresh contexts, distinct authenticated quorum membership, same leadership
  and term at completion, and application through the captured index. The
  core test only checks probe handling, not the actor or SQL implementation.

## Failure reproduced: snapshot schedule 3394

The initial Phase II implementation failed the unchanged 450-tick recovery
bound. Voter 3 had acknowledged through position 8, then compacted through 9.
The leader retried an append with previous index 8. The follower's rejection
advertised 10 as the next index to probe, but the leader discarded that hint
because previous index equaled the last known match. A safe response is to
advance **only the next probe**, never the match or the commit index, and
verify the proposed predecessor with normal AppendEntries. After this change,
seed 3394 converged at tick 173. See
`evidence/phase2-raft-3394-before.json.gz` for the failing event stream and
`forward_probe_after_follower_compacts_a_known_match_seed_3394` for both
the minimal transition and a full deterministic replay.

## Process-level verification

`tests/phase2_raft_restart.rs` opens three real TITAN processes on ephemeral
loopback sockets with disposable directories. It halts a follower, inserts a
156,000-byte value, compacts the leader, commits a second row and retries the
first request. It first verifies catch-up, then recreates a durable new
journal with the older engine directory to exercise startup reinstallation.
Each pass checks the follower's on-disk SQL rows byte-for-byte, the exact
applied index and one successful deduplication. Replayed results must contain
the original logical result but not local-only step timings. This is a
controlled recovery boundary, not a random power cut.

## Reproduce

From the project directory with Rust and Cargo installed:

```sh
cargo test --locked --release --lib raft:: -- --include-ignored --nocapture --test-threads=1
cargo test --locked --release --bin titan node::durable::tests -- --nocapture
cargo run --locked --release --example raft_sim -- 90
cargo run --locked --release --example raft_sim -- --snapshots 3394
cargo test --locked --release --test phase2_raft_restart -- --nocapture
```

The long tests print counts and fail on the first invalid seed. Re-run the
matching example with that seed to obtain the event stream. The original
fault-family minimizer only runs on original schedules. The displayed
elapsed time depends on the machine and other work; never use simulated
ticks as measured cluster throughput.

## Boundaries

This remains authenticated, crash-fault Raft with a fixed voter set; no
Byzantine protection, joint consensus or online member changes. Snapshot
images are bounded at 512 MiB by protocol and retained in memory. That is a
syntax ceiling, not a safe operating size for a 512 MiB process. Account for
engine, export, recovery and image copies before sizing hosts. Staging is
bounded to one image per receiving replica. A crash during staging restarts
the transfer from zero. Large image creation and publication can stall the
single writer; repeated compactions while lagging can restart a transfer.
Do not infer production latency or an unbounded-resource guarantee.

