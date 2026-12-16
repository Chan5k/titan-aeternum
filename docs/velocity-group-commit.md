# VELOCITY: native durable group commit (experimental slice)

**Opt-in single-voter guarded SQL only.** This does not turn off replication.
A size above one with any other voter count fails startup. A one-voter Raft
log has no remote acknowledgement, failover or fault tolerance. Do not remove
voters from an existing deployment. Use a new disposable data directory.

## Activation and bounds

Set these variables in the same environment as a normal authenticated node.
For example: `TITAN_INCREMENTAL_SQL=1 TITAN_GROUP_MAX_COMMANDS=8` with
`TITAN_GROUP_WAIT_US=0`. Use the usual independent admin and peer
credentials. No authentication or peer protocol changes are required.
Send native `sql` commands with a valid `guarded_request_id`; see
[guarded receipts](core-guarded-receipts.md). Use parallel clients.

| Environment variable | Default | Range and meaning |
| --- | ---: | --- |
| TITAN_GROUP_MAX_COMMANDS | 1 | 1–128; 1 preserves original proposal and apply path |
| TITAN_GROUP_WAIT_US | 0 | 0–20,000; budget for waiting for more requests from the oldest arrival, not a latency bound |
| TITAN_GROUP_INPUT_BYTES | 1 MiB | 1,024–8,388,608; sum of re-encoded authenticated commands after identity scoping |
| TITAN_GROUP_FRAME_BYTES | 1 MiB | 1,024–8,388,608; combined Engine payload before WAL header/footer |

The actor drains only consecutive eligible requests. Zero wait never waits
for more work. A ready backlog can still be drained after the wait deadline.
An ineligible or over-budget lookahead is handled immediately in the original
path after the preceding group; the actor never scans around a read, control
or peer input. Ordinary commands, unguarded SQL, explicit transactions and
startup suffix replay retain their old scheduling. The 1 MiB per-command
protocol bound, 64-element actor inbox, 96 live transport permits and
2,000-requests/s admission budget are unchanged; the 128-command cap is
**not** a promise of 128 simultaneous clients. Individual commands exceeding
the new aggregation budget go alone, not into a larger group. One pre-commit
maintenance eligibility check is performed per proposal. A whole admitted
group can overshoot the maintenance watermark. This is not a hard disk, RSS
or timeout limit.

## Safety argument and failure model

1. [Native driver](../src/node/group.rs) collects before mutating Raft, then
   proposes sequentially in one actor turn. It requires a fully applied
   prefix, the same term and separate adjacent indices, no outbound actions,
   and the local one-vote commit advancing for each entry. There is no await
   between the first proposal and flush. Pending client identities stay
   distinct. A peer/term change cannot interleave with this turn.
2. The normal [flush](../src/node.rs) persists the
   [Journal](../src/node/durable.rs) first: one ordinary Store batch for
   separate log keys and the new durable tail/commit header. Check durable
   commit, Journal frame advance and waiter terms before applying. No grouped
   outcome is released at this boundary.
3. [Engine::apply_group](../src/tx/group.rs) consumes the sole Engine, not
   an Arc-shared clone. It uses the original evaluator, FIFO and receipt
   logic at **every** index, including SQL rejections, conflicting identities
   and exact retries. The actor has no readable Engine during staging.
   Subsequent commands observe preceding private logical state. A
   [physical overlay](../src/storage/group.rs) provides latest-value,
   tombstone and bounded prefix-key reads for receipts, UNIQUE owners,
   deltas and re-anchoring. Unexpected general scans fail closed.
4. The overlay retains **ordered operations**, including metadata writes;
   there is no last-key-wins shortcut in the WAL. One physical frame can
   contain effects from many logical entries. The accumulator flushes
   before exceeding the configured payload or 8,192 operations. A larger
   individual legal batch is written separately, never split or rejected to
   satisfy a grouping limit. [Store::apply](../src/storage.rs) remains
   durable on every invocation: [WAL](../src/storage/wal.rs) append and
   sync_all, next alternating sequence-fence slot and sync_all, then physical
   index publication. Physical sequences increment by **one per frame**, not
   by the number of logical commands. This preserves alternating fence slots
   and the legacy/generation recovery format.
5. The actor verifies the final Engine index, frame advance and outcome
   cardinality, restores exclusive ownership and only then releases original
   per-index replies. A fatal persistence/staging/invariant failure exits
   serving. A consumed Engine is not returned on error. Clients can see an
   ambiguous disconnect/timeout; never infer rollback. Retry the same
   guarded ID and exact body or reconcile if expired.
6. On reopen the verified Journal is authoritative. A torn unacknowledged
   frame may be trimmed; a complete frame can survive even without a reply.
   A missing fenced frame is an error. For a partially persisted group,
   the Engine's logical applied index selects the missing suffix for ordinary
   ordered recovery. This is a set of separate transactions sharing barriers,
   **not** an atomic multi-transaction SQL extension.

## Observability and reproduction

Native admin `status.result.group_commit` exposes policy plus, for completed
multi-command groups only: logical count, size histogram, Journal and Engine
physical frame/byte deltas, per-layer last sequences, last logical index,
sum and maximum of pre-proposal queue time (nanoseconds). These are local,
reset on restart, and do not count accepted replies at clients. `singletons`
counts dispatch decisions to use the ordinary path for an eligible head in
enabled mode, not all ungrouped requests. The existing `engine_apply` timing
is per invocation (one per group); per-command `engine.last_local_apply` is
null after grouped work to avoid pretending a staged call included the
shared sync. The physical Store retains its last individual write profile.

Linux, Python 3.10+, with the existing lockfile:

```sh
export TMPDIR="$(mktemp -d "$PWD/group-check.XXXXXXXX")" # choose a disk-backed checkout
cargo test --locked --bin titan --lib --test velocity_group group -- --nocapture
cargo build --release --locked --bin titan
python3 -B tests/velocity_group_live.py --binary target/release/titan --work-parent "$TMPDIR"
cargo build --locked --bin titan --features velocity-group-test-hooks
python3 -B tests/velocity_group_live.py --binary target/debug/titan --cuts --work-parent "$TMPDIR"
rmdir "$TMPDIR"
```

The hooks build is a disposable local harness only: private files under
`TITAN_GROUP_TEST_DIR` can pause or fail the actor. Never deploy it. The
ordinary build has no such controls. Test data, ephemeral loopback ports and
credentials are isolated. See [the trace notes](../evidence/velocity-group/README.md).

## Outside this slice

No multi-voter batching, leader-replacement proof, sustained load, broad
batch/concurrency/CPU sweep, syscall count, hardware power-loss test,
production qualification or throughput target is claimed. Engine staging
can still incur full-image work for unsupported operations. Large requests,
fallback frames and a busy actor can stall later clients. The initial lane
tests do not qualify any independently changed metadata or read-executor
code without a new combined run.
