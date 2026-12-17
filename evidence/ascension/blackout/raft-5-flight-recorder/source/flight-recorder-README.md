# BLACKOUT test-only flight recorder draft

Apply into an isolated copy of 5b4bf4a1ef61514a93887a06670e369e253b8d22, not the
published or canonical checkout. Compile explicitly for a separate diagnostic
binary with --features blackout-flight-recorder. Default feature set is unchanged.
Do not use the separately rebuilt binary to backfill or overwrite earlier benchmarks
or exact-binary qualification. The original strict driver, SQL, fixtures, timer
values and failure gate remain unchanged. No native run or compile was performed
while drafting this patch.

Topology and data: each Raft process owns a capped 256-entry in-memory ring of
typed numeric and fixed-label events with at most eight sampled responsive peers.
No payloads, endpoints, secrets, request IDs, SQL, log commands or disk logging.
Observe through the existing authenticated status command's feature-only
blackout_diagnostics object. A follow-up one-shot collector should persist that
object only for the disposable test cluster, only after the gate has failed, with
its version/size checked and no other raw fields. The current stock capture
wrapper intentionally discards unknown fields, so do not assume it exports this
record yet. Avoid extra polling in the paced path. Missing or overwritten
telemetry is explicitly not evidence that an event did not occur.

Minimum semantics:
- logical_ticks counts actor entries into Raft::tick, not elapsed deadlines.
  latest_gap_ns, peak_gap_ns, and individual gaps >=100ms are actual elapsed
  gaps. Clock origin is paired approximately with process wall time; do not treat
  projected times as strictly ordered across processes.
- The latest known leader timer-resetting message is a recognized ReadProbe,
  valid-term AppendEntries (possibly a rejected match), or valid-term
  InstallSnapshot. ReadAck, vote traffic and transport activity are not leader
  heartbeats. Vote grants and general timer resets have separate timestamps.
  An election_timeout event is emitted only after the timer actually initiates a
  campaign that advances term; it preserves pre-reset leader and timer context.
- check_quorum records Raft's actual liveness responsive set (plus self) at
  each check window, just before clearing or stepping down. A valid-term
  rejected AppendReply may count responsive, but this is not a read quorum,
  durable commit, or evidence that a specific write was replicated. Transport
  last_seen_ms, RX counts and replication frame counters are neither.
- Actor span peaks/latest counts and >=25ms/failed events distinguish Journal
  persist, synchronous Journal checkpoint, Raft compaction, foreground apply,
  and maintenance tick/completion. The compaction/apply spans may be inclusive
  and overlapping with persist, not additive. Maintenance completion here is
  actor-side only, not worker CPU time. These intervals include any scheduling
  delay and are not standalone device-fsync measurements.

Focused regression design:
1. In the adapted isolated build, run the three feature-only raft::blackout
   tests: distinct eligible leader vs other traffic, repeated rejected
   AppendReply from one peer vs a true majority, synthetic elapsed gaps and a
   deterministic ring overflow. Run the existing strict Raft and native
   qualification suites without the flag to assert unchanged default behavior.
2. With the opt-in binary, check an already-existing paused/dropped link test
   and a healthy native baseline. The true term transition must agree with
   existing native role events; assert old writer is never counted as leader
   after higher term and verify no extra SQL or retry. A captured rejected
   AppendReply must not be used by the evidence audit as read/commit proof.
3. Separately validate the post-failure collector with explicit missing,
   malformed, oversize and overwritten records, including a privacy audit for
   data/credentials. Preserve failed native output. Use a distinct evidence
   directory from earlier runs and report the new binary hash. An optional
   injected synchronous pause may be useful for verifying a specific event
   shape; do not adjust production timers or classify that experiment as the
   root cause of the spontaneous election.
