# BLACKOUT S1 | independent transcript oracle

## Contract (predeclared)

Run `python3 -B oracle/verify.py PATH.jsonl[.gz]` from the BLACKOUT directory.
Run the independent **synthetic, deliberately corrupted** controls with
`python3 -B -m unittest discover -s oracle -v`. They are verifier tests,
not native test passes. The verifier is offline, has no server credentials,
does not execute Rust, and must fail closed on unsupported SQL or incomplete
traces. Treat files as data: execute only the constrained ledger workload
against an isolated in-memory SQLite database. No external files or SQL
extensions are required. Replay sequential batches, ordering overlapping
commands by applied index (not completion time). This is a bounded test
history, not a general linearizability solver.

### Acceptance gates

1. Require one run, contiguous operation ordinals, monotonic disjoint batches,
   a complete footer, exact count, and a final full ordered quorum read.
   Check declared ACK/rejection classifications against raw envelopes; reject
   malformed, interrupted or mixed read/write histories. Do not silently drop
   uncertain outcomes. Only an explicitly witnessed displaced minority write,
   shown absent at a full read with a new-term replacement log entry at its
   index and followed by a guarded retry, can be reconciled in this lane.
2. Enforce monotone terms and linearization indexes including real-time order
   and distinct committed SQL slots, with election no-ops separated from SQL.
   Check all read results, DML cardinalities, deterministic failures, guarded
   request identity / FIFO capacity (128; hits do not refresh), body conflicts,
   replayed results, expiry on cache miss, and the 127-entry admission horizon.
   A retained result can replay past deadline. A SQL failure is a receipt;
   invalid window or conflicting reuse is not a new receipt. Compare logical
   replies without physical timings. One authenticated role; no migrations
   that change the receipt domain. Explicit transaction control is serial,
   with a separate committed view for concurrent visibility probes.
3. At quiescent multi-voter frontiers demand the fixed known voter set, one
   leader, consistent terms and applied/commit/log frontiers, no snapshot
   beyond applied state, and matching logical data hashes recomputed from
   independent SQL state including PK and secondary unique ownership. Reject
   lost acknowledged rows even if all replicas agree.
4. Mutate synthetic histories to prove the gates detect false success,
   data corruption, invalid receipts, stale reads, invalid slot/term order,
   insufficient or conflicting quorums, incorrect cutover, and truncation.
   Repeat adversarial changes against archived native transcripts where available.

### Limits

The verifier cannot observe the exact moment hardware persisted bytes or a
quorum replied, independently authenticate producer timestamps, or prove that
every native request was recorded. It compares constrained client histories
and supplied observations. A common-mode omitted operation requires independent
wire capture to exclude. Endpoint snapshot hashes are logical SQL image hashes,
not hashes of Raft physical storage, full transaction state, or receipt payloads.
Receipt durability is tested through observed guarded retries, not inspection
of unseen cache entries. No inference about dynamic membership, power loss,
general SQL execution, multi-voter group commit or unexercised fault modes.

## Transcript format & adversarial replay

Each record occupies one JSON line, UTF-8, no duplicate keys. Accept plain or
gzip files. A run contains one `run` (voter_count 1/3/5), election barriers
(index, term, and leader for multi-voter), sequential `op` batches and a
`complete` record with total operations. Each op records the complete
credential-free SQL or query request, response, seq, batch, label, monotonic
start_ns/end_ns, outcome, and target voter for multi-voter. The only ambiguous
write permitted is the specifically documented staged minority attempt; count
it separately, not as success or rejection. Require its successful identical
retry after a quorum read and witnessed committed no-op at the displaced log
index. Each `frontier` links to an ordered snapshot op via seqof; compare the
last 32 committed uncompacted log labels and terms against replay. Check
single-voter `sample` engine hashes, version and cache-hit counts. The
runner-specific verifiers must independently check campaign structure, timings,
fault-control records, feature flags and provenance; this verifier does not
promote a partial but consistent schedule to a completed campaign.

`python3 -B oracle/negative.py PATH` first verifies the native run, then
replays deliberately altered records, each from a new copy of the input
stream. Each must fail the intended gate. No altered history is saved as
native output. The emitted control count includes shared tests on different
input files, not a count of unrelated scenarios.

## Archived G1: separate contract

Before running a new G1 crash experiment, reconcile the **archived** native
trace independently. Require (a) the reviewed run-input manifest, (b) the
exact documented schedule, (c) reconstructed guarded outcomes, FIFO slots,
normalized result and command hashes, canonical SQL image and snapshot
checksum, (d) all 16 recorded commitment/size comparisons, including physical
cut frontiers and interrupted replay boundaries, and (e) deliberate corruptions
of archived comparisons rejected by the semantic checks. This is offline
verification of commitments; it cannot reobserve disk, the process interruption,
or the absence of an early socket response. Do not count it as a new crash run.

Run `python3 -B oracle/archived_g1.py /path/to/repository`.
