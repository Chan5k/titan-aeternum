# Blackout | Bounded mixed failover diagnostic

Separate test lane. It cannot pass, amend or replace either strict steady-leader
five-voter trial or the one-hour soak. No changes to TITAN, native privileges, the
existing fault drill, or a review checkout.

## What this adds

The existing five-voter Stage 1 fault drill has 32 operations, 10 quorum reads,
1 staged ambiguous write superseded and later retried, 3 retained receipt
replays, and 40 independent logical image comparisons (8 barriers across five
voters). It verifies much more than a single redirect. It pauses ordinary load
at the leader cut and reopens the former leader before its post-election snapshot
and new effect. It does not show simultaneous reader/new guarded-writer progress
while the former leader remains stopped, or explicitly contrast a committed
write with a discarded client response against a superseded, unapplied write.

This lane executes three scoped paired rounds of quorum reads and unique guarded
writes before the planned termination. In each round both requests are sent
before either response is consumed, and the verifier checks timestamps plus each
read's exact rows at its acknowledged commit frontier. It then reserves two
dedicated rows that have no other writers:

1. The write to row 2 is committed on all five voters; its client intentionally
   does not read the response. A separate observer proves the effect. This does
   not claim the server or TCP layer never emitted bytes.
2. The old leader is isolated with the fixture's native link controls. The
   guarded write to row 3 is staged with no application bytes or EOF, but its
   commit/application frontier has not advanced. The fixture kills only its
   own old leader. The replacement's higher-term committed no-op must occupy
   exactly the staged index.
3. Before retry, an independent verifier requires the replacement's quorum read
   to show **row 2 present, row 3 absent**, and the expected canonical logical
   SQL image from all four surviving voters at the exact same frontier. It
   refuses to give a decision outside the original guard deadline. Only row 3
   is retried once, with the exact original SQL, parameters, and guard. A
   timeout or error from that retry fails the trial; there is no further retry.
4. Three new paired rounds must finish on the replacement with the old process
   still stopped, and all four survivors must match the independent ledger. The
   old voter then rejoins and all five must match. Only then can cleanup and
   the final terminal record occur.

This is a fixed, finite, application-specific witness, not a general retry
algorithm. For an arbitrary SQL statement, a read of ordinary business state may
not establish which request took effect. Do not copy this design into clients
without a durable application identity and a verified request-specific witness.
The verifier's per-voter comparison is independent SQLite replay and independent
canonical serialization against the API's observed SHA-256, not a raw dump of
engine files, proof of receipt-table identity, or a full durability audit.
No reads or writes are promised during the election interval; no throughput,
general availability, arbitrary linearizability, TLS, or power-loss claim.

## Reproduce

Unit-only controls (Windows or Linux, Python 3.11+):

    python -B test_verify.py -v

These controls are synthetic; their positive generated trace is not native
evidence. The independent canonical serializer has one separate cross-check
against the digest of the *preexisting* native redirect smoke, not against a run
of this driver.

Once the machine is idle and the operator explicitly wants a diagnostic, use
the existing pinned, unchanged release and clean source fixture on Linux/WSL2.
The driver takes a fresh output directory and refuses to reuse it. This starts
five short-lived local processes only; do not run it alongside timed or
sustained qualification.

    umask 077
    home=/home/matei/titan-ascension-blackout
    python3 -B live.py --source-root "$home/base" \
      --binary "$home/target/release/titan" \
      --out "$home/runs/failover-mixed-5-a1"
    python3 -B verify.py "$home/runs/failover-mixed-5-a1/events.jsonl"
    sha256sum "$home/runs/failover-mixed-5-a1/events.jsonl"

Pin the SHA independently when archiving and pass it to the verifier as
--expected-sha256. The trace omits tokens, ports, worker logs and host paths.
A missing or failed terminal record cannot pass. A verifier pass establishes
trace consistency, not attestation of where or whether native execution
occurred; retain genuine code/binary provenance and the original artifact.

## Native capture (after the one-hour run stopped)

The five-voter bounded loopback fixture exited cleanly. Leader 1 was stopped;
leader 3 committed a higher-term no-op at the superseded index. The test recorded
three overlapping read/write rounds before the cut and three with voter 1 still
down, 23 independent logical image comparisons, and final rows `[[1,41], [2,17],
[3,19]]` at index 13. The committed/discarded response had zero retries; the
superseded write had exactly one original-request retry after reconciliation.
The host may have concurrently compiled another test, so this is not used as
performance evidence or as a strict soak pass.

The separate `audit_native.py` replays exactly eight effects without importing
the driver or primary verifier and checks the raw JSON against a fixed payload
allowlist. It checked all 19 records. SHA-256 of the native capture:
`102c50b4b2b8b3551eacc5fc922c90e747b3349e0a7a9ae4f68837e75b09b5f7`.
