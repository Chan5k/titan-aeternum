# Synthetic worker queue: shadow import and rejected handoff

**PostgreSQL remained authoritative throughout. This is a staged, rejected trial on a generated queue, not a cutover or a production rollback.** There is no route/endpoint configuration switch in the program, no external application client, no real worker data or credentials, and no existing database input.

## Reproduce

From the repository root in WSL/Linux (Python 3.11+ and local Docker):

```sh
python3 -B tests/convergence/test_queue_handoff_fixture.py -v
python3 -B tools/convergence/queue_handoff_fixture.py --binary /absolute/path/to/qualified/titan
```

On WSL/Docker Desktop pass `--docker /absolute/path/to/docker.exe` if needed. The script refuses remote Docker contexts or inherited Docker endpoint overrides, never pulls an image, and accepts no connection string or existing data directory. It uses immutable PostgreSQL image ID `sha256:75f5a96988cdf694a215073c3e9c001b706b371e2f94df3967f2efdec2787f6b`, actual PostgreSQL **16.15**, and exact Linux TITAN executable SHA-256 `9745c604747e3bb91e1baadd085a3c1b5b6954a0eb911336da7950d54d01044d`. The PG source is network-disabled, with no host mounts or published ports; its only writer test login is fixture-local Unix socket trust. The one-voter TITAN uses an owned WSL loopback listener, fresh private tokens and an empty disposable directory. Only the harness connects.

The fixture uses 6 generated jobs and exactly five columns, `id BIGINT PRIMARY KEY, state TEXT NOT NULL, owner TEXT NULL, epoch BIGINT NOT NULL, fence TEXT NULL`; no actual Bastion schema, nullable value coercion, user or worker identifiers, UUID, time semantics, or receipts. This status/owner/epoch/fence vocabulary is a subset of the separately proposed queue workflow and **does not** satisfy its full acceptance contract. PostgreSQL sends exact integer text for extraction, TITAN native parameters/readback use true signed 64-bit JSON integers, and an above-IEEE-53-bit identity is included. Canonical verification distinguishes SQL NULL from empty text.

## Observed result

1. **Authoritative source recorded and test role paused.** The harness created one generated writer role, verified the actual identity from its own connection and checked UPDATE permission. It read actual PostgreSQL schema + sorted rows in a read-only repeatable-read transaction and ran the exact static gate. It revoked UPDATE from that role; a subsequent attempted UPDATE got actual SQLSTATE **42501**. Before any target mutation, a repeatable-read recheck showed identical schema and every source row while that role was paused. This is a single fixture role, **not** a production write fence: no other application workers, long transactions, admin bypasses, service credentials, or external effects were in scope.
2. **Real shadow.** On a newly elected empty native single voter, executed CREATE TABLE and 6 typed bound INSERTs. A native quorum read at index **8**, paired with the actual Engine catalog at the same applied index, matched all PostgreSQL rows exactly and gave the same manifest.
3. **Disposable trial only.** The isolated serial SQL performed a conditional claim of job 41, deliberately replaced job 31's known owner/epoch/fence, and tested completion from its stale former holder. The stale attempt's predicate affected **zero** rows at index **11**; correct replacement completion and job 41 completion each affected one row. Four generated row transitions changed only those two jobs. The trial was visibly divergent and remained exact after owned process SIGKILL and a cold election at term **2** / index **14**. These are native SQL replies to the test harness, **not** accepted user/application writes. The replacement is an explicit test operation, not a TTL clock/reclaim claim.
4. **Promotion denied.** The destination no longer matched the authoritative frozen snapshot after the deliberate trial, and this fixture has no promotion authorization or real operational capability closure, even if the digests had still matched. No application write was routed or acknowledged there. Verified/closed the disposable trial process; no trial data was replayed into the source.
5. **Source test role restored unchanged.** Rechecked exact source schema and rows while paused, then regranted UPDATE to that same test role. Its independent provisional edit inside a PostgreSQL transaction succeeded and was explicitly rolled back. A subsequently independent snapshot again matched the starting PostgreSQL rows, types, order and digest. Evidence authorizer remains PostgreSQL from start to finish.

| Observation | Canonical row SHA-256 |
| --- | --- |
| Starting PG, paused PG, native shadow at index 8, final PG | `e27d247a9fd39e101229c39b6a19c8f3766d96974b97e3b3cde77ab562a24268` |
| Deliberately divergent isolated native trial, before and after cold reopen | `a98941b57971b109d31b1d0fc38a34ce38dbea6b6fc2765aee08a68487a8d69d` |

The [archived native summary](QUEUE-HANDOFF-EVIDENCE.json) records the final run's exact counters and digests, including the post-revocation/pre-shadow source read. SHA-256 of archive bytes: `8f3213caf7eda15f462c51ca9404833e5466e9980a9ad5a5a29ab044b2472146`. The final strengthened replay and an earlier scoped rehearsal both passed. Eleven focused offline tests and all 99 Convergence Python tests passed.

## Still unqualified

No SKIP LOCKED equivalent, contention, fairness, timeouts, clock/TTL, PostgreSQL dialect/driver equivalence, leases across actual workers, durable completion receipts or atomic external side effects. One native voter, not distributed consensus/recovery. The process kill was after all trial replies; no hardware power-loss, split-authority, controller-resume or ambiguous-write safety was exercised. The source regrant is only a restoration from an unpromoted test; **discarding acknowledged live target writes is not a safe production rollback**. Any future cutover must separately prove exclusive authority, full capability and data closure, safe client migration, and independently verified reverse transfer/rollback of every accepted post-cutover mutation before restoring a previous authoritative system.
