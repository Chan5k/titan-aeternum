# Phase II | A bounded multi-Raft ledger

**Scope.** This is an extra working service layer on the real TITAN binary. It does not silently change the original one-group SQL server, console or SDK. It implements a closed set of integer-cent account operations. It does not shard arbitrary SQL or change a Raft group's voters.

## Why the first demonstration was insufficient

- The original deployment provisions one voter set. Its leader replicates the same catalog and every row to all replicas. Five copies are not five shards.
- The original transfers debit and credit the same table inside one local transaction. Checking their sum is inadequate: duplicate payments, opposite errors that cancel, stale reads and missing acknowledgments can all conserve the sum.
- A transaction session with a finite log-index lease cannot stand in for a prepared participant; it can expire while a decision is unavailable. The transport's rolling deduplication cache cannot stand in for an indefinitely retryable logical receipt.
- Comparing data digests is a useful convergence observation, not a proof of a linearizable read. This layer uses actual leader SQL for every application observation; status is sampled solely for the test witness.

## Topology and trust boundary

A private catalog group plus two independent data groups, east and west, each have three real TITAN voters. Each voter has a separate data directory, journal, replicated state machine and listener. Each group has separate random client and peer credentials. The native runner confines them to loopback; the optional Docker runner defines separate private networks with no published ports. The service interface is JSON lines on stdin/stdout or the trusted `Ledger` object, not free-form SQL. Clients never receive the SQL credentials. The test harness itself deliberately has administrator privileges to inspect half-installed physical states and deliver delayed writes.

**All readers and writers must use this interface on a trusted single host and the same POSIX lock file.** The supervisor and OS administrator are trusted. A privileged reader of the physical groups can see partial installation. A privileged writer, alternate router without the same lock, hostile host, directory rollback or lost quorum disk majority is outside this guarantee. There is no distributed fencing service for mutually distrustful hosts. This deployment does not enable TLS on internal sockets.

## Protocol

1. Offline bootstrap on an empty cluster creates the catalog and both account tables. Each account goes to `slot = id % 8`; slots initially alternate between east and west. The directory is published only after initialization. An interrupted bootstrap must be discarded and retried on empty storage, never reseeded over a live ledger.
2. Each API call takes one exclusive file lock. It advances the catalog epoch to fence stale placement updates, reads the committed directory, then resolves **every** unfinished transfer before serving the caller. A transfer reserves the next ticket number before the pending scan. A late intent must be observed by recovery or collide with the next insertion on the same primary key.
3. Validate two existing distinct accounts and a positive, funded, non-overflowing amount. Log one PREPARING receipt with the exact request identity, balances and amount in the catalog group. A repeated key with different values is rejected. Final receipts survive transport tag eviction. Pre-validation failures do not consume a key.
4. Conditional updates store `held`, a monotonic `fence`, and the staged balance in each participant's replicated account row. The committed balance is not changed yet. Read back both reservations. Only then may the catalog select COMMIT. If the coordinator disappears before a decision, the next caller proposes ABORT. Both transition from PREPARING by conditional update; read the actual winner, never assume that a lost reply means rollback.
5. Completion is idempotent. COMMIT installs staged funds only for the matching fence and holder. ABORT clears matching reservations and fences even an unprepared leg against a delayed prepare. Verify both rows before finalizing COMMITTED or ABORTED. Crashing after installing just one side leaves a durable obligation to finish the other. The next reader must complete it or return an error; no best-effort partial result is allowed. Uncertain callers retry the identical logical request key and payload.
6. Serialization argument: for in-scope clients, all visible state changes and reads occur within the same process-shared gate. The decision orders a committed transfer, and a later read cannot pass the gate until that decision's effects are installed. The protocol is **blocking**: one unavailable participant can prevent reads even on a healthy shard. It prioritizes safety over throughput. This argument assumes TITAN itself preserves committed prefixes, durable local apply, constraint enforcement and correct SQL. A finite test run does not prove those assumptions.

A snapshot queries both data groups in parallel, filters by active slot generations and rejects misplaced or reserved rows. Totals push COUNT and SUM to each physical group before combining the partial results. The ledger contains a fixed set of accounts and bounds their combined balances to signed 64-bit range.

## Online logical placement changes

`move(slot, destination)` captures one slot, copies into an invisible unique generation **outside** the global gate, then re-enters the gate and verifies the active route, exact source rows including fences, and complete copy. A concurrent transfer to that slot makes the move reject rather than silently overwrite the transfer. Publication is one catalog compare-and-set against the previous generation and current epoch. A delayed packet from an earlier gate cannot publish after another API call. An interrupted copy is hidden; after publication readers follow only the new generation. Prior and orphan generations are retained, so storage usage grows. This is optimistic logical bucket movement with automatic routing, not automatic hotspot management or Raft replica replacement. The cutover rechecks an entire slot under the gate; it is not a zero-stall design.

## Reproduce

Use Python 3.10+ and a Linux release build. The native launcher uses a temporary private directory per run. It copies and hashes the executable once, generates independent credentials, and controls only processes it spawned. Use a fresh base or wait for TCP TIME_WAIT between back-to-back runs. Specify an ext4 TMPDIR so process recovery is not measured on tmpfs.

```bash
cargo build --release --locked --bin titan
mkdir -p .native-data evidence
TMPDIR="$PWD/.native-data" python3 -B tools/phase2_shards_witness.py \
  --transfers 48 --seed 73129 --base 19600 \
  > evidence/my-shards.jsonl 2> evidence/my-shards-pids.json
python3 -B tools/phase2_shards_verify.py evidence/my-shards.jsonl
```

The optional Linux PID witness uses `findmnt`, /proc, and a CPython audit hook attached only to the launcher. It checks private executable path and direct parent at signal time. Without that tooling, use `tools/phase2_shards_native.py` instead. For interactive inspection:

```bash
TMPDIR="$PWD/.native-data" python3 -B tools/phase2_shards_native.py --base 19640 --interactive
["placement"]
["transfer","my-1",2,1,400]
["receipt","my-1"]
["move",1,0]
["balance",1]
["totals"]
```

End stdin to remove the lab. For Docker Desktop with local images, `python tools/phase2_shards_cluster.py --image titan-phase2:dev --transfers 48` is an alternative launcher, **not verified here**. The Windows Docker engine stalled on image inspection and the check was canceled before any test containers were requested.

## Evidence and how to falsify it

The live test starts 16 accounts across eight slots. It SIGKILLs a real coordinator at intent, first prepare, second prepare, durable decision, first installation and second installation. The parent records physical balances, reservations and fences before invoking the logical API again. It forces delayed reservation and intent SQL writes, checks idempotent retries and key conflicts, kills two movers around publication, and races a transfer with a live copy. Six caller threads issue overlapping transfers, duplicates and two-shard balance scans. The test finally kills a ninth coordinator after one post-decision installation, kills all nine database processes, restarts without a west majority, verifies an east read refuses the partial result, restores the missing quorum and repeats a full cluster restart.

The offline verifier does not import the router. It replays the seeded request multiset, validates logical receipts, compares every account with an independent serial witness, checks invocation/response ordering and snapshot prefixes, verifies group convergence and tests eight deliberately damaged transcript copies. This checks internal consistency of captured evidence, not provenance against an adversary who can fabricate an entire transcript. Recorder SHA-256 values bind a run to its launcher, test and router files; line-ending edits change those hashes.

**Selected run: native Linux ext4, SHA-256 `dcfc2845472ba94868f9d7aebf250a5032f997d9b91a4cd9fc5e3555b7c11017`.** See [transcript](../evidence/phase2-shards-ext4.jsonl), [PID witness](../evidence/phase2-shards-pids.json), and [verification](../evidence/phase2-shards-verification.json). The concurrent section issued 72 calls: 48 distinct transfers (27 cross-shard), 12 duplicate attempts, 12 balance scans. It took 8.394 seconds including the reads and retries. All 57 receipts including fault controls matched (53 committed, 4 aborted). All observed balance vectors admitted a serial prefix and the final total was 1,601,768 cents. A read refused to return incomplete state while west was missing quorum (12.263 seconds). The launcher recorded three sets of nine direct-child SIGKILLs: two restart cycles and one final teardown, **not** three recoveries. Nine additional coordinator self-kills were checked separately. All eight tamper controls were rejected. The interactive smoke also returned the expected balances after moving slot 1. An earlier immediate interactive launch failed at bind due to a port conflict; the alternate base shown above succeeded.

To check the supplied run without Docker, Rust or a live server, execute `python3 -B tools/phase2_shards_verify.py evidence/phase2-shards-ext4.jsonl`. Its transcript SHA-256 is `c56b2764366ca44d1505c9e709b357c5f8657d3812e3fcc156428147ec6419e9`.

Two development runs used **tmpfs and different binaries**, not evidence of physical persistence or selected-build speed: [32 distinct attempts](../evidence/phase2-shards.jsonl) and [160 distinct attempts](../evidence/phase2-shards-160.jsonl). Both passed the offline verifier. Do not combine them into one workload.

Durability boundary: the Rust journal and storage write paths use file syncs, including the WAL commit fence; the launchers never switch them off. These are process crashes on one host. Neither ext4 nor fsync proves physical media or host power-loss behavior. No logical throughput number here is a general SQL benchmark.

## Deliberately unresolved

General SQL partition planning, multi-statement transactions across arbitrary tables, independent multi-host coordinators, proactive nonblocking recovery, automatic hot-slot splitting, schema migration, stale-copy garbage collection and actual voter rebalancing are not implemented by this lab. Safe voter replacement additionally requires durable configuration epochs, learner catch-up, a transition requiring both old and new majorities (or an equivalent proven protocol), persistence of membership across snapshot/install and restart, and stale-leader fencing. Routing a slot between two fixed groups cannot substitute for that protocol.

