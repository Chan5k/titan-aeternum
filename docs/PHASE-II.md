# TITAN Phase II: verification and hardening

## Environments and delivery

The Windows baseline `D:\test elgpt - next project` was not edited, restarted, or used for fault injection. Phase II source and new Docker volumes started under `D:\TITAN Phase II` and Compose project `titan-phase2` (127.0.0.1:9511–9515). Source, not user data or secrets, was mirrored to a native Linux verification machine when host Docker control commands stalled. Native runs used private loopback, disposable processes and directories, and a synthetic dataset. They are not deployments to the original Windows cluster. The copied console uses port 3091, not the original 3090.

## What was disproved

- PostgreSQL differential testing exposed wrong signed-limit and aggregate behavior and several parser/SQL semantic differences. The same saved 5,316-statement PostgreSQL 16.15 oracle corpus could be replayed against the fixed engine. See `phase2-sql-audit.md`.
- Recovery had accepted an omitted receipt, two receipt IDs sharing the same log index, and a fresh visible-image head paired with a nonzero commit epoch. The recovery tests inject internally checksummed inconsistent metadata and require fail-closed behavior; valid epoch-zero and older stores remain covered.
- Compaction's original implementation could strand a follower ahead of the leader's match index. Seed **3394** failed the bounded recovery check even though the uncompacted suite and live happy-path demo passed. The pre-fix trace and full failure output are retained. The recovery window was not enlarged to hide the failure.
- The Phase I incident harness accepted some ambiguous timeouts too broadly. The independent Phase II verifier distinguishes a timeout from a definitive not-leader response and independently checks visible outcomes rather than assuming an error means an operation never executed.

## Read and write performance

**Protocol distinction:** Existing `sql` requests still replicate and durably apply an entry, and can request a durable receipt. Opt-in `query` (Python CLI `read`) is strictly SELECT/EXPLAIN outside a transaction, confirms the current-term leader with a fresh majority round, then reads a sufficiently applied committed image. No clock lease, stale-follower fallback, write permission, durable read receipt, or change to timestamp/transaction semantics is implied. Old clients are not silently migrated. Snapshot publication precedes acknowledgement; the engine restores the snapshot before applying a retained suffix.

The original Phase II Windows Docker baseline sustained about 14.7 one-client indexed reads/s on the tested 100,000 rows, p99 80.825 ms (`evidence/phase2-baseline-benchmark.json`). Do not attribute a Linux-vs-Windows delta solely to changes in the code. A matched **native Linux/ext4** 100,000-row run checks both paths with the same query sequence and workload. The leader records real rolling timing samples for Raft durable persistence, durable application, quorum wait and query execution; a rolling p99 is not an immutable per-run percentile. The former replicated read path did unnecessary disk work for read-only clients. The initial 4 ms batching timer was itself costly at low load; the final node starts the first pending round immediately and groups queued reads behind an in-flight round.

Whole-image serialization was separately measured. Chunk-addressed immutable images drastically reduce WAL bytes for small mutations while retaining old image recovery. The current SQL engine still uses in-memory structures, clone-on-write and canonical image serialization/hashing. It is not a storage system verified at arbitrary scale. Bulk rows/s is not read or transaction QPS.

## Feature boundaries

- **Tested:** fixed-membership Raft snapshots/compaction, lagging follower snapshot catch-up and restart, linearizable quorum read under the documented non-Byzantine Raft model, stricter startup consistency, PostgreSQL-overlap regressions, improved index plans and content-addressed image chunks.
- **Tested separately:** certificate-authenticated mTLS with pinned peer/role identities and restricted delegated SQL privileges. Default compatibility mode remains loopback plaintext; the copied browser console has not been validated as a TLS client. Static role tokens and table allowlists are not a full production identity lifecycle or general SQL grant model.
- **Narrow subsystem:** multi-group transaction/rebalancing work applies to a dedicated account-ledger gateway with serialized access and explicit test boundaries. It is not transparent SQL sharding, automatic distributed query planning, or online movement of Raft voters. See the separate sharding report.
- **Open:** joint-consensus voter changes, general automatic SQL sharding, independently operating concurrent cross-shard gateways, and production cluster provisioning. No claim of ten million persisted rows or guaranteed 10k client ops/s. Scope the release also by the actual evidence directory and final execution report.

## Reproduce

From the repository on a dedicated Linux machine with Cargo/Rust 1.100.1, Python and OpenSSL:

    cargo build --locked --release --bin titan
    PROPTEST_CASES=10000 PROPTEST_RNG_SEED=6300 cargo test --locked --release -- --include-ignored --nocapture
    mkdir -p .native-data
    TMPDIR="$PWD/.native-data" python3 -B tools/phase2_native.py --binary target/release/titan --records 100000 --ops 128
    TMPDIR="$PWD/.native-data" python3 -B tools/phase2_tls.py --binary target/release/titan
    python3 -B tools/phase2_pg_verify.py

The native demo requires free 127.0.0.1:9511–9515; it will refuse pre-existing listeners and terminates only its own child processes. Do not mix it with Phase II Docker on the same ports. Putting all test storage under `/tmp` on a tmpfs verifies process restart, **not device-backed sync cost**. Earlier tmpfs results are labeled separately. Docker recreation commands must only target the dedicated `titan-phase2` project, never a shared daemon restart.

### Windows launch after Docker responds

From the Windows Phase II folder, use `Run TITAN.cmd` to build the **hardening** image and launch only `titan-phase2`. It intentionally rebuilds instead of accidentally selecting the older Phase I-derived image that occupied the Phase II sandbox during the baseline measurement. The console is 3091. `docker compose -p titan-phase2 stop` stops that test cluster without deleting its volumes. The original TITAN app and its ports are independent.

### Observed results and how to interpret them

- **PostgreSQL:** seven directed mismatches in the same 5,316-statement corpus before; zero after. This is a fixed overlap corpus, not wholesale PostgreSQL compatibility.
- **Deterministic Raft:** two passes over the *same* 100,000 seeds, once without snapshots and once with snapshot/compaction enabled. The latter logged 739,046 compactions and 69,238 simulated snapshot installs. Seed 3394 converged at tick 173 after the fix, inside the unchanged 450-tick limit. A third, separate three-process proof exercised actual data transfer over multiple snapshot chunks.
- **Linux/ext4 chaos:** on the pinned `dcfc2845…` candidate, four clients completed 2,046 operations in 122.564 seconds. All 749 acknowledged transfers and 1,145 reads matched the recorded history after 16 randomized disturbances and a separate five-node restart. The later lock-drop change is covered by its own regression and the final full-suite/live-demonstration rerun; the 122-second trace is not relabeled as if it used that later binary.
- **Scale and write phase:** the local ext4 storage engine verified **one million** rows; that is not one million replicated rows. Peak process RSS was approximately 467 MiB. A linear 10M projection exceeds the configured per-node memory budget, excluding transport and further write-amplification costs. No 10M run was attempted. On the controlled local 100k case, one row update encoded 58,245 WAL bytes versus 3,345,580 bytes in the original implementation, but still does image processing; byte reduction is not latency reduction.
- **Sharded ledger:** ext4 test used nine real native voters in three groups, 48 distinct transfers (27 cross-shard in that workload), 57 receipts, nine coordinator cuts, two full nine-node restarts, and a tested logical bucket migration. A missing participant quorum blocked the trusted gateway; raw direct SQL or multiple uncoordinated gateways bypass the tested boundary.
- **Normal-close lock race:** the concurrent release run hit `WouldBlock` in two original storage tests. A deterministic shared-Linux-file-description test reproduced the failure mechanism. Normal Fence drop now explicitly unlocks while keeping the exclusion check and crash-closure behavior. The exact original process scheduling interleaving was not traced. No retry loop or test serialization hides the race.

### Final release rerun

After the writer-lock fix, 94 release tests passed concurrently (including both 100,000-seed campaigns), and the native Linux/ext4 five-node demonstration revalidated all 100,000 ledger rows and 33 acknowledged probe writes after restart. See `evidence/phase2-final-summary.json`, `evidence/phase2-native-release-tests.txt`, and `evidence/phase2-native-demonstration-final.txt`. In the final matched run, 8-worker checked indexed reads went from **164.0 to 4,170.7 requests/s** and p99 from **56.390 ms to 7.193 ms** using explicit quorum reads instead of the logged receipt path. These are short local measurements of two different read contracts, not 10k client ops/s or a cross-machine performance claim.
