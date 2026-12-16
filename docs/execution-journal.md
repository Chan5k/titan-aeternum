# TITAN execution journal

## Design and integration

- Inspected the Windows machine and used its existing Linux Docker Desktop engine rather than installing Rust system-wide. Compiled with the official Rust 1.100.1 container. Six GPT-6.3 Astra Ultra implementation lanes split storage, SQL, transactions, consensus, TCP runtime, and console. Subsequent independent agents reviewed evidence, benchmark results, SDK behavior and cluster resources.
- Agreed on the storage batch, serialized SQL image, ordered apply, authenticated TCP envelope and stable Raft state before integration. Docker nodes use persistent named volumes and host-side loopback-only ports. The root coordinator did the shared workspace, cluster deployment and independent integration workload.
- An early shared Cargo target reused artifacts from an isolated module crate. Re-ran against a separate, clean integrated target and used Docker image builds as the release gate. An early console smoke caught a missing browser resource; the final browser run was tracked separately from engine release tests.
- Configured bounded packet sizes/quotas, credential separation, checksum verification, recovery-time index validation, deterministic replay and reproducible test artifacts. Retained a single-group architecture; the five full replicas are not shards.

## Executed on the actual local cluster

- Preliminary: `evidence/demo-6e32fc52.jsonl` loads 100,000 rows, executes aggregate/join and verifies account balances without faults. `evidence/demo-3e2a42e0.jsonl` is the smaller live fault rehearsal.
- Final: `evidence/demo-117032cc.jsonl` loads a separate 100,000-row ledger in 1,000-row statements, re-elects after a live leader kill, isolates a two-node minority and confirms no conflicting acknowledgment, then kills and restarts all five containers with an open transaction. Exactly 33 acknowledged probe writes and all 100,000 expected ledger rows were verified after restart; the uncommitted sentinel was absent, and the total balance remained 200,000. The recovery path validates committed SQL index structures. The final trace records a replica data SHA-256 and a consistent committed/applied index across all five.
- Release tests: `evidence/rust-release-tests.txt` records 59 passing Rust tests, including 10,000 seeded Raft schedules, 8,192 Raft message mutations, seeded protocol/parser input tests, and storage/transaction recovery checks. `evidence/raft-seed-90.json` is a successful reproducible simulation trace, not a fictional failing history.
- SQL oracle: `evidence/differential.json` records 43 comparisons with an independent SQLite test instance. No live node uses it for persistence or execution.
- Benchmark: `evidence/benchmark.json` records the final post-recovery 100,000-row indexed-read runs. Release replication and durable-apply costs remained enabled. Batched ingest records/sec is not client requests/sec.

- Console: strict TypeScript and the Next.js production build passed. Four broker tests and the live Chromium run passed across all eight views, including Monaco SQL and EXPLAIN, a follower checkpoint, a restored follower-to-follower partition, replay controls, and a 390px mobile test. Captures are under console/screenshots/.
- Resource check: four post-load samples recorded the five allowlisted containers, with 844.1–844.6 MiB combined memory and stable PID/thread counts. This short observation is not a long-run leak test. The offline evidence verifier validated all recorded demo/benchmark links and rejected 14 malformed controls.

## Follow-on risks

The benchmark did not meet the latency or client throughput stretch targets. The current log retains history and a single SQL write can serialize a full database image. Cross-shard operations, joint consensus, Raft snapshot installation/compaction, and production transport/security controls remain outstanding. See the requirements matrix and security review.