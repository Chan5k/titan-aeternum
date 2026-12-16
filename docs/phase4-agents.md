# Phase IV agent registry

Seven actual subagents used GPT-6.3 Astra, with Ultra selected at spawn. Six were active at once; the release reviewer joined after a storage worker finished. The root handled integration, separate Windows/WSL deployment, migration and scale tooling, local acceptance, release notes and archive. No invisible worker or twelve-way parallelism is counted.

| Agent ID | Assignment and delivered work |
|---|---|
| /root/p4_foundation | Independent legacy SQL profiler (10k to 10M) and cold process recovery controls. |
| /root/p4_storage | Embedded bounded point-MVCC store, its release regressions, and explicit durability/replay contract. |
| /root/p4_mvcc_review | Independent snapshot/serial-history, ring, byte corruption and real I/O failure checks; integrated Rust release suite. |
| /root/p4_pgwire | Local TLS/SCRAM PostgreSQL protocol bridge with explicit unsupported behavior and native wire lab. |
| /root/p4_pg_clients | Independent compiled, unmodified client probes and four generated app migration comparisons. |
| /root/p4_tenant | Independent project roots, admission policy, per-project cold credential rotation, crash recovery and historical backup fork lab. |
| /root/p4_release_review | Independent benchmark and migration reruns, tenant witness replay and final PostgreSQL scope review. |
