# Phase IV requirement traceability

A verified step here is evidence for its stated scope, not production qualification. The full request is preserved in [phase4-specification.md](phase4-specification.md). Reported run IDs and test source are included.

| Chapter | Status | Implementation and evidence, or explicit gap |
|---|---|---|
| 1. Storage | Partial, independently checked | src/phase4_storage.rs uses a native byte Store, per-key write set and sync fences. Point OCC, latest persistent values, bounded volatile snapshots; explicit full-generation checkpoint. No full SQL replacement, persistent MVCC versions, B-link tree, page LSNs, or group commit. Log, four-size bench, migration tests and independent failure witness in evidence/phase4-*. |
| 2. PostgreSQL protocol | Partial, real clients tested | tools/phase4_pgwire.py executes statements through TITAN. TLS/SCRAM, protocol commands and types have documented boundaries in phase4-compatibility.md. Not a full PostgreSQL catalog, SQL dialect, or driver compatibility promise. |
| 3. App migration | Partial | Tests exercise generated e-commerce, ledger, subscription and event workflows with actual client/server code and a scoped PostgreSQL migration. Separate Phase III SQL-to-record migration verified after reopen. No general online migrations, universal DDL/ORM support, incremental replication, or atomic multi-table cutover. |
| 4. Concurrency | Partial, independently checked | Fenced embedded operations, overlapping snapshots, every touched key validated for writes; read-only serializes at begin. MVCC oracle, stress, conflict and error tests. No predicate/range validation, SSI, or general claims across the backend boundaries. |
| 5. Distributed transactions | Inherited narrow proof only | Earlier TITAN ledger used static separately replicated groups and a trusted coordinator. No new native global transaction protocol or arbitrary cross-shard/region SQL. |
| 6. Metadata | Not implemented | No globally replicated metadata/control authority, automatic shard placement or safe runtime Raft membership. |
| 7. Schema evolution | Not implemented | No online schema versioning/backfill, rolling schema change or zero-downtime arbitrary DDL. |
| 8. Multi-tenant cloud | Partial local exercise | Separate three-voter mTLS groups, roots, credentials, local admission, CPU affinity, usage observations, cold rotation and restore. Not a production service, hard memory/disk controls, host isolation or billing. |
| 9. Serverless | Not implemented | No autoscaling compute or independent storage/compute lifecycle. |
| 10. Distributed query | Not implemented | No remote query fragments, exchange, distributed planner or execution fabric. |
| 11. Compiler | Not implemented | Prior adaptive joins and streaming integer aggregation retained. No native compiler/JIT, WASM or generalized vector execution. |
| 12. GPU | Not implemented | No proof of GPU execution. |
| 13. Autonomous tuning | Not implemented | Measured bottlenecks do not constitute tuning policy or automated intervention. |
| 14. Correctness lab | Partial and independently checked | Separate point replay and history oracle, process and device-error cases, retained Raft and SQL tests, and mutations. Not a general whole-cluster serializability checker. |
| 15. Small-state exploration | Partial | Independent bounded point histories, targeted wrong-reference controls. Prior fixed-membership Raft state exploration is not arbitrary exhaustive protocol verification. |
| 16. Disaster recovery | Partial | Real failure/restart boundaries and captured offline backup restoration. No protection from internally coherent stale whole-image restoration without an external monotonic witness; no arbitrary WAL PITR or physical power-cut lab. |
| 17. Security | Partial defensive qualification | Native mutual TLS and scoped role protections, distinct certificate/token roots for tenants; bounded loopback gateway TLS and SCRAM. No hostile-host isolation or general security certification. |
| 18. Hyperscale laboratory | Partial | 10,000, 100,000, 1 million and 10 million rows in isolated experiments. The legacy SQL control and new record API use different executable semantics and hosts. No 100-million-row or large-connection claim. |
| 19. Continuous engineering | Partial | Local Git, source builds, scripts, reproducible witnesses, bundle manifest. No remote CI/CD deployment. |
| 20. Native workstation | Not implemented | Verified Phase IV uses the inherited web MONOLITH operator console; no new native desktop app. |
| 21. Cloud control center | Not implemented | Local console and separate trusted tenant proof do not constitute cloud software. |
| 22. Operation Extinction | Partial local drills only | Actual tenant restart/isolation/restore and native storage loss/recovery tests. No full combination of described distributed features, no geographical cluster and no unsupported feature simulated as real. |
| 23. Adversarial review | Partial, independent | Original implementation and independent reviewers separated; documented bounded evidence and unresolved assumptions. |
| 24. Delivery | Source and evidence for this pass | Report, archive, exact raw findings, compatibility matrix, agents, startup/stop and recovery procedures. No unimplemented products represented as delivered. |
| 25. Directive | Applied to this lab | Kept new foundations opt-in, verified separately before proposing larger changes. |
