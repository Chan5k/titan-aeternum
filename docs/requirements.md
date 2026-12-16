# TITAN | Requirements and verification matrix

**Scope: 16 December 2026, Windows + Docker Desktop, one host.** Five full replicas of **one** SQL database. The tested path is real. It is not a sharded database, a production service, or a full pass of the 20-step challenge.

- **V** = Implemented and verified for the stated scope.
- **I** = Implemented but incompletely verified.
- **P** = Partially implemented; named parts are absent or weaker.
- **N** = Not implemented. For targets this means not attained or not demonstrated, not an extrapolation.

Paths are relative to the project root. Requirements sharing a verdict and evidence are grouped. An isolated unit, simulated failure, live operation and full product guarantee are different claims. An observed success establishes only that run.

## Evidence key

| ID | Reproducible evidence |
|---|---|
| R | [Release test output](../evidence/rust-release-tests.txt) and [independent offline build and test output](../evidence/independent-report.md): 59 passed in each run, 0 ignored. Test source paths and distinguishing names below. |
| D | [Live demonstration 117032cc](../evidence/demo-117032cc.jsonl) from [tools/demo.py](../tools/demo.py) with 100,000 rows, batch 1,000, two writers × 16 inserts, chaos enabled. The earlier smaller and bulk-only runs are not substituted for this run. |
| W | [Independent witness](../evidence/independent-report.md), [tools/verify_readonly.py](../tools/verify_readonly.py). Five status replies after restart and benchmark; eight negative controls on copies, not on live peers. |
| Q | [SQL differential output](../evidence/differential.json), [tools/differential.py](../tools/differential.py): 43 compared queries; SQLite exists only in this test oracle. |
| S | [Seed 90 trace](../evidence/raft-seed-90.json), [src/raft/tests.rs](../src/raft/tests.rs), [simulation](../src/raft/simulation.rs), R. 10,000 schedules, seeds 0–9,999, same transition logic as the real nodes. |
| C | [Browser test](../console/tests/smoke.mjs), [captures](../console/screenshots/), [broker tests](../console/tests/broker.test.mjs). See each named image below; captures do not certify every interaction. |
| B | [Five-node measurements](../evidence/benchmark.json), [performance notes](performance.md), [resource observations](../evidence/resources.json), tools/benchmark.py; R includes tests/tx_amplification.rs for **local** image/WAL cost. |
| J | [Execution journal](execution-journal.md), [architecture](architecture.md), [protocol](protocol.md), [transactions](transactions.md), [Raft](raft.md), [security](security.md). |

## 1–2, 14 and 18 · engineering and architecture

| Status | Requirement | Implementation, evidence, boundary |
|---|---|---|
| V | Own storage, SQL, consensus and replication; real implementation, no delegated DB, query or Raft engine | Cargo.toml, Cargo.lock, src/{storage,sql,tx,raft,node}.rs; inspect dependencies, R, Q, D. Generic Rust runtime, serialization, hashing and testing crates. |
| V | Rust/Tokio, custom TCP, Docker, Python verification, Next.js/TypeScript, WebSocket telemetry | src/main.rs, src/node/transport.rs, src/protocol.rs, Dockerfile, compose.yaml, tools/, console/{server,broker}.mjs, console/app; R, D, C, W. |
| V | Testable persistence/WAL/cache, SQL/planning/optimization/execution, transaction, consensus/simulation, transport/access control, fault/monitoring, SDK and console interfaces | Module map in J; R, Q, S, D, C and W exercise those seams. Sharding absent; authentication and client limitations below. |
| P | Dependency graph, prior shared contracts, errors, formats and invariants; execution journal and continuous integration | docs/architecture.md documents the dependency chain, not a fully enumerated graph. J, R, D. Some SQL errors remain strings under SQL_ERROR; no uniform typed taxonomy throughout. |
| P | Parallel specialties, file isolation, integration before delivery and independent attempts to disprove claims | J documents actual lanes; individual specialties share owners. Shared workspace, not twelve independent worktrees. R rerun in a separate target; W checked missing-digest false pass, mismatches and acknowledgment IDs. No assertion about unobserved edit history. |
| I | Preserve unrelated work, no faked outcomes, no empty replacements or weakened tests; build, run, debug and disclose limitations | R, D, Q, W, source review and J demonstrate actual work. Cannot certify all prior revisions or unrelated filesystem history. Missing scope enumerated here. |

## 3 · storage

| Status | Requirement | Implementation, evidence, boundary |
|---|---|---|
| V | Fixed-size slotted disk pages, binary keys/records, overflow values, checksums, versioned persistent metadata | src/storage.rs, src/storage/{pages,wal}.rs. R: tests/storage.rs binary_keys, multi_page_values, committed_wal_loss. 4,096-byte snapshot pages, framed WAL and sequence watermark. |
| V | B+ tree splits, merges, ordered ranges; randomized independent reference | src/storage/index.rs, R: tests/storage.rs check_100k_splits_merges, random_batches (120 × 100 against BTreeMap). Resident index reconstructed from records, not a disk-resident internal-node tree. |
| V | Configurable CLOCK eviction, concurrent page readers | src/storage/pages.rs + Store::open_with_cache, R: multi_page_values_maximum_key_and_concurrent_clock_eviction. Clean frames bounded; exclusive writer. |
| P | Page allocation/deallocation, dirty-page tracking, reclamation | src/storage.rs checkpoint and dirty-record set; pages.rs packs a fresh generation, discarding old pages at publication. No mutable dirty-frame eviction or general page freelist. R: splits/merges + interrupted_checkpoint. |
| V | Durable batched WAL, checked recovery, checkpoints, abrupt process exit, interrupted publication, torn and truncated writes, corruption tests | src/storage/{wal,pages}.rs and src/storage.rs. R: tests/storage.rs process_exit, committed_wal_loss, torn_unacknowledged, interrupted_checkpoint, stale_wal_prefix. D: kill/restart; not arbitrary hardware or coordinated rollback. |
| P | Background maintenance | src/node.rs schedules staggered checkpoint thresholds; synchronous checkpoint work can stall its actor. No autonomous incremental vacuum/compactor. |
| I | Reject damaged data rather than silently accepting it | R corruption tests and recovery-time SQL catalog audit in src/sql.rs, src/tx.rs. Finite CRC and byte-cut coverage, not a universal detector. |

## 4 · SQL compiler, optimizer and execution

| Status | Requirement | Implementation, evidence, boundary |
|---|---|---|
| V | Lexer, parser, AST, logical binding, physical access/join planning and execution | src/sql.rs, src/sql/{parse,query,eval}.rs; tests/sql.rs operator_measurements, input_and_resource_boundaries, parser_fuzz_seeded; R, Q. Planning and execution share code, not a separate reusable optimizer service. |
| V | CREATE/DROP TABLE, ALTER ADD/DROP COLUMN, INSERT/UPDATE/DELETE, parameterized statements and transactions | src/sql.rs, src/sql/parse.rs, src/tx.rs. R: rollback_violations_and_reopen, statement_and_transaction_atomicity, Q, D. No broad ALTER grammar. |
| V | SELECT, WHERE, ORDER BY, GROUP BY, HAVING, LIMIT/OFFSET, INNER/LEFT JOIN, aggregates | src/sql/{query,eval}.rs, R: aggregate_left_join_and_having, ctes_and_subqueries, operator_measurements; Q, D. |
| V | Single-column primary, unique and foreign keys, NULL semantics; nonrecursive CTEs and uncorrelated subqueries | src/sql.rs + src/sql/{parse,query,eval}.rs, R: rollback_violations_and_reopen, ctes_and_subqueries, catalog_audit; Q. No claim for composite constraints, correlated subqueries or recursive CTEs. |
| V | Sequential, point and range index scans; nested-loop, hash and presorted sort-merge joins; hash aggregation; external sorting | src/sql/{query,sort}.rs, R: operator_measurements, stable_ordering_external_and_aliases, spill_roundtrip_stable_and_checksummed. Bounded sort runs, materialized results; no proof for arbitrary query spill in the container. |
| V | Predicate pushdown, projection pruning, greedy join reordering, index selection, estimated costs | src/sql/query.rs, R: three_table_reorder_preserves_logical_columns_and_nulls, operator_measurements; D indexed-plan. Restricted to supported safe shapes; no exhaustive global search. |
| P | Table statistics, cardinality/selectivity models and cost-based optimization | src/sql/query.rs uses row counts and heuristic selectivity/costs, not maintained distribution or correlation statistics. R checks plans, not estimate calibration. |
| V | EXPLAIN / EXPLAIN ANALYZE for SELECT, operator timings, counts, interactive plan graph | src/sql/query.rs, console/app/workspace.tsx, R: operator_measurements, D indexed-plan, C sql-plan.png. Execution observations are local to the node; estimates are not timings. |

## 5 · transactions

| Status | Requirement | Implementation, evidence, boundary |
|---|---|---|
| V | Snapshot MVCC, logical version ordering, conflict detection, serializable isolation in a single group | src/tx.rs; R: src/tx/tests.rs dirty_nonrepeatable_and_phantom_reads, lost_update, write_skew, concurrent_writers; D. Whole-database optimistic validation rejects even disjoint stale writers. |
| V | Rollback, savepoints, transaction cancellation, deterministic expiry, version GC and retry handling | src/tx.rs; R: savepoints_recover, statement_and_transaction_atomicity, deterministic_expiry, tag_eviction, idempotent_receipts, lost_update. CANCEL is rollback, not mid-query interrupt. Expiry uses log entries; 128 recent tagged receipts; whole transaction retry after serialization failure. |
| N | Lock-wait deadlock detection | Not applicable to this non-waiting conflict protocol. No wait graph or lock-manager implementation. |
| V | Atomic recovery through interrupted commit and failed statements | src/tx.rs over src/storage.rs, R: replay_after_crash_before_commit_fence, recovery_rejects_a_checksummed_image_with_a_bad_primary_mapping. D kills an open transaction, not a precisely forced fsync boundary. |
| V | Bounded serializability history verifier, counterexamples and negative controls | src/tx/history.rs; R: write_skew_disjoint_keys_and_serial_history, history_oracle_distinguishes_strict_order_budget_abort_and_ranges, seeded_five_client_sql_histories (256 schedules). Register/range observations, up to 32 transactions and bounded search; exhaustion is inconclusive, not success. |
| I | ACID as a general product guarantee | Tested single-group operations above and J depend on durable flush, deterministic execution, honest replicas and resource availability. No exhaustive proof over all SQL histories or physical faults. |
## 6–9 · distributed execution and fault testing

| Status | Requirement | Implementation, evidence, boundary |
|---|---|---|
| V | Own Raft core, randomized timers, votes/terms persisted, RequestVote, AppendEntries, heartbeats, majority commit, conflict repair, failover and lagging voter recovery | src/raft.rs, src/node/{durable,transport}.rs, R: src/raft/tests.rs duplicate_votes, rejects_stale_history, delayed_heartbeat, old_term_quorum, reboot_of_lagging_replica; S, D, W. Five independent processes, real TCP, one failure domain. |
| V | One leader per term, preserved committed prefix, ordered application, minority and stale-leader fencing, survival of acknowledged writes | S checks bounded schedules, R src/node/tests.rs replay_only_the_missing_committed_suffix, D and W independently compare restart results. Observed under the documented crash model, not a proof over all executions. |
| N | InstallSnapshot, Raft log compaction, safe membership changes, node addition/removal and online replica rebalancing | docs/raft.md. AppendEntries catch-up retains full logs. WAL checkpointing is **not** Raft compaction. |
| V | Single-group consistent SQL reads and replicated catalog | src/node.rs, src/node/durable.rs, src/tx.rs, D, Q, W. Reads traverse Raft; status is not a linearizable read. |
| P | Configurable replication factor, replica discovery, distributed metadata | compose.yaml, src/main.rs, tools/titan_client.py: fixed five peers, leader hints and replicated SQL metadata only. |
| N | Horizontal partitioning, shard routing/placement/migration, scatter-gather, cross-shard queries, distributed aggregates, cross-shard transactions, durable 2PC, interrupted distributed-commit recovery, coordinator failure tests and guarantees | No shards, coordinator or multi-group protocol. No nonblocking claim. |
| V | Deterministic virtual time, clock skew and timers; variable latency, ordering, duplication, loss, asymmetric partitions, overlapping proposals, crashes/restarts and simulated failed durable writes | src/raft/simulation.rs, S, R: raft_ten_thousand. Simulates shared Raft core, not full SQL/filesystem. |
| V | Seed replay, event inspection, appropriate linearizability checks | examples/raft_sim.rs, src/raft/simulation/register.rs, R and S. Seed 90: 2,298 events. 44,488 Get + 49,833 Put completions across schedules, unique-write register only. |
| P | Minimize and preserve actual failing histories | src/raft/simulation.rs, R: minimizer_keeps_only_the_causal_fault_families. Synthetic negative predicate; removes fault families, not minimal events. No failing seed observed; S is a passing trace. |
| V | Kill/restart leader under writes, disconnect peers, isolate a minority, interrupt replication, restart entire cluster with transaction open; isolated to TITAN | tools/demo.py, src/node/transport.rs; D, W. Application RPC filtering, no host network changes. |
| I | Directional partition, delay, packet loss on live TCP | src/protocol.rs + src/node/transport.rs. S verifies simulated variants; D proves bidirectional filter, not every live combination. |
| N | Live disk failure, storage exhaustion and cross-shard commit interruption | Disposable storage tests and simulated failed writes are not live volume faults. |
| P | Continuous randomized reads/writes through every failure, independent history, exact-once, convergence, index/isolation/corruption and recovery checks after each experiment | D records a deterministic concurrent write subset with fsync, checks after recovery; W and R add negative controls. Not all operations journaled; not continuous mixed traffic, not a full post-fault audit per experiment. |

## 10–12 · controls, administration and clients

| Status | Requirement | Implementation, evidence, boundary |
|---|---|---|
| V | Token authentication, role separation, parameter binding, request limits, local-only defaults | src/protocol.rs, src/main.rs, compose.yaml, src/sql.rs; R: separate_privileges, framing, real_tcp_fencing_permissions, input_and_resource_boundaries, listeners_and_membership. No public host binding. |
| P | User authentication/RBAC, config management, sessions, audit, quotas | tools/configure.py, src/node.rs, compose.yaml, docs/security.md: shared admin/peer credentials, optional reader; events and transaction leases, not expiring login sessions or durable user audit. Limited queues/frames/container resources, no per-user quota. |
| I | Rate limiting | src/node/transport.rs, docs/security.md. Fixed node-wide window, no verified saturation behavior. |
| N | Password storage/hashing, database/table grants, TLS, true query execution deadline | Socket/proposal timeouts are not execution cancellation. |
| V | SQL and network malformed-input testing | tests/sql.rs parser_fuzz_seeded (10,000), src/protocol.rs decoder property, src/raft/tests.rs RPC mutation (8,192), R. Finite, not exhaustive. |
| P | Binary decoder fuzzing, comprehensive malformed-input guarantees, security review/remediation | tests/storage.rs structured corruption/truncation, R, docs/security.md. No exhaustive decoder campaign or independent security certification. |
| V | Graphite responsive console, topology, leader/follower, peer links and lag | console/app/{page,inspect,ui}.tsx, theme.css and console/server.mjs, C cluster.png, mobile.png at 390px. Replica display, not shard placement. |
| I | Visual polish, motion and every control functioning | C covers eight views, not every state, accessibility or device. |
| V | Monaco, query history, results, metrics, plan interaction | console/app/workspace.tsx, C sql.png and sql-plan.png; actual SELECT and Explain. |
| I | Catalog autocomplete | console/app/workspace.tsx registers provider. Not separately browser-asserted. |
| V | Checkpoint pages, B+ tree view, cache, fragmentation; transaction snapshots, conflicts, abort ratios and history; terms, roles, log tail, commits and events | console/app/inspect.tsx, src/node.rs, src/tx.rs; C storage.png, transactions.png, consensus.png and R. Sampled views, no transaction locks under OCC. |
| V | Controlled link failures, live convergence view; deterministic replay play/pause, forward/back and inspect | console/app/lab.tsx, C partition.png, chaos.png, replay.png; follower checkpoint and partition/heal via browser. No host administration. |
| P | Performance dashboard | src/node/metrics.rs, console/app/inspect.tsx, C performance.png. Actual throughput/latency, CPU/RSS and network counters, WAL sizes/batch rates, not physical disk-operation tracing. |
| V | Python SDK, parameterized transactions, SQL/admin commands, structured errors, leader retry, documented protocol and runnable examples | tools/titan_client.py, tools/demo.py, docs/protocol.md; D, Q, W, R. Python retry budget configurable. |
| V | TypeScript and Python client smoke coverage | sdk/typescript/index.ts, tools/titan_client.py; sdk/tests/smoke.ts, sdk/tests/smoke.py, [SDK examples and tests](../sdk/README.md). Strict TS compilation, bounded retry and transaction simulations, live follower hint and parameterized reads. Not every failure path; TS retry window fixed. |
| N | Connection pooling | One request per TCP connection. |

## 13 and 15 · performance and release gates

| Status | Requirement | Implementation, evidence, boundary |
|---|---|---|
| V | Random indexed reads and read-heavy benchmark, batch writes, leader failover and restart-plus-check latency; hardware, durability, parameters and resources | tools/{benchmark,demo,resource_check}.py, D, B. 14.3/18.4 operations/s with 1/8 workers. 0.839 s to observe replacement leader (under 2 s once); 8.954 s to restart **and verify**. |
| P | Sequential reads/writes, random writes, range scans, complex joins, concurrent transactions, write-heavy, mixed loads and replication overhead | D, Q, R and B exercise selected cases, not a controlled benchmark matrix. No paired single-versus-replicated baseline. |
| N | Cross-shard benchmark, 10M persisted, 1,000 parallel clients, sustained 10k simple ops/s, sub-10 ms p99 | No shards. D loaded 100k in batches; B measured 92.105/745.491 ms p99. No extrapolation. |
| P | CPU/allocation/lock/I/O profiling, evidence-driven optimization, leak checks | tools/resource_check.py, B, R write amplification. Short Docker samples (844.1–844.6 MiB aggregate, 46 PIDs) and WAL deltas are not heap/lock profiles or a soak test. |
| V | Release compilation, unit/integration, property, differential, isolation, serial history, simulation, bounded linearizability, recovery, corruption, partition, parser/protocol, security, benchmark and browser gates within stated limits | R, Q, S, D, C, B, W, tools/verify_evidence.py and evidence/verification-summary.json. Not a production-readiness pass. |

## 16 · live challenge, by step

| Steps | Status | Evidence |
|---|---|---|
| Prerequisites and 1–2 | V | D, C: five nodes, console, customer/account/product/ledger tables in existing catalog, 100,000 ledger rows. |
| 3 and 6 | N | No shard distribution or cross-shard transfers. Five **single-group** seeded transfers in D. |
| 4–5 and 7–11 | V | D + tools/demo.py: indexed read, aggregate join, two writers, SUM=200,000, kill node 1, replacement node 5, restore and partition 2:3. |
| 12–16 | V | D: same key, majority value 31415, minority TIMEOUT; checked final value after heal and full restart. Matching committed image, SIGKILL with open transaction, reopen all five. W corroborates digest. |
| 17 | P | D and W: 33 acknowledged probe writes plus every ledger triple checked, no private sentinel visible. Not every SQL statement independently logged. |
| 18 | V | D: individual seeded balances and total 200,000 checked via tools/demo.py. |
| 19 | P | R recovery-time index audit, D ordered ranges, W digest and tail metadata. Not a page-by-page independent audit of every replica. |
| 20 | P | C recent node events, D durable incident journal. Not full end-to-end incident playback in the console. |

## 17 · deliverables

**V** Source and functioning single-group engine, deployment and console (R, D, C); Dockerfile, compose.yaml, tools/start-titan.ps1 and tools/start-console.ps1; architecture, protocol, failure model, security review and limitations (J); benchmark and test reports (B, R, W). **I** Clean-machine startup and complete SDK coverage. **V** [Storage format v1](storage-format.md) against src/storage/{pages,wal}.rs and docs/transactions.md, R persistence and corruption tests. **P** Reproducible trace S but no genuine failure trace; runnable demonstration D, not every step above. There is no claim of complete implementation of the original specification.
