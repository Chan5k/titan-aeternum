# Velocity qualification scope

This change is the **first** Velocity stage. The names below are work packages, not assumed GitHub PR ids. The old GitHub PR #4 is already merged documentation.

| Requirement | First-stage status | Evidence or open gate |
|---|---|---|
| Immutable capture and concurrent construction in the native engine server | Implemented, tested with local three-voter requests | Feature-gated first-record holds and observed guarded/quorum ACKs in the native trace. Actor owns capture, suffix, and publication. |
| Bounded retirement away from the actor | Implemented, tested under a held retirement job | Single admission slot spanning construction and cleanup; conservative byte charge, separate runtime swap / destruction / file cleanup telemetry. No allocator/RSS hard-limit claim. |
| Resource limits, admission and failure classification | Implemented, tested for explicit refusal, uncertainty and bounded retries | Debt rejected before proposal; replay and committed applies are not reclassified. Unknown selected-input errors fail stop. Sticky cleanup refusal is scoped to the exclusive native Store owner. |
| Recovery after interruption and graceful stop | Tested on this runtime and workload | Leader and publication process kills, returned selector/sync errors, SIGTERM/SIGINT, reopen, full canonical bytes and physical-page checks. No power-loss proof. |
| Preserve existing regression suites | Tested | 225 passed, zero failed, nine pre-existing manual ignores in the frozen default release test suite. No hooks compiled into the timed release. |
| Same-size performance measurements with all maintenance costs | See the measured matrix and its failed-trial inventory | Recorded native SQL client ACKs and drain; independent trace checks. Engine-only comparators on one code base are separate from archived full-checkpoint comparisons. |
| Full transaction-pipeline tracing and reporting | Partial | Engine local-apply, Raft persist, quorum query and maintenance phase aggregates exist; this is not a request-by-request implementation of all 21 named stages. Hardware performance counters were unavailable. |
| Parallel query, individual metadata records, durable group commit, Raft pipeline, hardware-aware optimization | Not implemented in this stage | Independently review and qualify each later package before it becomes a dependency. |
| Velocity dashboard, independent database comparisons, 10M/100M and Blackout campaign | Not implemented in this stage | Only after the prerequisite stages qualify. No competitive DB/capacity/long-run claims. |

The supported publication boundary is local engine checkpoint construction during native serving. The writer still performs bounded suffix replay and the authoritative selector barrier on the actor. Synchronous logical Raft compaction and Raft journal checkpoints may still stall the actor. The bare embedded Store interface is not certified as an overlapping process-owner lifecycle.
