# Phase V coverage

| Stage | Shipped and exercised | Not claimed |
|---|---|---|
| A: Audit and remediate | Real-cap failure reproduced, corrected, and rechecked; bounded snapshot encoder and five-voter regression | No global resolution of image-copy amplification or log growth during long-lived pins |
| B: Storage and compatibility | Separate three-process Raft point path uses actual incremental RecordStore commits, with matched crash/restart trace; existing SQL compatibility kept | No cutover of SQL to incremental storage; no native cross-shard transaction protocol or compatibility certification |
| C: Kernel | Bounded cooperative scheduling, cancellation, quota and fairness tests | No general OS resource control, distributed compute or disaggregated storage |
| D: Temporal and dataflow | Real local bitemporal point store; half-open intervals, pinned revisions, durable reopen and input bounds | No SQL time travel, temporal replication, general incremental views or distributed dataflow |
| E: Verification | Bounded SQL rewrite equivalence, independent reference and deliberately wrong rewrites; randomized Raft and native process drills | No global proof, universal optimizer, compiler/JIT validation, or new production consensus kernel |
| F: Diagnosis | Reproducible, bounded failure traces; local liveness/readiness separation; visible compaction deferral | No autonomous diagnosis or optimizer, live upgrades or autonomous remediation |
| G: Workstation | Aeternum in MONOLITH: actual commands, as-of data, scheduler results and evidence panes | No distributed debugger or continuously maintained live topology beyond the existing console |
| H: Integrated proof | Native unit/integration suite, testable point and crash witnesses, and independent browser test | No Operation Singularity, external-app qualification or production sign-off |

All observations are limited to the recorded workload, topology and failure model. Process termination is not equivalent to loss of power.
