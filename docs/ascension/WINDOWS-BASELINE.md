# Operation Blackout: Windows baseline evidence

This is an evidence-only qualification of fixed-membership TITAN, not a feature rollout or approval to merge. The tested implementation was main `5b4bf4a1ef61514a93887a06670e369e253b8d22`, tree `e229925faddcabf80c0d48889ece2ec96da59035`. The freshly compiled Linux x86-64 release binary SHA-256 was `9745c604747e3bb91e1baadd085a3c1b5b6954a0eb911336da7950d54d01044d`. Trials used generated data on the Ryzen 9 9900X workstation in Ubuntu WSL2, using its virtual ext4 filesystem and local connections only. Rust compiler and host details are under the evidence directory. The release log records 264 passing, zero failed, nine ignored.

## Observations

| Trial | Outcome and scope |
|---|---|
| One voter, 600s timed workload | Native verifier and independent oracle passed. 209,353 attempts across all phases: 180,094 ACKs, 29,259 expected rejects, no ambiguous responses. 69 logical image comparisons. Timed ACK rate ~299.85/s for this workload, not maximum capacity. |
| Three voters, 600.551s timed workload | Native gate and independent oracle passed: 22,708 operations across all phases, 19,553 ACKs, 3,155 expected rejects, 198 native image comparisons. All three voters published 100 checkpoints each during load. Timed ACK rate ~32.30/s with 100 ms cycle floor and synchronous test structure; not comparable as a throughput ratio to the single-voter workload. The paced-run verifier rejected all 20 negative controls. |
| Five voters, first timed workload | Interrupted at operation 7,921. The originally selected leader returned NOT_LEADER (term 3, leader ID 4) without an index during a read; the harness attempted to sort the batch on the missing index. No completion record or end-barrier qualification exists. This trace is preserved verbatim as a non-pass; it establishes a leadership change and harness limitation, not a data-loss or correctness verdict. An unchanged retry is tracked separately. |
| Three- and five-voter short fault trials | Both passed independent replay, respectively 24 and 40 native image comparisons. Each exercises a displaced ambiguous guarded request, cold restart, follower snapshot and retained suffix, a dropped follower link, minority isolation, leader and follower termination, and all-voter cold restart. These are separate short functional trials, not mixed into timed metrics. |
| One-voter matched controls | Eight 48-command AB/BA trials (384 ACKs) verified. Grouped 48 commands produced 6 CRC-valid WAL frames per store, versus 48 ungrouped. These are logical WAL frames, not measured sync syscalls or device writes. Short WSL timings are descriptive only. |

## Audit and reproduction

Tools and notes: `tools/ascension/blackout/`. Evidence: `evidence/ascension/blackout/`. Compare reported outputs with recomputed values, preserve failed attempts, and separate correctness from timing. All trials use a fresh output directory and disposable databases. Follow the runner README for the single-voter CLI; the paced runner uses `raft/soak_raft.py --source-root <baseline-checkout> --binary <release-titan> --voters <3-or-5> --seconds 600 --out <new-output-dir>`.

- Single voter: run `runner/verify_native.py <single-run-directory>`, `oracle/verify.py <events.jsonl.gz>` and `perf/measure.py report <events.jsonl.gz> --minimum-seconds 600`. The archived `native.log.gz` decompresses to `native.log` with SHA-256 `da143159eae2d74d372c7e83530f1b088fcceb7f98f46f966d1d3219722028b4`.
- Three voters: rerun `raft/verify_soak.py --voters 3 --seconds 600 <events.jsonl.gz>`, the same independent oracle and perf reporter, and `raft/reject_invalid.py --voters 3 --seconds 600 <events.jsonl.gz>`.
- First five-voter trial: verify and inspect the terminal records in `raft-5-first/capture/events.jsonl.gz`. The paced gate must not pass this incomplete trace. Do not retry an uncertain mutating request based on the read failure.
- The archived previous G1 campaign is separate from fresh Blackout evidence. This packet does not establish a fresh replicated partial-durability test, physical power-loss safety, real multi-host behavior, 1/6/24-hour stability, all recovery permutations, or new stage completion. Stage 2+ changes are outside this review. A passing short rerun cannot erase a failed first attempt.
