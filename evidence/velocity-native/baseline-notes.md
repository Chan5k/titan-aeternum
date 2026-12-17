# TITAN Velocity: pre-change qualification

GitHub PR #4 is the already merged documentation change. "PR #4" in the Velocity brief denotes the **first Velocity stage**, to be proposed as `core/serving-checkpoint-maintenance`. It does not replace that GitHub history.

The baseline was reconstructed from a Git archive at `542e0e8d7b35303e2bede1292307acbdac8d2dac`, with 757 regular files and tree `3753e4a74e84560bd12bc74a1b7b9abb01bd1fe4`. Its ancestors include the independently approved checkpoint head `1978b587e61c937490fb4667e0ba0b9f76a58eff`. Only the five merged reader-facing documentation/art files differ from that checkpoint head. The older PR #2 control is `66d36b17a2bf0ad0bb6eddb6fb05b9f48943743c`.

A fresh locked release build with Rust 1.100.1 and a separate target directory produced SHA-256 `840bfb781915e1af25a172448e2fdcb8333d4a019e3326d7fc7299eabbd1cd96`. The unmodified release suite returned **206 passed, zero failed, nine pre-existing ignores**. The baseline command was `cargo test --locked --release --all-targets --no-fail-fast --jobs 5`. The cloud container exposed nine CPUs, an AMD EPYC 9V45 model and an ext4 workspace; these are not results on the owner's Ryzen 9 9900X. The host did not expose `perf`.

## Full-checkpoint baseline, not an engine-only comparison

The native fixture starts three real loopback voters at private disposable addresses. It uses guarded indexed writes and quorum indexed reads, explicitly times replies, stops all three processes and verifies state after reopen and retained retry. The full checkpoint RPC can compact Raft and checkpoint its journal as well as the SQL engine; it does not isolate a particular substage. Rows are seeded before the timed foreground window. There is one closed-loop foreground driver and a separate checkpoint control request. These are sample sizes, not a sustained parallel throughput or p99.9 capacity claim. Wall-clock intervals in the records are per run; only deltas are comparable.

| Baseline arm | Result | Observed foreground result |
|---|---|---|
| 10,000 rows, 40 write/read pairs, one full checkpoint | Completed and reopened | Write ACK p50/p95/p99 7.880/10.724/21.816 ms; quorum-read ACK 2.134/3.308/4.452 ms; checkpoint RPC 16.832 ms with no foreground ACK inside that interval. |
| 100,000 rows, 100 pairs, one full checkpoint | Completed and reopened | Write 7.988/12.496/17.642 ms; read 1.555/3.423/4.875 ms; checkpoint RPC 39.344 ms; max write 47.004 ms. |
| 1,000,000 rows, first run, full checkpoint | **Not qualified** | 50/100 pairs completed before a native `TIMEOUT` on the next SQL request. The recorded result does not establish a five-second expiry, an ordinary rejection, or the absence of a commit. Retain the failed trial. |
| 1,000,000 rows, diagnostic full-checkpoint repeat | Completed and reopened | Checkpoint RPC 309.052 ms; max write 315.217 ms. The reported p99 (9.759 ms) does not capture the maximum in 100 samples. |
| 1,000,000 rows, no checkpoint control | Completed and reopened | Max write 15.948 ms in this control. It is not a measured after-change speedup. |

The initial comparison explains why the first stage prioritizes the **largest observed maintenance stall** and raw per-operation samples, not only p99. It does not identify which part of the full checkpoint caused the first run's timeout, and it does not establish a candidate improvement. Candidate comparisons must be separate, with matched mode, data, command and hardware, and must preserve failed traces.

The offline baseline verifier recomputes recorded percentiles, timestamp differences, RPC overlaps and matched three-voter/restart witnesses. This validates the consistency of the recorded evidence; it does not stand in for rerunning the native executable.
