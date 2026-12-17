# Amended release: engine-only serving comparison

Release SHA-256: `24749d5816a46f5adbf8fc03196f44c67963506d2e75cb35155b96dc4ad4363f`. Three real native voters on one Linux VM; no test-only hooks. One guarded SQL update and one quorum-confirmed indexed SELECT per pair. One manual SQL **engine** checkpoint after pair 50 of 100. No changes to Raft or journal maintenance. One client, warm after loading, no cache flush. Each of three fresh trials per mode uses identical fixed-stride keys, limits and fixture; mode order rotates. Logical state must agree after SIGKILL, three-process restart and guarded replay. This does not measure a full Raft snapshot or an external network.

**Verified:** 18 of 18 trials. **Failed:** 0. Failed trials are retained, not assigned a latency or throughput.

This is a new run with the amended release, not a relabeling of predecessor measurements. It uses fresh stores; the amended already-generation legacy-mode recovery path is a separate correctness regression, not exercised by these timing trials.

At 1M rows, background mode had a lower median trial maximum ACK (18.471 ms vs 111.093 ms) and a longer median end-to-end checkpoint (123.584 ms vs 102.800 ms) than synchronous generation. This does not imply a general throughput change.

At 1M the maximum ACK occurred on the first write after the trigger (pair
51) in all six synchronous trials. In background mode that write took
6.220, 6.086 and 13.031 ms. The background trial maxima instead occurred at
pairs 53, 76 and 91. Despite the lower maximum, the median per-trial
p99 at 1M was higher in background mode than generation-sync (13.031 vs
10.831 ms for writes and 5.362 vs 2.919 ms for reads). One of the three
1M background trials also delivered fewer mixed ops/s than any 1M
synchronous-generation trial. The win is in this trigger's impact, not
every percentile or a throughput guarantee.

No leadership change was observed during any timed interval. The
post-crash restart and election are outside those intervals. The quiet
benchmark window was 20:30:37.526 to 20:32:32.874 UTC on December 16, 2026,
with no other project builds or tests scheduled in that window. This
shared VM was not hardware-isolated. The intended applied/storage cuts
and recovered digests match the predecessor's across the three modes and
both sizes; report each executable's timings separately.


## Client-visible measurements

Read and write values are medians of the verified **per-trial** nearest-rank p50 / p95 / p99, in ms. With only 100 samples of each kind per trial, p99.9 equals the maximum. Maximum ACK and mixed throughput columns show min / median / max **across trials**, not percentiles pooled across runs. Throughput includes final maintenance drain and excludes verification.

| Rows · mode | Verified | Write ms | Quorum read ms | Maximum ACK ms | Mixed ops/s |
|---|---:|---|---|---|---|
| 100K · legacy-sync | 3 | 4.580 / 7.293 / 13.544 | 1.139 / 2.406 / 5.082 | 20.889 / 21.292 / 27.646 | 287.0 / 290.5 / 336.1 |
| 100K · generation-sync | 3 | 4.853 / 9.004 / 21.390 | 1.202 / 2.038 / 2.929 | 22.369 / 23.241 / 32.933 | 274.5 / 288.9 / 301.5 |
| 100K · background | 3 | 4.716 / 6.677 / 7.966 | 1.077 / 1.867 / 2.461 | 7.671 / 8.961 / 15.394 | 317.1 / 324.4 / 336.9 |
| 1M · legacy-sync | 3 | 4.561 / 7.038 / 9.653 | 1.016 / 1.726 / 1.928 | 43.778 / 47.192 / 57.735 | 301.1 / 313.4 / 339.4 |
| 1M · generation-sync | 3 | 4.629 / 6.162 / 10.831 | 1.022 / 1.945 / 2.919 | 109.492 / 111.093 / 115.108 | 275.7 / 277.7 / 296.4 |
| 1M · background | 3 | 4.608 / 6.741 / 13.031 | 1.066 / 2.077 / 5.362 | 17.107 / 18.471 / 36.331 | 220.6 / 317.0 / 318.3 |

## What actually ran

Each successful trial verifies capture at the intended applied index and physical sequence. Below: medians of wall times in ms except swap in µs. End-to-end includes retirement. Capture, build, publication, retirement do not include every scheduling gap. Swap is **inside** publication; destruction and cleanup are **inside** retirement. Legacy does not expose an isolated build or retirement span.

| Rows · mode | Applied / seq | Total ms | Capture | Build | Publish | Swap µs | Retire | Destroy | Cleanup |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 100K · legacy-sync | 56 / 56 | 5.814 | n/a | n/a | n/a | n/a | n/a | n/a | n/a |
| 100K · generation-sync | 56 / 56 | 15.086 | 1.706 | 10.445 | 1.603 | 1.502 | 0.729 | 0.097 | 0.619 |
| 100K · background | 56 / 56 | 20.538 | 1.770 | 12.776 | 1.587 | 0.922 | 0.873 | 0.106 | 0.761 |
| 1M · legacy-sync | 78 / 78 | 38.966 | n/a | n/a | n/a | n/a | n/a | n/a | n/a |
| 1M · generation-sync | 78 / 78 | 102.800 | 1.766 | 96.622 | 1.796 | 0.991 | 2.734 | 0.559 | 2.122 |
| 1M · background | 78 / 78 | 123.584 | 1.462 | 107.840 | 1.925 | 0.922 | 3.198 | 0.974 | 2.200 |

ACKs are bounds summed across verified trials: **definitely / possibly** within construction, calibrated from client timestamps around actor probes. A suffix frame can be durable before its client received an ACK. Suffix counts are listed by run. RSS and file allocation growth are medians of sampled peaks of the cluster, not guaranteed true maxima. WAL debt is the leader’s median residual bytes at final idle observation.

| Rows · mode | Writes | Reads | Suffix frames | RSS MiB | Path growth MiB | Debt bytes |
|---|---:|---:|---|---:|---:|---:|
| 100K · legacy-sync | n/a | n/a | n/a, n/a, n/a | 133.6 | 6.0 | 1612286 |
| 100K · generation-sync | 0 / 0 | 0 / 0 | 0, 0, 0 | 134.4 | 6.0 | 1612286 |
| 100K · background | 5 / 5 | 5 / 5 | 4, 1, 2 | 138.5 | 6.0 | 1612286 |
| 1M · legacy-sync | n/a | n/a | n/a, n/a, n/a | 1170.1 | 35.8 | 1613806 |
| 1M · generation-sync | 0 / 0 | 0 / 0 | 0, 0, 0 | 1171.8 | 35.8 | 1613806 |
| 1M · background | 69 / 69 | 68 / 68 | 15, 15, 41 | 1205.8 | 36.9 | 1613806 |

## Read the raw records

The matrix below uses per-voter process counters and native timing differences from pre-/post-workload status probes. Process CPU is a cluster sum in core equivalents. I/O bytes come from Linux /proc, not a physical disk trace. RX/TX are protocol counters including other traffic. Native columns are accumulated leader wall-time deltas in ms, **not** per-operation CPU cost. Values are medians across verified trials.

| Rows · mode | CPU cores | /proc written MiB | RX / TX MiB | Journal ms | Engine apply ms | Read quorum ms | Read execution ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| 100K · legacy-sync | 0.519 | 16.926 | 0.266 / 0.328 | 179.179 | 187.824 | 108.816 | 3.774 |
| 100K · generation-sync | 0.518 | 16.938 | 0.267 / 0.329 | 179.260 | 191.484 | 95.644 | 4.833 |
| 100K · background | 0.453 | 16.938 | 0.267 / 0.329 | 168.890 | 174.056 | 99.560 | 2.954 |
| 1M · legacy-sync | 0.524 | 47.492 | 0.269 / 0.355 | 158.037 | 185.868 | 80.615 | 4.111 |
| 1M · generation-sync | 0.561 | 47.508 | 0.269 / 0.355 | 164.118 | 181.639 | 88.035 | 3.546 |
| 1M · background | 0.632 | 47.508 | 0.269 / 0.355 | 168.860 | 190.273 | 99.866 | 3.900 |

Three repetitions on a shared VM do not characterize rare tails, saturation or general reliability. No inference about full-checkpoint recovery follows from the engine-only results. For method and limitations see [the protocol](../../../docs/velocity-native-benchmark.md). To independently verify all runs from the repository root:

```bash
set -euo pipefail
d="$(mktemp -d)"
cp -R evidence/velocity-native/amendment-1/. "$d/"
find "$d" -name "*.jsonl.gz" -exec gzip -d {} +
python3 -B tools/velocity_native_matrix.py --verify-only --directory "$d/matrix" --binary-sha256 24749d5816a46f5adbf8fc03196f44c67963506d2e75cb35155b96dc4ad4363f | cmp - "$d/matrix-summary.json"
```
