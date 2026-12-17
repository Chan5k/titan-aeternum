# Engine-only serving comparison

Release SHA-256: `e1ad9b1598391ae4e77bdd73353c39ca09824fda3d006956d4e4d114e9f43d1c`. Three real native voters on one Linux VM; no test-only hooks. One guarded SQL update and one quorum-confirmed indexed SELECT per pair. One manual SQL **engine** checkpoint after pair 50 of 100. No changes to Raft or journal maintenance. One client, warm after loading, no cache flush. Each of three fresh trials per mode uses identical fixed-stride keys, engine trigger settings and fixture; mode order rotates. Logical state must agree after SIGKILL, three-process restart and guarded replay. This does not measure a full Raft snapshot or an external network.

**Verified:** 18 of 18 trials. **Failed:** 0. No leadership change was observed during any timed interval. The post-crash election is outside the measurement window.


**Trade-off.** At 1M rows, the median of the three maximum foreground
ACKs fell from 104.924 ms with synchronous generation to 14.354 ms in
background mode. But median total checkpoint time **grew** from 98.152
to 296.535 ms. Median sampled cluster RSS rose from 1171.1 to 1206.7 MiB.
These observations concern this engine-only workload, not all SQL, a
generic throughput increase, or a full Raft snapshot.

## Client-visible measurements

Read and write values are medians of the verified **per-trial** nearest-rank p50 / p95 / p99, in ms. With only 100 samples of each kind per trial, p99.9 equals the maximum. Maximum ACK and mixed throughput columns show min / median / max **across trials**, not percentiles pooled across runs. Throughput includes final maintenance drain and excludes verification.

| Rows · mode | Verified | Write ms | Quorum read ms | Maximum ACK ms | Mixed ops/s |
|---|---:|---|---|---|---|
| 100K · legacy-sync | 3 | 4.373 / 6.304 / 9.199 | 1.229 / 2.331 / 4.238 | 10.573 / 12.293 / 18.328 | 225.9 / 336.1 / 343.1 |
| 100K · generation-sync | 3 | 4.531 / 12.818 / 19.121 | 1.341 / 2.732 / 5.282 | 20.746 / 25.048 / 25.937 | 176.1 / 272.2 / 296.8 |
| 100K · background | 3 | 4.652 / 6.787 / 10.153 | 1.041 / 2.404 / 3.187 | 10.995 / 11.329 / 13.493 | 291.6 / 334.0 / 340.7 |
| 1M · legacy-sync | 3 | 4.869 / 6.999 / 12.592 | 1.151 / 2.135 / 2.774 | 46.650 / 51.444 / 60.257 | 259.5 / 288.4 / 293.0 |
| 1M · generation-sync | 3 | 5.143 / 7.247 / 24.288 | 1.173 / 2.792 / 4.395 | 100.065 / 104.924 / 120.852 | 250.8 / 251.3 / 261.5 |
| 1M · background | 3 | 4.807 / 6.667 / 9.029 | 1.035 / 1.851 / 2.376 | 9.193 / 14.354 / 20.430 | 290.7 / 322.3 / 326.4 |

At 1M the maximum ACK occurred on the first write after the trigger (pair
51) in all six synchronous trials. In background mode that write took
9.029, 7.503 and 6.254 ms. The background trial maxima instead occurred at
pairs 82, 95 and 89. At 100K the maxima were not always tied to pair 51;
do not assign every tail observation to maintenance.

## What actually ran

Each successful trial verifies capture at the intended applied index and physical sequence. Below: medians of wall times in ms except swap in µs. End-to-end includes retirement. Capture, build, publication, retirement do not include every scheduling gap. Swap is **inside** publication; destruction and cleanup are **inside** retirement. Legacy does not expose an isolated build or retirement span.

| Rows · mode | Applied / seq | Total ms | Capture | Build | Publish | Swap µs | Retire | Destroy | Cleanup |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 100K · legacy-sync | 56 / 56 | 5.598 | n/a | n/a | n/a | n/a | n/a | n/a | n/a |
| 100K · generation-sync | 56 / 56 | 17.891 | 1.936 | 12.887 | 1.351 | 0.932 | 0.996 | 0.081 | 0.748 |
| 100K · background | 56 / 56 | 22.562 | 2.268 | 13.198 | 2.054 | 0.871 | 0.749 | 0.083 | 0.671 |
| 1M · legacy-sync | 78 / 78 | 45.293 | n/a | n/a | n/a | n/a | n/a | n/a | n/a |
| 1M · generation-sync | 78 / 78 | 98.152 | 1.816 | 90.884 | 2.067 | 1.061 | 2.722 | 0.533 | 2.183 |
| 1M · background | 78 / 78 | 296.535 | 1.607 | 284.972 | 2.013 | 0.912 | 4.780 | 1.857 | 3.347 |

ACKs are bounds summed across verified trials: **definitely / possibly** within construction, calibrated from client timestamps around actor probes. A suffix frame can be durable before its client received an ACK. Suffix counts are listed by run. RSS and file allocation growth are medians of sampled peaks of the cluster, not guaranteed true maxima. WAL debt is the leader’s median residual bytes at final idle observation.

| Rows · mode | Writes | Reads | Suffix frames | RSS MiB | Path growth MiB | Debt bytes |
|---|---:|---:|---|---:|---:|---:|
| 100K · legacy-sync | n/a | n/a | n/a, n/a, n/a | 134.4 | 6.0 | 1612286 |
| 100K · generation-sync | 0 / 0 | 0 / 0 | 0, 0, 0 | 133.9 | 6.0 | 1612286 |
| 100K · background | 4 / 4 | 3 / 4 | 1, 2, 2 | 138.6 | 6.0 | 1612286 |
| 1M · legacy-sync | n/a | n/a | n/a, n/a, n/a | 1170.6 | 35.8 | 1613806 |
| 1M · generation-sync | 0 / 0 | 0 / 0 | 0, 0, 0 | 1171.1 | 35.8 | 1613806 |
| 1M · background | 135 / 135 | 133 / 133 | 40, 50, 46 | 1206.7 | 39.8 | 1613806 |

## Read the raw records

The matrix below uses per-voter process counters and native timing differences from pre-/post-workload status probes. Process CPU is a cluster sum in core equivalents. I/O bytes come from Linux /proc, not a physical disk trace. RX/TX are protocol counters including other traffic. Native columns are accumulated leader wall-time deltas in ms, **not** per-operation CPU cost. Values are medians across verified trials.

| Rows · mode | CPU cores | /proc written MiB | RX / TX MiB | Journal ms | Engine apply ms | Read quorum ms | Read execution ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| 100K · legacy-sync | 0.439 | 16.926 | 0.266 / 0.328 | 164.135 | 159.881 | 116.743 | 3.461 |
| 100K · generation-sync | 0.527 | 16.938 | 0.268 / 0.330 | 210.571 | 196.336 | 110.597 | 5.762 |
| 100K · background | 0.508 | 16.938 | 0.266 / 0.328 | 164.159 | 168.084 | 99.915 | 3.347 |
| 1M · legacy-sync | 0.540 | 47.492 | 0.268 / 0.354 | 183.300 | 196.098 | 98.424 | 4.217 |
| 1M · generation-sync | 0.534 | 47.508 | 0.268 / 0.354 | 178.397 | 198.486 | 105.564 | 4.592 |
| 1M · background | 0.942 | 47.508 | 0.268 / 0.354 | 170.500 | 186.312 | 88.623 | 3.724 |

Three repetitions on a shared VM do not characterize rare tails, saturation or general reliability. No inference about full-checkpoint recovery follows from the engine-only results. For method and limitations see [the protocol](../../docs/velocity-native-benchmark.md). To independently verify all runs from the repository root:

```bash
set -euo pipefail
d="$(mktemp -d)"
cp -R evidence/velocity-native/. "$d/"
find "$d" -name "*.jsonl.gz" -exec gzip -d {} +
python3 -B tools/velocity_native_matrix.py --verify-only --directory "$d/matrix" --binary-sha256 e1ad9b1598391ae4e77bdd73353c39ca09824fda3d006956d4e4d114e9f43d1c | cmp - "$d/matrix-summary.json"
```
