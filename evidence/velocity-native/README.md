# VELOCITY initial three-voter observations

The two original serving builds both use synchronous `checkpoint`: logical
Raft snapshot + both physical stores. Neither is an engine-only generation
checkpoint. These **historical full-RPC observations** are not the
matched comparison between three engine-only implementations.

* PR2: 66d36b17a2bf0ad0bb6eddb6fb05b9f48943743c, executable SHA-256
  af38f85021de36ffe0bf0bb2de73990d2c1ceef606b88e8deee4748725cf5b75.
* Baseline: 542e0e8d7b35303e2bede1292307acbdac8d2dac (contains PR3),
  executable SHA-256
  840bfb781915e1af25a172448e2fdcb8333d4a019e3326d7fc7299eabbd1cd96.
* Both used identical PR2 process fixtures, schema, integer key order and
  SQL workload. Same Linux VM, visible AMD EPYC 9V45, 9 logical CPUs,
  ext4, 10,206,448 KiB RAM. Unpinned. Data and caches warmed by ingestion.
  No affinity, isolated storage or dedicated-host guarantee.

## All original-release runs

Nearest-rank ACK p50 / p95 / p99 / maximum in milliseconds. One guarded
write and one checked quorum read per pair, 100 pairs, admin RPC after 50.
Pilot only: 40 pairs with one trigger after 20. The control omits the
trigger. At these counts p99.9 equals the maximum.

| Build / run | Rows | Writes (ms) | Reads (ms) | Full RPC (ms) | Mixed ops/s |
|---|---:|---|---|---:|---:|
| Baseline pilot | 10K | 7.880 / 10.724 / 21.816 / 21.816 | 2.134 / 3.308 / 4.452 / 4.452 | 16.832 | 192.34 |
| Baseline | 100K | 7.988 / 12.496 / 17.642 / 47.004 | 1.555 / 3.423 / 4.875 / 8.036 | 39.344 | 186.82 |
| Baseline first attempt | 1M | **TIMEOUT after 50 pairs** | incomplete | not captured | invalid |
| Baseline control | 1M | 5.180 / 6.954 / 8.231 / 15.948 | 1.108 / 2.226 / 3.414 / 4.708 | none | 291.52 |
| Baseline repeat | 1M | 5.236 / 7.379 / 9.759 / 315.217 | 1.141 / 2.529 / 3.216 / 4.022 | 309.052 | 199.83 |
| PR2 | 100K | 4.691 / 10.636 / 29.133 / 30.465 | 1.371 / 2.943 / 4.855 / 19.578 | 26.243 | 263.79 |
| PR2, storage compile overlapped run | 1M | 5.139 / 6.276 / 7.032 / 274.953 | 1.277 / 2.020 / 2.454 / 3.465 | 265.508 | 216.70 |
| PR2 repeat | 1M | 5.420 / 8.052 / 10.087 / 413.596 | 1.084 / 2.216 / 4.034 / 20.551 | 405.670 | 176.65 |

All verified runs agreed on the recovered logical digest for a given size.
On the original baseline 1M attempt, the first SQL write after trigger
submission returned native TIMEOUT. TITAN uses this status for leadership
or term changes as well as an expired proposal. The failed trace does not
establish which, how long the RPC took or whether the write committed. It
remains excluded from throughput but **not** from failure reporting. A passing
repeat is not a fix. The PR2 1M trial overlapping a build was retained and
repeated. This variability and the short samples preclude a speedup claim.

## Recalculate and reproduce

See `docs/velocity-native-benchmark.md` for fixture, controls and limitations.
From the repository root, use a temporary copy so either plain or
compressed traces work without changing the repository:

```bash
set -euo pipefail
d="$(mktemp -d)"
cp -R evidence/velocity-native/. "$d/"
find "$d" -name '*.jsonl.gz' -exec gzip -d {} +
for f in "$d"/{baseline,pr2}-*.jsonl; do
  if [[ "$f" == "$d/baseline-full-1000000.jsonl" ]]; then
    if python3 -B tools/velocity_native_report.py "$f"; then exit 1; fi
    continue
  fi
  python3 -B tools/velocity_native_report.py "$f"
done
python3 -B tests/velocity_native_bench_integrity.py "$d/baseline-full-100000.jsonl"
```

The first three baseline traces used observer format 1,
SHA-256 21471108e6c17419cebb41cb9d6931aa59bc37d07609c79e8969eea3ea2d5bd6.
Format 2 adds diagnostics for failed trials. To reproduce the first
observer without touching the working tree:

```bash
v1="$(mktemp)"
patch -s -o "$v1" tools/velocity_native_bench.py < "$d/reconstruct-v1.patch"
sha256sum "$v1"
python3 -B "$v1" --source-root . --binary /path/to/archived/release/titan \
  --work-parent /tmp --rows 100000 --pairs 100 --checkpoint-after 50
```

Reruns are not expected to reproduce the elected leader, timing, resource
counters, or occurrence of a timeout. No fabricated zero is used for
a missing server phase.
