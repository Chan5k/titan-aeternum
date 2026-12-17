# Blackout | external measurement contract

Only disposable loopback native JSON/TCP with normal durability; no change
to server source or defaults. Use the same binary and filesystem per comparison.
No hardware power-loss, multi-host, or industry throughput claims.

## Gates declared before campaigns

* Reject malformed, truncated or failed traces, duplicate JSON members, gaps,
  clock inversions, mislabeled outcomes, absent/duplicate load windows, a
  shortened duration or a counter decrease in one observed process epoch.
  SHA-256 binds exact raw bytes, not a reconstruction. A separate correctness
  oracle is mandatory. Include deliberately corrupted controls.
* Record monotonic client intervals and each ACK, reject and ambiguous attempt,
  disaggregated by request kind; never infer unique transactions. Divide by the
  full load window including dispatch, idle/pacing, sampling and drain. No
  extrapolation or coordinated omission correction. Closed-loop samples do not
  measure saturation. Integer nanosecond nearest rank ceil(p*n)-1, including
  p99.9 (the maximum when n < 1000). Longest observed foreground call and
  longest gap between acknowledgments including window edges both include
  pauses; neither attributes a stall to the engine.
* Report sampled RSS and logical file lengths, not high water or cumulative
  writes. Debt is reported Engine WAL bytes; compaction can shrink it. Voter
  sampling isn't atomic. Never infer cumulative WAL from active file lengths.
  Aggregate replication counter deltas only for stable voter/process sets
  across sample endpoints. These are successfully transmitted application
  frame bytes including replies/heartbeats/retries, not TCP/TLS overhead or
  confirmations of persistence. Group counters exclude singletons. Retain the
  named readiness witness per recovery interval.
* Paired controls: fresh one voter, reversed order AB/BA, A = max group 1,
  B = max group 8, both with 1500 us configured wait (not used by A).
  Six closed-loop bursts of eight concurrent guarded primary-key updates
  each, a noncommutative integer recurrence. Exactly 48 commands per arm to
  fit i64. Gate on every ordered reply, contiguous apply, exact replay and
  cold reopen, CRC and fence-checked Journal and Engine frames without
  rotation, fewer frames with a real group for B. No speed threshold.
  Stock V3 incremental SQL and stopped-node V4 metadata migration are
  **separate** controls. Require mode, term and index witnesses before and
  after grouping and cold restart. No cross-version ranking.
* Preserve failures. Report missing metrics as null. Guest resources are not
  physical resource guarantees. Exact sync syscalls are unavailable; never
  equate Store sync points with observed calls or device flushes.

## Interrupted first workspace

The cloud workspace rolled back near 11:43 UTC on Dec 17. First-run scripts
and raw paired V3 trace were lost. Prior output recorded a 10-line trace
SHA-256 f3cfab27f2b0ca56cf0b5bcb50420613c9a7f87388b09081068982da9f2fc8bf.
That run is excluded; do not reconstruct its missing rows or cite its results
as qualification. All packaged measurements must be reproduced afresh.

First offline negative-control fixture accidentally assigned the existing
1 µs latency to the purported corruption. The test correctly failed to
exercise rejection (14/15). It now injects 0.1 µs against an actual 1 µs
fixture. This was an offline fixture defect, not a native trial failure.

### Reproduce (Linux or WSL2 Linux filesystem, Python 3.10+)

Set REPO to a clean checkout of the baseline, BIN to its normal release
binary, WORK to an existing local filesystem directory with space, and OUT
to a **new** evidence folder. Use the same guest filesystem for each arm.
Run from this directory. Do not mix builds, machines or traces.

```sh
set -eu
mkdir "$OUT"
python3 -B -m unittest -v
rustc --version > "$OUT/rustc.txt"
python3 -B measure.py env --db-dir "$WORK" --binary "$BIN" --rustc "$OUT/rustc.txt" > "$OUT/environment.json"
python3 -B paired.py --binary "$BIN" --repo "$REPO" --work-parent "$WORK" --out "$OUT/v3.jsonl"
python3 -B paired.py --binary "$BIN" --repo "$REPO" --work-parent "$WORK" --out "$OUT/v4.jsonl" --v4
for m in v3 v4; do
  python3 -B verify_paired.py "$OUT/$m.jsonl" --repo "$REPO" --env "$OUT/environment.json" > "$OUT/$m-report.json"
done
# For each completed runner/raft client trace (not paired trials):
python3 -B measure.py report "$TRACE" --minimum-seconds "$EXPECTED_SECONDS"
```

The Python reporting tool inspects standard-library JSONL or gzip JSONL
in one read pass with exact ranks (linear memory in request count).
Its SHA-256 check binds original compressed bytes, not re-encoded JSON.
The paired verifier independently recomputes timestamps, request stream,
ordered state recurrence, group accounting and byte deltas. Native CRC and
fence checks remain in tests/velocity_group_live.py::physical; raw private
database files are not included. Replay alone cannot authenticate a host.

Source map: src/node.rs::status and src/node/transport{,/pipeline}.rs
for frame bytes; src/node/group.rs::Batches for grouped-only accounting;
src/node/maintenance.rs::maintenance_status for debt; src/storage.rs::apply
and src/storage/wal.rs::append and Fence::advance for code-derived Store
sync points. Canonical-request ratio = checked Journal + Engine WAL bytes
divided by compact UTF-8 request JSON excluding tokens and delimiters.
This is **not** payload-relative or device-level write amplification.
Guest-visible files, WSL2 virtual block-device flushes and SIGKILL cannot
establish real hardware power-cut durability.
