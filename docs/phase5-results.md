# Aeternum engineering results

## What broke, and what changed

Legal retained transaction images larger than 512 MiB caused Phase IV compaction to fail-stop a voter. Phase V rejects only an oversized snapshot without committing a partial checkpoint and defers the next attempt. The independent matched run crosses the real 512 MiB cap, continues serving writes, releases the pins, compacts, then recovers a forced restart. Its recorded exact payload is 17,000,000 bytes. See [snapshot safety](phase5-compaction.md).

## Reproduce

- Linux, from the exact source: `PROPTEST_CASES=10000 PROPTEST_RNG_SEED=6300 cargo test --release --locked -- --include-ignored --skip scale`. The saved suite includes two 100,000-seed Raft configurations. This invocation deliberately omits tests whose names contain scale; it is not a new scale benchmark. See evidence/phase5-integrated-release-tests.txt.
- `cargo test --release --locked --example phase5_replicated_points`; `python3 tools/phase5_replicated_witness.py --verify evidence/phase5_replicated_points.jsonl`. A fresh live drill needs the Linux binary and an empty disposable workspace, documented in [replicated points](phase5_replicated_points.md).
- `python3 tools/phase5_failpoints.py` checks the saved process-kill trace and eight altered traces. Acknowledged transactions recovered in all 22 ordinary acknowledged cases. See [failure boundaries](phase5_failpoints.md) for fresh experiments and the coherent-rollback limit.
- [Bounded SQL equivalence](phase5-equivalence.md): 6,325 fixtures, 14,782 TITAN SQL comparisons, no observed divergence, all 10 deliberately unsound rewrite controls rejected. Counts are not proof for untested SQL rewrites.
- [Temporal](phase5_temporal.md) and [kernel](phase5-kernel.md) supply independent expected values and replay commands. The browser intentionally separates live sandbox output from archived proof.
- On the running local Windows release, use `npm run check`, `npm test`, and `npm run build` from console/. `node tests/health.integration.mjs` distinguishes a real quorum from a responsive HTTP process. `node tests/aeternum.mjs` exercises the running local browser and writes only two corrections for one new test key. The URL is localhost-only.

## Execution

Parallel assignments used GPT-6.3 Astra Ultra. /root/p5_architecture independently audited and checked the cap fix; /root/p5_failpoints tested process-kill boundaries; /root/p5_kernel implemented scheduler and fairness tests; /root/p5_temporal implemented bitemporal history; /root/p5_equivalence compared SQL results and negative controls; /root/p5_replicated_points implemented and proved the separate bounded three-voter engine; /root/p5_research_ui built the workspace; /root/p5_research_review independently verified the browser. Root implemented snapshot hardening, integrated the native helper and console, assembled and verified the release. No execution speed multiplier measured.

The separately run exact WAL-growth test appended 82 bytes for one row at both 10,000 and 100,000 rows and verified reopen. The exact integrated replicated-point example also passed all four Rust tests. Neither result is a throughput claim.
