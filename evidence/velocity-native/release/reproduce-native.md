# Reproduce the serving checkpoint proof

Run from the tested repository tree on Linux (or a suitable Linux/WSL test environment), with Rust 1.100.1, Python 3 and free loopback ports. This fixture starts **disposable** voters and performs process kills and forced publication errors. Never point it at a deployment or an existing data directory. The default release does not have the fault hooks.

```sh
cargo test --locked --release --all-targets --no-fail-fast
cargo test --locked --release --features velocity-checkpoint-test-hooks --lib storage
work=$(mktemp -d)
cargo build --locked --release --features velocity-checkpoint-test-hooks \
  --bin titan --example core_serving_snapshot_replay \
  --target-dir "$work/hook-target"
mkdir "$work/isolated-nodes"
python3 -B tests/core_serving_checkpoint_live.py \
  --binary "$work/hook-target/release/titan" \
  --oracle "$work/hook-target/release/examples/core_serving_snapshot_replay" \
  --work-parent "$work/isolated-nodes" > "$work/native.jsonl"
python3 -B tools/verify_serving_checkpoint_trace.py "$work/native.jsonl"
```

The archived hook run exercised nine actual first-record worker holds. It counted 18 fresh guarded ACKs and 99 quorum read rounds inside those holds. It compared 18 stopped-voter canonical snapshots byte-for-byte against synchronous replay, and compared the physical checkpoint pages at 13 selected cuts against an independent synchronous V3 control. It included two returned-error cases and two process-kill cases, crossed retained/expired receipts and UNIQUE ownership/tombstones, verified that debt backpressure did not consume a Raft proposal, and drained SIGTERM/SIGINT while the relevant test gates were still held.

These checks are exact for the recorded workload and supported process-failure cases. They are not exhaustive consensus verification, proof of power-loss safety, or a production readiness claim. The worker bounds only native **engine Store** maintenance; Raft journal checkpoints and logical Raft compaction remain synchronous. The ownership charge is not a measurement of allocator RSS. The unchanged nine manual ignores are not counted as passes. Build hashes may differ with absolute build paths or toolchains even when separately included source hashes match.
