# Cumulative Stage 6 verification

Linux release default-feature all-targets: **263 passed, 0 failed, 9 ignored**.

`tree` identifies the compiled preview tree. The publishing tree contains
only additional evidence from preceding stages (`target-tree` before this
archive). Git verified no differences in source, tests, examples, tools, or
Cargo inputs. The exact runtime binary SHA-256 is in `release.sha256`.

Reproduce from repository root:

```sh
cargo test --locked --release --all-targets
cargo build --locked --release --bin titan
mkdir -p target/velocity-smoke
python3 -B tools/core_velocity_stack_smoke.py --source-root . --binary target/release/titan --work-parent target/velocity-smoke --through 6 --voters 3 --generation
python3 -B tools/core_velocity_stack_smoke.py --source-root . --binary target/release/titan --work-parent target/velocity-smoke --through 6 --voters 1 --generation --without-workers --saturate-receipts
```

The three-voter run uses real migrated V4 stores, fixed-membership pipelined
replication, readonly worker delegation, guarded writes, physical checkpoint
selection, replacement leadership, and a cold reopen. It verifies selected
native behavior, not a simultaneous failure model or a performance claim.

The complementary single-voter run disables workers to witness prepared cache
hits directly alongside grouped persistence, V4 metadata and physical
checkpointing, including guarded receipt rollover. When both read options
are enabled, eligible worker reads take the worker path and the actor's cache
is available to remaining eligible queries. No JIT/SIMD or global speed claim.

## Mixed execution while a checkpoint builds

```sh
python3 -B tests/velocity_mixed_live.py --binary target/release/titan --require-overlap
```

The attached `native-mixed.jsonl` is one raw trace from three consecutive strict
runs with the unchanged Stage 6 release binary recorded above. Each run
observed 44 indexed worker completions, 44 prepared COUNT/SUM dispatches,
40 cache hits, 4 compiles, and one layout invalidation. In both checkpoint
windows a guarded mutation was acknowledged and both post-ACK read shapes
returned before selection, with one retained suffix frame each. Both full
cold reopens and four guarded retries matched the expected results.

This test uses a quiescent schema change between windows. It does not claim
overlap with DDL or leader failover mid-publication, power-loss safety, or
improved latency.
