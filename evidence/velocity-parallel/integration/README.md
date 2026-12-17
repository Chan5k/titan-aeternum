# Cumulative Stage 5 verification

Linux release default-feature all-targets: **258 passed, 0 failed, 9 ignored**.

`tree` identifies the compiled preview tree. The publishing tree contains
only additional evidence from preceding stages (`target-tree` before this
archive). Git verified no differences in source, tests, examples, tools, or
Cargo inputs. The exact runtime binary SHA-256 is in `release.sha256`.

Reproduce from repository root:

```sh
cargo test --locked --release --all-targets
cargo build --locked --release --bin titan
mkdir -p target/velocity-smoke
python3 -B tools/core_velocity_stack_smoke.py --source-root . --binary target/release/titan --work-parent target/velocity-smoke --through 5 --voters 3 --generation
```

The three-voter run uses real migrated V4 stores, fixed-membership pipelined
replication, readonly worker delegation, guarded writes, physical checkpoint
selection, replacement leadership, and a cold reopen. It verifies selected
native behavior, not a simultaneous failure model or a performance claim.
