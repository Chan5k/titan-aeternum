# Cumulative Stage 4 verification

The runtime tree in `tree` predates only this evidence. The archived Linux
release default-feature test suite ran with
`cargo test --locked --offline --release --all-targets`; the earlier debug
attempt was interrupted by insufficient disk space and is not counted.
See `all-targets.log` for the actual per-target totals.

```sh
cargo build --locked --release --bin titan
mkdir -p target/velocity-smoke
python3 -B tools/core_velocity_stack_smoke.py --source-root . --binary target/release/titan --work-parent target/velocity-smoke --through 4 --voters 3 --generation
```

All three fixed voters start from offline-migrated V4 data and use the pipeline.
The native probe confirms bounded active streams, correct guarded effects,
checkpoint selection, replacement leadership, former leader rejoin, and matching
SQL state after a full cold reopen. It does not enable single-voter group commit
in this three-voter topology. This is a composition check, not a benchmark;
the lane's isolated loopback observations are archived separately.
