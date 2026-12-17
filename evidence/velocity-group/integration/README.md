# Cumulative Stage 3 verification

The runtime tree in `tree` predates only this evidence and the Python harness.
The release binary digest is recorded in `release.sha256`. Linux default
`cargo test --locked --offline --all-targets` passed 242, failed 0, ignored 9.
For each JSONL trace, reproduce from the repository root:

```sh
cargo build --locked --release --bin titan
mkdir -p target/velocity-smoke
python3 -B tools/core_velocity_stack_smoke.py --source-root . --binary target/release/titan --work-parent target/velocity-smoke --through 3 --voters 1 --generation
python3 -B tools/core_velocity_stack_smoke.py --source-root . --binary target/release/titan --work-parent target/velocity-smoke --through 3 --voters 1 --generation --saturate-receipts
```

Actual native single-voter SQL: migrate V3 to V4, enable grouped durability
and generation checkpointing, drive concurrent and repeated guarded requests,
reopen the selected checkpoint, then verify bounded receipt FIFO behavior
separately. The first burst used 5 journal frames and 5 engine frames for 36
commands; the additional saturated burst used 18 and 18 for 144 commands.
Observed SQL state matched after each cold reopen. This is not a throughput
benchmark or a compound crash, power-loss, or multi-voter grouping claim.
