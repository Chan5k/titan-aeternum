# BLACKOUT S1 | optional fresh native G1, instrumented single voter

This is a separate qualification lane. An archived pass from `archived_g1.py`
is not a run of this protocol. Do not mix the following hooks build with the
unmodified release used for timed campaigns. No timing claims from this lane.

## Preconditions and rejection gates

- Verified input checkout and approved G1 source hashes. Linux or WSL Ubuntu
  on a disk-backed Linux filesystem; loopback; Python >= 3.10; Rust/Cargo
  compatible with the pinned lockfile; existing offline dependency cache.
  Reserve enough memory and disk for a separate release build and the native
  engine's checkpoint reservations. No concurrent measured trials.
- Build with **both** test-only hooks. No environment-controlled hooks in
  the default release. Never deploy this binary. Use a fresh results directory
  each attempt; preserve any partial trial as incomplete, never overwrite it.
- Run the hook-oracle identity corruption test. Run all four native generation
  arms and five earlier cuts. Require every process to exit successfully,
  explicit completion events, fresh driver/executable hashes, all barriers and
  checks, canonical commitment at every cut, retained receipt semantics and
  recovery convergence. Reject unrelated output, changed commands, missing
  cuts or any accepted negative control.
- Require the independent Python model to recompute the expected protected
  FIFO, outcomes, image bytes, digests and fences from its own authored
  schedule. The in-tree Rust oracle shares the engine and is not independent
  verification. This Python program checks reported stopped-state commitments,
  not a second copy of disk or fresh wire capture; a report alone cannot
  prove freshness. Retain the command log and digests for every trial.
- These are process crashes during controlled test-only gates, not device
  power loss, all filesystem behaviors, multi-voter grouped commit, or an
  exhaustive proof of durability.

## Commands

From the checkout root containing `Cargo.toml`, set `checker` to the absolute
path of this directory and `runs` to an existing absolute output parent outside
the checkout. Each invocation creates a distinct run root.

```bash
set -euo pipefail
umask 077
: "${checker:?oracle directory}" "${runs:?output parent}"
test -f "$checker/fresh_g1.py"
test -d "$runs"
run=$(mktemp -d "$runs/g1-fresh.XXXXXXXX")
printf 'G1 run directory: %s\n' "$run"
mkdir "$run/work"
export CARGO_TARGET_DIR="$run/hooks-build" CARGO_INCREMENTAL=0
features=velocity-group-test-hooks,velocity-checkpoint-test-hooks
bin="$CARGO_TARGET_DIR/release"
{
  date -u
  rustc -Vv
  cargo -V
  python3 -V
  df -T "$run"
  sha256sum -c evidence/velocity-group/g1/run.sha256
  sha256sum "$checker"/{verify,archived_g1,fresh_g1}.py
} >"$run/preflight.log" 2>&1
cargo build --offline --locked --release --features "$features" \
  --bin titan --example velocity_group_replay >"$run/build.log" 2>&1
cargo test --offline --locked --release --features "$features" \
  --example velocity_group_replay >"$run/example-test.log" 2>&1
sha256sum "$bin/titan" "$bin/examples/velocity_group_replay" >"$run/executables.sha256"
python3 -B tests/velocity_group_generation_live.py \
  --binary "$bin/titan" --oracle "$bin/examples/velocity_group_replay" \
  --work-parent "$run/work" >"$run/native.jsonl" 2>"$run/native.stderr"
python3 -B tests/velocity_group_live.py --binary "$bin/titan" --cuts \
  --work-parent "$run/work" >"$run/prior-cuts.jsonl" 2>"$run/prior-cuts.stderr"
python3 -B "$checker/fresh_g1.py" . "$bin/titan" "$bin/examples/velocity_group_replay" \
  "$run/native.jsonl" "$run/prior-cuts.jsonl" >"$run/independent.json"
sha256sum -c "$run/executables.sha256"
(cd "$run"; sha256sum *.log *.jsonl *.stderr independent.json executables.sha256 > run.sha256)
cat "$run/independent.json"
date -u
```

Record the checkout identity separately, preserve command exit statuses,
and inspect captured files for private data before sharing. Exclude target
artifacts, temporary node data, machine-specific paths and credentials from
publication. Keep the original raw captures unchanged for local audit.
