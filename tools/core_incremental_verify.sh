#!/usr/bin/env bash
# Rebuild and re-run qualification with an already built exact PR #1 release.
set -euo pipefail
export LC_ALL=C
if [[ $# != 4 ]]; then
  echo "usage: $0 BASELINE_BIN POSTGRES_BIN_DIR WORK_PARENT NEW_EVIDENCE_PARENT" >&2
  exit 2
fi
baseline=$(realpath -- "$1")
pgbin=$(realpath -- "$2")
work=$(realpath -- "$3")
parent=$(realpath -- "$4")
cd "$(dirname "$0")/.."
out=$(mktemp -d "$parent/titan-v3-qualification.XXXXXXXX")
export TMPDIR="$work"
rustc -vV > "$out/rustc.txt"
sha256sum Cargo.lock src/main.rs src/node.rs src/sql.rs src/sql/point.rs src/storage.rs \
    src/tx.rs src/tx/incremental.rs > "$out/source.sha256"
cargo build --locked --release 2>&1 | tee "$out/build.log"
bin=$(realpath -- "${CARGO_TARGET_DIR:-target}/release/titan")
sha256sum "$baseline" "$bin" > "$out/binaries.sha256"
cargo test --locked --release --all-targets --no-fail-fast > "$out/rust.log" 2>&1
cargo test --locked --release --lib storage::phase5_failpoints::incremental_sql::sql_crash_matrix \
    -- --exact --nocapture > "$out/crash.log" 2>&1
python3 -B -m unittest discover -s tests -p test_core_guarded_client.py -v > "$out/python.log" 2>&1
python3 -B tests/core_incremental_three_voter.py --binary "$bin" --work-parent "$work" > "$out/three-voter.jsonl"
read -r legacy_hash _ < <(sha256sum "$baseline")
read -r bin_hash _ < <(sha256sum "$bin")
python3 -B tests/core_incremental_cli_acceptance.py --binary "$bin" --legacy-binary "$baseline" \
    --sha256 "$bin_hash" --legacy-sha256 "$legacy_hash" > "$out/cli.jsonl"
python3 -B tests/core_incremental_pg_diff.py --binary "$baseline" --legacy-control --pg-bin "$pgbin" \
    --trace "$out/pg-baseline.jsonl.gz" --seed 61429 --count 2000 > "$out/pg-baseline.json"
python3 -B tests/core_incremental_pg_diff.py --binary "$bin" --pg-bin "$pgbin" \
    --trace "$out/pg-candidate.jsonl.gz" --seed 61429 --count 2000 > "$out/pg-candidate.json"
python3 -B tests/core_incremental_pg_verify.py "$out/pg-baseline.json" "$out/pg-candidate.json" > "$out/pg-compare.json"
python3 -B tools/core_incremental_bench.py --binary "$baseline" --mode baseline --work-parent "$work" \
    --rows 10000 100000 1000000 10000000 > "$out/bench-baseline.jsonl"
python3 -B tools/core_incremental_bench.py --binary "$bin" --mode incremental --work-parent "$work" \
    --rows 10000 100000 1000000 10000000 > "$out/bench-candidate.jsonl"
python3 -B tools/core_incremental_workloads.py --binary "$bin" --work-parent "$work" > "$out/workloads.jsonl"
python3 -B tools/core_incremental_report.py "$out/bench-baseline.jsonl" "$out/bench-candidate.jsonl" --workloads "$out/workloads.jsonl" > "$out/bench-compare.json"
python3 -B tests/core_incremental_bench_integrity.py --work-parent "$work" --binary "$bin" > "$out/bench-integrity.jsonl"
printf 'Evidence written to %s\n' "$out"
