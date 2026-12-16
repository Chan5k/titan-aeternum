#!/usr/bin/env bash
# TITAN CORE qualification runner. Scope: one Linux checkout, not a deployment.
# Reproducible recipe and observed byte digests, not a signed build attestation.
set -Eeuo pipefail
export LC_ALL=C TZ=UTC
umask 077

usage() {
  cat <<'HELP'
Usage: bash tools/core_qualify.sh [options]

Build and test the current TITAN source on Linux. No deployment, secrets,
running clusters, or existing database directories are needed. Rust tests
can start their own subprocesses and bind ephemeral loopback ports.

  --offline             Require cached locked dependencies (Cargo --frozen)
  --heavy               Also run explicitly ignored tests, serially
  --scale-rows N        Phase III scale rows in --heavy (default: 100000;
                         100000..10000000 in steps of 50000)
  --baseline-rows N     Phase IV baseline rows in --heavy (default: 10000;
                         10000, 100000, 1000000, or 10000000)
  --disposable          Also run fresh local replicated-point, process-kill
                         and bounded SQL-equivalence harnesses (Python 3)
  --output DIR          Create a NEW evidence directory (parent must exist)
  --target-dir DIR      Cargo build directory (default: target/core-qualify)
  --expect-rustc HASH   Require exact full compiler commit hash from rustc -vV
  -h, --help            Print this usage

Use a fresh checkout, explicitly pinned compiler/native tools, and a fresh
target directory for independent rebuild comparisons. This runner records
source and binary SHA-256, tool versions, stage commands and stage outcomes.
These are measurements, not guarantees of bit-for-bit reproducibility across
hosts. Cargo's lock/offline modes do not isolate arbitrary build scripts;
enforce network isolation separately in CI where required.
HELP
}
die() { printf 'core-qualify: %s\n' "$*" >&2; exit 2; }
utc() { date -u '+%Y-%m-%dT%H:%M:%SZ'; }
value() { [[ $# -ge 2 && -n "$2" && "$2" != --* ]] || die "$1 needs a value"; }

offline=0 heavy=0 disposable=0 output='' target='' expected=''
scale=100000 baseline=10000 size_override=0
while (($#)); do
  case "$1" in
    --offline) offline=1; shift ;;
    --heavy) heavy=1; shift ;;
    --disposable) disposable=1; shift ;;
    --output) value "$@"; output=$2; shift 2 ;;
    --target-dir) value "$@"; target=$2; shift 2 ;;
    --expect-rustc) value "$@"; expected=$2; shift 2 ;;
    --scale-rows) value "$@"; scale=$2; size_override=1; shift 2 ;;
    --baseline-rows) value "$@"; baseline=$2; size_override=1; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) die "unknown argument: $1" ;;
  esac
done
[[ $(uname -s) == Linux ]] || die 'use Linux or WSL with native Linux directories'
[[ "$scale" =~ ^[1-9][0-9]{5,7}$ ]] &&
  ((scale >= 100000 && scale <= 10000000 && scale % 50000 == 0)) ||
  die 'invalid --scale-rows'
case "$baseline" in 10000|100000|1000000|10000000) ;; *) die 'invalid --baseline-rows';; esac
((heavy || !size_override)) || die 'row options require --heavy'
[[ -z "$expected" || "$expected" =~ ^[a-f0-9]{40}$ ]] || die 'invalid compiler commit SHA'
for tool in cargo rustc cc ld sha256sum find sort xargs tee mktemp cmp realpath df; do
  command -v "$tool" >/dev/null || die "required tool not found: $tool"
done
if ((disposable)); then
  command -v python3 >/dev/null || die 'Python 3 is required for --disposable'
fi

repo=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)
[[ -f "$repo/Cargo.toml" && -f "$repo/Cargo.lock" && -d "$repo/src" ]] ||
  die 'place this runner at tools/core_qualify.sh in the TITAN checkout'
if [[ -n "$output" ]]; then
  [[ "$output" == /* ]] || output="$PWD/$output"
  # mkdir (not -p) prevents mixing stale measurements into a new run.
  mkdir -- "$output" || die 'evidence directory must be new with an existing parent'
  out=$(realpath -- "$output")
else
  out=$(mktemp -d -- "${TMPDIR:-/tmp}/titan-core-qualify.XXXXXXXX")
  out=$(realpath -- "$out")
fi
if [[ -n "$target" ]]; then
  [[ "$target" == /* ]] || target="$PWD/$target"
else
  target="$repo/target/core-qualify"
fi
mkdir -p -- "$out/tmp" "$target"
export CARGO_TARGET_DIR
CARGO_TARGET_DIR=$(realpath -- "$target")
[[ "$CARGO_TARGET_DIR" != "$out" && "$CARGO_TARGET_DIR" != "$out/"* ]] ||
  die 'keep the build directory separate from the evidence directory'
export TMPDIR="$out/tmp"

current='configuration'
printf 'stage\tstarted_utc\tfinished_utc\texit_status\tcommand_bash_escaped\n' > "$out/stages.tsv"
printf 'Evidence: %s\n' "$out"
finish() {
  local rc=$?
  trap - EXIT
  local outcome=passed
  if ((rc != 0)); then outcome=failed; fi
  {
    printf 'outcome=%s\nexit_status=%s\nlast_stage=%s\n' "$outcome" "$rc" "$current"
    printf 'finished_utc=%s\n' "$(utc)"
  } > "$out/result.txt"
  printf 'Core qualification %s (%s). Evidence: %s\n' "$outcome" "$rc" "$out" >&2
  exit "$rc"
}
trap finish EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
run() {
  current=$1
  shift
  local started escaped rc
  local -a status
  started=$(utc)
  printf -v escaped '%q ' "$@"
  : > "$out/$current.log"
  printf '\n[%s] %s\n' "$current" "$escaped"
  if "$@" 2>&1 | tee "$out/$current.log"; then
    status=("${PIPESTATUS[@]}")
  else
    status=("${PIPESTATUS[@]}")
  fi
  rc=${status[0]}
  if ((rc == 0)); then rc=${status[1]}; fi
  printf '%s\t%s\t%s\t%s\t%s\n' "$current" "$started" "$(utc)" "$rc" "$escaped" >> "$out/stages.tsv"
  return "$rc"
}

cd -- "$repo"
# Do not let another TITAN task enter test worker paths or choose data locations.
for name in $(compgen -e); do
  if [[ "$name" == TITAN_* ]]; then unset "$name"; fi
done
export TITAN_SCALE_ROWS="$scale" TITAN_BASELINE_ROWS="$baseline"
export PROPTEST_CASES=10000 PROPTEST_RNG_SEED=6300
# Build the host binary, not a target selected via the caller's environment.
unset CARGO_BUILD_TARGET CARGO_ENCODED_RUSTFLAGS RUSTFLAGS RUSTDOCFLAGS
unset RUSTC_WRAPPER RUSTC_WORKSPACE_WRAPPER RUSTC RUSTDOC
rust_version=$(rustc -vV)
host=$(sed -n 's/^host: //p' <<< "$rust_version")
actual=$(sed -n 's/^commit-hash: //p' <<< "$rust_version")
[[ "$host" == *linux* && "$host" =~ ^[a-zA-Z0-9_.-]+$ ]] || die 'invalid Linux Rust host'
[[ -z "$expected" || "$actual" == "$expected" ]] || die 'Rust compiler commit does not match the pin'
cargo_options=(--release --target "$host" --color never)
if ((offline)); then
  cargo_options+=(--frozen)
  export CARGO_NET_OFFLINE=true  # Also reaches invoked Python harnesses.
else
  cargo_options+=(--locked)
fi

sources() {
  local -a roots=(Cargo.toml Cargo.lock src tests examples tools/core_qualify.sh)
  local file
  for file in build.rs rust-toolchain.toml rust-toolchain .cargo/config.toml .cargo/config; do
    if [[ -f "$file" ]]; then roots+=("$file"); fi
  done
  if ((disposable)); then
    roots+=(tools/phase5_replicated_witness.py tools/phase5_failpoints.py)
  fi
  # Scope: repository build/test inputs, not external Cargo configs/registries.
  # Raw bytes are hashed (not normalized to LF).
  find "${roots[@]}" \( -name target -o -name __pycache__ -o -name .git \) -prune -o -type f -print0 |
    sort -z | xargs -0r sha256sum
}
{
  printf 'schema=titan-core-qualification/v1\nstarted_utc=%s\n' "$(utc)"
  printf 'source_root=%q\ncargo_target_dir=%q\nrust_host=%s\n' "$repo" "$CARGO_TARGET_DIR" "$host"
  printf 'offline=%s\nheavy=%s\ndisposable=%s\n' "$offline" "$heavy" "$disposable"
  printf 'scale_rows=%s\nbaseline_rows=%s\nproptest_cases=%s\nproptest_seed=%s\n' \
    "$scale" "$baseline" "$PROPTEST_CASES" "$PROPTEST_RNG_SEED"
  if command -v git >/dev/null && toplevel=$(git rev-parse --show-toplevel 2>/dev/null) &&
    [[ "$(realpath -- "$toplevel")" == "$repo" ]] && commit=$(git rev-parse HEAD 2>/dev/null); then
    printf 'git_commit=%s\n' "$commit"
    if git diff --quiet HEAD -- && [[ -z $(git ls-files --others --exclude-standard) ]]; then
      printf 'git_worktree=clean\n'
    else
      printf 'git_worktree=changed-or-unavailable\n'
    fi
  else
    printf 'git_commit=unavailable\n'
  fi
  printf 'kernel='; uname -smr
  printf '\n[Rust]\n%s\n' "$rust_version"
  cargo -vV
  printf '\n[Native tools]\n'
  cc --version
  ld --version
  if ((disposable)); then python3 --version; fi
  printf '\n[Test filesystem]\n'; df -T -- "$TMPDIR"
} > "$out/metadata.txt"
sources > "$out/source-before.sha256"
printf '\n[Source manifest]\n' >> "$out/metadata.txt"
sha256sum -- "$out/source-before.sha256" >> "$out/metadata.txt"

run build cargo build "${cargo_options[@]}" --bins --examples
bin="$CARGO_TARGET_DIR/$host/release"
(
  cd -- "$bin"
  sha256sum -- titan examples/phase2_pg_sql examples/phase5_replicated_points examples/phase5_research
) > "$out/artifacts.sha256"
run rust cargo test "${cargo_options[@]}" --no-fail-fast
run examples cargo test "${cargo_options[@]}" --examples --no-fail-fast
if ((heavy)); then
  run heavy cargo test "${cargo_options[@]}" --no-fail-fast -- --ignored --nocapture --test-threads=1
  run heavy-examples cargo test "${cargo_options[@]}" --examples --no-fail-fast -- --ignored --nocapture --test-threads=1
fi
if ((disposable)); then
  run replicated-points python3 -B tools/phase5_replicated_witness.py --binary "$bin/examples/phase5_replicated_points" \
    --trace "$out/replicated-points.jsonl" --work-parent "$TMPDIR"
  run process-kill python3 -B tools/phase5_failpoints.py --run --output "$out/process-kill"
  run sql-equivalence python3 -B tests/phase5_equivalence.py --adapter "$bin/examples/phase2_pg_sql" \
    --out "$out/sql-equivalence.json"
fi

current='source-and-artifact-stability'
sources > "$out/source-after.sha256"
run source-stability cmp -- "$out/source-before.sha256" "$out/source-after.sha256"
cd -- "$bin"
run artifact-stability sha256sum --check "$out/artifacts.sha256"

