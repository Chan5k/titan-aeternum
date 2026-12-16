# TITAN local checkpoint generations: verification

See [architecture and limits](../../docs/core-checkpoint-generations-design.md). All inputs are synthetic; the storage operations and separate native processes are real. No service access, dependencies, databases or binaries are included. Transcripts replace workspace path prefixes only. Verification hashes demonstrate consistency, not third-party signatures or power-loss certification.

## Accepted local evidence

| Check | Result and evidence |
|---|---|
| Rust suite | [206 passed, zero failed, nine pre-existing manual ignores](release-summary.json), on release, all targets; raw [log](release-all-targets.log) |
| Concurrent fixed cut | Native test pauses builder after the first real record, requires update/delete/insert acknowledgments while blocked, reads only the resulting physical pages, proves fixed state and reopens twice. See checkpoint_generation.rs tests. |
| Process interruption | [16 native crash histories, 18 SIGKILLs, 22 suffix ACK events and 64 state-hash checks](crash-verification.txt); [raw trace](crash-raw.log); independent verifier refused all 19 negative controls |
| Integrity and limits | Wrong selected checkpoint, wrong store identity, missing/damaged WAL, torn unacknowledged active tail, stale/foreign preparation, stage substitution, budget refusal, saturation and retries are tested in the release log |
| SQL V3 | [Two tests](engine-v3-regression.log) compare exact published page bytes to a third synchronous oracle and exact logical snapshots to the continuing V3 control; checks receipts, eviction, unique handoff, abort and reopening |
| Retained PR #2 gates | Fresh candidate B1: 1,004 exact comparisons [raw](pr2-b1.jsonl.gz), [independently reconstructed](pr2-independent-snapshot-oracle.json). B2: [run 1](pr2-b2-1.jsonl.gz), [run 2](pr2-b2-2.jsonl.gz), [run 3](pr2-b2-3.jsonl.gz), each three loopback voters at index 224 with exact equal canonical digests. [Separate trace verifier](pr2-independent-trace-verification.json). The new layout is not enabled in these native server regression runs. |
| Compatibility | [Actual archived previous executable](layout-compat.jsonl) opened two legacy cases and refused three generation cases without changing observed engine files; new Engine reopens exact state; old backup path also refuses generation input |
| Physical structure | Raw latencies, budgets, inventories and process-memory samples at [10,000](physical-10000.json), [100,000](physical-100000.json) and [1,000,000](physical-1000000.json) records; three reopen-and-compare cycles each |

Physical Store samples were collected with regular durability synchronization. Each cycle completed 128 foreground writes entirely within the timed worker interval (1,152 over nine cycles); a separate deterministic test proves actual work was in progress. At 1,000,000 records the three observed capture durations were 66–84 μs, worker build 0.78–1.01 s, and publication 34.8–68.6 ms. Capture is not publication. Old-index disposal remains on the writer and may dominate publication at larger sizes; the measurements do not separate that cost or isolate worker-exclusive RSS. No claim is made for client latency, capacity beyond the tested sample, physical power loss, other filesystems/operating systems, native background scheduling or distributed checkpoint performance. The previous checkpoint benchmark's “random” description should be interpreted as its actual fixed-stride key trace; original evidence is retained unchanged.

## Reproduce

From the repository root on Linux, using a local Rust toolchain, Python 3, sufficient memory/disk, and available loopback ports:

    set -e
    d=evidence/checkpoint-generations
    cargo test --locked --release --all-targets --no-fail-fast
    cargo test --locked --release --lib storage::phase5_failpoints::checkpoint_generation::interrupted_generations_preserve_suffix -- --exact --nocapture --test-threads=1 > /tmp/titan-checkpoint-crash.log
    python3 -B tools/verify_checkpoint_generation_evidence.py /tmp/titan-checkpoint-crash.log --self-test
    python3 -B tools/verify_checkpoint_generation_evidence.py "$d/crash-raw.log" --self-test
    cargo test --locked --release --test core_checkpoint_generation_v3 -- --nocapture --test-threads=1
    cargo build --locked --release --examples
    for n in 10000 100000 1000000; do target/release/examples/core_checkpoint_generations "$n"; done
    cargo build --locked --release
    cargo test --locked --release --test core_incremental_snapshot_equivalence -- --nocapture
    tmp=$(mktemp -d)
    for n in 1 2 3; do
      python3 -B tests/core_incremental_representation_live.py --binary target/release/titan --work-parent "$tmp" > "$tmp/pr2-b2-$n.jsonl"
    done
    python3 -B tests/core_incremental_revision_verify.py --b1 "$d/pr2-b1.jsonl.gz" --b2 "$d/pr2-b2-1.jsonl.gz" --b2 "$d/pr2-b2-2.jsonl.gz" --b2 "$d/pr2-b2-3.jsonl.gz" --self-check
    python3 -B tests/core_incremental_b1_snapshot_oracle.py --b1 "$d/pr2-b1.jsonl.gz" --all

For compatibility, build the previous binary from the exact merged base commit in a **different checkout** or use a retained copy; run the following from the new checkout:

    cargo run --locked --release --example checkpoint_layout_compat -- /path/to/old/release/titan

The archived previous binary used for the reported run has SHA-256 68ba45aea68b4ea5b911667379510174f01b424d4d205d9987aa84edac763db6. Local rebuilds can differ by toolchain and path; [execution environment](runtime-environment.txt) and candidate binary hash in [release summary](release-summary.json) identify this run. Phase 3 backup compatibility is **not** claimed: refusal is deliberate.
