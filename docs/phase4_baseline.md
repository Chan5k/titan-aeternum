# Phase IV | Legacy SQL baseline: what gets rewritten?

**Scope:** the inherited Phase III SQL engine only. A single process calls `Engine::apply` on an isolated local database. No client, transport, Raft replication or new record API participates. This is a falsification test of the existing SQL architecture, not a speedup claim for a different API.

## Findings

| Rows | Commit p50 (ms) | WAL (B) | WAL / 8 B | Image (B) | Encode (ms) | Hash + dedup (ms) | Durable store (ms) | Peak RSS (MiB) |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 10,000 | 3.329 | 28,336 | 3542.0x | 325,242 | 0.326 | 0.416 | 2.056 | 11.2 |
| 100,000 | 20.461 | 32,248 | 4031.0x | 3,348,783 | 4.444 | 4.493 | 2.504 | 87.8 |
| 1,000,000 | 219.679 | 75,375 | 9421.9x | 34,484,223 | 75.978 | 46.967 | 3.291 | 461.6 |
| 10,000,000 | 2210.197 | 516,887 | 64610.9x | 354,838,603 | 817.798 | 500.729 | 2.711 | 4133.0 |

Each row is a separate process. Medians use nine real, sequential, individually acknowledged SQL mutations; RSS is the process high-water mark including load, checkpoint and reopen. A run this small is a diagnostic, not a service-level latency distribution. The raw sample order and outliers are retained. The VM also hosted concurrent build/test work; this was not a dedicated machine or a cold-device benchmark.

**The ordinary SQL write path still fails the size-independence target.** At 10M rows, one changed integer cost 10.06x as much median time as at 1M. Of 516,887 median WAL bytes, 457,328 B came from the image manifest, versus 24,810 B in one new chunk and 34,312 B in transaction metadata. The 10M median write syscall payload was 520,983 B; Linux charged 524,288 B of writes. The durable storage span itself took only 2.711 ms. By contrast, the median hot point read was 5.999 microseconds.

The failure is not an index search problem. In `src/sql.rs`, `Access::choose` can find the point by primary key, but `Database::change` calls `Arc::make_mut` on a shared table whose `BTreeMap` still has to be copied. `Engine::apply` in `src/tx.rs` serializes and hashes the entire next image, then `Blocks::stage` in `src/storage/images.rs` cuts the image and hashes every chunk. Even when one new chunk suffices, the next manifest lists all of them. The old image also has to be released. None of those costs is avoided by a primary-key lookup. WAL deduplication is real but does **not** make this SQL write path incremental.

The stage timings are existing node-local wall-clock spans. Their sum need not equal external elapsed time: for example, cleanup on return is not inside the published spans. The verifier retains the per-sample gap in its summary. The median of a sum need not equal a sum of medians. Time spent in the execution/receipt span is not attributed exclusively to cloning.

## What was measured

- Table `ledger(id INTEGER PRIMARY KEY, bucket INTEGER NOT NULL, amount INTEGER NOT NULL)`; IDs 0 through N-1; bucket = id modulo 13; amount = (17 x id) modulo 173. Real parameterized inserts in batches of min(N, 100,000), then a real checkpoint. Fixture build time and pages are separate. Larger fixtures retain more load receipts; the frame-level metadata size is reported instead of pretending this is constant.
- Nine separate `UPDATE ledger SET amount=? WHERE id=?` requests on key 1234 set 900 through 908 with distinct stable request IDs. The 8-byte integer is the logical value denominator; ratios do not count SQL, transport, or key bytes as useful data. A hot key favors dedup/cache locality. All size tiers execute the same sequence. There is no intervening checkpoint or batched acknowledgement.
- External timing starts immediately before `Engine::apply` and ends when its nested success returns. WAL growth is the actual file-length delta, cross-checked against engine statistics. The test reopens the appended TWL1 frame, checks header/body CRCs, sequence, and footer, and counts image, metadata and new chunk bytes. A TITCHK01 manifest's image length is the represented JSON size, **not** bytes appended. The WAL and separate 4,096-byte commit fence both use `sync_all`. The process's `wchar` counter is checked independently against WAL plus fence.
- Linux `/proc/self/io` counters bracket apply, reopen, and the 2,048-read loop independently. `rchar_minus_probe` removes the previous proc read's own bytes; raw counters are retained. The test reads the WAL to inspect it only **outside** measured intervals. The aggregate, digest checks, and observer statistics do not run inside timed mutations. Linux write accounting can reflect block alignment and is not controller, NAND or journal-level write amplification.
- Reopen checks the applied index, logical digest, replay receipt, updated key, complete COUNT/SUM, and 2,048 indexed keys against independent arithmetic. Point-read latencies include building the local request. The captured first read plan must identify a primary-key scan. Reopen is not a cache flush; the warm loop is served from in-memory SQL images. All four warm loops showed zero adjusted syscall read bytes for 16,384 logical result bytes, whereas the 10M reopen read 780,250,051 bytes at the syscall layer. Zero Linux read counters would not establish zero RAM accesses, CPU cost or cold reads.
- No 100M result: the old image format limits encoded images to 1 GiB. Integer row keys alone are serialized as 17-character strings (`src/sql/eval.rs`), so 100M distinct keys exceed that limit even before values or delimiters. This limitation is specific to the inherited SQL format, not a measured result for any other engine.

## Abrupt-process checks

`tests/phase4_baseline_durability.rs` lets a child create a private database, checks exclusion of a second writer, then kills **that child only** upon observing its acknowledgement marker. Four Linux SIGKILLs cover an acknowledged additive update in the WAL, a checkpoint containing an uncommitted transaction and savepoint, a committed transfer in the WAL, and a checkpoint after the committed transfer. The parent verifies exact visible balances and the applied index, repeats the same increment under a new stream position to test receipt deduplication, and reopens again. In the savepoint case, the parent also observes the private state, rolls back to a partial transfer, verifies it is still invisible outside the transaction, completes it, and commits.

All four cases passed. This does not test power loss, controller write ordering, every intermediate syscall, or receipt expiry. It is not a proof of consensus safety.

## Reproduce

Linux, ext4 attached volume, Debian 13, kernel 6.18.64 x86_64, AMD EPYC 9V45 exposed to 9 vCPUs, 10,206,448 KiB RAM, no swap. Release build with Rust/Cargo 1.100.1, Cargo.lock, two build jobs, offline cached dependencies. The pre-existing rustls provider deprecation warning was not disabled. Source hashes in `evidence/phase4_baseline_sources.sha256` identify the inherited code and probes; compare against the original baseline checkout, since later edits may differ. No database or cluster state from an existing service is used.

From a disposable copy of the measured engine containing the three `tests/phase4_baseline*` files, use a disk-backed temporary directory with several GiB free. If dependencies are not already cached, populate Cargo's cache first. Do not compare elapsed time literally across machines.

```bash
set -euo pipefail
out="$(mktemp -d "$PWD/phase4-baseline-run.XXXXXX")"
mkdir -p "$out/tmp"
export TMPDIR="$out/tmp" CARGO_BUILD_JOBS=2
for n in 10000 100000 1000000 10000000; do
  TITAN_BASELINE_ROWS=$n cargo test --release --locked --test phase4_baseline \
    -- --ignored --nocapture --test-threads=1 2>&1 | tee "$out/phase4_baseline_$n.txt"
done
cargo test --release --locked --test phase4_baseline_durability \
  -- --nocapture --test-threads=1 2>&1 | tee "$out/phase4_baseline_durability.txt"
python3 -B tests/phase4_baseline_audit.py --evidence "$out"
```

To audit the shipped evidence without running the workload, run `python3 -B tests/phase4_baseline_audit.py`. It validates sample counts, independently recomputes expected ledger sums and medians, checks sequence and size identities, and rejects incomplete or contradictory results. Generated report: `evidence/phase4_baseline_summary.json`. The supplied text logs preserve probe and test output; only the local Cargo workspace path has been replaced with a relative marker.
