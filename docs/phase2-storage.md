# TITAN Phase II: storage and transaction evidence

## Independent findings

I tested the copied baseline before changing its executor. Three new cases failed and the interleaved-writers case passed. The failures were induced through the public byte store with **valid storage checksums**; they demonstrate semantic recovery gaps, not spontaneous power-loss corruption or an observed field incident.

| Falsification | Baseline | Phase II |
|---|---|---|
| Delete an outcome referenced by the durable retry window | Reopened; retry would subsequently hit a fatal I/O error | Reject at open |
| Alias two receipt IDs onto one log index | Reopened with the wrong cached response mapping | Require strictly increasing, nonzero indexes and validate outcomes at open |
| Set the visible head to image zero while keeping a nonzero commit epoch | Reopened with an empty database at a nonzero epoch | Reject inconsistent epoch/head and active-base metadata |
| Interleave two overlapping writers and an earlier snapshot reader across checkpoint/reopen | One commit, one serialization failure; reader retained old state | Same |

New receipt records bind normalized response bytes to a SHA-256 digest; this also catches validly encoded but substituted responses. Legacy records without that field remain decodable until their FIFO eviction; their original bytes cannot retroactively be authenticated. These checks are internal consistency guards, not authentication of data against a malicious storage administrator. The window remains 128 distinct tagged requests. There is no exactly-once claim beyond that.

## What changed

- **Logical state transfer.** Engine snapshots encode a versioned magic, length-prefixed metadata, nonzero reachable images in index order, durable receipts in FIFO order and a SHA-256 trailer. The image set includes committed state, active transactions' original/current branches and savepoints, not only visible rows. Source and recipient need not share page placement. The receiver checks the envelope, expected index, canonical image encoding and database invariants, validates receipts, rejects rollback and rejects equal-index disagreement. Equal, byte-identical installs are no-ops. It publishes only after one atomic storage batch has stored the replacement records and tombstones. A torn-frame test uses eleven cuts of an actual installation WAL with its old fence, not a physical power cut. The node must durably publish the Raft-side snapshot first and reconcile an older engine on startup. The independent layer does **not** make two stores atomic by itself.
- **Write amplification.** Large immutable images use a TITCHK01 manifest and content-defined blocks (8–64 KiB, possibly shorter final block), keyed by SHA-256. A rolling Gear hash only chooses boundaries. Editing bytes can shift later data without invalidating the entire suffix. A batch writes newly needed blocks and the manifest and drops only blocks absent from all remaining versions. No revision chain is needed to reconstruct an image. Load checks lengths, order via the whole-image digest, and individual content hashes. Raw old images remain readable and migrate on a subsequent write; Phase I binaries do **not** understand Phase II chunk manifests. Physical snapshots and WAL space are reclaimed at checkpoint.
- **Indexed reads.** The node can call read_committed only after the current-term quorum barrier and required apply point. The method is deliberately not a network read protocol by itself. It rejects tagged/session commands and anything the SQL parser does not recognize as a read, using only the committed image and producing no retry receipt or durable mutation. Local timing below omits the quorum, transport and client; it is not cluster throughput. On the prior logged path, an indexed lookup paid durable metadata, WAL and fence updates even without a row mutation. The profile samples confirm that the B-tree lookup alone does not explain end-to-end delay.
- **Observability.** last_local_apply and storage.last_local_write are the latest successful local timings in microseconds, not replicated values or whole-cluster percentiles. Correlate each by index or storage sequence. Small stages can round down to zero. A checkpoint does not represent a new applied entry. The replicated reads counter does not count unlogged reads. data_sha256 covers the visible database only; a matching value does not establish equality of private transaction state.

## Reproduction

Use an isolated copy on a disk-backed filesystem, outside any live data directory. On Linux the default /tmp may be a RAM-backed tmpfs. Set TMPDIR to a writable disk-backed location first. Each test creates and removes its own directory.

```sh
export TMPDIR="$PWD"
df -T "$TMPDIR"
rustc --version
cargo test --locked --release -j2 --test phase2_storage --test storage -- --test-threads=2
cargo test --locked --release -j2 --lib tx::
cargo test --locked --release -j2 --test phase2_storage_profile -- --ignored --nocapture --test-threads=1 hundred_k
cargo test --locked --release -j2 --test phase2_storage_profile -- --ignored --nocapture --test-threads=1 million
```

For baseline comparison, use an **independent disposable copy** of the original project and run `cargo test --locked --release --test tx_amplification -- --ignored --nocapture`. The two 100k probes use the same schema, deterministic values, order, SQL text, tagged IDs and 100 batches of 1,000 for the reported WAL measurements. The original does not have the new read path. No baseline process or live cluster data directory is required. 

Evidence: `evidence/phase2-storage-tests.txt` (11 new and 9 existing storage tests; the two manual profiles there are executed separately), `evidence/phase2-storage-hundred_k.txt` and `evidence/phase2-storage-million.txt`. The initial smoke tests used the VM's default temporary storage. The two measured profiles explicitly used the workspace ext4 virtual block device with normal sync calls; neither can certify host power-loss behavior. Release Rust 1.100.1, Linux x86-64, shared VM; concurrent engineering work can affect wall times. The recorded million-row sample used the compiled test binary under a 180-second timeout and 1,835,008 KiB virtual memory limit; the wrapped command also sampled filesystem free space every 250 ms.

## Observations

| Single-engine measurement | 100,000 | 1,000,000 |
|---|---:|---:|
| Rows per statement × statements | 1,000 × 100 | 10,000 × 100 |
| Insert wall time, includes parameter construction | 1.282 s | 13.875 s |
| WAL bytes before UPDATE (includes CREATE) | 7,229,393 | 40,148,108 |
| One-row UPDATE WAL increment | 58,245 B | 101,282 B |
| One-row UPDATE wall time | 24.999 ms | 240.444 ms |
| Checkpoint bytes | 3,428,352 | 34,750,464 |
| Checkpoint / reopen | 12.017 / 53.269 ms | 44.013 / 506.369 ms |
| Logical snapshot bytes | 3,377,438 | 34,305,286 |
| Logical snapshot export | 9.288 ms | 102.400 ms |
| Peak process RSS | 50,924 KiB | 478,664 KiB |
| Local committed lookup p50 / p99 (2,048 samples) | 4.54 / 41.29 µs | 5.11 / 24.27 µs |
| Tagged logged apply p50 / p99 (64 samples) | 1.180 / 3.433 ms | 0.952 / 7.917 ms |

These are single observations, not throughput promises. Logged p99 is the maximum of 64 nearest-rank samples. The test reopens after checkpoint, verifies COUNT(*), and checks every probe against the generated function, including the updated key. The lowest observed free space during the million-row run was 18,092,784 KiB on the shared volume. The 100k **baseline** measured on the copied source under Windows Docker was 168,564,867 B WAL and a 3,345,580 B update (2.170 s insert, 30.264 ms update). Phase II emitted ~23.3× fewer WAL bytes on that ingest and ~57.4× fewer on that update. Do not compare the wall times as speedups across hosts. A practical upper bound still depends on change size, chunk boundaries, tagged result sizes, number of active versions and physical checkpoint policy.

The 1M UPDATE spent 103.908 ms encoding the logical image, 49.336 ms hashing and chunking, 41.317 ms on SQL plus receipt handling, 43.538 ms publishing/drop, and only 1.676 ms in the durable store. Chunking reduces disk traffic but does **not** remove whole-catalog serialization or table copy-on-write. A true row/page-level persistent index with incremental integrity metadata would be needed to remove these linear costs. The last logged read in the same run spent 638 µs appending/syncing the WAL and 107 µs writing/syncing the fence versus 8 µs executing and constructing the receipt. Percentiles of the final read stage cannot be inferred from that single sample.

**10 million was not attempted.** One million already reached ~467 MiB peak in a single engine without the full node. Linear scaling of incremental peak RSS above cold start, (478,664 − 2,688) KiB × 10, gives ~4.54 GiB per engine or ~22.7 GiB for five before Raft, TLS, additional snapshots or concurrency. This exceeds the configured 512 MiB/node and the shared VM capacity. The 512 MiB Raft transfer cap, in-memory images, full logical export and 1 GiB storage batch ceiling are separate constraints, not evidence that a 10M database fits. No 10M performance is claimed.
