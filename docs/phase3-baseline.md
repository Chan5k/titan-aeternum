# Phase III | Independent backend baseline

**Scope.** The new Windows Git baseline was ba92e13e5b6e192b0cd824af1db1e0dc2b6da36b. I used an isolated Linux/ext4 directory, first pinning the prior Phase II executable, then separately rebuilding from the copy with offline locked Cargo. Both binaries have SHA-256 `4edf6bc4eaa5dd161028ee9d132eb21e64f29b5fa2f48a9f376f6f81ae2bf75c`. All 58 present files in the scoped source comparison matched the Windows Git blobs with CRLF normalized, including every Rust source/test, example and Cargo manifest; eight unrelated launch/other tools were absent and not used. No Docker or existing database was touched. This verifies the pre-Phase-III backend, not the integrated final system. One separately labeled query candidate comparison follows.

All filenames below are in `evidence/phase3-baseline/`. See `git-tree.txt`, `match.txt`, `env.txt`, `rebuilt.txt` and `checksums.txt`. Build paths in text logs are redacted; measured values are unchanged. Timings are local single-host observations on a shared machine, not a capacity guarantee. Durable tests used actual ext4 files and unchanged persistence settings, not physical power cuts.

## Findings and scope

- **Rebuild:** 94 passed, zero failed, including ignored large tests. Both 100k campaigns repeated the same seed IDs with/without compaction; the latter reproduced 739,046 compactions and 69,238 simulated installs. Seed 3394 converged at tick 173. See `release.log` and `seed-3394.json`. The rustls ring provider's deprecation warning remains.
- **Extended simulation:** 1,000,000 distinct seeds [0,1,000,000) with snapshots, zero failures, 72.175 s across three workers. This overlaps the smaller campaigns, **not** 1.2M unique IDs. 7,385,947 compactions, 692,124 installs, 961,137 failed stable writes, 470,890,077 deliveries. The driver invokes the existing production Raft core via `src/raft/simulation.rs`. `campaign.jsonl` records 100 disjoint blocks with SHA-256 over each seed (little-endian u64) and serialized Rust Result, plus a digest of sorted block records. It does not store a million full traces. This is a fixed five-voter simulated register with atomic stable-write failures, not real filesystem testing, clock leases, full SQL, membership changes, or formal proof.
- **Real five-process test:** `demo-61089ff0.jsonl`, `phase2-snapshot-native-e967ade1.jsonl`, `phase2-native-final-replicas.json`. An offline follower at log 3 installed snapshot 10 and caught up through 11, then restarted. A partitioned former leader could not serve the fenced read. 100,000 rows loaded at 37,445.1 rows/s (1,000-row batches). Leader 4 → 2 observed in 0.798 s. A minority write timed out, which alone is ambiguous; only the majority's value survived. Five-node restart plus verification 1.567 s, full ordered ledger and all 33 witness writes matched; total balance 200,000. After benchmarking all five committed/applied 544 with identical committed-image hashes. This hash is not a digest of all Raft and private transaction metadata.
- **Matched operation samples:** `phase2-indexed-read-comparison.json`. One-client logged SELECT 151.0/s (p50/p99 6.232/12.379 ms) vs quorum query 3,074.7/s (0.307/0.650 ms); eight clients 164.9/s (45.084/75.340 ms) vs 3,834.1/s (1.440/4.842 ms). Only 128 verified requests per point over warm loopback. Different receipt semantics, no sustained SLA, p95/max and full host utilization not recorded. The one-engine million-row storage test ingested in 15.136 s, peak process RSS 490,436 KiB, then reopened, checked row count and 2,048 point reads. One-row update cost 238.293 ms including 86.681 ms encoding and 51.089 ms hashing; it still serializes the whole logical image. Not replicated million-row evidence. At this footprint, linear projection of a 100M full image alone exceeds the 9.7 GiB runner; not attempted.
- **Concurrent failures:** `phase2-chaos-151ced211034.jsonl`, `fault-replay.json`, `fault-negatives.txt`. Live 123.432 s, four clients, 1,982 operations: 687 acknowledged transfers replayed exactly once in observed history, 165 conflicts, 1,130 checked reads, 178 immediate COMMIT replays. Five leader kills, five follower kills, six internal partition windows, full five-process kill and restart. Both accounts sum to 20,000,000; all converge through 5,883. Independent observation cross-checks and 12 edited histories rejected. This monotone workload cannot demonstrate general serializability or a permanent idempotency horizon.
- **Sharded ledger:** `shards.jsonl`, `shards-verification.json`. Nine real processes, three independent groups, 48 unique concurrent transfers (26 cross-shard on this seed), 12 concurrent snapshots, 57 receipts, nine coordinator cuts, two complete restarts, blocked read with missing participant quorum, 1,601,768 cents. Eight negative controls rejected. Serialized trusted ledger gateway, **not** transparent general SQL distribution or online voter replacement.
- **Independent raw protocol:** `wire_probe.py`, `wire-probe.jsonl`. No client library. Real three-voter restarts. A draft **survived privately** across checkpoint and SIGKILL: 1,123 in-session vs 1,000 committed. Rollback then removed it. A stale writer was rejected (40001), and replaying the committed transaction's ID after another restart returned the same receipt. Reusing the ID with different content failed. **Retry limit:** after 128 intervening request IDs, the same old increment executed again (980 → 981). This is an expected boundary of `src/tx.rs`, not permanent exactly-once delivery. Do not retry stale non-idempotent writes blindly. Old demo uses Python assertions (do not run it with -O); the new probe uses explicit checks. Disjoint writes can still conflict because writer validation covers a full database snapshot.
- **Mutation testing:** `mutation.py`, `mutants.jsonl`. Applied one controlled fault at a time to an isolated temporary source copy, checking the same named test against original then mutant. Three original checks passed and all three mutants compiled and failed the intended test: accepting a minority election, committing a prior-term quorum directly, and accepting a stale writer. This is three specific canaries, not mutation coverage of the full crate.
- **SQL baseline:** `pg-replay.txt` verifies 5,316 responses against saved PostgreSQL 16.15 answers. Earlier seven failures were from the pre-hardening corpus, not the current engine.

### Separate Phase III optimizer candidate

`oracle-first.json`, `oracle-first.jsonl.gz`, `oracle.py`: a real PostgreSQL **16.2** instance, ephemeral random loopback port and per-run SCRAM password, no persistent cluster. An initial Unix-socket startup was disallowed by this environment; the loopback run succeeded. Fresh PG answers matched the saved 5,316-case corpus. Four new setup statements + 2,500 sparse SELECTs (seed 27182818) brought the total to 7,820; **zero mismatches** against candidate query.rs SHA-256 `239802f9b01efa182306c3984f6375e3248e8b3b2bf449454116395018e42f00`, adapter `c0f8eab37f4c85cf0f56d64b194ef53b78e52c53c27b4b822000e87879afa7be`. Queries include nullable and absent keys, repeats, aliases, left/inner joins, CTEs, aggregates, filters and ordered limits. Each new read ran twice to expose the adapter's plan; counting statements, not repeated calls. All 2,500 selected indexed nested loops, 1,371 with unique probes, 1,265 with primary probes (overlap). Comparisons reuse `tools/phase2_pg_diff.py` semantics: ordered row values, affected counts, floating tolerance and selected error fragments. They do not establish full PostgreSQL compatibility or metadata equivalence.

## Reproduction

Use an isolated Linux checkout of the baseline with writable ext4, Python 3.12, Rust 1.100.1, Cargo dependencies cached and no other users of ports 9511–9515, 9521–9525 or 26191–26213. Copy the evidence directory from Phase III into the clean checkout. Some original hash checks require original line endings and the original PG traces in evidence/. Generated outputs may overwrite old benchmark files: run only in a **fresh copy**.

```bash
E=evidence/phase3-baseline
mkdir -p .native-data
export TMPDIR="$PWD/.native-data"
PROPTEST_CASES=10000 PROPTEST_RNG_SEED=6300 cargo test --offline --locked --release -j2 -- --include-ignored --nocapture
sha256sum target/release/titan
python3 -B tools/phase2_native.py --binary target/release/titan --records 100000 --ops 128
python3 -B tools/phase2_shards_native.py --base 26180 --binary target/release/titan --transfers 48 > shards-new.jsonl
python3 -B tools/phase2_shards_verify.py shards-new.jsonl
python3 -B tools/phase2_chaos.py --run-native --seconds 120 --seed 120705847309841
python3 -B -O tools/phase2_chaos.py --replay "$E/phase2-chaos-151ced211034.jsonl"
python3 -B -O tests/phase2_history_witness.py "$E/phase2-chaos-151ced211034.jsonl"
python3 -B -O "$E/wire_probe.py" target/release/titan
python3 -B -O "$E/mutation.py"
python3 -B tools/phase2_pg_verify.py --native
cp "$E/phase3_campaign.rs" examples/
cargo build --offline --locked --release -j2 --example phase3_campaign
target/release/examples/phase3_campaign 0 1000000 3 > campaign-new.jsonl
target/release/examples/raft_sim --snapshots 3394 > seed-new.json
```

For the new optimizer build, run these from its own checkout. To rerun with PostgreSQL, supply the directory containing initdb, pg_ctl, psql and postgres. The observed binaries came from pgserver 0.1.4 CPython 3.12 manylinux2014 x86_64 wheel (SHA-256 `1a5d07c61d51f2abfef4ef61e2ef5cd014b994f7e09de8d3c140d2cf370e84a8`), extracted to a private directory. Only the PostgreSQL CLI programs were used. The recorded answers alone suffice for the replay-only command.

```bash
E=evidence/phase3-baseline
cargo build --locked --release --example phase2_pg_sql
python3 -B -O "$E/oracle.py" --candidate . --prefix "$E/oracle-first"
python3 -B -O "$E/oracle.py" --candidate . --prefix oracle-new --pgbin "$PGBIN"
```

The runs pin source, commands, seeds and observations, not the OS scheduler. Only deterministic simulation block digests are expected to repeat exactly. External timings, election IDs, concurrent order and nonces may vary. Do not treat empirical tests as a proof of production readiness.
