# G1 · Recovery of a split group over selected V4 pages

**Passed in the bounded fixture below.** This is a developer-run process-kill
experiment on a single native voter. It does not establish hardware power-loss
safety, multi-voter grouping, independent approval or production readiness.

Base: PR #7 `db1e1eba0b84c0babb543bb9dced1187d9ad0a27`, tree
`2393703e8d34c8a3607281346b15349c9822064b`, plus the two feature-gated
instrumentation changes, [driver](../../../tests/velocity_group_generation_live.py)
and [oracle](../../../examples/velocity_group_replay.rs) in this revision.
[Run hashes](run.sha256) bind the changed inputs, shared Python helpers,
lockfile and evidence. The two JSONL files also identify the executables.

## Observations

Each arm starts from a fresh authenticated loopback node, not a copied
fixture. The driver validates a guarded V3 mutation in the WAL, stops the
node, runs `titan migrate-metadata`, enables background generations and
fills the 128-entry guarded FIFO. An explicit `engine_checkpoint` must
finish publication and retirement at logical index 132, physical Engine
sequence 133. The extra migration write is not a Raft entry.

The actor waits before collection. Each of the next eleven clients is
sent only after the previous enqueue was observed via the length of the
private `collect.ready` file. The driver then releases this backlog of
12 requests with zero configured group wait. One Journal frame (sequence
134) commits entries 133–144. At a 4,096-byte Engine payload budget, the
acknowledged control writes two frames: 134 (entries 133–139, 4,015 bytes)
and 135 (140–144, 2,041 bytes). Admission at 133, 136, 139, 142 evicts
receipts 4, 6, 7, 8. Entry 136 is a duplicate-primary-key rejection; its
retry at 140 crosses a frame boundary. Other entries include retained
retries, changed-body conflicts, an evicted ID and noncommuting updates.

| Arm | Engine sequence / applied at cut | After first ordinary replay entry | At logical 144 before new election | At logical 166 |
|---|---:|---:|---:|---:|
| Acknowledged control | 135 / 144 | not needed | 135 | 157 |
| Journal durable only | 133 / 132 | 134 / 133 | 145 | 167 |
| Between Engine frames | 134 / 139 | 135 / 140 | 139 | 161 |
| All Engine frames durable, no replies | 135 / 144 | not needed | 135 | 157 |

At each armed barrier all 12 sockets must stay unreadable for 50 ms.
The three unacknowledged cuts require SIGKILL and no buffered reply bytes
after death. The control instead releases its last gate and checks every
indexed reply. Where a suffix is missing, two further kills stop ordinary
startup replay after its first and final durable frame, before listening
or voting. The Journal must remain byte-identical across those interruptions.

[Raw G1 trace](native.jsonl): 16 stopped-state comparisons across four
arms, not 16 separate test cases. The driver verifies the selected manifest,
page digest, segment identity, frame checksums, both alternating fences,
all Journal entries against independently ordered public commands, and
each V4 applied-index record, seal presence, receipt insertion and eviction.
The Rust oracle opens a copy of the stopped Engine and compares all exported
canonical bytes against serial nonincremental replay. A separate FIFO
model checks retained indices, IDs, order and command hashes. The serial
control shares TITAN's evaluator; this is not an independent SQL engine.
The `public-history` event contains the synthetic schedule; `arm-pass`
includes its SHA-256 over compact sorted-key JSON.

All arms match before the next election at index 144 (73,610 bytes,
SHA-256 `40e0cba676c5debc7246bd6429371ca11dde466e46b941ba63149a7c639f5e58`).
After election the driver retries the burst and four evicted IDs, checks
the oldest survivor, then reopens and retries again. The quorum-read
balance stays 265. Logical snapshots match at 162 and 166 despite the
different physical sequences above. [Negative control](oracle-test.txt)
rejects a changed retained identity with unchanged row values; the
[existing five native cuts](prior-cuts.jsonl) also passed.

## Reproduce from the repository root

Linux on disk-backed ext4, Python 3.12.16, Rust/Cargo 1.100.1, release,
incremental compilation off. Omit `--offline` to populate a cold Cargo
cache. Keep the hooks binary confined to disposable local tests. The
existing Rustls provider deprecation warning remains.

```sh
set -eu
sha256sum -c evidence/velocity-group/g1/run.sha256
export CARGO_INCREMENTAL=0
export CARGO_TARGET_DIR="$(mktemp -d "$PWD/g1-build.XXXXXXXX")"
work="$(mktemp -d "$PWD/g1-work.XXXXXXXX")"
features=velocity-group-test-hooks,velocity-checkpoint-test-hooks
cargo build --offline --locked --release --features "$features" --bin titan --example velocity_group_replay
cargo test --offline --locked --release --features "$features" --example velocity_group_replay
bin="$CARGO_TARGET_DIR/release"
python3 -B tests/velocity_group_generation_live.py --binary "$bin/titan" \
  --oracle "$bin/examples/velocity_group_replay" --work-parent "$work"
python3 -B tests/velocity_group_live.py --binary "$bin/titan" --cuts --work-parent "$work"
rmdir "$work"
```

Expect `{"check": "complete", "result": "pass"}` from both drivers.
Build paths, generated storage IDs, selectors, physical hashes and timings
may vary. Row values, retained IDs, logical hashes and the frame boundaries
above are assertions for this revision, not general format guarantees.
