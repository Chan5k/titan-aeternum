# Velocity 6 • bounded prepared reads and batch filtering

**Experimental, opt in:** set `TITAN_PREPARED_READS=1` before opening the
engine on each participating voter. Any other value leaves the old execution
path active. It is local configuration, not part of replicated state. No
migration is required. The scope is a **serial, quorum-confirmed** native
`query`, not a transaction, write, replica apply or a parallel-worker plan.
A separately enabled worker path may consume eligible reads before this path.

## What was measured first

The base is the checkpoint amendment `e61b9149a831d0ae9f5953164170dee65b202cad`
(tree `f15fe7672b11d67cf4f1330f66afd9ca3bb4c678`). This is **standalone**
lane evidence, not an integrated six-stage claim or approval. No edits to
the baseline engine were needed to run `examples/velocity_execution.rs`.

The preliminary 10,000-row run in `evidence/velocity-execution/baseline.jsonl`
measured ~0.65 µs per read-only parse and ~5 µs per in-process indexed read.
Our native path checks read-only grammar, then parses again in the interpreter.
The filtered COUNT/SUM took ~0.68 ms per in-process call. The recorded
representative plan scanned for 529 µs and aggregated for 115 µs. Its scan
built 3,424 individually allocated full-width rows with two discarded
slots set to NULL. These were reasons to remove repeated binding and avoid
materializing accepted rows, **not** to add query JIT. These measurements
are elapsed timings, not CPU profiles or measurements of an entire RPC.

## Invariants and limits

* The protocol still authenticates and checks table access on the actual
  request. The leader still requires an applied current quorum fence.
  Engine::read_committed still rejects transaction IDs, tagged retries,
  sessions and non-read statements **before** dispatching to the cache.
  There is no stored identity, grant, authorization decision, row, index
  pointer, result, parameter value or Arc to a table or image. Templates
  contain SQL identifiers and structural metadata, not literals or comments.
  Sharing a template between authorized readers grants no rights.
* The 16-entry FIFO is per engine. An entry requires at most 512 bytes of
  simple statement text, one parameter, one base table, at most 32 columns
  with names of at most 64 bytes, and at most 32 direct projection slots
  or the two specific aggregates below. Hits compare exact SQL bytes and
  the **entire ordered read layout** (names, kinds, primary/unique flags
  and nullability) to the current table. An incompatible layout or missing
  table evicts the entry, and the query must rebind or fail. No schema
  counter or pointer equality is assumed. Recreating an identical layout
  is safe: every probe reads the current committed table and indexes.
  Changes to defaults and foreign-key targets cannot affect these projections.
* `SELECT label, amount FROM ledger WHERE id=$1` and direct-column
  variants on a primary or UNIQUE key use a typed lookup with the same
  key encoding, index access and SQL equality check as the interpreter.
  Output is projected from the borrowed row in logical order (including
  duplicates), retaining the scan and result-size caps. Supported exact
  types are signed INTEGER, finite REAL, TEXT and BOOLEAN. Signed zero is
  normalized **only for index keys**, not returned values. NULL, other
  type combinations, wrong arity, comments, EXPLAIN, subqueries, expressions
  and other shapes go through ordinary evaluation or validation.
* `SELECT COUNT(*), SUM(amount) FROM ledger WHERE amount >= $1` is
  eligible for a non-unique INTEGER slot only, and the filter slot must
  be the SUM argument. Each chunk fills a 512-byte temporary integer
  column, applies a 64-bit validity/selection mask, and widens selected
  values to i128 **before** addition. NULL and stale tail lanes are masked.
  SUM on an empty selection is NULL, intermediate cancellation is exact,
  and only the final value is narrowed. The same 192 MiB logical scan
  cap still applies: selected rows carry just the INTEGER slot plus NULLs.
  A two-scalar result is always below the output limit. The current 64-lane
  choice is a portable bitmap size, not a claim of 64-wide SIMD or optimal
  hardware tuning. No unsafe code, target-specific instructions, GPU or JIT.
* Cache lookup is nonblocking. If the lock is busy or poisoned, no alternate
  permissions or snapshot are selected: the same immutable view is interpreted.
  The cache is lost on restart. A failed query can warm a physical plan but
  cannot publish rows, receipts, or durable state. The lock protects only
  volatile state, and is never held across network I/O or a consensus wait.
  A large batch scan still occupies the serial actor; this is not worker isolation.
* Status `engine.prepared_reads` is null when off. Otherwise `hits` counts
  eligible prior bindings, `prepared` counts new plans, and `indexed` and
  `aggregates` count **dispatches**, not successful queries or rows.
  `invalidated` is lazy layout rejection; `evicted` is FIFO overflow.
  `fallback` is best effort, excluding pre-validation failures and unobservable
  contention. A busy/poisoned stats read returns `available:false`.
  Operator detail and elapsed time can differ; EXPLAIN describes the interpreter,
  not a promised cache hit. The fused aggregate's runtime is inclusive of its scan.

## Evidence and counterevidence

Selected release tests with the opt-in flag: **167 passed, 0 failed, 4
existing ignored** (three large Raft simulations and one manual wide memory
test). This is not a count for all integrated code. Five tests added in
`src/sql/query/prepared/tests.rs` compare serialized SQL result bytes
excluding the physical plan, and exact errors, to the actual interpreter.
They exercise primary/unique keys of all types, duplicates, signed zero,
mixed and invalid parameter types, joins and complex fallback shapes,
reordered columns, dropped indexes, changed kinds, alternate snapshots,
cache capacity and locking, NULL runs, every tail length, both overflow
directions and cancellation. The 192 MiB limit is preserved by construction;
a 192 MiB batch-limit experiment was **not** run.

The two alternating rounds in `evidence/velocity-execution/repeats` ran
base → candidate off → candidate on and then in reverse. Each wire
trial launched three fresh native loopback voters with normal durable
persistence and incremental SQL. One closed-loop reader, fresh authenticated
TCP connection per call, no TLS. Six clusters, 540 observed quorum reads
including warmups. Separate controls checked denied table access after an
admin hit, changing parameter types, explicit transaction isolation,
commit, drop/recreate, and replacement leader reads after killing the
leader in the disposable fixture. Not a partition, disk-loss, arbitrary
concurrency, or power-failure proof.

**Individual round p50 in µs** (nearest rank; do not combine columns):

| Path | Base | Candidate off | Candidate on |
|---|---:|---:|---:|
| Indexed, engine only | 7.012 / 4.164 | 4.309 / 6.885 | 3.486 / 2.622 |
| Filtered count + sum, engine only | 645.385 / 576.211 | 594.829 / 918.162 | 70.535 / 44.207 |
| Indexed, three-voter TCP | 278.336 / 392.116 | 422.431 / 438.706 | 432.447 / 409.873 |
| Filtered count + sum, three-voter TCP | 1011.852 / 1225.322 | 1665.920 / 1589.475 | 405.105 / 511.114 |

**No end-to-end indexed-read win established.** Both final enabled wire
medians were slower than the base, even though engine-only medians fell.
The first pilot looked better; its four raw JSONL files are preserved outside
`repeats` and excluded from the alternating series. The same candidate binary
with its feature off was also slower than baseline on the wire. Connection,
scheduling and quorum costs dominate these small probes, but no particular
cause of the regression is isolated. The filtered aggregate reduced elapsed
time on both paths in these trials; this is not evidence for other SQL shapes.

Engine distributions use 32 timed batches (64 indexed calls per batch or one
aggregate), excluding three warmup batches; outputs are batch means, not
individual read tails. Wire samples are individual calls (64 indexed and 20
aggregate per trial after three warmups per shape); the first observation is
retained separately. Changing aggregate bounds is intentional and identical
across modes. p99/p99.9 here often equal the maximum. No throughput,
saturation or sustained tail claim: coordinated omission is possible.
Process-level wait4 CPU time, context switches, RSS high-water and timestamps
include setup/teardown and, for the wire fixture, the Python client and its
waited children. RSS is **not** a simultaneous sum or isolated voter memory.

The shared Linux VM exposed CPUs 0–8, an AMD EPYC 9V45 model string,
10,206,448 KiB RAM and an ext4 virtual block device. No CPU pinning.
The reported 1,024 KiB cache field does not establish a cache topology.
Cgroup limits and perf counters were unavailable. Some probes overlapped
other lab builds. This is not a test of the owner's Ryzen, storage hardware,
GPU, or 1M+ data. There is no broad plan cache, prepared write protocol,
native compilation, SIMD speed claim, allocator profile or bandwidth result.
A first development build hit Rust E0502 while indexing a newly inserted
plan; separating index capture from mutable execution resolved it. A pre-existing
rustls provider deprecation warning remains visible in the selected-test log.

## Reproduce

From a clean Linux checkout with Rust dependencies available. Keep raw source
line endings (`core.autocrlf=false`). The reconstruction below isolates the
measured sources even when this PR is stacked on other unapproved drafts.
The standalone wiring patch is for those three **base files only**; do not apply
it to integrated code. The baseline uses the same profiling example.

```bash
set -euo pipefail
here="$PWD"; d=$(mktemp -d)
unset CARGO_TARGET_DIR
ev="$here/evidence/velocity-execution"
sha256sum -c "$ev/manifest.sha256"
python3 -B tests/velocity_execution_integrity.py "$ev/repeats" | cmp - "$ev/summary.json"
mkdir "$d/base" "$d/lane"
git archive e61b9149a831d0ae9f5953164170dee65b202cad | tar -x -C "$d/base"
cp examples/velocity_execution.rs "$d/base/examples/"
cp -a "$d/base/." "$d/lane/"
cp --parents src/sql/query/prepared.rs src/sql/query/prepared/tests.rs \
    tests/velocity_execution_live.py tests/velocity_execution_integrity.py \
    tools/velocity_execution_probe.py "$d/lane/"
(cd "$d/lane" && git apply --whitespace=nowarn "$ev/standalone-wiring.patch" \
    && sha256sum -c "$ev/standalone-sources.sha256")
for tree in base lane; do
  (cd "$d/$tree" && cargo build --release --jobs 1 --locked --example velocity_execution --bin titan)
done
cd "$d/lane"
TITAN_PREPARED_READS=1 cargo test --release --jobs 1 --locked --lib --bins \
  --test phase2_sql --test phase2_storage --test phase3_query --test phase3_streaming_aggregate \
  --test core_incremental_snapshot_equivalence --test core_incremental_overlay \
  --test core_guarded_receipts --test core_checkpoint_generation_v3 -- --test-threads=1
python3 -B tools/velocity_execution_probe.py \
  --base "$d/base/target/release/titan" --base-profile "$d/base/target/release/examples/velocity_execution" \
  --candidate "$d/lane/target/release/titan" --candidate-profile "$d/lane/target/release/examples/velocity_execution" \
  --out "$d/fresh"
python3 -B tests/velocity_execution_integrity.py "$d/fresh"
```

The independent observer rechecks trace digests, ordering, plan selection,
counts and every measured wire result from the synthetic input formula. It
rejects in-memory copies with removed samples, wrong counts, a grant violation,
an unchanged leader or a changed aggregate (10 negatives over two rounds).
It cannot authenticate the original host. `binaries.sha256` records the actual
standalone executables, not a promise of bit-identical compiler output
across toolchains. Logs abbreviate local build paths. The current integrated
branch needs separate execution, qualification and independent review.
