# Phase III / consistency evidence

These checks concern **fixed voters and the gated ledger**. They do not change production membership, claim unrestricted availability or prove the implementation correct. The added Rust module is test-only. This is separate from the Raft seeded-schedule campaign.

## Reproduce from the project root

Use Python 3.10+ and a Rust toolchain with the locked crates. No server, customer data or network requests are needed. The mutation runner makes a temporary source copy and a private build directory under target; do not run it if the local build dependencies have not yet been cached.

```sh
python3 -B -O tools/phase3_consistency.py
python3 -B -O tests/phase3_consistency.py -v
cargo test --release --offline --locked --bin titan -j2 phase3_consistency
python3 -B -O tools/phase3_consistency_mutations.py
```

Python can be invoked as `python` on Windows. The actor tests and actor mutations recorded here ran on Linux, Rust release profile, using the Phase II backend plus the Phase III test module. The content hash for the unmutated actor is in [the mutation log](../evidence/phase3-consistency-mutations.jsonl). Rerun after merging unrelated modules. These results are not timings for the database or a second disk-failure run.

## Executable finite specifications

[Model checker](../tools/phase3_consistency.py) • [data and shortest mutant counterexamples](../evidence/phase3-consistency.json) • [regressions](../tests/phase3_consistency.py) • [test output](../evidence/phase3-consistency-tests.txt).

Each specification is an initial tuple plus a named transition relation and a bad-state predicate. Breadth-first exploration to a fixed point enumerates all reachable states and non-stuttering labeled transitions within that abstraction. Each violating mutant yields a shortest trace in the abstract graph; Python tests replay those witnesses independently of the search's path reconstruction. The 200,000-state guard raises an error, never a successful truncated result. No RNG or sampling is used. Python verification gates are not removed by `-O`.

| System | Bounds and assumptions | States | Edges | Conditional progress states | Mutants caught |
| --- | --- | ---: | ---: | ---: | ---: |
| Read certificate | 5 fixed voters, one old leader with current-term barrier, one read and one possible higher-term commit | 3,612 | 13,150 | 1,584 | 5 |
| Committed prefix | 3 fixed voters, two terms, one contender per term, up to 2 entries and one sealed prefix | 221 | 376 | 96 | 4 |
| Ledger resolution | 1 ticket, 2 participant rows, 1 decision, one crash and recovery, delayed/duplicate sends | 39 | 48 | 33 | 3 |
| Bucket publication | 1 logical bucket, 1 move racing 1 successful writer, one possible delayed publication | 18 | 20 | 13 | 2 |

These are four separate graphs, **not** a check of their full product. For progress the checker computes the least fixed point of target states plus non-deadlocked states whose **every** permitted non-stuttering successor is already covered. Avoidable loops and dead ends are rejected by separate negative tests. The claim is conditional on eventual useful transitions: no infinite loss, perpetual isolation, repeated crash loops or permanent disk errors. In particular:

* **Read:** excluding leader self, fresh positive acks must come from distinct peers for the same term and context. Each peer may advance to the next term independently; a peer in a higher term may not grant a fresh ack but an earlier positive may still be delivered. A newer write requires at least three higher-term voters. A read invoked after that write cannot return the old value. An overlapping read may; the search reaches 120 such completion states. No serving before application of the captured fence. Progress requires at least two eligible peers, no further term changes and eventual delivery. Higher-term cancellation, queue management and actual protocol parsing are not modeled here.
* **Prefix:** the higher-term contender must retain the previously committed prefix, including the snapshot tail. Once committed, at least two logical logs must still contain the prefix. Progress checks election winners through second-term commit under stable communication, not whether a stale candidate can win. The model omits log batching, vote timeouts, delayed commit acknowledgments, multiple candidates in the same term and per-chunk I/O. It abstracts atomic snapshot replacement and logical log contents, not snapshot checksums. A mutant delivering a stale snapshot after a newer commit loses its majority of durable copies.
* **Ledger:** catalog CAS may race a delayed decision after a crash. Once chosen it cannot flip. No commit without both reservations, no final receipt until both participants are resolved consistently. Output is visible only after recovery at the common gate. The terminal outcomes after both prepares but **before** sending commit differ from those after sending it: only abort vs. either complete outcome. Progress depends on catalog and participant quorums returning and the next caller entering recovery.
* **Move:** capture, copy, check, publish; old in-flight publication may arrive after the mover dies. Active version must never lose a successful transfer. Progress includes a clean rejection when the source changed. This does not address unbounded generation leaks or data transfer between physical replicas.
* **Membership arithmetic:** enumerate all 32 availability masks over five voter identities for old {1,2,3}, new {3,4,5}. A joint mask needs two of each. All 160 old/joint, 160 new/joint and 100 joint/joint ordered pairs intersect. Skipping joint permits 11 disjoint pairs, e.g. {1,2} and {3,4}. This is a finite combinatorial result only: no transition log, learner readiness, snapshot configuration epoch or dynamic membership has been implemented by this work.

## Trace refinement and real actor tests

The `--trace` option defaults to the saved Phase II ext4 [nine-voter transcript](../evidence/phase2-shards-ext4.jsonl). It projects six synchronous process-cut checkpoints onto the ledger graph. It verifies both physical rows (including ticket fence, held and staged data), a reachable recovery decision, complete 16-account balance vectors and the six corresponding receipt prefixes through two restarts. Eight altered traces are rejected, including a change preserving the balance total. The sender labels between callbacks are inferred from the test protocol, not direct observations of the packets. No fresh cluster run is implied. Use `tools/phase2_shards_verify.py` separately for the complete concurrent history; the projection does not recheck every event or authenticate the recorder.

[Four actor regressions](../src/node/phase3_consistency.rs) exercise `Node::receive`, real leader journal/application and four in-memory Raft peers. Outgoing sockets are blocked; the harness schedules RPCs directly. It tests stale, negative, duplicate, self and unknown voter replies, current-term commit gating, batches crossing compaction, leadership loss while another read waits, timeout and reuse of a context after restart with an increased term. This is not a TCP, TLS or host power-loss test. See [release test output](../evidence/phase3-consistency-actor.txt).

The [mutation runner](../tools/phase3_consistency_mutations.py) changes only throwaway **Rust source copies**, separately from the 14 abstract mutants. It rejects compilation failure as evidence of detection. The selector for a quorum guard originally matched both retransmission and completion, so the first trial stopped without mutation; the scoped selector now matches only completion, and all edits must match exactly once. The baseline and unmodified rerun each pass all four tests. Five deliberately damaged implementations were detected: smaller majority, stale context, removal of both term checks, counting a rejected vote and stranding the queue on leadership loss. This is targeted fault sensitivity, not a whole-codebase mutation score. There was no newly confirmed production failure in these actor scenarios.
