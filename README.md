<img src="docs/media/titan-hero.svg" alt="TITAN Aeternum. Rust SQL, Raft replication and crash recovery." width="1200">

# TITAN · Aeternum

**A database lab for seeing what happens after you press Enter.** TITAN implements its own SQL engine, transaction layer, page storage and Raft replication in Rust. Run five local voters, follow a write through commit, then check what survives a restart. The five voters replicate one database; they are not five shards.

[Start locally](#start-locally) · [Follow a write](#follow-a-write) · [Read the evidence](#read-the-evidence) · [Repository guide](docs/REPOSITORY-GUIDE.md)

## Start locally

| I want to… | Start here |
| --- | --- |
| Test the storage engine from source | On Linux or in WSL with Rust installed, run the storage suite below. No running cluster is needed. |
| Open the Windows lab console | Follow the [Phase V setup](docs/PHASE-V.md), then start with `Run TITAN.cmd`. The launcher expects the release bundle's Linux binaries and checksums, Ubuntu WSL, Python 3, Node.js and npm. |
| Connect a client to the lab | See the [Python and Node TypeScript clients](sdk/README.md). Use only your local deployment and its credentials. |

```sh
cargo build --locked --release --bin titan
cargo test --locked --release --test storage
```

With the Phase V bundle running, open [MONOLITH](http://127.0.0.1:3094/) or go directly to [Aeternum](http://127.0.0.1:3094/#aeternum). Use `Stop TITAN.cmd` to stop that release without removing its data.

## Follow a write

<img src="docs/media/titan-write-path.svg" alt="A write is proposed by a Raft leader, committed by a majority of five voters, applied to the SQL engine, and then answered. Local durability uses a write-ahead log, a sequence fence and checkpoint pages." width="1200">

The client sends a write to the leader. The leader proposes it to Raft; a majority of the five-voter lab is three. Each voter applies committed commands in order. The leader replies after it has applied the command. At the local storage layer, a write-ahead log and sequence fence protect acknowledged writes; checkpoint pages provide a recovery base.

Read the [storage format](docs/storage-format.md), [wire protocol](docs/protocol.md), and [incremental SQL notes](docs/core-incremental-sql.md). Incremental SQL is **opt-in and experimental**: it qualifies certain integer-primary-key point writes; general SQL retains the full-image path.

## See the lab

Try the self-contained temporal example on Linux or WSL. It uses a temporary Linux home and deletes its own store on exit; it does not connect to a SQL server.

```sh
cargo build --locked --release --example phase5_research
lab_home=$(mktemp -d)
printf '%s\n' '{"op":"scenario"}' | HOME="$lab_home" ./target/release/examples/phase5_research
rmdir "$lab_home"
```

Look for `ok`, `verified_after_reopen` and `reconstruction_matches` in the output.

<img src="evidence/phase5-browser-review/kernel.png" alt="Recorded Aeternum console showing temporal correction history and a cooperative scheduler trace." width="960">

*Recorded Phase V browser capture.* Temporal corrections persist in a separate local store, not in the replicated SQL engine. The scheduler drill uses disposable data. Archived reports do not rerun an experiment when opened. In the recorded example, a correction covers business times 5 through just before 10, so a query at time 10 still returns the original value. [Mobile query capture](evidence/phase5-browser-review/mobile-query.png) · [Browser verification trace](evidence/phase5-browser-review/verification.json) · [Temporal store design](docs/phase5_temporal.md)

## Read the evidence

- **Storage and recovery:** [Phase V results](docs/phase5-results.md) explain the fixed snapshot-size failure, checks and reproduction commands.
- **Incremental SQL:** [Reviewed evidence](evidence/core-incremental/review-revision/README.md) includes paired canonical snapshots and a native three-voter integration exercise. [Benchmark notes](docs/core-incremental-benchmark.md) give the test setup and limitations.
- **What's still missing:** [coverage and limitations](docs/phase5-coverage.md) distinguish shipped behavior from experiments and open work. This is a local research project. Do not expose it to the public internet or put sensitive data in it.

For source locations, evidence conventions and a contribution checklist, see the [repository guide](docs/REPOSITORY-GUIDE.md).
