# TITAN repository guide

## Find your way around

| Area | Where to start | What to keep separate |
| --- | --- | --- |
| SQL, transactions, storage and Raft | [Rust source](../src/) · [Architecture](architecture.md) · [Wire protocol](protocol.md) | SQL semantics, local durability and replicated commit are different guarantees. |
| Browser console | [Phase V startup](PHASE-V.md) · [Console source](../console/) | Live local state, archived evidence and separate sandbox experiments are labeled differently. |
| Clients | [Python and Node TypeScript](../sdk/README.md) | The Node TypeScript client isn't a browser client. Keep credentials local. |
| Test evidence | [Phase V engineering results](phase5-results.md) · [Guarded incremental review](../evidence/core-incremental/review-revision/README.md) | Record what actually ran, and distinguish byte-store, serving SQL and replicated lab results. |
| Earlier stages | [Phase III](PHASE-III.md) · [Phase IV](PHASE-IV.md) · [Phase V](PHASE-V.md) | Earlier launchers and ports are historical, not Phase V setup instructions. |

## Before proposing a change

1. Start from the default branch and keep the change narrow.
2. Run `cargo test --locked --release --all-targets --no-fail-fast`. Record the revision, environment, outcomes and intentionally ignored manual tests.
3. For storage or Raft changes, include an executable regression and expected recovered state. Test on disposable local data, never on a running cluster that others depend on.
4. For a benchmark, record workload, hardware, commit, configuration and raw results. Label archived or synthetic input separately from real execution.
5. Keep credentials, generated environment files, node data, local bundles and build output out of source control.

## Brand assets

- [TITAN mark](media/titan-mark.svg) · compact square SVG for project cards.
- [GitHub banner](media/titan-hero.svg) · vector wordmark and abstract replica motif.
- [Write path](media/titan-write-path.svg) · conceptual diagram for commit, apply and local durability.

The illustrations are explanatory artwork, not runtime screenshots. The README caption identifies the recorded console capture and its bounds.
