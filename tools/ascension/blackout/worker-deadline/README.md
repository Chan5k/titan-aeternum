# TITAN Blackout: indexed-read worker timeout and reclamation

## Scope and pinned source

Two exact tests passed in Ubuntu WSL with the Rust 1.100.1 optimized release test build. The fixture was appended in an isolated copy of main commit `5b4bf4a1ef61514a93887a06670e369e253b8d22`. Only `src/node/parallel/tests.rs`, an existing `cfg(test)` module, differed. No production source, original build or published checkout was changed. The earlier fixture draft used the wrong wire discriminator, `sql` instead of `query`; it was rejected by the fixture before worker admission. That raw failure is retained privately on the machine and is not included in this package.

- Fixture insertion file, SHA-256: `256845c02d5d09f69f69996d1f8abf1b6c90c68131fa333da1ea7a2c13695a0b`
- Actual optimized release test executable, SHA-256: `2d1db4b9401ddb9a4bb6d22a517f8263dd034a6b26852bb9bc88b11579d8df12` (not shipped)
- Raw process output and parsed measurement files: see `SHA256SUMS`.

## Reproduce

From a clean checkout of the pinned baseline, append `blackout_worker_deadline_v2.rs` to `src/node/parallel/tests.rs`. If the fixture is already integrated, do not append it again. With the dependencies cached, run:

```sh
cargo test --locked --offline --release --jobs 2 --bin titan node::parallel::tests::timeout_receiver_cancellation_panic_and_reclamation -- --exact --nocapture
cargo test --locked --offline --release --jobs 2 --bin titan node::parallel::tests::blackout_serving_worker_deadline_reclaims_reservation_without_mutating_state -- --exact --nocapture
```

The existing actor regression is expected to print its injected panic on a passing run. The new fixture prints `BLACKOUT_WORKER` followed by measurement JSON. Volatile timing and timestamps can differ on a rerun; assert exact counter and state invariants, not byte equality of the process log. The installed toolchain lacked rustfmt; formatting is not claimed as checked.

## Observed result

| Check | Result |
| --- | --- |
| Exact tests | Existing actor regression and new fixture passed; no full suite claim |
| Native authenticated loopback TCP | Real actor emitted indexed SQL timeout after its configured 3,000 ms deadline; authenticated retry returned the expected row |
| Internal cancellation | Separate actor response receiver was dropped; genuine worker cancellation observed; not TCP disconnect |
| Accounting | Both lanes retained 69,200 B until the actor consumed `Done::Cancelled`; 1 timeout, 1 internal cancellation, 1 BUSY admission, 3 submitted and 3 completed reads |
| Fully drained | 0 active workers, 0 outstanding reservations, 0 charged bytes, 0 failed/stale/fallback jobs |
| Exact persisted state | Before, after and cold-reopen canonical bytes were equal, including the seeded guarded receipt; SHA-256 `e269fbc36a20ae283b3166ac53db6bd93daee638d58c52f8a8b39c3348cfa981`; term 1, applied/commit/log index 4 throughout |

The fixture exercises the real socket/authentication transport, real Engine, real worker and cold store reopen; it manually pumps the actor rather than qualifying its scheduler. It is not a TCP-close, subprocess restart, multi-voter, host-failure or hardware power-loss test.
