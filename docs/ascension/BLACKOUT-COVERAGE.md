# Blackout coverage and decision gate

## Native evidence collected

- A third five-voter 600-second attempt passed the original gate, schedule audit and independent oracle, with 325 state comparisons. A wrapper collected scoped lifecycle data after completion without changing timers, replay or pass criteria. Its success is limited to this run.

- One-voter grouped and three-voter pipelined 600-second mixed workloads, with migration, checkpoint activity, full restart and independent replay.
- Short three- and five-voter disruption/recovery tests, including separate leader and follower termination, full restart, dropped and delayed links, minority isolation, snapshot installation, and reconciliation of the displaced guarded attempt.
- Two interrupted five-voter paced runs. Both returned a higher-term NOT_LEADER response while the harness was still targeting its previously selected leader. Neither reached the final checkpoint and cold-restart validation gates.

- Fresh single-voter instrumented G1: four native generation arms, five earlier cuts, 16 exact comparisons across seven logical prefixes, 11 rejected verifier negative controls. The published summary, raw capture, five earlier cuts, and screened hashes are in fresh-g1. Separate from the release timing build and not replicated or hardware power-loss evidence.

- Separate five-voter planned replacement: former leader 3 redirected an identical read to newly elected leader 5. All five voters converged at index 6 with the expected balance; no mutation retries. A checked live capture and 21 negative subcases are preserved. This neither qualifies steady-state liveness nor explains the elections during the paced runs.

- Three-voter instrumented storage lanes: 18 canonical and 14 physical comparisons passed across nine serving-checkpoint captures, including cancellation, deliberate publication or synchronization failure, and interrupted restart paths. Manual and automatic cleanup fault arms passed eight canonical comparisons each. These use predefined hooks and are not physical power-loss or disk-exhaustion tests.
- The exact actor/unit cancellation and reclamation test was rerun and passed. This is not cancellation from a TCP socket disconnect through the native serving path.

- Separate bounded storage checks: a two-row native one-voter serving fixture refused a 4 KiB staging budget without publishing, then preserved the exact image through two restarts across a later successful publication. The existing native RecordStore process-kill matrix passed 44 ordinary histories, including 19 interrupted recoveries, preserving all 22 prior acknowledgments. These do not simulate OS disk-full conditions or interrupt a live Raft recovery repeatedly.

- One-hour five-voter attempt aborted at operation 16,049. It returned a higher-term read rejection without a leader hint and captured split votes before teardown. The strict gate rejected the record. No one-hour duration or exact recovery after this election was established.

- Separate five-voter mixed failover test passed with three overlapping client read/write rounds before the cut and three while the former leader was still stopped. Verified 23 logical images, observed the discarded response committed exactly once without retry, and established absence of a minority-only staged operation before the bounded identical guarded retry. A separate auditor replayed all eight ledger effects. This covers the predeclared planned scenario, not the spontaneous election in a sustained workload.

- Separate test-build worker fixture: an authenticated loopback indexed read reached the real 3 second deadline; an explicit internal oneshot drop exercised a different cancellation path. Worker reservations were reclaimed only after completion, a wire retry succeeded, and canonical state matched before/after/cold reopen at unchanged frontier. This does not claim remote TCP-disconnect cancellation or worker behavior during a replicated soak.

## Related release tests (not cumulative native fault evidence)

The passed release suite exercises worker cancellation, generation output-budget refusal, checkpoint interruption, and cleanup errors in their own test contexts. Examples include `node::parallel::tests::timeout_receiver_cancellation_panic_and_reclamation`, `storage::generation_runtime::retirement::tests::recovery_cleanup_failure_is_sticky_but_does_not_block_foreground_writes`, `storage::phase5_failpoints::checkpoint_generation::interrupted_generations_preserve_suffix`, and `storage::phase5_failpoints::checkpoint_generation::over_budget_worker_cannot_select_partial_pages_or_lose_the_durable_prefix`. These do not replace a sustained native run with the same faults.

## Still open

1. Determine why the five-voter workload elected a replacement at those points. Preserve the existing strict steady-leader gate. In a separate failover-aware trial, collect voter and transport observations and explicitly reconcile each outstanding request before resuming the workload. Do not silently drop retries or classify ambiguous writes as rejected.
2. Execute the still-missing cumulative native cases: repeated interruption during live Raft recovery, OS-level storage exhaustion in an isolated bounded device, and SQL-worker cancellation during sustained multi-voter traffic. Existing instrumented publication, cancellation and cleanup checks exercised targeted cases outside the sustained workload. Existing tests and single-voter process cuts do not constitute replicated qualification.
3. No 1h, 6h or 24h trial has been completed. No observed fsync syscall count or physical-device WAL amplification is available. Sampled counters, host memory, logical WAL sizes and recovery windows must retain their measurement scope.
4. This packet is for independent review of the evidence, not for approval of full Stage 1. Do not use it to start or merge Stage 2.
