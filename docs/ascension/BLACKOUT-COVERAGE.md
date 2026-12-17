# Blackout coverage and decision gate

## Native evidence collected

- One-voter grouped and three-voter pipelined 600-second mixed workloads, with migration, checkpoint activity, full restart and independent replay.
- Short three- and five-voter disruption/recovery tests, including separate leader and follower termination, full restart, dropped and delayed links, minority isolation, snapshot installation, and reconciliation of the displaced guarded attempt.
- Two interrupted five-voter paced runs. Both returned a higher-term NOT_LEADER response while the harness was still targeting its previously selected leader. Neither reached the final checkpoint and cold-restart validation gates.

- Fresh single-voter instrumented G1: four native generation arms, five earlier cuts, 16 exact comparisons across seven logical prefixes, 11 rejected verifier negative controls. The published summary, raw capture, five earlier cuts, and screened hashes are in fresh-g1. Separate from the release timing build and not replicated or hardware power-loss evidence.

- Separate five-voter planned replacement: former leader 3 redirected an identical read to newly elected leader 5. All five voters converged at index 6 with the expected balance; no mutation retries. A checked live capture and 21 negative subcases are preserved. This neither qualifies steady-state liveness nor explains the elections during the paced runs.

## Related release tests (not cumulative native fault evidence)

The passed release suite exercises worker cancellation, generation output-budget refusal, checkpoint interruption, and cleanup errors in their own test contexts. Examples include `node::parallel::tests::timeout_receiver_cancellation_panic_and_reclamation`, `storage::generation_runtime::retirement::tests::recovery_cleanup_failure_is_sticky_but_does_not_block_foreground_writes`, `storage::phase5_failpoints::checkpoint_generation::interrupted_generations_preserve_suffix`, and `storage::phase5_failpoints::checkpoint_generation::over_budget_worker_cannot_select_partial_pages_or_lose_the_durable_prefix`. These do not replace a sustained native run with the same faults.

## Still open

1. Determine why the five-voter workload elected a replacement at those points. Preserve the existing strict steady-leader gate. In a separate failover-aware trial, collect voter and transport observations and explicitly reconcile each outstanding request before resuming the workload. Do not silently drop retries or classify ambiguous writes as rejected.
2. Execute the missing cumulative native cases: interrupted generation publication/selection and repeated recovery interruption with independently checked boundaries, obsolete-file cleanup errors, actual constrained storage, and worker cancellation under load. Existing tests and single-voter process cuts do not constitute replicated qualification.
3. No 1h, 6h or 24h trial has been completed. No observed fsync syscall count or physical-device WAL amplification is available. Sampled counters, host memory, logical WAL sizes and recovery windows must retain their measurement scope.
4. This packet is for independent review of the evidence, not for approval of full Stage 1. Do not use it to start or merge Stage 2.
