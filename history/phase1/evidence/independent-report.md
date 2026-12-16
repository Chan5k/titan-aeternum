# Independent verification: TITAN on the local workstation

**2026-12-16 UTC.** Scope: read-only host project, disposable Rust test files and loopback database `status` only. No complementary SQL workload, live fault injection, fresh machine install, or code edits to the engine by this verifier. All reports apply to a development snapshot, not immutable release binaries.

## What was challenged

1. **Are initial tests still green in a new build cache?** The command below finished with exit code 0: 31 library, 8 server, 10 SQL, 9 storage and 1 write-amplification test passed; no tests ignored. Docker used the existing package registry, an isolated verification target volume, no external network, two CPUs and a 2 GiB limit. It could not edit the source or read/write the cluster's data volumes. Tests deliberately create ephemeral data in the test container. The independent single-engine timings below are **not** five-node throughput. The integrated run is separately logged in [rust-release-tests.txt](rust-release-tests.txt).

```powershell
$root=(Get-Location).Path
docker run --rm --cpus=2 --memory=2g --network=none --mount "type=bind,source=$root,target=/work,readonly" --mount "type=volume,source=titan-local-cargo-registry,target=/usr/local/cargo/registry" --mount "type=volume,source=titan-local-verify-target,target=/target" -w /work -e CARGO_TARGET_DIR=/target -e CARGO_BUILD_JOBS=2 rust:1-bookworm cargo test --offline --locked --release -- --include-ignored --nocapture
```

2. **Does matching commit position mask divergent or missing state?** The original demo allowed a missing image hash to match four other missing hashes. The final [demo](../tools/demo.py) requires a present SHA-256 value; the [status verifier](../tools/verify_readonly.py) also checks voter and leader IDs, terms, leader match indexes, catalog, a bounded tail of log metadata, peer fault controls and storage errors. A prior three-attempt sample while workloads were running found index lag and correctly returned nonzero. After the benchmark the following command succeeded on its first attempt. The reported digest matches the pre-crash convergence record in the final demo, which compares **visible SQL images**, not uncommitted state, file contents or full log commands. The catalog count includes older runs. The eight negative controls modify copies of the observations in memory only. They are **not** eight real cluster incidents.

```text
python -B tools/verify_readonly.py --attempts 3
{
  "utc": "2026-12-16T14:15:30.818711+00:00",
  "attempt": 1,
  "leader": 1,
  "term": 8,
  "common_index": 1223,
  "committed_image_sha256": "07102816493aa1608ae8c5bcf83f8f28b8d196e03e830eafd28b97db9afb8e42",
  "log_tail_entries": 32,
  "voters": [
    1,
    2,
    3,
    4,
    5
  ],
  "catalog_tables": 19,
  "catalog_total_rows": 201152,
  "rejected_negative_controls": [
    "all_digests_missing",
    "split_digest",
    "duplicate_voter",
    "apply_lag",
    "different_term",
    "missing_peer",
    "changed_log_tail",
    "outbound_policy"
  ]
}
```

3. **Could the demo pass despite duplicate receipt IDs or testing unrelated keys?** Reviewed the current harness and [117032cc journal](demo-117032cc.jsonl). Independently parsed all 45 lines and compared the sorted acknowledgment list (not a dictionary) with 32 expected pairs `(i,1000 + 7*i)` for 0 ≤ i < 32 and one pair `(8000001,31415)`. Exactly 33 distinct pairs matched. Four acknowledgments precede and 28 workload acknowledgments follow the failover event. Current code targets the **same key** on both partitions; the minority reports TIMEOUT, which alone is an unknown outcome. The harness compared the post-recovery sorted rows with the expected values, including the majority value, and regenerated the ledger rows independently. This recheck did not itself fetch SQL rows. A 33-entry write journal is not a trace of all SQL instructions or an unrestricted serializability proof. The first 100k bulk demo and 1k rehearsal alone would not have demonstrated the full combined workload.

## Independent cargo output (test lines)

```text
running 31 tests
test raft::simulation::register::tests::overlapping_operations_and_a_visible_incomplete_write_are_allowed ... ok
test raft::simulation::register::tests::rejects_future_reads_stale_reads_and_reappearing_values ... ok
test raft::simulation::tests::minimizer_keeps_only_the_causal_fault_families ... ok
test raft::tests::delayed_heartbeat_cannot_commit_a_divergent_suffix_or_shorten_the_log ... ok
test raft::tests::duplicate_votes_cannot_elect_and_minority_cannot_commit ... ok
test raft::simulation::register::tests::cluster_checker_agrees_with_a_sequential_spec_on_small_histories ... ok
test raft::tests::old_term_quorum_is_not_a_commit_and_out_of_order_rejections_do_not_rewind_match ... ok
test raft::tests::log_batch_limits_include_large_command_catchup ... ok
test raft::tests::raft_schedule_smoke ... ok
Raft RPC mutation corpus 8192: decoded=22, rejected=8170
test raft::tests::raft_wire_mutation_corpus ... ok
test raft::tests::reboot_of_lagging_replica_recovers_across_bounded_batches ... ok
test raft::tests::refuses_invalid_durable_state_and_junk_packets ... ok
test raft::tests::rejects_stale_history_and_preserves_a_single_vote_across_reboot ... ok
seed 90: Report { seed: 90, ticks: 183, deliveries: 439, drops: 158, duplicates: 8, crashes: 9, disk_failures: 1, elections: 3, proposals: 21, committed_commands: 21, final_index: 24, writes_completed: 7, reads_completed: 6 }; 2298 trace events
test raft::tests::replay_is_deterministic_and_exercises_failures ... ok
test raft::tests::single_voter_elects_and_commits_without_waiting_for_network ... ok
test sql::sort::tests::spill_roundtrip_stable_and_checksummed ... ok
test tx::tests::concurrent_writers_same_snapshot_exactly_one_publishes ... ok
test tx::tests::deterministic_expiry_and_lease_reclamation ... ok
test tx::tests::dirty_nonrepeatable_and_phantom_reads ... ok
test tx::tests::history_oracle_distinguishes_strict_order_budget_abort_and_ranges ... ok
test tx::tests::idempotent_receipts_are_scoped_to_payload_and_survive_restart ... ok
test tx::tests::lost_update_conflict_is_durable_and_retry_resnapshots ... ok
test tx::tests::recovery_rejects_a_checksummed_image_with_a_bad_primary_mapping ... ok
test tx::tests::replay_after_crash_before_commit_fence ... ok
test tx::tests::replica_digest_excludes_private_changes_and_local_timings ... ok
test tx::tests::savepoints_recover_through_checkpoints_and_statement_failures ... ok
test tx::tests::seeded_five_client_sql_histories_match_independent_serial_oracle ... ok
Raft seeds 0..9999 elapsed=1.449583052s, ticks=1744945 packets=4698186 dropped=1766618 duplicate=161621 crashes=95966 failed_fsync=9634 elections=34723 proposed=227641 committed=148620 completed_get=44488 completed_put=49833
test raft::tests::raft_ten_thousand ... ok
test tx::tests::statement_and_transaction_atomicity ... ok
test tx::tests::write_skew_disjoint_keys_and_serial_history ... ok
test tx::tests::tag_eviction_reclaims_receipts ... ok

test result: ok. 31 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 2.88s


running 8 tests
test node::durable::tests::suffix_recovery_and_directory_identity ... ok
test node::tests::replay_only_the_missing_committed_suffix ... ok
test protocol::tests::credentials_are_not_replicated ... ok
test protocol::tests::decoder_rejects_malformed_frames_without_panics ... ok
test protocol::tests::framing ... ok
test protocol::tests::separate_privileges_and_fail_closed ... ok
test tests::listeners_and_membership_are_explicit ... ok
test node::tests::real_tcp_fencing_permissions_durable_retry_and_reopen ... ok

test result: ok. 8 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.69s


running 10 tests
test catalog_audit_rejects_bad_rows_and_dangling_uniques ... ok
test aggregate_left_join_and_having ... ok
test ctes_and_subqueries ... ok
test operator_measurements ... ok
test input_and_resource_boundaries ... ok
test parser_fuzz_seeded ... ok
test rollback_violations_and_reopen ... ok
test randomized_primary_key_model ... ok
test three_table_reorder_preserves_logical_columns_and_nulls ... ok
test stable_ordering_external_and_aliases ... ok

test result: ok. 10 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.05s


running 9 tests
test binary_keys_empty_values_range_and_replay ... ok
test committed_wal_loss_corrupt_header_payload_footer_or_snapshot_must_fail ... ok
test interrupted_checkpoint_on_both_sides_of_publication ... ok
test multi_page_values_maximum_key_and_concurrent_clock_eviction ... ok

running 1 test
test process_exit_without_destructors_preserves_acknowledged_writes ... ok
test check_100k_splits_merges_reclamation_and_order ... ok
test stale_wal_prefix_after_checkpoint_does_not_break_next_restart ... ok
test torn_unacknowledged_tail_is_not_a_partial_transaction ... ok
test random_batches_against_independent_ordered_model ... ok

test result: ok. 9 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 3.05s


running 1 test
100000 rows in 100 batches: 2.805213496s, WAL 168564867 bytes. Single-row update: 40.214476ms, WAL delta 3345580 bytes. Checkpoint: 3403776 bytes. Reopen: 57.823617ms.
test hundred_thousand_rows ... ok

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 3.05s

   Doc-tests titan

running 0 tests

test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
```
