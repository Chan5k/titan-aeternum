# BLACKOUT S1 · Native fixed-membership Raft fault drill

## Boundary and invariants (declared before the driver)

The system under test is the unchanged release binary from the individually
identified baseline, **not** a simulator, production endpoint, candidate change
or hook build. Run one fresh 3-voter cluster and one fresh 5-voter cluster
separately. Use Linux, same host, private temporary directories, ephemeral
loopback ports and throwaway credentials only. No shell-level networking or
machine-wide fault controls. Only use the existing admin partition/checkpoint
API, offline migration CLI, and SIGKILL on processes owned by the fixture.
The local filesystem and process model cannot establish power-loss safety.
Seeds govern workload choices, not OS scheduling, elections or timing.

Keep streaming enabled on every voter; do **not** enable multi-voter grouped
durability. The bounded pipeline of src/node/transport/pipeline.rs limits
outstanding frames and bytes, not total memory. TCP transmission, optimistic
replication cursors and leader-local staging are never acknowledgements.
The actor's committed/application frontiers in src/node.rs and an independent
observable SQL witness, not a simulator or server's own verdict, decide the
result. A status digest from src/tx.rs covers the canonical head image, **not**
all receipt bytes or physical media. Check retained receipts separately.

## Gates

1. Seed a UNIQUE-indexed ledger using the native SQL wire. Compare exact ordered
   quorum results with every active voter at quiescent barriers. Require a
   single leader, common term, frontiers, logical digest and deduplication
   counts. Offline-migrate each store to V4, check V4 on all subsequent voters
   including a snapshot recipient, and retry the identical guarded insert.
2. With real follower response delays, require overlapping concurrent updates
   with unique apply indices, actual successful wire frames, bounded depth,
   and no invalid pipeline completions. Separately inject a 100% outbound
   drop to one follower, observe an increase in dropped messages, commit
   via the surviving quorum, heal, then verify every replica.
3. Kill a caught-up follower. Change UNIQUE owners including guarded delete
   and insert. Compact on the leader, commit a post-snapshot mutation, restart
   the stopped process, require snapshot-installed and a retained suffix, then
   check a pre-snapshot guard and both present and absent index lookups.
4. Isolate the incumbent through all of its native links, stage a guarded
   mutation, and observe a pending log entry with frozen commit/application
   indices. No application byte or EOF is acceptable on the pending call.
   Kill the old leader, elect in a higher term, and prove that the *same*
   index was replaced in the new committed log. Verify no premature effect
   before retry. A later guarded retry must apply exactly once, including
   after a complete SIGKILL/reopen of all voters.
5. The standalone verifier must reject missing or inconsistent checkpoints,
   timings, term/index proof, action evidence and terminal records. Verify
   the SQL transcript **again** with the separate independent replay program.
   Archive all successes and failed attempts; never turn a failed run into a
   passing record. Binary, driver and harness digests bind the trial artifacts;
   independent build provenance is required separately. Results of the
   fault-injected load window must not be used as steady-state throughput.

This is a finite application- and Raft-observable safety drill, **not** a
sustained-run, power-cut, arbitrary network, multi-host, full-state snapshot
or general linearizability proof. Other BLACKOUT lanes own storage faults,
long mixed traffic and wider SQL coverage. No architecture changes.
