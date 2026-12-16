# Phase IV | Independent release review

**Decision: limited local lab; not a production release.** I did not implement the components tested. I ran the packaged-worktree Linux executables in separate temporary WSL directories, not against either running console or its databases. All four reruns exited zero. This reuses the supplied workloads rather than presenting them as independently designed experiments. I added a separate Python trace verifier that rebuilds the migration and ledger witnesses, checks the benchmark arithmetic, and hashes any matching local binaries present.

## Record-store reproduction

| User keys | Original p50 / p99, ms | Repeat p50 / p99, ms | Distinct values checked on reopen, per run |
| ---: | ---: | ---: | ---: |
| 10,000 | 9.985 / 12.970 | 10.014 / 12.939 | 2,248 |
| 100,000 | 10.027 / 13.052 | 10.017 / 20.135 | 2,297 |
| 1,000,000 | 10.009 / 12.078 | 10.020 / 18.949 | 2,303 |
| 10,000,000 | 16.987 / 32.259 | 10.009 / 12.587 | 2,304 |

- The 10M rerun took 42.404 s to insert records, 8.634 s to checkpoint and 3.522 s to reopen. The two samples disagree enough to preclude a fixed latency growth claim. No end-to-end SQL or distributed speedup was measured.
- Both runs at each scale added 20,992 WAL bytes for 256 fixed-width overwrites. This is measured in aggregate. The framing predicts 82 bytes each (32 + 16 + 4 + 13 + 9 + 8). Linux charged 2,117,632 write_bytes per batch, or 8,272 per mutation, not 82. The logical fence rewrite and filesystem accounting matter; neither number measures device writes.
- verified_rows_after_reopen is a **count** validated against physical keys minus one format marker. The 256 modified keys and 2,048 additional probes overlap at smaller sizes. The value checks above reflect that overlap. They are not a full scan. This was an orderly reopen with a checkpoint and WAL, not a power cut.
- Same binary, same deterministic sequence, different timing. Process high-water RSS spans the entire size progression. A zero Linux disk read_bytes delta does not prove cold reads avoided storage.

## Migration, compatibility and isolation

- **Offline TITAN migration:** A one-voter private SQL fixture was verified against its generated data and stopped. The migrator copied an integer-key table, checkpointed, reopened, compared each source row and refused destination reuse. A separately built byte stream for -512..512, including nulls, signs and booleans, reproduced the exact 1,025-row SHA-256. This is not a PostgreSQL import or SQL/Raft cutover. Use an offline copy: opening the source acquires a fence and may perform normal engine recovery. A successful witness is required; a directory by itself is not evidence of completion.
- **Gateway:** The isolated five-voter TLS/SCRAM packet run passed at gateway SHA-256 000052bbb31bacd6403bdc91302738676f7ea5b6f78b28c67434ba8466c40318. Review identified a mixed extended-cycle isolation gap. The reviewed revision rejects a later write or second read following a standalone extended read without Sync (0A000); the rerun confirmed both. Use explicit transactions for dependent operations. The 57014 test canceled a waiting read result after 1.6252 s, not native execution. Startup ready means listener readiness. Complex read descriptions can materialize rows early. The test only checks committed rows after disconnect; this alone cannot prove all transaction resources were freed. One login maps to one native token on a separate local transport, not tenant routing. No general PostgreSQL compatibility conclusion follows.
- **Tenant lab:** An independent full rerun with Python assertions enabled took 8.135 s including cleanup. I regenerated 48 whole-ledger digests across three traces. First balances after restart and request-ID replay were 104 and 918. The older fork returned 103 and then 200 after an isolated write. Credentials, separate voter sets and controller-level admission are tested; the controller remains alive during voter loss. No hostile-host isolation, hard disk/RAM cap, automated credential renewal, or durable control plane was established. The gateway and tenant drills are separate systems, not a combined workload.

## Reproduction from a checkout with the checked binaries

Run on a disposable Linux/WSL test host from the Phase IV root. The live tests create their own temporary processes and data. Do not supply production paths or credentials.

~~~sh
python3 -B tools/phase4_record_job.py 10000 100000 1000000 10000000
python3 -B tests/phase4_migrate_live.py --fixture .titan-local/titan-phase4-linux --migrator .titan-local/titan-phase4-migrate-linux
python3 -B tests/phase4_pgwire_live.py --binary .titan-local/titan-phase4-linux
python3 -B tests/phase4_tenants_live.py --binary .titan-local/titan-phase4-linux
python3 -B evidence/phase4-release-review-check.py
~~~

The last command checks the retained traces, not stdout from a new invocation. It does not need the binaries to check trace consistency and reports which local binaries were available to hash. Trace consistency does not establish provenance or rule out errors not covered by the workload.

[Scale](../evidence/phase4-release-review-repeat.jsonl) | [Migration](../evidence/phase4-release-review-migrate.json) | [Gateway](../evidence/phase4-release-review-gateway.jsonl) | [Tenants](../evidence/phase4-release-review-tenants.json) | [Independent verifier](../evidence/phase4-release-review-check.py) | [Verifier output](../evidence/phase4-release-review-check.json)
