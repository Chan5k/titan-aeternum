# LEVIATHAN qualification results

[Open Phase IV MONOLITH](http://127.0.0.1:3093/) on the Windows host. It is an isolated five-voter lab using the earlier replicated SQL engine, not a purported distributed deployment of the new record format. The Phase III console on port 3092 still answered and reported all five voters.

## Incremental records on actual disk

One local Rust point-record engine on Ubuntu WSL ext4. 256 single-row read/update/commit transactions per size; every write transaction used the existing durable WAL and fence. The second verification phase reopens the checkpoint and WAL, verifies total count, all 256 changed keys and 2,048 additional point samples. It does not compare the contents of all ten million keys.

| Recovered records | WAL appended per mutation | Median durable point update | p99 |
|---:|---:|---:|---:|
| 10,000 | 82 B | 9.985 ms | 12.970 ms |
| 100,000 | 82 B | 10.027 ms | 13.052 ms |
| 1,000,000 | 82 B | 10.009 ms | 12.078 ms |
| 10,000,000 | 82 B | 16.987 ms | 32.259 ms |

The 10M build loaded in 47.31 s, checkpointed in 8.99 s, reopened in 3.58 s and reached about 3.72 GiB peak RSS. The pages file at checkpoint was 312,676,352 bytes. **82 B is measured WAL append only**; it excludes metadata-fence rewrites, filesystem block amplification and checkpointing. Linux process write_bytes showed 2,117,632 bytes total per 256-update sample (about 8,272 B/update), on the observed test filesystem; it is not device telemetry. A warm Linux read_bytes value of zero did not establish zero reads. The record path did not rewrite or rehash the full image for the tested mutations. Its checkpoints are still full-generation operations.

Old SQL engine control on **another ext4 host and a different API** used nine identical indexed SQL updates at each size: median 3.329 ms / 20.461 ms / 219.679 ms / 2,210.197 ms at 10k / 100k / 1M / 10M respectively. Old 10M median WAL per update was 516,887 B; image metadata and serialization/scanning dominated. These numbers characterize legacy scaling and explain why the SQL engine is not declared repaired. Dividing the times would not be a fair end-to-end speedup claim. See evidence/phase4-record-wsl.jsonl, evidence/phase4-offline-acceptance.json and the independent older-engine baseline report.

## Reopen, migration and the limits of recovery

The native record store test suite covers competing writes and stale reads, deletion/reinsertion, pressure, checkpoints and crash replay. Independent externally observed histories and adverse disk controls cross-check outcomes. A send or write error can mean **unknown commit outcome**: tests observed both rollback after an incomplete WAL and recovery of a complete write after a fence operation reported failure. A coherent old disk image including the old fence is not internally detectable; keep an external witness or quorum. Process kills are not physical power-cut proof.

A private Phase III SQL fixture wrote 1,025 rows, then stopped. The new conversion CLI copied one integer-primary-key table into a new record directory, reopened and verified every record against an independent digest, and rejected replacing the destination. This is offline logical migration, not an in-place SQL-storage migration or general schema/constraint conversion. The five offline replay corruption controls rejected changed row counts, WAL, filesystem/scope and migration digest records.

## Operations and boundaries

The PostgreSQL wire gateway, application migration and tenant harness run only in scoped tests. See their individual reports and the exact client matrix. MONOLITH was built and its ten smoke views ran against actual Phase IV voters. On the Windows host use Run TITAN.cmd / Stop TITAN.cmd; no Docker restart or modifications to earlier clusters were needed. Keep all interfaces loopback-only.

No production certification is claimed. Native general SQL still uses the predecessor image path. No unrestricted PostgreSQL compatibility, arbitrary distributed transactions, online schema changes, safe voter changes, serverless runtime, multi-region impact testing, JIT, GPU operators, 100M result, native desktop or managed cloud control plane was delivered. [Traceability](phase4-coverage.md) records each gap.

## Final qualification evidence

- The fresh release reviewer independently reran the full 10k through 10M matrix: same 82 B WAL average and same checked values, with the 10M median/p99 at 10.009/12.587 ms versus 16.987/32.259 ms in the first sample. Disk timing varies; identical logged bytes are a stronger result than a fixed latency ratio. See evidence/phase4-release-review-repeat.jsonl and the evidence checker.
- The combined Rust release suite passed 129 unique cases (128 in the combined run and an inadvertently name-filtered WAL case rerun separately). The Phase III standalone scale program was excluded; Phase IV scale and two migration-example tests ran separately. Independent Windows replay checked 17,174 externally recorded operations and 48 concurrent transfer waves. See evidence/phase4-integrated-release-tests.txt and the storage review.
- The tenant lab used two fixed three-voter mTLS groups with the same keys but different values. Tests exercised workload overlap, admission rejection in one project while the other wrote, credential rotation with rejection of old credentials, full group crashes and recovery, and a separate historical restore. The release reviewer recomputed 32 ledger witnesses across two runs. This is not a public cloud service, per-tenant memory/disk enforcement, or a connection between the PostgreSQL gateway and a tenant control plane.
- The final gateway explicitly rejects a second statement after a standalone extended-protocol read before Sync if no native transaction is active (including a later write or second read); it does not silently pretend that those reads took place in the later write transaction. Explicit supported transactions and fetching another page of the same portal are tested separately. The gateway cancels read delivery/retries, not native Rust execution. Its probe TLS/SCRAM account maps to one native SQL identity and is not tenant-grade federation.
- A combined five-step acceptance entrypoint completed on private Linux/ext4-backed fixtures on the actual Windows machine, with SQL migrations, wire behavior, tenant controls, and recovery. It is an Operation Extinction **subset**, not the full global exercise. See evidence/phase4-qualification-final.jsonl and tools/phase4_qualification.py.

### PostgreSQL application/client result

The exact final gateway (000052bbb31b...) ran the same four unchanged psycopg business workflows on real PostgreSQL and on TITAN. The migration copied six tables seeded with 768 rows, resumed a controlled interruption, rejected a changed or drifted snapshot, and applied a final insert/update/delete rescan. The complete ordered result digest for all six tables matched via the gateway and native quorum both before and after a real five-voter restart. No PostgreSQL server was running while TITAN answered the target workloads.

Seven real clients passed their scoped queries (psql, psycopg, asyncpg, node-postgres, JDBC in UTC, SQLx and Diesel). Prisma raw SQL passed, but its generated model did not; Django and SQLAlchemy initialization also failed. The verified rollback persisted correctly, but psycopg's subsequent cleanup failed because SQL DEALLOCATE ALL is unsupported. DataGrip, DBeaver and pgAdmin were not tested. See the [versioned matrix and reproduction commands](phase4-compatibility.md) and evidence/phase4-pgclients.jsonl.

[Actual agent registry](phase4-agents.md)
