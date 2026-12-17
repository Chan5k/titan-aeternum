# Native synthetic import: planned resume and unsafe-state refusal

**One generated PostgreSQL table, one private TITAN voter. Not a Bastion migration, automatic exactly-once retry, a power-loss qualification, or a cutover.** No production endpoints, databases, data, or credentials are inputs. The published import fixture at `5a0c1ad18e9b4706b35d12e01fa024a02e25beb7` is the base; its no-resume CLI is unchanged.

## Run

In WSL/Linux with Python 3.11+ and local Docker:

```sh
python3 -B tests/convergence/test_resume_fixture.py -v
python3 -B tools/convergence/resume_fixture.py --binary /absolute/path/to/qualified/titan
```

Use `--docker /absolute/path/to/docker.exe` if needed on Docker Desktop. The script accepts no target directory, DSN, PostgreSQL dump, or existing service. It enforces the same executable SHA-256 and immutable local PG16 image as [the native fixture](IMPORT-FIXTURE.md) and refuses ambient Docker endpoint overrides or a nonlocal context. PostgreSQL uses a disposable, unexposed networkless container. All target data resides under a private newly created WSL `/tmp` directory and is removed after the four serial disposable cases. No timing conclusions are drawn.

## Design

1. Reuse the real PostgreSQL catalog + row extraction from the original fixture. Accept only the observed `public.convergence_rows(id BIGINT PRIMARY KEY, label TEXT NOT NULL)`, default-free C collation / UTF8 case. The real source default negative control fails the schema gate. The source server exits before any destination starts.
2. Strictly check the exact frozen catalog and full typed ordered corpus at each open. The sidecar includes the immutable source image ID, exact DDL digest, canonical manifest, seed and run ID. It lives in a mode-0700 owned directory; its mode-0600 regular file and checkpoint use a SHA-256 envelope, duplicate-key rejection and bounded reads. Publication is write to a unique file, `fsync` file, replace, then `fsync` directory. Only the owner may act within the private temporary fixture. An unkeyed digest detects corruption, not forgery by an adversary with the same OS identity.
3. Before sending DDL or a single-row mutation, durably record its in-flight marker. Send it at most once; require the exact native acknowledgement, applied index and affected-row count. Only then publish the acknowledged cursor and canonical prefix digest. Checkpoint and TITAN WAL are not one atomic commit. Any gap, including an outcome possibly committed but not durably acknowledged in the sidecar, requires refusal, never replay, invented IDs, or skipping to the actual row count.
4. Planned resume re-reads both files, checks their run identity, confirmed cursor, expected prefix digest and readiness. After the specific cold reopen, verify actual Engine status catalog (complete one-table roster and exact serialized column kinds, PK, nullability, uniqueness, defaults and references) at the elected applied/commit index. Fetch all rows with a native quorum query at that same index and compare exact typed signed-key order. The only allowed index and term changes since the ready checkpoint are the one expected election no-op and term advance. With exactly the known prefix and no competing writer, load the next row from the sealed source, not a local count guess.

## Observed evidence

Nine separate unit tests passed (including malformed/rehashed envelopes, wrong file mode, symlink, cursor/digest drift, old read index, catalog/data refusal and zero retry). Four live cases passed with seed **61729**, PostgreSQL **16.15**, and one native voter per case:

| Case | What happened |
|---|---|
| Planned stop | Persisted prefix of **19** rows / index **21**. SIGKILL and cold election at term **2** / index **22**; reloaded sidecars, compared the entire prefix and catalog, then inserted **29** distinct remaining rows. A second cold restart at term **3** / index **52** confirmed exactly **48** ordered distinct keys and all 48 typed rows matched PostgreSQL. |
| Uncertain reply | Persisted cursor **9**, then one real native insert committed. The harness observed the native response but deliberately withheld it from the importer, leaving a durable in-flight marker. The cold node at index **13** contained all **10** rows. Normal resume refused without making any requests at all (0 attempts; the witness separately issued read-only diagnostic queries). |
| Actual target data drift | An independent test mutation changed the first row's significant text before cold restart. Actual catalog + quorum read exposed the mismatch and resume issued zero SQL mutations. |
| Actual target schema drift | An independent test mutation added a table before cold restart. Actual Engine catalog exposed the extra relation; resume refused after status and issued zero SQL mutations. |

The full imported row fingerprint is `7c2c7db3eda1610211f011d1db3b7fb0c73e7f9dcc1211ed43d32a1f8e6e4966`. The unformatted [native JSON summary](RESUME-FIXTURE-EVIDENCE.json) records observed counters and artifact identities. Each run's separate source seal digest is deliberately run-specific. The harness did not alter the original import command's guarantees.

Known limitations: process-kill coverage only; this demonstrates native cold reopen plus reconstruction of client progress inside the private lab supervisor. It does not expose a persistent operator-run job or validate full controller crash/recovery. The lost reply is suppressed at the importer boundary, not a general network-fault or uncertain-write reconciliation proof. If a valid checkpoint is missing, corrupt, in flight, divergent, or not anchored to the expected source and one-election history, abort. No multi-voter or multiwriter resume, atomic batches, hardware power loss, two-phase commit, broad schema support or production safety is inferred.
