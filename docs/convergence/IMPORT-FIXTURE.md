# PostgreSQL → TITAN: bounded native import proof

**Only one generated table in a disposable lab. Not a Bastion importer, an interrupted import recovery test, or a cutover authorization.** No production endpoints, files, credentials, or data are inputs.

## Reproduce

Run from this private stacked TITAN checkout in WSL/Linux (Python 3.11+, local Docker using a Unix socket or Docker Desktop named pipe). The code pin is `c7d294b6a4a35218ab71f7c456b003909d28e3c4`, atop the lab-foundation revision `e65ca26274c4274496526436fa118461365e9719`. It contains the importer, the exact schema gate and the snapshot helpers. Do not run these commands from the original standalone importer contribution; that checkout lacks the gate.

Verify the effective code bytes before reproducing from a later documentation tip:

~~~sh
git diff --exit-code c7d294b6a4a35218ab71f7c456b003909d28e3c4 HEAD -- tools/convergence tests/convergence
~~~

```sh
python3 -B tests/convergence/test_import_fixture.py -v
python3 -B tools/convergence/import_fixture.py --binary /absolute/path/to/qualified/titan
python3 -B tools/convergence/import_fixture.py --binary /absolute/path/to/qualified/titan --seed 106729
```

If Docker Desktop is not available as `docker` in WSL, pass the absolute path to `docker.exe` using `--docker`. The test refuses ambient Docker endpoint overrides or a nonlocal context. It will not pull an image. It requires the already-qualified TITAN executable (SHA-256 `9745c604747e3bb91e1baadd085a3c1b5b6954a0eb911336da7950d54d01044d`) and the locally installed immutable PostgreSQL image ID `sha256:75f5a96988cdf694a215073c3e9c001b706b371e2f94df3967f2efdec2787f6b`. The current runner inspects and launches by that exact ID with pulls disabled, then independently checks the server major version before fixture setup; no mutable tag is used. If rebuilt elsewhere, compare bytes and do not claim that a nonmatching binary belongs to these results. The schema check uses the Convergence V1 static gate; its archived static baseline is `5b4bf4a1ef61514a93887a06670e369e253b8d22`, **not** an assertion that the native executable was built from that commit. The recorded live witness used the original importer code contribution `98113f11530735f2d8c43606cef3ab27d21313c4` with the helper files supplied from `c490c7b58e654eccbbfcdd8993a131c01082ae1a` in a composite working tree. This stacked checkout fixes the packaging and pins the run image; live results below were not rerun on this revision.

## What was observed

- **12 importer unit tests passed on the stacked code** (63 total foundation and importer tests). They cover invalid schema, lossy/ill-formed/unordered keys and text, non-quorum or mismatching reads, stale/error acknowledgements, zero retry after a test-only dropped reply, the immutable image launch arguments, and no container startup after an image mismatch. These are unit checks separate from the historical live databases.
- **Two historical live native runs passed on the composite inputs described above**, each with a fresh PostgreSQL 16.15 source and a fresh TITAN one-voter data directory. Each generated 48 rows in exactly `convergence_rows(id BIGINT PRIMARY KEY, label TEXT NOT NULL)`. The source has no extra defaults, constraints, or indexes besides the PK. A real PostgreSQL `ALTER COLUMN SET DEFAULT` made the schema gate reject the live source before any destination process existed. After removal, catalog and sorted rows were read inside the same read-only repeatable-read transaction. The runtime catalog/profile has an exact fixture allowlist in addition to the general static gate.
- The script started a native TITAN process on an ephemeral WSL loopback port using fresh tokens and private data; it confirmed the process owned the listener. It sent one real DDL command and 48 separate typed bound-parameter native SQL mutations. There was no PgWire adapter, SQL string interpolation of destination values, or reused destination state. Every verified response had the expected applied index and affected-row count.
- At term **1**, index **50**, an actual native quorum read matched **every** PostgreSQL row and type in signed-key order. The original process then received SIGKILL. A new process on the same isolated durable data elected term **2** at index **51** and matched every row again via a quorum read. Corpus checks include signed BIGINT extremes, integers outside JavaScript’s exact range, empty and significant whitespace, newline, Unicode line separators, combining and precomposed characters, and a 2 KiB value.
- All manifests were generated independently from the PostgreSQL extraction, initial typed native read, and reopened typed native read. The run did not accept external descriptors. Exact equality preceded hashing.

| Seed | Matched rows per checkpoint | All three canonical row hashes |
|---:|---:|---|
| 61729 | 48 | `7c2c7db3eda1610211f011d1db3b7fb0c73e7f9dcc1211ed43d32a1f8e6e4966` |
| 106729 | 48 | `75eff7a71b1b4b2edfce2ad88c41076c002fd19cb7fe3b9c6efeafd371c64286` |

Both runs observed the same fixture schema hash, `e43aa784ddde5978b91274e8a6984ff3ff1fdbc1abdf9d0c19e00def953db7bc`. The default-seed raw summary is [IMPORT-FIXTURE-EVIDENCE.json](IMPORT-FIXTURE-EVIDENCE.json). These are observed historical outcomes, not a proof of all possible data or schedules.

## Nonclaims

The private source container has no network and no exposed ports. The run removes only its own labeled container and deletes its own temporary in-process fixture tree after stopping the native process. The only interruption is a process kill **after** complete acknowledged import and exact initial readback. This is **not** power loss, partial-import restart, replicated three-voter fault coverage, transaction-level multirow atomicity, production security qualification, or throughput measurement. Incremental SQL is configured, not profiled here. On any uncertain mutation acknowledgement the suite makes no retry and abandons the fixture; it does not use a bounded receipt cache as a durable resume ledger.

The experiment proves no compatibility with Bastion-specific UUIDs, numeric/timestamps, JSONB, citext, tenant keys, FK actions, routines, billing, uploads or general SQL behavior. It never writes application data, configures replicas, enables dual writes, or changes any user's deployment.
