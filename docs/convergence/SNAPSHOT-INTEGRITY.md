# Snapshot integrity rehearsal

**Scope: two generated relations in PostgreSQL 16 → an independent, empty PostgreSQL 16 instance. Not a Bastion backup, TITAN import, or cutover.** No production database, application account, bucket, payment provider, or connection string is used.

## Reproduce

From the repository root with Python 3.11+ and Docker on the same machine:

```sh
python3 -B tests/convergence/test_snapshot_integrity.py -v
python3 -B tools/convergence/snapshot_pg_fixture.py
```

The integration command uses an existing local `postgres:16-alpine` image and refuses to pull. If Docker Desktop's binary is not in the WSL PATH, pass its absolute path with `--docker`. The rehearsal creates exactly two isolated networkless containers, enables only the Unix socket, uses private temporary PGDATA, publishes no host ports, and removes only its own run-labeled containers. It accepts no database URLs. Before seeding or restoring, the driver queries each connected server separately with `SHOW server_version_num` and requires major version 16; the image tag alone is not evidence. The temporary index holds encoded synthetic keys and row hashes. Do not feed real records, secret-bearing dumps, or production endpoints into this rehearsal.

## What was observed

On PostgreSQL **16.15**, Docker image ID `sha256:75f5a96988cdf694a215073c3e9c001b706b371e2f94df3967f2efdec2787f6b`, all fourteen snapshot and version-gate unit tests passed. A separate integration run passed after the independent-QA correction. Both connected servers reported version number `160015` before data work:

1. Generate two related tables, one sequence, a composite primary key and a case-insensitive unique constraint, and seed three generated rows.
2. Hold an exporting read-only repeatable-read transaction. Both the row reader and `pg_dump -Fc --snapshot` import the same snapshot. A second session changes a row; the unfenced digest changes but the dump restores to the original digest. No sequence writer runs during capture.
3. Reject an archive with damaged magic; restore the good archive in a single transaction to the independent empty server; compare typed rows, ordered PKs, a separately specified table roster, stored creation descriptors, and native relational checks.
4. Match sequence definition and current position above 2^53 including `is_called`, FK orphan count, a case-insensitive lookup and exact numeric aggregate. Try an invalid child update: the restored PostgreSQL server rejects it and contents remain unchanged.

| Public synthetic relation | Count | Canonical SHA-256 |
| --- | ---: | --- |
| item | 2 | a65a19f40b58e8cfdcf6bd50064979ab620c7ceba4dbb37128dde29c26628532 |
| tenant | 1 | 098473656c3417b5bf668ba37bce16bf41ae70237dd89055c036879d2b3e2756 |

Fixture metadata digest: `c892e704d97eea349e05e120c4458de4f84e7c18a9fae091d0059f0c1f9e924d`. The post-fix archive was 4,689 bytes with SHA-256 `f236ca624b4b77b18e439af6847e617f8cc015ea0a9ebd3d8dc363418c4f0097`; archives include run metadata, so byte hashes are observations, **not** cross-run invariants. No raw archive is retained. The restored server was new; this did not prove restart recovery of an existing node or survival of power loss.

## Encoding and verification contract

In `snapshot_integrity.py` rows are strictly in catalog column order. Supported finite decimal numbers cross the boundary as exact text, never float; numeric column scale is retained in content. Equivalent numeric values cannot masquerade as two distinct primary keys. UUIDs are validated, binary payloads are hexadecimal, SQL NULL is not empty text or JSON null. Timestamps with offsets are compared as UTC instants at microsecond precision, timezone-less values as wall time. JSONB numbers are parsed without floating-point, object members sorted and duplicate members rejected. Text arrays preserve dimensional bounds, row-major element order, NULL, and empty strings. Ordered composite keys carry type tags and lengths, not delimiter joins. The SHA-256 includes schema metadata, relation, unambiguous key and value digests, and row count. The temporary SQLite index detects duplicate identities and makes stream order immaterial. Each descriptor has exactly `schema`, `table`, `row_count`, `schema_sha256`, and `rows_sha256`. Identifiers must be nonempty UTF-8 text without NUL. The count is an unsigned 64-bit integer, not a Boolean; both hashes are 64 lowercase hexadecimal digits. `InvalidManifestError` means malformed input, duplicate descriptors, or an invalid roster. `ManifestMismatchError` means well-formed manifests do not cover the independent roster or differ in row count or either digest. Both are `IntegrityError` subtypes. Passing reconciliation compares the supplied descriptors; it does not authenticate their provenance or substitute for producing them from independent databases.

Historical integration `c490c7b58e654eccbbfcdd8993a131c01082ae1a` passed its valid synthetic PostgreSQL run and 47 unit tests, but accepted identical malformed descriptors lacking count/digests, with null fields, or with a Boolean count and noncanonical hashes. Added tests reject these cases on either side while the rerun preserves the valid restore and logical digests. The historical harness did not explicitly check both server majors.

Unmapped types, typemods without an exact adapter, nonfinite values, non-UTF8/C source profiles (POSIX also supported), absent or NULL primary keys, and unqualified/non-bytewise key equality fail closed. Native SQL equality/uniqueness beyond these checks is *not* reimplemented in Python. In particular citext data is preserved, not reclassified as ordinary text for uniqueness. Calendar dates outside supported ISO years and unsupported offset forms reject. The integration extraction adapters are hard-coded to the **fixture**, not generated for arbitrary schemas; the program never promises to stream a production-sized backup. Its small fixture readers and archive buffer use memory. The canonical codec uses a disk index and protects against accidental logical differences, not collision-resistant authenticity of an untrusted source acting as signer.

The snapshot profile and the engine preflight are **separate**. This fixture fingerprints actual catalog constraint descriptions returned by PostgreSQL and marks its inventory `synthetic_fixture_catalog_only`. It must not be presented as a valid complete Bastion catalog or passed off as an engine semantic qualification. See the sibling engine preflight contract for explicit structured constraints, observed server profile and all required features. Representability in this codec does **not** mean TITAN can store, query, enforce or migrate the value.

## Remaining migration gates (design only)

- Inventories must be collected from a controlled disposable copy of the exact authorized Bastion source version. Cross-check runtime SQL, catalog, migrations, triggers, keys, sequences, defaults, tenant FKs and indexes. A candidate Bastion checkout `ec7adcd` already contains types and semantics not covered by the TITAN offline `examples/phase4_migrate.rs`: it is not a PostgreSQL import utility. `tools/phase3_backup.py` is a different facility for offline TITAN physical backups.
- Build a durable **sealed** extraction from a fixed consistent snapshot; validate and independently restore it before doing any target writes. Sequences are **not** governed by MVCC snapshots: quiesce sequence changes and capture their state, options, ownership and cache semantics. Do not infer a future value from MAX(id). If the exporting transaction dies and no sealed extraction is available, abandon that epoch rather than resuming from another snapshot.
- Implement a TITAN destination adapter, supported mappings, native constraints and synthetic business-invariant oracles. Validate all source and destination relations independently; do not compare one digest to itself. Do not transform extension or monetary semantics silently. Neither target import nor verified SQL privileges/ownership/ACL restoration are implemented here.
- Resume only using a durable destination ledger written atomically with each applied batch, keyed by snapshot ID, schema digest, table, immutable ordered key range, and batch digest. After ambiguous completion, use confirmed authoritative reads before any retry; reject changed payloads or split epochs. A bounded retry cache is not a substitute for a ledger. Prove interruption/restart/replay with a second implementation's oracle.
- Cutover requires an authorized write fence, proven consistency point including concurrent changes, complete runtime workload qualification, restore rehearsal, operational acceptance and explicit approval. Rollback before new target writes means restoring the original write authority; afterward it also requires verified reverse replay of every accepted mutation. **Never send writes to both databases ad hoc.** These safeguards are requirements, not implemented mechanisms or proof of zero downtime.

Official reference: [pg_dump snapshot option](https://www.postgresql.org/docs/16/app-pgdump.html), [snapshot synchronization](https://www.postgresql.org/docs/16/functions-admin.html#FUNCTIONS-SNAPSHOT-SYNCHRONIZATION), [sequence behavior](https://www.postgresql.org/docs/16/functions-sequence.html).
