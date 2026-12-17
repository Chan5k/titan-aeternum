# Bastion: effective empty PostgreSQL schema rehearsal

**This is the effective schema of the public, pinned source migrations on a new, empty PostgreSQL 16.15 instance. It is not a catalog export from a deployed or customer database, backing data, an approved migration to TITAN, or a cutover.** No Bastion application, deployment file, seed/bootstrap/admin runner, payment service, or object storage was used.

## Reproduce

From the repository root in WSL/Linux with Python 3.11+, Git, and an existing local Docker engine with the pinned image:

```sh
python3 -B tests/convergence/test_bastion_effective_catalog.py -v
python3 -B tools/convergence/bastion_effective_catalog.py \
  --bastion-source /path/to/local/public-bastion-git-repository \
  --catalog-output /tmp/titan-new-empty-bastion-catalog.json \
  --expect-catalog-sha256 31dffd46db4cb4d10518950150a1916f01675d584cb46abdaf3c36d0bffd2087
```

Choose a **new** output filename on every run. On Docker Desktop WSL, set `--docker` to the local executable if needed. The script refuses remote Docker contexts/endpoint overrides, never pulls an image, accepts no DB connection string/credential, and deletes only its own run-labeled network-disabled container. No host files are mounted into PostgreSQL and no host port is exposed. Source SQL comes from 24 exact Git objects in commit `ec7adcd94da4a53701648194eb509c8c3ae91f49`, tree `43c5ac59db370707f75213770b012ef2cd7a9791`, read directly without checkout, filters or running project code. The run used immutable image `sha256:75f5a96988cdf694a215073c3e9c001b706b371e2f94df3967f2efdec2787f6b`, PostgreSQL catalog version number **160015**, UTF8 and C locale.

The immutable input lock includes ordered Git blob IDs and SHA-256 and the original `packages/database/src/migrate.ts` bytes' hash. A conservative lexer recognizes top-level statements and matches the audited order; it is **not** a general SQL parser/security sandbox. Review found 148 top-level statements: 44 CREATE TABLE, 34 ALTER TABLE, 61 index definitions, two extension statements (`citext`, `pgcrypto`), one append-only function and two triggers, and four historical UPDATE/DELETE transitions. Those exact DML files had no application rows to modify. The original source includes historical literal identifiers in DML; neither those values nor the raw SQL are copied into published evidence.

Partial/promisor clones must already have every pinned object locally. The read-only Git helper clears inherited Git overrides, disables lazy fetch and all Git transport protocols, and disables prompts. The later local-only hardening adds two offline regressions and does not change the historical PostgreSQL catalog, input lock, or SQL evidence. No new PostgreSQL replay is claimed for that change.

## Verified behavior

- **24/24 real migrations committed**. A separate bounded PSQL implementation follows the actual forward migration runner's semantics: create the same ledger, list applied names, execute each sorted raw migration and insert its ledger row within the same transaction, abort on first SQL error. The source TypeScript runner itself is not executed. Exact command tags and ordered committed ledger prefix are checked after every file. The four application data-transition tags were UPDATE 0, UPDATE 0, UPDATE 0 and DELETE 0; all **44** application tables were independently queried for emptiness without selecting their values.
- **24/24 already-applied files skipped** on the second runner pass in the same fixture. No second application of migration bodies or additional ledger rows. The catalog hash remained equal. This is not a second independent environment.
- A deliberate **SQLSTATE 22012** after a test-only table creation and ledger insert rolled back both. Read-only catalog output stayed equal; no residual probe relation or ledger row was present. A real migration SQL error would report the migration filename, safe SQLSTATE/progress and whether the failed name was recorded, rather than raw PostgreSQL errors or values.
- **12 focused tests passed**; the complete offline Convergence Python suite ran **75 tests**, no failures. The catalog is extracted in a read-only repeatable-read transaction with pinned deparse settings and ordered arrays. Only the public application schema and its rooted catalog dependencies are inventoried. Extension routine internals are excluded; extension versions are listed separately. Functions, FK targets and ordered key columns are from actual catalog data.
- The [machine-readable catalog and run evidence](BASTION-EFFECTIVE-CATALOG.json) records schema names, ordered columns and types, default categories and expression hashes, constraints/actions, index details and definition hashes, sequence options/ownership, application routine and trigger metadata, and stable `pg_depend` identities. It excludes DDL expressions/function body literals, row contents, sequence values, raw OIDs, timestamps from ledger rows, and secrets. A scan found no email-like literals. Definition hashes distinguish edits to the pinned public synthetic expressions without printing those expressions. Catalog `pg_depend` is not a complete runtime call graph: hard-pinned builtins and dynamically resolved procedural references can be absent, and the harness does not certify grants, deployment ownership, runtime query semantics, or arbitrary other schemas.

## Effective schema, not historical count

| Item | Observed |
| --- | ---: |
| Public ordinary tables | 44 application + 1 ledger |
| Columns | 408 including 2 ledger columns |
| Primary keys / composite | 45 / 4 (includes ledger PK) |
| Foreign keys / composite | 86 / 6 |
| Foreign-key deletion actions | 59 CASCADE, 26 SET NULL, 1 NO ACTION |
| Foreign-key update actions | All 86 NO ACTION |
| UNIQUE constraints / CHECK constraints | 20 / 32 |
| Indexes / partial / unique | 126 / 20 / 72 (count includes PK-backed indexes) |
| Sequences | 7 |
| Application routines / user triggers | 1 / 2 |
| Resolved catalog dependency edges | 799 |

The final catalog exposes **124 UUID, 83 TIMESTAMPTZ, 19 JSONB, five unconstrained NUMERIC, three CITEXT, two DATE, and one TEXT[] column** (timestamp count includes the ledger's timestamp). The five unconstrained NUMERIC fields are `organizations.credit_balance`, all three amount/balance fields on `credit_adjustments`, and `usage_records.quantity`; every one has `atttypmod=-1`. The two user triggers enforce append-only audit logs via a PL/pgSQL routine. Six effective composite FKs bind organization keys, so replacing them with independent FK columns does not preserve tenant linkage. No feature or compatibility gate should be widened based on a schema-only proof.

Observed canonical catalog digest **`31dffd46db4cb4d10518950150a1916f01675d584cb46abdaf3c36d0bffd2087`**; complete archived evidence SHA-256 **`7f56a518214f8773076b8f55ff9301d07822562a5892af4e81976719a9e256fd`**. The first run verified digest equality within a single fixture across ledger recheck and controlled rollback. A second fresh-server or independent extractor qualification is still separate. This digest applies only to the pinned image, source and extraction profile. It does not show production schema parity; migration eligibility still depends on qualified native semantics, application workload and independently checked data and operational gates.
