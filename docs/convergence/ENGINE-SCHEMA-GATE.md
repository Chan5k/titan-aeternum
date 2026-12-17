# Operation Convergence: fail-closed static schema preflight

**Do not switch Bastion to TITAN based on this report.** This tool reads an explicit,
schema-only inventory. It does not inspect a live database, authenticate, read rows,
execute SQL, open a network connection, migrate anything, or approve a cutover.
It asks only whether all *declared* requirements stay within a conservative subset
of TITAN's archived PostgreSQL migration lab at `5b4bf4a1ef61514a93887a06670e369e253b8d22`.
The historical six-table lab does not certify any Bastion service or the live database.

## Run

    python -B tools/convergence/schema_gate.py schema-inventory.json
    python -B tests/convergence/test_schema_gate.py -v

Stdlib only, Python 3.10+. Stdout is one deterministic JSON of the form
`{version, baseline, scope, verdict, cutover_authorized, import_attempted, findings}`.
Exit **0** = `eligible-static-subset` only. **1** = `blocked`: valid enough to report
unqualified/incomplete declarations. **2** = `invalid`: malformed, incomplete
structural contract, missing/unreadable file or invalid UTF-8. Both 1 and 2 fail closed.
Here `inventory_complete:false` is an explicit acknowledged evidence gap. An
unrecognized field on a recognized object is invalid. An unknown constraint kind
is blocked as a whole regardless of any additional fields; it is never interpreted
as an acceptable constraint. Input is capped at 4 MiB. Duplicate JSON object names
and nonstandard JSON constants are rejected. No schema expression contents, raw rows
or secrets are echoed. Findings identify array paths, not sensitive values.

## Version 1 format

This minimal *synthetic* example shows a schema with one BIGINT primary key.
It is not a Bastion example.

```json
{"version":1,"inventory_complete":true,
 "source_profile":{"encoding":"UTF8","collation":"C"},
 "required_features":[],
 "tables":[{"schema":"public","name":"readings",
            "columns":[{"name":"id","pg_type":"bigint","nullable":false,"default":null},
                       {"name":"label","pg_type":"text","nullable":true,"default":null}],
            "primary_key":["id"],"constraints":[]}]}
```

All displayed keys are required. Table and column names are literal names, not quoted
SQL fragments. Strings carry PostgreSQL type names; use exact typmod, schema/domain
identity, original bounds and dimensions when present. Do **not** map unsupported
types into BIGINT/TEXT to make the gate pass. Every column default expression
(including identity/sequence/generated behavior) must be declared; a JSON null
means **no default**, not "unknown". Every table- or column-level primary key is in
`primary_key`. Every remaining constraint appears in `constraints`. Supported shapes:

```json
{"kind":"unique","columns":["label"],"deferrable":false,"validated":true,"nulls_not_distinct":false}
```
```json
{"kind":"foreign_key","columns":["parent_id"],
 "target":{"schema":"public","table":"readings","columns":["id"]},
 "on_delete":"NO ACTION","on_update":"NO ACTION","match":"SIMPLE",
 "deferrable":false,"validated":true}
```

Any other constraint can use `{"kind":"check"}` etc. to report a blocker without
disclosing its expression. Source-profile collation must establish the actual effective
C/POSIX byte semantics; do not infer it from the absence of an explicit COLLATE clause.
Plain PostgreSQL UTF8 is required. Only a narrow non-reserved bare identifier subset
is eligible; quoting/case-sensitive mapping isn't supported by the archived lab.

**Producer obligation:** the inventory must account for *every* table, dependency and
application requirement in scope. `required_features` is the overflow inventory for
features not already expressed by structured fields. Populate it with identifiers
for triggers, independent indexes (including partial/covering/expression and index
collations), column collations, explicit parity of index/constraint names, RLS or ACLs,
extensions, generated columns, schema-qualified domains, partitions, inheritance,
nonordinary relation persistence, view/rule dependencies, database functions,
unusual operator classes, altered schema/search path and every required SQL query
behavior not qualified here (e.g. `on_conflict`, `returning`, `worker_skip_locked`).
For uncertainty, include an unknown feature token and use `inventory_complete:false`.
No additional application capability is certified, so *every* nonempty declared
feature list blocks. This mechanism isn't a catalog crawler: an incomplete inventory
falsely attested complete could receive static eligibility. Production policy must
never substitute this producer's assertion for an independent PG catalog/DBA audit.

## Evidence and distinctions

- TITAN `src/sql/parse.rs:296–355`, `src/sql.rs:33–130`, `src/sql/eval.rs:5–14`:
  unqualified DECIMAL/NUMERIC parses as `Kind::Real`/binary f64; `numeric(p,s)`
  is rejected instead. INTEGER/SMALLINT map to the i64 category with no matching
  narrower overflow semantics. Do not coerce financial precision, range, collation
  or timestamps. Native Boolean exists but the archived importer handles only
  PostgreSQL OIDs 20 and 25, hence Boolean is not certified by this gate.
- `src/sql/parse.rs:288–295,360–478` and `src/sql.rs:89–130,226–249`: simple
  per-column PK/unique and typed REFERENCES to a parent PK; no self references.
  Composite keys/cycles, cascading/SET NULL actions, arbitrary column defaults,
  and policy features require separate engine implementation/evidence.
- `tests/phase4_pgclients_migrate.py:47–131` and `docs/phase4-compatibility.md`:
  old importer scopes to plain public tables, nonnullable BIGINT PK, BIGINT/TEXT data,
  acyclic references; only simple PK/unique btree indexes with ordinary semantics.
  This tool does not run that importer and deliberately doesn't certify collations,
  indexes, DML, privilege semantics or post-cutover behavior. TITAN's statement-wide
  UNIQUE staging and PostgreSQL's immediate UNIQUE rules deserve explicit mutation
  differential tests outside this gate.
- Real schema references from the `bastion-public` **local checkout**
  `ec7adcd94da4a53701648194eb509c8c3ae91f49` (do not assume remote owner/repo name
  from the checkout): `packages/database/src/migrations/0001_init.sql` declares UUID
  defaults, CITEXT unique email, TIMESTAMPTZ defaults, role checks and an organization
  membership composite primary key with CASCADE. Negative controls use these actual
  declaration shapes but neither open Bastion nor infer its live catalog or observe rows.
- No current Blackout stability/receipt/recovery blocker is cleared by passing
  this preflight. Backup, rollback, working ORM/client transactions, exact compatible
  types, native durable round trips, differential workloads, data reconciliation,
  independent review and separate owner-approved cutover remain outside its scope.
