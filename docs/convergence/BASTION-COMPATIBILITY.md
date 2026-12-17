# Bastion × TITAN: database compatibility and migration gates

**Decision: DO NOT CUT OVER.** This is a pinned, source-only audit of a clean Bastion checkout. It is not a query replay, a live database catalog, an assertion about installed migrations, or a production performance result. No production endpoint, row, credential, backup, billing event, installation or bucket was accessed. The proper first migration experiment is a disposable PostgreSQL schema restore with synthetic tenant data, not a production switch.

| Source | Audited revision and boundary |
|---|---|
| Bastion | `Chan5k/bastion@ec7adcd94da4a53701648194eb509c8c3ae91f49`; local `main`, origin tracking ref and remote main were equal when checked. Public-source scope: there may be additional private deployment changes. |
| TITAN | `Chan5k/titan-aeternum@5b4bf4a1ef61514a93887a06670e369e253b8d22`, native Rust SQL parser, PostgreSQL-wire compatibility and guarded-retry documentation. Qualifiers below describe this revision, not future feature branches. |
| Blackout | Draft PR #11 head `a439177be254d400b5e46ba9e526770d3ff14261`; targeted synthetic checkpoint/failover/retry evidence is not qualification of sustained five-voter operation or Bastion workflows. The original five timed-out writes are unresolved. A fresh fixture cannot establish the historical outcomes. |
| Collection | 24 ordered SQL migration files (`packages/database/src/migrations/0001…0024`), database client and migration runner, API and worker SQL source indicators; exact paths/lines from offline inventory tool. The example corpus in TITAN's Phase II docs is not Bastion's database. |

## Storage and service boundaries

`docker-compose.yml:4–20,53–98` defines a PostgreSQL 16 image, MinIO and separate named data volumes, plus the API and protection worker; that single compose file is not proof of every deployed service. `packages/database/src/client.ts:16–59` creates a node-postgres Pool per process, accepts parameter arrays, checks out a specific client for each explicit transaction and releases it after commit/rollback. This is **not** Prisma/Kysely. `packages/database/src/migrate.ts:13–51` creates the migration ledger and executes each whole SQL file plus ledger insert inside one transaction. Substituting a database URL cannot provide the missing SQL or ownership semantics.

Migrate relational records and references. Keep object bytes in the original object store. Checks must detect a missing object, duplicate object reference, outstanding upload or mismatched content hash without revealing keys or printing object contents. Changes at a payment service are not SQL transactions: exercise webhooks with generated local fixtures, never with live billing. Real auth/licensing records, private signing material and customer uploads do not belong in Git, fixture logs or this report.

## Source inventory and feature matrix

**44 application tables**, plus the migrator's own `schema_migrations`. Historical declarations: **61 explicit indexes** including **20 predicates** (not counting implicit PK/UNIQUE indexes); 86 REFERENCES including 59 ON DELETE CASCADE and 26 SET NULL; 34 checks, four multi-column primary-key declarations, 13 multi-column uniqueness declarations, two append-only audit triggers and one trigger function. These are counts of source declarations, not the current effective number of enforcement objects in a live database. Repeated definitions, later ALTERs, locally added indexes and manual drift need catalog reconciliation.

Status vocabulary: **bounded** = supported for a narrower contract; **blocked** = required operation/schema cannot be used unchanged; **unverified** = no applicable end-to-end equivalence evidence. Every table below is blocked **as declared** by at least one required type. No existing application subsystem thereby becomes "migrated".

| Requirement | Bastion evidence | TITAN baseline and required acceptance |
|---|---|---|
| UUID keys/defaults; timestamps/time zone/date/interval | 0001, 0007, 0019, 0022; 0001 init starts with `pgcrypto` and `citext`. | **Blocked**: `src/sql/parse.rs:288–359` has four scalar families and literal defaults, not UUIDs, timezone-preserving timestamps, DATE or server time functions. Test UUID byte/text interchange, UTC instant+microsecond fidelity, date boundaries, interval arithmetic, and concurrent generated IDs. A generated-text substitute is not native equivalence. |
| Case-insensitive identity | 0001 uses CITEXT for users, orgs and invitations. | **Blocked**: no CITEXT/collation equivalence in the declared TITAN types. Inspect source locale/collation/extension version; prove uniqueness with locale-appropriate Unicode fixtures and case-only races. Lowercasing by convention is insufficient. |
| Monetary precision, sequence allocation and driver conversions | 0007 credit ledger, 0001 usage balances/log IDs, 0019 usage. | **Blocked**: `NUMERIC/DECIMAL` maps to `Kind::Real` in TITAN; parameterized precision/scale rejected. Never import as f64 or choose arbitrary minor units. Preserve unbounded decimal values, sequence ownership/high-water marks, next-value safety under concurrency and JavaScript string codecs for bigint/numeric. A table max does not necessarily equal the source sequence. |
| JSONB and text arrays | 0001, 0003, 0005, 0007, 0019. | **Blocked**: validate NULL vs JSON null, large integers, UTF-8/escaping, object equality and JSON read/operators; preserve array order and SQL NULL. TEXT serialization + linked functions is not enough. |
| PK/FK, uniqueness, CHECK, partial/ordered/compound/functional indexes; audit triggers | 0001, 0004, 0007, 0013–0019, 0021–0024. | Single-column constraints are **bounded**; `src/sql/parse.rs:288–296,324–335,360–426` parses one identifier per key/ref, CREATE TABLE and limited ALTER, not general index/trigger DDL. Composites, predicates, FK actions and write-once audit policy are deployment blockers. Differential tests must include both acceptance and rejection, cascade/null propagation and null uniqueness, not just migration syntax acceptance. |
| Query surface | Source pattern inventory includes JOIN, ILIKE, typed casts, aggregate FILTER, ARRAY/ANY, string_agg, JSONB functions, date/interval, RETURNING and ON CONFLICT. | Bounded joins, filters, subqueries and aggregates are tested in `docs/phase2-sql-audit.md`; no general equality claim. `src/sql/parse.rs:181–211,427–467` returns errors for trailing unsupported SQL and models plain INSERT/UPDATE/DELETE without RETURNING or ON CONFLICT. Preserve row metadata, rowCount, precision, null ordering and error classes; execute complete parameterized Bastion statements. |
| Explicit session transaction, locking and work queue | node-postgres pool callbacks; FOR UPDATE, SKIP LOCKED, pg_advisory_xact_lock. | BEGIN/COMMIT and native phases do not imply PostgreSQL row/advisory-lock compatibility. `docs/phase4_pgwire.md` limits session behavior, binary types, payloads and transaction cleanup. Require actual isolation+ownership, ordered retries, cancellation and reentrant pool-release tests. Distinguish stale writer conflict from unknown outcome after losing an ACK. |
| Bounded request receipt vs business idempotency | Externally meaningful event IDs, leases, uniqueness/idempotency and billing receipts. | `docs/core-guarded-receipts.md`: scoped retained guarded requests, FIFO window of 128, checked per role; ordinary PgWire/explicit transaction and arbitrary writes not transparently opted in. Prove a durable business operation ledger and body match inside the same transaction. After ambiguous commit query that ledger before deciding; don't replace an expired token or blindly repeat side effects. |
| PostgreSQL-wire/ORM, deployment, remote credentials | node-postgres uses pooling and types not covered in the adapter's safe subset. | `docs/phase4-compatibility.md:3,12,23–28`: named node-postgres probe was bounded to one connection; snapshot rehearsal only covered a narrow BIGINT/TEXT schema. Gateway docs restrict endpoints/auth/session; no automatic equivalence for Bastion or production TLS/RBAC. Live cutover remains separately gated even if one driver's smoke test passes. |

### Per-table structural inventory

Origins are under `packages/database/src/migrations/`. “Type gaps” are observed nonprimitive type families, not the only blockers. “Indexes” count explicit source creations, not implicitly generated constraints. Referential targets include declarations made in later ALTERs. The JSON inventory tool emits column names/type labels and exact index origins; it deliberately neither prints default expressions nor infers final live column defaults.

| Table | Initial declaration | Type gaps | Indexes | Partial | Referenced tables |
|---|---|---|---:|---:|---|
| `account_flags` | `0007_platform_administration.sql:70` | BIGSERIAL, TIMESTAMPTZ, UUID | 1 | 0 | users |
| `admin_notes` | `0007_platform_administration.sql:58` | BIGSERIAL, TIMESTAMPTZ, UUID | 1 | 0 | users |
| `api_keys` | `0001_init.sql:236` | TEXT[], TIMESTAMPTZ, UUID | 2 | 0 | organizations, projects, users |
| `audit_logs` | `0001_init.sql:275` | BIGSERIAL, JSONB, TIMESTAMPTZ, UUID | 1 | 0 | organizations, users |
| `build_artifacts` | `0001_init.sql:158` | TIMESTAMPTZ, UUID | 2 | 0 | builds, organizations |
| `build_logs` | `0001_init.sql:148` | BIGSERIAL, TIMESTAMPTZ, UUID | 1 | 0 | builds |
| `builds` | `0001_init.sql:114` | JSONB, TIMESTAMPTZ, UUID | 9 | 6 | builds, licenses, organizations, projects, protection_profiles, uploads, users |
| `credit_adjustments` | `0007_platform_administration.sql:44` | BIGSERIAL, NUMERIC, TIMESTAMPTZ, UUID | 1 | 0 | organizations, users |
| `license_activations` | `0001_init.sql:219` | TIMESTAMPTZ, UUID | 1 | 0 | licenses, organizations |
| `license_security_events` | `0009_license_security_events.sql:3` | TIMESTAMPTZ, UUID | 2 | 0 | licenses, organizations, projects |
| `license_validations` | `0005_plugin_licensing.sql:22` | TIMESTAMPTZ, UUID | 3 | 0 | licenses, organizations, projects |
| `licenses` | `0001_init.sql:196` | JSONB, TIMESTAMPTZ, UUID | 2 | 0 | builds, organizations, projects, users |
| `mfa_recovery_codes` | `0010_mfa_recovery_codes.sql:3` | TIMESTAMPTZ, UUID | 1 | 1 | users |
| `org_invitations` | `0001_init.sql:42` | CITEXT, TIMESTAMPTZ, UUID | 1 | 0 | organizations, users |
| `organization_members` | `0001_init.sql:33` | TIMESTAMPTZ, UUID | 1 | 0 | organizations, users |
| `organizations` | `0001_init.sql:24` | CITEXT, NUMERIC, TIMESTAMPTZ, UUID | 0 | 0 |  |
| `platform_project_pins` | `0007_platform_administration.sql:90` | TIMESTAMPTZ, UUID | 0 | 0 | projects, users |
| `platform_settings` | `0007_platform_administration.sql:82` | JSONB, TIMESTAMPTZ, UUID | 0 | 0 | users |
| `projects` | `0001_init.sql:56` | TIMESTAMPTZ, UUID | 5 | 4 | organizations, protection_profiles, signing_keys, users |
| `protection_profiles` | `0001_init.sql:73` | JSONB, TIMESTAMPTZ, UUID | 2 | 0 | organizations, projects |
| `recovery_installations` | `0016_recovery_installations.sql:3` | TIMESTAMPTZ, UUID | 1 | 0 | licenses, organizations |
| `sentinel_ai_investigations` | `0019_sentinel.sql:51` | JSONB, TIMESTAMPTZ, UUID | 0 | 0 | sentinel_scans |
| `sentinel_ai_requests` | `0019_sentinel.sql:65` | TIMESTAMPTZ, UUID | 1 | 0 | organizations, sentinel_ai_investigations |
| `sentinel_billing_events` | `0019_sentinel.sql:74` | TIMESTAMPTZ, UUID | 0 | 0 | organizations |
| `sentinel_dependencies` | `0019_sentinel.sql:47` | JSONB, UUID | 0 | 0 | sentinel_scans |
| `sentinel_entitlements` | `0019_sentinel.sql:2` | TIMESTAMPTZ, UUID | 0 | 0 | organizations, users |
| `sentinel_evidence` | `0019_sentinel.sql:43` | JSONB, UUID | 0 | 0 | sentinel_findings |
| `sentinel_findings` | `0019_sentinel.sql:36` | JSONB, TIMESTAMPTZ, UUID | 1 | 0 | sentinel_scans |
| `sentinel_osv_cache` | `0019_sentinel.sql:73` | JSONB, TIMESTAMPTZ | 0 | 0 |  |
| `sentinel_projects` | `0019_sentinel.sql:9` | TIMESTAMPTZ, UUID | 0 | 0 | organizations, users |
| `sentinel_scan_artifacts` | `0019_sentinel.sql:31` | TIMESTAMPTZ, UUID | 0 | 0 | sentinel_scans |
| `sentinel_scan_policies` | `0019_sentinel.sql:14` | JSONB, TIMESTAMPTZ, UUID | 0 | 0 | organizations |
| `sentinel_scans` | `0019_sentinel.sql:18` | JSONB, TIMESTAMPTZ, UUID | 3 | 2 | organizations, sentinel_projects, users |
| `sentinel_usage` | `0019_sentinel.sql:58` | BIGSERIAL, DATE, TIMESTAMPTZ, UUID | 1 | 0 | organizations, sentinel_scans |
| `signing_keys` | `0001_init.sql:175` | TIMESTAMPTZ, UUID | 1 | 0 | organizations, projects |
| `subscriptions` | `0001_init.sql:253` | TIMESTAMPTZ, UUID | 0 | 0 | organizations |
| `support_sessions` | `0007_platform_administration.sql:98` | TIMESTAMPTZ, UUID | 2 | 1 | users |
| `tamper_recovery_jobs` | `0015_tamper_recovery.sql:10` | TIMESTAMPTZ, UUID | 5 | 2 | builds, licenses, organizations, projects |
| `tamper_recovery_nonces` | `0015_tamper_recovery.sql:33` | TIMESTAMPTZ, UUID | 1 | 0 | builds |
| `uploads` | `0001_init.sql:94` | JSONB, TIMESTAMPTZ, UUID | 2 | 1 | organizations, projects, users |
| `usage_records` | `0001_init.sql:264` | BIGSERIAL, DATE, NUMERIC, TIMESTAMPTZ, UUID | 1 | 0 | organizations |
| `user_sessions` | `0001_init.sql:301` | TIMESTAMPTZ, UUID | 1 | 0 | users |
| `users` | `0001_init.sql:13` | CITEXT, TIMESTAMPTZ, UUID | 4 | 3 | users |
| `wholejar_remote_keys` | `0014_wholejar_remote_keys.sql:2` | TIMESTAMPTZ, UUID | 1 | 0 | builds, licenses |

### Three transaction contracts to prove before replacing the adapter

1. **Billing-event deduplication / entitlements.** `apps/api/src/routes/sentinel-billing.ts:168–197` locks the current entitlement, inserts the provider event using conflict suppression + RETURNING, gates further work on rowCount, then updates entitlement and inserts the audit record. Test duplicate event, same ID/wrong body, concurrent update/reordered events, crash after commit before response, and read-back after promotion. Exact expected state comprises one durable event, correct entitlement and audit count. No external payment call.
2. **Credit balance with ledger.** `apps/api/src/routes/admin.ts:1053–1078` locks the organization, reads its PostgreSQL numeric balance, writes a new balance and a ledger entry; admin audit happens **after** the transaction. Existing application arithmetic explicitly converts to JavaScript Number. Do not equate matching an existing rounding error with numeric correctness. Specify scale/rounding and event identity, compare against an independent exact decimal oracle, exercise concurrent increments and unknown commit outcomes, and define an explicit audit contract rather than quietly changing it.
3. **Worker claim/lease.** `apps/api/src/routes/internal.ts:33–83,345` reclaims stale jobs, takes the oldest eligible build joined to a completed upload using `FOR UPDATE OF b SKIP LOCKED LIMIT 1`, then mutates it under that transaction. Test two concurrent claimers, one expired lease, wrong lease token, process interruption, ambiguous ACK and restart. Exactly one worker may finalize; no starvation assumptions or duplicate artifacts. License activation separately uses transaction-scoped advisory locks (`apps/api/src/routes/licensing-public.ts:51,124,230`), not merely a normal SELECT.

### Evidence contract and next gate

1. Reproduce this **static** inventory, then in an isolated PostgreSQL 16 instance replay every migration from empty; separately verify a backup restoration rehearsal. Obtain an internally consistent, read-only snapshot of the chosen source catalog/records **only** via the approved secure migration path. No operational metadata has been read by this audit.
2. Capture actual constraints and expressions, event triggers, types/typmods, collation+encoding, transaction isolation, pg versions, extensions, sequence state and ownership, dependencies/defaults and application migration ledger. Compare against source+deployed config. Record unknowns; do not mark complete when any facet is missing. Confirm original stable IDs, timestamp bounds, sequence gaps and referential cycles before importing.
3. Build/verify a target native type and DDL capability manifest; actual execution+reopen tests must prove data, constraints and deliberate rejection paths. A parser accepting a keyword (in particular NUMERIC) does not establish semantic equivalence. Allow dialect translations only through explicit, reproducible equivalence tests; never silently weaken constraints. A full-copy replica migration without a working write fence is a non-starter.
4. Run named workflow fixtures, generated equivalents, dual-engine negative controls, interrupt/resume, backup/restore, cold reopen, controlled failover and ambiguity reconciliation. Track P50/P95/P99/P99.9 at comparable durability and hardware including transaction failures; no benchmarks were fabricated by this audit.
5. Keep PostgreSQL, backups, production connection settings and MINIO intact. No remote exposure, cutover, decommissioning or rollback from Production have been exercised or authorized here. Require explicit go/no-go validation and a separate approval to retire PostgreSQL.

### Reproduce the inventory

```text
python -B tools/convergence/inventory_bastion.py --repo <path-to-Bastion> --commit ec7adcd94da4a53701648194eb509c8c3ae91f49
python -B -m unittest discover -s tests/convergence -p test_inventory_bastion.py
```

The tool reads Git blobs, not the worktree or environment. Runtime “query markers” are a scoped text index for investigators: comments, indirect helpers and generated SQL can cause false positives/negatives. The JSON is **not** a restore manifest and not input to an acceptance gate that requires a real catalog.
