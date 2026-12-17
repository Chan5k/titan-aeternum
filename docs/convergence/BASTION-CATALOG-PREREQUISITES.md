# Bastion → TITAN: effective-catalog prerequisite map

**Blocked, incomplete, and catalog-only. Zero tables are serving-qualified.** This maps the actual schema observed after replaying the pinned source into an empty PostgreSQL fixture; it does not inspect a live deployment, import any data, test runtime SQL, widen the static schema gate, or approve any cutover.

## Reproduce

Run from the root with Python 3.11+. The mapper takes the **byte-exact** archive, not a resaved JSON document:

```sh
python3 -B tests/convergence/test_catalog_prerequisites.py -v

# POSIX Git with this local object present. This reads one Git blob; no checkout or fetch.
GIT_NO_LAZY_FETCH=1 GIT_ALLOW_PROTOCOL= GIT_TERMINAL_PROMPT=0 \
  git --no-optional-locks show \
  5a1115a3c12624dfa7e7226c0590145a97f97752:docs/convergence/BASTION-EFFECTIVE-CATALOG.json \
  > /tmp/empty-bastion-catalog-exact.json
python3 -B tools/convergence/catalog_prerequisites.py /tmp/empty-bastion-catalog-exact.json \
  --out /tmp/empty-bastion-prerequisites-new.json
```

On Windows or WSL with Git-style alternate object paths, obtain the source file from its original evidence location or export bytes with a Git installation that can read the original local object. A text-mode checkout can rewrite LF to CRLF and will be refused. Output is write-once. Exit **1** means the deterministic assessment finished and migration remains blocked; exit **2** means malformed, drifted, or unsupported input. There is deliberately **no exit 0** eligibility path. The ordinary [static schema gate](ENGINE-SCHEMA-GATE.md) remains authoritative in its own narrower role and is not run against this redacted archive.

## What was classified

- Source commit `ec7adcd94da4a53701648194eb509c8c3ae91f49`, tree `43c5ac59db370707f75213770b012ef2cd7a9791`, PostgreSQL 16.15 observed empty schema. Exact archived evidence SHA-256 `7f56a518214f8773076b8f55ff9301d07822562a5892af4e81976719a9e256fd`; decoded catalog SHA-256 `31dffd46db4cb4d10518950150a1916f01675d584cb46abdaf3c36d0bffd2087`. Both are required before mapping. Unknown type, default category, FK action, operator class, index shape, extension or application relation fails closed rather than falling back.
- The [deterministic report](BASTION-CATALOG-PREREQUISITES.json), SHA-256 `6ee23fc02452c25c293f198d7e34dfa6a5364394e475926ec611d81865225376`, maps 44 application tables plus the separately labeled migration ledger; 408 columns, 183 constraints, 126 indexes (20 partial), 7 sequences, one application routine and two user triggers. It dates evidence by exact source and fixture revision, not by guessing deployed SQL. Expression contents remain redacted; index and constraint descriptors use existing digests.
- The prerequisite vocabulary distinguishes scoped native synthetic evidence (BIGINT/TEXT), baseline engine syntax/surface without importer qualification, reviewed **offline only** evidence (UUID and explicit fixed decimal, separately bounded BIGINT DELETE CASCADE), unqualified semantics, and unresolved evidence gaps. Ordinary Boolean support is not native importer evidence. PostgreSQL INTEGER width enforcement, CITEXT collation, JSONB, date/time, text arrays, independent/partial indexes, CHECK, sequence defaults, audit triggers and generated defaults remain explicit prerequisites. The UUID index lab does not establish a PostgreSQL operator class or a serving index.
- Library/SQL lab references: combined typed private #19 specified source `1906044587c4248e8b4cce6625b1c3a63006420c`; offline BIGINT FK #18 source `27da596bc2193d67e9c21fce55088897d5892aa6`. No UUID FK extension or composed typed-serving fixture is claimed. No code was changed in those branches.
- **Every one of the 86 source FKs uses UUID**: 80 single UUID columns and 6 ordered composite UUID tuples. DELETE actions are 59 CASCADE, 26 SET NULL and 1 NO ACTION; all UPDATE actions are NO ACTION. None matches the reviewed BIGINT cascade type/arity. Need actual source-type and parent-key equivalence, correct runtime transactional behavior and all affected constraint semantics, even on an acyclic graph.

## FK ordering, cycles and exact tenant identities

The SCC condensation uses every declared child-to-parent FK. The report proposes five parent-first **component** batches containing 4, 17, 4, 6, and 11 components; there is no internal loading order for a cyclic component. This is dependency planning only. Runtime FK tuple equality, MATCH SIMPLE NULL behavior, atomic propagation, constraints on parent-key mutations, deferred validation, and loaded-row integrity require actual implementation and evidence; ordering is not a substitute.

| Cyclic component | Internal DELETE actions | Corrected offline cascade graph rule |
| --- | --- | --- |
| `builds`, `licenses` | 4 SET NULL: `builds.license_id → licenses.id`, `builds.recovery_of → builds.id`, `builds.retry_of → builds.id`, `licenses.protected_build_id → builds.id` | No internal CASCADE, so not rejected by this particular rule. Actual UUID and SET NULL semantics are not covered. |
| `projects`, `protection_profiles`, `signing_keys` | 2 SET NULL: `projects.default_profile_id → protection_profiles.id` and `projects.license_signing_key_id → signing_keys.id`; 2 CASCADE: `protection_profiles.project_id → projects.id`, `signing_keys.project_id → projects.id` | **The shape is rejected** when projected into that graph rule: a cycle contains a CASCADE edge. Actual UUID and SET NULL definitions are not admissible in the BIGINT-only lab in the first place. |
| `users` | 1 SET NULL self-edge: `users.suspended_by → users.id` | No internal CASCADE, so not rejected by this particular rule. Actual UUID/SET NULL and self-reference support remain unqualified. |

All internal UPDATE actions are NO ACTION. **None** of the cyclic components has only NO ACTION DELETE edges. The comparison is to the corrected source's graph rule at `src/sql/fk_lab.rs:32–35,116–118`, **not** to execution of this actual schema by the offline lab. The only tables with actual self-FK edges are `builds` and `users`.

All six tenant tuple FKs require preserving the exact pair and order, not replacing them with two independent foreign keys:

| Referencing tuple | Referenced tuple |
| --- | --- |
| `sentinel_ai_investigations(organization_id, scan_id)` | `sentinel_scans(organization_id, id)` |
| `sentinel_dependencies(organization_id, scan_id)` | `sentinel_scans(organization_id, id)` |
| `sentinel_evidence(organization_id, finding_id)` | `sentinel_findings(organization_id, id)` |
| `sentinel_findings(organization_id, scan_id)` | `sentinel_scans(organization_id, id)` |
| `sentinel_scan_artifacts(organization_id, scan_id)` | `sentinel_scans(organization_id, id)` |
| `sentinel_scans(organization_id, project_id)` | `sentinel_projects(organization_id, id)` |

Each has DELETE CASCADE and UPDATE NO ACTION. The report verifies the exact backing parent index and marks required tenant semantics separately from load order.

## Exact numeric policy

Five effective sites have `atttypmod=-1`: `organizations.credit_balance`, `credit_adjustments.amount`, `credit_adjustments.previous_balance`, `credit_adjustments.new_balance`, and `usage_records.quantity`. None is fixed scale. Reject binary f64, forced `NUMERIC(38,12)`, hidden rounding or narrowing, and storage as TEXT while pretending to preserve SQL arithmetic/index behavior. A future alternative must implement unconstrained exact semantics or separately gain approval for a proved domain narrowing and workload rewrite, with evidence of user-facing rounding, equality, aggregation, overflow, and reverse conversion. This empty catalog has no evidence about the values currently stored or allowed in production.

## Verification and limits

Eleven new offline tests and all **88** Convergence Python tests passed. The focused run traversed each of the 45 tables using an independent reachability oracle and verified the component batches, exact tenant tuple links, the three SCC action sets, the two distinct offline evidence scopes, all numeric blockers, raw/decoded hash provenance and refusal on unknown input. The test may reconstruct the historical one-line fixture for platform checkout line endings, then verifies its exact canonical hash; the actual CLI never normalizes untrusted archive input. No PostgreSQL or TITAN process ran. The catalog's 799 resolved dependency edges do not close procedural or dynamic SQL, grants/owner parity, driver binding, leases/locking, application invariants, external side states, verified deployed drift, or an authorized reversible cutover.
