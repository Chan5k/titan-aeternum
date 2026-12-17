# Operation Convergence — lab foundations

**Decision: Keep Bastion on PostgreSQL.** This change is a foundation for a local compatibility lab. It does not import Bastion data, start a TITAN cluster on anyone's behalf, switch a database URL, certify production behavior, or authorize a migration.

## Inputs and coverage

- TITAN baseline: `5b4bf4a1ef61514a93887a06670e369e253b8d22`. The native engine and Bastion application are unchanged.
- Bastion source audited: `Chan5k/bastion@ec7adcd94da4a53701648194eb509c8c3ae91f49`. The pinned public source is not an authoritative live catalog, dataset, or private deployment inventory.
- The [compatibility matrix](docs/convergence/BASTION-COMPATIBILITY.md) covers 24 migrations, 44 application table declarations plus a separate migration ledger, and 169 scoped application files. The [static schema gate](docs/convergence/ENGINE-SCHEMA-GATE.md) covers a conservative declared BIGINT/TEXT lab subset, not Bastion. Its input contract is intentionally separate from the source audit and the synthetic PostgreSQL fixture.
- The [cluster planner](docs/convergence/LOCAL-CLUSTER-PLAN.md) emits a deterministic plan, not a provisioned cluster or an availability/security guarantee. The [snapshot rehearsal](docs/convergence/SNAPSHOT-INTEGRITY.md) runs only against generated PostgreSQL data and a second independent, disposable PostgreSQL instance; there is no TITAN destination in that test.

## Verification on the integration checkout

| Suite or check | Result | What it establishes |
|---|---:|---|
| Source-only inventory | 5/5; two byte-identical pinned runs | Reproducible declarations and bounded source indicators; no inferred live catalog. |
| Static engine preflight | 15/15 | A raw source-only inventory fails with exit 2 (`invalid`); a schema-shaped but knowingly incomplete negative example based on declared Bastion UUID needs fails with exit 1 (`blocked`, nine findings). Neither tries an import or authorizes cutover. |
| Loopback plan | 17/17 | Deterministic plan, manifest collision and unsafe override rejection; no reserved ports, starts, or resolved credentials. |
| Canonical snapshot codec and fixture guard | 14/14 | Typed fixture values, composite identities, order-independent manifests, both-side malformed descriptor rejection, and PostgreSQL server-major guard. |
| Native PostgreSQL 16.15 rehearsal | 1/1 | Both networkless servers attested version number 160015 before data work; two generated tables, three rows, one shared MVCC capture fence despite a concurrent update, matching independent restore; invalid archive and orphan rejected. No raw dump kept. |

Historical integration `c490c7b58e654eccbbfcdd8993a131c01082ae1a` passed 47 tests, and its valid native rehearsal passed, but independent QA showed that identical malformed manifests could compare equal. This revision rejects missing/null digest or count fields, noncanonical hashes, and Boolean counts before comparison. The valid native rehearsal was rerun on this revision with separate server-major checks. Totals: **51 Python tests passed, zero failed**, plus the new native PostgreSQL run. These are scoped Convergence checks, not a TITAN engine regression count or external approval. Reproduce from the repository root:

~~~sh
python -B -m unittest discover -s tests/convergence -p 'test_*.py' -v
python -B tools/convergence_cluster_plan.py deploy/convergence/bastion-lab.json
python -B tools/convergence/snapshot_pg_fixture.py
~~~

The last command needs Docker and a preexisting local `postgres:16-alpine` image; it does not pull. The integration run used image ID `sha256:75f5a96988cdf694a215073c3e9c001b706b371e2f94df3967f2efdec2787f6b`. Its 4,689-byte synthetic dump had SHA-256 `f236ca624b4b77b18e439af6847e617f8cc015ea0a9ebd3d8dc363418c4f0097` in that run. Archive container metadata may vary: independently compare the logical digests in the snapshot notes, not archive byte hashes across runs.

## What remains blocked

- **Dialect, types, and app semantics.** Exact decimal behavior (including an independent precision oracle), native PostgreSQL UUID/CITEXT/JSONB/date and timestamp behavior, generated/default values, sequences, indexes/keys/constraints, transactional and lock semantics, and conflict/return behavior remain unqualified for the installed workload. Native UUID and PostgreSQL-vs-TITAN differential work are separate, in-progress experiments at this snapshot and are not shipped here. Native UUID alone would not unblock the schema.
- **Backend.** A separate read-only native client pilot passed its transport tests and observed present/absent reads on one disposable voter. It is not included here. It proves neither Bastion route compatibility nor writes, transactions, topology changes, failover or cutover.
- **Durability and operations.** TITAN Blackout (private PR #11) remains unresolved; later synthetic repetitions do not resolve the original five ambiguous attempts or qualify sustained five-voter operation. Independently validate a supported destination and typed reconciliation; rehearse interrupted import and restart, authoritative acknowledgement/outcome accounting, native workload parity, fencing, backup/restore and rollback. Never silently coerce data or blindly dual-write. Production use requires separate verification and explicit authorization.

## Work allocation

The coordinator launched six real Convergence workers on **GPT-6.2 Astra Ultra**. The first 6.3 Ultra attempt (`/root/convergence_architecture`) failed availability checks and did no work. The separate Blackout liveness assignment is not counted here.

| Worker | Assigned responsibility | State at this snapshot |
|---|---|---|
| `/root/convergence_db_audit` | Source compatibility inventory, workflow matrix, integration | Foundation evidence passed |
| `/root/convergence_engine` | Engine compatibility and fail-closed static gate | Gate passed; native UUID separate |
| `/root/convergence_data` | Snapshot integrity, isolated PostgreSQL restoration | Rehearsal passed; destination work separate |
| `/root/convergence_backend` | Read-only client pilot and precision oracle | Pilot passed and excluded; oracle separate |
| `/root/convergence_infra` | Loopback cluster manifest planner | Planner passed; no provisioner |
| `/root/convergence_independent_qa` | Independent tests and native differential qualification | Separate follow-up; no external approval claimed |

The parent coordinated scope. This status distinguishes completed foundation artifacts from open migration research; it is not external technical review.
