# Local cluster manifest planner

Operation Convergence, isolated engineering tool, schema version 1. This is a **planner**, not a database provisioner, running management console or migration. It returns an inspectable native argument vector and relative storage layout. Generating a plan changes neither process state nor durable files. There is intentionally no start/stop/delete action, outbound connection, generated password, guessed health signal, or remote listener.

## Run

With Python 3.10+ and no third-party packages:

```sh
python -B tools/convergence_cluster_plan.py deploy/convergence/bastion-lab.json
python -B tests/convergence/test_cluster_plan.py -v
```

Pass **every** cluster manifest on the same invocation to detect conflicts across names and listening ports. Output ordering is independent of input order. Invalid inventory exits 2 and emits no partial plan. File arguments must be explicitly supplied trusted JSON manifests; unknown fields, duplicates in JSON, oversized files, malformed identifiers and non-integer ports are refused. Do not feed real configuration files or credentials to this command.

The published example proposes three fixed local voters on 127.0.0.1 ports 27140–27142. For a one-voter lab select `single-voter`; this is not redundant and does not qualify the existing 3–31-voter offline backup tool. A plan uses a contiguous dedicated policy window 20000–39999, not a reservation by the operating system. There are exactly four input fields: `schema_version`, ASCII slug `name`, `profile` (`single-voter` or `replicated-three`), and integer `base_port`. Hosts, peer addresses, arbitrary paths, TLS policy and credential literals cannot be overridden by input. Each output role is a logical **reference**, never key material or a currently resolved secret. The proposed operator/peer/reader/writer namespaces are distinct and are not authentications or authorization grants.

## What the plan proves and does not prove

- The selected inventory has deterministic non-overlapping listener names and ports, relative storage paths, and distinct credential-reference namespaces. It does **not** check used ports, omitted manifests, disk availability, directory aliases, old process state, credentials or voters' health. Do not invoke the vectors directly against a directory that may already exist.
- Native argument names and numeric loopback membership follow `src/main.rs`. All voters get the same fixed map; quorum is a mathematical threshold (1 or 2), never a live health result. Loopback-only plaintext is an explicit **private, trusted host lab** scope, not security for production or sharing with other local users. There is intentionally no `titan://` DSN and no claim a PostgreSQL driver works.
- Before any future provisioner runs a plan, it must create a dedicated owner-only state root, atomically reserve namespace/storage and ports with concurrent-manager tests, validate symlinks/junctions, refuse collisions with real services, resolve distinct externally held secrets, and enforce durable inventory/rollback if startup is partial. Batch plan collision tests alone prove none of those runtime behaviors.
- Current native group recovery tooling in `tools/phase3_backup.py` / `docs/phase3-backup.md` operates on a stopped converged group of 3–31 voters with isolated restore, not online or one-voter production backups. The three-voter plan enables no backups and makes no RPO/RTO claim. An actual restore rehearsal plus application-level cross-checks remains mandatory.
- MONOLITH's existing static loopback broker is not modified. Monitoring, credential rotation, durable process lifecycle, checkpoint/backup execution, role management, storage monitoring, secure remote transport and explicit delete confirmation require separate implementation and native qualification. Existing Blackout reliability gates and explicit owner approval remain in force. Bastion PostgreSQL/MinIO configurations and data sources are untouched.
