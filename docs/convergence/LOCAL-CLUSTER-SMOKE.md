# Disposable native TITAN lab smoke

This standalone CLI does **not** create a production cluster, expose a remote service, reuse cluster data, replace Bastion's database, or hand out connection credentials. It validates one local synthetic SQL lifecycle against a trusted existing TITAN binary. It neither edits nor reads production configuration. The separate planner remains topology-only.

## Dry run (Windows or Linux)

```powershell
python -B tools/convergence_cluster_lab.py deploy/convergence/bastion-lab.json
```

It returns the planner's JSON without creating directories, launching processes, checking ports or connecting. The manifest contains only the planner's four existing keys. Valid profiles are fixed one voter and fixed three voters; local numeric IPv4 only, with the entire port range in 20000–39999. Select a different free range for concurrent runs. There is no "attach to existing cluster" mode.

## Execute on Linux or Ubuntu WSL

Execution needs Python 3.10+, a **non-root** ordinary user, a prebuilt trusted native Linux ELF named `titan`, and a trusted SHA-256 from the approved build or another trusted reference. Supplying an arbitrary file and its self-computed digest is not a trust check. The engine is not downloaded or built automatically; the hash identifies the binary tested, not a proof of source provenance. The binary must implement the known TITAN NDJSON/status contract and native successful-bind diagnostic. This CLI does not support native Windows binaries, Docker service provisioning, or remote hosts.

Use an explicitly private existing scratch parent on the Linux filesystem, **not an existing database directory, a symlink, or a typical Windows-mounted /mnt drive**, even if the Python code is stored there. For example, from your Ubuntu WSL shell, change to the checked-out project and run:

```bash
work_parent="$(mktemp -d /tmp/titan-convergence-smoke.XXXXXXXX)"
python3 -B tools/convergence_cluster_lab.py deploy/convergence/bastion-lab.json \
  --execute-lab --reopen \
  --binary /absolute/path/to/target/release/titan \
  --expected-sha256 YOUR_VERIFIED_64_LOWERCASE_HEX_DIGEST \
  --work-parent "$work_parent"
```

Without `--reopen`, the command stops all children immediately after the verified initial write/read and does not attempt cold restart. `--timeout-seconds` (2–60, default 15) bounds each readiness/convergence phase, not the combined runtime. The retained files are one fresh mode-0700 child named `convergence-lab-*` with separate `voter-N` storage and native process logs. No directory is recursively deleted; remove only your disposable synthetic scratch manually when no longer needed. Files may also be retained after a failure for diagnosis. Normal exceptions, SIGINT, and SIGTERM trigger shutdown of the specific owned direct children with bounded waits. SIGKILL of the Python parent, power interruption, or a malicious executable are outside that contract.

The process environment is newly created (no inherited credentials, dynamic linker options, TITAN mode switches, or feature flags). Four independent ephemeral role tokens per launch generation are generated only in memory and passed by environment, with reader/writer grants restricted to the synthetic table. No token is in the manifest, command arguments, output, or CLI diagnostics. A local privileged/same-user process can still inspect processes; TCP is plaintext and this is not a hardened isolation boundary. Do not use the CLI on a hostile host. Active port collisions are refused before contacting any service, and the CLI requires owned process liveness and the native post-bind event before using a listener. The OS reservation must be released to hand a port to the real binary; a competing bind can fail the run, and there is no listener inheritance or cryptographic server identity here.

On success the output contains actual loopback endpoints, relative fixture subdirectories, pinned binary digest, leader/term and commit/applied/log indices with matching engine state digests, the synthetic DDL and delegated writer insert receipt indices, and a delegated reader's exact-row quorum read. `--reopen` additionally stops all children, starts fresh processes with the same fixture and topology, and verifies the row after consensus converges again. The final state is `verified_lab_smoke_and_stopped` only after successful shutdown. Native redirects, timeouts, missing state, partial convergence, or mismatched content fail closed. No client discovery, production Cluster Manager, dynamic membership, mTLS deployment, backup/restore, Bastion adapters, sustained workload, failover injection, or production durability guarantee is implied by a smoke pass.

## Automated checks

```bash
python3 -B tests/convergence/test_cluster_lab.py -v
python3 -B tests/convergence/test_cluster_lab.py -v \
  --native-binary /absolute/path/to/target/release/titan \
  --native-sha256 YOUR_VERIFIED_64_LOWERCASE_HEX_DIGEST
```

The second command additionally exercises both native profiles and exact cold-reopen read, stop-without-reopen, wrong-digest rejection, live occupied-port refusal, and released native ports. It obtains test ports from the local policy range using bind only, and the test harness owns any synthetic listener it creates. Results pertain only to the independently pinned binary and this small fixture.
