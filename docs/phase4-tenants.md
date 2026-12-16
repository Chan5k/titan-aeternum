# Phase IV | Local multi-customer qualification

**Scope:** trusted, single-operator Linux lab. The [Python control plane](../tools/phase4_tenants.py)
provisions actual independent TITAN groups, not per-customer table prefixes, SQLite,
or a mocked service. Its project catalog and usage counters live in the operator process.
All project roots, including their archives, are **temporary**. Use only disposable data.
This is not a network-accessible control plane or a persistent cloud service.

## Reproduce

Run from the checkout on Linux/WSL with Python 3.11+, OpenSSL with TLS 1.3, the
OpenSSL CLI, taskset, /proc, a writable private home on local disk, and at least
three available logical CPUs. The live test reaches nine simultaneous native voter
processes, plus short-lived native archive verification processes at separate stages.

```sh
cargo build --locked --release --bin titan
python3 -B -O tests/phase4_tenants_unit.py
python3 -B -O tests/phase4_tenants_live.py --binary target/release/titan
```

The [first trace](../evidence/phase4-tenants.json) and [repeat](../evidence/phase4-tenants-repeat.json)
ran with the local Phase IV Linux executable (SHA-256
`ac989c2666856d29a7c649233a2ca51e824a45d5dc78cd3eb7abc336de09109d`).
Both include exact Python input hashes; builds, ephemeral identities, process IDs,
election outcomes, counts and timings may vary. [Seven admission/policy tests](../evidence/phase4-tenants-unit.txt)
cover simultaneous capacity, FIFO order, timeout cleanup, exception cleanup,
shutdown while a caller is queued, strict policy bounds and name validation.

### What the live drill checks

1. Provision alpha/payments and beta/payments under different private directories,
   with distinct CAs, leaf pins, role/peer tokens, ports and logical CPU allocations.
   Start two groups of three real TITAN voters. Require all members to agree on a leader,
   commit/apply/log indexes and the SQL data digest. Confirm the transport and pin mode.
2. Seed 1,024 rows in **each** group under identical table names, primary keys and
   request IDs but different values. Compare every row of ordered quorum reads
   to independently computed expectations. Initial first balances are 103 and 907.
3. Exercise foreign client identities in both directions. The caller deliberately trusts
   the target server CA and expected pin. A foreign client certificate must yield a failed
   exchange and a server TLS rejection counter increase. A current certificate with
   the other project's token must yield UNAUTHORIZED. Also reject reader mutations,
   writer DDL and unauthorized table reads/writes. Do not equate timeouts with denials.
4. While alpha repeatedly sums its own ledger, force an excess alpha call to receive
   Busy and commit ten increments on beta. Check beta's balance after each write.
   Actual repeated scans numbered **147** and **142**; each run saw one admission
   refusal and ten verified beta writes. This is a bounded contention drill, not a
   throughput benchmark or proof of isolation under an arbitrarily heavy query.
5. Stop alpha only and commit another increment on beta. Capture the full stopped
   alpha group with the [existing offline archive](phase3-backup.md). Check that
   the backup point is not resolved through beta's project. Replace alpha credentials
   while offline, verify old certificate/token rejection after restart, and confirm
   beta's voter PIDs did not change.
6. Commit another alpha increment. Kill all six owned voters and reopen them from
   their existing private data roots. Verify all rows and retry one retained command ID
   per group; first balances remain **104** and **918**, not 105 and 919. Restart
   through verified reads took **1.353 s** and **1.311 s**; this excludes shutdown.
   The controller remained alive. This tests process loss, not host power loss.
7. Recover the older alpha point as alpha/history under new keys in a third group.
   Verify the original first balance **103** and data digest. Provisioning through
   the first fully verified read took **1.027 s** and **1.075 s**. Reject source
   credentials. Change only the copy to **200**, confirm the original groups still
   read 104 and 918 and each group's replicas agree. Refuse deletion while running
   or with the wrong name, dispose the stopped copy on exact confirmation, and verify
   stale handles cannot restart it. Read both originals again before lab cleanup.

The [live test](../tests/phase4_tenants_live.py) emits JSON only after all checks
and cleanup succeed. Its witness hashes cover complete ordered SQL rows;
the separately recorded engine data hashes are not the sole oracle.
These numbers apply to this small disposable workload, not an RTO commitment.

## API for a private experiment

```python
from pathlib import Path
from tools.phase4_tenants import Lab, Policy

with Lab(Path("target/release/titan")) as lab:
    policy = Policy(parallel=2, waiting=4, tables=("ledger",))
    group = lab.provision("demo", "books", policy)
    group.start()
    group.sql("CREATE TABLE ledger (id INTEGER PRIMARY KEY, balance INTEGER)",
              role="admin", request_id="schema")
    group.sql("INSERT INTO ledger VALUES (?, ?)", [1, 50], request_id="deposit")
    print(group.query("SELECT balance FROM ledger WHERE id=?", [1], wait=1))
    print(group.usage())
    group.converge()
    group.stop()
    point = group.backup()["point"]
    fork = lab.provision("demo", "review", policy, source="books", point=point)
    fork.start()
    print(fork.query("SELECT balance FROM ledger WHERE id=?", [1]))
    fork.stop()
    lab.delete("demo", "review", confirm="demo/review")
```

- Lifecycle operations belong to the controller thread. Use worker threads only for
  query/sql. Roles select local credentials; **never expose role selection to an
  untrusted client**. Native TITAN enforces pinned mTLS, tokens and table grants.
  The trusted controller holds every credential. Caller-supplied SQL request IDs
  should be unique per command; reconcile uncertain responses, never blindly retry.
  This API does not automatically retry, follow redirects, or coordinate transactions
  across groups. Recheck convergence after an election before resuming.
- Admission uses separate FIFO queues with finite wait, no newcomer bypass,
  simultaneous call limits and no preemption of an executing query. Busy/Offline
  are pre-dispatch failures. Operator stop refuses in-flight work. Lab exit closes
  admission, cancels queued work and waits for admitted calls before shutdown.
  Limits apply to **calls through this controller only**; clients with native
  credentials can connect directly. No server-wide queue or billing guarantee.
- Each project receives one disjoint logical CPU for its voter processes within
  this lab, not a dedicated physical core. The usage snapshot checks thread affinity,
  reads Linux process user+system ticks and RSS, counts logical bytes in the replica
  data tree, and records controller-level call outcomes. RSS includes shared pages.
  Process counters restart with each voter; SQL API counters span a project's
  lifetime but exclude direct probes, status calls and archive work. This is not
  peak usage, disk accounting for logs/archives, or a hard RAM/storage quota.
- Only three static voters are supported per project. One-day local TLS leaves and
  independent trust roots are for testing. Rotation is a cold full-group replacement,
  not online renewal, per-session revocation or a key vault. The private root is
  accessible to the same OS identity. No network namespaces, hostile local-user
  protection, encryption at rest, cgroup limits or external infrastructure.
  The inherited offline backup validator uses separate short-lived **plaintext
  loopback** probes with fresh random tokens on disposable copies. Project
  listeners themselves require mutual TLS. Backups and credential files are sensitive.
- Backups require stopped, settled groups. Recovery creates a fork **only** at
  a known capture in the same organization under the same policy. It never replaces
  the original. Deletion removes the selected lab-owned temporary project and its
  archive; it is not cryptographic erasure. Normal exit cleans all projects.
  A forced controller kill may leave temporary files and processes behind; do not
  assume automatic maintenance, restart supervision or controller crash recovery.
