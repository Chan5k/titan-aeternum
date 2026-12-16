# TITAN architecture and failure model

TITAN implements its own SQL processing, storage and consensus. Tokio, serde, and checksums are auxiliary dependencies, not database or consensus engines.

## First integration

`SQL parser and deterministic plans → transactional state machine → durable applied index`. A separate Raft log is persisted before returning vote/append acknowledgments. Each server applies only committed entries in order. A successful SQL response waits for the entry committed under the same term and applied durably on that node. All SQL, even reads, uses the leader's replicated path; there are no follower-local SQL reads. Node status is operational telemetry, not a linearizable database query.

The first deployment is one fixed five-replica Raft group for one logical database. Logical SQL tables are not shards. Membership, rebalancing, and multi-group two-phase commit require separate invariants and must not be inferred from the five processes. The transaction implementation can use global epoch validation to abort conservative conflicts rather than risk write skew.

### Boundaries

- Crash-stop/restart, message delay/loss/duplication, and minority partitions are modeled; malicious peers, Byzantine disks, and production multi-tenant operation are outside the first integration.
- The storage contract requires a successful durable write before acknowledgement. Docker Desktop, its filesystem, and the host drive must honor flush semantics. This is not a claim about surviving arbitrary simultaneous host or power faults; all five containers here share one PC.
- Node diagnostics and lab faults are scoped to this project. Client and peer tokens are separate. Loopback-only published ports are required. No external deployment or host firewall changes. Document and verify security gaps before any wider use.
- Any unsupported SQL or unsupported lifecycle request must fail explicitly. Unknown commit outcome after a transport timeout is not equivalent to a failed transaction; reuse a supported request id to reconcile, or inspect records before retrying.

## Ownership and dependencies

Storage exposes `open / get / apply / checkpoint`. SQL exposes a serializable in-memory catalog and deterministic `run`. Transaction logic owns applied-index durability, integrates SQL and storage, and must distinguish logical rejection from storage failure. Raft core is shared by transport and deterministic simulation. Node owns real network framing, handshakes and application of committed entries. Console and SDKs go through the public node protocol; they cannot update engine files directly.

See the verification notes and requirements matrix for actual coverage; a build or a five-node status display alone is not proof of correctness.