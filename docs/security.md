# TITAN security and recovery boundaries

**Run this build on one trusted workstation, with disposable data.** Five containers on one host exercise consensus between processes. They do not protect against a lost disk, a compromised Docker host, an untrusted local user or a malicious voter. Do not expose the database, bridge or console to a LAN, public interface, tunnel or relay. There is no TLS, encryption at rest, per-user login, tenant separation or configurable RBAC.

## Who can do what

| Interface | Authority | Boundary |
|---|---|---|
| Node client, `TITAN_TOKEN` | SQL including writes and DDL; status, manual checkpoint, simulation replay and link-fault controls | Shared operator authority, not an individual user. Treat diagnostics and transaction IDs as sensitive. |
| Node client, optional `TITAN_READER_TOKEN` | Standalone statements classified by the SQL parser as reads | No transaction/session attachment, peer messages or admin commands. No table or row grants. A read still consumes cluster resources and a log entry. The stock Compose file does **not** pass this optional variable. |
| Replica, `TITAN_PEER_TOKEN` | Raft messages only | Configured membership is checked; the secret is shared, not a certificate binding one identity to one voter. The protocol assumes honest participants and crash faults. |
| Console, `http://127.0.0.1:3090` | Operator access via a local server-side broker | The browser does not need the database token. The server checks Host and Origin for commands and WebSocket upgrades, and requires JSON plus a custom header for commands. These browser safeguards are **not** authentication of local processes. Anyone trusted to access this console must be trusted with the database. |

The default binary accepts numeric loopback endpoints only. Compose explicitly turns on private-container networking: each node listens on all interfaces **inside its container**, while the host mappings are `127.0.0.1:9411` through `:9415`. The bridge is shared with the other voters, not a cryptographic isolation layer. Do not attach unrelated containers. The runtime image uses a non-root identity. The Compose nodes drop capabilities, set no-new-privileges, use a read-only root filesystem and retain separate writable data volumes.

`tools/configure.py` creates two random credentials in the project `.env` without replacing an existing file. The binary checks for distinct 16–256 byte printable, non-space ASCII credentials. Keep the file readable only by the owner; ignore rules are not filesystem permissions. Do not share rendered Compose configuration, environment dumps, database volumes or credentials. Rotate a disclosed secret consistently on all affected nodes and clients during a planned restart. The top-level authentication token is removed before constructing a replicated SQL command. **SQL text and parameters themselves persist** in the Raft log; do not put credentials in either. Lifecycle events log operation categories, not full statements. This event stream is not a tamper-proof audit trail.

## Resource limits, not guarantees

| Guard | Configured bound |
|---|---|
| Node input | One newline-terminated JSON request per connection. 2 MiB before the newline, 3 seconds to read. Re-encoded SQL command at most 1 MiB. Scalar parameters only. |
| Response | JSON below 8 MiB before the newline; 4-second socket write timeout. The size check occurs **after serialization**, not before query execution. Use projections and `LIMIT`. |
| Admission | 96 simultaneous connections, 64 inbox messages, 24 pending proposals and one simulation replay per node. 2,000 authenticated non-peer requests per one-second window per node, not per principal. |
| Replication | Four in-flight sends per peer; 16 delayed inbound messages per node. Peer messages share the bounded inbox but do not use the client admission counter. |
| Transaction state | 128 active transactions, 32 savepoints per transaction. An entry-based lease defaults to 512 log entries, not seconds. |
| Container | 512 MiB memory, 48 PIDs and 16 MiB temporary filesystem per node. These are not limits on the persistent volumes or on the workstation's console. |

The protocol bounds wire frames and queue sizes, **not** intermediate query memory, disk usage, execution CPU or all work an authenticated client can initiate. The Raft log retains its history. Storage checkpoints compact live records and reclaim WAL space, but do not constitute log retention, secure erasure or backups. Monitor free space and leave room for the previous and staged checkpoint at once.

## What to do after a failure

1. **Unknown write outcome:** a disconnect, timeout or `RESULT_LIMIT` is not a rollback. A write can already be durable. Within the last 128 stored request receipts, retry with the **identical request ID and payload**. An ID with a different payload is rejected while retained. If the receipt may have expired, or a console submission generated a fresh ID, inspect the committed state first. Do not repeat a non-idempotent statement blindly.
2. **Lost quorum:** restore connectivity and wait for an elected majority. Local status is diagnostic, not proof of a committed write. A TCP send is not a quorum acknowledgment.
3. **Restart:** preserve the node's voter identity, membership and both data directories. The node checks the durable applied index against the committed log, then replays missing committed entries before serving. SQL success is reported only after committed application. Independent Raft and engine checkpoints are not a single cluster-wide snapshot.
4. **Storage fault:** stop the affected instance and preserve the original files. The store verifies versioned page and frame checksums, ordering, lengths and a redundant sequence watermark. A recognizable incomplete suffix can be discarded only when all acknowledged sequences remain recoverable. A damaged complete frame, bad page or missing committed data fails recovery. Do not force a restart by deleting individual files or resetting the watermark. Review a trusted backup or recovery plan offline before restoring data. CRC detects accidental damage; it does not authenticate data or detect every coordinated rollback.

## Verification scope

The following local tests exercise the boundaries without connecting to a running cluster:

```text
cargo test --locked --bin titan -- protocol::tests tests::listeners_and_membership_are_explicit
cargo test --locked --test storage
```

The first covers membership/listener configuration, credential separation, framing and decoder properties. The second covers logical and physical persistence, abrupt subprocess exit, staged checkpoints, torn tails and deliberate damage to temporary files. Neither is a penetration test, a real power-loss test, a production readiness certification or a substitute for an independent security review.
