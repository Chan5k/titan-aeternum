# TITAN Phase II | transport security and grants

The Rust TITAN node supports TLS 1.3 with mutual certificate authentication, certificate pinning and a separate bearer credential per role. This supersedes Phase I’s statement that the node cannot use TLS. **The existing loopback demo is still plaintext.** Turning on TLS requires configuring every node and every client of that listener. It does not secure the HTTP console, sharding coordinator, or other processes. Do not expose those services to untrusted networks.

## Defensive review and changes

| Earlier boundary | Phase II behavior | Check |
| --- | --- | --- |
| The client and peer paths both used plaintext TCP. Transport membership trusted a shared token plus a caller-supplied voter ID. | A node in TLS mode performs mutual authentication on every connection. It verifies the presented chain and certificate purpose, checks the outbound service hostname/IP SAN, checks the destination pin before sending the Raft token, and matches an incoming pinned voter to its claimed sender. Peer pins and role pins must be distinct. | Three-process TLS test; `certificate_must_match_role_or_claimed_voter`. |
| A reader could not be restricted to a set of tables. Any SQL writer also had operator privileges. | Separate optional DML and reader roles, using the execution parser for statements, transaction controls and table scopes. Authority for a query never depends on its first token. | `delegated_table_scope_includes_nested_access`, `writer_authorization_and_query_contract`, live accepted/denied requests. |
| Duplicate top-level JSON fields silently collapsed during decoding. Whitespace-only IDs could reach a replicated command and fail later. | Strict top-level and pin maps, reject empty IDs before proposing. Reader/writer receipts and writer transactions have separate grant-scoped, bounded names. | `ambiguous_fields_and_empty_ids_never_reach_apply`, live writer/admin transaction with the same external ID. |
| The response cap applied only after allocating a complete JSON wire encoding. | A bounded serializer stops at the wire limit. This does **not** prevent the query from materializing a larger result. | `encoded_result_budget_has_exact_boundary`. |

## Deploy a private node listener

1. Provision a private CA offline. Issue an individual certificate/key pair per voter, with both serverAuth and clientAuth extended key usages, and a DNS/IP SAN matching its advertised peer endpoint. Use distinct clientAuth leaves for admin and each enabled delegated role. Never share a private key, include it in source, or mount the CA signing key into a node. Use restricted secret mounts and short-lived certificates.
2. Keep the existing unique high-entropy `TITAN_TOKEN` (admin) and `TITAN_PEER_TOKEN` secrets. Optionally add `TITAN_READER_TOKEN` and `TITAN_WRITER_TOKEN`. Use e.g. 32 random bytes independently hex-encoded for each, not passwords. The server compares SHA-256 token digests in constant time; this is **not** a password database. Peers need the outbound bearer token in memory.
3. On every voter set **all** of:
   - `TITAN_REQUIRE_TLS=1` (keep this separately enforced to avoid accidentally booting plaintext if the remaining settings disappear).
   - `TITAN_TLS_CERT`: local PEM leaf followed by any intermediate certificates.
   - `TITAN_TLS_KEY`: path to corresponding PEM private key.
   - `TITAN_TLS_CA`: path to trusted CA certificates, PEM.
   - `TITAN_TLS_PEER_PINS`: JSON object, exactly one string key for each configured voter ID including this node. Values are 64 hexadecimal digits, the SHA-256 digest of each DER leaf, not of its PEM text.
   - `TITAN_TLS_ROLE_PINS`: JSON object with `admin` and exactly the enabled `reader`, `writer` keys. Values use the same DER fingerprint format. This is a pin for an individual role certificate, not a CA fingerprint.

   Compute each pin on a trusted provisioning machine with `openssl x509 -in LEAF.pem -noout -fingerprint -sha256` and remove the label and colons. Verify the roster out of band. Mismatched local identity, missing options, invalid trust, malformed pins and ambiguous configurations fail before opening the data directory. No STARTTLS or optional downgrade occurs. Each client must supply its matching certificate/key and token and verify the node CA and hostname/IP. The Python harness below includes an explicit server leaf check too.

4. Optional grants: set `TITAN_READER_TABLES` or `TITAN_WRITER_TABLES` to a JSON array, e.g. `["ledger","positions"]`. Match exact canonical relation names (unquoted identifiers normalize to lowercase). If omitted the corresponding enabled role has access to **all tables**; `[]` authorizes no tables. Use identical policies on all nodes. Check `status.result.security` as admin before allowing traffic.
5. Redeploy consistently with a coordinated restart for key/pin, membership roster or policy changes. Drain or roll back active transactions before changing grants. Access and receipts are role-level, not per human. Changing a grant set changes its delegated receipt and transaction namespace, so resolve pending retries first. TLS mode does not hot-reload certificates or grant files.

| Credential | Authorized commands |
| --- | --- |
| Admin | Administrative commands and SQL including schema changes. The quorum `query` path remains strictly read-only. Cannot submit Raft RPCs. |
| Writer | SQL reads + INSERT/UPDATE/DELETE and parsed BEGIN/COMMIT/ROLLBACK/savepoint controls under its own transaction namespace. No DDL, status, simulation, partition, checkpoint or Raft commands. |
| Reader | Read AST only, including supported SELECT/EXPLAIN and `query`; no transaction attachment. |
| Peer | Raft messages only. In mutual TLS mode the certificate must also match the source voter. |

Table grants cover direct references including CTE definitions, derived tables, joins, nested expressions and subqueries. They are **not tenant isolation**: foreign-key/unique constraint outcomes can reveal information indirectly, queries share resources, and admin diagnostics include schema/session metadata. There is one shared credential per configured role, not a per-user login service. No row/column grants, online revocation service, tamper-proof user audit, encryption at rest or Byzantine voter defense is claimed. Secrets included deliberately in SQL/parameters or IDs are not magically redacted from data files. Nodes still log redacted operation categories, not full SQL.

Resource bounds remain scoped. A TLS handshake has a 3 s timeout under the existing 96-connection cap. The existing 2 MiB input, 1 MiB re-encoded SQL, 8 MiB output and authenticated client admission window are **not** per-principal CPU quotas. JSON parsing occurs before that admission check. Peer traffic and client traffic share connection capacity. Status `handshake_errors` counts failed or timed-out inbound TLS acceptances, not all role denials. Byte counters are application-frame bytes, not TCP/TLS overhead. An output-limit result can follow a committed operation.

## Reproduce

Run in an isolated Linux environment with Cargo, Python 3 and OpenSSL CLI:

```sh
cargo test --locked --lib sql::permissions
cargo test --locked --bin titan protocol::tests
cargo build --locked --bin titan
python3 tools/phase2_tls.py --binary target/debug/titan
```

With a custom `CARGO_TARGET_DIR` use that directory instead of `target`. The harness creates a temporary private CA and one-day leaves, random tokens, fresh loopback ports and independent data directories. It starts three real child nodes, checks misconfiguration and TLS rejection paths, tests role scopes and retry isolation, kills its own elected child, verifies a committed row through a new leader, rejoins the old node, and checks its own logs/storage for the randomly generated bearer strings. It emits JSON without credentials and removes its temporary files. This is a finite acceptance test, not a production certification.

## Captured proof

The [release test transcript](../evidence/phase2-mtls-protocol-tests.txt) contains eight passing protocol tests. The [real three-voter run](../evidence/phase2-mtls-ext4.json) used a fresh ext4-backed directory and an unchanged executable, with [verified SHA-256 digests and filesystem](../evidence/phase2-mtls-ext4.txt). To repeat on a Linux ext4 workspace:

```sh
cargo build --release --locked --bin titan
mkdir -p .tls-data
TMPDIR="$PWD/.tls-data" python3 -B tools/phase2_tls.py --binary target/release/titan
```

All eight configuration negatives failed before opening a data directory. Five TLS negatives changed the original leader's inbound handshake-error counter from 0 to 5; a restart resets that process-local counter. Nine authenticated requests were denied with `UNAUTHORIZED`. One replicated SQL read and three quorum reads observed the same committed row after the writer retried a single increment and across leader termination, failover and restart. The run checked 18 disposable node files for its generated bearer strings. Which voter wins a real election may vary. These checks cover one small workload and crash, not arbitrary failure histories or all possible secret transformations. Earlier runs without the ext4 suffix used the cloud machine’s temporary memory filesystem; do not treat them as physical storage durability evidence.
