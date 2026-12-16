# TITAN Phase IV | PostgreSQL protocol lab

**Scope:** a separate, local PG v3 gateway over the replicated TITAN SQL engine.
It does not start with the Windows dashboard. There is no PostgreSQL backend
or canned response for any driver. Wire compatibility is narrower than SQL,
catalog, ORM or application compatibility. Native TITAN errors are not an
exact PostgreSQL error oracle. Use only a disposable cluster and synthetic data.

## Reproduce the packet lab

From the checkout in Linux/Ubuntu WSL, with Python 3.10+ and OpenSSL:

~~~bash
cargo build --release --locked --bin titan
python3 -B tests/phase4_pgwire_live.py --binary target/release/titan
# Or, from the Windows Phase IV checkout inside WSL:
python3 -B tests/phase4_pgwire_live.py --binary .titan-local/titan-phase4-linux
~~~

The lab creates new credentials, a one-day server certificate, a temporary
directory for each voter, and an ephemeral loopback gateway port. It never uses
the Windows console database. TCP ports are preflighted; an existing listener
makes the run fail rather than reuse it. The raw client independently checks the
SCRAM server signature, PG frames, transaction visibility and typed row bytes;
a native client cross-checks the changes. The test stops three **own** voters,
issues a read and requires a cancellation before restoring quorum. An absent
final `complete: passed` record or any nonzero exit is not a pass. Outputs
include binary and gateway hashes, not passwords or session keys. The driver
matrix is a separate integration test, not inferred from these raw packets.

## Standalone interface

Provide a **separate disposable** cluster's synthetic backend token in
`TITAN_TOKEN`, plus a distinct random password in `TITAN_PG_PASSWORD`, both
16-256 non-space printable ASCII bytes. Provide your own private test certificate
with 127.0.0.1 in its IP SAN and a matching private key. Use separate shells for
the server and client; the client needs only its PG credential. For example,
given an isolated lab on 18301-18305:

~~~bash
python3 -B tools/phase4_pgwire.py --titan-base 18300 --port 15432 \
  --cert /path/to/private-test.crt --key /path/to/private-test.key
# Client: when prompted, enter the PG password, never the TITAN token.
psql -X -W 'host=127.0.0.1 port=15432 user=titan dbname=titan sslmode=verify-full sslrootcert=/path/to/private-test.crt' -c 'SELECT 1'
~~~

`--port 0` lets the OS allocate a port. The startup JSON reports **listener**
availability only. It does not assert backend health. Host binding cannot be
changed from 127.0.0.1. `--user` and `--database` default to `titan`.

## Protocol matrix and tradeoffs

| Surface | Implemented | Boundary |
|---|---|---|
| Startup | PG 3.0, downgrade negotiation for newer minors, SSLRequest, GSSENCRequest refusal, UTF-8 including matching quoted aliases | No direct TLS, GSS, replication or general runtime settings. Reports TITAN 0.1.0, not a fictional PostgreSQL release. |
| Authentication | TLS 1.2+ required for SQL; SCRAM-SHA-256 (32,768 PBKDF2 rounds, random process salt and connection nonce, constant-time proof check) | No PLUS/channel binding, multi-user credential store, cert rotation, pooling, or client cert auth. Use verify-full. |
| Simple | One Q statement: native SELECT, WITH, INSERT, UPDATE, DELETE and supported TABLE DDL; command tags and scalar row data | Reject multi-statement messages; native grammar/types only. No fake pg_catalog or version(). |
| Session settings | Gateway-local SET and SHOW for application_name, UTF8, UTC and shortest round-trip floats; ParameterStatus on change | No general configuration or timezone transformation. SET requires literal values outside explicit transactions. After extended SET, Sync before native SQL. |
| Extended | Parse, Bind, Describe, Execute, Flush, Sync, named/unnamed statements and portals, Close, PortalSuspended and paging, skip to Sync after error | Parsing stores SQL and checks protocol/parameter shapes. Final SQL validation and planning happen at native execution, not Parse. Results are materialized, not streaming cursors. |
| Parameters | Native $n values passed separately; text/binary bool, int2, int4, int8, float4, float8, varchar, text and NULL | Limited single-table hints for untyped comparisons and INSERT; unknowns default to text. No casts, timestamps, arrays, NUMERIC or arbitrary OIDs. |
| Describe | Simple SELECT projections and COUNT(*) from real column metadata or literals; no DML execution on Describe | Native fenced leader status provides **committed**, not transaction-local catalog hints. Complex pre-Bind statement descriptions reject with 0A000. Complex portal descriptions can evaluate and retain the actual read before Execute. No schema-change invalidation. |
| Results | Text and binary where requested; TITAN integer=PG int8, real=float8, Boolean=bool, Text=text | Expression types without catalog hints come from returned rows. Empty/all-null untyped fields use text. No fabricated relation OIDs or origin metadata. |
| Transactions | Session-specific native BEGIN, COMMIT, ROLLBACK, SAVEPOINT, RELEASE and ROLLBACK TO; I/T/E, 25P02, rollback on disconnect | First extended write outside a transaction opens an implicit transaction until Sync; an extended standalone read is a quorum read and blocks any second execution until Sync (0A000), except continued fetching of that same portal. Use explicit transactions for multi-command dependencies. Disconnect cleanup is best effort; native logical expiry remains. No general pipeline-equivalence claim. |
| Cancellation | Random PG v3.0 backend key; CancelRequest matches only that active read, stops subsequent retries, rejects the result with 57014 | Local legacy cleartext CancelRequest or TLS CancelRequest. In-flight native RPC must return first. No preemption of Rust work, write cancellation, or cancellation of a materialized result. |
| Text COPY | Simple COPY table [(columns)] FROM STDIN or TO STDOUT; tabs, LF, NULL and psql end markers and common backslash escapes; one validated native INSERT for the full input batch | Requires catalog-capable principal. Simple identifiers only. No CSV, binary, file/program paths, COPY queries, or unbounded streaming. |
| Errors | Structured ErrorResponse fields, explicit PG-style states for transaction, conflict, integrity, binding, unsupported requests and communication failures | Some mappings are by native message, not a stable structured SQL error API. Unknown native SQL errors fall back to 42601. A transport failure may leave commit outcome unknown. |

**Trust boundary.** One PG login maps to one native token. Anyone with that
password has SQL authority corresponding to the chosen token. The backend
connection is the existing loopback NDJSON bearer-token transport, not mTLS.
Do not expose, tunnel, reuse real credentials, or treat this as tenant isolation.
The fixture uses the private test admin token because status/catalog and DDL
require appropriate rights. There is no PG endpoint for Raft administration.

**Bounds.** At most 16 client handlers, 32 statements and 32 portals per
session, 8 KiB startup body, 512 KiB frontend payload and COPY input, 4,096
parameters/total COPY input fields, 8 MiB held wire payload accounting plus
object and temporary allocations. This is not a hard RSS bound. Socket timeout
is 8 s during startup and 120 s thereafter per blocking operation. TITAN's
own 1 MiB command and 8 MiB reply limits apply independently.

Protocol references: [message formats](https://www.postgresql.org/docs/current/protocol-message-formats.html),
[message flow](https://www.postgresql.org/docs/current/protocol-flow.html),
[SASL](https://www.postgresql.org/docs/current/sasl-authentication.html) and
[SCRAM-SHA-256](https://www.rfc-editor.org/rfc/rfc7677.html).
