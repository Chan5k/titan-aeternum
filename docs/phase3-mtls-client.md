# TITAN Phase III | Pinned Python client

[Standalone standard-library SDK](../sdk/python/titan_mtls.py) for the existing
[mutual TLS listener](phase2-security.md). The default five-node demo and console
are **not** TLS listeners. This client is separate from the plaintext developer
CLI; it will never try one as a fallback. No new public ports are required.

## Provision a client

1. Configure all voters as described in the transport guide with
   `TITAN_REQUIRE_TLS=1`. Get the CA, server leaf fingerprints and role-specific
   client certificate/key and matching token from a trusted source. Do not fetch
   pins from the server at first contact. The private key PEM must already be
   decrypted. Restrict its file and the single-line ASCII token file to the
   current user (POSIX mode 0600 or a Windows ACL). Keep the profile and all
   credentials outside this repository. Do not reuse node keys as client keys.
2. On the provisioned client, save a local JSON manifest with **paths**, not
   token contents. Paths are relative to the manifest's directory unless
   absolute. This is a schema example: replace the uppercase placeholders and
   the sample port. Use a numeric destination address and the DNS name or IP
   found in the certificate's subject alternative names.

```json
{
  "endpoint": {
    "address": "127.0.0.1",
    "port": 12345,
    "server_name": "127.0.0.1",
    "leaf_sha256": "REPLACE_WITH_EXACT_64_HEX_SHA256_OF_LEAF_DER"
  },
  "ca": "cluster-ca.pem",
  "cert": "reader.pem",
  "key": "reader.key",
  "token_file": "reader.token"
}
```

3. From the repository root, against a configured TLS leader:

```sh
printf '%s\n' 'SELECT 1' | python3 -B sdk/python/titan_mtls.py --profile /secure/reader.json
```

The example accepts SQL from stdin only, sends only `type=query`, checks for a
quorum marker and prints the full successful result. CLI output can contain
sensitive query results; do not put it in public logs. Errors return a nonzero
exit status and do not echo private SQL, token strings or raw server errors.

## Python API

```python
from sdk.python.titan_mtls import Client, OutcomeUnknown, Rejected

reader = Client.from_profile("/secure/reader.json")
result = reader.query("SELECT balance FROM ledger WHERE id = ?", [1])
print(result["index"], result["result"]["rows"])
```

For writes, use a separately provisioned writer or admin manifest and
`writer.sql(statement, params, tx=tx_id, request_id=command_id)`. Send explicit
`BEGIN`, data commands and `COMMIT` or `ROLLBACK` with the same transaction ID but
**distinct command IDs**. Supported ID characters are ASCII letters, digits,
underscore, period and hyphen; the SDK limits each ID to 128 characters.
`status()` requires an admin credential. All methods return the wire envelope.

- No endpoint inference or automatic retries. A confirmed `Rejected` exposes
  `.code` and an optional `.leader_id`. Choose a separately verified profile for
  that member; never use a network destination supplied by an error message.
- `OutcomeUnknown.request_id` identifies an uncertain proposal. This includes
  a lost reply after transmission, a timeout and an output-limit reply.
  Reconcile against committed business records before retrying. Reuse an ID
  only for the identical request within the engine's retained 128 receipts;
  this is not unlimited exactly-once operation. Caller-selected IDs are best
  for cases requiring reconciliation after a client crash.
- Fresh TLS 1.3 connection per call; certificate chain, SAN and DER leaf pin
  must all validate **before** sending the bearer credential. A separately
  configured private CA is used, not trust on first use or ambient roots.
  Recreate the client when rotating keys, token or server certificates.
  POSIX group/world-readable key and token files are rejected. The SDK does
  not verify Windows ACLs, provide certificate revocation checks, support
  interactive password prompts, implement automatic failover or secure the
  existing HTTP console.

## Reproduce from the project root

```sh
python3 -B -O tests/phase3_mtls_client.py
python3 -B -O tests/phase3_mtls_client_live.py --binary target/release/titan
```

The live drill requires Linux/WSL, Python with TLS 1.3 and the OpenSSL CLI.
It provisions short-lived disposable CAs and test keys and uses three private
loopback voters on ephemeral ports. It commits a parameterized transaction,
submits the same increment twice with one ID, checks the exact row before and
after leader loss and rejoin, and runs the CLI. A wrong leaf, wrong SAN,
untrusted CA with correct leaf pin, reader mutation and CLI mutation must all
fail. Only the drill's own child processes and temporary files are affected.

[Six offline tests](../evidence/phase3-mtls-client-unit.txt) ran on Windows
Python 3.12. [WSL live evidence](../evidence/phase3-mtls-client-baseline.json)
records the baseline executable and SDK hashes, election terms and actual
observed row. That run does not by itself certify another binary or a public
deployment.
