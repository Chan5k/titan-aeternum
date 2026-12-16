# TITAN local clients

The Python library/CLI lives in [tools/titan_client.py](../tools/titan_client.py).
The [TypeScript client](typescript/index.ts) is for Node, **not the browser**.
Both use only their language's standard runtime libraries. Use the launcher in
the [main README](../README.md) to create the local cluster first.

## Verify from the repository root

These commands use PowerShell, Python 3.12, Node 24 and the TypeScript compiler
and Node definitions installed by the console's `npm ci`. No global tsc needed.

```powershell
# Offline: mocked transport, retries, transactions, error handling.
python -B sdk/tests/smoke.py
& .\console\node_modules\.bin\tsc.cmd -p sdk/tests/tsconfig.json
if ($LASTEXITCODE -ne 0) { throw 'SDK compilation failed' }
node sdk/tests/.build/tests/smoke.js
```

The live test is skipped by default. **Use a stable local five-node cluster**
and run outside benchmarks or fault injection. Confirm the ports belong to
this cluster before supplying credentials.

```powershell
# Opt-in after successful compilation above. Requires local operator access.
python -B sdk/tests/smoke.py --live
node --env-file-if-exists=.env sdk/tests/.build/tests/smoke.js --live
```

Each suite asks all five nodes for status, checks for one agreed leader,
verifies a follower rejects a parameterized SELECT with the correct leader
hint, and checks column names and exact bound values after normal SQL routing.
No tables are created, accessed or changed: the SELECT uses literal values
only. However **SELECT is replicated**: it advances the Raft log, counters
and receipt window, and can age an open transaction. A stable run normally
commits one read per SDK; retries may append more entries.

## Examples

Python, from a program in `tools/` (or add that directory to your import path):

```python
from titan_client import Client

db = Client(timeout=7.0)
row = db.sql("SELECT $1 AS answer", [42])["rows"][0]
print(row[0])
```

TypeScript, from a sibling of `sdk/typescript/index.ts`, compiled with NodeNext.
Run the compiled program with `TITAN_TOKEN` set in the process environment.

```ts
import { TitanClient } from "./index.js";

async function read() {
  const token = process.env.TITAN_TOKEN;
  if (!token) throw new Error("Missing TITAN_TOKEN");
  const db = new TitanClient(token, 7000);
  return (await db.sql("SELECT $1 AS answer", [42])).rows?.[0]?.[0];
}
```

Use bound JSON scalars, not interpolation. Both SDKs reject non-finite numbers
and circular parameters locally without a socket or transport retry. Respect
JavaScript's safe integer range; a larger integer can lose precision in JSON.
Python checks the environment first and otherwise reads the launcher's local
`.env`. Node receives credentials via the constructor. An operator credential
is required for status checks. Use reader credentials for SQL-only access
where configured. Never put tokens in browser bundles, logs or source control.

## Transport, retries and transactions

- Nodes 1 through 5 map to `127.0.0.1:9511` through `:9515`. Each call opens
  a fresh TCP connection for one newline-delimited JSON exchange, then closes
  it. **There is no connection pool or persistent session.** The client caches
  a successful node, not a socket. Keep this unencrypted transport local.
- `status(node)` targets one replica. Python `request` returns the envelope,
  while Node `request` unwraps success and throws `TitanError` on server
  errors. Python `sql(..., node=2)` pins one attempt and disables routing.
- Normal `sql` tries known nodes and learns from leadership hints. The default
  Python timeout is 7 seconds per socket operation with a 10-second
  `retry_for` budget. Node defaults to 7000 ms per attempt and a 12-second
  retry budget. These budgets govern starting retries, **not** a hard
  end-to-end deadline. In-flight operations can outlast the budget.
- Each SQL call generates a unique ID and retains it across retries. A timeout
  does **not** establish that the command failed. To resume an uncertain
  operation, preserve the original ID (`request_id=` in Python,
  `{requestId}` in TypeScript), SQL, params, transaction and credential
  role. The engine retains the **last 128 distinct request receipts**; a
  duplicate with changed contents is rejected while retained. After eviction a
  replay can execute again. Reconcile state before retrying outside the window.
- Python `with db.transaction() as tx:` exposes `tx.sql(...)`; Node
  `db.transaction(async query => { ... })` exposes an async SQL function.
  Statements share a transaction ID but use distinct command IDs. Success
  commits; a callback exception triggers best-effort rollback. Recompute the
  whole transaction after a confirmed conflict. Treat an uncertain COMMIT
  as unknown, not as rollback.

See the [wire protocol](../docs/protocol.md) and [transaction notes](../docs/transactions.md).
