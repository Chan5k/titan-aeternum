# Leviathan in the MONOLITH browser console

On the Windows PC, open the [Leviathan workspace](http://127.0.0.1:3093/#leviathan) or select **Leviathan** in the existing Phase IV console. No new website, port, account or terminal window is required. The rest of MONOLITH still uses the existing live Phase IV SQL cluster.

- **Record sandbox**: Get, Put and Stats call the actual incremental Rust point-record API, via a separate local process. Text values persist across browser/server restarts on Ubuntu WSL, in a sandbox separate from Raft and SQL. This does not migrate the replicated SQL engine to the new record format. Use test values rather than secrets. Keys are at most 96 UTF-8 bytes, values at most 4,096 bytes, and the sandbox stores at most 2,048 distinct keys. Edits to existing keys still work at capacity. There is no delete action.
- **Run a lab**: run the bounded 10,000-record benchmark, a disposable 1,025-row offline migration, or the five-step qualification suite. These use fixed commands and disposable fixtures, not the live SQL cluster or arbitrary user files. The browser polls for completion and renders the real output. Only one lab runs at a time; recent statuses are kept for the current console process.
- **Reports**: read the actual storage, PostgreSQL compatibility, migration, tenant and qualification evidence. The larger 10M results are recorded evidence, not a new browser run. The PostgreSQL wire endpoint and tenant controller are not public services and are not presented as live instances in the browser.

The routes are loopback-only and reuse the console's same-origin checks. Inputs cannot specify a command, SQL statement, file path, database host, or port. The bench, migration and record binaries are checked against the project release digests before calls. The qualification tools spawn private local children and should only be used in the trusted local environment.

## Reproduce

Run the existing Phase IV start script. A source build needs the compiled console, Ubuntu WSL and its Python/OpenSSL tools, the Phase IV checked lab binaries in .titan-local, and the new checked record executable:

~~~bash
cargo build --release --locked --example phase4_record_console
~~~

Place the Linux example binary at .titan-local/titan-phase4-record-console-linux with its SHA-256 digest in the file of the same name plus .sha256. The dashboard indicates if the executable is unavailable rather than displaying simulated results.

Browser verification is separate from controls: run node console/tests/leviathan.mjs against the live local console; node console/tests/leviathan-api.integration.mjs --record also checks a disposable HTTP server and the native helper. Both run fixed labs on disposable data. Their recorded outputs are under evidence/phase4-browser-*. The core SQL smoke suite still exercises the previously available workspaces.
