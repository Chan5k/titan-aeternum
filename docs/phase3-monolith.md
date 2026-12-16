# TITAN MONOLITH · operator's guide

This is a local engineering console for a five-node TITAN cluster, not a hosted or multi-tenant control plane. It uses the real browser broker and node control API on loopback. Keep the console private: local SQL has write access and local peer controls can interrupt replication. An operator confirmation is not an authorization system.

## Run and reproduce

Start the Phase III cluster first. The default configuration uses nodes at 127.0.0.1:9531–9535, the phase-local .env and console port 3092. On a clean checkout, from PowerShell:

~~~powershell
Set-Location 'D:\TITAN Phase III\console'
npm.cmd ci
npm.cmd run check
npm.cmd test
npm.cmd run build
& ..\tools\start-console.ps1
# Install the Playwright browser once on machines without its matching Chromium build.
npx.cmd playwright install chromium
# Only on the disposable local demo: creates one table when missing.
python -B tests\seed_monolith.py
npm.cmd run browser
node tests\monolith.mjs
~~~

Open http://127.0.0.1:3092/ . The browser tests perform real SELECTs, EXPLAINs and a BEGIN/ROLLBACK round trip. Even a SELECT via the durable path leaves a log entry. The seed command creates **monolith_demo**, 120 deterministic synthetic business rows, only if missing. It then verifies every row through the quorum read API. It does not replace existing rows or supply UI data via mocks. The smoke checks need at least one populated SQL table. The default smoke cancels a partition at the confirmation step; the separate opt-in TITAN_LAB_SMOKE=1 path checkpoints a follower and actually partitions and heals two followers. Do not opt in on a shared cluster.

## Workflows

* **Ctrl+K** searches workspaces, reported nodes and catalog tables. Use arrows, Enter or Escape. **Ctrl+/** shows shortcuts; **Alt+1…8** selects a workspace, **Ctrl+B** toggles the rail, **Ctrl+J** opens the filterable event dock, **Ctrl+M** toggles focus mode. Navigator groups split live operations, engine inspection and the lab. Table and node links are deep-linkable, for example `#sql/table/monolith_demo` and `#consensus/node/3`. Drag splitters or use arrows, Home and End with the separator focused. Compact/comfortable density, colors and pane sizes persist on this device.
* **Cluster** reports configured links, not a packet trace. Zoom, pan, filter to a selected node, inspect its resources, or right-click a node to open the corresponding engine workspace. A sampled role, reachability count or zero observed lag is not proof of quorum or linearizability. Applying a fault may give conflicting leader reports; the editor requires a unique reported leader. A stale stream keeps the last snapshot clearly marked and pauses commands.
* **SQL** uses local Monaco, catalog suggestions, query tabs, a plain text fallback, and Ctrl+Enter for selected text or the entire buffer. Durable SQL and a separate quorum-read path are explicit. The latter requires a server quorum acknowledgement, allows SELECT/EXPLAIN only outside transactions and does not create a durable receipt. Explain runs EXPLAIN ANALYZE. Treat a network interruption as an unknown outcome and inspect cluster state before retrying. Query history, drafts, saved queries and session transaction identifiers are browser storage, **not encrypted**; do not enter credentials or secrets. Closing a saved query deletes its local saved copy after confirmation.
* **Results** sort, filter and page returned rows in blocks of 100. Copy or export a selection, otherwise the filtered set. CSV guards formula-leading strings; JSON preserves the column array and raw row arrays, including duplicate names. A catalog action generates LIMIT 50. Use SQL predicates and LIMIT for large tables: UI pagination is client-side, not server cursors, and the broker caps responses.
* **Performance** shows a bounded 120-frame browser history. The selected range is limited by the history actually received; the toolbar displays the observed interval. Hover one chart or move the time slider to inspect the nearest real sample across panels. Rates use observed intervals and reject reset counters. Missing measurements stay absent; expanded charts break lines across gaps over four seconds. Stage timing is a separate latest-status table. Network totals include observation traffic. Host cgroup CPU can include unrelated work; an unavailable metric displays no value.
* **Storage**, **transactions** and **consensus** expose the status payload, including selected-node checkpoint samples, resident index navigation, transaction history, vote/snapshot state, retained log and local peer observations. The checkpoint action is restricted to a selected connected follower and asks for confirmation. **Chaos** applies and clears paired local replication policies with explicit confirmation; partial success is not a successful heal. **Replay** requests actual deterministic traces from the backend, separate from the live cluster.

## Evidence and design iterations

See `evidence/phase3-console/`. The `before` captures were taken on the earlier TITAN console at :3090 without submitting SQL; reproduce with `node tests/monolith-before.mjs` while that console is running. They are a visual baseline, **not** a performance control: processes, sample times and catalog contents differ. The original workspace put a large navigation area beside a vertically stacked dashboard; operator state, object navigation, the selected node's details and rapid workspace switching did not share a persistent shell.

The rebuild uses linked workspaces with a shared toolbar, resizable navigator, session tabs, live status line, optional events drawer and contextual inspector. Inter and JetBrains Mono are local; semantic light/dark tokens, compact geometry and focus states are shared. Wide screens put replica rows next to recent events, not beneath a page of oversized status cards. At narrower widths those sections stack; tables have their own horizontal scroll. Reduced motion is respected. The second pass tightened alignment and first-sample height, surfaced actual applied indexes in wider node tiles, corrected chart crosshair geometry and fixed keyboard focus after closing the palette, the open drawer crossing into desktop, and the active tab moving offscreen. The initial Playwright crosshair selector saw a zero-width SVG line as hidden; a real positive-width cursor now has a visibility assertion on a chart and a synchronization check across charts.

The `after` directory and its `checks.json` are generated by the extended test. Captures include the cluster at 390, 1024, 1440, 1920, 2560 and 3840 CSS-pixel widths, light and dark states, a real SQL query, operator plan, and engine and lab views. The JSON reports actual viewport and workspace bounds, navigation milestones, heap snapshots when the browser exposes them and interaction durations. Each duration includes Playwright interaction and two requested animation frames. Reloading resets navigation-relative clocks. A single local run does not establish a percentile, production throughput, peak memory, WCAG compliance or a 60 FPS guarantee.

## Scope limits

The object tree represents connected nodes and the SQL catalog, not a synthetic hierarchy of unsupported schemas. No fabricated regions, shards, traces, optimizer memory fields, or placeholder controls for unconnected systems are displayed. There are no dedicated compiler, vector, graph, stream, branching, restore, formal-model or autonomous-control workspaces. Other gaps include server-side result cursors, in-grid edits, SQL bind parameters in the UI, query cancellation, distributed flame graphs, and browser-managed process termination/restart. These require explicit backend integration and new tests. The loopback broker is not an internet-facing deployment.
