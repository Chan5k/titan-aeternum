# TITAN console

A Next.js static export served by a small Node 24 ES module. The same loopback listener serves the Monaco editor, font files, status WebSocket and allowlisted command broker. No CDN is needed.

## Run (Windows PowerShell)

Start the TITAN nodes first. From this folder, run:

```powershell
npm.cmd ci
npm.cmd run check
npm.cmd test
npm.cmd run build
npm.cmd start
```

Open http://127.0.0.1:3091/. The Node process uses TITAN_TOKEN from the environment, falling back to the project's ../.env on startup. If your node ports differ, configure TITAN_PORTS as a comma-separated list (default 9511,9512,9513,9514,9515) in node ID order from 1. Stop with Ctrl+C. Build again after changes. Do not serve out/ alone: server.mjs also serves the local Monaco AMD files and proxies the cluster.

## Security and scope

This is a local single-user administrator tool: **any local process or person with access to this machine's loopback interface can issue admin operations.** Do not forward the port, expose it via tunnels, or deploy it to shared infrastructure. The token stays in the server process. The listener binds 127.0.0.1; Host, WebSocket Origin, POST Origin, JSON content type and a same-origin header are checked. Node IDs are mapped to server-configured ports; no arbitrary URL, Raft message, shell command or firewall rule is forwarded. Browser SQL history (up to 40 entries) and active transaction ID use sessionStorage; don't enter secrets. Use History → Clear to erase the browser's SQL list.

## Workflows

- Cluster overview shows actual status, peer policies, apply lag relative to the single reported leader's commit index and placement for one fully replicated Raft group, not a sharded deployment. Select a node in the graph or header. Frames are sampled every 1.5 s while the UI is connected; simultaneous polls are not atomic.
- Ctrl+K opens SQL. Use Ctrl+Enter or Run for one statement. Catalog rows populate SELECTs. Explain issues EXPLAIN ANALYZE. Select an operator for actual vs estimated rows and timing. BEGIN, SAVEPOINT, COMMIT, ROLLBACK and related SQL statements use a per-tab transaction identifier. Requests are not silently retried after timeouts. Results render 100 rows per page, with a server-side 8 MiB response limit.
- Storage shows the engine key-value index, not SQL rows. It samples up to 64 resident B+ tree nodes and 64 immutable on-disk pages. Choose an online follower to request a confirmed checkpoint (both state and journal); this may pause replication. Page metrics refer to the most recent checkpoint. Transactions expose the engine's optimistic isolation history; expiration is a log index, not wall time.
- Consensus shows the selected node's last 32 log records, policy and observed peer contact. Performance shows a rolling 60-frame sample window. Network rates include telemetry. CPU is expressed relative to one core; unavailable measurements show a dash. Store/journal rates reflect committed storage batches, not OS-level device IOPS.
- Chaos lab applies or heals a confirmed reciprocal TITAN link partition. No host configuration changes. Restore blocked links with Heal; if one node is offline, recheck both after recovery.
- Simulation replay runs the database's deterministic virtual-time Raft harness and steps through the recorded events by seed. It is not a recording of your live database.

## Browser verification

With a running five-node TITAN cluster containing at least one table and the built console running, use `npm.cmd run browser`. The test uses Playwright Chromium (on a new PC, first run `npx.cmd playwright install chromium`). It checks origin protection, Monaco, read-only SQL, plan traversal, all pages, replay controls, and a mobile viewport. Captures go to ignored screenshots/. As with all SQL in this project, even reads may append to the replicated log.

An additional opt-in check is available **only on an isolated local test cluster**: set `$env:TITAN_LAB_SMOKE='1'` for that command, then remove the variable. It checkpoints one follower, partitions two followers and heals the pair, rejecting a pre-existing non-open pair. Do not run that option alongside other fault tests.