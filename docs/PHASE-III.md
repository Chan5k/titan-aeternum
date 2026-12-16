# TITAN Phase III â€” OMEGA Ã— MONOLITH

Phase III is a separately runnable engineering release, not completion of the full 43-section research specification and not a production database. The source grafts verified changes onto the Phase II baseline at `ba92e13e5b6e192b0cd824af1db1e0dc2b6da36b`. Neither earlier install is required to run it.

## Start the Windows lab

1. Open `D:\TITAN Phase III`.
2. Run `Run TITAN.cmd`. The shipped local release uses **Ubuntu WSL2** for the database and Node on Windows for the browser console. It does not need Docker Desktop. The script validates the release SHA-256, checks the running supervisor's binary hash, waits for five nodes and verifies an actual quorum query from the console.
3. Open [MONOLITH](http://127.0.0.1:3092/). The five database endpoints are `127.0.0.1:9531` through `:9535`. The WSL data directory is `~/.local/share/titan-phase3` on Linux ext4, not the Windows mount.
4. Use `Stop TITAN.cmd` to stop only this console and its isolated WSL nodes. A restart preserves Phase III data. It does not shut down WSL, Docker, or earlier TITAN installs. The supervisor retries a failed voter with bounded backoff while leaving healthy siblings up.

The launch cache `.titan-local` stores the checked Linux x86-64 binary, its SHA-256, and logs. It is not in Git. For a source-only install, build `titan` with `cargo build --locked --release --bin titan` on a compatible Linux x86-64 machine; place it as `.titan-local/titan-phase3-linux` and place its hexadecimal SHA-256 in the adjacent `.sha256` file. Ubuntu WSL, Python 3.11+, Node and npm are required for the Windows launcher. Windows Docker was unavailable during delivery; a separate Compose profile is provided for future reproduction, not claimed running here.

### Operate the lab

```powershell
python -B tools/titan_client.py status
python -B tools/titan_client.py read 'SELECT 1'
python -B tools/titan_client.py sql 'SELECT 1'
Invoke-RestMethod http://127.0.0.1:3092/healthz  # Console HTTP liveness only
Invoke-RestMethod http://127.0.0.1:3092/readyz  # Currently reachable elected leader formed a read quorum
```

Open the SQL workspace and choose **Quorum read** for standalone SELECT or EXPLAIN. It does not create a durable request receipt and cannot submit a transaction. The usual SQL path keeps its replicated receipt and transaction semantics. Data, charts, and results come from actual TITAN processes. The distributed-schedule replay is explicitly a simulation. The console is loopback-only plaintext in this lab; do not make it public. Native mTLS and RBAC are separate configurations; see the security documentation and Phase III Python mTLS client. Do not blindly retry a non-idempotent request after the engine's retained ID horizon has expired.

## Verify from source

Use a fresh Linux lab directory on ext4; do not run the older Docker chaos command against a persistent installation. Exact filenames and selectors are in the individual reports.

```bash
cargo build --release --locked --bin titan
cargo test --release --locked
mkdir -p .titan-local/tmp
export TMPDIR="$PWD/.titan-local/tmp"
TITAN_PORT_BASE=9560 python3 -B tools/phase3_blackout.py --binary target/release/titan
python3 -B tests/phase3_witness.py
python3 -B -O tests/phase3_backup_live.py --binary target/release/titan
python3 -B tests/phase3_stream_live.py --binary target/release/titan
```

Blackout uses private Linux subprocesses and a new disk-backed directory in the Linux home, not the live console cluster. WSL's default /tmp was tmpfs on the test PC and is not suitable for a durable disk benchmark. Leave Python assertions enabled for Blackout. For the preserved Phase II reproduction commands, use the Phase II Git baseline and ports from that report; do not redirect them to Phase III's live data. The independent PostgreSQL oracle and simulation counts are in `docs/phase3-baseline.md`. The final test and trace files are in `evidence/`.

Before production use: there is no safe runtime voter-set replacement, general SQL sharding, automatic replica rebalancing, multi-region latency/failure validation, cert lifecycle automation, encrypted storage, or a full backup security policy. The incremental offline backup restores a captured stopped-cluster point; it cannot replay to an arbitrary instant or intrinsically authenticate cluster lineage. Use only one dedicated repository per known cluster. The stream is a bounded counter outbox, not general SQL CDC. See [coverage and limitations](phase3-coverage.md).

## Module ownership and evidence

- `src/sql/query.rs` â€” adaptive primary/unique indexed joins and the retained hash join path. `docs/phase3-query.md` and raw ABBA measurements report both gains and the dense-control slowdown.
- `tools/phase3_stream.py` â€” durable bounded application outbox, with separately verified consumer actions. `docs/phase3-stream.md`.
- `tools/phase3_backup.py` â€” offline incremental, integrity-checked physical backups. Never use directly on live cluster roots. `docs/phase3-backup.md`.
- `src/node/phase3_consistency.rs` and `tools/phase3_consistency.py` â€” real actor regressions and separate executable bounded models. Neither is a substitute for proof of all real actor executions.
- `console/` â€” MONOLITH UI, actual local SQL and telemetry, HTTP readiness, before/after screenshots and browser checks. `docs/phase3-monolith.md`.
- `tools/phase3_wsl.py`, `tools/phase3_blackout.py` â€” isolated launch and verified local recovery scenarios. The failed WSL rehearsal trace is kept; it exposed a concurrent evidence-append loss on the Windows mount, not confirmed database data loss. Witness appends are serialized, not database operations.

The Windows packaged single-engine scale probe is reproducible with:

~~~powershell
wsl.exe -d Ubuntu -- python3 -B '/mnt/d/TITAN Phase III/tools/phase3_scale_run.py'
~~~

It may take several minutes and keeps its temporary ext4 data separate from the running cluster. See the [engineering results](phase3-results.md) for before-and-after evidence.
