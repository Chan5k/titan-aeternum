# TITAN Phase V: AETERNUM

[Start Phase V](docs/PHASE-V.md) | [Engineering report](docs/phase5-results.md) | [Scope and remaining work](docs/phase5-coverage.md)

The historical README below describes earlier releases. Use the Phase V commands from this checkout.

# TITAN Phase IV: PROJECT LEVIATHAN

[Start the Phase IV lab](docs/PHASE-IV.md) | [Qualification and limits](docs/phase4-results.md) | [Requirements coverage](docs/phase4-coverage.md)

The earlier README follows for history; use Phase IV entrypoints in this checkout.

# TITAN Phase III â€” OMEGA Ã— MONOLITH

[Start and operate Phase III](docs/PHASE-III.md) Â· [Coverage and limitations](docs/phase3-coverage.md) Â· [Engineering results](docs/phase3-results.md)

The original Phase I/II README follows for history. Its ports and legacy commands are not the Phase III launch instructions.

# TITAN

TITAN is a from-scratch Rust SQL database and five-replica Raft lab. It is not a production database. It runs locally on Windows with Docker Desktop in Linux container mode. No existing database is used as the backend.

## Start

On Windows, with Docker Desktop running, double-click **Run TITAN.cmd** to start the five nodes and open the console. Or run the component commands from this project directory in PowerShell:

```powershell
.\tools\start-titan.ps1
.\tools\start-console.ps1
python tools/titan_client.py status
python tools/titan_client.py sql "SELECT 1"
```

The node ports are 127.0.0.1:9511â€“9515. Compose uses its own named volumes. The startup script preserves existing node volumes and credentials. Do not copy the generated `.env` file into source control. The local administration console, when running, is at http://127.0.0.1:3091.

## Verify

```powershell
.\tools\cargo-docker.ps1 test --locked --release -- --include-ignored --nocapture
python -B tools/differential.py
python -B tools/demo.py --records 100000 --batch 1000 --writes 16 --chaos
```

The last command sends SQL to the actual running cluster, kills and restarts only the `titan-phase2` Compose services, toggles only their internal peer links, and compares persisted records to its independent local acknowledgment journal. Do not run that command against a cluster someone else is using. It creates randomized-name test tables and intentionally leaves source data and evidence intact. Run without `--chaos` to skip fault injection. More rows are accepted up to 100,000, but see the evidence for the actual tested count.

To stop without removing data: `docker compose -p titan-phase2 stop`. To restart with a built image: `.\tools\start-titan.ps1 -SkipBuild`.

## Where to look

- `src/`: original storage, SQL, transactions, Raft, network service.
- `tools/titan_client.py`: Python SDK, SQL CLI, and admin CLI.
- `sdk/typescript/index.ts` and `sdk/README.md`: TypeScript client and both SDK verification instructions.
- `docs/architecture.md`: design, isolation model, and boundaries.
- `docs/protocol.md` and `docs/storage-format.md`: wire protocol, examples and binary format.
- `docs/requirements.md`: evidence and known gaps.
- `docs/performance.md` and `docs/security.md`: measured tradeoffs and defensive review.
- `docs/execution-journal.md`: decisions, actual test runs, and remaining risks.
- `evidence/` and `console/screenshots/`: real verification output and browser captures.

## Safety and scope

This is a fixed five-node local **single Raft group**. Querying over multiple tables or replicas is not sharding. A host failure can take all replicas offline together. Tokens authenticate requests but the local TCP protocol is not encrypted. Never publish these ports externally or use TITAN to hold sensitive data. It is not a banking system, even when the test fixtures use account balances.
