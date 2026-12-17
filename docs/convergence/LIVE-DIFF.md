# Convergence: real-engine differential QA

This is a local, independent, synthetic experiment, not a Bastion migration, pg-wire compatibility statement, or release approval.

## Reproduce in WSL Ubuntu
Use this stacked private TITAN checkout (runner code pin `c7d294b6a4a35218ab71f7c456b003909d28e3c4`). The archived runner is copied byte-for-byte; the historical run was not re-executed in this checkout. Requires Python 3.11+, an already-present PostgreSQL 16 image with the exact ID below, a working Docker CLI, and the pinned TITAN Linux executable. No network download, production connection string, host mount, existing databases, or credential file is accepted. Use docker.exe when accessing Windows Docker Desktop through WSL.

```bash
python3 -B tests/convergence/test_live_diff.py --docker docker.exe \
  --titan /absolute/path/to/qualified/titan \
  --proof repeat-001.json
```

The evidence path must not already exist. A missing binary/image, a genuine comparison failure, or a failed cleanup exits nonzero; the program does not skip. The fixed Docker image is sha256:75f5a96988cdf694a215073c3e9c001b706b371e2f94df3967f2efdec2787f6b (server_version_num 160015 for the observed run). The native binary is SHA256 9745c604747e3bb91e1baadd085a3c1b5b6954a0eb911336da7950d54d01044d. Source reference: 5b4bf4a1ef61514a93887a06670e369e253b8d22. The separate [source-pin.json](../../evidence/convergence/source-pin.json) compares 64/64 Rust/Cargo input blobs to that commit, checks the existing release-build path and the archived binary checksum; this is not a new binary rebuild.

The reference engine runs exclusively in an owned temporary container without a network or published ports and without host mounts. psql uses the private in-container socket. TITAN uses one disposable 127.0.0.1 voter and freshly generated throwaway role tokens in its process environment. No token is recorded. An interrupted or uncleaned invocation does not qualify as successful.

## Recorded run
[run-002.json](../../evidence/convergence/run-002.json) records 13 exact, predeclared observations (13 pass) including >2^53 integer, null/text, matching DML row counts, a semantic duplicate-key mapping, native explicit transaction rollback (not session-bound application transaction compatibility), and the ordered final state after both engines reopen. The PostgreSQL rollback reference uses one actual psql connection across BEGIN, UPDATE, SELECT, ROLLBACK and a second SELECT. It is not a comparison of either server's network protocol, authentication, performance, or failure model.

Three additional semantic gates were checked separately from these 13: CITEXT case-insensitive uniqueness, NUMERIC(20,2) exact cents, and foreign-key orphan rejection/cascade deletion. Their PostgreSQL reference behaviors were exercised; the pinned TITAN parser rejected the respective DDL. Each is a cutover blocker. True = the limited experiment ran and matched its positive observations; it does not mean these three gates pass.

`run-001.json` is the earlier positive-subset pilot, before explicit DDL probes. It is kept in scratch for history, not required for distribution.

## Included artifacts
- [Exact runner](../../tests/convergence/test_live_diff.py)
- [Recorded synthetic run](../../evidence/convergence/run-002.json)
- [Source pin and provenance limits](../../evidence/convergence/source-pin.json)

No provisioner, host credentials, checkout edits, live application data, external publishing or existing database are involved.