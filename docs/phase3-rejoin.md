# Independent rejoin drill: one failed SQL checkpoint, intact Raft history

## Observed outcome

A designated follower refused to open a corrupt data page. The remaining majority kept accepting transfers. The test quarantined **only** the damaged SQL engine, preserved the existing voter identity and all files in its Raft directory, and restarted the same voter. It restored its own older checkpoint, then installed a newer checkpoint via authenticated peer transport and applied the retained suffix. With the third voter stopped, a fresh commit required the repaired voter. All three converged again and the committed balances survived a full process restart.

This is a fault/recovery **verification harness**, not an automatic repair service. No live installation or application files were used as input data.

## Reproduce

Run from the TITAN Phase III directory on Linux or in Ubuntu WSL with Python 3.11+, OpenSSL CLI, a writable Linux home directory, free ephemeral loopback ports and the desired Linux TITAN release:

```bash
python3 -B -O tests/phase3_rejoin.py --binary target/release/titan
```

For the packaged Windows project run from its folder in Ubuntu WSL, substituting the actual available release:

```bash
python3 -B -O tests/phase3_rejoin.py --binary .titan-local/titan-phase3-linux
```

The two baseline runs used `.titan-local/titan-phase3-baseline-linux`, SHA-256 `4edf6bc4eaa5dd161028ee9d132eb21e64f29b5fa2f48a9f376f6f81ae2bf75c`. Do not infer the final executable's result from a baseline run. Every run prints the tested binary digest. The regression checks use explicit exceptions, so Python optimization cannot remove them. Generated credentials and disposable databases live only within the test directory; the harness cleans up the child processes it launched.

## Witness and independent checks

- `tests/phase3_rejoin.py` drives three actual child processes using the native wire protocol. It reuses only the certificate and ephemeral socket setup from `tools/phase2_tls.py`. It validates each server's CA, IP, SHA-256 leaf pin, TLS 1.3 and reported peer-pinning state before accepting the caller's administrative responses. It uses no existing credentials.
- `evidence/phase3-rejoin-baseline.json` is the first run. `evidence/phase3-rejoin-repeat.json` is the repeat with strengthened order and digest checks and the script hash. Observations below are common to these two independent process runs. Election identities and ports can vary.
- At absolute commit 3, follower 1 had a checkpoint with two accounts at 100,000 cents each. After stopping it, the harness independently rechecked the first data page CRC-32, flipped the low bit at byte 8,191, forced the write, and checked that exactly that bit had changed. The new CRC-32 did not match the stored value. The next startup exited 1 with `InvalidData` and a page 1 checksum diagnostic, before the listener event. Compare `src/storage/pages.rs` and `src/node.rs::run`.
- With the follower absent the other two committed a transfer of 1,703 cents, forced a newer checkpoint on the leader at index 7, and committed another 108 cents, advancing to 11. The quorum read returned 98,189 and 101,811 cents.
- The repair moved the disabled follower's SQL engine to its own disposable quarantine. The SHA-256 inventory of **every** Raft file matched its pre-fault value before rejoin. The startup and network paths in `src/node.rs::restore_snapshot` produced restoration events at 3 and 7, in order. The repaired voter applied through 11. The final applied index, commit, log tail, identity checks and data hash matched the group. No remote voter data directory was copied.
- Taking away the other healthy follower left a two-voter majority that necessarily included the repaired voter. A 500-cent transfer committed through index 15. After all replicas converged, every child was killed and all three were restarted. Each reached 16, term 2, at the same data digest `8d77c2183454d21b908e1aee192e90af58df5dc5dea4fc394ff50133d1185dc5`. The final quorum read verified the two expected rows, 97,689 and 102,311 cents, not merely their 200,000-cent sum.

## What this does not establish

The tested corruption was offline, single-bit, and confined to a SQL checkpoint. The Raft term, vote, membership, retained log and snapshot were intact. Never reset a damaged voting member's stable Raft state or start an empty process under an existing voter identity based on this test. The test does not cover corrupted consensus metadata, total media failure, physical power loss, two simultaneous failures, arbitrary point-in-time recovery, a replacement-voter protocol, persistent credential lifecycle, cross-region operation, online repair or continuous scrubbing. A checksum detects accidental faults, not intentional modification. The traces are test records rather than cryptographically attested logs.
