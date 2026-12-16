# Phase III | Offline group backups and isolated recovery

**Scope:** Python 3.10+ and a trusted, compatible native TITAN executable. One fixed-voter group per repository, 3–31 voters, all mounted on this machine, all **stopped**. No live database migration, rolling changes or Docker volume manipulation. Tested with Linux x86-64 on ext4. See [format](storage-format.md), [Raft](phase2-consensus.md) and [transactions](transactions.md).

## Procedure

1. Stop submissions. Resolve outstanding transactions and wait for every replica to agree on commit, apply, tail and visible SQL hash. Checkpoint each replica if desired; the tool also handles a committed WAL suffix. Stop **all** processes and disable automatic restart through the operator's usual controls. A process using the node or store lock will cause refusal. Do not run against writable container mounts, concurrent repair processes or filesystems with unverified locking/rename semantics.
2. Use a private local repository and secure, disk-backed temporary directory outside the data roots. Reserve disk for the new blocks, one full private copy and native checkpoint workspace. Use an operator-restricted account, not root. These commands do not copy credentials or logs into the archive. They do copy SQL data, transaction metadata, log entries and snapshots in **plaintext**. Protect and encrypt the underlying storage separately.
3. Build the matching binary and capture every voter. Replace the three source directories below with your actual stopped voter paths. A new archive path must not exist; later additions reuse the initialized repository. **Keep one repository per group**. Keep the printed point name (including digest) in a separate trusted record.

```sh
cargo build --locked --release --bin titan
TITAN="$PWD/target/release/titan"
export TMPDIR="$PWD/private-temp"
mkdir -m 700 "$TMPDIR"
python3 -B tools/phase3_backup.py create ./archive --binary "$TITAN" \
    --voter 1=./group/voter1 --voter 2=./group/voter2 --voter 3=./group/voter3
```

4. Verify by the exact point printed by create. Restore into a **nonexistent** directory under a trusted, existing parent outside the archive. The command returns a JSON report only on success. A nonzero exit means no success claim: check the repository or destination before retrying, especially after an interrupted final directory sync.

```sh
python3 -B tools/phase3_backup.py verify ./archive --binary "$TITAN" --point "$POINT"
python3 -B tools/phase3_backup.py restore ./archive ./restored --binary "$TITAN" --point "$POINT"
# Alternative: choose the latest captured point not later than an offset-aware timestamp.
python3 -B tools/phase3_backup.py verify ./archive --binary "$TITAN" --at "$UTC_TIMESTAMP"
```

5. Compare the returned capture ID, index, term and SQL digest against the trusted record. The result contains `voter1/`, `voter2/`, etc., not an active service. Test the complete restored set together, with the original IDs, a fresh isolated network, fresh credentials, trusted clients and independent application checks. A new election can append a no-op, so the new log index need not equal the archived index. Never mix an old restored voter with the running source group. A restore is a **separate historical fork**; an older group can discard acknowledged writes that came later. A replacement cutover needs explicit fencing of the original group and a separate client/reconciliation plan. Do not delete the originals.

## Invariants and limits

- `create` holds the group's `node.lock` and both `titan.meta` locks on every voter while reading. It preserves the exact durable `engine` and `raft` files, including optional checkpoint pages and named snapshot blobs. The empty process lock is regenerated. Unexpected durable filenames, aliases, links and junctions are rejected. No cleanup or repair of the source is attempted. The restore destination's owner needs filesystem access. Preserve sensitive file protection when copying off-host.
- Each point describes the complete file set; the archive stores SHA-256-addressed 1 MiB blocks shared across files, voters and points. Incremental **storage**, not incremental source scanning: unchanged blocks are still read and rehashed. Counts exclude manifests and filesystem overhead. Files, chunks and the manifest have separate integrity checks. A point name includes capture time and manifest SHA-256. Block and point publication uses synced temporary files followed by no-replace rename. On Linux this uses libc `renameat2(RENAME_NOREPLACE)` and directory fsync. Windows uses exclusive rename and file sync without a directory-flush guarantee. Partial attempts can leave unused blocks and staging names; only a published point is eligible for restore. No garbage collector. Never remove blocks merely because one point expired.
- Each operation reconstructs a **disposable** copy, opens each voter separately using the native TITAN binary on ephemeral loopback, and reserves the other ports without peers. No quorum can repair a broken voter during inspection. New random client/peer tokens are used only for the probe, not the original endpoints. Startup checks the active storage format, pages, WAL replay, receipts, journal membership, referenced images and restart invariants. Each recovered voter must have the same nonzero applied, committed and final log index (no uncommitted tail), commit term, visible SQL hash and Raft snapshot digest. The probe asks the node to compact that boundary and independently hashes the resulting or already current snapshot. This is not a second implementation of native parsing. It cannot certify absence of common-mode corruption or detect a coordinated rewrite of all data and manifests. Unreferenced or obsolete files may not be parsed by the engine.
- `restore` never publishes the probe's rewritten state. It reassembles and rehashes the original durable bytes into a fresh private staging directory and publishes the whole tree without replacing an existing target. Filenames are allowlisted. Use only a trusted repository, binary, host and path hierarchy. Checksums are integrity checks, **not signatures**. Sharing writable ancestor paths, allowing hostile local filesystem races, or mixing unrelated archives is outside the model. There is no global immutable cluster UUID or monotonic external clock in this format.
- `--at` is bounded to **captured points**. It uses UTC taken while holding all locks, not the timestamp of any individual commit. The earliest point is a hard lower bound. If a desired commit falls between captures, changes after the selected point are not recovered. For clock ambiguity, always use the exact trusted point name. No continuous WAL archiver or arbitrary timestamp replay; no cross-group atomic backup, online backup, staged key rotation or general database branching. No certification of power loss, storage exhaustion, host disaster recovery or production RPO/RTO.

## Reproduction and measurements

The live drill makes its **own** temporary cluster, never connects to existing TITAN services, uses the public CLI and wire protocol, and checks physical bytes with an independent file inventory. It creates balances and ten payloads, checkpoints all three voters, commits a two-account transfer, captures the group and re-captures it unchanged. It restarts the original private group, commits and verifies a destructive DELETE, archives that new state, and restores the earlier capture by UTC. The drill checks the restored byte inventory before startup, identifies a matching SQL hash after election, compares every payload byte and both balances via a quorum read, then verifies a new committed insertion on the restored fork. It deliberately breaks disposable copies only.

```sh
python3 -B -O tests/phase3_backup_files.py
python3 -B -O tests/phase3_backup_live.py --binary "$TITAN"
```

The five filesystem tests passed with Python 3.12.16 on Linux ext4, including overlapping fence locks, refusal to replace an empty destination, path/alias rejection, fixed-block reuse and corrupt block refusal. Below is the complete JSON from the **baseline-native** drill; the binary hash, timing IDs, terms and snapshot hashes are run-specific. The later deletion happened after a new leader's no-op. The earlier capture restores the exact state before the destructive user transaction, not arbitrary pre-commit wall time. These temporary points no longer exist; reproduce by running the script.

```json
{
  "binary_sha256": "4edf6bc4eaa5dd161028ee9d132eb21e64f29b5fa2f48a9f376f6f81ae2bf75c",
  "before": {
    "action": "create",
    "point": "20261216T145252036711Z-76c3e5b0317ea18ef33318c27991747efdc17cd132bac46221ac352328334018.json",
    "new_block_bytes": 3192757,
    "captured_utc": "2026-12-16T14:52:52.036711+00:00",
    "bytes": 9509007,
    "voters": [
      1,
      2,
      3
    ],
    "commit_index": 18,
    "commit_term": 1,
    "snapshot_sha256": "92baca230d7c953dbfd855cc908cc9655aebb58730867ab90047067f32efb03b",
    "data_sha256": "d9b37a28804c6d6747efa7f33eee4aff16864d95f4d965e3a61d2036096a2cb2"
  },
  "after": {
    "action": "create",
    "point": "20261216T145253660213Z-b7716ae6baafb0669dd8eb6103d4c6466d29231b55153449c7ef2717307583b9.json",
    "new_block_bytes": 1447441,
    "captured_utc": "2026-12-16T14:52:53.660213+00:00",
    "bytes": 11533335,
    "voters": [
      1,
      2,
      3
    ],
    "commit_index": 20,
    "commit_term": 2,
    "snapshot_sha256": "ea130bfd7015c0ec33c679fbae16f9bdb497fd8e8c8ba4a76fb72472882cbd8c",
    "data_sha256": "9eb637837cdea395ec9b45db906c5dab0e6d08793d8166829c7dc508327dae41"
  },
  "unchanged_new_bytes": 0,
  "payload_bytes_recovered": 1320100,
  "recovered_rows": [
    [
      1,
      1500
    ],
    [
      2,
      500
    ]
  ],
  "restored_data_sha256": "d9b37a28804c6d6747efa7f33eee4aff16864d95f4d965e3a61d2036096a2cb2",
  "restored_replicas": 3,
  "new_commit_after_restore": true,
  "identical_physical_files": 24,
  "negative_controls": [
    "cannot lock",
    "restore target must not exist",
    "no captured backup",
    "invalid backup point",
    "voters disagree on recovered state",
    "manifest checksum mismatch",
    "invalid block",
    "native recovery rejected voter"
  ]
}
```

### Cross-host check

The same CLI and test sources were copied byte-for-byte to the Windows checkout. The five file tests also passed directly on Windows with `python -B -O tests/phase3_backup_files.py`. The unmodified native drill then passed under Ubuntu WSL, Python 3.14.4, with `TMPDIR=/var/tmp` (ext4), on the same baseline binary, not a Windows-native Rust build:

```powershell
wsl.exe -d Ubuntu -- env TMPDIR=/var/tmp python3 -B -O tests/phase3_backup_live.py --binary .titan-local/titan-phase3-baseline-linux
```

The local baseline binary is a private build artifact and not required for a clean checkout: use the matching `cargo build` output instead as described above. The WSL repeat recovered 24 matching files, 1,320,100 payload bytes, and the same SQL digest at the captured index 18 after the destructive index 20. The unchanged capture wrote zero new block bytes, and all eight negative controls rejected. WSL observed 3,192,759 new block bytes on 9,509,013 original durable bytes, and 1,447,449 new block bytes on 11,533,359 durable bytes after deletion. Random request IDs mean byte counts and snapshot hashes can vary without changing SQL values. No active service or prior data was used in either drill.
