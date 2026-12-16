# Phase V • process-kill verification

**Scope:** the existing, embedded `phase4_storage::RecordStore` over the real
`storage::Store`. Single writer, one outstanding transfer, one or two process
deaths. This tests a local persistence protocol. It does **not** establish
power-loss durability, Windows directory flushing, distributed linearizability,
or correct interrupted Raft/2PC commits.

## Reproduce

From the repository root with Python 3.10+ and the locked Rust dependencies:

```sh
# Cross-platform, no Rust/toolchain required: recompute from the captured histories.
python3 tools/phase5_failpoints.py

# Fresh Linux collection, including verification. The default destination is
# target/phase5_failpoints, not the checked-in evidence.
python3 tools/phase5_failpoints.py --run
python3 tools/phase5_failpoints.py --log target/phase5_failpoints/phase5_failpoints.txt
```

The runner uses `cargo test --release --locked --lib storage::phase5_failpoints::kill_matrix -- --exact --nocapture --test-threads=1`.
Run on a local filesystem capable of fsync, locking and atomic rename, with the
test binary permitted to start and terminate its own children. Evidence contains
kernel, architecture, toolchain, command, LF-normalized hashes of relevant
sources, PIDs, status, ordered events and observations. A run's PIDs and thus
log digest are not expected to match another run. Files:

- [Raw event log](../evidence/phase5_failpoints.txt)
- [Replay result and per-case classification](../evidence/phase5_failpoints.json)
- [Rust harness](../src/storage/phase5_failpoints.rs) and [independent verifier](../tools/phase5_failpoints.py)

## How to read the histories

The parent creates a unique temporary directory for each case. At epoch 2 it
checkpoints two accounts plus a record to delete. A third acknowledged write
adds a sentinel in the WAL only. A worker opens that directory and attempts
transfer 17: debit 37 from 100, credit 37 to 50, delete the obsolete record,
write an empty value, a multi-page payload, and a request receipt, all in one
transaction. The six mutations use the real write path.

Probes are compiled only under `cfg(test)`, armed only on the private worker
thread. They report the current event through stdout and block on stdin.
The parent records each report in a synced file outside the store, advances
one event at a time, and kills only its own child at the selected boundary.
It waits for termination and requires Unix signal 9. There is no sleep-based
crash timing. Child-reported `commit.returned` means the Rust API returned;
`commit.ack` means the external caller also received its reply. This is a
test IPC reply, not an assertion about a real network or consensus quorum.
The external file witnesses responses, not physical media barriers. The local
sync events report only successful system call returns. Parent journal
syncs can influence kernel flushing, so these results cannot be interpreted
as power-cut probabilities.

The write sweep covers WAL header/body/footer, data synchronization, fence
write/sync, first index mutation and complete publication, reply boundaries,
staging and finishing a snapshot, atomic rename, directory barrier and log
truncation/sync. A second worker may then die during recovery of torn,
unfenced, acknowledged, staged or published state. The first occurrence of
each chosen event is targeted. The parent finally opens the store twice,
compares all tracked keys, sequence, key count and cold-open statistics,
then performs stale, retry, duplicate and conflicting requests. A final
reopen must show exactly one debit. Deduplication is an **application**
protocol in this test: it stores a receipt in the same transaction, not a
general RecordStore guarantee.

The Python verifier uses no TITAN library or WAL parser. It checks case
coverage, process boundaries, transition order, responses and telemetry.
It enumerates the two possible atomic effects before any retry:

| Last evidence before death | Allowed recovered effects |
|---|---|
| Incomplete WAL frame | Old state only |
| Complete frame, no observed log sync | Old or new |
| Observed log sync, with or without fence or ACK | New state only |

No ACK means the client does **not** know if the operation committed.
The verifier intersects permitted outcomes with both cold reads. It then
independently executes the bounded receipt/transfer model against every
retry response and final cold read. It rejects missing cases, mixed state,
invalid sequencing, and eight deliberately altered copies of an actual
history. These synthetic negative checks are not process runs.

## Observations and limits

The captured Linux run contains 25 single-interruption and 19 double-
interruption ordinary histories. All 22 with a received ACK retained the
transfer. Of 22 with no ACK, 7 retained the old state and 15 recovered the
new state. These counts describe one deterministic matrix, not a rate.
Two additional single-kill destructive controls on disposable stores bring
the total to 65 actual SIGKILLs:

1. Remove the entire acknowledged final WAL frame but retain the new fence:
   both reopens reject missing committed data.
2. Restore the *entire* earlier, internally consistent directory: both
   reopens accept stale state. The independent ACK witness contradicts it.
   **Known limit:** preventing coherent rollback requires trusted state outside
   the rollback domain. This experiment detects it, not fixes it.

The verifier is not proof against forged logs, a compromised kernel,
concurrent executions, arbitrary I/O errors, or hardware reordering. No
cluster crash exploration or general failure minimizer is claimed.
