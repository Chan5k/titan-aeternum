# TITAN Phase II: independent, destructive lab verification

## Phase I audit

The original demo does real work. It checks every deterministic ledger row after restart and explicitly compares final balances. Its scope is narrower than a randomized concurrency or serializability test:

* In `tools/demo.py` five transfers run sequentially before the faults. The two clients write disjoint probe keys, finish before a fixed 2:3 partition and do not read during it. A single failover measurement includes Docker control and polling.
* The journal is an independent record of successful probe inserts, but not of every invocation. Reconstructing acknowledgments in a dictionary hides repeated IDs. The old check can detect missing rows but not all duplicate submissions, stale intermediate reads or erroneous transfer serialization.
* A timeout or unreachable minority is not a definitive rejection. The original demonstration checks the post-recovery row, not every intermediate commit. A visible-state digest does not cover all transaction metadata or the Raft log. Many assertions in that harness disappear with Python optimization; the new verifier raises explicit errors and tests its own failure modes under `-O`.
* Neither harness is a storage power-cut test. SIGKILL removes a process, not the host page cache or disk. Success is evidence for one workload, image and schedule, never a proof for arbitrary SQL.

## Reproduce on Linux

Run the integrated build in an isolated five-process lab. Python 3.10+, Linux /proc, and Cargo are required. The runner copies target/release/titan into a unique private temporary directory and records its SHA-256. It will refuse occupied ports. It creates fresh ephemeral credentials, five fresh node directories and five independent processes, checks handles and executable identity and never accepts a PID or remote endpoint as input. Each killed child must exit by signal 9. Restarted children use the same per-node data directories. After the run the harness closes its children and disposes of only its own scratch directory. Journal files remain under evidence/. No Docker or host-service control is needed. Native runs are **not Windows Docker measurements**.

~~~sh
cargo build --locked --release --bin titan
python3 -B -O tests/phase2_history.py
# Use a dedicated machine or disposable workspace with an ext4 working directory
findmnt -n -T . -o TARGET,FSTYPE
TMPDIR="$PWD" python3 -B tools/phase2_chaos.py --run-native --seconds 120 --seed 120705847309841
# Offline verification of the preserved native run:
python3 -B -O tools/phase2_chaos.py --replay evidence/phase2-chaos-a3471abbb022.jsonl
python3 -B -O tests/phase2_history_witness.py evidence/phase2-chaos-a3471abbb022.jsonl
~~~

When the cluster advertises quorum reads, the first reader uses the explicit quorum path and the second uses replicated SQL. Both must produce successful observations and obey the same independent history oracle. The previous leader also receives a direct read probe after a majority write during each isolation.

## Reproduce the separate Docker fixture

Run from the Phase II project root in PowerShell, with Python 3.10+, Docker Desktop using Linux containers, the local TITAN image and valid .env credentials. Use only a disposable cluster. Do not mix this run with other clients on these five ports. The harness will refuse missing, mixed, non-loopback, non-isolated or pre-partitioned services.

~~~powershell
python -B -O tests/phase2_history.py
docker compose -p titan-phase2-chaos --env-file .env -f compose.phase2-chaos.yaml up -d --no-build
python -B tools/phase2_chaos.py --preflight
python -B tools/phase2_chaos.py --run-isolated --seconds 120 --seed 103916025261219
# Replay a saved witness without Docker or credentials:
python -B -O tools/phase2_chaos.py --verify-prefix evidence/phase2-chaos-8a7405293da4.jsonl
# A complete witness requires --replay instead of --verify-prefix.
~~~

`titan-phase2-chaos` uses only loopback 9521–9525, its own Docker network, separate volumes, and the same TITAN image tag as Phase II. No host firewall changes. Start a fresh run without --seed to generate a 48-bit seed. Each run creates new small tables and a fresh journal, not a replacement for earlier evidence. Do not delete the data to conceal a failure. The seed fixes client PRNGs, fault deck and delays, not leader identities, OS or network timing. The offline witness, unlike a new live run, is deterministic.

## What is checked

* Two independent money-transfer clients and two concurrent account readers. Each transfer reads a snapshot and atomically stages debit, credit and a unique audit row with its starting source balance. All amounts are positive; account balances start at 10 million each. Because the source balance strictly decreases, there is only one possible committed transfer order. The observer SELECT returns both account rows in one statement.
* A locked append-only journal outside the nodes records **logical** invocation and completion, monotonic times and IDs; every line is flushed and fsynced. Physical client routing/retry attempts and the internals of each transaction are not individual history operations. Counts are not QPS. An explicit conflict is a serialization abort, not an acknowledgment. A lost COMMIT response may or may not have committed: only acknowledged transfers and submitted unknown outcomes may exist.
* Offline verification sorts actual committed rows by descending predecessor balance and requires an unbroken chain matching independent invocation amounts and observed predecessors. Every acknowledged transfer must appear exactly once. No invented writes, aborted writes or torn balances may appear. Every successful read must match a prefix. For each earlier rank (write or read group), its latest invocation must precede every later rank's earliest response. Reads of the same state commute. This supplies a strict real-time witness for this restricted monotone workload; aborted transaction reads, internal request retries and other SQL are not proven serializable.
* A seeded shuffle cycles leader SIGKILL, follower SIGKILL and a two-node minority containing the previous leader and a random peer. Both directions across the cut are checked via all five nodes. The majority writes a fence key, then the old leader gets a conflicting value on the same key. Verify the majority value immediately after healing and again before/after an all-node SIGKILL. Both final states must match every recovered ledger row, account, fence, and each other. Replicas must agree on applied and commit index and SQL image digest at each quiescent observation. Image digest alone is not proof of log or storage equivalence.
* The run records elapsed workload time through worker drain, excluding setup, final all-node crash and final scans. The full crash follows the randomized workload, not during it. Pauses between faults, process or Docker orchestration, real elections and response delays are included. These are bounded campaigns, not indefinite soak tests.

## Trial a3471abbb022: final native Linux/ext4 campaign

[Runtime, mount and SHA-256 evidence](../evidence/phase2-chaos-a3471abbb022.runtime.txt) · [full journal](../evidence/phase2-chaos-a3471abbb022.jsonl) · [offline replay](../evidence/phase2-chaos-a3471abbb022.replay.txt) · [negative controls](../evidence/phase2-chaos-a3471abbb022.mutations.txt)

* Seed 120705847309841, executable sha256:dcfc2845472ba94868f9d7aebf250a5032f997d9b91a4cd9fc5e3555b7c11017, journal SHA-256 0409bb4e9ef18f1bf0348b76fa7ae80e20111ac9d37d6ecaa8ae7cf64d56c8c7. Both the disposable node data and independently fsynced journal were on ext4 on the same host. The five processes shared this machine with other workloads. A process SIGKILL does not simulate loss of device caches or power.
* In 122.564 s, four clients completed 2046 logical operations: 749 acknowledged transfers, 152 serialization conflicts, and 1145 paired reads (582 quorum, 563 replicated). An additional 180 duplicate COMMIT requests produced identical original receipts. The test did not issue another transfer for these retries.
* During the mixed workload: 5 leader SIGKILLs, 5 follower SIGKILLs, each with a restart, and 6 full bidirectional 2:3 cuts. Minority write outcomes: 1 NOT_LEADER, 5 TIMEOUT. Direct minority read outcomes: NOT_LEADER, NOT_LEADER, NOT_LEADER, NOT_LEADER, NOT_LEADER, NOT_LEADER. No minority acknowledgment or recovered minority fence value was observed.
* Following the separate all-node SIGKILL/restart, 749 transfers matched the external journal, balances 9,970,966 and 10,029,034. All five nodes agreed at index 6188 with a common SQL digest, snapshot indices 6158, 6158, 6158, 6152, 6158. Eighteen oracle controls passed. All twelve damaged history copies were rejected. This evidence concerns a single Raft group, not transactions spanning shards.

## Trial 75eaafc550f3: native Linux process-restart check

[Full history](../evidence/phase2-chaos-75eaafc550f3.jsonl) · [independent replay](../evidence/phase2-chaos-75eaafc550f3.replay.txt) · [corruption controls](../evidence/phase2-chaos-75eaafc550f3.mutations.txt). The pinned intermediate release binary's SHA-256 starts with 7c4ba387fb14. The runner generated seed 94873860679997. Node storage was Linux tmpfs, the separately fsynced journal was on ext4. This run checks native process termination and recovery, **not disk persistence or system power loss**. Other workloads shared the host. A later Raft fix is not covered by this binary.

* In 120.214 s, four clients completed 2,278 logical operations: 1,058 acknowledged transfers, 50 serialization conflicts, and 1,170 read observations (595 via quorum and 575 via replicated SQL). An additional 265 immediate COMMIT reissues returned their identical original receipts.
* Six leader and six follower SIGKILLs with restarts, five bidirectional 2:3 cuts and a final all-node SIGKILL with recovery. Five minority writes returned TIMEOUT; both sampled minority commit indices stayed below the respective proposal before healing. No successful minority read. The recovered ledger matched all 1,058 acknowledged transfer IDs and effects exactly, balances 9,959,281 and 10,040,719. All five replicas reported index 7,524 with the same visible SQL digest.
* 18 [oracle controls](../evidence/phase2-chaos-unit.txt) passed and 12 corrupted copies of the real journal were rejected with Python optimization enabled. Per-fault completion counts are from orchestration windows, not proof of uninterrupted service.

## Trial 8a7405293da4: pre-crash witness only

* Baseline image a56f33d9fb3f, seed 103916025261219, Windows-only witness evidence/phase2-chaos-8a7405293da4.jsonl. Command: python -B tools/phase2_chaos.py --run-isolated --seconds 120 (random seed recorded).
* In 120.610 s, 737 completed logical operations across four clients: 540 paired reads, 101 acknowledged transfers and 96 serialization conflicts. Four confirmed leader SIGKILLs, three follower SIGKILLs (all restarted), four bidirectional cuts. Three minority replies TIMEOUT, one NOT_LEADER. Neither outcome is proof of non-execution. All four majority fences won the immediate recheck and the pre-crash scan. The complete **pre-crash** monotone witness matched exactly: all 101 unique acknowledged transfers, balances 9,996,116 and 10,003,884, no invalid read prefixes. All five replicas reported index 1,757 and identical visible SQL digests.
* Docker Compose accepted the final all-node kill command but its status query stalled. Both its status subprocess and its cleanup restart timed out, so there is **no claim of verified full-cluster recovery** in that file. --replay must fail on an incomplete journal; --verify-prefix checks only the first observation. Other workloads were active on this Docker host; the cause of the stall is not established.
* The revised harness uses the Docker CLI directly with the verified immutable IDs of this specific Compose project (other targets are not accepted), avoiding the extra Windows CLI plugin retaining capture pipes after timeout. Proof version 2 additionally resubmits selected successful COMMITs with identical request IDs and compares responses; a minority TIMEOUT is checked against both sampled commit indices before healing. Those new checks are not retroactively attributed to the first trial. The run is not an unlimited deduplication guarantee; TITAN's receipt cache is bounded.

