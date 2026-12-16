# Phase V • Cooperative kernel lab

**Scope.** This is an opt-in Rust library for trusted, cooperative, bounded work, not an operating system. There is one dispatcher, no work stealing, no automatic interception of query/transaction/replication paths, no CPU or physical I/O meter, and no global heap limiter. Never run untrusted callbacks in it. The module makes no changes to the lock, commit, undo or recovery protocols. Its only database integration required by the tests is a read-only snapshot on an isolated local record store.

## Reproduce

From the repository root with the locked Rust dependencies available:

```sh
rustfmt --edition 2021 --check src/phase5_kernel.rs tests/phase5-kernel.rs
cargo test --locked --offline --test phase5-kernel -- --show-output --test-threads=1
```

Omit `--offline` on first dependency download. See [the captured test output](../evidence/phase5-kernel.txt) for compiler, checksums (LF source), case names and counters. The isolated Linux run used the Phase IV crate with this module exported, `CARGO_PROFILE_DEV_DEBUG=0` and two build jobs. The intentional callback panic in one successful test exercises unwind containment; its panic hook still prints. The rustls provider deprecation in that build is outside this module. Wall times are an observation of one run, not a benchmark, guarantee or throughput measurement.

## API and algorithm

- Create `Kernel::new(Limits::default())`. Submit trusted closures via `kernel.submit(context, |step| ...)`. The host must authorize the identity, priority and transaction before creating the context. A principal label is not an authentication mechanism. Trace and transaction IDs are metadata, not a distributed tracing protocol.
- A callback performs **one small operation**. Return `Ok(Progress::More)` for another operation, `Ok(Progress::Done)` to finish or `Err(message)` for failure. Each invocation consumes one work credit, including failed attempts. Use `step.charge_io(bytes)?` *before* logical I/O. It rejects overdraw without subtraction and poisons that turn even if ignored. It cannot catch I/O done outside that API. The scratch slice is allocated at admission and survives turns.
- `kernel.dispatch()` executes at most one principal turn. Keep pumping until it returns `None`. One global FIFO rotates principals; a nested FIFO rotates jobs of each principal. New principals and new siblings always enter at the tail. Default work per turn is at most 8 interactive, 4 analytical, 2 background. With 5 ms or less remaining, a selected job may use up to the full 8-credit quantum but cannot skip anyone else. No hard deadline guarantee.
- Admission checks pending jobs, scratch, remaining work and remaining logical I/O independently against per-principal and global limits; noninteractive jobs also share a lower ceiling. Default global limits are 64 jobs, 8 MiB scratch, 1,000,000 credits and 1 GiB logical I/O. One principal can reserve at most 8 jobs, 2 MiB scratch, 250,000 credits and 256 MiB I/O. Noninteractive jobs together may reserve 48 jobs, 6 MiB, 750,000 credits and 768 MiB. Outstanding work and logical bytes are not rate limits. Custom limits can remove headroom. There is no guarantee of admission when busy.
- `pressure()` and `principal_pressure()` derive reservations directly from live jobs. All additions use checked arithmetic. The admission checks precede scratch allocation. At most 4,096 jobs and 64 MiB total scratch are configurable; job-owned captures, datasets, allocator overhead and OS resources are **not included**. Scanning accepted jobs at admission and for pressure is O(jobs); selecting the next turn is amortized O(1), excluding the work itself. The dispatcher retains no telemetry history. Consumers must bound their own trace buffers.
- Use the returned ticket as a cancellation capability; it can cross threads. A cancelled or expired item occupies its reservation until its next dispatch. Each successful operation is followed by a stop check, including the final one; cancellation or timeout can supersede reported success but cannot undo side effects. Error, denied I/O and unwinding panic are terminal; cancellation is checked before expiry. Outcomes racing a final stop check can occur after it. Arbitrary blocking calls, panic-abort builds, panicking destructors, OOM or a stopped dispatcher are not contained. Use small bounded operations and transactional staging rather than depending on cancellation for rollback.

### Dispatch bound, not a latency bound

Suppose at most P distinct principals and at most J jobs of a given principal stay queued while the dispatcher runs. No new principal can insert ahead of an already queued principal, so at most P dispatches separate services including the next service itself. Within the principal, at most J of its turns include the next turn of a particular job. Thus at most P × J − 1 other turns can intervene. Only continuously queued jobs with cooperative callbacks are covered. This is fairness of turns, not of CPU seconds, and does not imply a bound on elapsed time. Expired and cancelled tombstones count as turns.

### Workload and falsifiable checks

`run_with_reads(count, read)` takes 1–256 reads indexed from zero. The callback can borrow a snapshot and returns `Result<i64, String>`. An independent caller must compare `foreground_sum` to its own data. The helper also steps a 128-value integer scan and a CRC32 streamed in 23-value chunks, including a partial final chunk, against direct references. It cancels one queued job by ticket and deliberately waits out a separate 1 ms real deadline. This wait is not included in callback time. `run_demo()` uses a standalone 64-entry BTreeMap and additionally validates that sum. Do not describe that fallback as live database traffic. Caller error messages are not serialized into the turn trace; the helper returns them directly on failure, so map them before exposing errors to a client.

- The temporary TITAN RecordStore test writes 256 real values, commits, then schedules all 256 point reads in a separate snapshot. It compares their sum to a closed form (423,040), verifies the snapshot sequence, 512 work credits and 4,096 logical value bytes. These logical values include two in-memory scans, not just disk-backed reads. The maximum measured gap was 5 other turns, peak scratch 232 bytes, final scratch 0.
- A second workload keeps seven tiny jobs continuously replenished behind a long background BTreeMap scan on the noisy principal while a quiet principal is continuously ready. Across 8,177 dispatches it observed 4,089 noisy versus 4,088 quiet turns. All 1,024 indexed values were consumed in 512 background turns and matched the independent sum. The maximum observed intervening gap was 15 (P=2, J=8).
- A fixed-seed, 20,000-decision stream compares active reservations after every submission, dispatch and cancellation to a separate ledger. It models accounting of accepted work, not an independent admission oracle. Separate boundary tests exercise each quota, overflow, exhausted grants, callback errors, cancellation from a second thread, queued and in-flight deadlines, panic cleanup, and invalid read counts.

## Remaining work

Before enabling on mainline requests: isolate blocking I/O, bound callback wall time by construction, verify principal-to-tenant mapping at ingress, account for non-scratch allocations and actual CPU/I/O, test cancellation around transaction publication, design distributed quotas and multi-worker scheduling, and benchmark queue latency under representative sustained mixed load. No deployment or migration is implied by these tests.
