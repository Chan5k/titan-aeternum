# Guarded group commit: isolated lane traces

These runs exercise the lane based on serving-checkpoint revision
`e61b9149a831d0ae9f5953164170dee65b202cad`. [lane.sha256](lane.sha256)
records the changed code and harness **before cross-lane integration**;
it is not a digest of a later merged candidate. Use the
[reproduction commands](../../docs/velocity-group-commit.md). Each native
trace begins with the executable digest. These are developer-generated
observations, not independent review approval.

* Linux 6.18.64 x86_64, shared cloud VM, AMD EPYC 9V45 as reported, 9 logical
  CPUs visible, 10,206,448 KiB reported memory. Rust 1.100.1 (20ddd0171),
  Cargo 1.100.1, Python 3.12.16; Cargo locked, offline, one build job,
  incremental compiler cache disabled, test/dev debuginfo disabled.
* [native.jsonl](native.jsonl): ordinary release executable, ext4 on virtual
  block device. Same binary and hot-key operation family, fresh node per
  configuration, count cap 1 then 8, 1,500 µs wait budget when enabled.
  Six bursts of eight separate native TCP connections (48 successful
  guarded writes per configuration), no intervening checkpoint. A Python
  oracle orders each burst by unique response index, checks term, effects
  and real-time precedence, and computes `balance = 2 * balance + n` starting
  at zero in that exact order. Different valid schedules can have different
  final values. It checks SQL state before and after restart, the recovered
  digest and checksummed WAL/fence files offline. Journal/Engine frame deltas
  were **48/48** with the default count and **6/6** with eight. These are
  physical records, not inferred durable transactions or traced syscalls.
* [native-tmpfs.jsonl](native-tmpfs.jsonl): earlier control on volatile
  tmpfs, **not** durability evidence. The same 48/48 to 6/6 frame change
  coexists with worse observed median and tail latency. These tiny runs are
  noisy, unsaturated, on a shared machine and not randomized. The burst
  client timestamps before opening each connection and upon complete line
  receipt; simultaneous replies include client dispatch delay. CPU ticks
  from procfs are coarse and zero ticks do not mean zero CPU. No sustained
  throughput ranking, speedup or percentile-tail reliability follows.
* [native-cuts.jsonl](native-cuts.jsonl): separate debug hooks binary, ext4,
  count cap 8, 20,000 µs budget. Four distinct guarded increments (+1 through
  +4). SIGKILL before collecting the batch, after Journal durability, or
  after Engine durability but before any reply. Separate injected fatal
  actor errors at the latter two boundaries. One client disconnects while
  paused. The harness asserts no early readable reply at each pause; on
  injected errors the remaining sockets must not return success or SQL
  rejection. Reopen, inspect balance and retry every exact request. All five
  cases ended at 10. Process death is not power failure.
* [group-tests.txt](group-tests.txt): filtered Cargo test output, ext4. Six
  tests; the 15 engine interruption sites are **one** of these six tests, not
  15 more tests. A Linux pipe exercises a real failing sync syscall, not a
  faulty physical disk. The scalar after “recovered and retried” is the SQL
  value, not the applied index. The scripted 128-entry group test uses the
  consuming Engine API; it is not evidence for 128 live clients.

The pre-existing Rustls provider deprecation warning remains. No multi-voter
grouping, broad concurrency sweep, throughput target, or production fitness
has been verified.
