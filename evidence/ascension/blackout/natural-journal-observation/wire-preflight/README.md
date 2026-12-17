# Blackout: terminal wire and watchdog qualification (not a soak)

## Observed and bounded

- One local, fresh, five-voter native terminal-wire smoke. It used loopback and ephemeral fixture credentials only. Five authenticated release-binary replies survived the exact journal and legacy flight schema allowlists. Each voter reported three Journal persist calls and zero slow/failed records. Five separate deliberate negative probes returned LAB_DIAGNOSTICS_OFF with no result; these were not capture retries.
- Ordinary status did not include diagnostics. Before and after were identical on all voters: term 1, applied/commit/log index 1, the election no-op and consistent roles. No SQL request or injected delay, no repeated run, no earlier request IDs. Five children were stopped and reaped, and only the disposable owned test store was removed. Elapsed 0.745391992 s is the smoke duration, not a latency or throughput claim.
- The previous ordinary 13-check set concerns phase retention/authorization/stubbed terminal handling. Three additional mocked-socket tests cover the strict 512 KiB cap, trailing-frame rejection and a 1.5 s timeout without reconnect. The native smoke had an empty slow-record array: its nested populated shape and cap are verified by ordinary tests, not by native slow-node timing.
- The built-in uutils timeout wrapper failed a benign group-control gate; retained as a negative preflight observation. Five companion tests exercised the replacement supervisor with its own Linux session and benign Python children: normal exit, preservation of a strict failure return code, parent-only soft termination, hard termination of a non-cooperating owned group, and an early driver exit with a leftover child. A separate control session was unaffected in all five tests. Those accelerated tests did not launch TITAN.
- Production/source defaults did not change. The 240-second experiment has not run. WSL guest run-queue instrumentation remains absent; a long syscall with low CPU would indicate a phase location, not disk versus scheduler attribution. No new evidence about the five unresolved historical writes.

## Build and evidence provenance

Base: 5b4bf4a1ef61514a93887a06670e369e253b8d22. Apply the previously qualified, opt-in flight recorder patch, then the natural-phase addon. Isolated WSL2 Linux x86_64; rustc and cargo 1.100.1, rustc commit 20ddd01716a87c0fcf06ae4752d85a4abc15bcdf, LLVM 23.1.5. Compile with `cargo build --release --offline --locked --jobs 1 --bin titan --features blackout-natural-phases`. The real build took 69 seconds; only preexisting rustls ring provider deprecation. A first argument check named the wrong binary and failed before compilation; the binary below is the corrected successful build. Native smoke uses the exact v2 driver separately as the configuration source, not a timed invocation of that driver.

| Artifact | SHA-256 |
| --- | --- |
| Flight-recorder prerequisite patch | bdaa0e3c7dfc88eeb1e10ce6a3a428fef4d740a043beaadbbf38a6215347ff3e |
| Natural-phase addon patch | 9f488b0788a3e71b9be8eb613ea813a09dce2f8214ff6b897c4ea329e1417cdc |
| Patched Cargo.lock | 7f4db8a5678178e99ba1f825f6ffb90020ba68b7be00359b53e97d75b3ca17b1 |
| Release binary | 17973bdc5a78111d1a3ecda0f05e5ed65caee8e96daf525fa638271ffc7ad827 |
| V2 retention patch | f0a4e85eb6b617b2373da1557507eeab4f923fe8a0884f60b5bf79497bfc60fd |
| Qualified exact v2 soak_raft.py | 59fe480997c9c60fc69841a5dfb3a9f7baeda955161bd06842787e68deec897e |
| Qualified exact v2 failure_evidence.py | eb1e1c27a90f29964b8f6209819ed1791c0b68ee6c2560837116fa4972097b4f |
| Qualified exact v2 runner/single.py | adba4e6cabbaef4ff5676f52ee0c86353e5657dafd1df742a00d9bed8adcce6a |
| Legacy flight allowlist | 6ab63c1bbfbb0d50b664aaab0d084c709baf1812182ed86e1c7948fa2a9683a7 |
| Natural terminal collector | dab0f40874c5828c69878f01baf7d57a6b39d868e5d81e1a543f86cfda6a6d58 |
| Private native wire allowlisted transcript (locally held; intentionally excluded) | ec73df8705d5d046791bee0736fab8398b5dd2872ce22a79130793aed8c08969 |

To reproduce only the short smoke in an approved isolated checkout: copy the smoke script alongside its exact collector, point the five arguments `--binary --driver --flight --source --out` at the pinned files, exact source fixture and a new private output. The script pins its own input collateral. The offline checks run with `python3 -B test_wire_limits_offline.py` and `python3 -B test_natural_phase_watchdog.py`, next to their modules. They do not execute TITAN.

The unexecuted 240 s plan provides a matched paced five-voter test, with default-off recording and no injected pauses. A future invocation must separately authorize the exact fixed-input collector and a fresh owner-private output; scope its supervisor to the same subprocess and no other work. Its tested production-duration knobs are 330 s whole-driver deadline, 25 s maximum soft cleanup grace, and 3 s post-kill verification. The workload loop itself targets 240 s and can run a final in-progress batch/sampling step before reporting window closure. End or strict failure captures once at the hook; state-changing retries must not cover an unexpected redirect. Existing intentional guard replays remain the v2 named tests, not a rescue path. Watchdog or inconclusive evidence is not a pass and should never trigger a second run automatically.

No nodes, databases, raw logs, PIDs, network addresses, SQL/request values or credentials are included in this packet.
