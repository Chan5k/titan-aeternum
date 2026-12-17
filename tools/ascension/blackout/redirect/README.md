# TITAN Blackout: planned five-voter read redirect

**Separate gate.** This short diagnostic intentionally replaces a leader. It does not repair or qualify the two interrupted steady-leader runs and does not infer a cause for their elections. It exercises only explicit read redirects from a caught-up former leader; no uncertain mutation is retried and no liveness/performance or power-loss claim is made. The host was shared with other qualification work.

Prerequisites: private Linux/WSL2 local workstation, fresh loopback ports and stores, Ubuntu/Python 3, baseline TITAN source at commit 5b4bf4a1ef61514a93887a06670e369e253b8d22 and the existing Linux release with SHA-256 9745c604747e3bb91e1baadd085a3c1b5b6954a0eb911336da7950d54d01044d. This diagnostic uses the baseline velocity_pipeline_live.Cluster helper with five fixed members, pipeline on, TLS off and incremental SQL. It does not enable every feature of the paced soak. No remote endpoint or real data may be supplied. The out path must be a new directory within an existing disposable staging directory.

    python3 -B redirect_gate.py live --source-root <baseline-checkout> --binary <verified-release> --out <new-run>
    python3 -B redirect_gate.py verify <new-run>/events.jsonl
    TITAN_REDIRECT_CAPTURE=<new-run>/events.jsonl python3 -B test_redirect.py -v

The run initializes one synthetic balance, applies a guarded +7, and confirms all voters agree. It stops only the leader it created, witnesses the replacement's committed election no-op, restarts the previous leader and checks that this former leader now rejects a read and points to the elected leader. It follows that hint only for the identical read, checks the quorum read and expected result, sends one **new** guarded +11 and verifies all voter hashes, terms, committed/applied frontiers and the expected final rows. Stop on mutation failure; do not retry writes. Fixture directories are disposable and removed on normal exit; raw bounded sanitized diagnostic events are separate.

Fresh recorded result: leader 3 to leader 5, final index 6, all five states matched, 7 to 18 balance. Recorded trace SHA-256: 547dfb949166d1c51965ef38c5c67d8b5c899f837de7ac884bb781b1b3ae18ec. Two tests (one positive, one with 21 negative subcases) passed with the real capture. Without TITAN_REDIRECT_CAPTURE, the same tests deliberately use a synthetic unit fixture; that is never engine evidence.

The command below does not start any voters. It inspects already completed failed paced runs, reads gzip integrity while iterating to EOF and refuses a completed capture. It attributes neither election cause nor data loss.

    python3 -B redirect_gate.py inspect-failure <evidence/ascension/blackout/raft-5-first/capture/events.jsonl.gz>
    python3 -B redirect_gate.py inspect-failure <evidence/ascension/blackout/raft-5-retry/capture/events.jsonl.gz>

First: 7,921 operations, one term-3 read redirect with no index (voter 2 to voter 4). Retry: 12,253 operations, eight term-3 read redirects with no index (voter 3 to voter 1). Both strict soak attempts remain non-passes.