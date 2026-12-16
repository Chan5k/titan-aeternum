# Guarded receipt qualification evidence

Base: frozen audit commit 5827401de968e31806b339ac9ad3e83ad729ea4b. Feature changes are unmerged, for peer review. Local workspace prefixes in cargo output are shortened to <workspace>; they are not source hash inputs. Fresh Rust candidate program SHA-256: 973ddd5a52bea1e013f712e13bdb28b4f5b671444ca30262bbb2ddd1c1f9c6eb.

- Frozen rebuild ran the broad native test suite and point example in a clean manifest-verified extraction.
- Candidate has a broad native release log (two scale-named test filters, separately reran one exact WAL-growth test). The final supplement repeats six engine regressions including V2 retained receipt install/reopen, the full examples suite, and ten Python client checks. These invocations overlap: do not sum overlapping cases.
- Final live trace binds exact binary and harness digests; it shows three real Linux voters, client disconnect before quorum commit, recovered matching outcome, compaction, snapshot catch-up, leader replacement, 129 unrelated guarded writes, explicit expiry, full restart and conserved observed rows. See runner for exact checks. SQL and process loss only; not a physical power-fail or cross-shard claim.
- The example fixture correction changes the two malformed Unicode literals to exact U+0219 and U+1F4BE scalars; it does not change validation logic. The original bad fixture predates this branch.
- Full-scale 10M guarded SQL is not claimed. Guarded autocommit is opt-in. The format is offline-upgrade-only; no rolling upgrade/downgrade. Archived Phase V audit files and their MANIFEST remain historical, not a manifest of the feature branch.
