# BLACKOUT v2 native retention witness (private evidence)

An independent, single five-voter intentional functional failure verified the
v2 harness archive pinned at draft PR #11 head
9fa833056d5f754d4b6d808376c2a73b642608fc. The archived patch was applied to fresh
isolated copies of its two base harness files. The unchanged, separately pinned
release test binary supplied one calibrated Journal pause on fresh synthetic
loopback storage. The verification run returned 0 **because it observed the
expected test failure**. It did not qualify the workload as a pass.

- The protocol returned one ambiguous TIMEOUT. The harness emitted its strict
  failure, no completion marker, and did no automatic retries.
- All five owned native child handles had been confirmed stopped at entry to
  the retain routine. An independent SHA-256 inventory before and after the
  copy matched every byte and relative name of all 40 files (126,510 bytes).
  Only per-voter tree-hash commitments and sizes appear in the proof.
- The one exact synthetic guard/body matched the sole trace operation and
  its canonical body hash. No guard value, request body, raw trace, or data
  directory is included. Only the test's own disposable stores were removed.
- The old five unresolved requests are not recovered, retried or classified
  by this evidence. This verifies the replacement retention path in one
  intentional test. It is not sustained liveness, spontaneous root cause,
  production qualification, or a claim that the database lost writes.

For private reproduction, verify the pinned base blobs, archived v2 patch and
portable test against PROVENANCE.json and apply the patch within an isolated
Linux checkout. Build the separately tagged pause binary from the three
recorded feature patches in order, or use the exact verified binary already
built. With a fresh owner-private temporary root, set
TITAN_RETENTION_TEST_SOURCE to the isolated patched source and invoke the
pinned test source with --native-binary and --native-source pointing to the
separate test fixture binary and its source. Its existing native assertions
are complemented in this archive by independent pre/post content hashes and
stop-order observations. Do not run against persisted or deployed data.

Publication allowlist for owner-approved private review: this README,
PROVENANCE.json, native-v2-verification.json and SHA256SUMS only. No raw
logs, native processes, data stores, executables, credentials, personal paths
or exact private guards/bodies are carried in this packet. No push performed.
