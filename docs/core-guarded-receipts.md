# Core Qualification: guarded SQL retries

This is an experimental, opt-in improvement to the serving SQL path, not exactly-once execution for every user operation. Use only a fixed, homogeneous cluster of this version. Back up before upgrade. Roll out offline to every voter before using the field. Cloned, restored-to-an-earlier-history or reset stores are a new identity domain. Do not retry an unresolved old token into a different cluster or restored history.

## Wire contract

For one standalone durable SQL mutation, supply **guarded_request_id** instead of **request_id**. Persist the exact body and token before first send. The token is `r1.<absolute valid-through apply index>.<32 lowercase hex nonce>`. Observe a recent leader status first; the deadline is an inclusive logical index, not seconds. Pick a modest amount of headroom (for example 40 entries). On a cache miss the proposal may only run when it applies at or before that deadline, and the deadline must be at most 127 indexes beyond its first apply. The actual apply index decides; network timing is not a guarantee. A far-future deadline is rejected today, not permanently retired.

- A retained matching token and command return the same logical outcome without executing SQL again. Fresh replies may include local plan timing that is removed from durable replay. The outer envelope's index can be the new retry proposal; do not mistake it for the original SQL write's index.
- A retained token plus changed body gets **REQUEST_ID_CONFLICT**. A missing receipt beyond the deadline gets **REQUEST_EXPIRED**, even if the body changed. Expiry means *this proposal did not run*, not that a prior proposal failed. Independently reconcile the original operation before deciding whether a new operation is appropriate. Never extend or replace the old token to automate recovery.
- The receipt FIFO has 128 slots. At most one new receipt can be inserted per apply index. Eviction therefore requires at least 128 later indexes, which is later than the maximum accepted deadline. There is no clock dependency, periodic deletion decision or unbounded tombstone map.
- Receipt scope is the existing cluster-wide **authenticated role**, not an individual user. Rotating a bearer token or changing a role's allowed tables does not silently remint the old identity. Current authorization is still required on every call. Per-user identity is separate work.
- The prior `request_id` API is not covered; its bounded receipt-cache behavior is unchanged. Existing CLI operations, PgWire/browser defaults, transactions, distributed SQL, and arbitrary read-only queries are not opted in. Use the quorum path for eligible diagnostic reads.
- A valid new guarded receipt activates a versioned transaction metadata key and TITNSM02 snapshots atomically with the effects. Before activation, old TITNSM01 metadata stays byte-compatible. Upgraded readers reject conflicting versions and reject installing legacy snapshots over activated state. Old locally reopened engines cannot treat the new durable metadata as an empty database. This does not make mixed-version voting or rollback safe. From the first guarded proposal onward, an old voter can misinterpret an unapplied log entry even if its local SQL metadata is still V1.

See `tools/titan_client.py` (caller mints and persists, then uses the guarded option). Correlate with business/audit keys independently after timeout; a newly minted token always represents a new operation.

## Verification to run

Use `bash tools/core_qualify.sh --help` for the standalone Linux build/verification evidence runner. Historical audit data remains untouched.

- `cargo test --locked --release --test core_guarded_receipts`: admission edges, retained proof, post-eviction rejection, WAL-only reopen, old snapshot compatibility and upgraded install/reopen.
- `cargo test --locked --release --bin titan guarded_ids_are_explicit`: ingress mode separation.
- `python3 -B -m unittest discover -s tests -p test_core_guarded_client.py -v`: outbound request, ambiguity and legacy lifecycle.
- `python3 -B tests/core_qualification_guarded_live.py --binary /absolute/path/to/titan --work-parent /empty/private/lab-parent`: native local loopback cluster and independent SQL observation. Do not point any fault test at a user's running database.

The first peer-reviewed milestone is this bounded retry gate. Incremental SQL durability, compaction backpressure/chunking, P0.4 multi-user identity, and general cross-shard SQL are not addressed by these changes.
