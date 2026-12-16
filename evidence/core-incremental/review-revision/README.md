# PR #2 qualification amendment

The independent reviewer requested changes for
`78c4ea9a80197cb600a01f10690aa6794efcd4f5`. It accepted the bounded
overlay architecture and found no corruption counterexample. It asked for
two executable integration gates, B1 (logical snapshot equivalence in
mixed histories) and B2 (native replication through tombstones, fallback,
and guarded receipt recovery in a single history).

## Reproduce the two gates

Use the repository root, offline Rust dependency cache if needed, a Linux
filesystem with space for disposable fixtures, and the same build used
for the original PR. No existing database directory or service is required.

```sh
cargo build --locked --release
cargo test --locked --release --test core_incremental_snapshot_equivalence -- --nocapture
python3 -B tests/core_incremental_representation_live.py \
  --binary target/release/titan --work-parent /path/to/disposable-test-work
```

B1 is an engine-level test using two different physical projections, not a
PostgreSQL transcript comparison. It must compare exact canonical snapshot
bytes; only local elapsed fields in immediate client results may be
normalized. B2 uses real authenticated native SQL over loopback, not the
embedded point prototype. One machine, three processes: no multi-host,
power-loss or production qualification.

This amendment addresses proof gaps in the submitted implementation. It
does not broaden the experimental SQL scope, claim new performance records,
or authorize merge without the designated reviewer approving its exact new
Git head.

## Observed qualification

| Gate | Native evidence |
|---|---|
| B1 | Both release tests pass. Each V1/V2-start history compares 482 apply slots and 20 transition observations, 1,004 exact comparisons in total. Cases include both float zero signs, UNIQUE handoff, tombstone reopen/reinsert, zero-row and guarded-failure replay, mixed FIFO pressure, committed image ID 192 distinct from commit version 197, multi-row SQL fallback and schema constraints, both storage caps, reciprocal snapshot installs, and a valid conflicting same-index image that must be refused. |
| B1 caps | The actual record soft threshold was 16,384 at apply 347; full re-anchoring then occurred at 348. The payload soft threshold was crossed at 33,569,388 bytes and 258 records at apply 479; full re-anchoring occurred at 480. Neither threshold was reduced for testing. |
| B2 | Three fresh native loopback cluster runs passed on SHA-256 `68ba45aea68b4ea5b911667379510174f01b424d4d205d9987aa84edac763db6`; 206 writes and 203 physical point writes per run, actual snapshot install at index 6 with tail at 7, replacement leader, fallback at 12 encoding 663 bytes, and later point resumption. Mixed pressure: 66 guarded + 66 legacy tagged + 66 untagged writes. Each run checked 7 retained retries, 8 expired retries, and 130 indexed quorum observations. All three voters reached applied/commit index 224, with the correct absent anchor row and identical canonical SQL image digest `9ac0023c139ce6c94e7ce3a73a88524073c78c5438d35f19c1a41a0613fc2d1f`. |

For retained trace consistency (not a rerun of native Rust), reproduce:

```sh
d=evidence/core-incremental/review-revision
python3 -B tests/core_incremental_revision_verify.py --b1 "$d/b1.jsonl.gz" \
  --b2 "$d/representation-live.jsonl.gz" --self-check
```

The archive verifier reconstructs rows from fixture writes in SQLite, separately
reconstructs the known database serialization, compares native digests and
indexed rows, and recomputes 128-slot receipt retention from the observed
unique identities. It rejects six deliberately inconsistent archived traces.
It does not infer a production guarantee from simulator or SQLite results.
Real process and Raft behavior comes from the executable native harness.

No production Rust source or dependencies changed from the originally
reviewed head. The original build, benchmark and regression artifacts
remain historical evidence for the same production bytes. This amendment
adds new release tests, witness verifiers and their observations.

Fresh `cargo test --locked --release --all-targets --no-fail-fast` on the amended tree: 181 passed, 0 failed, 9 pre-existing manual cases ignored. See `amendment-all-targets.log`.

An additional independent Python model builds the canonical binary snapshot
envelope itself, including transaction metadata, receipts and checksummed
images. The full run independently reconstructs all 482 apply indexes
and 502 length/hash commitments per history (1,004 commitments total),
including signed zero, receipt ageing, transaction pins and both
production cap boundaries:

```sh
d=evidence/core-incremental/review-revision
python3 -B tests/core_incremental_b1_snapshot_oracle.py --b1 "$d/b1.jsonl.gz" --all
```

This reconstruction is separate from the 1,004 native equality checks and
does not replace them. The file `test-sources.sha256` binds the new test
inputs to the review amendment.
