# V1: legacy scheduling on an existing generation Store

This amendment addresses the independent REQUEST CHANGES on exact preceding head `4d3e59467985b49085d0cb9d29073ed706901861`. The branch remains a bounded, experimental serving maintenance change, not a broader platform qualification.

## What was observed before the fix

The exact preceding feature-enabled executable was started on three disposable loopback voters. The test stopped the synchronous manual checkpoint after the new selector rename, verified that its named generation and active WAL were the selected ones, and forced a real attempted unlink failure only on an obsolete unselected pathname. It did not alter a selected file or any active WAL. The process returned success on the first checkpoint and wrongly allowed another rotation and successful publication over unresolved cleanup: the observed selector epochs were 5 and 7 for the two acknowledged checkpoints. Canonical SQL snapshots still matched the control. This diagnosis is maintenance cleanup, not a finding of lost committed data or broken Raft safety. The exact negative trace is retained.

## Amended native acceptance

Two separate native three-voter experiments reopen already-generation Stores in default legacy policy, then trigger maintenance via the original manual RPC or the normal automatic threshold. Each reaches index 216. A separate local feature-only cleanup fault is injected after publication, so it cannot make a pre-barrier ACK look correct. The manual path also holds the actual selector directory-sync boundary and verifies that the waiting client socket has not received a response before release. Both experiments verify every required condition:

| Gate | Native witness |
|---|---|
| V1-01 | A generation-enabled Store opens in legacy scheduling with inline generation execution. |
| V1-02 | New selector and matching runtime stay authoritative despite injected obsolete-file cleanup fault. Manual completion remains success and explicitly reports unresolved cleanup. |
| V1-03 | Subsequent manual/automatic attempts do not advance the selector epoch, allocate a new generation or advance the Raft snapshot for the blocked operator request. |
| V1-04 | Ordinary guarded writes, quorum reads, retained retries, expired identities and UNIQUE behavior remain correct. |
| V1-05 | Reopening with a failed verified cleanup still suspends maintenance while permitted SQL serves. |
| V1-06 | Resolving the obstacle and reopening exclusively verifies cleanup, removes stale files and permits a new normal checkpoint. |
| V1-07 | The independent control compares canonical snapshot bytes, not just row counts or a UI status flag. |

The full nine-hold native drill also reran at index 250. Foreground SQL still applied and replied while real first-record construction was held. Feature-only test markers are absent from the amended normal release used for performance measurement. The normal release suite reports 229 passed, zero failed, nine pre-existing ignores. Focused feature Store tests report 37 passed; those overlap the normal suite and are not added to its total.

- Predecessor diagnostic binary (feature hooks): `fc19610b5262ab37616dd456154b88f192e68294146f26725ed0849a284ceb18`.
- Amended native fault binary (feature hooks): `eea2d2d4f4280e460ce4b071becf1cded9002cb6fcfab9961c22520f8f4fb682`.
- Amended synchronous replay oracle: `1d6fdf36e2e1211c916d378655b4dc0175d2ac33f9ae3d41018279dbcdf844a3`.
- Amended normal release benchmark binary: `24749d5816a46f5adbf8fc03196f44c67963506d2e75cb35155b96dc4ad4363f`.

These are disposable Linux process-level experiments on synthetic data. They do not qualify physical power loss, standalone overlapping ownership, multi-host production, saturated multiwriter behavior, or synchronous Raft journal/compaction improvement. The prior 18-trial matrix remains archived for the prior head; amended benchmark results are recorded separately.

## Run the amended fault programs

From the exact source tree, build the feature-enabled binary and oracle into a disposable target as described in ../release/reproduce-native.md. Use a fresh scratch work parent. The two native entry branches are selected by the test program itself.

```sh
python3 -B tests/core_legacy_generation_cleanup_live.py \
  --binary "$work/hook-target/release/titan" \
  --oracle "$work/hook-target/release/examples/core_serving_snapshot_replay" \
  --work-parent "$work/isolated-nodes" > "$work/legacy-amended.jsonl"
python3 -B tools/verify_legacy_generation_witness.py "$work/legacy-amended.jsonl"
```

For the negative reproduction, use the same test and oracle with `--observe-prior-defect` and explicitly point `--binary` at a test-hook build of the preceding exact source. The offline witness observer accepts its archive only with `--prior`; it is not a passing qualification of that executable.

The updated offline verifier for the ordinary nine-hold trace independently reconstructs SQL rows and guarded outcomes, checks exact stage/voter physical inventory and lifecycle ordering, preserves restart and capture witnesses, and requires the before/after last-log frontier on schema-2 debt reports. Only the exact earlier archived trace may omit that serialized witness. `tests/serving_trace_integrity.py` permanently rejects the three review counterexamples as well as altered frontier, guard, quorum, voter and shutdown witnesses.
