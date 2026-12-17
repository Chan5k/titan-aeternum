# Operation Blackout baseline contract

Status: qualification in progress; not a review request or a production change.

Baseline main: `5b4bf4a1ef61514a93887a06670e369e253b8d22`. Reviewed tree: `e229925faddcabf80c0d48889ece2ec96da59035`. A new run must state commit, tree, executable hash, compiler, host, filesystem, feature gates and seeds.

- Use isolated loopback test-created databases and leave the existing checkout and other data unchanged. One voter exercises grouped durability; three and five voters exercise pipelined fixed-membership Raft. Record interrupted and never-reached gates separately.
- Witness mutations via native SQL, then compare recovered logical contents, unique ownership and guarded receipt outcomes against an independent model. Distinguish acknowledged, rejected and ambiguous attempts. Run deliberate invalid-history controls.
- Preserve raw traces, exact command lines, measured windows and denominators. Disclose concurrent activity, resource caps and unsupported metrics. Do not equate WSL2 or loopback evidence with physical power loss or multi-host scaling.
- No production code or default feature changes in the first stage. Later work must go through separate reviewable changes and exact-head independent approval.

## Interrupted campaign

The cloud executor reset on 2026-12-17 during the first planned 600-second run. The temporary binary, run output and independent short-trial traces were not preserved. No duration or coverage from that workspace counts as qualification. At the owner's direction, recover tooling and run afresh on the Windows workstation's Ubuntu WSL2 filesystem, using an isolated folder and copying durable evidence as trials finish.
