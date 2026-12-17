# One-voter typed serving lab: exact-source evidence

**Private research qualification.** This evidence is for one experimental native voter on owner-only Linux Unix sockets and synthetic data, not for deployment. No production service or data, TCP, PostgreSQL wire, multi-voter replication, mixed versions, or Bastion migration was exercised. The source and test harness below were frozen before execution. This evidence-only document did not change or rebuild them.

## Identities

| Artifact | Exact identity |
| --- | --- |
| Direct parent, combined offline typed lab | `f6d973202bf93d9cd596392f640dfdffaa8cc5d8` |
| Qualified source commit | `4707ccb20d91bb70ce4376f0766e4dcceb23f018` |
| Qualified source tree | `3b9e6696e064710b648f2e6a354bcd06cb59ae5f` |
| Archived source patch SHA-256 | `287eb82fbbb60abf78a6fff50019ca2d0df028866eeef814011e66f01e04cd43` |
| Exact release `titan-typed-lab` artifact SHA-256 | `21b2bec5606207ce99f7d5079fb698ba01978e9b14ca3a806aa809a9ccc35c11` |
| `tests/typed_one_voter_live.py` SHA-256 | `b2da388410f7361ccbd869b71ed787ed94e42770acf1a17a8aacd5a05cd9f5df` |
| Approved run supervisor SHA-256 | `61e6a9f0c896c72103b474e819a9582be09783b670a417ca92fc376f89825717` |
| Archived live stdout SHA-256 | `5a68f7cad992d882ce773ff3363c6e32aa3103afc58d66294aef75548de8ee54` |

Binary identity is for the executed Linux x86_64 Rust 1.100.1 release artifact. It is not a guarantee of byte-identical builds at unrelated paths or on other hosts. Raw logs and the original supervisor were retained separately; checksums here identify the originals rather than redacted replacements.

## Checks without a socket

Commands are from the qualified source tree, with locked cached Rust dependencies. The admission fixture exercises only `init` and read-only `verify` in disposable storage. It never binds a listener.

```sh
cargo check --release --locked --offline --jobs 2 --bins
cargo test --release --locked --offline --jobs 2 --test sql --test phase2_sql --test phase3_query --test storage --test phase2_storage -- --test-threads=2
cargo build --release --locked --offline --jobs 2 --features convergence-typed-one-voter-lab --bin titan-typed-lab
cargo test --release --locked --offline --jobs 2 --features convergence-typed-one-voter-lab --test typed_one_voter_admission -- --test-threads=2
cargo test --release --locked --offline --jobs 2 --features convergence-typed-one-voter-lab --lib typed -- --test-threads=2
python3 -IB -c 'from pathlib import Path; import ast; ast.parse(Path("tests/typed_one_voter_live.py").read_text())'
```

| Check | Archived result | Raw log SHA-256 |
| --- | --- | --- |
| Ordinary binary compile check | Exit 0 | `caa9a61679a2417fed0014ecf0478c5d9e677642b462c2d07586d83b732cb9c8` |
| Five selected ordinary SQL/storage test targets | 41 passed, 0 failed, 0 ignored | `77ff436af905dfc49c18b03a0617d813907a587e838da07fe7c692c53e9978b6` |
| Lab admission fixture | 7 passed, 0 failed, 0 ignored | `bff394835992012cfc554d2d17d766d33fecfb198f89a623374460ab2f2d15c6` |
| Filtered lab library tests | 9 passed, 0 failed, 0 ignored (98 filtered) | `e3d3ba357220f56cc1c7f81362e31073756008cfd70d0507c4564e78513fa59d` |
| Python harness syntax check | Exit 0 | `da136ff947f7582c245a70ad16cab920184b621e1cb74f1d845bcbc73095fab9` |

This is a selected regression set, not a complete ordinary release test run.

## One separately approved synthetic smoke

One run completed at 2026-12-17 14:54:36 UTC, exit 0, with no retry. A clean-environment supervisor used isolated Python (`-IB`, with no inherited `PYTHONOPTIMIZE`) and a 70-second timeout. The harness owned the non-root ext-family temporary vault and all associated processes; it did not touch an existing store. See [the design and prerequisites](convergence-one-voter-typed-lab.md). The equivalent reviewed launch form, for a separately authorized disposable fixture only, is:

```sh
env -i HOME="$HOME" PATH=/usr/bin:/bin LC_ALL=C LANG=C \
  timeout --signal=TERM --kill-after=5s 70s \
  /usr/bin/python3 -IB tests/typed_one_voter_live.py \
    target/release/titan-typed-lab --approved-synthetic-unix-smoke
```

The native SQL setup created and seeded a mixed UUID/exact-decimal table. One synthetic UPDATE was acknowledged at index **4** after both native WAL sequences advanced. The harness then sent exactly one SIGKILL to the process it owned, observed the durable committed/applied frontier **4** in read-only verification, and reopened the same private slot using the same binary and a fresh owner-only socket. An endogenous one-voter election no-op advanced the reopened frontier to **5**. The mixed typed row matched exact expected values before and after the kill. The case covers process death **after** acknowledgement, not interruption during a commit. The archived time for this one acknowledgement is not a benchmark, throughput result, or latency distribution.

The evidence identities, captured output, and narrowed claim were checked independently. This was not an independent rerun or broader release approval.

## Unqualified paths and review blockers

- The read-only admission guard checks the actual Journal header and scoped log, the Engine selector, and the applied frontier bound. It does **not** yet validate every reachable Engine object or reconstruct and exactly compare the Engine's logical image with the Journal at that frontier before potentially mutating recovery. Unknown logical keys outside the checked selector namespace are not ruled out.
- The observed SELECT has no `ORDER BY` and does not spill. More general authorized reads can still use the ordinary sort path with ambient temporary storage. This evidence does not establish full spill containment or authorize broader reads.
- Do not point ordinary or older binaries at the lab slot. An earlier physical recovery path may touch files before rejecting incompatible logical data. There is no write-free older-reader or mixed-version claim. Malicious same-UID mutation and privileged local processes are outside the custody threat model.
- No multi-voter, peer, PgWire, ORM, production, schema migration, hardware power-loss, or crash-mid-commit behavior is qualified, and this result does not cover every accepted SQL operation.
