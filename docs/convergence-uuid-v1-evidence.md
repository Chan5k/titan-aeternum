# Offline UUID v1: qualification and reproduction

**For private review only.** This does not qualify a Bastion migration, native cluster serving, PostgreSQL wire compatibility, mixed-version deployment, generated UUID defaults, or exact `NUMERIC`/`DECIMAL`.

## What was qualified

- Base commit: `5b4bf4a1ef61514a93887a06670e369e253b8d22`.
- Qualified source commit: `b9afe1f2537f2769a4c81c1b9e2af5b494140f4e`; tree: `3cb88bff740f9b2a5201ca42b35cb190e9282bb7`.
- The authoritative tests ran against that exact staged source tree **before** the source commit was created. This separate evidence-only commit does not change compiled source or tests. The archived full-index patch for the source tree is SHA-256 `a3d766327a4552bfc076c0f5338d640dc07f28538ed9b19fd6754bf287959c3e`.
- Toolchain: `rustc 1.100.1`, `cargo 1.100.1`, Linux x86-64. Cargo used the checked-in lockfile, release mode, offline dependencies and up to two build workers.

| Check | Result | Archived raw result SHA-256 |
| --- | --- | --- |
| Ordinary full release suite | 256 passed, 0 failed, 10 ignored | `b6b7ed3468e8f45f99174ae982484ec148413aba05a7fd953e9e6924ec4ac2a8` |
| Lab-only targeted suite | 9 passed, 0 failed, 1 ignored | `8cf09113e945b763fc99e3823a4bda0869e09324a82b79d17b5f9c18f7ee9f69` |
| Two-build fixture: lab producer | 1 passed, 0 failed | `e941e696cd40a07da8c02e42f820b2c268ee878aff19490fd2a56b2d49183154` |
| Two-build fixture: ordinary consumer | 1 passed, 0 failed | `199a0489557c47766a00e5edfff2184eaf72021007430a153405731b7d005af8` |
| Synthetic PostgreSQL 16.15 comparator | 28/28 agreed (13 valid, 15 invalid); all canonical strings and sort positions agreed | `286484ffa3dafcf0ec2c7c282bb60fdede6d5e090e6bdd043c0a049d8668d5bd` (PostgreSQL), `41c0114aa47c0d41c2e5a0cb8e49850c5e5be1ef351b7ff432d745320bd7e050` (TITAN) |

Do not sum counts across overlapping invocations. The two-build test is intentionally ignored by both ordinary and lab default runs and was invoked separately in each build. It checks the ordinary release build refuses an actual lab store and snapshot without changing the destination's logical state/index. The lab tests also check that the compiled binary refuses single- and multi-voter launch forms before storage access, and that UUID writes use the full-image fallback (not a point-edit payload). The PostgreSQL comparator uses independent parser/order output from a disposable Unix-socket-only container, not the PostgreSQL wire gateway. Neither an Engine reopen nor a comparator establishes Raft recovery or hardware power-loss safety.

Raw evidence, an earlier rejected fixture run (attempted incremental migration before the first committed image), and an earlier rerun with a Windows/WSL Git alternate-path verification error are retained privately. The fixture was corrected and the authoritative suite rechecked with strict Git exit handling. The earlier unguarded draft was superseded after review identified a mixed-binary replay risk; it is **not** part of this branch. Logs may include local paths and timing, so the hashes identify the archived originals rather than promising byte-identical fresh logs.

## Reproduce the release checks

In a disposable checkout of the source commit, with Rust dependencies already cached:

```sh
git rev-parse HEAD^{tree}
cargo test --release --locked --offline --jobs 2 -- --test-threads=2
cargo test --release --locked --offline --jobs 2 --features convergence-uuid-lab \
  --test convergence_uuid --test convergence_uuid_boundary -- --test-threads=2

export TITAN_UUID_TEST_HANDOFF="$(mktemp -d)"
cargo test --release --locked --offline --jobs 2 --features convergence-uuid-lab \
  --test convergence_uuid_boundary -- --ignored --exact cross_build_actual_store_and_snapshot
cargo test --release --locked --offline --jobs 2 --test convergence_uuid_boundary \
  -- --ignored --exact cross_build_actual_store_and_snapshot
sha256sum "$TITAN_UUID_TEST_HANDOFF/snapshot.bin"
unset TITAN_UUID_TEST_HANDOFF
```

The measured tree above should match the first command. Both build invocations must use the **same new disposable directory**, in order. Never point either build at application data. The observed synthetic snapshot SHA-256 was `aac4e047c15cf998b260eb08167038b762a40b6232d25a314c4c7f6fe8eaf2e8`.

## Reproduce the synthetic comparator

Use an already-present PostgreSQL 16.15 image. The measured local image ID was `sha256:75f5a96988cdf694a215073c3e9c001b706b371e2f94df3967f2efdec2787f6b`. Do not attach application stores or expose any ports. Build the offline SQL example with:

```sh
cargo build --release --locked --offline --jobs 2 --features convergence-uuid-lab --example phase2_pg_sql
```

Run the following using Python 3 on a machine that can run Docker and the compiled example. The example path below assumes Cargo's default target directory. Set `TITAN_SQL_ADAPTER` to the release example executable if your toolchain uses another directory. Set `PG16_IMAGE` if you have a different local PostgreSQL 16.15 image.

```python
import json
import os
import subprocess

flat = "0123456789abcdef0123456789abcdef"
canon = "01234567-89ab-cdef-0123-456789abcdef"
cases = [
    canon, canon.upper(), flat, flat.upper(), "{" + flat.upper() + "}",
    "{" + canon + "}", "-".join(flat[i:i + 4] for i in range(0, 32, 4)),
    "00000000-0000-0000-0000-000000000000", "80000000-0000-0000-0000-000000000000",
    "ffffffff-ffff-ffff-ffff-ffffffffffff", "7fffffff-ffff-ffff-ffff-ffffffffffff",
    "00000000-0000-0000-0000-000000000001", "0000-0000000000000000000000000000",
    "", "z" * 32, flat[:-1], flat + "0", "{" + flat, flat + "}", canon + "-",
    "--" + canon, " " + canon, canon + " ", canon.replace("-", "--"),
    "{" + flat + "}x", flat[:2] + "-" + flat[2:], "[10]", "x'y",
]

def quote(s):
    return "'" + s.replace("'", "''") + "'"

def run(args, data):
    return subprocess.run(
        args, input=data, text=True, capture_output=True, check=True, timeout=150
    ).stdout

sql = "WITH inp(id,raw) AS (VALUES " + ", ".join(
    f"({i},{quote(value)})" for i, value in enumerate(cases)
) + """), checked AS (
    SELECT id, CASE WHEN pg_input_is_valid(raw, 'uuid') THEN raw::uuid END AS u FROM inp
)
SELECT json_build_object(
    'version', current_setting('server_version'),
    'canonical', (SELECT json_agg(u::text ORDER BY id) FROM checked),
    'sort', (SELECT json_agg(id ORDER BY u,id) FROM checked WHERE u IS NOT NULL)
);"""

shell = """set -eu
export LC_ALL=C
d=$(mktemp -d /tmp/uuidpg.XXXXXXXX)
initdb -D "$d" -A trust --no-locale >/dev/null
pg_ctl -D "$d" -l /tmp/uuid-postgres.log -o "-k /tmp -c listen_addresses=" -w start >/dev/null
trap 'pg_ctl -D "$d" -m fast -w stop >/dev/null' EXIT
psql -X -v ON_ERROR_STOP=1 -h /tmp -U postgres -d postgres -Atq <<'CATALOG'
""" + sql + "\nCATALOG\n"
image = os.environ.get(
    "PG16_IMAGE", "sha256:75f5a96988cdf694a215073c3e9c001b706b371e2f94df3967f2efdec2787f6b"
)
pg = json.loads(run([
    "docker", "run", "--rm", "-i", "--network", "none", "--pull", "never",
    "--read-only", "--user", "postgres", "--tmpfs", "/tmp:rw,nosuid,nodev,size=160m",
    "--entrypoint", "sh", image, "-s",
], shell))
assert pg["version"].split()[0] == "16.15", pg["version"]
queries = ["create table items (id bigint primary key, u uuid)"]
queries += [f"insert into items values ({i},{quote(value)})" for i, value in enumerate(cases)]
queries += ["select id,u from items order by id", "select id from items order by u,id"]
adapter = os.environ.get("TITAN_SQL_ADAPTER", "target/release/examples/phase2_pg_sql")
native = list(map(json.loads, run([adapter], "\n".join(
    json.dumps({"sql": q}) for q in queries
) + "\n").splitlines()))
assert len(native) == len(queries)
assert "error" not in native[0]
assert len(pg["canonical"]) == len(cases)
for i, canonical in enumerate(pg["canonical"]):
    assert ("error" not in native[i + 1]) == (canonical is not None), (i, cases[i])
accepted = [[i, value] for i, value in enumerate(pg["canonical"]) if value is not None]
assert len(accepted) == 13
assert native[-2]["rows"] == accepted
assert [row[0] for row in native[-1]["rows"]] == pg["sort"]
print("28 cases matched, including canonical UUIDs and unsigned byte ordering")
```
