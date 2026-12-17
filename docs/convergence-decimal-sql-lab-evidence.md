# Offline exact decimal SQL: qualification

**Private review.** This is an offline Engine experiment, not a Bastion migration, network service, or PostgreSQL compatibility change. The normal TITAN build preserves bare `NUMERIC` and `DECIMAL` as legacy f64 types. The lab's explicit `DECIMAL(text)` constructor is not PostgreSQL syntax. No automatic casts, rounding, unbounded NUMERIC parity, PostgreSQL wire/ORM compatibility, or distributed/power-loss safety is claimed.

## Identity and results

- Base commit: `5b4bf4a1ef61514a93887a06670e369e253b8d22`.
- Qualified source: `6bd9d253a52ccaadaf2c3750ae6a094930582e4e`, tree `2b567c9306a13b7a05ca865e3446204024d7456e`.
- Original full-index source patch SHA-256: `851fe1dd3a5f904f9e8746a20beb8ef068f111d64a6baa0dfa6c850e82b43d9b`.
- The Rust scalar is byte-identical to standalone commit `6df7ab217182eb5f6786c1e42e5958f48b7a3730`, Git blob `b07f679d3d75c35900ab87013feb96fb10c7fa32`, SHA-256 `902ac08078e114779a9c9499d501e4600211e64bdcac377a796a19f4f5bd7eeb`.
- Authoritative runs used an exact staged source tree **before** the source commit was created. This separate evidence-only commit does not change compiled source or tests. Toolchain: `rustc 1.100.1`, `cargo 1.100.1`, Linux x86-64, release mode, locked/offline dependencies.

| Verification | Result | Archived raw log SHA-256 |
| --- | --- | --- |
| Ordinary full release suite | 256 passed, 0 failed, 10 ignored | `610b39c6bd27f0e7c84ff37069ccc6845ea3850cefe07086065b040f44c6d042` |
| Ordinary targeted suite | 2 passed, 0 failed, 1 ignored | `c29e2c929da95b16cc2acba87b7163e57f00180e4a2d7da15920dc48c5780487` |
| Lab targeted suite | 7 passed, 0 failed, 1 ignored | `0c7c5eba9c38f4eae8a4131c884df6913e266cd40704e1af147dcc8dcd32eef6` |
| Cross-build handoff: lab producer | 1 passed, 0 failed | `cd6a6589a6b5ac5b59ba98cd65f4165210989fe1399ba3106132ed34308925f6` |
| Cross-build handoff: ordinary consumer | 1 passed, 0 failed | `3f2614222a55f51338d592be37468672b308ab0ae30d04ceaa3c1f49c8827014` |

Do not sum counts across overlapping invocations. The two-build handoff is an intentional ignored test unless explicitly invoked first as producer and then as receiver. It used a real lab checkpoint store and snapshot. The ordinary build refused both; rejected snapshot install left the destination's applied index and snapshot bytes unchanged. The synthetic handoff snapshot SHA-256 was `99773f0275a104a7f6cf5c7a83abba774c4e419b416f42f1f8680adfe76cd2c1`. Reproduction commands are in [the lab contract](convergence-decimal-sql-lab.md#reproduce).

The earlier tree `d177e5aadb861670f908c8307d2345f830cdca0d` is superseded and not part of this branch. Review found its physical schema audit accepted a non-null exact decimal default even when the lab parser rejected that DDL. The qualified tree rejects it at schema validation. An actual checksum-valid but semantically invalid synthetic snapshot was rejected without replacing the destination; the same destination accepted the valid control. The ordinary legacy defaults test confirms its stored representation is unchanged. Earlier raw runs are retained privately, along with the authoritative traces. Hashes identify the archived originals; fresh logs can differ in timing and local path banners.

## Independent integer oracle

An actual offline SQL interpreter evaluated **3,685/3,685 matching results** for 737 synthetic operand pairs: 225 boundary pairs and 512 seeded random pairs. Each pair tested checked add, checked sub, less-than, equality and greater-or-equal. The comparison included **337 arithmetic range rejections**. A separate review rederived all 3,685 outcomes from the raw transcript. That is not a claim that the reviewer reran every Rust test.

- Synthetic input JSONL SHA-256: `6d498995f90db48c0ff72e30d117167e4680ed7c47e59b9e66112e5ddcf00996`.
- Native output JSONL SHA-256: `1fda0c838ff1fcaf406fabfa237de2b54eed173769d608f8b60ed0fb56b90198`.

Build the existing adapter at the qualified source commit. The `titan` server binary is **not** used:

```sh
cargo build --release --locked --offline --jobs 2 --features convergence-decimal-lab --example phase2_pg_sql
```

Save the following as a temporary Python 3 file and run it with the path to the freshly built release adapter as its only argument. With Cargo's default target directory, this is `target/release/examples/phase2_pg_sql`.

```python
import hashlib
import json
import random
import subprocess
import sys

MAX = 10**38 - 1
SCALE = 10**12
rng = random.Random(638120365)
edges = [
    -MAX, -MAX + 1, -2**127 + 2**126, -9007199254740993 * SCALE - 1,
    -SCALE - 1, -SCALE, -1, 0, 1, SCALE, SCALE + 1,
    9007199254740993 * SCALE + 1, 2**127 - 2**126, MAX - 1, MAX,
]
pairs = [(a, b) for a in edges for b in edges]
pairs += [(rng.randint(-MAX, MAX), rng.randint(-MAX, MAX)) for _ in range(512)]

def render(n):
    whole, fraction = divmod(abs(n), SCALE)
    return ("-" if n < 0 else "") + f"{whole}.{fraction:012d}"

def expr(n):
    return "DECIMAL('" + render(n) + "')"

queries = [
    {"sql": "CREATE TABLE oracle (id BIGINT PRIMARY KEY, n NUMERIC(38,12))"},
    {"sql": "INSERT INTO oracle VALUES (1,DECIMAL('0'))"},
]
expected = []
for a, b in pairs:
    for op, value in (("+", a + b), ("-", a - b)):
        queries.append({"sql": f"SELECT {expr(a)} {op} {expr(b)} FROM oracle WHERE id=1"})
        expected.append(None if abs(value) > MAX else [[render(value)]])
    for op, truth in (("<", a < b), ("=", a == b), (">=", a >= b)):
        queries.append({"sql": f"SELECT id FROM oracle WHERE {expr(a)} {op} {expr(b)} AND id=1"})
        expected.append([[1]] if truth else [])

requests = ("\n".join(map(json.dumps, queries)) + "\n").encode()
native = subprocess.run(
    [sys.argv[1]], input=requests, capture_output=True, check=True, timeout=60
).stdout
actual = list(map(json.loads, native.splitlines()))
assert len(actual) == len(queries)
assert all("error" not in result for result in actual[:2])
for i, (exp, got) in enumerate(zip(expected, actual[2:])):
    if exp is None:
        assert "outside the finite NUMERIC(38,12) lab range" in got.get("error", ""), (i, got)
    else:
        assert got["rows"] == exp, (i, exp, got)
assert len(pairs) == 737 and len(expected) == 3685 and expected.count(None) == 337
print(f"{len(expected)} exact SQL outcomes matched; {expected.count(None)} range rejections")
print("Input SHA-256:", hashlib.sha256(requests).hexdigest())
print("Native output SHA-256:", hashlib.sha256(native).hexdigest())
```
