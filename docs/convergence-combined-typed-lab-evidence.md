# Combined offline typed SQL: qualification

**Private review.** This qualifies a limited in-process combination of native UUID and finite exact `NUMERIC(38,12)`. It does not enable serving those data types, PostgreSQL wire/driver/ORM compatibility, generated UUID defaults, new foreign-key behavior (including CASCADE), production migration or cutover. Ordinary TITAN retains its existing SQL dialect and bare f64 `NUMERIC`/`DECIMAL` behavior.

## Identity and release results

- Base `5b4bf4a1ef61514a93887a06670e369e253b8d22`.
- Qualified source commit `1906044587c4248e8b4cce6625b1c3a63006420c`; exact tree `860a37c59333def1a6540454f2e96bac6023889d`.
- Archived full-index source patch SHA-256 `49f777b12579a1b6cfd77603be3a7293a25d3e0fe8387394c04574e71077a645`.
- Decimal scalar unchanged from standalone core commit `6df7ab217182eb5f6786c1e42e5958f48b7a3730`, Git blob `b07f679d3d75c35900ab87013feb96fb10c7fa32`, SHA-256 `902ac08078e114779a9c9499d501e4600211e64bdcac377a796a19f4f5bd7eeb`.
- Tests ran against that exact staged source tree **before** its source commit was created. This separate evidence-only commit does not change compiled source or tests. Toolchain: `rustc 1.100.1`, `cargo 1.100.1`, Linux x86-64, release mode, locked/offline dependencies.

| Verification | Result | Archived raw log SHA-256 |
| --- | --- | --- |
| Ordinary full release | 258 passed, 0 failed, 11 ignored | `2d8f968815e07447663a4f318457cf57970cfee31d175580991a811a5f468554` |
| Ordinary targeted controls | 4 passed, 0 failed, 2 ignored | `2b042e74ca621e9781b1882850b639b13c4e6dec54f52ff75bba12d655c13523` |
| Lab release controls | 20 passed, 0 failed, 2 ignored | `a84f752adaefa727691f578cb1d0145064c202102b642a741e58c7751d33dbca` |
| Mixed store, lab producer | 1 passed, 0 failed | `8184f5b039c07b541ad54ed13acbdebe1d115a3cd1c6444649ef8e3b2e5b7d83` |
| Mixed store, ordinary refusal | 1 passed, 0 failed | `12f904a2374884fbd35765620bd0b1ba08eb46479d55828988b743a2c77567cf` |
| Decimal-only store, lab producer | 1 passed, 0 failed | `b7431f9e73d1dd0e441fbbd32bb5a0cebb235d7b089b5303b3f8040ddf9f06a4` |
| Decimal-only store, ordinary refusal | 1 passed, 0 failed | `fb411010e006c16238ba9e0ca733813f7b18d7ef74c3b94745f8a5c559b5c71e` |

Do not sum counts across overlapping invocations. The two handoff test cases are among the 11 ignored by the ordinary full release run and are the two ignored in the lab targeted run. Both were explicitly run in the correct order, once in each build. They created actual checkpoint stores/snapshots and verified the ordinary release build refused reopen/import; a rejected install left destination index and bytes unchanged. The other nine ordinary ignores were unchanged. The 20 lab passes were 5 mixed/CLI, 8 inherited UUID and 7 inherited decimal. Both inherited control files differ from their reviewed standalone copies only by the Cargo feature name.

- Mixed test snapshot SHA-256: `38faa9df2bc0519b370b5cb373181ac564429643827b77cbe745700ff3705c3b`.
- Decimal-only test snapshot SHA-256: `99773f0275a104a7f6cf5c7a83abba774c4e419b416f42f1f8680adfe76cd2c1`. For this fixture only, bytes matched the earlier standalone decimal snapshot; this is not a generic compatibility claim.
- The laboratory binary was executed with single-voter and three-voter command lines and refused before starting a node or opening a store. These are configuration negatives, **not** Raft tests. The mixed runtime tests prove the in-process storage and SQL path, including cold reopen, checkpoint, snapshot install into another lab store and full-image fallback counters. They do not prove physical power-loss safety.
- The proofs contain synthetic inputs only. Raw logs remain archived separately; the checksums here identify the originals, and fresh log text can vary. Independent review covered the exact tree and differential evidence; it did not rerun every Rust test.

See [the lab contract](convergence-combined-typed-lab.md#reproduce) for release and mixed-handoff commands. To replay the decimal-only handoff, set `TITAN_DECIMAL_TEST_HANDOFF` to a separate fresh disposable directory. First run `cargo test --release --locked --offline --features convergence-typed-sql-lab --test convergence_combined_decimal_control -- --ignored --exact cross_build_decimal_store_and_snapshot`; then rerun the same command without `--features convergence-typed-sql-lab`, using that same directory.

## Mixed UUID/integer oracle

The actual offline SQL interpreter matched **512/512** deterministic mixed queries against an independent Python UUID/scaled-integer oracle on 64 synthetic rows with seed `496283812`. These queries include compound SQL filters using UUID equality/range and exact decimal predicates, separately sorted UUID and decimal results, and arithmetic projections with **42** checked range rejections.

- Synthetic input JSONL SHA-256: `e3c5808440a98a9bb312860f0bb98774d0aac63409bcec278908bde5f21dcf4e`.
- Native output JSONL SHA-256: `b7c687f0c37465abee4d3c0920dc34bb77c8757ab718e5842d011aecf93abbc4`.

Build the existing in-process adapter, **not the server**:

```sh
cargo build --release --locked --offline --jobs 2 --features convergence-typed-sql-lab --example phase2_pg_sql
```

Save the following as a temporary Python 3 file and invoke it with the path to the release example executable as its only argument. With Cargo's default target directory, this is `target/release/examples/phase2_pg_sql`.

```python
"""Cross-check mixed UUID/decimal native SQL using Python UUID and scaled integers."""
import hashlib, json, random, subprocess, sys, uuid

MAX = 10**38 - 1
SCALE = 10**12
SEED = 496283812
rng = random.Random(SEED)

def canon(n):
    if n is None:
        return None
    w, f = divmod(abs(n), SCALE)
    return ('-' if n<0 else '')+f'{w}.{f:012d}'

def dec(n):
    return "NULL" if n is None else "DECIMAL('"+canon(n)+"')"

def u(v):
    return str(uuid.UUID(int=v))

def alt(v,i):
    raw=uuid.UUID(int=v).hex.upper()
    if i%3==0:
        return "'{"+raw+"}'"
    if i%3==1:
        return "'"+"-".join(raw[j:j+4] for j in range(0,32,4))+"'"
    return "'"+u(v)+"'"

def main():
    keys=[0,1,(1<<63)-1,1<<63,1<<64,1<<127,(1<<128)-1]
    while len(keys)<64:
        v=rng.getrandbits(128)
        if v not in keys:
            keys.append(v)
    data={}
    for i,k in enumerate(keys):
        q=[-MAX,MAX,None,1, -9007199254740993000000000001,9007199254740993000000000001][i] if i<6 else (
            None if i%9==0 else rng.randint(-MAX,MAX)
        )
        c=[-MAX,MAX,MAX,0,1,-1][i] if i<6 else rng.randint(-MAX,MAX)
        data[k]=(q,c,"m"+str(i))
    queries=[{"sql":"CREATE TABLE oracle (id UUID PRIMARY KEY, qty NUMERIC(38,12), credits NUMERIC(38,12) NOT NULL, memo TEXT)"}]
    for i,(k,(q,c,m)) in enumerate(data.items()):
        queries.append({"sql":f"INSERT INTO oracle VALUES ({alt(k,i)},{dec(q)},{dec(c)},'{m}')"})
    expected=[]
    for i in range(128):
        k=keys[i%64] if i%11 else 2
        k_lit=alt(k,i)
        threshold=rng.choice([-MAX,-1,0,1,MAX, rng.randint(-MAX,MAX)])
        test=data.get(k)
        cond=test is not None and test[0] is not None and test[0]>=threshold
        queries.append({"sql":f"SELECT id,qty,credits,memo FROM oracle WHERE id={k_lit} AND qty>={dec(threshold)}"})
        expected.append([[u(k),canon(test[0]),canon(test[1]),test[2]]] if cond else [])
        delta=rng.choice([-MAX,-1,1,MAX,rng.randint(-MAX,MAX)])
        queries.append({"sql":f"SELECT id,qty+{dec(delta)},credits-{dec(delta)} FROM oracle WHERE {k_lit}=id"})
        if test is None:
            expected.append([])
        else:
            q=None if test[0] is None else test[0]+delta
            c=test[1]-delta
            expected.append(None if (q is not None and abs(q)>MAX) or abs(c)>MAX else [[u(k),canon(q),canon(c)]])
        matching=[(key,q) for key,(q,_,_) in data.items() if key>=k and q is not None and q>=threshold]
        for sql_by, cells in (
            ("id",sorted(matching)),
            ("qty DESC,id",sorted(matching,key=lambda r:(-r[1],r[0]))),
        ):
            queries.append({"sql":f"SELECT id,qty FROM oracle WHERE id>={k_lit} AND qty>={dec(threshold)} ORDER BY {sql_by}"})
            expected.append([[u(key),canon(q)] for key,q in cells])
    inp=("\n".join(map(json.dumps,queries))+"\n").encode()
    r=subprocess.run([sys.argv[1]],input=inp,capture_output=True,check=True,timeout=60)
    actual=list(map(json.loads,r.stdout.splitlines()))
    assert len(actual)==len(queries)
    assert all("error" not in row for row in actual[:65])
    for i,(exp,got) in enumerate(zip(expected,actual[65:])):
        if exp is None:
            assert "outside the finite NUMERIC(38,12) lab range" in got.get("error",""),(i,queries[i+65],got)
        else:
            assert got.get("rows")==exp,(i,queries[i+65],exp,got)
    result=dict(seed=SEED,seeded_rows=len(data),sql_checks=len(expected),arithmetic_rejections=expected.count(None),
                sha256_input=hashlib.sha256(inp).hexdigest(),
                sha256_native=hashlib.sha256(r.stdout).hexdigest(),
                scope="Synthetic offline mixed predicates, UUID and numeric ordering, exact checked arithmetic")
    assert len(data)==64 and len(expected)==512 and expected.count(None)==42
    print(json.dumps(result,indent=2))

if __name__=="__main__":
    main()
```
