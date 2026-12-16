"""Run: python3 scale_differential.py [SQL adapter] [optional inherited SQL adapter].
The comparison backend (DuckDB 1.4.4) only receives the same SQL as an oracle.
"""
import collections, hashlib, json, os, random, subprocess, sys
from pathlib import Path
import duckdb
assert sys.flags.optimize == 0, "asserts must be enabled"
seed=917483
rng=random.Random(seed)
paths=sys.argv[1:] or ["target/release/examples/phase2_pg_sql"]
oracle=duckdb.connect(":memory:")
oracle.execute("SET threads=1")
procs=[subprocess.Popen([p], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) for p in paths]
counts=collections.Counter()
errors=[]
digest=hashlib.sha256()
def request(sql,kind="read",overflow=False,streaming=None):
    got=[]
    for p in procs:
        print(json.dumps({"sql":sql,"repeat":2 if kind in ("read","plan") else 1}), file=p.stdin, flush=True)
        a=json.loads(p.stdout.readline())
        a.pop("samples_ns",None)
        plan=a.pop("plan",[])
        if len(got)==0:
            ops=[o["operator"] for o in plan]
            if streaming is not None:
                assert ("Streaming Aggregate" in ops)==streaming,(sql,plan)
            if "Streaming Aggregate" in ops:
                counts["streamed_"+kind]+=1
                if kind=="plan":
                    assert all(o["actual_rows"] is None and o["elapsed_us"] is None for o in plan),plan
                elif kind=="read":
                    op=plan[ops.index("Streaming Aggregate")]
                    assert op["actual_rows"]==1,plan
                    if " FROM ledger" in sql and len(plan)==2:
                        assert plan[1]["operator"]=="Sequential Scan" and plan[1]["actual_rows"]==size,plan
        got.append(a)
    if len(got)>1 and got[0]!=got[1]:
        errors.append(["inherited",sql[:300],got[0],got[1]])
    a=got[0]
    if kind=="plan":
        assert "error" not in a,a
    elif kind=="bad":
        assert "error" in a,a
    else:
        expected=[list(row) for row in oracle.execute(sql).fetchall()]
        if kind=="read":
            if overflow:
                assert a=={"error":"integer overflow"},(sql,a)
                assert any(abs(v)>2**63-1 and v!=-(2**63) for v in expected[0]),expected
                counts["i64_overflow"]+=1
            elif a.get("rows")!=expected:
                errors.append(["oracle",sql[:300],a,expected])
        elif "error" in a:
            raise RuntimeError([sql[:250],a])
    digest.update((sql+json.dumps(a,sort_keys=True)).encode())
    counts[kind]+=1
    return a
run=lambda q:request(q,"write")
run("CREATE TABLE ledger (id INTEGER PRIMARY KEY, bucket INTEGER, amount INTEGER, notes TEXT)")
base="SELECT COUNT(*), SUM(amount) FROM ledger"
variety=[
    base,
    "SELECT COUNT(*),COUNT(amount),COUNT(notes),SUM(amount),SUM(amount),SUM(bucket),SUM(id),COUNT(id) FROM ledger",
    "SELECT COUNT(*) AS n, SUM(t.amount) AS s, COUNT(t.amount) AS n2 FROM ledger AS t",
    "SELECT SUM(t.amount) AS a, SUM(t.id) AS a, COUNT(*) AS a FROM ledger t",
    "SELECT SUM(amount), COUNT(*) FROM ledger LIMIT 0",
    "SELECT COUNT(*), SUM(amount) FROM ledger LIMIT 1 OFFSET 1",
    "SELECT COUNT(amount), SUM(amount) FROM ledger HAVING COUNT(*) > 0",
    "SELECT SUM(amount) AS s, COUNT(*) AS n FROM ledger ORDER BY n",
    "SELECT COUNT(1), COUNT(NULL), SUM(amount+1) FROM ledger",
    "SELECT COUNT(*),SUM(amount),AVG(bucket),MIN(amount),MAX(amount) FROM ledger",
    "SELECT COUNT(*), SUM(amount) FROM ledger WHERE id > 3 AND id <= 620",
    "SELECT COUNT(*), SUM(amount) FROM (SELECT * FROM ledger) x",
    "WITH ledger AS (SELECT * FROM ledger WHERE id < 5) SELECT COUNT(*), SUM(amount) FROM ledger",
    "SELECT COUNT(*), SUM(x.amount) FROM ledger x INNER JOIN ledger y ON x.id=y.id",
    "SELECT COUNT(*), SUM(amount) FROM ledger GROUP BY bucket ORDER BY bucket",
    "SELECT DISTINCT COUNT(*), SUM(amount) FROM ledger",
    "SELECT COUNT(*), SUM(amount) FROM ledger WHERE amount IS NULL",
    "SELECT COUNT(*),SUM(amount) FROM ledger WHERE bucket=1",
]
for size in [0,1,16,31,128,372,373,1000,4096,8191,8192,8193,16384]:
    if size:
        def make(i):
            b=i%13
            a="NULL" if i%7==0 else (i*17%173)-86
            n="NULL" if i%3==0 else "'x'"
            return f"({i},{b},{a},{n})"
        for start in range(before,size,500):
            run("INSERT INTO ledger VALUES "+",".join(make(i) for i in range(start,min(size,start+500))))
    before=size
    request("EXPLAIN "+base,"plan",streaming=True)
    for ix,q in enumerate(variety):
        request(q,streaming=ix<4)
    for _ in range(22):
        fields=[rng.choice(["COUNT(*)","COUNT(t.amount)","COUNT(t.notes)","SUM(t.id)","COUNT(t.bucket)","SUM(t.amount)","SUM(t.bucket)"])+f" AS c{i}" for i in range(rng.randint(2,8))]
        request("SELECT "+", ".join(fields)+" FROM ledger AS t",streaming=True)
    for f in ["COUNT(*)","SUM(amount)","COUNT(notes)"]:
        request("SELECT "+f+" FROM ledger",streaming=f=="COUNT(notes)" or size>372)

for sign in [1,-1]:
    name="bounds"+("pos" if sign>0 else "neg")
    run("CREATE TABLE "+name+" (id INTEGER PRIMARY KEY, amount BIGINT)")
    run(f"INSERT INTO {name} VALUES (1,{sign*9223372036854775807}),(2,{sign*2})")
    q="SELECT COUNT(*),SUM(amount),SUM(id),COUNT(amount) FROM "+name
    request(q,overflow=True)
    run(f"INSERT INTO {name} VALUES (3,{-sign*2})")
    request(q)
    run(f"INSERT INTO {name} VALUES (4,{-sign*9223372036854775807})")
    request(q)
for bad in ["COUNT(*),SUM(missing)","COUNT(*),SUM(amount),bucket","COUNT(*),SUM(bad.amount)","COUNT(*), SUM(COUNT(*))",",".join(["COUNT(*)"]*513)]:
    request("SELECT "+bad+" FROM ledger","bad")
request("SELECT "+",".join(["COUNT(*)","SUM(amount)"]*256)+" FROM ledger")
run("CREATE TABLE amounts (id INTEGER PRIMARY KEY, x REAL)")
run("INSERT INTO amounts VALUES (1,0.5),(2,-2.25),(3,NULL)")
request("SELECT COUNT(*),COUNT(x),SUM(x) FROM amounts",streaming=False)
for p in procs:
    p.stdin.close()
    assert p.wait(timeout=20)==0
report={"duckdb":duckdb.__version__,"seed":seed,"inherited_adapter":len(paths)>1,"counts":dict(counts),"sql_and_results_sha256":digest.hexdigest(),"errors":len(errors),"sample_errors":errors[:3]}
print(json.dumps(report,indent=2))
if errors: sys.exit(1)

