"""Differential replay against a *separate* disposable PostgreSQL 16 oracle.
No daemon endpoint, passwords or TITAN cluster are used for SQL execution.
The Rust subprocess invokes titan::sql::run on a new in-memory Database.
All fixtures, statements, statuses and results are saved for independent review.
"""
import argparse
from collections import Counter
import datetime
import gzip
import hashlib
import json
import math
import os
from pathlib import Path
import random
import secrets
import statistics
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
PG, RUST = "postgres:16-alpine", "rust:1-bookworm"
TARGET = "titan-phase2-pg-target"
EXE = "/target/release/examples/phase2_pg_sql"


def docker(*args, stdin="", env=None, check=True, timeout=300):
    proc = subprocess.run(["docker", *args], input=stdin, encoding="utf-8",
                          capture_output=True, timeout=timeout, env=env)
    if check and proc.returncode:
        raise RuntimeError(f"docker {args[0]} failed: {proc.stderr[-1500:]}")
    return proc


def engine(requests):
    body = "".join(json.dumps(q) + "\n" for q in requests)
    replies = docker("run", "-i", "--rm", "--network", "none",
                     "--mount", f"type=volume,source={TARGET},target=/target,readonly",
                     RUST, EXE, stdin=body).stdout
    values = [json.loads(row) for row in replies.splitlines()]
    if len(values) != len(requests):
        raise RuntimeError("Missing or extra engine replies")
    return values


def oracle(cases):
    env = dict(os.environ, POSTGRES_PASSWORD=secrets.token_urlsafe(32))
    cid = docker("run", "-d", "--rm", "--network", "none", "--memory", "512m",
                 "--name", "titan-phase2-pg-" + secrets.token_hex(6),
                 "--tmpfs", "/var/lib/postgresql/data:rw,size=192m",
                 "-e", "POSTGRES_PASSWORD", "-e", "POSTGRES_INITDB_ARGS=--locale=C --encoding=UTF8",
                 PG, env=env).stdout.strip()
    if len(cid) != 64 or not all(c in "0123456789abcdef" for c in cid):
        raise RuntimeError("Unexpected container ID")
    try:
        for _ in range(40):
            if docker("exec", cid, "pg_isready", "-h", "127.0.0.1", "-U", "postgres",
                      check=False).returncode == 0:
                break
            time.sleep(.25)
        else:
            raise RuntimeError("PostgreSQL never ready")
        statements = ["SHOW server_version;"]
        for i, (_, sql, _) in enumerate(cases):
            if is_read(sql):
                sql = f"SELECT coalesce(json_agg(result), '[]'::json)::text FROM ({sql}) AS result"
            statements.append(sql + ";")
            statements.append(f"\\echo _case_ {i} :SQLSTATE :ROW_COUNT")
        p = docker("exec", "-i", cid, "psql", "-XAtq", "-v", "ON_ERROR_STOP=0",
                   "-U", "postgres", "-d", "postgres", stdin="\n".join(statements) + "\n")
        lines = p.stdout.splitlines()
        version = lines.pop(0)
        answers, acc = [], []
        for line in lines:
            if not line.startswith("_case_ "):
                acc.append(line)
                continue
            _, idx, status, count = line.split()
            if int(idx) != len(answers):
                raise RuntimeError("Oracle replies out of order")
            if status != "00000":
                answer = {"sqlstate": status}
            elif is_read(cases[int(idx)][1]):
                # Every projection uses unique names, order is the SQL target-list order.
                answer = {"rows": [list(obj.values()) for obj in json.loads("\n".join(acc))]}
            else:
                answer = {"affected": int(count)}
            answers.append(answer)
            acc.clear()
        if len(answers) != len(cases) or acc:
            raise RuntimeError(f"Oracle reply count mismatch: {p.stderr[-500:]}")
        return version, answers, p.stderr
    finally:
        docker("stop", "-t", "5", cid)


def is_read(sql):
    return sql.startswith(("SELECT ", "WITH "))


def corpus(seed, count):
    rng = random.Random(seed)
    choose, r = rng.choice, rng.randint
    def val(x):
        return "NULL" if r(1, 5) == 1 else str(x)
    rows = [f"({i},{val(r(-2, 9))},{val(r(-55, 55))},{val(choose(['true','false']))},"
            + val(choose(["'Bob'", "'a'", "'A'", "'O''Brian'", "''"])) + ")"
            for i in range(-33, 54)]
    yield "setup", "CREATE TABLE a (id BIGINT PRIMARY KEY, k BIGINT, n BIGINT, ok BOOLEAN, label TEXT)", None
    yield "setup", "CREATE TABLE b (id BIGINT PRIMARY KEY, tag TEXT UNIQUE)", None
    yield "setup", "INSERT INTO a VALUES " + ",".join(rows), None
    yield "setup", "INSERT INTO b VALUES " + ",".join(f"({i},'t{i}')" for i in range(7)), None
    # Invalid cases must fail on *both* systems with the specified class of error.
    # The boundary table uses BIGINT on PostgreSQL, not its 32-bit INTEGER.
    yield "setup", "CREATE TABLE bounds (id BIGINT PRIMARY KEY, n BIGINT)", None
    yield "setup", "INSERT INTO bounds VALUES (1,-9223372036854775807-1),(2,9223372036854775807)", None
    yield "boundary", "SELECT -9223372036854775808 AS v", None
    yield "boundary", "SELECT n % (-1) AS v FROM bounds ORDER BY id", None
    yield "overflow", "SELECT n / (-1) AS v FROM bounds WHERE id=1", "22003"
    yield "overflow", "SELECT n + 1 AS v FROM bounds WHERE id=2", "22003"
    yield "overflow", "UPDATE bounds SET n=n+1", "22003"
    yield "rollback", "SELECT * FROM bounds ORDER BY id", None
    yield "zero", "SELECT n / 0 AS v FROM bounds", "22012"
    yield "unique", "INSERT INTO b VALUES (20,'new'),(21,'t0')", "23505"
    yield "rollback", "SELECT * FROM b ORDER BY id", None
    yield "null_limit", "SELECT id FROM a ORDER BY id LIMIT NULL OFFSET NULL", None
    yield "ordinal", "SELECT k, COUNT(*) AS c FROM a GROUP BY 1 ORDER BY 1", None
    yield "group_alias", "SELECT k AS kk, COUNT(*) AS c FROM a GROUP BY kk ORDER BY 1", None
    yield "distinct", "SELECT DISTINCT k FROM a ORDER BY id", "42P10"
    yield "scalar_multiple", "SELECT (SELECT id FROM b) AS v", "21000"
    yield "nulls", "SELECT NULL IN (SELECT id FROM b WHERE id<0) AS v", None
    yield "limit", "SELECT id FROM a ORDER BY id LIMIT -1", "2201W"
    yield "precedence", "SELECT 1=2 IN (2,3) AS v", "42883"
    yield "sum_wide", "SELECT SUM(n) AS v FROM bounds", None
    yield "wide_avg", "SELECT AVG(n) AS v FROM bounds", None
    for _ in range(count):
        family = rng.randrange(17)
        x, y = r(-42, 60), r(-42, 60)
        op, order = choose(["<","<=",">",">=","=","<>"]), choose(["ASC", "DESC"])
        k, m, n = r(-3, 10), r(1, 7), r(1, 25)
        limit = f"LIMIT {r(0, 20)} OFFSET {r(0, 8)}"
        logic = choose(["AND", "OR"])
        join = choose(["JOIN","LEFT JOIN"])
        name, sql = [
            ("range", f"SELECT id,n FROM a WHERE id {op} {x} AND {y} {op} id ORDER BY id {order} {limit}"),
            ("nullable", f"SELECT id,k,n,ok FROM a WHERE NOT (k {op} {k} {logic} ok) OR n IS NULL ORDER BY n {order},id {limit}"),
            ("membership", f"SELECT id,k IN ({k},NULL,{m}) AS v FROM a WHERE k NOT IN (SELECT id FROM b WHERE id {op} {m}) ORDER BY id {order} {limit}"),
            ("arith", f"SELECT id,n*{m}+({y}) AS a1,n%{m} AS a2,n/{n} AS a3 FROM a WHERE id {op} {x} ORDER BY id {order} {limit}"),
            ("aggregate", f"SELECT k,COUNT(*) AS c,COUNT(n) AS z,SUM(n) AS s,MIN(n) AS lo,MAX(n) AS hi,AVG(n) AS av FROM a WHERE id {op} {x} GROUP BY k HAVING COUNT(*)>={m} ORDER BY c {order},k"),
            ("join", f"SELECT a.id,b.tag FROM a {join} b ON a.k=b.id WHERE a.n {op} {x} OR b.tag IS NULL ORDER BY b.tag {order},a.id {limit}"),
            ("cte", f"WITH z AS (SELECT id,k FROM a WHERE n {op} {y}) SELECT z.id,b.tag FROM z {join} b ON b.id=z.k ORDER BY z.id {order} {limit}"),
            ("subquery", f"SELECT id FROM a WHERE n {op} (SELECT MAX(n) FROM a WHERE id<{y}) ORDER BY id {order} {limit}"),
            ("distinct", f"SELECT DISTINCT label,k FROM a WHERE id {op} {y} ORDER BY label {order},k {limit}"),
            ("three_join", f"SELECT a.id,b.tag,c.id AS cid FROM a JOIN b ON b.id=a.k JOIN a c ON c.k=b.id WHERE c.id {op} {x} AND a.id>{y} ORDER BY a.id {order},c.id {limit}"),
            ("join_group", f"SELECT b.id,COUNT(a.id) AS ct,SUM(a.n) AS s FROM b LEFT JOIN a ON a.k=b.id AND a.n {op} {y} GROUP BY b.id ORDER BY b.id {order}"),
            ("update", f"UPDATE a SET n=n+({k}),ok=NOT ok WHERE id {op} {x} AND k={m}"),
            ("not_null", f"SELECT id,ok,NOT ok AS neg,k IS NULL AS unknown_k FROM a WHERE ok {logic} n IS NOT NULL ORDER BY ok {order},id {limit}"),
            ("seek", f"SELECT * FROM a WHERE {x}=id"),
            ("pk_order", f"SELECT id,n FROM a WHERE k {op} {k} ORDER BY id {order} {limit}"),
            ("group_expr", f"SELECT n%{m} AS g, SUM(id) AS s FROM a WHERE id {op} {y} GROUP BY n%{m} ORDER BY g {order}"),
            ("nullable_join", f"SELECT a.id,c.id AS cid FROM a {join} a c ON a.k=c.k WHERE a.id {op} {x} ORDER BY a.id {order},c.id {limit}"),
        ][family]
        yield name, sql, None
        if name == "update":
            yield "update_check", "SELECT * FROM a ORDER BY id", None


def equivalent(a, b):
    if isinstance(a, list) and isinstance(b, list):
        return len(a) == len(b) and all(equivalent(x,y) for x,y in zip(a,b))
    # AVG is float64 on TITAN and decimal on PostgreSQL; integral outputs compare exactly.
    if type(a) is float and type(b) is float:
        return math.isclose(a,b,abs_tol=1e-12,rel_tol=1e-12)
    return type(a) is type(b) and a == b


def compare(case, got, ref):
    _, sql, state = case
    if ref.get("sqlstate") != state:
        return False
    if state:
        fragments = {"22003":"overflow","22012":"division by zero","23505":"unique",
                     "42P10":"distinct","21000":"multiple rows","2201W":"nonnegative",
                     "42883":"incompatible comparison"}
        return fragments[state] in got.get("error","").lower()
    if is_read(sql):
        return equivalent(got.get("rows"), ref["rows"])
    return got.get("affected") == ref["affected"]


def profile():
    size = 100000
    queries = [{"sql":"CREATE TABLE bench (id BIGINT PRIMARY KEY,n BIGINT)"}]
    for base in range(0,size,1000):
        rows = ",".join(f"({i},{i*37-13})" for i in range(base,base+1000))
        queries.append({"sql":"INSERT INTO bench VALUES "+rows})
    checks = [
        ("pk", "SELECT id,n FROM bench WHERE id=34567", [34567]),
        ("reversed_pk", "SELECT id,n FROM bench WHERE 34567=id", [34567]),
        ("bounded", "SELECT id,n FROM bench WHERE id>=50000 AND id<50017 ORDER BY id", list(range(50000,50017))),
        ("desc_limit", "SELECT id,n FROM bench WHERE id>1234 ORDER BY id DESC LIMIT 10 OFFSET 4", list(range(size-5,size-15,-1))),
        ("pk_limit", "SELECT id,n FROM bench ORDER BY id LIMIT 10", list(range(10))),
    ]
    for _, sql, _ in checks:
        queries.append({"sql":sql, "repeat":32})
    values = engine(queries)
    if any("error" in row for row in values):
        raise RuntimeError(next(row["error"] for row in values if "error" in row))
    stats = {}
    for (name, sql, ids), reply in zip(checks, values[-len(checks):]):
        if reply["rows"] != [[i,i*37-13] for i in ids]:
            raise RuntimeError("Bad profile results " + sql)
        ns = reply["samples_ns"][1:]
        stats[name] = dict(sql=sql, plan=reply["plan"], median_us=statistics.median(ns)/1000,
                           p95_us=sorted(ns)[math.ceil(.95*len(ns))-1]/1000, raw_ns=ns)
    return dict(records=size, method="SQL library only, release mode, first run discarded; no replication, storage or network",
                cases=stats)


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--seed",type=int,default=6312026)
    parser.add_argument("--count",type=int,default=5000)
    parser.add_argument("--tag",default="replay",choices=["baseline","fixed","replay","extra"])
    args = parser.parse_args()
    base = ROOT / "evidence"
    base.mkdir(exist_ok=True)
    name = "phase2-pg-" + args.tag
    # Fresh build every time from the read-only project tree; no edits to user volumes.
    docker("run","--rm","--network","none","--mount",f"type=bind,source={ROOT},target=/work,readonly",
           "--mount","type=volume,source=titan-local-cargo-registry,target=/usr/local/cargo/registry",
           "--mount",f"type=volume,source={TARGET},target=/target","-w","/work","-e","CARGO_TARGET_DIR=/target",
           RUST,"cargo","build","--offline","--locked","--release","--example","phase2_pg_sql")
    sources = [ROOT / file for file in ("src/sql.rs","examples/phase2_pg_sql.rs","Cargo.lock","tools/phase2_pg_diff.py")]
    sources += sorted((ROOT / "src/sql").glob("*.rs"))
    hashes = {p.relative_to(ROOT).as_posix():sha(p) for p in sources}
    cases = list(corpus(args.seed, args.count))
    version, refs, stderr = oracle(cases)
    values = engine([dict(sql=s) for _,s,_ in cases])
    bad, counts = [], Counter()
    trace = base / (name + ".jsonl.gz")
    with gzip.open(trace,"wt", encoding="utf-8") as file:
        for i, (case, got, ref) in enumerate(zip(cases, values, refs)):
            ok = compare(case, got, ref)
            item = dict(i=i, kind=case[0], sql=case[1], expected_state=case[2], pg=ref, titan=got, match=ok)
            counts[case[0]] += 1
            if not ok:
                bad.append(item)
            file.write(json.dumps(item, separators=(",",":"))+"\n")
    stats = profile()
    data = dict(seed=args.seed, random_cases=args.count, statements=len(cases), families=dict(counts),
                exact_shared_grammar="ordered results, checked counts, SQLSTATE classes mapped to separate TITAN errors; float/float only tolerance 1e-12",
                oracle=version, pg_image=docker("image","inspect","--format","{{.Id}}",PG).stdout.strip(),
                rust_image=docker("image","inspect","--format","{{.Id}}",RUST).stdout.strip(), pg_stderr=stderr,
                date_utc=datetime.datetime.now(datetime.timezone.utc).isoformat(), trace=trace.name,
                sha256=sha(trace), source_sha256=hashes, python=sys.version, profile=stats,
                mismatches=len(bad), first_failures=bad[:12])
    (base / (name+".json")).write_text(json.dumps(data,indent=2),encoding="utf-8")
    print(f"{len(cases)} statements incl. {args.count} seeded cases vs PostgreSQL {version}; {len(bad)} mismatches")
    print("local SQL median us", {k:v["median_us"] for k,v in stats["cases"].items()})
    for item in bad[:12]:
        print(json.dumps(item)[:550])
    return int(bool(bad))


if __name__ == "__main__":
    raise SystemExit(main())
