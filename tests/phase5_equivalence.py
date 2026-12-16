#!/usr/bin/env python3
"""Phase V: finite SQL transformation checks against TITAN, Python and SQLite.

Run from repository root with Python >= 3.10. No database or network service.
The only SQL sent to the local TITAN adapter is generated in this file.
"""
from __future__ import annotations

import argparse
import collections
import hashlib
import itertools
import json
import os
import pathlib
import platform
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import contextmanager

ROOT = pathlib.Path(__file__).resolve().parents[1]
I64_MIN, I64_MAX = -(1 << 63), (1 << 63) - 1
INT_DOMAIN = (None, -1, 0, 1, I64_MIN, I64_MAX, -(1 << 53), (1 << 53) + 1)
KEY_DOMAIN = (None, 0, 1, 2)
PAYLOADS = ("absent", None, -1, 1)
PROBES = ("Primary Key Index Probe", "Unique Index Probe")
NEGATIVES = {
    "count-null", "distinct-projection", "drop-unmatched", "push-through-left",
    "null-as-equal", "excluded-middle", "move-division", "overflow-before-cancellation",
    "duplicate-semijoin", "float-reassociation",
}


def encoded(v):
    """JSON serialization deliberately distinguishes true, 1, 1.0 and null."""
    return json.dumps(v, separators=(",", ":"), sort_keys=True, allow_nan=False)


def relation(names, rows):
    # This harness checks unordered multisets, not unspecified encounter order.
    return {"columns": list(names), "rows": sorted(map(list, rows), key=encoded)}


def digest(path):
    return hashlib.sha256(path.read_bytes().replace(b"\r\n", b"\n")).hexdigest()


def vectors(domain, width):
    for n in range(width + 1):
        yield from itertools.product(domain, repeat=n)


def literal(v):
    if v is None:
        return "NULL"
    if isinstance(v, str):
        return "'" + v.replace("'", "''") + "'"
    return str(v)


def insert(table, rows):
    values = ["(" + ",".join(map(literal, row)) + ")" for row in rows]
    return [] if not values else [f"INSERT INTO {table} VALUES " + ",".join(values)]


def eq(a, b):
    return None if a is None or b is None else a == b


def not3(x):
    return None if x is None else not x


def or3(x, y):
    if x is True or y is True:
        return True
    return None if x is None or y is None else False


def and3(x, y):
    return not3(or3(not3(x), not3(y)))


def join_oracle(lhs, rhs, outer, by_ticket=False):
    """Bag join by nested enumeration, independent of physical key encoding."""
    rows = []
    for _, key, ticket in lhs:
        matches = [(key, val, rid) for rid, token, val in rhs
                   if (eq(ticket, token) if by_ticket else eq(key, rid)) is True]
        rows.extend(matches or ([(key, None, None)] if outer else []))
    return rows


def folds(values):
    nn = [x for x in values if x is not None]
    total = sum(nn) if nn else None  # arbitrary precision until SQL result conversion
    if nn and not I64_MIN <= total <= I64_MAX:
        return {"error": "integer overflow"}
    return relation(["n", "present", "total", "again"],
                    [[len(values), len(nn), total, total]])


def normalize(result):
    if "error" in result:
        return {"error": result["error"]}
    return relation(result["columns"], result["rows"])


class Titan:
    def __init__(self, process):
        self.p = process
        self.requests = 0

    def send(self, sql, read=False):
        # The existing adapter omits observed plans unless repeat>1.
        # Repeat only read-only SELECT/EXPLAIN. Compare the returned result once.
        self.p.stdin.write(encoded({"sql": sql, "repeat": 2 if read else 1}) + "\n")
        self.p.stdin.flush()
        self.requests += 1
        line = self.p.stdout.readline()
        if not line:
            raise RuntimeError(f"TITAN closed the adapter while executing: {sql}")
        return json.loads(line)


@contextmanager
def adapter(path):
    with subprocess.Popen([str(path)], text=True, encoding="utf-8", stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE, bufsize=1) as proc:
        try:
            yield Titan(proc)
        finally:
            proc.stdin.close()  # EOF triggers Database::check in phase2_pg_sql
            try:
                status = proc.wait(timeout=20)
            except subprocess.TimeoutExpired:
                proc.kill()
                raise
            if status:
                raise RuntimeError(f"TITAN adapter exited with status {status}")


class Suite:
    def __init__(self, engine):
        self.engine = engine
        self.db = sqlite3.connect(":memory:")
        self.cases = self.pairs = self.checks = self.sqlite_checks = 0
        self.errors = collections.Counter()
        self.plans = collections.Counter()
        self.rules = collections.Counter()
        self.digest = hashlib.sha256()
        self.failures = []
        self.failure_count = 0
        self.controls = {}
        self.current = {}
        self.audit = {}
        self.schema = []
        self.fixed = []

    def sql(self, stmt):
        result = self.engine.send(stmt)
        if "error" in result:
            raise RuntimeError(f"fixture failed: {stmt}: {result}")
        self.db.execute(stmt)

    def tables(self, *ddl):
        self.schema = list(ddl)
        self.fixed = []
        for stmt in ddl:
            self.sql(stmt)

    def fixture(self, label, table, rows, fixed=None, raw=None):
        if fixed is not None:
            self.fixed = fixed
            for stmt in fixed:
                self.sql(stmt)
        data = insert(table, rows) if raw is None else [raw]
        self.sql("DELETE FROM " + table)
        for stmt in data:
            self.sql(stmt)
        self.cases += 1
        self.current = {"case": self.cases, "label": label,
                        "setup": self.schema + self.fixed + data}
        self.digest.update((encoded(self.current) + "\n").encode())

    def fail(self, why, **details):
        self.failure_count += 1
        if len(self.failures) < 12:
            self.failures.append({**self.current, "reason": why, **details})

    def test(self, rule, candidate, baseline, expected, *, plans=((), ()), sqlite=True,
             forbid=((), ()), hits=None):
        """Two TITAN physical or syntactic alternatives vs an independent result.

        When enabled, SQLite executes both texts too. Errors outside SQLite's
        semantics, such as final-only overflow, use the Python oracle only.
        """
        self.pairs += 1
        self.rules[rule] += 1
        results = []
        for i, sql in enumerate((candidate, baseline)):
            res = self.engine.send(sql, read=True)
            out = normalize(res)
            results.append(out)
            self.checks += 1
            if encoded(out) != encoded(expected):
                self.fail("TITAN != oracle", rule=rule, sql=sql, expected=expected, actual=out)
            if "error" in out:
                if "error" in expected and encoded(out) == encoded(expected):
                    self.errors[out["error"]] += 1
            else:
                plan = res["plan"]
                ops = [n["operator"] for n in plan]
                self.plans.update(ops)
                if (any(n["actual_rows"] is None for n in plan)
                        or any(name not in ops for name in plans[i])
                        or any(name in ops for name in forbid[i])):
                    self.fail("unexpected physical operator", rule=rule, sql=sql, operators=ops,
                              required=plans[i], forbidden=forbid[i])
                if i == 0 and hits is not None:
                    measured = [(n["operator"], n["actual_rows"]) for n in plan
                                if n["operator"] in PROBES]
                    if measured != hits:
                        self.fail("probe hits", rule=rule, sql=sql, expected=hits, actual=measured)
            if sqlite:
                cursor = self.db.execute(sql)
                other = relation([c[0] for c in cursor.description], cursor.fetchall())
                self.sqlite_checks += 1
                if encoded(other) != encoded(expected):
                    self.fail("SQLite != oracle", rule=rule, sql=sql, expected=expected, actual=other)
            self.digest.update((encoded([rule, sql, out]) + "\n").encode())
        if encoded(results[0]) != encoded(results[1]):
            self.fail("plan divergence", rule=rule, sql=[candidate, baseline], actual=results)

    def mutant(self, name, original, changed, expected, expected_mutant):
        if name in self.controls:
            return
        a, b = [normalize(self.engine.send(q, read=True)) for q in (original, changed)]
        if encoded(a) != encoded(expected) or encoded(b) != encoded(expected_mutant):
            self.fail("bad negative control", control=name, sql=[original, changed],
                      expected=[expected, expected_mutant], actual=[a, b])
        elif encoded(a) != encoded(b):
            self.controls[name] = {**self.current, "sql": [original, changed],
                                   "observed": [a, b]}


def aggregates(s):
    s.tables("CREATE TABLE nums (id INTEGER PRIMARY KEY, k INTEGER)")
    q = "SELECT COUNT(*) AS n, COUNT(k) AS present, SUM(k) AS total, SUM(k) AS again FROM nums"
    for xs in vectors(INT_DOMAIN, 4):
        s.fixture("aggregate", "nums", enumerate(xs))
        expected = folds(xs)
        # Native SQLite SUM can fail on a transient overflow. Use it only
        # where every possible partial sum fits, independent of iteration order.
        safe = (sum(x for x in xs if x and x > 0) <= I64_MAX and
                sum(x for x in xs if x and x < 0) >= I64_MIN)
        s.test("scalar-fold", q, q + " WHERE true", expected,
               plans=(("Streaming Aggregate",), ("Hash Aggregate",)),
               forbid=(("Hash Aggregate",), ("Streaming Aggregate",)), sqlite=safe)
        if "error" in expected:
            for stmt, op in [(q, "Streaming Aggregate"), (q + " WHERE true", "Hash Aggregate")]:
                plan = s.engine.send("EXPLAIN " + stmt, read=True)
                if ("error" in plan or plan["plan"][0]["operator"] != op
                        or any(n["actual_rows"] is not None or n["elapsed_us"] is not None
                               for n in plan["plan"])):
                    s.fail("dry EXPLAIN evaluated overflow or used wrong path", sql=stmt, plan=plan)
        if None in xs:
            s.mutant("count-null", "SELECT COUNT(k) AS n FROM nums",
                     "SELECT COUNT(*) AS n FROM nums",
                     relation(["n"], [[sum(x is not None for x in xs)]]),
                     relation(["n"], [[len(xs)]]))
        if (len(xs) == 3 and None not in xs and "error" not in expected
                and not I64_MIN <= xs[0] + xs[1] <= I64_MAX):
            s.mutant("overflow-before-cancellation", "SELECT SUM(k) AS n FROM nums",
                     "SELECT (a.k+b.k)+c.k AS n FROM nums a JOIN nums b ON b.id=1 "
                     "JOIN nums c ON c.id=2 WHERE a.id=0",
                     relation(["n"], [[sum(xs)]]), {"error": "integer overflow"})


def join_tables(s):
    s.tables("CREATE TABLE lhs (id INTEGER PRIMARY KEY, k INTEGER, ticket TEXT)",
             "CREATE TABLE rhs (id INTEGER PRIMARY KEY, ticket TEXT UNIQUE, val INTEGER)")


def left_rows(keys):
    return [(i, k, None if k is None else f"t{k}") for i, k in enumerate(keys)]


def joins(s):
    join_tables(s)
    names = ["x", "y", "rid"]
    select = "SELECT l.k AS x, r.val AS y, r.id AS rid FROM lhs l "
    # Two distinct NULL tickets plus nonmatching cold keys force sparse
    # index selection; empty unpadded RHS instances are covered separately.
    cold = [(i, f"z{i}" if i > 101 else None, 7) for i in range(100, 148)]
    for payloads in itertools.product(PAYLOADS, repeat=2):
        rhs = [(i, f"t{1-i}", v) for i, v in enumerate(payloads) if v != "absent"] + cold
        fixed = ["DELETE FROM rhs"] + insert("rhs", rhs)
        for keys in vectors(KEY_DOMAIN, 3):
            lhs = left_rows(keys)
            s.fixture("sparse-join", "lhs", lhs, fixed)
            fixed = None
            for ticket, cond, op in [(False, "l.k=r.id", PROBES[0]),
                                     (True, "r.ticket=l.ticket", PROBES[1])]:
                rows = join_oracle(lhs, rhs, False, ticket)
                hits = len(rows)
                for outer in [False, True]:
                    if outer:
                        rows = join_oracle(lhs, rhs, True, ticket)
                    kind = "LEFT JOIN " if outer else "JOIN "
                    base = select + kind
                    a = base + "rhs r ON " + cond
                    b = base + "(SELECT id,ticket,val FROM rhs) r ON " + cond
                    s.test(("left-" if outer else "inner-") + ("unique" if ticket else "pk"),
                           a, b, relation(names, rows),
                           plans=(("Index Nested Loop Join", op), ()),
                           forbid=((), PROBES), hits=[(op, hits)])
            outer = join_oracle(lhs, rhs, True)
            inner = join_oracle(lhs, rhs, False)
            rows = [r for r in outer if or3(eq(r[1], 1), r[2] is None) is True]
            s.test("null-aware-filter", select + "LEFT JOIN rhs r ON l.k=r.id "
                   "WHERE r.val=1 OR r.id IS NULL", select +
                   "LEFT JOIN (SELECT * FROM rhs) r ON l.k=r.id "
                   "WHERE NOT (r.val<>1 AND r.id IS NOT NULL)",
                   relation(names, rows), plans=((PROBES[0],), ()), forbid=((), PROBES))
            proj = "SELECT l.k AS x, a.val AS av, b.val AS bv FROM "
            # Independent nested enumeration includes aliases and bag multiplicities.
            expected = [[k, av, bv] for _, k, token in lhs
                        for aid, _, av in rhs if eq(k, aid) is True
                        for _, bt, bv in rhs if eq(token, bt) is True]
            s.test("inner-reorder", proj + "rhs a JOIN lhs l ON a.id=l.k "
                   "JOIN rhs b ON b.ticket=l.ticket", proj +
                   "lhs l JOIN (SELECT * FROM rhs) b ON l.ticket=b.ticket "
                   "JOIN (SELECT * FROM rhs) a ON l.k=a.id",
                   relation(["x", "av", "bv"], expected), plans=(PROBES, ()),
                   forbid=((), PROBES), hits=[(PROBES[0], len(inner)),
                                               (PROBES[1], len(expected))])
            # Non-null outer keys, duplicates retained; RHS unique on non-null keys.
            s.test("in-to-unique-inner",
                   "SELECT l.k AS x FROM lhs l WHERE l.ticket IN (SELECT ticket FROM rhs)",
                   "SELECT l.k AS x FROM lhs l JOIN rhs r ON r.ticket=l.ticket",
                   relation(["x"], [[x] for x, _, _ in join_oracle(lhs, rhs, False, True)]), plans=((), (PROBES[1],)))


def small_relations(s):
    # Reuse join tables. Enumerate both *ordered* inputs independently;
    # NULL RHS tickets are permitted more than once.
    names = ["x", "y", "rid"]
    select = "SELECT l.k AS x, r.val AS y, r.id AS rid FROM lhs l "
    for values in vectors((None, -1, 1), 2):
        rhs = [(i, f"t{i}" if v is not None else None, v) for i, v in enumerate(values)]
        fixed = ["DELETE FROM rhs"] + insert("rhs", rhs)
        for keys in vectors(KEY_DOMAIN, 2):
            lhs = left_rows(keys)
            s.fixture("unpadded-join", "lhs", lhs, fixed)
            fixed = None
            a = select + "LEFT JOIN rhs r ON l.k=r.id"
            b = select + "JOIN rhs r ON l.k=r.id"
            left = join_oracle(lhs, rhs, True)
            right = join_oracle(lhs, rhs, False)
            s.test("left-derived", a, select + "LEFT JOIN (SELECT * FROM rhs) r ON r.id=l.k",
                   relation(names, left))
            s.test("predicate-pushdown",
                   b + " WHERE r.val>0",
                   select + "JOIN (SELECT * FROM rhs WHERE val>0) r ON l.k=r.id",
                   relation(names, [r for r in right if r[1] == 1]))
            s.mutant("drop-unmatched", a, b, relation(names, left), relation(names, right))
            s.mutant("push-through-left", a + " WHERE r.val>0",
                     select + "LEFT JOIN (SELECT * FROM rhs WHERE val>0) r ON l.k=r.id",
                     relation(names, [r for r in left if r[1] == 1]),
                     relation(names, join_oracle(lhs, [r for r in rhs if r[2] == 1], True)))
            s.mutant("null-as-equal", select + "JOIN rhs r ON l.ticket=r.ticket",
                     select + "JOIN rhs r ON l.ticket=r.ticket OR "
                     "(l.ticket IS NULL AND r.ticket IS NULL)",
                     relation(names, join_oracle(lhs, rhs, False, True)),
                     relation(names, [[k, val, rid] for _, k, token in lhs
                                      for rid, t, val in rhs if token == t]))
            bag = relation(["x"], [[x] for x in keys])
            s.mutant("distinct-projection", "SELECT k AS x FROM lhs",
                     "SELECT DISTINCT k AS x FROM lhs", bag,
                     relation(["x"], [[x] for x in set(keys)]))
            s.mutant("excluded-middle", "SELECT k AS x FROM lhs WHERE k=0 OR NOT (k=0)",
                     "SELECT k AS x FROM lhs WHERE true",
                     relation(["x"], [[x] for x in keys if x is not None]), bag)
            s.mutant("duplicate-semijoin",
                     "SELECT a.k AS x FROM lhs a WHERE a.k IN (SELECT k FROM lhs)",
                     "SELECT a.k AS x FROM lhs a JOIN lhs b ON a.k=b.k",
                     relation(["x"], [[x] for x in keys if x is not None]),
                     relation(["x"], [[x] for x in keys for y in keys if eq(x, y) is True]))


def scalar_guards(s):
    s.tables("CREATE TABLE flags (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)")
    rows = [(i, x, y) for i, (x, y) in enumerate(itertools.product((None, 0, 1), repeat=2))]
    s.fixture("three-valued-logic", "flags", rows)
    # Check values, not just WHERE (where FALSE and UNKNOWN are indistinguishable).
    for gate, inverse, fn in [("AND", "OR", and3), ("OR", "AND", or3)]:
        expected = [[i, not3(fn(eq(x, 1), eq(y, 1)))] for i, x, y in rows]
        s.test("de-morgan", f"SELECT id, NOT (a=1 {gate} b=1) AS ok FROM flags",
               f"SELECT id, (NOT (a=1)) {inverse} (NOT (b=1)) AS ok FROM flags",
               relation(["id", "ok"], expected), sqlite=False)
    s.test("constant-fold", "SELECT 2*(3+1) AS value", "SELECT 8 AS value",
           relation(["value"], [[8]]))
    s.test("guarded-error", "SELECT (false AND 1/0=1) AS b", "SELECT false AS b",
           relation(["b"], [[False]]), sqlite=False)
    s.test("division-error", "SELECT 1/(5-5) AS n", "SELECT 1/0 AS n",
           {"error": "division by zero"}, sqlite=False)
    s.mutant("move-division", "SELECT (false AND 1/0=1) AS b",
             "SELECT (1/0=1 AND false) AS b", relation(["b"], [[False]]),
             {"error": "division by zero"})
    power = "9007199254740992.0"
    s.mutant("float-reassociation", f"SELECT ({power}+1.0)-{power} AS n",
             f"SELECT {power}+(1.0-{power}) AS n", relation(["n"], [[0.0]]),
             relation(["n"], [[1.0]]))


def numeric_guards(s):
    s.tables("CREATE TABLE probes (id INTEGER PRIMARY KEY, k REAL, token TEXT)",
             "CREATE TABLE integral (id INTEGER PRIMARY KEY)",
             "CREATE TABLE floats (id REAL PRIMARY KEY)")
    integers = [I64_MIN, -(1 << 53) - 1, -(1 << 53), -1, 0, 1, (1 << 53), (1 << 53) + 1,
                I64_MAX] + list(range(20, 84))
    floats = ["-9007199254740992.0", "0.0", "1.0", "1.5", "9007199254740992.0"]
    floats.extend(f"{i}.0" for i in range(20, 84))
    fixed = (insert("integral", [[n] for n in integers]) +
             ["INSERT INTO floats VALUES " + ",".join(f"({n})" for n in floats)])
    domain = ["NULL", "-9223372036854775808.0", "-9007199254740992.0", "-0.0",
              "0.0", "0.5", "1.0", "1.5", "9007199254740992.0", "9223372036854775808.0"]
    for raw in domain:
        x = None if raw == "NULL" else float(raw)
        stmt = f"INSERT INTO probes VALUES (1,NULL,'t'), (2,{raw},'u'), (3,1.0,'v')"
        s.fixture("numeric-guard", "probes", [], fixed, raw=stmt)
        fixed = None
        for table, keys, op in [("integral", integers, "Hash Join"),
                                ("floats", list(map(float, floats)), PROBES[0])]:
            expected = [[i] for i, k in enumerate([None, x, 1.0], 1)
                        for y in keys if eq(k, y) is True]
            base = "SELECT l.id AS x FROM probes l JOIN "
            s.test("mixed-key" if table == "integral" else "real-key",
                   f"{base}{table} r ON l.k=r.id",
                   f"{base}(SELECT * FROM {table}) r ON l.k=r.id",
                   relation(["x"], expected), plans=((op,), ()),
                   forbid=(PROBES if table == "integral" else (), PROBES))
        s.test("incompatible-keys", "SELECT l.id FROM probes l JOIN integral r ON l.token=r.id",
               "SELECT l.id FROM probes l JOIN (SELECT * FROM integral) r ON l.token=r.id",
               {"error": "incompatible comparison"}, sqlite=False)


def run(binary):
    sources = [ROOT / "src/sql.rs", *sorted((ROOT / "src/sql").glob("*.rs")),
               ROOT / "Cargo.lock", ROOT / "examples/phase2_pg_sql.rs", pathlib.Path(__file__)]
    source_shas = {p.resolve().relative_to(ROOT).as_posix(): digest(p) for p in sources}
    with adapter(binary) as engine:
        s = Suite(engine)
        try:
            aggregates(s)
            joins(s)
            small_relations(s)
            scalar_guards(s)
            numeric_guards(s)
        finally:
            s.db.close()
    replays = 0
    for name, witness in sorted(s.controls.items()):
        with adapter(binary) as fresh:
            for stmt in witness["setup"]:
                outcome = fresh.send(stmt)
                if "error" in outcome:
                    raise RuntimeError(f"replay {name}: {stmt}: {outcome}")
            pair = [normalize(fresh.send(q, read=True)) for q in witness["sql"]]
            if encoded(pair) != encoded(witness["observed"]) or encoded(pair[0]) == encoded(pair[1]):
                s.fail("witness did not reproduce", control=name, witness=witness, actual=pair)
            else:
                replays += 1
    # Fixed externally inspectable bounds: deleting a family is not a pass.
    if s.cases != 6325 or s.pairs != 14782 or s.sqlite_checks != 24660:
        s.fail("coverage floor or domain drift; review bounds before updating")
    missing = sorted(NEGATIVES.difference(s.controls))
    if missing:
        s.fail("negative controls did not yield checked counterexamples", missing=missing)
    return {
        "schema": "titan.phase5.equivalence.v1",
        "status": "pass" if not s.failure_count else "fail",
        "scope": "Bounded, in-process SQL; no universal proof, distributed or JIT claim",
        "cases": s.cases, "comparisons": s.pairs, "titan_checks": s.checks,
        "sqlite_checks": s.sqlite_checks, "adapter_requests": engine.requests,
        "expected_error_outcomes": s.errors, "plan_counts": s.plans, "rule_counts": s.rules,
        "counterexamples": s.failure_count, "first_failures": s.failures,
        "negative_controls": len(s.controls), "negative_control_target": len(NEGATIVES),
        "fresh_witness_replays": replays,
        "witnesses": s.controls, "comparable_transcript_sha256": s.digest.hexdigest(),
        "query_sha256": source_shas["src/sql/query.rs"], "source_sha256_lf": source_shas,
        "adapter_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
        "platform": platform.system() + "-" + platform.machine(),
        "python": platform.python_version(), "sqlite": sqlite3.sqlite_version,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--adapter", type=pathlib.Path,
                        default=ROOT / "target/release/examples" /
                        ("phase2_pg_sql.exe" if os.name == "nt" else "phase2_pg_sql"))
    parser.add_argument("--out", type=pathlib.Path, help="write JSON; default stdout")
    args = parser.parse_args()
    report = run(args.adapter.resolve())
    data = json.dumps(report, sort_keys=True, indent=2, allow_nan=False) + "\n"
    if args.out:
        with tempfile.NamedTemporaryFile("w", dir=args.out.parent, delete=False,
                                         encoding="utf-8", newline="\n") as f:
            f.write(data)
        os.replace(f.name, args.out)
        print(encoded({k: report[k] for k in ("status", "cases", "comparisons",
                                             "counterexamples", "negative_controls")}))
    else:
        sys.stdout.write(data)
    return 0 if report["status"] == "pass" else 1


if __name__ == "__main__":
    sys.exit(main())
