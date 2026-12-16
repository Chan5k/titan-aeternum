"""Cross-check new joins against the Phase II adapter and SQLite with explicit total order.
Usage: python3 tools/phase3_query_diff.py /path/to/old/phase2_pg_sql ./target/release/examples/phase2_pg_sql
"""
import hashlib
import json
from pathlib import Path
import random
import sqlite3
import subprocess
import sys

def corpus(seed):
    rng = random.Random(seed)
    yield "CREATE TABLE a (id INT PRIMARY KEY, ref INT, ticket TEXT, real_ref REAL)"
    yield "CREATE TABLE b (id INT PRIMARY KEY, ticket TEXT UNIQUE, val INT)"
    yield "CREATE TABLE c (id INT PRIMARY KEY, ticket TEXT UNIQUE, val INT)"
    for name in ['b','c']:
        vals = []
        for i in range(-150, 151):
            ticket = f"'k{-i}'" if i%29 else 'NULL'
            vals.append(f"({i},{ticket},{rng.randrange(31)})")
        yield f"INSERT INTO {name} VALUES "+','.join(vals)
    for i in range(50):
        yield "DELETE FROM a"
        vals = []
        for j in range(10):
            key = rng.randrange(-260, 260)
            ref = key if rng.randrange(8) else 'NULL'
            ticket = f"'k{key}'" if rng.randrange(8) else 'NULL'
            real = f"{key}.0" if rng.randrange(2) else f"{key}.5"
            vals.append(f"({j},{ref},{ticket},{real})")
        yield "INSERT INTO a VALUES "+','.join(vals)
        for fmt in ['JOIN', 'LEFT JOIN']:
            for on in ['a.ref=b.id','b.ticket=a.ticket','a.real_ref=b.id','b.id=a.id']:
                src = f"FROM a {fmt} b ON {on}"
                yield 'SELECT a.id,b.id,b.val '+src+' ORDER BY a.id'
                yield 'SELECT a.id,b.id,b.val '+src+' LIMIT 6 OFFSET 1'
                yield 'SELECT a.id,b.id,b.val '+src+' WHERE b.val<10 ORDER BY a.id'
                yield 'SELECT a.id,b.id,b.val '+src+' WHERE a.id<3 ORDER BY a.id'
                yield 'SELECT a.id,b.id,c.val '+src+' LEFT JOIN c ON b.ticket=c.ticket ORDER BY a.id'
                # Unordered comparisons are checked only against TITAN II.
                yield 'WITH keep AS (SELECT a.id,a.ref '+src+') SELECT keep.id,c.val FROM keep JOIN c ON keep.ref=c.id LIMIT 7'
                yield 'SELECT b.id,COUNT(a.id) '+src+' WHERE b.id IS NOT NULL GROUP BY b.id ORDER BY b.id'
        yield 'SELECT b.id,a.id,c.val FROM b JOIN a ON a.ref=b.id JOIN c ON c.ticket=a.ticket WHERE a.id<5 ORDER BY a.id'
        yield 'SELECT a.id,b.val,c.val FROM a JOIN b ON a.ticket=b.ticket JOIN c ON a.ref=c.id LIMIT 2'

def read(binary, queries):
    data = ''.join(json.dumps({'sql':q})+'\n' for q in queries)
    res = subprocess.run([binary],input=data,text=True,capture_output=True,check=True)
    parsed = [json.loads(row) for row in res.stdout.splitlines()]
    if len(queries)!=len(parsed):
        raise ValueError(f"{len(parsed)} replies for {len(queries)} statements")
    return parsed

def main():
    before, after = sys.argv[1:]
    seed = 117
    queries=list(corpus(seed))
    legacy=read(before,queries)
    actual=read(after,queries)
    db=sqlite3.connect(':memory:')
    sql_count = ordered = 0
    for sql,want,got in zip(queries,legacy,actual):
        if want!=got or 'error' in got:
            raise ValueError((sql,want,got))
        control=[list(row) for row in db.execute(sql).fetchall()]
        if sql.startswith(('SELECT','WITH')):
            sql_count+=1
            if 'ORDER BY' in sql:
                ordered+=1
                if control!=got['rows']:
                    raise ValueError((sql,control,got['rows']))
    if sql_count==0 or ordered==0:
        raise ValueError("empty corpus")
    print(json.dumps({'seed':seed,'statements':len(queries),'selects':sql_count,
        'legacy_diff':0,'sqlite':sqlite3.sqlite_version,'sqlite_ordered_selects':ordered,
        'ordered_diffs':0,'corpus_sha256':hashlib.sha256('\n'.join(queries).encode()).hexdigest(),
        'adapter_sha256':[hashlib.sha256(Path(p).read_bytes()).hexdigest() for p in (before,after)]},indent=2))

if __name__=='__main__':
    main()
