"""Check overlapping SQL results against SQLite as an independent test oracle only."""
import json
import random
import sqlite3
import time
import uuid
from titan_client import Client, ROOT
def run():
    rng=random.Random(631)
    suffix="_diff_"+uuid.uuid4().hex[:8]
    a="items"+suffix
    b="tags"+suffix
    oracle=sqlite3.connect(":memory:")
    titan=Client()
    stat=0
    def both(sql,params=(),query=False):
        nonlocal stat
        expected=oracle.execute(sql,params)
        actual=titan.sql(sql,list(params))
        if query:
            wanted=[list(row) for row in expected.fetchall()]
            assert actual["rows"]==wanted,{"sql":sql,"got":actual["rows"],"expected":wanted}
            stat+=1
    both(f"CREATE TABLE {a} (id INTEGER PRIMARY KEY, category INTEGER, amount INTEGER)")
    both(f"CREATE TABLE {b} (id INTEGER PRIMARY KEY, label TEXT)")
    both(f"INSERT INTO {b} VALUES (1, 'a'),(2,'b'),(3,'c')")
    for idx in range(40):
        both(f"INSERT INTO {a} VALUES (?, ?, ?)",(idx,1+idx%4,None if idx%6==0 else rng.randint(1,100)))
    for idx in range(30):
        x=rng.randint(0,39)
        if idx%3==0:
            both(f"UPDATE {a} SET amount = ? WHERE id = ?",(idx,x))
        elif idx%3==1:
            both(f"DELETE FROM {a} WHERE id = ?",(x,))
        else:
            both(f"SELECT id, amount FROM {a} WHERE id = ?",(x,),True)
        both(f"SELECT id, amount FROM {a} WHERE amount >= ? ORDER BY id LIMIT 7 OFFSET 1",(rng.randint(1,70),),True)
    both(f"SELECT category, COUNT(*) AS count_rows, SUM(amount) AS subtotal FROM {a} GROUP BY category ORDER BY category",query=True)
    both(f"SELECT a.id,b.label FROM {a} a LEFT JOIN {b} b ON a.category = b.id ORDER BY a.id",query=True)
    both(f"SELECT id FROM {a} WHERE amount IS NULL ORDER BY id",query=True)
    result={"asserted_queries":stat,"seed":631,"oracle":"SQLite in verifier memory only","unix_time":time.time()}
    path=ROOT/"evidence"
    path.mkdir(exist_ok=True)
    (path/"differential.json").write_text(json.dumps(result,indent=2),encoding="utf-8")
    print(json.dumps(result))
if __name__=="__main__":run()
