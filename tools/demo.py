"""Repeatable TITAN integration + crash/partition verification. Targets 5 local Compose services only."""
from __future__ import annotations
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import argparse
import json
import os
from pathlib import Path
import random
import statistics
import subprocess
import threading
import time
import uuid
from titan_client import Client, TitanError, ROOT

NODES=tuple(range(1,6))
_REPORT_LOCK=threading.Lock()
PROJECT="titan-phase5"
def compose(*args):
    subprocess.run(["docker","compose","-p",PROJECT,*args], cwd=ROOT, check=True, timeout=100)

def statuses(nodes=NODES):
    out=[]
    for node in nodes:
        try: out.append(Client(timeout=1.5).status(node))
        except (OSError,TitanError): continue
    return out

def wait_leader(nodes=NODES, timeout=25):
    deadline=time.monotonic()+timeout
    while time.monotonic()<deadline:
        leaders=[s for s in statuses(nodes) if str(s.get("role","")).lower()=="leader"]
        if len(leaders)==1: return int(leaders[0]["id"])
        time.sleep(.15)
    raise RuntimeError(f"No unique leader on nodes {nodes}")

def wait_converged(timeout=35):
    deadline=time.monotonic()+timeout
    while time.monotonic()<deadline:
        found=statuses()
        if len(found)==5:
            indices=[(s["commit_index"],s["applied_index"]) for s in found]
            hashes={s.get("engine",{}).get("data_sha256") for s in found}
            if len(set(indices))==1 and indices[0][0]==indices[0][1] and len(hashes)==1 and all(isinstance(h,str) and len(h)==64 and all(c in "0123456789abcdef" for c in h) for h in hashes):
                return dict(zip((s["id"] for s in found),indices))
        time.sleep(.15)
    raise AssertionError(f"Replicas did not converge: {statuses()}")

def rows(result):
    value=result.get("rows")
    assert isinstance(value,list),result
    return value

def field0(result):
    return rows(result)[0][0]

@contextmanager
def cut(left,right):
    client=Client(timeout=2)
    changes=[]
    try:
        for a,b in [(a,b) for a in left for b in right]+[(b,a) for a in left for b in right]:
            reply=client.request(a,{"type":"partition","peer":b,"blocked":True})
            if not reply["ok"]: raise TitanError(reply)
            changes.append((a,b))
        yield
    finally:
        for a,b in changes:
            reply=client.request(a,{"type":"partition","peer":b,"blocked":False})
            if not reply["ok"]: raise TitanError(reply)

def report(log, item, **fields):
    entry={"event":item,**fields}
    line=json.dumps(entry)
    # Separate append handles can overwrite each other on WSL DrvFs.
    # The lock covers the witness only; concurrent database work is unchanged.
    with _REPORT_LOCK, log.open("a",encoding="utf-8") as f:
        f.write(line+"\n")
        f.flush()
        os.fsync(f.fileno())
        print(line,flush=True)

def run(args):
    run_id=uuid.uuid4().hex[:8]
    suffix="_"+run_id
    customer,acct,product,ledger,check=[n+suffix for n in ("customers","accounts","products","ledger","acks")]
    evidence=ROOT/"evidence"
    evidence.mkdir(exist_ok=True)
    log=evidence/f"demo-{run_id}.jsonl"
    client=Client()
    started=time.perf_counter()
    first=wait_leader()
    report(log,"leader",node=first,ledger_table=ledger,accounts_table=acct)
    for statement in (
        f"CREATE TABLE {customer} (id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
        f"CREATE TABLE {acct} (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL)",
        f"CREATE TABLE {product} (id INTEGER PRIMARY KEY, name TEXT NOT NULL, price INTEGER NOT NULL)",
        f"CREATE TABLE {ledger} (id INTEGER PRIMARY KEY, customer_id INTEGER, amount INTEGER NOT NULL)",
        f"CREATE TABLE {check} (id INTEGER PRIMARY KEY, value INTEGER NOT NULL)"):
        client.sql(statement)
    client.sql(f"INSERT INTO {customer} VALUES (1, 'Ada'), (2, 'Grace')")
    client.sql(f"INSERT INTO {acct} VALUES (1, 100000), (2, 100000)")
    client.sql(f"INSERT INTO {product} VALUES (1, 'Server', 300), (2, 'Switch', 80)")
    bulk_started=time.perf_counter()
    for lo in range(0,args.records,args.batch):
        seq=list(range(lo,min(lo+args.batch,args.records)))
        placeholders=", ".join("(?, ?, ?)" for _ in seq)
        params=[v for i in seq for v in (i,1+i%2,(i*17)%173)]
        client.sql(f"INSERT INTO {ledger} VALUES "+placeholders,params,retry_for=45)
    count=field0(client.sql(f"SELECT COUNT(*) FROM {ledger}"))
    assert count==args.records,(count,args.records)
    bulk_sec=time.perf_counter()-bulk_started
    report(log,"bulk-load",records=count,seconds=round(bulk_sec,3),records_per_second=round(count/bulk_sec,1))
    found=rows(client.sql(f"SELECT id, amount FROM {ledger} WHERE id = ?",[args.records-1]))
    assert found==[[args.records-1,((args.records-1)*17)%173]],found
    plan=client.sql(f"EXPLAIN ANALYZE SELECT amount FROM {ledger} WHERE id = ?",[0])
    report(log,"indexed-plan",plan=plan)
    joined=rows(client.sql(f"SELECT c.name, SUM(l.amount) AS total FROM {ledger} l INNER JOIN {customer} c ON l.customer_id = c.id GROUP BY c.name ORDER BY c.name"))
    expected=[[name,sum((i*17)%173 for i in range(idx,args.records,2))] for idx,name in enumerate(("Ada","Grace"))]
    assert joined==expected,(joined,expected)
    rng=random.Random(631)
    for _ in range(5):
        debit=rng.randint(1,30)
        with client.transaction() as tx:
            tx.sql(f"UPDATE {acct} SET balance = balance - ? WHERE id = ?",[debit,1])
            tx.sql(f"UPDATE {acct} SET balance = balance + ? WHERE id = ?",[debit,2])
    expected_balances=[100000,100000]
    expected_rng=random.Random(631)
    for _ in range(5):
        amount=expected_rng.randint(1,30)
        expected_balances[0]-=amount
        expected_balances[1]+=amount
    assert field0(client.sql(f"SELECT SUM(balance) AS total FROM {acct}"))==200000
    report(log,"balance-before",total=200000)
    if args.chaos:
        amounts={}
        elapsed=[]
        ack=threading.Event()
        def writer(which):
            c=Client()
            for rowid in range(which*args.writes,(which+1)*args.writes):
                value=1000+rowid*7
                when=time.perf_counter()
                c.sql(f"INSERT INTO {check} VALUES (?, ?)",[rowid,value],retry_for=35)
                elapsed.append((time.perf_counter()-when)*1000)
                amounts[rowid]=value
                report(log,"durable-ack",id=rowid,value=value)
                ack.set()
                time.sleep(.14)
        try:
            with ThreadPoolExecutor(2) as pool:
                tasks=[pool.submit(writer,n) for n in (0,1)]
                if not ack.wait(20): raise AssertionError("No workload active before failover")
                killed=wait_leader()
                when=time.perf_counter()
                compose("kill","-s","SIGKILL",f"titan{killed}")
                new=wait_leader(tuple(n for n in NODES if n!=killed))
                report(log,"leader-failover",old=killed,new=new,seconds=round(time.perf_counter()-when,3))
                compose("up","-d",f"titan{killed}")
                for task in tasks: task.result(timeout=100)
        finally:
            compose("up","-d")
        wait_converged()
        report(log,"concurrent-write-latency",count=len(elapsed),p50_ms=round(statistics.median(elapsed),2),
               p99_ms=round(sorted(elapsed)[min(len(elapsed)-1,int(len(elapsed)*.99))],2))
        old=wait_leader()
        minority=(old,next(n for n in NODES if n!=old))
        majority=tuple(n for n in NODES if n not in minority)
        with cut(minority,majority):
            new=wait_leader(majority)
            client.sql(f"INSERT INTO {check} VALUES (?, ?)",[8_000_001,31415],node=new)
            amounts[8_000_001]=31415
            report(log,"durable-ack",id=8_000_001,value=31415)
            refused=False
            try:
                client.sql(f"INSERT INTO {check} VALUES (?, ?)",[8_000_001,999],node=old)
            except TitanError as e:
                if e.code not in {"NOT_LEADER","TIMEOUT","BUSY","UNAVAILABLE","LEADERSHIP_CHANGED"}: raise
                refused=e.code
            except TimeoutError:
                refused="CLIENT_TIMEOUT"
            assert refused,"Minority acknowledged an insert"
            report(log,"minority-refused",minority=minority,majority=majority,leader=new,reason=refused)
        wait_converged()
        report(log,"replicas-converged",data_sha256=statuses()[0]["engine"]["data_sha256"])
        unfinished="crash-"+run_id
        client.sql("BEGIN",tx=unfinished)
        client.sql(f"INSERT INTO {check} VALUES (?, ?)",[8_000_003,777],tx=unfinished)
        report(log,"crash-during-transaction",tx=unfinished)
        compose("kill","-s","SIGKILL")
        recovery=time.perf_counter()
        compose("up","-d")
        wait_leader()
        converged=wait_converged()
        persisted=rows(client.sql(f"SELECT id, value FROM {check} ORDER BY id"))
        # Compare actual persisted rows to the durable, independently maintained acknowledgment journal.
        expected_ops={e["id"]:e["value"] for line in log.read_text(encoding="utf-8").splitlines()
                      if (e:=json.loads(line))["event"]=="durable-ack"}
        assert expected_ops==amounts
        assert persisted==[[i,v] for i,v in sorted(expected_ops.items())],(persisted,expected_ops)
        for lo in range(0,args.records,args.batch):
            hi=min(args.records,lo+args.batch)
            actual=rows(client.sql(f"SELECT id, customer_id, amount FROM {ledger} WHERE id >= ? AND id < ? ORDER BY id",[lo,hi]))
            reference=[[i,1+i%2,(i*17)%173] for i in range(lo,hi)]
            assert actual==reference,("persistent ledger divergence",lo,hi,actual[:3])
        report(log,"verified-full-ledger-after-restart",rows=args.records)
        try:
            client.sql("ROLLBACK",tx=unfinished)
        except TitanError as e:
            if "transaction" not in str(e).lower(): raise
        report(log,"recovery",replica_indices=converged,verified_acknowledgements=len(expected_ops),
               seconds=round(time.perf_counter()-recovery,3))
    total=field0(client.sql(f"SELECT SUM(balance) AS total FROM {acct}"))
    assert total==200000,total
    assert rows(client.sql(f"SELECT id,balance FROM {acct} ORDER BY id"))==[[1,expected_balances[0]],[2,expected_balances[1]]]
    report(log,"pass",total_balance=total,elapsed_s=round(time.perf_counter()-started,3),records=count)

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--records",type=int,default=2000)
    p.add_argument("--batch",type=int,default=200)
    p.add_argument("--writes",type=int,default=10)
    p.add_argument("--chaos",action="store_true",help="Temporarily stop, partition and restart only TITAN's five local containers")
    options=p.parse_args()
    if not (1<=options.records<=100000 and 1<=options.batch<=1000 and 1<=options.writes<=50):
        p.error("records 1..100000, batch 1..1000, writes 1..50")
    run(options)
