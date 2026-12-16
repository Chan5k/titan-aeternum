"""Phase II live proof and matched benchmark; only Compose titan-phase3 on 9531-9535."""
from __future__ import annotations
from concurrent.futures import ThreadPoolExecutor
import argparse
import json
from pathlib import Path
import random
import statistics
import time
import uuid
from titan_client import Client, TitanError, ROOT
from demo import compose, statuses, wait_leader, cut, rows, report

NODES=tuple(range(1,6))

def must(condition, message):
    if not condition: raise AssertionError(message)

def query(client,sql,params=(), *, only=None):
    command={"type":"query","sql":sql,"params":list(params)}
    if only is not None:
        reply=client.request(only,command)
        if not reply["ok"]: raise TitanError(reply)
        must(reply.get("read_path")=="quorum","Successful query had no quorum evidence")
        return reply
    deadline=time.monotonic()+8
    while time.monotonic()<deadline:
        local=client.leader or 1
        for node in dict.fromkeys([local,*NODES]):
            try:
                reply=client.request(node,command)
            except OSError:
                continue
            if reply["ok"]:
                must(reply.get("read_path")=="quorum","Successful query had no quorum evidence")
                client.leader=node
                return reply
            if reply.get("code") not in {"NOT_LEADER","TIMEOUT","BUSY","UNAVAILABLE"}:
                raise TitanError(reply)
        time.sleep(.025)
    raise TimeoutError("Quorum read did not return")

def aligned(index, timeout=40):
    until=time.monotonic()+timeout
    while time.monotonic()<until:
        ss=statuses()
        if len(ss)==5 and all(s["commit_index"]==s["applied_index"] and s["commit_index"]>=index for s in ss):
            h={r["engine"].get("data_sha256") for r in ss}
            if len(h)==1 and len(next(iter(h)) or "")==64: return ss
        time.sleep(.15)
    raise AssertionError("Five durable SQL images did not converge")

def proof(target):
    client=Client()
    tag=uuid.uuid4().hex[:8]
    table="snapshot_"+tag
    leader=wait_leader()
    sleeper=next(n for n in NODES if n!=leader)
    client.sql(f"CREATE TABLE {table} (id INTEGER PRIMARY KEY, payload TEXT NOT NULL)")
    client.sql(f"INSERT INTO {table} VALUES (1, 'pre-snapshot')")
    before=aligned(1)
    old=next(r for r in before if r["id"]==sleeper)
    try:
        compose("kill","-s","SIGKILL",f"titan{sleeper}")
        for i in range(2,9):
            client.sql(f"INSERT INTO {table} VALUES (?, ?)",[i,"through-checkpoint-"+str(i)])
        leader=wait_leader(tuple(n for n in NODES if n!=sleeper))
        compact=client.request(leader,{"type":"checkpoint"})
        must(compact["ok"],compact)
        new=client.status(leader)
        snap=new["snapshot_index"]
        must(snap>old["last_log_index"],(snap,old["last_log_index"]))
        must(new["retained_log_entries"]<old["last_log_index"]+8,"Leader did not compact its prefix")
        report(target,"leader-prefix-compacted",leader=leader,offline_voter=sleeper,
               offline_last_index=old["last_log_index"],snapshot_index=snap,retained_log_entries=new["retained_log_entries"])
        client.sql(f"INSERT INTO {table} VALUES (9, 'suffix')")
    finally:
        compose("up","-d",f"titan{sleeper}")
    caught=aligned(snap+1)
    node=next(r for r in caught if r["id"]==sleeper)
    must(node["snapshot_index"]>=snap,node["snapshot_index"])
    report(target,"snapshot-installed-on-lagging-replica",node=sleeper,snapshot_index=node["snapshot_index"],
           commit_index=node["commit_index"],data_sha256=node["engine"]["data_sha256"])
    compose("kill","-s","SIGKILL",f"titan{sleeper}")
    compose("up","-d",f"titan{sleeper}")
    redurable=aligned(snap+1)
    node=next(r for r in redurable if r["id"]==sleeper)
    must(node["snapshot_index"]>=snap,"Snapshot boundary lost at restart")
    report(target,"installed-snapshot-survived-restart",node=sleeper,index=node["snapshot_index"])
    actual=rows(query(client,f"SELECT id,payload FROM {table} ORDER BY id")["result"])
    expected=[[1,"pre-snapshot"]]+[[i,"through-checkpoint-"+str(i)] for i in range(2,9)]+[[9,"suffix"]]
    must(actual==expected,(actual,expected))
    old_leader=wait_leader(); partner=next(n for n in NODES if n!=old_leader)
    minority=(old_leader,partner); majority=tuple(n for n in NODES if n not in minority)
    with cut(minority,majority):
        fresh=wait_leader(majority)
        client.sql(f"UPDATE {table} SET payload = ? WHERE id = ?",["majority-only",1],node=fresh)
        try:
            query(client,f"SELECT payload FROM {table} WHERE id = ?",[1],only=old_leader)
        except TitanError as err:
            must(err.code in {"TIMEOUT","NOT_LEADER","LEADERSHIP_CHANGED"},err.response)
        else:
            raise AssertionError("Minority leader returned a quorum read")
        report(target,"stale-minority-read-denied",old_leader=old_leader,current_leader=fresh)
    actual=rows(query(client,f"SELECT payload FROM {table} WHERE id = ?",[1])["result"])
    must(actual==[["majority-only"]],actual)
    report(target,"proof-passed",test_table=table,snapshot_index=snap,nodes=len(aligned(snap+1)))

def measured(table,count,ops,workers,mode):
    rnd=random.Random(632)
    ids=[rnd.randrange(count) for _ in range(ops)]
    def runner(indices):
        client=Client()
        sampled=[]
        for i in indices:
            started=time.perf_counter_ns()
            if mode=="quorum":
                r=query(client,f"SELECT amount FROM {table} WHERE id = ?",[i])["result"]
            else:
                r=client.sql(f"SELECT amount FROM {table} WHERE id = ?",[i])
            sampled.append((time.perf_counter_ns()-started)/1e6)
            must(rows(r)==[[(i*17)%173]],r)
        return sampled
    start=time.perf_counter()
    with ThreadPoolExecutor(workers) as pool:
        out=[ms for batch in pool.map(runner,[ids[n::workers] for n in range(workers)]) for ms in batch]
    elapsed=time.perf_counter()-start
    leader=wait_leader()
    telemetry=Client().status(leader).get("metrics",{}).get("timing_phases",{})
    return {"mode":mode,"workers":workers,"operations":len(out),"seconds":round(elapsed,4),
            "leader":leader,"leader_rolling_timing_after_run":telemetry,
            "ops_per_second":round(len(out)/elapsed,1),"p50_ms":round(statistics.median(out),3),
            "p99_ms":round(sorted(out)[max(0,(99*len(out)+99)//100-1)],3)}

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--proof",action="store_true",help="Temporarily stop only selected Phase II replicas")
    p.add_argument("--table");p.add_argument("--count",type=int,default=100000)
    p.add_argument("--ops",type=int,default=128)
    a=p.parse_args()
    evidence=ROOT/"evidence"
    evidence.mkdir(exist_ok=True)
    if a.proof: proof(evidence/f"phase2-snapshot-{uuid.uuid4().hex[:8]}.jsonl")
    if a.table:
        if not a.table.replace("_","").isalnum() or not 1<=a.count<=10000000 or not 1<=a.ops<=2000:
            p.error("invalid table, count, or operation limit")
        runs=[measured(a.table,a.count,a.ops,workers,mode) for mode in ("replicated","quorum") for workers in (1,8)]
        data={"records":a.count,"table":a.table,"seed":632,"runs":runs}
        (evidence/"phase2-indexed-read-comparison.json").write_text(json.dumps(data,indent=2),encoding="utf-8")
        print(json.dumps(data,indent=2))
    if not a.proof and not a.table:p.error("choose --proof or --table")