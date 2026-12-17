#!/usr/bin/env python3
"""Additive bounded TITAN diagnostic; never substitutes for the steady-leader soak."""
import argparse, gzip, hashlib, json, os, re, sys, tempfile
from pathlib import Path
from time import monotonic_ns

BASE_BIN="9745c604747e3bb91e1baadd085a3c1b5b6954a0eb911336da7950d54d01044d"
QUERY={"type":"query","sql":"SELECT id, balance FROM ledger ORDER BY id"}

def check(v,msg):
    if not v: raise ValueError(msg)

def digest(p):
    return hashlib.sha256(Path(p).read_bytes()).hexdigest()

def inspect_capture(path):
    # Report what the strict capture actually contains; no pass verdict from a prefix.
    seen=0; redirects=[]; terminal=None; start=None; stop=None; failures=0; complete=0
    with gzip.open(path,"rt",encoding="utf-8") as f:
        for line in f:
            e=json.loads(line); kind=e["kind"]
            check(terminal is None,"record after terminal marker")
            if kind=="run":
                check(e.get("voter_count")==5 and e.get("binary_sha256")==BASE_BIN,"wrong five-voter baseline")
                check(start is None,"duplicate run header"); start=True
            if kind=="op":
                seen+=1
                check(e["seq"]==seen, "broken sequence")
                if e["phase"]=="load":
                    stop=e["end_ns"]
                r=e.get("response") or {}
                if r.get("code")=="NOT_LEADER":
                    redirects.append(dict(seq=seen, target=e["voter"], leader_hint=r.get("leader_id"),
                        term=r.get("term"), outcome=e["outcome"], request_type=e["request"]["type"],
                        index_present="index" in r))
            if kind=="failure": failures+=1; terminal=e
            if kind=="complete": complete+=1; terminal=e
    check(start and failures==1 and not complete and terminal["operations"]==seen,"not a preserved failed run")
    check(redirects and stop is not None,"no observed load redirect")
    return {"capture_sha256":digest(path),"operations":seen,"terminal_error":terminal["error"],
            "last_redirects":redirects[-8:],"redirect_count":len(redirects),"strict_soak_pass":False}

def verify(events):
    kinds=["begin","seed","kill","new_leader","rejoin","redirect","repeat_read","new_write","final","complete"]
    check([e.get("kind") for e in events]==kinds,"incomplete or misordered diagnostic")
    h,a,k,n,j,r,q,w,f,_=events
    check(h["voters"]==5 and h["binary_sha256"]==BASE_BIN and
          re.fullmatch(r"[a-f0-9]{64}",h["driver_sha256"]),"wrong configuration")
    check(all(events[i]["t_ns"]>=events[i-1]["t_ns"] for i in range(1,len(events))),"invalid timing")
    old=a["leader"]; new=n["leader"]
    check(old in range(1,6) and new in range(1,6) and old!=new and k["voter"]==old,"wrong replacement")
    check(n["term"]>a["term"] and n["index"]==a["index"]+1 and n["last_kind"]=="noop","bad election fence")
    check(j["voter"]==old and j["role"]=="follower" and j["term"]==n["term"] and j["index"]==n["index"],"not caught up")
    check(r["request"]==QUERY and r["target"]==old and r["ok"] is False and r["code"]=="NOT_LEADER"
          and r["hint"]==new and r["term"]==n["term"],"no matching follower redirect")
    check(q["request"]==r["request"] and q["target"]==new and q["term"]==n["term"] and q["read_path"]=="quorum"
          and q["rows"]==a["rows"]==[[1,7]] and q["index"]==n["index"],"redirected read differs or is stale")
    check(w["target"]==new and w["term"]==n["term"] and w["index"]==q["index"]+1 and w["affected"]==1,
          "post-replacement write not acknowledged at next index")
    check(f["rows"]==[[1,18]] and f["index"]==w["index"] and f["read_path"]=="quorum" and f["term"]==n["term"],"wrong final read")
    vs=f["voters"]; check(len(vs)==5 and {v["id"] for v in vs}==set(range(1,6)),"incomplete all-member state")
    hashes={v["hash"] for v in vs}
    check(all(v["term"]==n["term"] and v["commit"]==v["applied"]==f["index"]
              and v["role"]==("leader" if v["id"]==new else "follower") for v in vs),"inconsistent final frontier")
    check(len(hashes)==1 and re.fullmatch(r"[a-f0-9]{64}",next(iter(hashes))),"replica hash disagreement")
    return {"planned_replacement_verified":True,"strict_soak_qualified":False,
            "old_leader":old,"new_leader":new,"final_index":f["index"],"confirmed_members":5,
            "scope":"read-only retry after planned replacement; no automatic retry of any mutation"}

def live(args):
    check(sys.platform.startswith("linux"),"Linux or WSL2 required")
    root=args.source_root.resolve(strict=True); binary=args.binary.resolve(strict=True)
    check(digest(binary)==BASE_BIN,"not the qualified release binary")
    sys.path.insert(0,str(root/"tests"))
    from velocity_pipeline_live import Cluster
    from core_qualification_guarded_live import guard, update
    out=args.out; out.mkdir(mode=0o700,parents=False,exist_ok=False)
    with (out/"events.jsonl").open("x", encoding="utf-8") as sink, tempfile.TemporaryDirectory(dir=out) as d:
        c=Cluster(binary,Path(d),size=5,tls=False,pipeline=True); es=[]
        def emit(kind,**x):
            item=dict(kind=kind,t_ns=monotonic_ns(),**x)
            print(json.dumps(item,sort_keys=True,separators=(",",":")),file=sink,flush=True); es.append(item)
        try:
            emit("begin",voters=5,binary_sha256=digest(binary),driver_sha256=digest(__file__),
                 helper_sha256=digest(root/"tests/velocity_pipeline_live.py"))
            old,idx=c.initialize()
            # Any mutation error, including a transport failure, stops this run. No retry.
            seed=c.ok(old,update(1,7,rid=guard(idx+48,501)))
            a=c.agree(old,7); check(a["index"]==seed["index"],"unexpected seed frontier")
            emit("seed",leader=old,term=seed["term"],index=a["index"],rows=a["rows"])
            c.stop(old); emit("kill",voter=old)
            n=c.elect(); new=n["id"]; emit("new_leader",leader=new,term=n["term"],index=n["applied_index"],last_kind=n["log"][-1]["kind"])
            c.start(old); s=c.caught(old,n["applied_index"]); emit("rejoin",voter=old,term=s["term"],role=s["role"],index=s["applied_index"])
            rr=c.request(old,QUERY); emit("redirect",request=QUERY,target=old,code=rr.get("code"),ok=rr.get("ok"),
                                          term=rr.get("term"),hint=rr.get("leader_id"))
            check(rr.get("code")=="NOT_LEADER" and rr.get("ok") is False and rr.get("leader_id")==new
                  and rr.get("term")==n["term"],"unexpected redirect; no retry")
            qr=c.ok(new,QUERY); emit("repeat_read",request=QUERY,target=new,term=qr["term"],index=qr["index"],
                                     read_path=qr["read_path"],rows=qr["result"]["rows"])
            check(qr["result"]["rows"]==[[1,7]] and qr["read_path"]=="quorum" and qr["term"]==n["term"]
                  and qr["index"]==n["applied_index"],"bad redirected read; no write")
            wr=c.ok(new,update(1,11,rid=guard(qr["index"]+48,502)))
            emit("new_write",target=new,term=wr["term"],index=wr["index"],affected=wr["result"]["affected"])
            fr=c.ok(new,QUERY); vs=[]
            for member in c.ports:
                state=c.caught(member,wr["index"]); check(not state["engine"]["data_hash_error"],"engine hash failed")
                vs.append(dict(id=member,term=state["term"],role=state["role"],commit=state["commit_index"],
                               applied=state["applied_index"],hash=state["engine"]["data_sha256"]))
            emit("final",term=fr["term"],index=fr["index"],rows=fr["result"]["rows"],read_path=fr["read_path"],voters=vs)
            last=dict(kind="complete",t_ns=monotonic_ns()); summary=verify(es+[last]); emit("complete")
            print(json.dumps(summary,sort_keys=True))
        except BaseException as e:
            emit("failed",exception=type(e).__name__); raise
        finally: c.dispose()

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__); sub=p.add_subparsers(dest="action",required=True)
    s=sub.add_parser("live"); s.add_argument("--source-root",type=Path,required=True)
    s.add_argument("--binary",type=Path,required=True); s.add_argument("--out",type=Path,required=True)
    sub.add_parser("inspect-failure").add_argument("capture",type=Path)
    sub.add_parser("verify").add_argument("capture",type=Path)
    arg=p.parse_args()
    if arg.action=="live": live(arg)
    elif arg.action=="inspect-failure": print(json.dumps(inspect_capture(arg.capture),sort_keys=True))
    else: print(json.dumps(verify([json.loads(l) for l in arg.capture.read_text().splitlines()]),sort_keys=True))
