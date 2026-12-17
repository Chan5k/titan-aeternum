#!/usr/bin/env python3
"""Functional co-existence smoke, not a latency or throughput benchmark.

Starts fresh disposable native loopback voters. Warm V3 state, stop the voters,
migrate the existing stores to V4, restart with the requested cumulative feature
set, verify guarded mixed traffic and quorum effects, and reopen. A three-voter
arm also replaces its leader. No production cluster or credentials are read.
"""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
import json
import os
from pathlib import Path
import socket
import subprocess as sp
import sys
import tempfile


def note(event, **fields):
    print(json.dumps({"check":event,**fields},sort_keys=True),flush=True)


def check(ok, why):
    if not ok:
        raise RuntimeError(why)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-root",required=True,type=Path)
    parser.add_argument("--binary",required=True,type=Path)
    parser.add_argument("--work-parent",required=True,type=Path)
    parser.add_argument("--through",type=int,choices=(2,3,4,5,6),default=6)
    parser.add_argument("--voters",type=int,choices=(1,3),required=True)
    parser.add_argument("--without-workers",action="store_true",help="exercise prepared path independently")
    parser.add_argument("--generation",action="store_true",help="exercise a background checkpoint on V4 plus the selected modes")
    parser.add_argument("--saturate-receipts",action="store_true",help="exercise guarded FIFO eviction after the initial reopen")
    args=parser.parse_args()
    args.binary=args.binary.resolve(strict=True)
    sys.path.insert(0,str(args.source_root.resolve(strict=True)/"tests"))
    from core_qualification_guarded_live import PrivateCluster,guard

    class Stack(PrivateCluster):
        def __init__(self, binary, root):
            super().__init__(binary,root)
            self.options={"TITAN_INCREMENTAL_SQL":"1"}
            if args.voters==1:
                self.ports={1:self.ports[1]}
                self.peers=f"1=127.0.0.1:{self.ports[1]}"

        def env(self):
            env={k:v for k,v in os.environ.items() if not k.upper().startswith("TITAN_")}
            return {**env,**self.options,"TITAN_TOKEN":self.admin,"TITAN_PEER_TOKEN":self.peer}

        def start(self,i):
            check(i not in self.processes,"unexpected duplicate voter")
            with (self.root/f"voter-{i}.log").open("ab") as log:
                self.processes[i]=sp.Popen([str(self.binary),"--id",str(i),"--peers",self.peers,
                     "--data",str(self.root/f"voter-{i}")],env=self.env(),stdin=sp.DEVNULL,
                     stdout=log,stderr=log)

        def migrate(self,i):
            result=sp.run([str(self.binary),"migrate-metadata","--data",str(self.root/f"voter-{i}")],
                          env=self.env(),stdin=sp.DEVNULL,capture_output=True,timeout=20)
            check(result.returncode==0,f"offline V4 migration failed on fixture voter {i}")
            note("migrated",voter=i)

        def frontier(self,leader,phase):
            s=self.status(leader)
            check(s and s["role"]=="leader" and s["engine"]["incremental_metadata"] is True,
                  f"not the V4 leader at {phase}")
            if args.through>=5 and not args.without_workers:
                check(s["parallel_reads"]["workers"]==2,"read workers not enabled")
            if args.through>=6:
                check(isinstance(s["engine"]["prepared_reads"],dict),"prepared cache not enabled")
            i=s["applied_index"]
            digests={self.caught(v,i)["engine"]["data_sha256"] for v in self.processes}
            check(len(digests)==1,"logical voter digests diverged")
            note("frontier",phase=phase,leader=leader,term=s["term"],index=i,data_sha256=next(iter(digests)),
                 group_commit=s.get("group_commit"),parallel_reads=s.get("parallel_reads"),
                 prepared_reads=s["engine"].get("prepared_reads"))
            return s, next(iter(digests))

    def scalar(c,i,k,expected):
        seen=c.ok(i,{"type":"query","sql":"SELECT balance FROM ledger WHERE id=?","params":[k]})
        check(seen["read_path"]=="quorum" and seen["result"]["rows"]==[[expected]],
              "wrong or non-quorum indexed read")
        return seen["index"]

    def totals(c,i,expected):
        seen=c.ok(i,{"type":"query","sql":"SELECT COUNT(*), SUM(balance) FROM ledger WHERE id > ?",
                     "params":[0]})
        check(seen["read_path"]=="quorum" and seen["result"]["rows"]==[[len(expected),sum(expected.values())]],
              "wrong or non-quorum filtered aggregate")

    note("begin",binary_sha256=sha256(args.binary.read_bytes()).hexdigest(),
         role="disposable loopback functional smoke",through=args.through,voters=args.voters,
         without_workers=args.without_workers,generation=args.generation)
    with tempfile.TemporaryDirectory(prefix="velocity-stack-",dir=args.work_parent.resolve(strict=True)) as tmp:
        c=Stack(args.binary,Path(tmp))
        try:
            for i in c.ports:c.start(i)
            lead=c.elect()["id"]
            c.ok(lead,{"type":"sql","sql":"CREATE TABLE ledger (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL)"})
            c.ok(lead,{"type":"sql","sql":"INSERT INTO ledger VALUES (1,0),(2,0),(3,0),(4,0)"})
            index=scalar(c,lead,1,0)
            for i in c.ports:c.caught(i,index)
            for i in c.ports:c.stop(i)
            for i in c.ports:c.migrate(i)
            if args.through>=3 and args.voters==1:
                c.options.update(TITAN_GROUP_MAX_COMMANDS="8",TITAN_GROUP_WAIT_US="10000")
            if args.through>=4 and args.voters==3:
                c.options["TITAN_RAFT_PIPELINE"]="1"
            if args.through>=5 and not args.without_workers:
                # This is a successful composition check, not a backpressure test.
                # Match admission to the maximum eight tick-independent read callers.
                c.options.update(TITAN_QUERY_WORKERS="2",TITAN_QUERY_LIMIT="8")
            if args.through>=6:
                c.options["TITAN_PREPARED_READS"]="1"
            if args.generation:
                c.options.update(TITAN_CHECKPOINT_MODE="background",TITAN_CHECKPOINT_ALLOW_MIGRATION="1")
            for i in c.ports:c.start(i)
            lead=c.elect()["id"]
            c.options.pop("TITAN_CHECKPOINT_ALLOW_MIGRATION",None)
            ready,_=c.frontier(lead,"migrated")
            deadline=ready["applied_index"]+126
            writes=[{"type":"sql","sql":"UPDATE ledger SET balance=balance+1 WHERE id=?",
                     "params":[1+j%4],"guarded_request_id":guard(deadline,10000+j)}
                    for j in range(32)]
            with ThreadPoolExecutor(max_workers=8) as pool:
                replies=list(pool.map(lambda req:c.ok(lead,req),writes))
            idx=[v["index"] for v in replies]
            check(len(set(idx))==32 and all(v["result"]["affected"]==1 for v in replies),
                 "write acknowledgement count/index wrong")
            expected=Counter(q["params"][0] for q in writes)
            duplicate={"type":"sql","sql":"UPDATE ledger SET balance=balance+7 WHERE id=?",
                       "params":[1],"guarded_request_id":guard(deadline,19000)}
            with ThreadPoolExecutor(max_workers=4) as pool:
                observed=list(pool.map(lambda _:c.ok(lead,duplicate),range(4)))
            check(all(v["result"]["affected"]==1 for v in observed),"retained duplicate outcome changed")
            expected[1]+=7
            # The concurrent four replies may be grouped, or split by actual queue scheduling.
            # Either way, only one +7 effect is allowed. Group-level membership is tested separately.
            note("same-id-concurrent",retries=4,distinct_return_indexes=len({v["index"] for v in observed}))
            # Retry acknowledged IDs before and after restart, never count them as extra effects.
            for j in (0,15,31):c.ok(lead,writes[j])
            with ThreadPoolExecutor(max_workers=8) as pool:
                for i in pool.map(lambda k:scalar(c,lead,k,expected[k]),list(sorted(expected))*4):
                    check(i>=max(idx),"read returned a pre-ACK index")
            totals(c,lead,expected)
            after,digest=c.frontier(lead,"acknowledged")
            if args.through>=3 and args.voters==1:
                group=after["group_commit"]
                check(group["commands"]>group["engine_frames"]>0,
                      "enabled grouping never combined multiple effects durably")
            if args.through>=4 and args.voters==3:
                pipeline=[p["pipeline"] for p in after["peers"] if p.get("pipeline")]
                check(pipeline and all(x["frames_written"]>0 and x["peak_depth"]<=x["depth_limit"]
                                       for x in pipeline),"enabled bounded pipeline never carried real requests")
                note("pipeline-witness",links=pipeline)
            if args.through>=5 and not args.without_workers:
                check(after["parallel_reads"]["completed"]>0,"enabled workers never served a read")
            if args.through>=6 and args.without_workers:
                check(after["engine"]["prepared_reads"]["hits"]>0,"prepared fast path never reused a plan")
            if args.generation:
                current=c.ok(lead,{"type":"maintenance_status"})["result"]
                check(current["generations_enabled"] and current["execution"]=="background-generation",
                      "expected opt-in background generation on existing migrated V4 store")
                physical=current["sequence"]
                request=c.ok(lead,{"type":"engine_checkpoint"})["result"]
                check(request["accepted"] and not request["completed"],"expected true background acceptance")
                def selected():
                    m=c.ok(lead,{"type":"maintenance_status"})["result"]
                    last=m.get("last") or {}
                    return m if last.get("id")==request["id"] and last.get("complete_ns") is not None else None
                confirmed=c.until(selected,"engine checkpoint publication and retirement")
                check(confirmed["last"]["failure"] is None and confirmed["checkpoint_sequence"]==physical,
                      "wrong or failed physical checkpoint publication")
                note("selected-checkpoint",physical_sequence=physical,raft_applied=after["applied_index"],
                     published=confirmed["published"],cleanup_pending=confirmed["cleanup_pending"])
            if args.voters==3:
                old=lead;c.stop(old);lead=c.elect()["id"]
                check(lead!=old,"expected another leader")
                c.ok(lead,writes[0])
                totals(c,lead,expected)
                c.start(old)
                _,v=c.frontier(lead,"former-leader-rejoined")
                check(v==digest,"logical state changed during leader replacement")
            for i in c.ports:c.stop(i)
            for i in c.ports:c.start(i)
            lead=c.elect()["id"]
            c.ok(lead,writes[-1])
            totals(c,lead,expected)
            current,end=c.frontier(lead,"full-reopen")
            check(end==digest,"logical state changed across reopen/retry")
            extra=0
            if args.saturate_receipts:
                next_id=20000
                last=None
                # More than the retained FIFO capacity on one fresh V4 fixture.
                for _ in range(9):
                    front=c.status(lead)["applied_index"]
                    reqs=[{"type":"sql","sql":"UPDATE ledger SET balance=balance+1 WHERE id=?",
                           "params":[2],"guarded_request_id":guard(front+80,next_id+j)} for j in range(16)]
                    with ThreadPoolExecutor(max_workers=8) as pool:
                        acks=list(pool.map(lambda req:c.ok(lead,req),reqs))
                    check(all(q["result"]["affected"]==1 for q in acks),"extra guarded effect failed")
                    extra+=len(reqs);next_id+=len(reqs);last=reqs[-1]
                expected[2]+=extra
                expired=c.request(lead,writes[0])
                check(expired.get("ok") is False and expired.get("code")=="REQUEST_EXPIRED",
                      "evicted old identity accepted after guarded deadline")
                c.ok(lead,last)
                totals(c,lead,expected)
                _,before=c.frontier(lead,"receipt-fifo-evicted")
                for i in c.ports:c.stop(i)
                for i in c.ports:c.start(i)
                lead=c.elect()["id"]
                expired=c.request(lead,writes[0])
                check(expired.get("ok") is False and expired.get("code")=="REQUEST_EXPIRED",
                      "evicted old identity accepted after cold reopen")
                c.ok(lead,last)
                totals(c,lead,expected)
                _,end=c.frontier(lead,"receipt-fifo-reopen")
                check(before==end,"V4 receipt FIFO replay changed committed data")
            note("complete",fresh_guarded_mutations=len(idx)+1+extra,rows=sorted(expected.items()),
                 data_sha256=end,saturated_fifo=args.saturate_receipts)
        finally:
            c.dispose()


if __name__=="__main__":
    main()
