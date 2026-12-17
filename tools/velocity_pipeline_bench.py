#!/usr/bin/env python3
"""Matched one-, three-, five-voter loopback probe, not a capacity claim."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
import json
import os
from pathlib import Path
import platform
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
from velocity_pipeline_live import Cluster, check, digest, evidence, guard, update
from velocity_native_bench import CLOCK, dist, resources, transact

N, WIDTH = 96, 8


def state(c):
    views = []
    for i in c.processes:
        s = c.status(i)
        check(s is not None, "lost fixture voter")
        views.append(dict(
            voter=i, role=s["role"], leader=s["leader_id"], term=s["term"], applied=s["applied_index"],
            commit=s["commit_index"], tail=s["last_log_index"], raft_sequence=s["storage"]["sequence"],
            engine_sequence=s["engine"]["storage"]["sequence"], digest=s["engine"]["data_sha256"],
            raft_snapshot=s["snapshot_index"], engine_checkpoint=s["engine"]["storage"]["checkpoint_sequence"],
            errors=s["metrics"]["rpc_failures"], replication_tx=s["replication_tx_frame_bytes"],
            matches=[dict(peer=p["id"], match=p["match_index"], pipeline=p["pipeline"]) for p in s["peers"]]
            if s["role"] == "leader" else []))
    return dict(at_ns=CLOCK(), voters=views)


def after_lag(c, leader):
    if len(c.ports) == 1:
        return None
    lag = next(i for i in c.ports if i != leader)
    c.stop(lag)
    for i in range(16):
        tail = c.ok(leader, update(1,1,legacy=f"lag-{i}"))["index"]
    prior = c.status(leader)
    match = next(p["match_index"] for p in prior["peers"] if p["id"] == lag)
    check(match <= tail-16, "laggard progressed while stopped")
    start = CLOCK()
    c.start(lag)
    while True:
        c.alive()
        s = c.status(lag)
        if s and s["applied_index"] >= tail:
            break
        check(CLOCK() - start < 10_000_000_000, "laggard failed to catch up")
        time.sleep(0.002)
    end = CLOCK()
    return dict(peer=lag, before_match=match, goal=tail, applied=s["applied_index"],
                restart_ns=start, observed_ns=end, agreement=c.agree(leader,N+16))


def measure(c):
    leader, index = c.initialize()
    before = state(c)
    start = resources(c)

    def send(i):
        reply, trace = transact(c,leader,update(1,1,rid=guard(index+116,i+1)))
        check(reply["result"]["affected"] == 1, "mutation did not apply")
        return dict(id=i+1, index=reply["index"], term=reply["term"],
                    start=trace["start_ns"], ack=trace["ack_ns"])

    with ThreadPoolExecutor(WIDTH) as clients:
        operations = list(clients.map(send,range(N)))
    stop = resources(c)
    # Observation only, not added to client latency. Capture leader's view of lag
    # immediately after the timed operations, then sample durable storage deltas
    # after requiring followers to drain to the same committed frontier.
    first = state(c)
    for i in c.ports:
        c.caught(i,index+N)
    after = state(c)
    return dict(voters=len(c.ports), pipeline=c.pipeline, leader=leader, start_index=index,
                clock_ticks_s=os.sysconf("SC_CLK_TCK"), before=before, after=after,
                operations=operations, before_cpu=start, after_cpu=stop, first=first,
                agreement=c.agree(leader,N), lag=after_lag(c,leader))


def summarize(row):
    n, leader, index = row["voters"], row["leader"], row["start_index"]
    check(n in (1,3,5) and 1 <= leader <= n and type(row["pipeline"]) is bool, "configuration")
    peers = list(range(1,n+1))
    ops = row["operations"]
    check(sorted(o["id"] for o in ops) == list(range(1,N+1))
          and sorted(o["index"] for o in ops) == list(range(index+1,index+N+1))
          and all(o["ack"] > o["start"] for o in ops), "missing or failed acknowledgments")
    t0,t1 = min(o["start"] for o in ops),max(o["ack"] for o in ops)
    start, stop = row["before_cpu"],row["after_cpu"]
    before, first, after = row["before"],row["first"],row["after"]
    check(before["at_ns"] < start["at_ns"] <= t0 < t1 <= stop["at_ns"] < first["at_ns"] < after["at_ns"],
          "measurement clock order")
    leaders = []
    terms = {o["term"] for o in ops}
    for st in [before,first,after]:
        check([v["voter"] for v in st["voters"]] == peers, "bad voter inventory")
        terms.update(v["term"] for v in st["voters"])
        check([v["voter"] for v in st["voters"] if v["role"]=="leader"] == [leader]
              and all(v["leader"] == leader for v in st["voters"]), "leadership instability")
        l = st["voters"][leader-1]
        leaders.append(l)
        check([m["peer"] for m in l["matches"]] == [i for i in peers if i!=leader], "missing peer")
        for m in l["matches"]:
            p = m["pipeline"]
            check(0 <= m["match"] <= l["tail"] and (p is not None)==row["pipeline"], "peer state")
            if p is not None:
                check(p["peak_depth"]<=p["depth_limit"]==4 and p["peak_bytes"]<=p["byte_limit"]==3145728
                      and p["invalid"]==0, "flow control violation")
    check(len(terms)==1, "term drift")
    for st, frontier in [(before,index),(after,index+N)]:
        check(all(v["applied"]==v["commit"]==v["tail"]==frontier and v["raft_snapshot"]==v["engine_checkpoint"]==0
                  for v in st["voters"]) and len({v["digest"] for v in st["voters"]})==1, "frontier drift")
    check(row["agreement"]["rows"]==[[1,N]] and row["agreement"]["index"]==index+N
          and row["agreement"]["data_sha256"]==leaders[-1]["digest"], "result disagreement")
    lag=row["lag"]
    if n==1:
        check(lag is None,"single voter has no follower")
    else:
        check(lag["before_match"]<=index+N and lag["applied"]==lag["goal"]==index+N+16
              and lag["agreement"]["rows"]==[[1,N+16]] and lag["observed_ns"]>lag["restart_ns"],"invalid catch-up")
    delta = {k:sum(b[k]-a[k] for a,b in zip(before["voters"],after["voters"],strict=True))
             for k in ("engine_sequence","raft_sequence","replication_tx","errors")}
    check(delta["engine_sequence"]==N*n and delta["raft_sequence"]>=N*n
          and (delta["replication_tx"]>0)==(n>1), "durability/replication counters")
    leader_cpu=lambda s: sum(s["voters"][leader-1][k] for k in ("user_ticks","system_ticks"))
    cpu_pct=100*(leader_cpu(stop)-leader_cpu(start))*1e9/row["clock_ticks_s"]/(stop["at_ns"]-start["at_ns"])
    depths={}
    if row["pipeline"]:
        for a,b in zip(leaders[0]["matches"], leaders[2]["matches"],strict=True):
            count=b["pipeline"]["queued"]-a["pipeline"]["queued"]
            depth=b["pipeline"]["dispatch_depth_sum"]-a["pipeline"]["dispatch_depth_sum"]
            check(count<=depth<=4*count and count>0, "dispatch depth drift")
            depths[b["peer"]]=round(depth/count,3)
    return dict(voters=n,pipeline=row["pipeline"],operations=N,clients=WIDTH,
                tps=round(N*1e9/(t1-t0),2),latency=dist([o["ack"]-o["start"] for o in ops]),
                resource_window_ns=stop["at_ns"]-start["at_ns"],leader_cpu_one_core_pct=round(cpu_pct,1),
                peak_rss_KiB_per_voter=[v["memory_KiB"]["VmHWM"] for v in stop["voters"]],
                observed_sync_calls_from_store_deltas=2*(delta["engine_sequence"]+delta["raft_sequence"]),
                replication_bytes_per_s=round(delta["replication_tx"]*1e9/(after["at_ns"]-before["at_ns"])),
                lag_after_clients={m["peer"]:index+N-m["match"] for m in leaders[1]["matches"]},
                dispatch_depth_mean=depths,term_changes=0,storage_and_wire_deltas=delta,
                follower_restart_to_observed_catchup_ns=lag["observed_ns"]-lag["restart_ns"] if lag else None)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path)
    parser.add_argument("--work-parent", type=Path)
    parser.add_argument("--verify", type=Path)
    args = parser.parse_args()
    pairs = [(n,p) for n in (1,3,5) for p in (False,True)]
    if args.verify:
        raw = args.verify.read_bytes()
        rows = [json.loads(line) for line in raw.splitlines()]
        check(rows[0]["check"]=="matched_begin" and rows[-1]["check"]=="matched_complete"
              and [(r["voters"],r["pipeline"]) for r in rows[1:-1]]==pairs
              and all(r["check"]=="matched_trial" for r in rows[1:-1]),"incomplete matched trial")
        print(json.dumps(dict(sha256=sha256(raw).hexdigest(),
                              trials=[summarize(r) for r in rows[1:-1]]),indent=2))
        return
    if not args.binary or not args.work_parent:
        parser.error("--binary and --work-parent required for measurement")
    binary, parent = args.binary.resolve(strict=True),args.work_parent.resolve(strict=True)
    before=digest(binary)
    evidence("matched_begin", binary_sha256=before, source_sha256=digest(__file__),
             platform=platform.machine(), kernel=platform.release(), affinity=len(os.sched_getaffinity(0)),
             load_avg=os.getloadavg(),clients=WIDTH, operations=N)
    for n,p in pairs:
        with tempfile.TemporaryDirectory(prefix="pipeline-probe-",dir=parent) as tmp:
            c=Cluster(binary,Path(tmp),n,pipeline=p)
            try:
                trial=measure(c)
                summarize(trial)
                evidence("matched_trial",**trial)
            finally:
                c.dispose()
    check(digest(binary)==before, "binary changed during probe")
    evidence("matched_complete")


if __name__=="__main__":
    main()
