#!/usr/bin/env python3
"""Independent, offline observer of velocity_execution_probe raw data; stdlib only."""
from copy import deepcopy
from hashlib import sha256
import json
from math import ceil
from pathlib import Path
import sys


def check(ok, label):
    if not ok:
        raise ValueError(label)


def lines(file):
    return [json.loads(row) for row in file.read_text().splitlines()]


def quantiles(xs):
    check(xs and all(x>0 for x in xs), "nonpositive sample")
    ordered = sorted(xs)
    get = lambda p: round(ordered[ceil(len(xs)*p)-1]/1000, 3)
    return dict(n=len(xs), p50_us=get(.5), p95_us=get(.95), p99_us=get(.99),
                p999_us=get(.999), max_us=get(1))


def verify_wire(trace, entry):
    enabled = entry["mode"] == "on"
    check([x["check"] for x in trace] ==
          ["native","point","fold","counters","controls","replacement"], "wrong wire sequence")
    env, point, fold, counters, controls, replacement = trace
    check(env["sha256"] == entry["sha256"] and env["prepared"] is enabled and
          env["incremental"] is True and env["voters"]==3 and env["network"]=="loopback"
          and env["durability"]=="default", "experiment mismatch")
    stats = counters["prepared_reads"]
    if enabled:
        check(stats["hits"]==88 and stats["indexed"]==67 and stats["aggregates"]==23
              and stats["prepared"]==2 and stats["fallback"]==0 and stats["resident"]==2
              and controls["prepared_reads"]["invalidated"]==2, "plan counters")
    else:
        check(stats is None and controls["prepared_reads"] is None, "control unexpectedly on")
    check(controls["scope_denied"]=="UNAUTHORIZED" and controls["type_error"]=="incompatible comparison"
          and controls["committed"]==[[999,"row1"]] and controls["rebound"]==[[27,"new"]], "controls")
    check(replacement["leader"]!=counters["leader"] and replacement["last_verified"]==[[0,None]]
          and replacement["kill_reaped_to_two_valid_reads_ns"]>0, "replacement")
    check(point["sql"]=="SELECT amount, label FROM ledger WHERE id=$1"
          and fold["sql"]=="SELECT COUNT(*), SUM(amount) FROM ledger WHERE amount >= $1",
          "wrong SQL")
    result={}
    for run,n in [(point,64),(fold,20)]:
        check(run["n"]==10000 and run["warmups"]==3 and len(run["client_wall_ns"])==n
              and len(run["observations"])==n+3, "missing samples")
        for j,o in enumerate(run["observations"]):
            if run is point:
                param = j*419%10000
                expected = [[param%127-63 if param%7 else None, "row"+str(param)]]
                columns = ["amount","label"]
            else:
                param = 13-j
                hits = [i%127-63 for i in range(10000) if i%7 and i%127-63>=param]
                expected = [[len(hits),sum(hits)]]
                columns = ["count","sum"]
            check(o["read_path"]=="quorum" and o["index"]==counters["index"]
                  and o["param"]==param and o["columns"]==columns and
                  json.dumps(o["rows"])==json.dumps(expected), "query semantics")
            check(o["elapsed_ns"]>0 and (j<3 or o["elapsed_ns"]==run["client_wall_ns"][j-3]),
                  "broken sample alignment")
        result[run["check"]]=dict(first_ns=run["observations"][0]["elapsed_ns"],
                                  **quantiles(run["client_wall_ns"]))
    check(point["last_plan"][1]["operator"]=="Primary Key Index Scan", "wrong access")
    check(fold["last_plan"][0]["operator"]==("Batch Aggregate" if enabled else "Hash Aggregate"),
          "wrong fold")
    return result


def verify_engine(trace, entry):
    enabled = entry["mode"]=="on"
    seq = ["sql_is_read","reader_scope_check","json_result_encoding",
           "parameterized_indexed_read","filtered_count_sum"]
    check([r["case"] for r in trace[1:-1]]==seq and trace[0]["rows"]==10000 and
          trace[0]["aggregate_expected"]==[3424,129865] and trace[0]["prepared_env"]==str(int(enabled)),
          "engine configuration")
    stats = trace[-1]["final_plan_cache"]
    if enabled:
        check(stats["indexed"]==2305 and stats["aggregates"]==36 and stats["hits"]==2339,
              "unaccounted engine read")
    else:
        check(stats is None, "control cache on")
    result={}
    for r in trace[1:-1]:
        n=1 if r["case"]=="filtered_count_sum" else 64
        check(r["warmup_batches"]==3 and len(r["batch_ns"])==32 and r["iterations_per_sample"]==n,
              "incomplete batches")
        result[r["case"]]=quantiles([x/n for x in r["batch_ns"]])
    return result


def audit(folder):
    env=json.loads((folder/"environment.json").read_text())
    entries=lines(folder/"index.jsonl")
    expected = [(i,mode,kind) for i in range(env["rounds"])
                for mode in (["base","off","on"] if i%2==0 else ["on","off","base"])
                for kind in ["engine","wire"]]
    check(env["rounds"]>=1 and [(e["trial"],e["mode"],e["kind"]) for e in entries]==expected,
          "incomplete or reordered trials")
    binary={}
    result=[]
    rejects=0
    for e in entries:
        name=f"{e['trial']}-{e['mode']}-{e['kind']}.jsonl"
        path=folder/name
        check(e["file"]==name and e["trace_sha256"]==sha256(path.read_bytes()).hexdigest(),
              "trace identity")
        key=(e["mode"]=="base",e["kind"])
        check(binary.setdefault(key,e["sha256"])==e["sha256"],"different executable")
        trace=lines(path)
        if e["kind"]=="wire":
            q=verify_wire(trace,e)
            if e["mode"]=="on":
                for pos,field,value in [(1,"observations",[]),(3,"prepared_reads",{"hits":0}),
                                        (4,"scope_denied","allowed"),(5,"leader",trace[3]["leader"])]:
                    changed=deepcopy(trace)
                    changed[pos][field]=value
                    try:
                        verify_wire(changed,e)
                    except ValueError:
                        rejects+=1
                    else:
                        raise ValueError("negative control accepted")
                changed=deepcopy(trace)
                changed[2]["observations"][-1]["rows"][0][1]+=1
                try:
                    verify_wire(changed,e)
                except ValueError:
                    rejects+=1
                else:
                    raise ValueError("wrong aggregate accepted")
        else:
            q=verify_engine(trace,e)
        result.append(dict(file=name,quantiles=q))
    return dict(negative_controls_rejected=rejects, units="us, nearest rank, engine samples are batch means",
                cases=result)


if __name__=="__main__":
    if len(sys.argv)!=2:
        raise SystemExit("usage: velocity_execution_integrity.py REPEATS_DIRECTORY")
    print(json.dumps(audit(Path(sys.argv[1])),indent=2,sort_keys=True))
