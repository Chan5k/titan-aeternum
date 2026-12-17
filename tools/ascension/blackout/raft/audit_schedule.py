#!/usr/bin/env python3
"""Audit the coverage of the planned trials, independently of SQL reply replay."""
from collections import Counter
import gzip
import json
from pathlib import Path
import sys


def check(ok, reason):
    if not ok:
        raise ValueError(reason)


def audit_faults(rows):
    by_phase = {}
    for row in rows:
        by_phase.setdefault(row["phase"], []).append(row)
    check(list(by_phase) == ["seed","migrated","delay","load","delayed","drop","healed",
                             "install","caught","minority","replaced","retried","reopened"], "phases")
    elections = [(r["phase"],r["index"]) for r in rows if r["kind"] == "election"]
    check(elections == [("seed",1),("migrated",6),("replaced",22),("reopened",24)], "elections")
    ops = [r for r in rows if r["kind"] == "op"]
    check(len(ops) == 32, "operation count")
    for label, src, dest in (("retry_migrated","seed","migrated"), ("retry_installed","install","install")):
        retries = [o for o in ops if o["label"] == label]
        check(len(retries) == 1, "missing receipt challenge")
        retry = retries[0]
        check(retry["phase"] == dest and retry["request"].get("guarded_request_id") and
              any(o["phase"] == src and o["label"] == "insert" and o["seq"] < retry["seq"]
                  and o["request"] == retry["request"] for o in ops), "retained identity")
    burst = [x for x in ops if x["phase"] == "load"]
    samples = [s for s in rows if s["kind"] == "sample" and s["phase"] == "load"]
    spans = [s for s in rows if s["kind"] == "window" and s["phase"] == "load"]
    check(len(samples) == 2 and len(spans) == 1 and len(burst) == 8
          and samples[0]["at_ns"] <= spans[0]["start_ns"] == min(x["start_ns"] for x in burst)
          and samples[1]["at_ns"] >= spans[0]["end_ns"] == max(x["end_ns"] for x in burst),
          "measurement envelope")
    leader = burst[0]["voter"]
    ids = set(range(1,rows[0]["voter_count"]+1))
    for sample in samples:
        check(len(sample["voter_status"]) == len(ids) and {s["id"] for s in sample["voter_status"]} == ids
              and all(any(p["id"] == leader and p["outgoing"]["delay_ms"] == 40
                          for p in s["peers"]) for s in sample["voter_status"] if s["id"] != leader),
              "follower delay")
    front = {s["phase"]:s for s in rows if s["kind"] == "frontier"}
    drop = next(x for x in rows if x.get("label") == "drop")
    check(next(x for x in ops if x["label"] == "during_drop")["response"]["index"] == drop["lag_index"]+1
          and front["delayed"]["voters"][0]["commit_index"] == drop["lag_index"], "drop index")
    lag = next(x for x in rows if x.get("label") == "install")
    check(lag["before"] == front["healed"]["voters"][0]["commit_index"]
          and lag["before"] < lag["snapshot_index"] == lag["cut"] == lag["event"]["commit"] < lag["tail"]
          and next(x for x in ops if x["label"] == "suffix")["response"]["index"] == lag["tail"],
          "snapshot cut")
    return {"scenario":"faults","operations":len(ops),"voters":len(ids)}


def audit_soak(records):
    labels = Counter()
    end = w = initial = first = last = None
    replay = []
    idx = count = 0
    for row in records:
        check(not end, "data after result")
        key = row["kind"]
        if initial is None:
            initial = row
            check(key == "run" and row["cycle_floor_ms"] == 100, "run identity")
        if key == "op":
            count += 1
            idx = max(idx, row["response"]["index"])
            if row["phase"] == "load":
                labels[row["label"]] += 1
                first = min(first or row["start_ns"],row["start_ns"])
                last = max(last or row["end_ns"],row["end_ns"])
            elif row["label"] in ("add","expired","retry") and row["phase"] != "warmup":
                replay.append((row["phase"], row["label"], row["request"]))
        if key == "sample":
            check(all(v["applied_index"] == v["commit_index"] == v["last_log_index"] ==
                      v["engine"]["applied_index"] == idx for v in row["voter_status"])
                  and len({v["engine"]["data_sha256"] for v in row["voter_status"]}) == 1,
                  "sample frontier")
        if key == "election":
            idx = row["index"]
        if key == "window":
            check(w is None, "duplicate window")
            w = row
        if key == "complete":
            end = row
    check(end and w and first is not None and w["start_ns"] <= first <= last <= w["end_ns"] and
          end["applied_index"] == idx and end["operations"] == count, "measurement envelope")
    rounds = w["cycles"]
    txs = (rounds+15)//16
    ddl = (rounds+127)//128
    expected = Counter({k:rounds for k in ("insert","retag","delete","expired","retry","unique","retry_unique")})
    expected.update(add=5*rounds, point=4*rounds+2*txs, secondary=3*rounds, aggregate=2*rounds,
                    begin=txs, private_add=txs, private_read=txs, commit=(txs+1)//2, rollback=txs//2,
                    snapshot=txs, create_aux=ddl, drop_aux=ddl)
    check(labels == expected, "load shape")
    check([(p,k) for p,k,_ in replay] == [("seed","add"), ("seed","retry"),
          ("migrated","retry"), ("drain","add"), ("restart","retry"), ("restart","expired")]
          and replay[0][2] == replay[1][2] == replay[2][2] == replay[5][2]
          and replay[3][2] == replay[4][2], "guarded replay schedule")
    return {"scenario":"paced","voters":initial["voter_count"],"cycles":rounds,
            "load_attempts":sum(labels.values()),"operations":count,"txs":txs,"schema_cycles":ddl}


if __name__ == "__main__":
    path = Path(sys.argv[1])
    if path.suffix == ".gz":
        with gzip.open(path,"rt") as source:
            result = audit_soak(map(json.loads,source))
    else:
        with path.open() as source:
            result = audit_faults(list(map(json.loads,source)))
    print(json.dumps(result,sort_keys=True))
