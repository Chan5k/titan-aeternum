#!/usr/bin/env python3
"""Exercise the paced-run gate on private in-memory changes, never the source capture."""
import argparse
import gzip
import json
from pathlib import Path
from verify_soak import verify


def fail_closed(path, voters, seconds):
    def records():
        with gzip.open(path, "rt", encoding="utf-8") as capture:
            yield from map(json.loads, capture)

    # Keep only the operation fields consumed by verify_soak. This is not a
    # SQL verifier: the independent oracle still receives the unmodified file.
    events = [
        {k: row[k] for k in ("kind","seq","outcome","phase","label")}
        if row["kind"] == "op" else row for row in records()
    ]
    baseline = verify(iter(events), voters, seconds)

    def matches(kind, **fields):
        return [r for r in events if r["kind"] == kind and
                all(r.get(k) == v for k,v in fields.items())]

    def unique(kind, **fields):
        (r,) = matches(kind, **fields)
        return r

    rejected = {}
    def challenge(name, target, key, change, reason):
        old = target[key]
        if change == old:
            raise RuntimeError(f"unmodified negative: {name}")
        target[key] = change
        try:
            verify(iter(events), voters, seconds)
        except ValueError as err:
            if str(err) != reason:
                raise
            rejected[name] = str(err)
        else:
            raise RuntimeError(f"accepted negative: {name}")
        finally:
            target[key] = old

    final = unique("complete")
    load = unique("window")
    before, *_, after = matches("sample", phase="load")
    first = next(v for v in before["voter_status"] if v["role"] == "leader")
    last = next(v for v in after["voter_status"] if v["role"] == "leader")
    point = next(v for v in after["voter_status"] if v["role"] == "follower")
    stop = unique("fault", label="cold_restart")
    peer = last["peers"][0]["pipeline"]
    challenge("changed executable", final, "binary_sha256", "", "incomplete run or changed binary")
    challenge("aborted run", final, "kind", "failure", "aborted campaign")
    challenge("short span", load, "end_ns", load["start_ns"] + seconds*10**9-1, "incomplete measured interval")
    challenge("overstated cycles", load, "cycles", load["cycles"]+1, "incorrect pacing")
    challenge("missing migration", matches("migration")[0], "returncode", 1, "offline migration failure")
    challenge("member absent", stop, "stopped", stop["stopped"][1:], "incomplete migration or restart")
    challenge("divergent post-reopen", unique("frontier",phase="restart")["voters"][0],
              "data_sha256", "", "missing or divergent barriers")
    challenge("ambiguous response", matches("op",phase="load")[0], "outcome", "ambiguous", "bad operation")
    challenge("short telemetry", after, "voter_status", [last], "invalid telemetry")
    for title, obj, key, change in (
        ("blocked maintenance",point["maintenance"],"poisoned",True),
        ("engine not migrated",point["engine"],"incremental_metadata",False),
        ("unexpected batching",last["group_commit"],"max_commands",2),
        ("replacement during run",point,"term",point["term"]+1),
        ("nonstreaming leader",last,"raft_pipeline",False)
    ):
        challenge(title,obj,key,change,"configuration, leadership or maintenance violation")
    challenge("publication stalled",last["maintenance"],"published",
              first["maintenance"]["published"],"missing per-voter progress")
    challenge("worker stall",last["parallel_reads"],"completed",
              first["parallel_reads"]["completed"],"worker or prepared path missing")
    challenge("cache stall",last["engine"]["prepared_reads"],"hits",
              first["engine"]["prepared_reads"]["hits"],"worker or prepared path missing")
    for title, key, change in (("bad completion","invalid",1),("too deep","peak_depth",5),
                               ("too many bytes","peak_bytes",3*1024*1024+1)):
        challenge(title,peer,key,change,"pipeline progress or bounds")
    if baseline != verify(iter(events), voters, seconds):
        raise RuntimeError("negative tests changed control")
    return {"scenario":"paced","voters":voters,"operations":baseline["operations"],
            "rejected_mutations":len(rejected),"reasons":rejected}


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("events", type=Path)
    p.add_argument("--voters", type=int, required=True, choices=(3,5))
    p.add_argument("--seconds", type=int, required=True)
    args = p.parse_args()
    print(json.dumps(fail_closed(args.events,args.voters,args.seconds),sort_keys=True))
