#!/usr/bin/env python3
"""Companion to oracle/verify.py. Never uses the server for evidence replay."""
import argparse
from collections import Counter
import gzip
import json
from pathlib import Path
from verify_raft import require


def verify(records, n, seconds):
    labels = Counter()
    samples = []
    fronts = []
    windows = []
    elections = []
    migrations, restart = set(), []
    count = 0
    start = end = None
    for row in records:
        require(not end, "data after result")
        key = row["kind"]
        if start is None:
            start = row
            require(key == "run" and n == row["voter_count"] and seconds == row["seconds"]
                    and row["cycle_floor_ms"] == 100, "run identity")
            continue
        if key == "op":
            count += 1
            require(count == row["seq"] and row["outcome"] in ("ack","rejected"), "bad operation")
            if row["phase"] == "load":
                labels[row["label"]] += 1
        elif key == "sample" and row["phase"] == "load":
            samples.append(row)
        elif key == "window":
            windows.append(row)
        elif key == "frontier":
            fronts.append(row)
        elif key == "migration":
            require(row["returncode"] == 0, "offline migration failure")
            migrations.add(row["voter"])
        elif key == "election":
            elections.append(row)
        elif key == "complete":
            end = row
        elif key == "fault" and row["label"] == "cold_restart":
            restart.append(row)
        elif key == "failure":
            raise ValueError("aborted campaign")
    require(end and end["operations"] == count and start["binary_sha256"] == end["binary_sha256"],
            "incomplete run or changed binary")
    require(len(windows) == 1 and len(samples) >= 2 and len(elections) == 3, "missing window or elections")
    w = windows[0]
    elapsed = w["end_ns"] - w["start_ns"]
    require(elapsed == end["elapsed_load_ns"] and elapsed >= seconds * 10**9
            and samples[0]["at_ns"] <= w["start_ns"] < w["end_ns"] <= samples[-1]["at_ns"]
            and all(0 < b["at_ns"] - a["at_ns"] <= 20*10**9 for a,b in zip(samples,samples[1:])),
            "incomplete measured interval")
    require(1 <= w["cycles"] == end["cycles"] <= 1 + elapsed // 100_000_000, "incorrect pacing")
    require(all(labels[k] > 0 for k in ("add","insert","retag","delete","point","secondary",
            "aggregate","expired","retry","unique","retry_unique","commit","rollback",
            "create_aux","drop_aux")), "missing mixed workload")
    ids = set(range(1,n+1))
    require(migrations == ids and len(restart) == 1 and set(restart[0]["stopped"]) == ids
            and restart[0]["exit_codes"] == [-9]*n, "incomplete migration or restart")
    require([f["phase"] for f in fronts] == ["seed","migrated","warmup","drain","restart"]
            and len({v["data_sha256"] for f in fronts[-2:] for v in f["voters"]}) == 1,
            "missing or divergent barriers")
    leader = elections[1]["leader"]
    for s in samples:
        require(s["free_bytes"] >= 256*1024**2 and len(s["voter_status"]) == n
                and {v["id"] for v in s["voter_status"]} == ids, "invalid telemetry")
        for v in s["voter_status"]:
            m = v["maintenance"]
            require(v["term"] == elections[1]["term"] and v["boot_id"] == 2 and v["role"] ==
                    ("leader" if v["id"] == leader else "follower")
                    and v["raft_pipeline"] and v["group_commit"]["max_commands"] == 1
                    and v["engine"]["incremental_metadata"] and v["engine"]["incremental_sql"]
                    and v["parallel_reads"]["workers"] == 2 and m["mode"] == "background"
                    and m["generations_enabled"] and not m["poisoned"] and not m["failed"],
                    "configuration, leadership or maintenance violation")
    initial, final = [{s["id"]:s for s in t["voter_status"]} for t in (samples[0],samples[-1])]
    pubs = []
    for i in sorted(ids):
        a,b = initial[i], final[i]
        pubs.append(b["maintenance"]["published"] - a["maintenance"]["published"])
        require(a["pid"] == b["pid"] and pubs[-1] > 0 and
                b["replication_tx_frame_bytes"] > a["replication_tx_frame_bytes"], "missing per-voter progress")
    a,b = initial[leader], final[leader]
    worker = b["parallel_reads"]["completed"] - a["parallel_reads"]["completed"]
    prepared = {key:b["engine"]["prepared_reads"][key] - a["engine"]["prepared_reads"][key]
                for key in ("aggregates","hits")}
    require(worker > 0 and min(prepared.values()) > 0, "worker or prepared path missing")
    old = {peer["id"]:peer["pipeline"] for peer in a["peers"]}
    windows = {peer["id"]:peer["pipeline"] for peer in b["peers"]}
    require(set(windows) == ids - {leader} and max(v["peak_depth"] for v in windows.values()) > 1
            and all(v["invalid"] == 0 and v["peak_depth"] <= v["depth_limit"] == 4 and
                    v["peak_bytes"] <= v["byte_limit"] == 3*1024*1024 and
                    v["frames_written"] > old[i]["frames_written"] for i,v in windows.items()),
            "pipeline progress or bounds")
    return dict(voters=n, operations=count, cycles=w["cycles"], load_ns=elapsed,
                worker_completed=worker, prepared=prepared, publications_by_voter=pubs,
                samples=len(samples), labels=dict(labels), sql_oracle_required_separately=True)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("events", type=Path)
    p.add_argument("--voters", type=int, required=True, choices=(3,5))
    p.add_argument("--seconds", type=int, required=True)
    args = p.parse_args()
    with gzip.open(args.events, "rt") as source:
        print(json.dumps(verify(map(json.loads,source), args.voters, args.seconds), sort_keys=True))
