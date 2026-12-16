#!/usr/bin/env python3
"""Independent offline checks of pre-change Velocity native benchmark JSONL."""
import argparse
from collections import defaultdict
from hashlib import sha256
import json
from pathlib import Path
import math
import sys


class NonQualification(ValueError):
    """The recorded evidence must not be used as a passing qualification."""


def need(ok, msg):
    if not ok:
        raise NonQualification(msg)


def one(events, name):
    hits = [e for e in events if e["event"] == name]
    need(len(hits) == 1, f"expected exactly one {name} event")
    return hits[0]


def distribution(ns):
    ns = sorted(ns)
    return ({"n": len(ns), "max_ns": ns[-1], **{
        label: ns[math.ceil(q * len(ns) / 1000) - 1]
        for label, q in (("p50_ns", 500), ("p95_ns", 950), ("p99_ns", 990), ("p99_9_ns", 999))
    }} if ns else None)


def timing(row):
    seq = [row[key] for key in ("start_ns", "encoded_ns", "connected_ns",
                                "sent_ns", "received_ns", "ack_ns")]
    need(all(isinstance(x, int) and x >= 0 for x in seq) and seq == sorted(seq),
         "client timing is missing or out of order")
    need(row["ack_latency_ns"] == seq[-1] - seq[0], "ACK delta mismatch")
    need(row["sent_B"] > 0 and row["received_B"] > 0, "missing wire sizes")


def check(events, binary_sha):
    start = one(events, "start")
    need(events[0] is start, "start is not first")
    need(start["binary_sha256"] == binary_sha, "wrong executable checksum")
    need(start["mode"] == "full", "expected native full-checkpoint baseline mode")
    ready = one(events, "ready")
    sample = [e for e in events if e["event"] == "sample"]
    failure = [e for e in events if e["event"] == "failed"]
    if failure:
        need(len(failure) == 1 and events[-1] is failure[0], "bad failure ordering")
        raise NonQualification(f"{len(sample)}/{2*start['pairs']} foreground samples; "
                               f"run reported {failure[0]['reason']}")
    verified = one(events, "verified")
    need(events[-1] is verified, "verified must be last")
    need(len(sample) == 2 * start["pairs"], "incomplete foreground samples")
    seen = defaultdict(int)
    amounts = {}
    last_ack = 0
    by_kind = defaultdict(list)
    for i, row in enumerate(sample):
        timing(row)
        kind = "write" if i % 2 == 0 else "read"
        pair = i // 2 + 1
        need(row["kind"] == kind and row["pair"] == pair, "pairs not sequential")
        need(row["term"] == ready["term"], "leader term drift inside measured phase")
        need(row["index"] == ready["index"] + pair, "SQL/Raft index mismatch")
        need(1 <= row["key"] <= start["rows"] and row["start_ns"] >= last_ack,
             "row outside fixture or overlapping foreground operations")
        last_ack = row["ack_ns"]
        if kind == "write":
            seen[row["key"]] += 1
            base = row["amount"] - seen[row["key"]]
            need(row["affected"] == 1 and amounts.setdefault(row["key"], base) == base,
                 "unexpected indexed mutation")
        else:
            need(row["key"] == sample[i-1]["key"] and row["amount"] == sample[i-1]["amount"]
                 and row["read_path"] == "quorum", "quorum read did not see its preceding mutation")
        by_kind[kind].append(row)

    checkpoints = [e for e in events if e["event"] == "checkpoint_rpc"]
    for row in checkpoints:
        timing(row)
    need([row["after_pair"] for row in checkpoints] == start["checkpoint_after"],
         "different checkpoint trigger schedule")
    stats = verified["summary"]
    need(stats["checkpoint_rpc"] == distribution([x["ack_latency_ns"] for x in checkpoints]),
         "checkpoint distribution mismatch")
    for kind, entries in by_kind.items():
        intersect = [r for r in entries if any(
            r["start_ns"] < x["ack_ns"] and x["start_ns"] < r["ack_ns"]
            for x in checkpoints)]
        inside = sum(any(x["start_ns"] <= r["ack_ns"] < x["ack_ns"] for x in checkpoints)
                     for r in entries)
        need(stats["latency"][kind] == {
            "ack": distribution([r["ack_latency_ns"] for r in entries]),
            "acks_inside_checkpoint_rpc": inside,
            "intersects_checkpoint_rpc": distribution([r["ack_latency_ns"] for r in intersect])},
            f"{kind} distribution/overlap mismatch")
    need(stats["max_foreground_ack_gap_ns"] ==
         max(b["ack_ns"] - a["ack_ns"] for a, b in zip(sample, sample[1:])),
         "max inter-ACK gap mismatch")
    frontier = {e["stage"]:e["voters"] for e in events if e["event"] == "frontier"}
    need(set(frontier)=={"warm","after","restart"}, "missing durable frontier witnesses")
    for stage, voters in frontier.items():
        need({v["voter"] for v in voters} == {1,2,3} and len(voters)==3,
             f"{stage}: wrong voter set")
        need(len({(v["data_sha256"],v["index"],v["term"],v["leader"]) for v in voters}) == 1,
             f"{stage}: conflicting voter frontiers")
    need(frontier["after"][0]["data_sha256"] == frontier["restart"][0]["data_sha256"] ==
         verified["digest"], "logical digest changed across restart/retry")
    replay = one(events,"replay")
    need(replay["replay"]==replay["retained"] and replay["reply_index"] > replay["index"],
         "retained retry witness missing or inconsistent")
    need(replay["observed"]["read_path"] == "quorum" and
         replay["observed"]["result"]["rows"][0][0] == start["rows"],
         "row count changed after reopen")
    return {"rows": start["rows"], "pairs": start["pairs"], "terminal": "verified",
            "digest": verified["digest"], "summary": stats}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary-sha", required=True, help="known SHA-256 of exact tested binary")
    parser.add_argument("trace", type=Path, nargs="+")
    ns = parser.parse_args()
    rc = 0
    for p in ns.trace:
        try:
            raw = p.read_bytes()
            r = check([json.loads(l) for l in raw.splitlines() if l.strip()], ns.binary_sha)
            print(json.dumps({"name": p.name, "sha256": sha256(raw).hexdigest(), **r}, sort_keys=True))
        except (KeyError, ValueError, IndexError, TypeError) as e:
            print(f"{p.name}: NOT QUALIFIED: {e}",file=sys.stderr)
            rc = 2
    return rc


if __name__ == "__main__":
    sys.exit(main())
