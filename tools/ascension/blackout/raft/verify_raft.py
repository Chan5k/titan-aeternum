#!/usr/bin/env python3
"""Offline gate for BLACKOUT pipelined fault evidence. Also replay via the SQL oracle."""
import argparse
from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path
import re


def require(ok, why):
    if not ok:
        raise ValueError(why)


def verify(rows, n):
    ids = set(range(1, n + 1))
    start, end = rows[0], rows[-1]
    require(n in (3, 5) and start["kind"] == "run" and start["voter_count"] == n
            and end["kind"] == "complete", "wrong topology or missing terminal record")
    digest = start["binary_sha256"]
    require(re.fullmatch("[0-9a-f]{64}", digest) and digest == end["binary_sha256"],
            "missing or changed executable")
    require(sum(r["kind"] in {"run", "complete"} for r in rows) == 2
            and not any(r["kind"] == "failure" for r in rows), "failed or concatenated run")
    ops = [r for r in rows if r["kind"] == "op"]
    require([r["seq"] for r in ops] == list(range(1, end["operations"] + 1)), "operation count")
    for x in ops:
        require(x["end_ns"] > x["start_ns"] > 0 and x["voter"] in ids, "timing or voter")
        if x["label"] == "minority_staged":
            require(x["outcome"] == "ambiguous" and x["response"] is None, "minority response")
        else:
            require(x["outcome"] == "ack" and x["response"]["ok"] is True, "non-acknowledgment")
    def one(kind, label):
        found = [r for r in rows if r["kind"] == kind and r.get("label") == label]
        require(len(found) == 1, "expected exactly one " + label)
        return found[0]

    stages = ("seed", "migrated", "delayed", "healed", "caught", "replaced", "retried", "reopened")
    fronts = [r for r in rows if r["kind"] == "frontier"]
    require(tuple(f["phase"] for f in fronts) == stages, "missing or reordered barriers")
    f = dict(zip(stages, fronts, strict=True))
    snaps = {}
    for i, row in enumerate(rows):
        if row["kind"] != "frontier":
            continue
        p = row["phase"]
        op = rows[i - 1]
        require(op["kind"] == "op" and op["label"] == "snapshot"
                and op["phase"] == p and op["seq"] == row["seqof"]
                and op["response"]["read_path"] == "quorum", "quorum snapshot linkage")
        vs = row["voters"]
        require(len(vs) == n and {s["id"] for s in vs} == ids
                and [s["id"] for s in vs if s["role"] == "leader"] == [op["voter"]],
                "membership or leader")
        for s in vs:
            require(s["raft_pipeline"] is True and s["group_max"] == 1
                    and s["incremental_sql"] is True and s["incremental_metadata"] is (p != "seed"),
                    "topology or format")
            require(s["term"] == op["response"]["term"]
                    and s["last_log_index"] == s["commit_index"] == s["applied_index"] ==
                    op["response"]["index"], "frontier divergence")
            require(re.fullmatch("[a-f0-9]{64}", s["data_sha256"]), "invalid image digest")
        require(len({(v["data_sha256"], v["deduplicated"]) for v in vs}) == 1,
                "divergent digests or receipt counters")
        snaps[p] = op["response"]["result"]["rows"]
    for a, b in (("seed","migrated"), ("caught","replaced"), ("retried","reopened")):
        require(snaps[a] == snaps[b] and f[a]["voters"][0]["data_sha256"] ==
                f[b]["voters"][0]["data_sha256"], "unexpected data change " + b)
    migration = one("fault", "migration")
    require(set(migration["migrated"]) == ids and len(migration["migrated"]) == n,
            "missing offline migration")
    delayed = one("fault", "delays")
    leader = delayed["leader"]
    require(leader in ids and {d["id"] for d in delayed["links"]} == ids - {leader}
            and all(d["observed"]["id"] == leader and d["observed"]["outgoing"]["delay_ms"] == 40 for d in delayed["links"]), "delay controls")
    peers = one("fault", "stream")["peers"]
    require({p["id"] for p in peers} == ids - {leader}, "stream peer set")
    windows = [p["pipeline"] for p in peers]
    require(all(x["frames_written"] > 0 and x["tx_frame_bytes"] > 0 and x["rx_frame_bytes"] > 0
                and x["invalid"] == 0 and 1 <= x["peak_depth"] <= x["depth_limit"] == 4
                and 0 < x["peak_bytes"] <= x["byte_limit"] == 3*1024*1024 for x in windows)
            and max(x["peak_depth"] for x in windows) > 1, "stream overlap or bounds")
    burst = [x for x in ops if x["phase"] == "load"]
    require(len(burst) == 8 and len({x["response"]["index"] for x in burst}) == 8
            and len({x["request"]["guarded_request_id"] for x in burst}) == 8
            and all(x["response"]["result"]["affected"] == 1 for x in burst)
            and max(x["start_ns"] for x in burst) < min(x["end_ns"] for x in burst),
            "concurrent guarded burst")
    drop = one("fault", "drop")
    require(drop["before"]["id"] == drop["after"]["id"] != leader
            and drop["before"]["outgoing"]["drop_pct"] == drop["after"]["outgoing"]["drop_pct"] == 100
            and drop["after"]["dropped"] > drop["before"]["dropped"]
            and one("op","during_drop")["response"]["index"] > drop["lag_index"],
            "no observed drop and majority progress")
    lag = one("fault", "install")
    require(one("fault","kill_follower")["exit_code"] == -9 and lag["voter"] != leader and lag["voter"] == one("fault","kill_follower")["voter"]
            and lag["before"] < lag["snapshot_index"] == lag["cut"] < lag["tail"]
            and lag["applied_index"] >= lag["tail"] and lag["retained_log_entries"] >= 1
            and lag["event"]["kind"] == "snapshot-installed" and lag["event"]["node"] == lag["voter"],
            "missing snapshot and suffix")
    for label in ("index_old", "index_new"):
        read = one("op", label)["response"]
        require(read["read_path"] == "quorum" and any(
            x["operator"] == "Unique Index Scan" for x in read["result"]["plan"]),
            "unproven index lookup")
    require(not one("op","index_old")["response"]["result"]["rows"]
            and len(one("op","index_new")["response"]["result"]["rows"]) == 1, "UNIQUE ownership")
    a = one("op","minority_staged")
    prior = f["caught"]["voters"][0]["commit_index"]
    require(a["staged_index"] == prior + 1 and prior == a["committed_index"] == a["applied_index"]
            and a["voter"] == leader and a["pending"] == 1 and a["no_bytes"] is True
            and {x["id"] for x in a["links"]} == ids - {leader}
            and all(x["in_blocked"] and x["out_blocked"] for x in a["links"]), "minority safety")
    new = one("fault","replacement")
    require(new["exit_code"] == -9 and new["old"] == leader and new["leader"] in ids - {leader} and new["term"] > a["staged_term"]
            and f["caught"]["seqof"] < a["seq"] < f["replaced"]["seqof"],
            "leader not replaced")
    for v in f["replaced"]["voters"]:
        require(any(e["index"] == a["staged_index"] and e["term"] == new["term"]
                    and e["committed"] for e in v["log"]), "missing conflicting committed prefix")
    retry = one("op","minority_retry")
    again = one("op","post_restart_retry")
    require(f["replaced"]["seqof"] < retry["seq"] < f["retried"]["seqof"] < again["seq"] <
            f["reopened"]["seqof"] and a["request"] == retry["request"] == again["request"]
            and retry["response"]["result"]["affected"] == again["response"]["result"]["affected"] == 1
            and snaps["retried"] != snaps["replaced"], "retry ordering or identity")
    restart = one("fault", "cold_restart")
    require(set(restart["stopped"]) == set(restart["reopened"]) == ids
            and all(x == -9 for x in restart["exit_codes"]) and len(restart["exit_codes"]) == n
            and f["reopened"]["voters"][0]["term"] > f["retried"]["voters"][0]["term"],
            "incomplete cold restart")
    for label in ("snapshot_catchup", "leader_replacement", "full_restart"):
        r = one("recovery", label)
        require(0 < r["start_ns"] < r["end_ns"], "unmeasured recovery")
    return {"voters": n, "operations": len(ops), "barriers": len(fronts),
            "maximum_observed_depth": max(x["peak_depth"] for x in windows),
            "binary_sha256": digest, "final_index": f["reopened"]["voters"][0]["commit_index"]}


def tamper_checks(rows, n):
    for kind, label, key, bad in [
        ("op","minority_staged","no_bytes",False),
        ("fault","replacement","term",0),
        ("fault","install","retained_log_entries",0),
        ("fault","cold_restart","stopped",[]),
        ("op","post_restart_retry","request",{}),
        ("fault","delays","links",[]),
        ("fault","stream","peers",[]),
        ("op","during_drop","voter",0),
        ("complete",None,"operations",0),
    ]:
        bad_rows = deepcopy(rows)
        next(r for r in bad_rows if r["kind"] == kind and r.get("label") == label)[key] = bad
        try:
            verify(bad_rows, n)
        except ValueError:
            continue
        raise RuntimeError(f"tamper test accepted {kind}/{label}/{key}")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("events", type=Path)
    p.add_argument("--voters", required=True, choices=(3,5), type=int)
    args = p.parse_args()
    raw = args.events.read_bytes()
    trace = [json.loads(x) for x in raw.splitlines()]
    result = verify(trace, args.voters)
    tamper_checks(trace, args.voters)
    print(json.dumps({**result, "trace_sha256":sha256(raw).hexdigest(),
                      "rejected_mutations":9, "sql_oracle_required_separately":True}, sort_keys=True))
