#!/usr/bin/env python3
"""Independent consistency check for a completed live transcript, not a substitute for re-execution."""
from collections import Counter
import hashlib
import json
from pathlib import Path
import sys


def require(ok, label):
    if not ok:
        raise ValueError(label)


def audit(path):
    raw = Path(path).read_bytes()
    events = [json.loads(line) for line in raw.splitlines()]
    require(events[0]["check"] == "begin" and events[-1]["check"] == "complete"
            and events[-1]["status"] == "passed", "incomplete run")
    require(b'"token"' not in raw, "unexpected secrets in evidence")
    counts = Counter(e["check"] for e in events)
    summary = dict(sha256=hashlib.sha256(raw).hexdigest(), bytes=len(raw),
                   binary_sha256=events[0]["binary_sha256"], oracle_sha256=events[0]["oracle_sha256"],
                   events=counts, index=events[-1]["final_index"], captures=[])
    controls, commands = {}, []
    seen, released = {}, {}
    last_ack = 0
    compares = physical = 0
    for e in events:
        k = e["check"]
        if k == "election":
            commands.append(e["index"])
        elif k == "rpc":
            req, resp = e["request"], e["response"]
            require(last_ack < e["sent_ns"] <= e["received_ns"], "client clock regression")
            last_ack = e["received_ns"]
            if req["type"] == "query":
                require(resp["index"] == len(commands) and resp["read_path"] == "quorum"
                        and resp["ok"] is True, "nonquorum or stale response")
            else:
                commands.append(resp["index"])
        elif k == "paused":
            require(e["index"] == len(commands) and e["at_ns"] > last_ack, "pause boundary")
            controls[e["stage"]] = e
        elif k == "overlap":
            c = controls.pop(e["stage"])
            reads = mutations = 0
            for event in events:
                if event["check"] != "rpc":
                    continue
                request, response = event["request"], event["response"]
                if not (c["at_ns"] < event["sent_ns"] <= event["received_ns"] < e["at_ns"]):
                    continue
                if request["type"] == "query":
                    reads += response["read_path"] == "quorum"
                elif response["ok"] and "guarded_request_id" in request:
                    # Each *fresh* request is guarded through its own commit index.
                    if int(request["guarded_request_id"].split(".")[1]) == response["index"]:
                        mutations += 1
            require(e["voter"] == c["voter"] and c["maintenance"]["active_id"] == e["maintenance"]["active_id"]
                    and reads == e["quorum_rounds"] == 11 and e["fresh_guarded_mutations"] == mutations == 2
                    and e["wal"]["frames"] == len(commands) - c["index"]
                    and e["wal"]["first"] == c["captured"]["first"], "invalid overlap")
            seen[e["stage"]] = (mutations, reads)
            summary["captures"].append(dict(name=e["stage"], voter=e["voter"], fresh_mutations=mutations,
                                             quorum_reads=reads, frames=e["wal"]["frames"]))
        elif k == "published":
            last = e["maintenance"]["last"]
            require(last["retire_ns"] >= last["destruction_ns"] + last["cleanup_ns"]
                    and last["runtime_swap_ns"] <= last["publish_ns"]
                    and last["retained_suffix_frames"] > 0, "timing or suffix inconsistency")
        elif k == "state":
            require(e["expected"] == e["rows"] and e["index"] == len(commands)
                    and all(v["applied_index"] == v["commit_index"] == len(commands)
                            for v in e["voters"]), "logical divergence")
        elif k == "interruption":
            released[e["marker"]] = (e["exit_code"], e["shutdown_signal"])
        elif k == "canonical":
            require(e["index"] == len(commands), "canonical index")
            for v in e["voters"]:
                require(v["snapshot_sha256"] == e["synchronous_legacy_sha256"] and v["bytes"] == e["bytes"]
                        and v["index"] == len(commands), "canonical divergence")
                compares += 1
                if "capture_index" in v:
                    require(v["synchronous_v3_pages_sha256"] == v["selected_pages_sha256"], "physical divergence")
                    physical += 1
    require(released == {"fail_publish": (1,None), "fail_sync": (1,None), "pause_sync": (-9,None),
                         "pause": (0,"SIGTERM"), "pause_retire": (0,"SIGINT")}, "missing fault or shutdown")
    require(not controls and len(seen) == 9 and compares == 18, "expected nine barriers and 18 native snapshots")
    require(commands == list(range(1,summary["index"]+1))
            and counts["write"] + counts["retry"] + counts["election"] == len(commands), "gap in command prefix")
    summary.update(canonical_comparisons=compares, physical_comparisons=physical, interruptions=released,
                   held_guarded_mutations=sum(x[0] for x in seen.values()),
                   held_quorum_reads=sum(x[1] for x in seen.values()))
    return summary


if __name__ == "__main__":
    print(json.dumps(audit(sys.argv[1]), sort_keys=True, indent=2))
