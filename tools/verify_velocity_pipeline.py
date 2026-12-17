#!/usr/bin/env python3
"""Offline check of the fixed pipeline fixture, not a proof of trace authenticity."""
from collections import Counter
import copy
from hashlib import sha256
import json
from pathlib import Path
import re
import sys


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def no_duplicates(pairs):
    require(len(pairs) == len(dict(pairs)), "duplicate JSON key")
    return dict(pairs)


def digest(value):
    return isinstance(value, str) and re.fullmatch("[a-f0-9]{64}", value)


def verify(rows):
    names = """pipeline_begin acknowledged_retry wire_mode_and_legacy uncertain_retry
    lagging_voter_catchup replacement_leader bounded_history_aged expired_ack_on_replacement
    expired_uncertain_on_replacement expired_ack_after_restart expired_uncertain_after_restart
    complete""".split()
    steps = "mixed_retries replace_with_pending uncommitted_suffix_replaced reopened".split()
    require([r["check"] for r in rows] == names + steps * 2 + ["pipeline_complete"],
            "missing or repeated milestones")
    require(digest(rows[0]["binary_sha256"]) and digest(rows[0]["source_sha256"]), "missing hashes")
    require(rows[1]["first_result"] == rows[1]["retry_result"] and rows[2]["mixed_fields"] == "BAD_REQUEST",
            "retry semantics")
    lost, lag, elected = rows[3:6]
    require(lost["client_read_reply"] is False
            and lost["committed_index_at_disconnect"] == lost["applied_index_at_disconnect"]
            < lost["staged_index"] == lost["observed_after_disconnect_index"]
            and lost["observed_rows"] == [[1,7],[2,13],[3,1]], "unconfirmed reply")
    require(lag["prior_index"] < lag["snapshot_index"] < lag["applied_tail_index"]
            and lag["retained_entries"] > 0 and elected["leader"] != elected["old_leader"]
            and elected["term"] > elected["old_term"], "snapshot or takeover")
    observed = rows[6]["observed"]
    require(len(observed) == 129 and [x["index"] for x in observed] ==
            list(range(rows[6]["first_index"], rows[6]["last_index"]+1))
            and all(x["affected"] == 1 for x in observed), "insufficient history pressure")
    final = [[1,7],[2,13],[3,131]]
    for event in rows[7:11]:
        require(event["reply"]["code"] == "REQUEST_EXPIRED" and event["reply"]["ok"] is False
                and event["before_rows"] == event["after_rows"] == final, "expired retry effect")
    done = rows[11]
    require(done["status"] == "passed" and done["rows"] == final
            and done["voter_indexes"] == [done["final_index"]]*3
            and len(done["replica_data_sha256"]) == 3 and digest(done["replica_data_sha256"][0])
            and len(set(done["replica_data_sha256"])) == 1, "guarded restart disagreement")
    for start, n, tls in [(12,3,True),(16,5,False)]:
        initial, promotion, minority, restart = rows[start:start+4]
        for event in rows[start:start+4]:
            require(sorted(event["voters"]) == list(range(1,n+1)) and event["tls"] is tls
                    and event["leader"] in event["voters"] and digest(event["data_sha256"]),
                    "member inventory")
        h = initial["history"]
        require(Counter(x["id"] for x in h) == Counter(list(range(24))*2)
                and sorted(x["index"] for x in h) == list(range(initial["index"]-47, initial["index"]+1)),
                "ordered mixed write coverage")
        for x in h:
            require(type(x["id"]) is int and x["sent_ns"] < x["ack_ns"]
                    and x["mode"] == ("guarded" if x["id"]%2 else "legacy")
                    and type(x["affected"]) is int and x["affected"] == 1
                    and x["term"] == promotion["prior_term"], "mixed request identity")
            # Real-time precedence of non-overlapping native calls.
            require(all(y["ack_ns"] >= x["sent_ns"] or y["index"] < x["index"] for y in h),
                    "history inversion")
        peers = initial["peers"]
        require(len(peers) == n-1 and max(p["peak_depth"] for p in peers)>1, "no overlap")
        for p in peers:
            require(0 < p["connections"] < p["frames_written"] and p["invalid"] == 0
                    and 0 <= p["in_flight"] <= p["peak_depth"] <= p["depth_limit"] == 4
                    and 0 <= p["in_flight_bytes"] <= p["peak_bytes"] <= p["byte_limit"] == 3145728
                    and p["queued"] <= p["dispatch_depth_sum"] <= 4*p["queued"], "transport bounds")
        wire = promotion["wire"]
        require(sorted(s["peer"] for s in wire) == sorted(set(initial["voters"]) - {initial["leader"]})
                and any(2 <= s["after"]["frames_written"] - s["before"]["frames_written"] <= 4
                        and all(s["before"][k] == s["after"][k]
                                for k in ("connections", "generation", "rx_frame_bytes"))
                        for s in wire), "wire overlap not established")
        require(promotion["prior_term"] < promotion["new_term"] == minority["prior_term"] < minority["new_term"]
                and initial["leader"] != promotion["leader"] != minority["leader"]
                and promotion["pending"] >= 2 and len(promotion["depths"]) == n-1
                and 2 <= max(promotion["depths"]) <= 4
                and promotion["retried"] == list(range(promotion["index"]-5,promotion["index"]+1)),
                "replacement not witnessed")
        require(minority["prior_tail"] - minority["prior_commit"] == minority["pending"] == 4
                and minority["prior_commit"] == promotion["index"] < minority["index"] < restart["index"],
                "minority qualification")
        # Every unique request contributes exactly one trit. The post-isolation
        # increment is a separate serial +1. A lost or duplicated write changes
        # at least one of the first thirty digits.
        for event, digits, extra in [(initial,24,0),(promotion,30,0),(minority,30,1),(restart,30,1)]:
            require(event["rows"] == [[1,(3**digits-1)//2+extra]], "observed balance differs from oracle")
        require(restart["data_sha256"] == minority["data_sha256"], "restart digest")
    require(rows[-1]["status"] == "passed", "missing final result")


def audit(raw):
    rows = [json.loads(line, object_pairs_hook=no_duplicates) for line in raw.splitlines()]
    verify(rows)
    controls = {
        "omitted_reopen": lambda r: r.pop(-2),
        "false_unconfirmed_ack": lambda r: r[3].update(client_read_reply=True),
        "declared_late_success": lambda r: r[10]["reply"].update(ok=True),
        "no_stream_reuse": lambda r: r[12]["peers"][0].update(connections=10**9),
        "excessive_pipeline": lambda r: r[16]["peers"][0].update(peak_depth=5),
        "missing_apply": lambda r: r[12]["history"].pop(),
        "duplicate_index": lambda r: r[16]["history"][0].update(index=r[16]["history"][1]["index"]),
        "no_wire_overlap": lambda r: [s["after"].update(s["before"]) for s in r[13]["wire"]],
        "wrong_retry": lambda r: r[17].update(rows=[[1,0]]),
        "minority_commit": lambda r: r[14].update(prior_commit=r[14]["prior_tail"]),
        "regressed_state": lambda r: r[19].update(data_sha256="0"*64),
    }
    for name, change in controls.items():
        altered = copy.deepcopy(rows)
        change(altered)
        try:
            verify(altered)
        except ValueError:
            continue
        raise AssertionError(f"negative control passed: {name}")
    return dict(sha256=sha256(raw).hexdigest(), binary_sha256=rows[0]["binary_sha256"],
                mixed_calls=96, native_milestones=len(rows), rejected_controls=list(controls))


if __name__ == "__main__":
    print(json.dumps(audit(Path(sys.argv[1]).read_bytes()), indent=2))
