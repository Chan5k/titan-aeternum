#!/usr/bin/env python3
"""Check a trace from the fixed native checkpoint drill, not arbitrary SQL or authenticity."""

from collections import Counter, OrderedDict
import hashlib
import json
from pathlib import Path
import re
import sqlite3
import sys


VOTERS = (1, 2, 3)
CAPACITY = 128
# Old harness asserted last_log_index live but did not serialize it.
LEGACY_SHA = "fc150a9c0d6764dfdae449e9e177d47f9bc2c3010c1e744ec925bb5716af46b5"
FAULTS = {
    "fail_publish": (1, None),
    "fail_sync": (1, None),
    "pause_sync": (-9, None),
    "pause": (0, "SIGTERM"),
    "pause_retire": (0, "SIGINT"),
}
ADOPT_ON_INTERRUPTION = {"fail_sync", "pause_sync", "pause_retire"}
CREATE = "CREATE TABLE ledger (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL, label TEXT UNIQUE)"
SEED = "INSERT INTO ledger VALUES (?,?,?),(?,?,?),(?,?,?),(?,?,?)"
INSERT = "INSERT INTO ledger VALUES (?,?,?)"
DELETE = "DELETE FROM ledger WHERE id=?"
RENAME = "UPDATE ledger SET label=?, balance=balance+? WHERE id=?"
ADD = "UPDATE ledger SET balance=balance+? WHERE id=?"
SELECT = "SELECT id, balance, label FROM ledger"
SCAN = SELECT + " ORDER BY id"
LOOKUPS = [
    (field, key, operator)
    for field, keys, operator in (
        ("id", range(1, 6), "Primary Key Index Scan"),
        ("label", ("alpha", "beta", "gamma", "delta", "omega"), "Unique Index Scan"),
    )
    for key in keys
]
READS = {SCAN: 0, SELECT + " WHERE id=?": 1, SELECT + " WHERE label=?": 1}
WRITES = {CREATE: 0, SEED: 12, INSERT: 3, DELETE: 1, RENAME: 3, ADD: 2}

# Ordered milestone inventory is deliberately tied to the executable fixture.
EXPECTED = [
    ("begin", None), ("election", None), ("state", "transferred_alpha_deleted_beta"),
    ("pressure", None), ("paused", "publish"), ("idle_peer_traffic", "publish"),
    ("state", "publish_during"), ("overlap", "publish"), ("published", "publish"),
    ("state", "published_restart_before"), ("canonical", "published_restart"),
    ("election", None), ("state", "published_restart_after"),
    ("paused", "leader_loss"), ("state", "leader_loss_during"), ("overlap", "leader_loss"),
    ("killed_during_copy", None), ("canonical", "failed_leader_before_raft_replay"),
    ("election", None), ("state", "survivors"), ("state", "rejoined"),
    ("paused", "cancel"), ("state", "cancel_during"), ("overlap", "cancel"),
    ("cancelled", None), ("paused", "retry"), ("state", "retry_during"), ("overlap", "retry"),
    ("state", "during_retirement"), ("retiring", None), ("published", "retry"),
    ("state", "retry_restart_before"), ("canonical", "retry_restart"), ("election", None),
    ("state", "retry_restart_after"),
]
for _marker in FAULTS:
    EXPECTED.extend([
        ("paused", _marker), ("state", _marker + "_during"), ("overlap", _marker),
        ("interruption", _marker), ("canonical", _marker + "_before_raft_replay"),
        ("state", _marker + "_reopened"),
    ])
EXPECTED.extend([
    ("state", "final"), ("canonical", "pre_debt"), ("election", None),
    ("state", "precommit_refusal"), ("debt_refusal", None),
    ("state", "committed_despite_follower_debt"),
    *(("automatic_checkpoint", voter) for voter in VOTERS),
    ("state", "final_debt_drain"), ("canonical", "final"), ("complete", None),
])
EXPECTED_RETRIES = Counter({
    ("delete_cached", "retained"): 1, ("prior_boundary", "expired"): 1,
    ("prior_boundary", "retained"): 2, ("cross_cut", "expired"): 1,
    ("cross_cut", "retained"): 1, ("recovered", "expired"): 1,
    ("recovered", "retained"): 2, ("new_leader", "expired"): 1,
    ("new_leader", "retained"): 1, ("after_cancel", "retained"): 1,
    **{(marker + "_retry", "retained"): 1 for marker in FAULTS},
    ("final", "retained"): 1, ("final", "expired"): 1,
})


def require(ok, label):
    if not ok:
        raise ValueError(label)


def equal(a, b):
    # JSON bools and numbers must not compare equal.
    return json.dumps(a, sort_keys=True) == json.dumps(b, sort_keys=True)


def obj(items):
    result = dict(items)
    require(len(items) == len(result), "duplicate JSON key")
    return result


def digest(value):
    return isinstance(value, str) and re.fullmatch(r"[a-f0-9]{64}", value) is not None


def result_semantics(reply):
    r = dict(reply["result"])
    if "plan" in r:
        r["plan"] = [{k: v for k, v in p.items() if k != "elapsed_us"} for p in r["plan"]]
    return r


def request_mode(req):
    modern = "guarded_request_id" in req
    legacy = "request_id" in req
    require(not (modern and legacy), "ambiguous request identities")
    need = {"type", "sql", "params"}
    if modern:
        need.add("guarded_request_id")
        x = re.fullmatch(r"r1\.([1-9][0-9]*)\.([0-9a-f]{32})", req["guarded_request_id"])
        require(x is not None, "malformed fixture guard")
        require(set(req) == need, "extra guard request fields")
        return "guarded", req["guarded_request_id"], (int(x[1]), int(x[2], 16))
    if legacy:
        need.add("request_id")
    require(set(req) == need, "extra request fields")
    return ("legacy", req["request_id"], None) if legacy else ("untagged", None, None)


def sql_args(req, allowed):
    sql = req["sql"]
    args = req["params"]
    require(sql in allowed and isinstance(args, list) and len(args) == allowed[sql]
            and all(type(x) in (str, int) for x in args), "unrecognized fixture SQL or arguments")
    return sql, args


def rows_for(db, req):
    sql, args = sql_args(req, READS)
    return [list(row) for row in db.execute(sql, args)]


def stage_tag(e):
    if e["check"] == "interruption":
        return e["marker"]
    if e["check"] == "automatic_checkpoint":
        return e["voter"]
    return e.get("stage")


def audit(path):
    return audit_bytes(Path(path).read_bytes())


def audit_bytes(raw):
    events = [json.loads(line, object_pairs_hook=obj) for line in raw.splitlines()]
    require(events and events[-1]["check"] == "complete" and events[-1]["status"] == "passed",
            "incomplete run")
    require(b'"token"' not in raw, "unexpected secrets in evidence")
    sequence = [(e["check"], stage_tag(e)) for e in events if e["check"] not in ("rpc", "write", "retry")]
    require(sequence == EXPECTED, "missing, duplicate or reordered milestone")
    sha = hashlib.sha256(raw).hexdigest()
    begin = events[0]
    require(sha == LEGACY_SHA or begin.get("trace_schema") == 2, "missing or unknown trace schema")
    require(digest(begin["binary_sha256"]) and digest(begin["oracle_sha256"]), "invalid executable digest")
    summary = dict(sha256=sha, bytes=len(raw), binary_sha256=begin["binary_sha256"],
                   oracle_sha256=begin["oracle_sha256"], events=Counter(e["check"] for e in events),
                   index=events[-1]["final_index"], captures=[])
    with sqlite3.connect(":memory:") as db:
        return check_history(db, events, summary, legacy=(sha == LEGACY_SHA))


def check_history(db, events, summary, *, legacy):
    index = term = leader = last_ack = compares = physical = 0
    dead = None
    pending = None
    debt_request = None
    debt_index = None
    queries = []
    cuts = {}
    controls = {}
    overlap = {}
    interruptions = {}
    histories = {}
    retained = OrderedDict()
    retry_inventory = Counter()
    pressure_inventory = Counter()
    began_pressure = False
    deduplicated = 0
    annotating = ("write", "retry")
    for e in events:
        k = e["check"]
        if pending is not None:
            require(k in annotating, "committed SQL is missing its write/retry witness")
        if k == "begin":
            continue
        if k == "election":
            require(not queries and e["leader"] in VOTERS and e["index"] == index + 1
                    and e["term"] > term and e["leader"] != dead
                    and e["kind"] == "noop" and e["request"] is None, "invalid election frontier")
            index, term, leader = e["index"], e["term"], e["leader"]
        elif k == "rpc":
            req, resp = e["request"], e["response"]
            require(last_ack < e["sent_ns"] <= e["received_ns"] and resp["term"] == term
                    and e["voter"] == leader, "wrong leader, term or client clock")
            last_ack = e["received_ns"]
            mode, identity, guard = request_mode(req)
            if req["type"] == "query":
                require(resp["index"] == index and resp["read_path"] == "quorum"
                        and resp["ok"] is True and mode == "untagged", "nonquorum or stale response")
                require(equal(resp["result"]["rows"], rows_for(db, req)), "query rows differ from independent replay")
                queries.append(e)
            else:
                require(req["type"] == "sql" and not queries and resp["index"] == index + 1,
                        "gap in command prefix or missing read witness")
                index += 1
                sql, args = sql_args(req, WRITES)
                key = (mode, identity)
                original = histories.get(key)
                if original is None:
                    require(resp["ok"] is True, "unexpected failure of a fresh write")
                    if mode == "guarded":
                        require(guard == (index, index), "fresh guard identity does not bind to commit")
                    if mode == "legacy":
                        require(identity == f"b2-{index}", "legacy ID does not bind to commit")
                    changed = max(0, db.execute(sql, args).rowcount)
                    require(equal(resp["result"]["affected"], changed), "incorrect fresh write effect")
                    if identity is not None:
                        histories[key] = (index, req, result_semantics(resp))
                        retained[key] = None
                        if len(retained) > CAPACITY:
                            retained.popitem(last=False)
                    pending = ("write", e, mode, None)
                else:
                    require(mode == "guarded" and equal(req, original[1]) and guard[0] < index,
                            "retry changed original identity or request")
                    disposition = "retained" if key in retained else "expired"
                    if disposition == "retained":
                        require(resp["ok"] is True and equal(result_semantics(resp), original[2]),
                                "cached outcome differs from original")
                    else:
                        require(resp["ok"] is False and resp["code"] == "REQUEST_EXPIRED",
                                "evicted guard was not refused")
                    pending = ("retry", e, disposition, original)
        elif k in annotating:
            require(pending is not None and pending[0] == k, "duplicate, missing or mismatched SQL witness")
            _, rpc, mode, original = pending
            pending = None
            req, resp = rpc["request"], rpc["response"]
            require(equal(e["request"], req) and e["voter"] == leader, "SQL witness request mismatch")
            if k == "write":
                require(e["index"] == index and e["term"] == term and e["mode"] == mode
                        and equal(e["affected"], resp["result"]["affected"]),
                        "write witness index, mode or effect mismatch")
                if e["stage"] == "pressure":
                    require(not began_pressure, "pressure write follows pressure summary")
                    pressure_inventory[mode] += 1
                if debt_request is not None:
                    require(e["stage"] == "after_debt" and index == debt_index + 1
                            and equal(req, debt_request), "refused request was not next committed identity")
                    debt_request = None
                else:
                    require(e["stage"] != "after_debt", "missing debt-refusal witness")
            else:
                require(e["original_index"] == original[0] and equal(e["first_result"], original[2])
                        and equal(e["reply"], resp) and mode == e["disposition"]
                        and digest(e["before_digest"]) and e["before_digest"] == e["after_digest"]
                        and e["deduplicated_before"] == deduplicated
                        and e["deduplicated_after"] == deduplicated + (mode == "retained"),
                        "retry witness disagrees with guard history or durable outcome")
                deduplicated += (mode == "retained")
                retry_inventory[e["stage"], mode] += 1
        elif k == "pressure":
            require(e["capacity"] == CAPACITY and pressure_inventory == {
                mode: e[mode] for mode in ("guarded", "legacy", "untagged")
            } == {"guarded": 66, "legacy": 66, "untagged": 66}, "incorrect receipt pressure")
            began_pressure = True
        elif k == "state":
            want = [list(row) for row in db.execute(SCAN)]
            require(e["index"] == index and e["voter"] == leader and e["read_path"] == "quorum"
                    and equal(e["expected"], want) and equal(e["rows"], want), "logical divergence")
            require(len(queries) == 1 + len(LOOKUPS) and queries[0]["request"]["sql"] == SCAN,
                    "missing or duplicate quorum observation")
            for (field, key, operator), q, obs in zip(LOOKUPS, queries[1:], e["lookups"], strict=True):
                expected_req = {"type": "query", "sql": SELECT + f" WHERE {field}=?", "params": [key]}
                require(equal(q["request"], expected_req) and equal(obs, {
                    "field": field, "value": key, "operator": operator,
                    "rows": q["response"]["result"]["rows"], "read_path": "quorum", "index": index,
                }) and any(p["operator"] == operator and p["actual_rows"] == len(obs["rows"])
                           for p in q["response"]["result"]["plan"]), "indexed quorum observation mismatch")
            queries.clear()
            voter_ids = set(VOTERS) - ({dead} if e["stage"] == "survivors" else set())
            require([v["id"] for v in e["voters"]] == sorted(voter_ids)
                    and all(v["applied_index"] == v["commit_index"] == index
                            and v["deduplicated"] == deduplicated and digest(v["data_sha256"])
                            for v in e["voters"])
                    and len({(v["data_sha256"], v["version"], v["writes"]) for v in e["voters"]}) == 1,
                    "missing, duplicate or divergent voter observation")
            if e["stage"] == "rejoined":
                dead = None
        elif k == "paused":
            stage = e["stage"]
            require(e["voter"] in VOTERS and e["index"] == index and e["at_ns"] > last_ack
                    and (e["voter"] == leader if stage not in FAULTS else e["voter"] != leader),
                    "pause boundary or voter")
            m, prev, cap, ack = e["maintenance"], e["before"], e["captured"], e["ack"]
            require(ack["accepted"] is True and ack["completed"] is False and ack["id"] == m["active_id"]
                    and m["state"] == "building" and m["poisoned"] is False
                    and m["applied_index"] == m["commit_index"] == index
                    and cap["store"] == prev["store"] and cap["epoch"] == prev["epoch"] + 1
                    and cap["checkpoint_id"] == prev["checkpoint_id"] and cap["pages_sha256"] == prev["pages_sha256"]
                    and cap["sealed"] == prev["sealed"] + 1 and cap["active"] != prev["active"]
                    and cap["first"] == m["capture_sequence"] + 1
                    and e["manual_response"]["ok"] is False
                    and e["manual_response"]["code"] == "MAINTENANCE_BUSY", "invalid paused capture")
            controls[stage] = e
        elif k == "idle_peer_traffic":
            p = controls["publish"]
            require(e["index"] == index == p["index"] and e["leader"] == leader and e["term"] == term
                    and set(e["before"]) == set(e["after"])
                    == {f"{a}->{b}" for a in VOTERS for b in VOTERS if a != b and leader in (a, b)}
                    and all(e["after"][k] >= v + 2 for k, v in e["before"].items()),
                    "missing idle peer progress")
        elif k == "overlap":
            stage = e["stage"]
            p = controls[stage]
            reads = mutations = 0
            require(e["at_ns"] > last_ack and e["from_index"] == p["index"] and e["to_index"] == index,
                    "overlap timestamp or frontier")
            for rpc in events:
                if rpc["check"] != "rpc" or not p["at_ns"] < rpc["sent_ns"] <= rpc["received_ns"] < e["at_ns"]:
                    continue
                request, response = rpc["request"], rpc["response"]
                if request["type"] == "query":
                    reads += response["read_path"] == "quorum"
                elif response["ok"] and "guarded_request_id" in request:
                    mutations += int(request["guarded_request_id"].split(".")[1]) == response["index"]
            wm, em, wal = p["maintenance"], e["maintenance"], e["wal"]
            require(e["voter"] == p["voter"] and wm["active_id"] == em["active_id"]
                    and wm["captures"] == em["captures"] and wm["published"] == em["published"]
                    and em["state"] == "building" and em["applied_index"] == em["commit_index"] == index
                    and reads == e["quorum_rounds"] == 11 and mutations == e["fresh_guarded_mutations"] == 2
                    and wal["frames"] == index - p["index"] == wal["last"] - wal["first"] + 1
                    and wal["first"] == p["captured"]["first"] and wal["last"] == em["sequence"]
                    and wal["payload_and_framing_bytes"] > 0 and digest(wal["sha256"]), "invalid overlap")
            overlap[stage] = e
            summary["captures"].append(dict(name=stage, voter=e["voter"], fresh_mutations=mutations,
                                             quorum_reads=reads, frames=wal["frames"]))
        elif k in ("published", "interruption"):
            stage = stage_tag(e)
            p, o, selector = controls[stage], overlap[stage], e["selector"]
            require(e["voter"] == p["voter"] and e["index"] == index, "wrong publication or interruption frontier")
            if k == "interruption":
                require((e["exit_code"], e["shutdown_signal"]) == FAULTS[stage]
                        and digest(e["log_tail_sha256"]), "wrong fault or shutdown outcome")
                interruptions[stage] = (e["exit_code"], e["shutdown_signal"])
            else:
                m = e["maintenance"]
                last = m["last"]
                require(last["retire_ns"] >= last["destruction_ns"] + last["cleanup_ns"]
                        and last["runtime_swap_ns"] <= last["publish_ns"]
                        and last["retained_suffix_frames"] == o["wal"]["frames"]
                        and last["retained_suffix_bytes"] == o["wal"]["payload_and_framing_bytes"]
                        and last["durable_sequence"] == o["wal"]["last"]
                        and last["capture_applied_index"] == p["index"]
                        and last["prepublish_applied_index"] == o["to_index"]
                        and last["id"] == p["ack"]["id"] and last["failure"] is None
                        and last["cleanup_pending"] is False
                        and m["retirement_count"] == 0 and m["published"] == p["maintenance"]["published"] + 1,
                        "timing or suffix inconsistency")
            if k == "published" or stage in ADOPT_ON_INTERRUPTION:
                cap = p["captured"]
                require(selector["store"] == cap["store"] and selector["epoch"] == cap["epoch"] + 1
                        and selector["active"] == cap["active"] and selector["first"] == cap["first"]
                        and selector["sealed"] == 0 and selector["checkpoint_sequence"] + 1 == cap["first"]
                        and selector["checkpoint_id"] != cap["checkpoint_id"]
                        and digest(selector["pages_sha256"]), "incorrect new selector")
                cuts[e["voter"]] = (p["index"], selector["pages_sha256"])
            else:
                require(equal(selector, p["captured"]), "pre-selection interruption changed authoritative cut")
        elif k == "killed_during_copy":
            dead = controls["leader_loss"]["voter"]
            require(e["signal"] == 9 and e["voter"] == dead == leader
                    and e["index"] == index and e["term"] == term, "missing leader kill witness")
        elif k == "cancelled":
            p = controls["cancel"]
            m = e["maintenance"]
            require(e["voter"] == p["voter"] and e["index"] == index
                    and m["cancelled"] == p["maintenance"]["cancelled"] + 1
                    and m["published"] == p["maintenance"]["published"]
                    and m["last"]["id"] == p["ack"]["id"]
                    and m["last"]["failure"] == "cancelled", "wrong cancellation outcome")
        elif k == "retiring":
            p = controls["retry"]
            m = e["maintenance"]
            require(e["voter"] == p["voter"] and e["index"] == index == overlap["retry"]["to_index"] + 2
                    and m["state"] == "retiring" and m["active_id"] == p["ack"]["id"]
                    and m["retirement_count"] == m["limits"]["retire_limit"] == 1
                    and 0 < m["retirement_bytes"] <= m["reserved_bytes"] <= m["limits"]["retire_bytes"]
                    and len(e["refusals"]) == 3 and all(
                        r["ok"] is False and r["code"] == "MAINTENANCE_BUSY" for r in e["refusals"]),
                    "unbounded retirement or missing refusal")
        elif k == "canonical":
            stage = e["stage"]
            want = VOTERS
            if stage == "failed_leader_before_raft_replay":
                want = (dead,)
            else:
                for fault in FAULTS:
                    if stage == fault + "_before_raft_replay":
                        want = (controls[fault]["voter"],)
            require(e["index"] == index and tuple(v["voter"] for v in e["voters"]) == want
                    and e["bytes"] > 0 and digest(e["synchronous_legacy_sha256"]), "canonical frontier or voter inventory")
            for v in e["voters"]:
                require(v["snapshot_sha256"] == e["synchronous_legacy_sha256"] and v["bytes"] == e["bytes"]
                        and v["index"] == index, "canonical divergence")
                compares += 1
                fields = {"capture_index", "synchronous_v3_pages_sha256", "selected_pages_sha256"}
                if v["voter"] in cuts:
                    cut, pages = cuts[v["voter"]]
                    require(fields <= set(v) and v["capture_index"] == cut
                            and v["selected_pages_sha256"] == v["synchronous_v3_pages_sha256"] == pages,
                            "missing or divergent physical comparison")
                    physical += 1
                else:
                    require(not fields.intersection(v), "unexpected physical comparison")
        elif k == "debt_refusal":
            require(e["index"] == index and len(e["waiting"]) == len(VOTERS)
                    and e["reply"]["ok"] is False and e["reply"]["code"] == "BUSY"
                    and e["reply"]["reason"] == "MAINTENANCE_DEBT" and e["reply"]["proposed"] is False
                    and "index" not in e["reply"], "invalid debt refusal")
            for voter, m in zip(VOTERS, e["waiting"], strict=True):
                require(m["state"] == "building" and m["captures"] == 1
                        and m["debt_bytes"] >= m["limits"]["max_debt_bytes"] == 1
                        and m["applied_index"] == m["commit_index"] == index and m["term"] == term
                        and m["leader_id"] == leader and m["role"] == ("leader" if voter == leader else "follower"),
                        "debt wait witness mismatch")
            if not legacy:
                before, after = e.get("proposal_before"), e.get("proposal_after")
                require(isinstance(before, dict) and isinstance(after, dict),
                        "missing debt proposal frontier")
                for key, value in {
                    "last_log_index": index, "applied_index": index, "commit_index": index,
                    "term": term, "leader_id": leader,
                }.items():
                    require(before[key] == after[key] == value, "debt refusal changed proposal frontier")
                require(before["admission_refusals"] == 0 and after["admission_refusals"] == 1,
                        "debt refusal counter mismatch")
            debt_index, debt_request = index, e["request"]
            mode, _, guard = request_mode(debt_request)
            require(debt_request["type"] == "sql" and mode == "guarded"
                    and guard == (index + 1, index + 1), "invalid refused guard identity")
        elif k == "automatic_checkpoint":
            m, selector = e["maintenance"], e["selector"]
            require(debt_request is None and e["index"] == index == debt_index + 1
                    and m["applied_index"] == m["commit_index"] == index and m["state"] == "idle"
                    and m["published"] >= 2 and m["debt_bytes"] == 0
                    and m["last"]["capture_applied_index"] == index
                    and selector["checkpoint_sequence"] == m["sequence"] and selector["sealed"] == 0
                    and digest(selector["pages_sha256"]), "invalid automatic completion")
            cuts[e["voter"]] = (index, selector["pages_sha256"])
        else:  # Exact milestone inventory leaves only 'complete'.
            require(k == "complete" and e["final_index"] == index and e["term"] == term and e["leader"] == leader
                    and equal(e["rows"], [list(row) for row in db.execute(SCAN)]),
                    "final result disagrees with independent replay")
    require(not queries and pending is None and debt_request is None and retry_inventory == EXPECTED_RETRIES
            and compares == 18, "incomplete read, retry, debt or snapshot witness")
    summary.update(canonical_comparisons=compares, physical_comparisons=physical, interruptions=interruptions,
                   held_guarded_mutations=sum(x["fresh_mutations"] for x in summary["captures"]),
                   held_quorum_reads=sum(x["quorum_reads"] for x in summary["captures"]))
    return summary


if __name__ == "__main__":
    print(json.dumps(audit(sys.argv[1]), sort_keys=True, indent=2))
