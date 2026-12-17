#!/usr/bin/env python3
"""Second trace reader: allowed payload shape and independent exactly-once counts.

Does not import or call the capture driver or its primary verifier.
"""
from collections import Counter
import hashlib
import json
from pathlib import Path
import re
import sys

QUERY = "SELECT id, balance FROM ledger ORDER BY id"
UPDATE = "UPDATE ledger SET balance=balance+? WHERE id=?"
HEX = re.compile(r"[0-9a-f]{64}")
GUARD = re.compile(r"r1\.(0|[1-9][0-9]{0,19})\.[0-9a-f]{32}")
SOURCES = {"tests/velocity_pipeline_live.py", "tests/core_qualification_guarded_live.py",
           "tests/core_serving_checkpoint_live.py", "tests/core_incremental_representation_live.py",
           "tests/core_incremental_three_voter.py", "tools/phase2_tls.py"}
BASE_FIELDS = {"kind", "at"}
BARRIER = {"read", "voters"}
ROUND = {"reader", "writer"}
EVENT_FIELDS = {
    "begin": {"schema", "voters", "pipeline", "tls", "binary_sha256",
              "sources", "verified_by", "driver_sha256"},
    "seed": {"leader", "term", "index"},
    "before": ROUND, "after": ROUND,
    "all_before": BARRIER, "reconciled": BARRIER, "survivors": BARRIER, "all_after": BARRIER,
    "discarded_response": BARRIER | {"target", "request", "read_response"},
    "minority_staged": {"request", "target", "term", "commit", "applied", "pending",
                         "role", "entry", "no_application_bytes", "links"},
    "stopped": {"voter", "exit_code"},
    "elected": {"leader", "term", "entry"},
    "one_retry": {"voter", "request", "term", "index", "affected"},
    "restarted": {"voter"},
    "complete": set(),
}
TIMES = {"start", "sent", "end"}
READ = {"voter", "request", "term", "index", "read_path", "rows"}
WRITE = {"voter", "request", "term", "index", "affected"}
STATUS = {"id", "term", "role", "commit", "applied", "last", "hash", "hash_error",
          "pipeline", "incremental"}
ENTRY = {"index", "term", "kind", "committed"}
LINK = {"id", "in", "out"}


def require(cond, label):
    if not cond:
        raise ValueError(label)


def req(r):
    if r.get("type") == "query":
        require(r == {"type": "query", "sql": QUERY}, "nonfixture read payload")
    else:
        require(set(r) == {"type", "sql", "params", "guarded_request_id"} and
                r["type"] == "sql" and r["sql"] == UPDATE and len(r["params"]) == 2 and
                all(type(p) is int for p in r["params"]) and GUARD.fullmatch(r["guarded_request_id"]),
                "nonfixture guarded payload")


def read(r, with_times):
    require(set(r) == READ | (TIMES if with_times else set()), "unexpected read fields")
    req(r["request"])
    require(r["read_path"] == "quorum" and
            all(isinstance(row, list) and len(row) == 2 and all(type(i) is int for i in row)
                for row in r["rows"]), "unexpected read evidence")


def write(r, with_times):
    require(set(r) == WRITE | (TIMES if with_times else set()), "unexpected write fields")
    req(r["request"])


def check_shape(events):
    # Every trace string must be one of these fixed concepts or a validated
    # fixture guard/source identifier. No arbitrarily shaped nested strings.
    strings = set(EVENT_FIELDS) | SOURCES | {"sql", "query", "leader", "follower", "quorum",
                                              "noop", "UPDATE", QUERY, UPDATE}

    def safe(x):
        if isinstance(x, str):
            require(x in strings or HEX.fullmatch(x) or GUARD.fullmatch(x), "unexpected string")
        elif isinstance(x, list):
            for e in x:
                safe(e)
        elif isinstance(x, dict):
            for e in x.values():
                safe(e)
        else:
            require(type(x) in (type(None), int, bool), "unexpected JSON scalar")

    for e in events:
        k = e["kind"]
        require(set(e) == EVENT_FIELDS[k] | BASE_FIELDS, "unexpected event shape")
        if k == "begin":
            require(set(e["sources"]) == SOURCES and all(HEX.fullmatch(v) for v in e["sources"].values()),
                    "unexpected source provenance")
        if BARRIER <= set(e):
            read(e["read"], False)
            for s in e["voters"]:
                require(set(s) == STATUS and s["hash_error"] is None and HEX.fullmatch(s["hash"]),
                        "unexpected voter status")
        if ROUND <= set(e):
            read(e["reader"], True)
            write(e["writer"], True)
        if "request" in e:
            req(e["request"])
        if "entry" in e:
            require(set(e["entry"]) == ENTRY, "unexpected log-entry fields")
        if "links" in e:
            require(all(set(s) == LINK for s in e["links"]), "unexpected link fields")
        safe(e)


def audit(path):
    data = path.read_bytes()
    events = [json.loads(line) for line in data.splitlines()]
    check_shape(events)
    phases = Counter()
    seen = set()
    balance = Counter({1: 0, 2: 0, 3: 0})
    retired = staged = None
    original = {}
    rebooted = False

    def apply(request):
        guard = request["guarded_request_id"]
        require(guard not in seen, "logical duplicate guarded mutation")
        seen.add(guard)
        delta, key = request["params"]
        balance[key] += delta

    for e in events:
        k = e["kind"]
        if k == "stopped":
            retired = e["voter"]
        elif k == "restarted":
            require(retired == e["voter"], "wrong restart")
            rebooted = True
        elif k in {"before", "after"}:
            require((retired is None) == (k == "before"), "mixed traffic in wrong phase")
            require(not rebooted, "mixed traffic counted after old voter restart")
            w = e["writer"]
            apply(w["request"])
            phases[k] += 1
        elif k == "discarded_response":
            require(not e["read_response"], "response not discarded")
            original["committed"] = e["request"]
            apply(e["request"])
        elif k == "minority_staged":
            require(e["no_application_bytes"] and not e["entry"]["committed"], "staged request not ambiguous")
            staged = e["request"]
            original["staged"] = staged
        elif k == "one_retry":
            require(original.keys() == {"committed", "staged"} and phases["reconciled"] == 1
                    and e["request"] == staged and e["request"] != original["committed"],
                    "retry is not exact already-reconciled ambiguous arm")
            require(e["index"] <= int(staged["guarded_request_id"].split(".")[1]), "expired duplicate guard")
            apply(e["request"])
        if BARRIER <= set(e):
            require(e["read"]["rows"] == [[i, balance[i]] for i in range(1,4)], "unexpected ledger result")
            if k == "reconciled":
                require(balance[2] == 17 and balance[3] == 0, "ambiguous arms not independently distinguishable")
                phases["reconciled"] += 1

    require(phases == {"before": 3, "after": 3, "reconciled": 1} and len(seen) == 8,
            "wrong exact effect counts")
    require(balance == {1: 41, 2: 17, 3: 19} and events[-1]["kind"] == "complete",
            "wrong final ledger or terminal")
    return {"captured_sha256": hashlib.sha256(data).hexdigest(),
            "allowed_payload_events": len(events), "logical_effects_replayed": len(seen),
            "reconciled_arm_effects": {"discarded_response": 1, "superseded_then_retried": 1},
            "credentials_addresses_paths_or_unexpected_fields_in_screen": False}


if __name__ == "__main__":
    print(json.dumps(audit(Path(sys.argv[1])), sort_keys=True))
