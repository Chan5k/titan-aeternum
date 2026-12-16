#!/usr/bin/env python3
"""Offline falsifications. Pass the freshly generated schema-2 native JSONL."""

import argparse
import copy
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
from verify_serving_checkpoint_trace import audit_bytes


def encode(events):
    return "".join(json.dumps(e) + "\n" for e in events).encode()


def first(events, kind):
    return next(e for e in events if e["check"] == kind)


def reject(events, name, reason, transform):
    damaged = copy.deepcopy(events)
    transform(damaged)
    try:
        audit_bytes(encode(damaged))
    except ValueError as exc:
        if reason not in str(exc):
            raise AssertionError(f"{name}: false positive from an unrelated check: {exc}") from exc
    else:
        raise AssertionError(f"{name}: mutated witness unexpectedly passed")


def strip_physical(events):
    for e in events:
        if e["check"] == "canonical":
            for v in e["voters"]:
                for k in ("capture_index", "synchronous_v3_pages_sha256", "selected_pages_sha256"):
                    v.pop(k, None)


def no_debt(events):
    events.remove(first(events, "debt_refusal"))


def missing_retirement_interrupt(events):
    events.remove(next(e for e in events if e["check"] == "interruption" and e["marker"] == "pause_retire"))


def duplicate_voter(events):
    v = first(events, "canonical")["voters"]
    v[1] = copy.deepcopy(v[0])


def duplicate_milestone(events):
    e = first(events, "overlap")
    events.insert(events.index(e), copy.deepcopy(e))


def corrupt_retry_identity(events):
    first(events, "retry")["request"]["guarded_request_id"] = "r1.6." + "a" * 32


def corrupt_query_quorum(events):
    q = next(e for e in events if e["check"] == "rpc" and e["request"]["type"] == "query")
    q["response"]["read_path"] = "local"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("trace", type=Path)
    args = parser.parse_args()
    raw = args.trace.read_bytes()
    events = [json.loads(line) for line in raw.splitlines()]
    if events[0].get("trace_schema") != 2:
        parser.error("a real schema-2 trace with recorded proposal frontiers is required")
    # Positive control: JSON reserialization alone must not trigger rejection.
    audit_bytes(raw)
    audit_bytes(encode(events))
    controls = [
        ("remove_all_physical_witnesses", "missing or divergent physical comparison", strip_physical),
        ("empty_final_rows", "final result disagrees", lambda es: es[-1].update(rows=[])),
        ("remove_debt_refusal", "missing, duplicate or reordered milestone", no_debt),
        ("move_proposal_frontier", "changed proposal frontier", lambda es: first(
            es, "debt_refusal")["proposal_after"].update(last_log_index=-1)),
        ("remove_proposal_frontier", "missing debt proposal frontier", lambda es: first(
            es, "debt_refusal").pop("proposal_after")),
        ("remove_retirement_shutdown", "missing, duplicate or reordered milestone", missing_retirement_interrupt),
        ("duplicate_canonical_voter", "canonical frontier or voter inventory", duplicate_voter),
        ("duplicate_overlap", "missing, duplicate or reordered milestone", duplicate_milestone),
        ("replace_retry_identity", "SQL witness request mismatch", corrupt_retry_identity),
        ("substitute_local_read", "nonquorum or stale response", corrupt_query_quorum),
    ]
    for name, reason, transform in controls:
        reject(events, name, reason, transform)
    print(json.dumps({"valid_trace": "passed", "mutations_rejected": [c[0] for c in controls]}, sort_keys=True))


if __name__ == "__main__":
    main()
