#!/usr/bin/env python3
"""Inject one mutation at a time into a verified native trace, in memory only."""
import argparse
import json
from pathlib import Path

from verify import Invalid, check, identical, read, verify


def controls(n, minority):
    def op(name):
        return lambda r: r["kind"] == "op" and r["label"] == name

    def change(path, value):
        def mutate(row):
            for key in path[:-1]:
                row = row[key]
            if not isinstance(row, dict) or path[-1] in row:
                check(not identical(row[path[-1]], value), "ineffective control")
            row[path[-1]] = value
        return mutate

    def false_success(r):
        r["outcome"] = "ack"
        r["response"] = dict(index=r["response"]["index"], term=r["response"]["term"],
                             ok=True, result=dict(rows=[], columns=[], affected=1))

    def noncanonical_replay(r):
        r["request"]["sql"] += " "

    def corrupt_digest(r):
        for v in r["voters"]:
            v["data_sha256"] = "f" * 64

    def alter_balance(r):
        r["response"]["result"]["rows"][0][0] += 17

    def stale(r):
        r["response"]["index"] -= 1

    def minority_ack(r):
        r["outcome"] = "ack"
        r["response"] = dict(ok=True, index=r["staged_index"], term=r["staged_term"],
                             result=dict(affected=1, columns=[], rows=[]))

    def front(r):
        return r["kind"] == "frontier"

    def replaced(r):
        return front(r) and r["phase"] == "replaced"

    def change_role(r):
        leader = next(v for v in r["voters"] if v["role"] == "leader")
        leader["role"] = "follower"

    retry = op("retry_migrated" if minority else "retry")
    first = op("insert")
    snap = op("snapshot")
    result = ("response", "result")
    row0 = (*result, "rows", 0)
    # Require the intended gate to reject. A syntax or unrelated verifier failure is not a pass.
    yield "receipt_body_changed", retry, noncanonical_replay, "SQL/receipt result differs"
    yield "receipt_cardinality", retry, change((*result, "affected"), 0), "SQL/receipt result differs"
    yield "column_alias", snap, change((*result, "columns", 1), "wrong"), "read metadata"
    yield "lost_acked_row", snap, change((*result, "rows"), []), "incorrect visible rows"
    yield "boolean_pk", snap, change((*row0, 0), True), "incorrect visible rows"
    yield "wrong_tag", snap, change((*row0, 2), "missing"), "incorrect visible rows"
    yield "stale_read", snap, stale, "stale or future quorum read"
    yield "quorum_bypass", snap, change(("response", "read_path"), "local"), "non-quorum read"
    yield "duplicate_slot", first, stale, "SQL index gap or duplicate"
    yield "future_term", first, change(("response", "term"), 1000), "wrong term"
    yield "misreported_outcome", first, change(("outcome",), "rejected"), "outcome vs reply"
    yield "invalid_wire_field", first, change(("request", "tx"), ""), "empty tx"
    yield "truncated_history", first, lambda r: None, "incomplete transcript"
    if not minority:
        yield "expiry_as_success", op("expired"), false_success, "SQL/receipt result differs"
        yield "unique_as_success", op("unique"), false_success, "SQL/receipt result differs"
        yield "lost_failure_receipt", op("retry_unique"), change(("response","error"), "other"), "SQL/receipt result differs"
        yield "dirty_read", op("point"), alter_balance, "incorrect visible rows"
        yield "wrong_private_view", op("private_read"), alter_balance, "private visibility"
        yield "wrong_commit_version", op("commit"), change((*result, "version"), 0), "SQL/receipt result differs"
        yield "bad_aggregate", op("aggregate"), change((*row0, 0), -1), "incorrect visible rows"
    if n == 1:
        yield "false_snapshot_hash", lambda r: r["kind"] == "sample", change(
            ("status", "engine", "data_sha256"), "0" * 64), "logical image digest"
    else:
        yield "missing_voter", front, lambda r: r["voters"].pop(), "incomplete or duplicate voter"
        yield "lost_leader", front, change_role, "wrong term or leader"
        yield "common_mode_corruption", front, corrupt_digest, "logical image digest"
        yield "lagging_commit", front, change(("voters", 0, "commit_index"), 1), "divergent commit_index"
        yield "snapshot_beyond_log", front, change(("voters", 0, "snapshot_index"), 999), "snapshot past commit"
        yield "forged_dedup", front, change(("voters", 0, "deduplicated"), 999), "deduplication counter"
    if minority:
        yield "minority_durable", op("minority_staged"), change(("committed_index",), 999), "minority advanced"
        yield "minority_ack", op("minority_staged"), minority_ack, "minority issued a response"
        yield "minority_not_isolated", op("minority_staged"), change(
            ("links", 0, "in_blocked"), False), "incomplete minority isolation"
        yield "uncommitted_replacement", replaced, change(
            ("voters", 0, "log", -1, "committed"), False), "inconsistent committed log suffix"
        yield "other_proposal", replaced, change(
            ("voters", 0, "log", -1, "kind"), "UPDATE"), "inconsistent committed log suffix"
        yield "nonidentical_retry", op("minority_retry"), change(("request", "params", 0), 7), "bad minority retry"


def run(path):
    baseline = verify(read(path))
    rejected = []
    for name, select, mutate, reason in controls(baseline["voter_count"], baseline["counts"].get("ambiguous")):
        def changed():
            for record in read(path):
                if not injected and select(record):
                    injected.append(True)
                    if name == "truncated_history":
                        return
                    mutate(record)
                yield record
        injected = []
        try:
            verify(changed())
        except Invalid as exc:
            check(injected and reason in str(exc), f"{name}: unrelated failure {exc}")
            rejected.append(name)
        else:
            raise RuntimeError(f"unreached or accepted control: {name}")
    return {"voter_count": baseline["voter_count"], "operations": baseline["operations"],
            "controls_rejected": len(rejected), "rejected": rejected}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("trace", type=Path)
    print(json.dumps(run(parser.parse_args().trace), sort_keys=True))
