"""Conservatively check the archived B1/B2 records; not a new native execution."""
import argparse
from collections import Counter, deque
import gzip
import hashlib
import json
from pathlib import Path
import re
import sqlite3
import tempfile

DIGEST = re.compile(r"[0-9a-f]{64}")


def check(ok, where):
    if not ok:
        raise ValueError(f"unverified qualification evidence: {where}")


def records(path):
    raw = path.read_bytes()
    if raw.startswith(b"\x1f\x8b"):
        raw = gzip.decompress(raw)
    return [json.loads(line) for line in raw.splitlines() if line], hashlib.sha256(raw).hexdigest()


def b1(path):
    events, digest = records(path)
    checks = {}
    for history in ("v1", "v2"):
        cases = [x for x in events if x.get("history") == history]
        last_index = 0
        comparisons = 0
        hashes = {}
        anchors = {}
        for case in cases:
            index, event = case["index"], case["event"]
            if event == "apply":
                check(index == last_index + 1, (history, index, "non-contiguous"))
                check(case["outcome"] in ("ok", "error"), (history, index, "outcome"))
                last_index = index
            else:
                check(event in {"migrate", "reopen", "cross_install", "equal_install",
                                "conflict_rejected"} and index == last_index, (history, case))
            check(case["equal"] is True and case["bytes"] > 40 and
                  DIGEST.fullmatch(case["sha256"]), (history, index, "canonical bytes"))
            check(case["head"] <= case["version"] <= index, (history, index, "logical version"))
            check(hashes.setdefault(index, case["sha256"]) == case["sha256"],
                  (history, index, "maintenance changed snapshot bytes"))
            anchors.setdefault((event, case["label"]), []).append(case)
            comparisons += 1
        method = Counter(e["event"] for e in cases)
        check(all(method[k] >= 1 for k in ("apply", "migrate", "reopen", "cross_install",
                                           "equal_install", "conflict_rejected")), (history, method))
        for label in ("record_fill", "record_rollover", "payload_fill", "payload_rollover",
                      "tx_commit", "guarded_failure", "guarded_retry", "fifo_expired",
                      "cross_continue"):
            check(("apply", label) in anchors, (history, label))
        check(any(x["records"] >= 16_384 and x["incremental"] is True
                  for x in anchors["apply", "record_fill"]), (history, "record soft limit"))
        check(any(x["payload_bytes"] >= 32 * 1024 * 1024 and x["incremental"] is True
                  for x in anchors["apply", "payload_fill"]), (history, "payload soft limit"))
        for label in ("record_rollover", "payload_rollover"):
            check(any(x["reanchored"] is True and x["incremental"] is False
                      for x in anchors["apply", label]), (history, label))
        check(any(x["head"] < x["version"] and x["outcome"] == "ok"
                  for x in anchors["apply", "tx_commit"]), (history, "head/version separation"))
        check(all(x["outcome"] == "error" for key in ("guarded_failure", "guarded_retry",
                                                        "fifo_expired")
                  for x in anchors["apply", key]), (history, "expected error outcomes"))
        check(last_index > 128, (history, "insufficient history"))
        checks[history] = {"comparisons": comparisons, "apply_entries": last_index,
                           "final_snapshot_sha256": hashes[last_index],
                           "transition_checks": {k: v for k, v in method.items() if k != "apply"}}
    check(sum(v["comparisons"] for v in checks.values()) == len(events), "unknown B1 records")
    return {"raw_sha256": digest, "histories": checks}


B2_SCHEMA = "CREATE TABLE ledger (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL, label TEXT UNIQUE)"


def canonical_b2_image(rows):
    # This reconstructs the exact documented SQL Database serialization of
    # this known synthetic table; it is not the larger snapshot envelope.
    def key(value):
        return "i" + format(value + (1 << 63), "016x")

    columns = [
        dict(name=name, kind=kind, primary=primary, unique=unique, nullable=nullable,
             reference=None, default=None)
        for name, kind, primary, unique, nullable in (
            ("id", "Integer", True, True, False),
            ("balance", "Integer", False, False, False),
            ("label", "Text", False, True, True),
        )
    ]
    keyed = {key(r[0]): list(r) for r in rows}
    ownership = {"2": dict(sorted(("s" + r[2], pk) for pk, r in keyed.items() if r[2] is not None))}
    image = {"tables": {"ledger": dict(cols=columns, rows=keyed, unique=ownership, serial=0)}}
    data = json.dumps(image, ensure_ascii=False, separators=(",", ":")).encode()
    return hashlib.sha256(data).hexdigest(), len(data)


def b2(path):
    events, digest = records(path)
    check(events and events[0]["check"] == "begin"
          and events[-1]["check"] == "complete", "B2 start/end")
    begin, complete = events[0], events[-1]
    check(all(DIGEST.fullmatch(begin[key]) for key in
              ("binary_sha256", "source_sha256", "inherited_harness_sha256")), "B2 provenance")
    seen, attempts = {}, []
    stages, phase = Counter(), Counter()
    table, last_write, reads = None, 0, []
    fixture = sqlite3.connect(":memory:")
    # All executed statements must be the recorded local fixture statements.
    # This prevents an archive from requesting any attach, pragma or I/O.
    allowed = {sqlite3.SQLITE_INSERT, sqlite3.SQLITE_UPDATE, sqlite3.SQLITE_DELETE,
               sqlite3.SQLITE_SELECT, sqlite3.SQLITE_READ, sqlite3.SQLITE_CREATE_TABLE,
               sqlite3.SQLITE_CREATE_INDEX, sqlite3.SQLITE_TRANSACTION, sqlite3.SQLITE_FUNCTION}
    fixture.set_authorizer(lambda event, *_: sqlite3.SQLITE_OK if event in allowed else sqlite3.SQLITE_DENY)
    receipt_pressure = Counter()
    retained = deque(maxlen=128)
    admitted = set()
    for e in events[1:-1]:
        event = e["check"]
        if event == "write":
            stage, index = e["stage"], e["index"]
            req = e["request"]
            check("token" not in req and "password" not in req
                  and req["type"] == "sql" and index > last_write, (stage, index, "write"))
            sql = req["sql"].strip()
            if stage == "create":
                match = re.match(r"CREATE\s+TABLE\s+([A-Za-z_][A-Za-z_0-9]*)\s*\(", sql, re.I)
                check(table is None and match and sql == B2_SCHEMA, (stage, sql))
                table = match.group(1)
            else:
                check(table is not None and
                      re.match(r"^(?:INSERT\s+INTO|UPDATE|DELETE\s+FROM)\s+" +
                               re.escape(table) + r"\b", sql, re.I), (stage, sql))
            reply = fixture.execute(sql, req.get("params", []))
            check(e["affected"] == max(0, reply.rowcount), (stage, index, "affected"))
            profile = e["profile"]
            check(profile["index"] == index, (stage, index, "apply profile index"))
            if stage in ("create", "seed", "fallback"):
                _, encoded = canonical_b2_image(fixture.execute('SELECT * FROM ledger ORDER BY id'))
                check(encoded == profile["logical_image_bytes"], (stage, index, "serialized length"))
            if stage in ("update", "insert", "delete", "tail", "resume", "pressure"):
                check(profile["incremental"] is True and profile["logical_image_bytes"] == 0
                      and profile["incremental_payload_bytes"] > 0 and bool(e["overlay"]),
                      (stage, index, "not a point apply"))
            if stage == "fallback":
                check(profile["incremental"] is False and profile["incremental_reanchored"] is True
                      and profile["logical_image_bytes"] > 0 and e["overlay"]["rows"] == 0,
                      (stage, index, "missing re-anchor"))
            if stage == "pressure":
                receipt_pressure["guarded" if "guarded_request_id" in req else
                                 "legacy" if "request_id" in req else "untagged"] += 1
            if stage in ("update", "insert", "delete"):
                check("guarded_request_id" in req, (stage, index, "missing guarded ID"))
            if stage in {"fallback", "resume"}:
                check(phase["replacement_leader"] == 1, (stage, "before replacement"))
            tag = req.get("guarded_request_id") or req.get("request_id")
            if tag is not None:
                check(tag not in admitted, (stage, index, "reused fresh tag"))
                admitted.add(tag)
                retained.append((index, tag))
            seen[index] = req
            last_write = index
            stages[stage] += 1
        elif event == "state":
            check(table is not None and e["read_path"] == "quorum", "non-quorum state read")
            rows = [list(r) for r in fixture.execute(f'SELECT * FROM "{table}" ORDER BY 1')]
            check(rows == e["expected"] == e["rows"], (e["stage"], "independent row model"))
            expected_digest, _ = canonical_b2_image(rows)
            check(e["voters"] and all(v["data_sha256"] == expected_digest for v in e["voters"]),
                  (e["stage"], "independent canonical image hash"))
            for checkrow in e["lookups"]:
                fld = checkrow["field"]
                check(checkrow["read_path"] == "quorum" and checkrow["index"] >= e["index"]
                      and re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*", fld)
                      and checkrow["operator"] in ("Primary Key Index Scan", "Unique Index Scan"),
                      (e["stage"], "index plan"))
                have = [list(r) for r in fixture.execute(
                    f'SELECT * FROM "{table}" WHERE "{fld}"=? ORDER BY 1', (checkrow["value"],))]
                check(have == checkrow["rows"], (e["stage"], fld, "indexed rows"))
            reads.append(e)
        elif event == "retry":
            index = e["original_index"]
            check(index in seen and seen[index] == e["request"], (event, index, "not same command"))
            reply = e["reply"]
            tag = e["request"]["guarded_request_id"]
            should_retain = (index, tag) in retained
            check(should_retain is reply["ok"], (event, index, "128-slot FIFO"))
            if reply.get("ok"):
                def normalize(result):
                    copied = json.loads(json.dumps(result))
                    for step in copied.get("plan", []):
                        step.pop("elapsed_us", None)
                    return copied
                check(e.get("disposition", "retained") == "retained" and
                      normalize(reply["result"]) == normalize(e["first_result"]),
                      (event, index, "retained outcome"))
                disposition = "retained"
            else:
                check(e.get("disposition", "expired") == "expired"
                      and reply.get("code") == "REQUEST_EXPIRED"
                      and reply["index"] > int(tag.split(".")[1]), (event, index, "expiry"))
                disposition = "expired"
            expected_digest, _ = canonical_b2_image(fixture.execute('SELECT * FROM ledger ORDER BY id'))
            check(e["after_digest"] == e["before_digest"] == expected_digest
                  and e["deduplicated_after"] == e["deduplicated_before"] + int(should_retain),
                  (event, index, "retry changed state"))
            attempts.append((e["stage"], disposition))
        elif event == "snapshot_installed":
            install = e["event"]
            check(phase["lagging_voter_stopped"] == 1 and
                  e["prior_index"] < e["snapshot_index"] < e["applied_tail_index"] and
                  e["retained_entries"] >= 1 and install["kind"] == "snapshot-installed" and
                  install["node"] == e["voter"] and
                  install["detail"] == f'Restored engine through index {e["snapshot_index"]}',
                  (event, e))
        elif event == "replacement_leader":
            check(phase["snapshot_installed"] == 1 and e["old_leader"] != e["leader"]
                  and e["old_term"] < e["term"], (event, e))
        elif event == "pressure":
            check(all(e[name] == receipt_pressure[name] and e[name] > 0
                      for name in ("guarded", "legacy", "untagged"))
                  and e["guarded"] + e["legacy"] > e["capacity"] == 128, (event, e))
        elif event == "checkpoint":
            checkpoint_index = e["index"]
            check({v["id"] for v in e["voters"]} == {1, 2, 3} and
                  all(v["applied_index"] == v["commit_index"] == v["snapshot_index"] == checkpoint_index
                      for v in e["voters"]), (event, e))
        elif event == "restart":
            check(phase["checkpoint"] >= 1 and phase["pressure"] == 1 and
                  e["index"] > checkpoint_index, (event, e))
        else:
            check(event == "lagging_voter_stopped", (event, e))
        phase[event] += 1
    check(all(stages[name] > 0 for name in
              ("create", "seed", "update", "insert", "delete", "tail", "fallback", "resume", "pressure")),
          ("missing write stages", stages))
    check(all(phase[name] > 0 for name in
              ("lagging_voter_stopped", "snapshot_installed", "replacement_leader", "pressure",
               "checkpoint", "restart")), ("missing recovery milestones", phase))
    check(all(key in attempts for key in (("after_restart", "expired"), ("after_restart", "retained"))),
          ("missing restart outcomes", attempts))
    check(complete["status"] == "passed" and reads[-1]["stage"] == "final" and
          reads[-1]["rows"] == complete["rows"] and
          complete["voter_indexes"] == [complete["final_index"]] * 3 and
          len(complete["replica_data_sha256"]) == 3 and
          len(set(complete["replica_data_sha256"])) == 1 and
          DIGEST.fullmatch(complete["replica_data_sha256"][0]), "final three-voter convergence")
    check({v["id"] for v in reads[-1]["voters"]} == {1, 2, 3} and
          all(v["applied_index"] == v["commit_index"] == complete["final_index"] and
              v["data_sha256"] == complete["replica_data_sha256"][0]
              for v in reads[-1]["voters"]), "final voter status does not support summary")
    check(any(o["operator"] == "Primary Key Index Scan" and o["rows"] == [] and o["value"] == 2
              for o in reads[-1]["lookups"]), "missing anchor tombstone index observation")
    check({o["operator"] for o in reads[-1]["lookups"]} ==
          {"Primary Key Index Scan", "Unique Index Scan"}, "missing final indexed reads")
    return {"raw_sha256": digest, "writes": len(seen), "independent_state_checks": len(reads),
            "receipt_pressure": dict(receipt_pressure), "retries": len(attempts),
            "final_index": complete["final_index"],
            "replica_logical_sha256": complete["replica_data_sha256"][0]}


def negative_controls(b1_path, b2_path):
    def first(events, **wanted):
        return next(e for e in events if all(e.get(key) == value for key, value in wanted.items()))

    def wrong_digest(events):
        first(events, event="conflict_rejected")["sha256"] = "0" * 64

    def missing_threshold(events):
        for e in events:
            if e.get("label") == "payload_fill":
                e["payload_bytes"] = 0

    def wrong_tombstone(events):
        state = first(events, check="state", stage="final")
        first(state["lookups"], field="id", value=2)["rows"] = [[2, 20, "beta"]]

    def wrong_retry(events):
        reply = first(events, check="retry", disposition="retained")["reply"]["result"]
        reply["plan"][0]["detail"] = "wrong stored plan"

    def wrong_install(events):
        first(events, check="snapshot_installed")["event"]["detail"] = "Restored wrong boundary"

    def wrong_replica(events):
        first(events, check="state", stage="final")["voters"][0]["data_sha256"] = "0" * 64

    probes = (
        (b1, b1_path, wrong_digest), (b1, b1_path, missing_threshold),
        (b2, b2_path, wrong_tombstone), (b2, b2_path, wrong_retry),
        (b2, b2_path, wrong_install), (b2, b2_path, wrong_replica),
    )
    rejected = []
    with tempfile.TemporaryDirectory(prefix="titan-witness-probes-") as tmp:
        path = Path(tmp) / "probe.jsonl"
        for verifier, original, edit in probes:
            payload, _ = records(original)
            edit(payload)
            path.write_text("".join(json.dumps(e) + "\n" for e in payload))
            try:
                verifier(path)
            except ValueError:
                rejected.append(edit.__name__)
            else:
                raise RuntimeError(f"observer accepted negative control {edit.__name__}")
    return rejected



def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--b1", type=Path, required=True)
    parser.add_argument("--b2", type=Path, required=True)
    parser.add_argument("--self-check", action="store_true")
    args = parser.parse_args()
    report = {"b1": b1(args.b1), "b2": b2(args.b2),
              "limit": "archived witness validation, not a native rerun"}
    if args.self_check:
        report["negative_controls_rejected"] = negative_controls(args.b1, args.b2)
    print(json.dumps(report, sort_keys=True))


if __name__ == "__main__":
    main()
