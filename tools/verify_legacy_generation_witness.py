#!/usr/bin/env python3
"""Check the legacy-on-generation fault test transcript; not a replay of the binaries."""
import argparse
from collections import Counter
import gzip
from hashlib import sha256
import json
from pathlib import Path
import re


def need(predicate, message):
    if not predicate:
        raise ValueError(message)


def digest(value):
    return isinstance(value, str) and re.fullmatch(r"[a-f0-9]{64}", value) is not None


def ack(e, *, cleanup=False):
    expected = dict(id=e["voter"], applied_index=e["index"], commit_index=e["index"])
    if cleanup:
        expected["cleanup_pending"] = True
    need(e["reply"] == {"ok": True, "result": expected}, "incorrect synchronous ACK")


def cut(before, after, index):
    need(before["store"] == after["store"] and after["epoch"] == before["epoch"] + 2
         and after["checkpoint_id"] != before["checkpoint_id"] and after["active"] != before["active"]
         and after["sealed"] == 0 and after["checkpoint_sequence"] == index == after["first"] - 1
         and digest(after["selector_sha256"]) and digest(after["pages_sha256"]), "invalid selected generation")


def status(m, *, blocked):
    need(m["mode"] == "legacy" and m["execution"] == "inline-generation"
         and m["generations_enabled"] is True and m["worker_count"] == 0 and m["poisoned"] is False
         and m["cleanup_pending"] is blocked and m["state"] == ("blocked" if blocked else "idle")
         and m["blocked_reason"] == ("cleanup_pending" if blocked else None),
         "not healthy inline-generation expected cleanup state")


def one(evs, name):
    hits = [e for e in evs if e["check"] == name]
    need(len(hits) == 1, f"expected one {name}")
    return hits[0]


def validate_log(events):
    index = 0
    comparisons = 0
    for e in events:
        kind = e["check"]
        if kind == "election":
            index += 1
            need(e["index"] == index and e["request"] is None and e["kind"] == "noop", "bad noop witness")
        elif kind == "rpc":
            req, resp = e["request"], e["response"]
            need(e["received_ns"] > e["sent_ns"], "client clock regression")
            if req["type"] == "sql":
                index += 1
                need(resp.get("ok") is True or resp.get("code") == "REQUEST_EXPIRED", "unexpected SQL")
            else:
                need(req["type"] == "query" and resp["read_path"] == "quorum"
                     and resp.get("ok") is True, "unexpected read")
            need(resp["index"] == index, "incomplete committed history")
        elif kind == "canonical":
            need(e["index"] == index and digest(e["synchronous_legacy_sha256"]), "invalid snapshot frontier")
            comparisons += len(e["voters"])
            for v in e["voters"]:
                need(v["index"] == index and v["bytes"] == e["bytes"] > 0
                     and v["snapshot_sha256"] == e["synchronous_legacy_sha256"]
                     and v["synchronous_v3_pages_sha256"] == v["selected_pages_sha256"]
                     and digest(v["selected_pages_sha256"])
                     and 0 < v["capture_index"] <= index, "physical or logical snapshot divergence")
        elif kind == "state":
            need(e["index"] == index and e["expected"] == e["rows"]
                 and e["read_path"] == "quorum"
                 and len({v["data_sha256"] for v in e["voters"]}) == 1
                 and all(v["applied_index"] == v["commit_index"] == index for v in e["voters"]),
                 "state witness mismatch")
    need(events[-1]["check"] == "complete" and events[-1]["final_index"] == index, "incomplete witness")
    return index, comparisons


def verify_case(kind, events):
    checks = Counter(e["check"] for e in events)
    index, comparisons = validate_log(events)
    if kind == "prior":
        p = one(events, "observed_prior_defect")
        need(events[-1]["status"] == "prior_defect_observed" and index == 209 and comparisons == 6,
             "wrong prior control bound")
        need(p["fixture_obstacle"] == "obsolete_checkpoint_directory", "wrong fault")
        for reply, key in ((p["first_ack"], "first_selector"), (p["second_ack"], "second_selector")):
            ack(dict(voter=p["voter"], index=p[key]["checkpoint_sequence"], reply=reply))
        cut(p["first_selector"], p["second_selector"], 208)
        need(p["first_selector"]["checkpoint_sequence"] == 206, "wrong initial prior cut")
        return dict(entry=kind, index=index, canonical_comparisons=comparisons,
                    first_checkpoint=206, second_checkpoint=208,
                    first_selector_epoch=p["first_selector"]["epoch"],
                    second_selector_epoch=p["second_selector"]["epoch"])

    first, clean, final = (one(events, k) for k in ("initial_publication", "recovery_cleared", "clean_publication"))
    selected = first["selected"]
    old_path = f"checkpoint-{first['previous']['checkpoint_id']:016x}.pages"
    cut(first["previous"], selected, first["index"])
    need(first["entry"] == kind and first["index"] == 206 and old_path in first["paths"], "wrong initial publication")
    status(first["status"], blocked=True)
    need(first["status"]["selector_commits"] == 1 and first["status"]["last"]["cleanup_pending"] is True,
         "lost published-with-cleanup flag")
    if kind == "manual":
        ack(first, cleanup=True)
        need(first["had_reply_before_sync"] is False and first["pre_sync_selector"] == selected,
             "missing synchronous pre-barrier observation")
    else:
        need(first["reply"] is None and first["pre_sync_selector"] is None
             and first["had_reply_before_sync"] is None, "auto checkpoint simulated as manual")
    blocked = [e for e in events if e["check"] == "sticky_refusal"]
    need([e["index"] for e in blocked] == [211, 212], "missing hot and reopened refusals")
    for d, e in enumerate(blocked):
        status(e["status"], blocked=True)
        need(e["manifest"] == selected and e["paths"] == first["paths"] and len(e["replies"]) == 2
             and e["status"]["selector_commits"] == 1 - d
             and e["status"]["captures"] == 1 - d
             and e["voter"] == first["voter"]
             and all(r["ok"] is False and r["code"] == "MAINTENANCE_BLOCKED" for r in e["replies"]),
             "blocked attempt changed authority or scope")
    status(clean["maintenance"], blocked=False)
    need(clean["selected"] == selected and clean["before_paths"] == first["paths"]
         and old_path not in clean["after_paths"] and set(clean["after_paths"]) < set(clean["before_paths"])
         and clean["wal"]["first"] == selected["first"] and clean["wal"]["last"] == clean["index"] == 215
         and clean["wal"]["frames"] == 9 and digest(clean["wal"]["sha256"]), "incorrect reopen evidence")
    cut(selected, final["selector"], final["index"])
    ack(final)
    need(first["voter"] == clean["voter"] == final["voter"] and index == 216 and comparisons == 8
         and events[-1]["entry"] == kind and events[-1]["status"] == "passed"
         and checks["canonical"] == 4 and checks["retry"] == 6, "incomplete legacy control")
    return dict(entry=kind, index=index, canonical_comparisons=comparisons, hot_and_cold_refusals=len(blocked),
                typed_blocked_replies=sum(len(x["replies"]) for x in blocked),
                initial_checkpoint=first["index"], resumed_checkpoint=final["index"],
                acknowledged_suffix_frames=clean["wal"]["frames"])


def verify(path, expect_prior=False):
    raw = Path(path).read_bytes()
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    need(b'"token"' not in raw, "trace contains token")
    lines = [json.loads(line) for line in raw.splitlines()]
    begin = lines[0]
    need(begin["check"] == "begin" and begin["trace_schema"] == 1 and digest(begin["binary_sha256"])
         and digest(begin["oracle_sha256"]) and all(digest(v) for v in begin["sources"].values()),
         "invalid witness provenance")
    starts = [i for i, e in enumerate(lines) if e["check"] == "case"]
    need(starts and starts[0] == 1 and [lines[i]["entry"] for i in starts] ==
         (["prior"] if expect_prior else ["manual", "automatic"]), "missing case")
    return dict(bytes=len(raw), sha256=sha256(raw).hexdigest(),
                binary_sha256=begin["binary_sha256"], oracle_sha256=begin["oracle_sha256"],
                sources=begin["sources"], cases=[
                    verify_case(lines[a]["entry"], lines[a + 1:b])
                    for a, b in zip(starts, starts[1:] + [len(lines)])
                ])


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("trace")
    cli.add_argument("--prior", action="store_true", help="validate the known-bad control, not as a pass")
    args = cli.parse_args()
    print(json.dumps(verify(args.trace, args.prior), sort_keys=True, indent=2))
