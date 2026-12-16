#!/usr/bin/env python3
"""Verify one Linux checkpoint SIGKILL matrix offline (Python 3.10+).

Input: the native --nocapture log, or one CHECKPOINT_CRASH JSON object
per line (with or without the prefix). Use --self-test to also exercise
negative controls against an otherwise valid capture. Neither the log nor
its commitments are signed; this checks consistency, not provenance or
power-loss durability. The separate paused-worker test covers concurrency.
"""
from __future__ import annotations

import argparse
from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path
import re
import sys


def require(condition, message):
    if not condition:
        raise ValueError(message)


def unique_fields(pairs):
    obj = {}
    for key, value in pairs:
        require(key not in obj, f"duplicate JSON field: {key}")
        obj[key] = value
    return obj


def canonical(obj):
    # Also distinguishes true from 1, and 2.0 from 2 in witness comparisons.
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), allow_nan=False)


def read_records(path):
    records = []
    prefix = "CHECKPOINT_CRASH:"
    cargo = False
    passed = False
    with path.open(encoding="utf-8") as file:
        for i, line in enumerate(file, 1):
            line = line.strip()
            if not line:
                continue
            if line.startswith(prefix):
                line = line[len(prefix):]
            elif not line.startswith("{"):
                require(prefix not in line, f"interleaved checkpoint record on line {i}")
                cargo = True
                if line.startswith("test result:"):
                    require(line.startswith("test result: ok.") and " 0 failed;" in line,
                            f"non-passing test result on line {i}")
                    passed = True
                continue
            try:
                records.append(json.loads(line, object_pairs_hook=unique_fields))
            except ValueError as error:
                raise ValueError(f"line {i}: {error}") from error
    require(not cargo or passed, "missing successful cargo result; truncated log?")
    return records


# Independent byte-level model; no calls to the Rust reducer, storage code,
# captured results or their expected digests. None is a delete, not b"".
BATCHES = [
    {b"": b"empty-key", b"cut-delete": b"will-be-deleted", b"existing": b"old",
     b"\0binary": b"\x11" * 11531, b"untouched": b"same-value-at-different-page-location",
     b"z-delete": b"not-in-live-suffix"},
    {b"existing": b"at-cut", b"cut-delete": None, b"cut-insert": b"at-cut", b"\xfeempty-value": b""},
    {b"existing": b"\x22" * 13841, b"z-delete": None, b"suffix-insert": b"first-suffix-only-value",
     b"cut-delete": b"reinserted-after-cut"},
    {b"existing": b"second-suffix-value", b"cut-insert": None, b"\0binary": b"\xa7" * 10405,
     b"suffix-insert": None},
    {b"suffix-insert": b"reinserted-after-publication", b"existing": b"after-publication"},
]


def reference_states():
    def digest(table):
        # serde_json Vec<(Vec<u8>, Vec<u8>)>, sorted by the byte key
        rows = [[list(k), list(v)] for k, v in sorted(table.items())]
        return sha256(canonical(rows).encode("ascii")).hexdigest()

    states = {}
    table = {}
    for sequence, batch in enumerate(BATCHES, 1):
        for key, value in batch.items():
            if value is None:
                del table[key]
            else:
                table[key] = value
        appended = {**table, b"restart-append": b"must-follow-replayed-suffix"}
        states[sequence] = (digest(table), digest(appended))
    return states


STATES = reference_states()
SELECT = ["selector.synced", "selector.renamed", "selector.published"]
ROTATE = ["generation.rotate_before_selector", *SELECT, "generation.rotate_after_selector"]
PRE = "generation.before_selector"
POST = "generation.after_selector"
RECLAIM = ["generation.before_reclaim", "generation.after_reclaim"]
BUILD = ["generation.build_started", "generation.build_complete"]
ACK = [f"generation.suffix_ack_{n}" for n in (1, 2, 3)]

# (stop point, arm only after rotation, also kill recovery) -> (selected, last)
# A process exit after rename before directory fsync still exposes the new
# namespace to the kernel; this is not a prediction for a power failure.
CASES = {
    **{(p, False, False): (1, 2) for p in (ROTATE[0], *SELECT[:2], ROTATE[-1])},
    **{(p, False, False): (1, 3) for p in (ACK[0], *BUILD)},
    (PRE, False, False): (1, 4),
    (SELECT[0], True, False): (1, 4),
    (SELECT[1], True, False): (2, 4),
    **{(p, False, False): (2, 4) for p in (POST, *RECLAIM)},
    (ACK[2], False, False): (2, 5),
    (PRE, False, True): (1, 4),
    (POST, False, True): (2, 4),
}


def write_steps(n):
    return ["wal.before_append", "wal.header", "wal.payload", "wal.appended",
            "wal.synced", "fence.before_write", "fence.written", "fence.synced",
            "index.before_publish", *(["index.mutated"] * len(BATCHES[n + 2])),
            "index.published", ACK[n]]


def check_events(events, case, last, pids):
    point, publish_only, recovery_kill = case
    sequence = ([] if publish_only else ROTATE) + [
        *write_steps(0), *BUILD, *write_steps(1), PRE, *SELECT, POST, *RECLAIM, *write_steps(2)]
    # The parent can kill the child only on the first armed occurrence of target.
    until_kill = sequence[:sequence.index(point) + 1]
    require(type(events) is list, "events must be a list")
    offset = 0

    def child(role, steps):
        nonlocal offset
        require(len(events) >= offset + 2 + len(steps), f"missing {role} witnesses")
        first = events[offset]
        require(type(first) is dict, f"missing {role} spawn")
        pid = first.get("pid")
        require(type(pid) is int and pid > 0 and pid not in pids, f"invalid/reused {role} PID")
        pids.add(pid)
        spawn = {"event": "spawn", "role": "checkpoint-generation-" + role,
                 "pid": pid, "target": steps[-1]}
        require(first == spawn, f"bad {role} spawn or target")
        offset += 1
        for step in steps:
            seq = ACK.index(step) + 3 if step in ACK else None
            if step == "generation.open_returned":
                seq = last
            require(canonical(events[offset]) == canonical({"event": step, "seq": seq}),
                    f"expected event {offset}: {step} at seq={seq}")
            offset += 1
        killed = {"event": "killed", "pid": pid, "status": "signal: 9 (SIGKILL)"}
        require(canonical(events[offset]) == canonical(killed), f"missing {role} SIGKILL status")
        offset += 1

    child("publish" if publish_only else "writer", until_kill)
    if recovery_kill:
        child("recovery", ["open.locked", "generation.recover_verified", "generation.open_returned"])
    require(offset == len(events), "trailing events after kill")


def check_files(before, after, case, selected, last):
    point, publish_only, _ = case
    for names in (before, after):
        require(type(names) is list and all(type(n) is str for n in names)
                and names == sorted(set(names)), "expected sorted distinct artifact names")
    old = "checkpoint-0000000000000001.pages"
    first, active = "wal-0000000000000001.seg", "wal-0000000000000002.seg"
    at_kill = {first, active, old}
    if point == SELECT[0]:
        at_kill.add("titan.pages.selector.next")
    if point in (RECLAIM[1], ACK[2]):
        at_kill -= {old, first}
    new = None
    if last >= 4 or point == BUILD[-1]:
        candidates = set(before) - at_kill
        require(len(candidates) == 1, "expected exactly one new generation")
        new = candidates.pop()
        suffix = "staging" if point == BUILD[-1] else "pages"
        match = re.fullmatch(r"checkpoint-([0-9a-f]{16})\." + suffix, new)
        require(match and int(match[1], 16) > 1, "invalid or reused checkpoint identifier")
        at_kill.add(new)
    require(set(before) == at_kill, "incorrect generation inventory before recovery")

    if selected == 2:
        retained = {new, active}
    elif not publish_only and point in (ROTATE[0], SELECT[0]):
        retained = {old, first}  # rotation's selector not yet renamed
    else:
        retained = {old, first, active}
    require(set(after) == retained, "required file lost or orphan not reaped")


def verify(records):
    seen, pids = set(), set()
    acks = 0
    for i, record in enumerate(records, 1):
        require(type(record) is dict, f"record {i} is not an object")
        case = (record.get("point"), record.get("publish_only"), record.get("recovery_kill"))
        require(type(case[0]) is str and type(case[1]) is type(case[2]) is bool
                and case in CASES, f"unexpected checkpoint case #{i}: {case}")
        require(case not in seen, f"repeated case: {case}")
        seen.add(case)
        selected, last = CASES[case]
        expected_acks = list(range(3, last + 1))
        recovered = dict(head=last, selected=selected, replayed=last - selected,
                         ordered_records_sha256=STATES[last][0])
        expected = dict(point=case[0], publish_only=case[1], recovery_kill=case[2],
                        selected=selected, last=last, suffix_acks=expected_acks,
                        selected_records_sha256=STATES[selected][0],
                        restart_records_sha256=STATES[last][1], recovered=[recovered, recovered])
        dynamic = {"events", "before_recovery_files", "after_recovery_files"}
        require(record.keys() == expected.keys() | dynamic, f"wrong trace fields for {case}")
        for key, value in expected.items():
            require(canonical(record[key]) == canonical(value), f"{case}: wrong {key}")
        try:
            check_events(record["events"], case, last, pids)
            check_files(record["before_recovery_files"], record["after_recovery_files"],
                        case, selected, last)
        except ValueError as error:
            raise ValueError(f"{case}: {error}") from error
        acks += len(expected_acks)
    require(seen == CASES.keys(), f"missing cases: {CASES.keys() - seen}")
    return dict(cases=len(seen), sigkill_witnesses=len(pids), suffix_ack_witnesses=acks,
                selected_checks=len(seen), recovered_checks=2 * len(seen),
                restart_append_checks=len(seen))


def self_test(records):
    rejected = []

    def reject(name, mutate):
        bad = deepcopy(records)
        # Use the cut with two distinct process deaths for most controls.
        r = next(r for r in bad if r["point"] == POST and r["recovery_kill"])
        mutate(bad, r)
        try:
            verify(bad)
        except ValueError:
            rejected.append(name)
        else:
            raise ValueError(f"accepted negative control: {name}")

    reject("missing_case", lambda rows, r: rows.pop())
    reject("duplicate_case", lambda rows, r: rows.append(deepcopy(r)))
    reject("wrong_case", lambda _, r: r.update(point="invented"))
    reject("wrong_last", lambda _, r: r.update(last=5))
    reject("wrong_checkpoint", lambda _, r: r.update(selected=1))
    reject("wrong_acks", lambda _, r: r["suffix_acks"].pop())
    reject("missing_ack_event", lambda _, r: r["events"].remove({"event": ACK[0], "seq": 3}))
    reject("missing_fsync", lambda _, r: r["events"].remove({"event": "fence.synced", "seq": None}))
    reject("wrong_status", lambda _, r: r["events"][-1].update(status="exit status: 0"))
    reject("missing_recovery_kill", lambda _, r: r["events"].pop())
    reject("wrong_pid", lambda _, r: r["events"][-1].update(pid=r["events"][0]["pid"]))
    reject("duplicate_pid", lambda rows, r: rows[-1]["events"][0].update(pid=rows[0]["events"][0]["pid"]))
    reject("wrong_replay_count", lambda _, r: r["recovered"][0].update(replayed=0))
    reject("missing_reopen", lambda _, r: r["recovered"].pop())
    reject("moving_checkpoint", lambda _, r: r.update(selected_records_sha256=STATES[4][0]))
    reject("stale_state_twice", lambda _, r: [
        o.update(ordered_records_sha256=STATES[2][0]) for o in r["recovered"]])
    reject("missing_append", lambda _, r: r.update(restart_records_sha256=STATES[4][0]))
    reject("premature_reclaim", lambda _, r: r["before_recovery_files"].remove("wal-0000000000000001.seg"))
    reject("missing_tail", lambda _, r: r["after_recovery_files"].remove("wal-0000000000000002.seg"))
    return rejected


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("log", type=Path)
    parser.add_argument("--self-test", action="store_true", help="mutate a copy; reject all negative controls")
    args = parser.parse_args()
    try:
        records = read_records(args.log)
        summary = verify(records)
        if args.self_test:
            summary["negative_controls_rejected"] = self_test(records)
    except (ValueError, OSError) as exc:
        print(f"checkpoint evidence refused: {exc}", file=sys.stderr)
        return 1
    print(canonical(summary))
    return 0


if __name__ == "__main__":
    sys.exit(main())
