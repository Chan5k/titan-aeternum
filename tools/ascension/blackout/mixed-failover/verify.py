#!/usr/bin/env python3
"""Offline verifier for a finite five-voter failover diagnostic, not a soak."""
import argparse
from hashlib import file_digest, sha256
import json
from pathlib import Path
import sqlite3

BASE = "9745c604747e3bb91e1baadd085a3c1b5b6954a0eb911336da7950d54d01044d"
PINS = {
    "tests/velocity_pipeline_live.py": "86842957be1f25ec21fc1becd4627b48902b2ce2e45b661907d8236eaf768ffa",
    "tests/core_qualification_guarded_live.py": "5f42c4917f95747ab9788bf2447a1fa5e9d915bf1edac8bbefc9faa74aff6ccf",
    "tests/core_serving_checkpoint_live.py": "a2375ee74a59f1275cc66d482121a9a0675b6bc41704473b3a5138ff992dbfce",
    "tests/core_incremental_representation_live.py": "d3266ae9467800089987ea861c1451833ccc0c4f1aab858729253a42d1b63f86",
    "tests/core_incremental_three_voter.py": "336e5b4a5a8fe7bb4a7512f2b56d25a5fb61a3783f347f3ada5b1f2832bc4eb1",
    "tools/phase2_tls.py": "f1563ee5c58e503bf503b416905cac24abfab512e11d2f12e640554a0b6a2682",
}
MEMBERS = set(range(1, 6))
DDL = "CREATE TABLE ledger (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL)"
ADD = "UPDATE ledger SET balance=balance+? WHERE id=?"
SELECT = "SELECT id, balance FROM ledger ORDER BY id"
QUERY = {"type": "query", "sql": SELECT}
BEFORE = (2, 3, 5)
AFTER = (7, 11, 13)
GUARD_WINDOW = 64
MAX_EVENTS = 24


def check(ok, text):
    if not ok:
        raise ValueError(text)


def uint(value, floor=0):
    check(type(value) is int and floor <= value < 2**64, "invalid unsigned integer")
    return value


def exact(a, b, text):
    check(json.dumps(a, sort_keys=True, allow_nan=False) ==
          json.dumps(b, sort_keys=True, allow_nan=False), text)


def digest(path):
    with open(path, "rb") as f:
        return file_digest(f, "sha256").hexdigest()


def guarded(index, serial, key, delta):
    return {"type": "sql", "sql": ADD, "params": [delta, key],
            "guarded_request_id": f"r1.{index + GUARD_WINDOW}.{serial:032x}"}


def image(rows):
    # Rust's documented logical serde shape, independently serialized.
    # No receipt bytes, Rocks/Engine files, or physical-media claims.
    cols = [dict(name=name, kind="Integer", primary=primary, unique=primary,
                 nullable=False, reference=None, default=None)
            for name, primary in (("id", True), ("balance", False))]
    record = dict(cols=cols, rows={f"i{k+2**63:016x}": [k, v] for k, v in rows},
                  unique={}, serial=0)
    return sha256(json.dumps({"tables": {"ledger": record}}, separators=(",", ":"),
                             allow_nan=False).encode()).hexdigest()


def rows(db):
    return [list(row) for row in db.execute(SELECT)]


def update(db, key, delta):
    check(db.execute(ADD, (delta, key)).rowcount == 1, "oracle key missing")


def read(e, leader, term, models):
    exact(e["request"], QUERY, "changed read")
    exact((e["voter"], e["term"], e["read_path"]), (leader, term, "quorum"), "not fenced quorum read")
    index = uint(e["index"], 1)
    check(index in models, "read index has no valid linearization")
    exact(e["rows"], models[index], "quorum read disagrees with SQLite")


def ack(e, request, leader, term, index):
    exact(e["request"], request, "write request changed")
    exact((e["voter"], e["term"], e["index"], e["affected"]), (leader, term, index, 1),
          "unexpected guarded acknowledgement")


def frontier(e, leader, term, index, membership, model):
    read(e["read"], leader, term, {index: model})
    states = e["voters"]
    check(isinstance(states, list) and len(states) == len(membership) and
          {uint(s["id"], 1) for s in states} == membership, "incomplete voter set")
    expected = image(model)
    for s in states:
        role = "leader" if s["id"] == leader else "follower"
        exact((s["term"], s["commit"], s["applied"], s["last"], s["role"],
               s["hash"], s["hash_error"], s["pipeline"], s["incremental"]),
              (term, index, index, index, role, expected, None, True, True),
              "voter frontier or independent logical image mismatch")
    return len(states)


def self_hashes():
    parent = Path(__file__).resolve().parent
    return {"verified_by": digest(__file__), "driver_sha256": digest(parent/"live.py")}


def verify(events, *, prefix=False):
    check(0 < len(events) <= MAX_EVENTS, "empty or oversized trace")
    check(all(uint(prev["at"], 1) <= uint(cur["at"], 1) for prev, cur in
              zip(events, events[1:])), "time reversal")
    pos = 0

    def take(kind):
        nonlocal pos
        check(pos < len(events) and events[pos]["kind"] == kind, f"expected event: {kind}")
        pos += 1
        return events[pos-1]

    def empty():
        check(pos == len(events), "trailing transcript records")

    h = take("begin")
    exact((h["schema"], h["voters"], h["pipeline"], h["tls"], h["binary_sha256"], h["sources"]),
          (1, 5, True, False, BASE, PINS), "unexpected fixture provenance")
    for k, val in self_hashes().items():
        exact(h[k], val, "driver/verifier bytes do not match trace")
    init = take("seed")
    old, term, idx = uint(init["leader"], 1), uint(init["term"], 1), uint(init["index"], 1)
    check(old in MEMBERS, "not a member")
    old_term = term

    with sqlite3.connect(":memory:") as db:
        db.execute(DDL)
        db.executemany("INSERT INTO ledger VALUES (?,0)", [(1,), (2,), (3,)])
        comparisons = 0

        def barrier(kind, members):
            return frontier(take(kind), leader, term, idx, members, rows(db))

        def rounds(increments, stage, serial):
            nonlocal idx
            for delta in increments:
                event = take(stage)
                q, w = event["reader"], event["writer"]
                (qs, qm, qe), (ws, wm, we) = [
                    tuple(uint(call[n], 1) for n in ("start", "sent", "end")) for call in (q, w)]
                check(events[pos-2]["at"] <= min(qs, ws)
                      and qs <= qm and ws <= wm and max(qm, wm) <= min(qe, we)
                      and max(qe, we) <= event["at"], "reader/writer send windows did not overlap")
                prior = rows(db)
                req = guarded(idx, serial, 1, delta)
                update(db, 1, delta)
                ack(w, req, leader, term, idx+1)
                read(q, leader, term, {idx: prior, idx+1: rows(db)})
                idx += 1
                serial += 1

        leader = old
        rounds(BEFORE, "before", 1)
        comparisons += barrier("all_before", MEMBERS)
        committed = take("discarded_response")
        exact(committed["request"], guarded(idx, 40, 2, 17), "wrong discarded request")
        exact((committed["target"], committed["read_response"]), (old, False),
              "discarded response was consumed or misrouted")
        update(db, 2, 17)
        idx += 1
        comparisons += frontier(committed, old, term, idx, MEMBERS, rows(db))

        staged = take("minority_staged")
        wanted = guarded(idx, 41, 3, 19)
        exact(staged["request"], wanted, "wrong staged request")
        exact((staged["target"], staged["term"], staged["commit"], staged["applied"],
               staged["pending"], staged["role"], staged["no_application_bytes"]),
              (old, term, idx, idx, 1, "leader", True), "minority advanced or replied")
        exact(staged["entry"], {"index": idx+1, "term": term, "kind": "UPDATE", "committed": False},
              "missing staged predecessor entry")
        exact(sorted(staged["links"], key=lambda s: s["id"]),
              [{"id": i, "in": True, "out": True} for i in sorted(MEMBERS-{old})],
              "minority without explicit link evidence")
        cut = take("stopped")
        exact((cut["voter"], cut["exit_code"]), (old, -9), "wrong process stopped")
        replacement = take("elected")
        leader, term = uint(replacement["leader"], 1), uint(replacement["term"], 1)
        check(leader in MEMBERS-{old} and term > old_term, "not higher-term replacement")
        idx += 1
        exact(replacement["entry"], {"index": idx, "term": term, "kind": "noop", "committed": True},
              "new committed no-op did not replace old entry")

        reconciled = take("reconciled")
        running = MEMBERS-{old}
        expected = rows(db)
        exact(expected, [[1, sum(BEFORE)], [2, 17], [3, 0]], "incorrect reconciliation model")
        comparisons += frontier(reconciled, leader, term, idx, running, expected)
        expiry = int(wanted["guarded_request_id"].split(".")[1])
        check(idx+1 <= expiry, "guarded request outside retry deadline")
        if prefix:
            empty()
            return {"request": wanted, "leader": leader, "term": term, "next_index": idx+1}

        replay = take("one_retry")
        ack(replay, wanted, leader, term, idx+1)
        update(db, 3, 19)
        idx += 1
        rounds(AFTER, "after", 10)
        comparisons += barrier("survivors", running)
        exact(take("restarted")["voter"], old, "wrong voter brought back")
        comparisons += barrier("all_after", MEMBERS)
        take("complete")
        empty()
        return dict(capture_consistent=True, strict_soak_qualified=False, voter_count=5,
                    old_leader=old, replacement=leader, final_index=idx,
                    logical_image_comparisons=comparisons, mixed_rounds_each_side=3,
                    guarded_retries=1, discarded_committed_write_retries=0,
                    final_rows=rows(db))


def records(path):
    def pairs(xs):
        val = dict(xs)
        check(len(val) == len(xs), "duplicate JSON key")
        return val
    def reject(s):
        raise ValueError("nonfinite JSON value")
    with path.open(encoding="utf-8") as f:
        data = f.read(128_001)
    check(0 < len(data) <= 128_000 and data.endswith("\n"), "invalid capture size or framing")
    return [json.loads(line, object_pairs_hook=pairs, parse_constant=reject)
            for line in data.splitlines()]


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("trace", type=Path)
    p.add_argument("--expected-sha256", help="optional independently recorded capture hash")
    args = p.parse_args()
    capture = digest(args.trace)
    if args.expected_sha256:
        exact(capture, args.expected_sha256, "unexpected capture digest")
    print(json.dumps(verify(records(args.trace)) | {"trace_sha256": capture}, sort_keys=True))
