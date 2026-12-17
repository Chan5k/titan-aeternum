#!/usr/bin/env python3
"""Offline G1 history -> snapshot commitments. No native run; no engine imports."""
import argparse
from collections import deque
from copy import deepcopy
from functools import lru_cache
import hashlib
import json
from pathlib import Path
import struct
from verify import check, canonical, identical, Invalid, read


# Pin the archived inputs at approved tree e229925faddcabf80c0d48889ece2ec96da59035.
MANIFEST = "4e2089c86f2925794bfe349e85f4fea6f936516b100696002ba38c945d306ceb"
ADD = "UPDATE ledger SET balance=balance+? WHERE id=?"
DOUBLE = "UPDATE ledger SET balance=balance*2+3 WHERE id=1"
DUP = "INSERT INTO ledger VALUES (1,99)"
CUT = {"ack": 144, "journal": 132, "between": 139, "durable": 144}
BARRIERS = ["journal", "frame-134", "durable"]


def sha(blob):
    return hashlib.sha256(blob).digest()


def value(obj):
    # JSON values use sorted maps; typed structs use schema declaration order.
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def schedule():
    """Construct the commands from the documented fixture, not from observed outcomes."""
    def sql(text, args=None, deadline=0, nonce=0):
        req = dict(type="sql", sql=text, params=args or [])
        if nonce:
            req["guarded_request_id"] = f"r1.{deadline}.{nonce:032x}"
        return req

    commands = [None, sql("CREATE TABLE ledger (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL)"),
                sql("INSERT INTO ledger VALUES (1,0)"), sql(ADD, [1, 1], 4, 1), None]
    commands += [sql(ADD, [1, 1], i + 4, i) for i in range(2, 129)]
    a, b = sql(ADD, [7, 1], 144, 2001), sql(DUP, [], 144, 2002)
    c, d = sql(DOUBLE, [], 144, 2003), sql(ADD, [-8, 1], 144, 2004)
    burst = [a, commands[-1], sql(ADD, [999, 1], 132, 128), b, a, commands[3], c,
             b, sql(ADD, [13, 1], 144, 2001), d, c, d]
    return commands + burst + [None] + burst + [commands[3], *commands[5:9], None, commands[3], b, a]


def mutation_result(operator, affected):
    return dict(affected=affected, rows=[], columns=[], plan=[dict(
        actual_rows=affected, detail="ledger", estimated_cost=None, estimated_rows=None,
        id=0, operator=operator, parent=None)])


def receipt(public, result, index):
    rid = public["guarded_request_id"]
    scoped = sha(value(["titan-guarded-sql/v1", "admin", rid])).hex()
    internal = rid.rsplit(".", 1)[0] + "." + scoped
    command = dict(type="sql", sql=public["sql"], params=public["params"],
                   request_id=internal, guarded_request=True)
    data = value({"Err": result["error"]} if "error" in result else {"Ok": result})
    meta = dict(id=internal, guarded=True, index=index,
                hash=list(sha(value(command))), result_hash=list(sha(data)))
    return (public, result, meta, data)


def snapshot(index, version, balance, fifo, events, writes, aborted, hits):
    state = dict(guarded_format=True, applied=index, head=version, version=version,
                 active={}, receipts=[v[2] for v in fifo.values()], history=list(events),
                 committed=writes, aborted=aborted, conflicts=0, expired=0, reads=0,
                 writes=writes, deduplicated=hits)
    cols = [dict(name=name, kind="Integer", primary=primary, unique=primary,
                 nullable=False, reference=None, default=None)
            for name, primary in [("id", True), ("balance", False)]]
    table = dict(cols=cols, rows={"i8000000000000001": [1, balance]}, unique={}, serial=0)
    parts = [canonical(state), canonical(dict(tables=dict(ledger=table))), *(v[3] for v in fifo.values())]
    body = b"TITNSM02" + b"".join(struct.pack("<Q", len(p)) + p for p in parts)
    return dict(bytes=len(body) + 32, snapshot_sha256=sha(body + sha(body)).hex(),
                receipt_indices=[r["index"] for r in state["receipts"]])


@lru_cache(maxsize=1)
def model():
    fifo, results, history, snapshots = {}, {}, [], {}
    events = deque(maxlen=64)
    inserts, evictions = {}, {}
    balance = version = hits = writes = aborted = 0
    for i, req in enumerate(schedule(), 1):
        row = dict(index=i, request=req)
        history.append(row)
        if req is None:
            row["kind"] = "noop"
            continue
        rid = req.get("guarded_request_id")
        if rid in fifo:
            first, answer, _, _ = fifo[rid]
            hits += 1
            if req != first:
                answer = dict(code="REQUEST_ID_CONFLICT", error="request_id reused with a different command")
        elif rid and int(rid.split(".")[1]) < i:
            answer = dict(code="REQUEST_EXPIRED", error="REQUEST_EXPIRED: request ID expired; reconcile the original outcome before any retry")
        else:
            if req["sql"] == DUP:
                aborted += 1
                answer = dict(code="SQL_ERROR", error="duplicate primary key")
                status = "error"
            else:
                if req["sql"] == ADD:
                    balance += req["params"][0]
                elif req["sql"] == DOUBLE:
                    balance = 2 * balance + 3
                writes += 1
                version = i
                answer = mutation_result({2: "Create Table", 3: "Insert"}.get(i, "Update"), int(i != 2))
                status = "commit"
            events.append(dict(index=i, tx="autocommit", status=status, version=version))
            if rid:
                check(i <= int(rid.split(".")[1]) <= i + 127, "invalid scheduled admission")
                if len(fifo) == 128:
                    evictions[i] = fifo.pop(next(iter(fifo)))[2]["index"]
                fifo[rid] = receipt(req, answer, i)
                inserts[i] = i
        results[i] = answer
        if "affected" in answer:
            row.update(kind="success", affected=answer["affected"])
        else:
            row["kind"] = {"REQUEST_EXPIRED": "expired", "SQL_ERROR": "sql_error",
                           "REQUEST_ID_CONFLICT": "conflict"}[answer["code"]]
        if i in (132, 133, 139, 140, 144, 162, 166):
            snapshots[i] = snapshot(i, version, balance, fifo, events, writes, aborted, hits)
    check(balance == 265 and len(history) == 166, "inconsistent fixture")
    return history, results, snapshots, inserts, evictions


def frames(layer, expected, inserts=None, evictions=None):
    seq = 133 + len(expected)
    check(layer["physical"] == seq and identical(layer["fences"], [seq - seq % 2, seq - 1 + seq % 2]),
          "physical frontier")
    check(len(layer["frames"]) == len(expected), "frame count")
    for number, (f, positions) in enumerate(zip(layer["frames"], expected), 134):
        check(f["sequence"] == number and identical(f["indices"], positions), "frame ordering")
        if inserts is not None:
            check(0 < f["payload"] <= 4096, "out-of-budget Engine frame")
            for key, events in (("inserted", inserts), ("evicted", evictions)):
                check(identical(f[key], [events[i] for i in positions if i in events]), "frame FIFO edits")
        else:
            check(f["through"] == positions[-1], "journal commit frontier")


def reconcile(rows):
    history, results, snapshots, inserts, evictions = model()
    check(rows[0]["check"] == "begin" and rows[-1] == {"check": "complete", "result": "pass"},
          "incomplete G1")
    actual = [r["entries"] for r in rows if r["check"] == "public-history"]
    check(identical(actual, [history]), "public schedule or classified outcome mismatch")
    burst = [{k: v for k, v in h.items() if k != "index"} for h in history[132:144]]
    answers = [results[i] for i in range(133, 145)]
    ack = [r for r in rows if r["check"] == "ack"]
    check(len(ack) == 1 and identical(ack[0]["replies"], answers), "control ACKs")
    comparisons = 0
    for case, cut in CUT.items():
        events = [r for r in rows if r.get("case") == case]
        selected, passed = events[0], events[-1]
        check(selected["check"] == "selected" and selected["raft_applied"] == 132
              and selected["journal_sequence"] == 133 and selected["frame_bytes"] == 4096
              and selected["seed_receipts"] == 128 and identical(selected["burst"], burst),
              "wrong selected state")
        gates = [r for r in events if r["check"] == "silent-gate"]
        group_frames = {132: 0, 139: 1, 144: 2}[cut]
        check([g["barrier"] for g in gates] == BARRIERS[:group_frames + 1]
              and all(g["sockets"] == 12 for g in gates), "wrong gate")
        expected = [("cut", cut)]
        if cut < 144:
            expected.extend([("interrupted", cut + 1), ("caught-up", 144)])
        expected.extend([("retried", 162), ("reopened", 166)])
        records = [r for r in events if r["check"] == "canonical"]
        check([(r["stage"], r["engine"]["applied"]) for r in records] == expected, "recovery schedule")
        for record, (_, index) in zip(records, expected):
            proof, engine, journal = record["proof"], record["engine"], record["journal"]
            oracle = snapshots[index]
            check(proof["index"] == index and proof["receipt_count"] == 128
                  and proof["incremental_metadata"] is True
                  and proof["checkpoint_sequence"] == engine["checkpoint_sequence"] == 133
                  and proof["sequence"] == engine["physical"]
                  and proof["synchronous_legacy_sha256"] == oracle["snapshot_sha256"]
                  and all(identical(proof[k], v) for k, v in oracle.items()),
                  f"canonical commitment differs at {case}/{index}")
            grouping = [list(range(133, 140)), list(range(140, 145))][:group_frames]
            frames(engine, grouping + [[i] for i in range(cut + 1, index + 1)], inserts, evictions)
            check(journal["committed"] == max(index, 144), "lost committed journal")
            frames(journal, [list(range(133, 145))] + [[i] for i in range(145, index + 1)])
            if index <= 144:
                check(identical(journal, records[0]["journal"]), "changed Journal during replay")
            comparisons += 1
        retries = [r for r in events if r["check"] == "retry"]
        check(len(retries) == 1 and retries[0]["balance"] == 265
              and retries[0]["ordinary_replay_frames"] == 144 - cut
              and identical(retries[0]["replies"], answers)
              and identical(retries[0]["expired"], [results[i] for i in range(158, 162)]),
              "retry disagreement")
        check(passed["check"] == "arm-pass" and passed["cut_hash"] == snapshots[cut]["snapshot_sha256"]
              and passed["final"] == snapshots[162]["snapshot_sha256"]
              and passed["reopened"] == snapshots[166]["snapshot_sha256"]
              and passed["history_sha256"] == sha(value(history)).hex()
              and identical(passed["answers"], answers), "arm summary")
    check(comparisons == 16 == sum(r["check"] == "canonical" for r in rows), "comparison count")
    return dict(scope="offline archive only; not a new native execution", arms=len(CUT),
                comparisons=comparisons, distinct_logical_prefixes=len(snapshots),
                reopened_sha256=snapshots[166]["snapshot_sha256"])


def negative(rows):
    rejected = []
    for path, replacement, reason in [
        (("proof", "receipt_indices", 0), 999, "canonical commitment"),
        (("proof", "bytes"), 0, "canonical commitment"),
        (("proof", "snapshot_sha256"), "0" * 64, "canonical commitment"),
        (("engine", "frames", 0, "evicted"), [], "frame FIFO edits"),
        (("engine", "fences", 0), 999, "physical frontier"),
        (("journal", "committed"), 139, "lost committed journal"),
    ]:
        broken = deepcopy(rows)
        obj = next(r for r in broken if r["check"] == "canonical" and r["case"] == "between")
        for key in path[:-1]:
            obj = obj[key]
        check(obj[path[-1]] != replacement, "ineffective control")
        obj[path[-1]] = replacement
        try:
            reconcile(broken)
        except Invalid as exc:
            check(reason in str(exc), f"unexpected control failure: {exc}")
            rejected.append(".".join(map(str, path)))
        else:
            raise RuntimeError(f"accepted corrupted {path}")
    return rejected


def archived(root):
    folder = root / "evidence/velocity-group/g1"
    manifest = (folder / "run.sha256").read_bytes()
    check(sha(manifest).hex() == MANIFEST, "not the reviewed archival manifest")
    files = manifest.decode().splitlines()
    for entry in files:
        expected, name = entry.split("  ", 1)
        check(sha((root / name).read_bytes()).hex() == expected, f"manifest mismatch: {name}")
    rows = list(read(folder / "native.jsonl"))
    report = reconcile(rows)
    report.update(manifest_entries=len(files), corruptions_rejected=negative(rows))
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("repo", type=Path)
    print(json.dumps(archived(parser.parse_args().repo), sort_keys=True))
