#!/usr/bin/env python3
"""Exercise bounded reads exclusively via an explicitly supplied native TCP binary.

Disposable loopback voters and credentials. Reports only generated fixture
values, read frontiers, binary/source hashes and aggregate worker counters.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import tempfile
from threading import Barrier, Lock

from core_qualification_guarded_live import (
    PrivateCluster, check, evidence, guard, semantic, update,
)


class QueryCluster(PrivateCluster):
    def __init__(self, binary, root, workers=4, limit=24):
        super().__init__(binary, root)
        self.workers, self.limit = workers, limit
        self.reader = secrets.token_hex(16)

    def start(self, i):
        check(i not in self.processes, "unexpected double start")
        cfg = {k: v for k, v in os.environ.items() if not k.upper().startswith("TITAN_")}
        cfg.update(TITAN_TOKEN=self.admin, TITAN_PEER_TOKEN=self.peer,
                   TITAN_READER_TOKEN=self.reader, TITAN_READER_TABLES='["ledger"]',
                   TITAN_INCREMENTAL_SQL="1", TITAN_QUERY_WORKERS=str(self.workers),
                   TITAN_QUERY_LIMIT=str(self.limit))
        with (self.root / f"voter-{i}.log").open("ab") as log:
            self.processes[i] = subprocess.Popen(
                [str(self.binary), "--id", str(i), "--peers", self.peers,
                 "--data", str(self.root / f"voter-{i}")],
                env=cfg, stdin=subprocess.DEVNULL, stdout=log, stderr=log,
            )


POINT = "SELECT balance FROM ledger WHERE id=1"
RANGE = "SELECT id, balance FROM ledger WHERE id>=1 AND id<=128 ORDER BY id"
AGG = "SELECT SUM(balance),COUNT(*) FROM ledger WHERE id>=1 AND id<=128"


def run(c):
    for i in c.ports:
        c.start(i)
    state = c.elect()
    leader = state["id"]
    check(state["parallel_reads"]["workers"] == c.workers, "pool not running")

    def serial(text, **extra):
        return c.ok(leader, {"type": "sql", "sql": text, **extra})

    def read(text, params=None):
        answer = c.ok(leader, {"type": "query", "token": c.reader,
                               "sql": text, "params": params or []})
        check(answer.get("read_path") == "quorum", "quorum bypassed")
        return answer

    def pool():
        return c.status(leader)["parallel_reads"]

    serial("CREATE TABLE ledger (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL, tag TEXT UNIQUE)")
    serial("CREATE TABLE other (id INTEGER PRIMARY KEY)")
    values = ",".join(f"({i},0,'row-{i}')" for i in range(1, 161))
    serial("INSERT INTO ledger VALUES " + values)

    before = pool()["submitted"]
    for sql in ["SELECT * FROM other WHERE id=1", "UPDATE ledger SET balance=99 WHERE id=1"]:
        denied = c.request(leader, {"type": "query", "token": c.reader, "sql": sql})
        check(denied.get("code") == "UNAUTHORIZED", "role scope not enforced")
    check(pool()["submitted"] == before, "unauthorized input was delegated")
    examples = [(POINT, []), (AGG, []), (RANGE, []),
                ("SELECT balance,tag FROM ledger WHERE id>=? AND id<? ORDER BY id DESC LIMIT 10 OFFSET 4", [9, 84]),
                ("SELECT * FROM ledger WHERE tag=?", ["row-70"]),
                ("SELECT * FROM ledger WHERE tag=?", ["absent"])]
    for sql, args in examples:
        expected = serial(sql, params=args)
        got = read(sql, args)
        check(semantic(expected) == semantic(got), "serial/worker result or plan mismatch")
    check(pool()["submitted"] == before + len(examples), "comparison silently bypassed workers")
    for sql in ["SELECT * FROM ledger WHERE id>=1", "SELECT COUNT(*) FROM ledger"]:
        check(semantic(serial(sql)) == semantic(read(sql)), "serial fallback changed results")
    check(pool()["fallback"] == 2, "over-limit range or aggregate did not fall back")
    serial("BEGIN", tx="explicit")
    serial("UPDATE ledger SET balance=91 WHERE id=1", tx="explicit")
    check(serial(POINT, tx="explicit")["result"]["rows"] == [[91]], "private tx visibility")
    check(read(POINT)["result"]["rows"] == [[0]], "dirty result")
    serial("ROLLBACK", tx="explicit")
    initial = read(POINT)
    start_index = initial["index"]
    check(initial["result"]["rows"] == [[0]], "rollback changed committed state")
    evidence("parallel_fenced", leader=leader, term=state["term"], initial=start_index,
             authorized_comparisons=len(examples), rejected=2, serial_fallback=2,
             explicit_read=91, autocommit_read=0)

    # Six readers race one writer. Every result must equal the *entire*
    # committed version at its own reported index, not just some allowed prefix.
    readers = 6
    ready = Barrier(readers + 1, timeout=10)
    latest = [(start_index, 0)]
    lock = Lock()

    def writer():
        ready.wait()
        for value in range(1, 25):
            ack = c.ok(leader, update(1, 1, rid=guard(start_index + 128, value)))
            check(ack["result"]["affected"] == 1, "wrong guarded result")
            with lock:
                latest.append((ack["index"], value))
            seen = read(POINT)
            check(seen["index"] >= ack["index"] and seen["result"]["rows"] == [[value]],
                  "acknowledged effect not visible")

    def reader(slot):
        ready.wait()
        history = []
        for j in range(18):
            mode = (j + slot) % 3
            with lock:
                floor = latest[-1][0]
            seen = read([POINT, RANGE, AGG][mode])
            rows = seen["result"]["rows"]
            check(seen["index"] >= floor, "reported index predates acknowledged write")
            if mode == 1:
                check(len(rows) == 128 and rows[0][0] == 1
                      and rows[1:] == [[i, 0] for i in range(2, 129)], "mixed range rows")
            if mode == 2:
                check(len(rows) == 1 and rows[0][1] == 128, "invalid aggregate")
            history.append((floor, seen["index"], mode, rows[0][int(mode == 1)]))
        return history

    with ThreadPoolExecutor(max_workers=readers + 1) as threads:
        writes = threads.submit(writer)
        batches = [threads.submit(reader, i) for i in range(readers)]
        writes.result()
        histories = [batch.result() for batch in batches]
    values = dict(latest)
    check(len(values) == 25, "missing or repeated write index")
    for history in histories:
        for _, observed, _, value in history:
            check(observed in values and values[observed] == value, "wrong snapshot label")
    saved = c.status(leader)
    profile = saved["engine"]["last_local_apply"]
    check(profile["incremental"] is True and profile["logical_image_bytes"] == 0,
          "incremental point write fell back under readers")
    counters = saved["parallel_reads"]
    check(counters["submitted"] == len(examples) + 2 + 24 + readers * 18,
          "eligible read fell back")
    check(counters["completed"] == counters["submitted"] and counters["charged_bytes"] == 0
          and counters["outstanding"] == 0 and counters["worker_failed"] == 0,
          "worker failure or budget leak")
    evidence("parallel_history", writes=latest, histories=histories,
             fields=["ack_floor", "read_index", "kind_0_point_1_range_2_agg", "balance"],
             last_incremental=profile["index"], logical_image_bytes=profile["logical_image_bytes"],
             counters=counters)

    frontier = latest[-1][0]
    for i in c.ports:
        c.caught(i, frontier)
    check(c.snapshot(leader) == frontier, "compaction displaced frontier")
    old_leader = leader
    c.stop(old_leader)
    replacement = c.elect()
    leader = replacement["id"]
    result = read(POINT)
    check(result["result"]["rows"] == [[24]] and result["index"] >= frontier
          and result["term"] > state["term"], "replacement lost acknowledged state")
    c.start(old_leader)
    c.caught(old_leader, result["index"])
    evidence("parallel_replacement", old=old_leader, new=leader, term=result["term"],
             index=result["index"], balance=24, reopened=old_leader)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--binary", required=True, type=Path)
    p.add_argument("--work-parent", required=True, type=Path)
    args = p.parse_args()
    binary, parent = args.binary.resolve(strict=True), args.work_parent.resolve(strict=True)
    evidence("parallel_start", binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),
             source_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
             fixture_sha256=hashlib.sha256(Path(__file__).with_name(
                 "core_qualification_guarded_live.py").read_bytes()).hexdigest())
    with tempfile.TemporaryDirectory(prefix="titan-indexed-live-", dir=parent) as tmp:
        cluster = QueryCluster(binary, Path(tmp))
        try:
            run(cluster)
        finally:
            cluster.dispose()
