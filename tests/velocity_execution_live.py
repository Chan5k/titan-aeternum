#!/usr/bin/env python3
"""Authenticated, disposable three-voter test. Release binaries, not test hooks."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import tempfile
from time import perf_counter_ns

from core_qualification_guarded_live import PrivateCluster, check, evidence


class Cluster(PrivateCluster):
    def __init__(self, binary, root, prepared):
        super().__init__(binary, root)
        self.reader = secrets.token_hex(16)
        self.prepared = prepared

    def start(self, i):
        check(i not in self.processes, "unexpected double start")
        env = {k: v for k, v in os.environ.items() if not k.upper().startswith("TITAN_")}
        env.update(TITAN_TOKEN=self.admin, TITAN_PEER_TOKEN=self.peer, TITAN_INCREMENTAL_SQL="1",
                   TITAN_READER_TOKEN=self.reader, TITAN_READER_TABLES='["ledger"]',
                   TITAN_PREPARED_READS=str(int(self.prepared)))
        with (self.root / f"voter-{i}.log").open("ab") as log:
            self.processes[i] = subprocess.Popen(
                [str(self.binary), "--id", str(i), "--peers", self.peers,
                 "--data", str(self.root / f"voter-{i}")],
                env=env, stdin=subprocess.DEVNULL, stdout=log, stderr=log)


def exercise(c):
    for i in (1, 2, 3):
        c.start(i)
    leader = c.elect()["id"]

    def write(sql, params=(), **kw):
        return c.ok(leader, dict(type="sql", sql=sql, params=params, **kw))

    def read(sql, params, expected, admin=False):
        start = perf_counter_ns()
        out = c.ok(leader, dict(type="query", sql=sql, params=params,
                                token=c.admin if admin else c.reader))
        elapsed = perf_counter_ns() - start
        check(out["read_path"] == "quorum" and out["result"]["rows"] == expected,
              "wrong read path or result: " + str(out))
        return elapsed, out["result"]["plan"], dict(
            param=params[0], columns=out["result"]["columns"], rows=out["result"]["rows"],
            index=out["index"], read_path=out["read_path"], elapsed_ns=elapsed)

    n = 10000
    write("CREATE TABLE ledger (id INTEGER PRIMARY KEY, amount INTEGER, label TEXT)")
    write("CREATE TABLE restricted (id INTEGER PRIMARY KEY, amount INTEGER, label TEXT)")
    write("INSERT INTO restricted VALUES (1, 200, 'red')")
    amounts = [None if i % 7 == 0 else i % 127 - 63 for i in range(n)]
    seed = ",".join(f"({i},{v if v is not None else 'NULL'},'row{i}')" for i, v in enumerate(amounts))
    ix = write("INSERT INTO ledger VALUES " + seed)["index"]
    for i in (1, 2, 3):
        c.caught(i, ix)
    start_status = c.status(leader)
    point = "SELECT amount, label FROM ledger WHERE id=$1"
    fold = "SELECT COUNT(*), SUM(amount) FROM ledger WHERE amount >= $1"
    for case, sql, repeats in (("point", point, 64), ("fold", fold, 20)):
        samples, witnesses = [], []
        for j in range(repeats + 3):
            if case == "point":
                p = (j * 419) % n
                expected = [[amounts[p], f"row{p}"]]
            else:
                p = 13 - j
                selected = [x for x in amounts if x is not None and x >= p]
                expected = [[len(selected), sum(selected) if selected else None]]
            ns, plan, witness = read(sql, [p], expected)
            witnesses.append(witness)
            if j >= 3:
                samples.append(ns)
        evidence(case, sql=sql, client_wall_ns=samples, last_plan=plan, warmups=3,
                 n=n, observations=witnesses, includes="new TCP connection, JSON, reader credential, quorum, result check excluded")
    end = c.status(leader)
    check(start_status["applied_index"] == end["applied_index"], "reads wrote log entries")
    stats = end["engine"].get("prepared_reads")
    if c.prepared:
        check(stats and stats["indexed"] == 67 and stats["aggregates"] == 23
              and stats["hits"] == 88 and stats["prepared"] == 2, str(stats))
    else:
        check(not stats, "cache unexpectedly enabled")
    evidence("counters", prepared_reads=stats, leader=leader, index=ix)

    private = point.replace("ledger", "restricted")
    read(private, [1], [[200, "red"]], admin=True)
    denied = c.request(leader, dict(type="query", sql=private, params=[1], token=c.reader))
    check(not denied["ok"] and denied["code"] == "UNAUTHORIZED", "scope leaked")
    read(point, [1.0], [[amounts[1], "row1"]])
    read(point, [None], [])
    bad = c.request(leader, dict(type="query", sql=point, params=["1"], token=c.reader))
    check(not bad["ok"] and bad["error"] == "incompatible comparison", str(bad))
    write("BEGIN", tx="active")
    write("UPDATE ledger SET amount=999 WHERE id=1", tx="active")
    read(point, [1], [[amounts[1], "row1"]])
    check(write(point, [1], tx="active")["result"]["rows"] == [[999, "row1"]],
          "transaction stopped seeing its own changes")
    write("COMMIT", tx="active")
    read(point, [1], [[999, "row1"]])
    write("DROP TABLE ledger")
    write("CREATE TABLE ledger (label TEXT, id INTEGER PRIMARY KEY, amount INTEGER)")
    write("INSERT INTO ledger VALUES ('new',1,27)")
    read(point, [1], [[27, "new"]])
    read(fold, [27], [[1, 27]])
    after = c.status(leader)["engine"].get("prepared_reads")
    if c.prepared:
        check(after["invalidated"] >= 2, "schema change did not invalidate both cached plans")
    evidence("controls", scope_denied=denied["code"], type_error=bad["error"],
             committed=[[999, "row1"]], rebound=[[27, "new"]], prepared_reads=after)
    c.stop(leader)
    failover_started = perf_counter_ns()
    leader = c.elect()["id"]
    read(point, [1], [[27, "new"]])
    read(fold, [28], [[0, None]])
    evidence("replacement", leader=leader, last_verified=[[0, None]],
             kill_reaped_to_two_valid_reads_ns=perf_counter_ns()-failover_started)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--binary", type=Path, required=True)
    p.add_argument("--prepared", action="store_true")
    args = p.parse_args()
    binary = args.binary.resolve(strict=True)
    evidence("native", sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),
             prepared=args.prepared, voters=3, network="loopback", durability="default", incremental=True)
    with tempfile.TemporaryDirectory(prefix="velocity-execution-") as root:
        lab = Cluster(binary, Path(root), args.prepared)
        try:
            exercise(lab)
        finally:
            lab.dispose()
