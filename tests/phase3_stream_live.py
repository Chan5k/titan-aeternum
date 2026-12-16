"""Exercise OMEGA on private, disposable native TITAN voters. Never accesses a user cluster."""
from __future__ import annotations

import argparse
import concurrent.futures
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
import titan_client
from phase2_native import Native, local_scope
from phase2_read_perf import aligned
from phase3_stream import Backpressure, InvariantError, Stream, windows, int_range, key, Event

BASE = 28500
titan_client.PORT_BASE = BASE
GROUPS = ["risk", "ops"]
CHECK = unittest.TestCase()
CLI = [sys.executable, "-B", str(Path(__file__).resolve().parents[1] / "tools" / "phase3_stream.py"),
       "--port-base", str(BASE)]


def emit(name, **values):
    print(json.dumps({"check": name, **values}, sort_keys=True), flush=True)


def persisted(client):
    return {
        name: client.query("SELECT * FROM omega_" + name + " ORDER BY 1")["rows"]
        for name in ("source", "events", "heads", "offsets", "windows")
    }


def independent(state, expected):
    # Recompute independently. Derive sliding memberships by enumerating a
    # finite lattice over this workload instead of calling production windows().
    counts = {0: 0, 1: 0}
    latest = {0: -1, 1: -1}
    late = {0: 0, 1: 0}
    balances = {}
    rollups = {}
    events = {e[0]: e for e in state["events"]}
    CHECK.assertEqual(len(events), len(expected))
    for ident, sku, part, instant, delta in expected:
        counts[part] += 1
        before = balances.get(sku, (part, 0))[1]
        balances[sku] = (part, before + delta)
        CHECK.assertEqual(events[ident][:9], [ident, f"{part}:{counts[part]}", part, counts[part],
                                              instant, sku, delta, before, before + delta])
        if instant < latest[part] - 5000:
            late[part] += 1
            continue
        latest[part] = max(latest[part], instant)
        for group in GROUPS:
            for kind, step in (("tumbling", 60000), ("sliding", 30000)):
                for start in range(0, 300001, step):
                    if start <= instant < start + 60000:
                        line = (f"{group}:{part}", sku, kind, start, start + 60000)
                        n, total = rollups.get(line, (0, 0))
                        rollups[line] = (n + 1, total + delta)
    CHECK.assertEqual(sorted(state["source"]), sorted([k, p, q] for k, (p, q) in balances.items()))
    CHECK.assertEqual(sorted(r[1:] for r in state["windows"]),
                      sorted([*k, n, v] for k, (n, v) in rollups.items()))
    CHECK.assertEqual(len(state["offsets"]), len(GROUPS) * 2)
    CHECK.assertEqual(len(state["heads"]), 2)
    for part, tail, digest, max_lag, subscriptions in state["heads"]:
        CHECK.assertEqual([tail, max_lag, subscriptions], [counts[part], 4, len(GROUPS)])
        for group in GROUPS:
            CHECK.assertIn([f"{group}:{part}", group, part, tail, digest,
                            latest[part], late[part]], state["offsets"])
    emit("independent-replay", counts=counts, high_ms=latest, late=late,
         window_rows=len(rollups), entities=balances)


def crash_worker(point):
    # Deliberately abandon a real transaction in a child process (no context
    # manager unwinding). Parent supplies a disposable cluster credential only.
    class Cut(titan_client.Client):
        def sql(self, sql, *args, **kwargs):
            result = super().sql(sql, *args, **kwargs)
            if sql.startswith(point):
                emit("worker-exit", after=point, pid=os.getpid())
                os._exit(79)
            return result
    stream = Stream(Cut())
    if point in ("INSERT INTO omega_events", "COMMIT"):
        stream.publish("retry", "cable", 0, 120000, 20)
    else:
        stream.consume("risk", 0)
    raise RuntimeError("Crash boundary was not reached")


def cut(point, root):
    child = subprocess.run([sys.executable, "-B", str(Path(__file__).resolve()),
                            "--child", point, "--guard", str(root)], timeout=40, check=False)
    CHECK.assertEqual(child.returncode, 79)


def test(lab):
    client = titan_client.Client()
    stream = Stream(client)
    stream.install(GROUPS, partitions=2, max_lag=4)
    CHECK.assertEqual(len(stream.status()), 4)
    initial = persisted(client)
    CHECK.assertEqual(stream.view("risk", 0), [])
    CHECK.assertIsNone(stream.dashboard("risk", 0)["watermark_ms"])
    cut("INSERT INTO omega_events", lab.dir)
    CHECK.assertEqual(persisted(client), initial)
    expected = [
        ("retry", "cable", 0, 120000, 20), ("boundary", "cable", 0, 115000, 4),
        ("late", "cable", 0, 114999, -5), ("latest", "ram", 0, 195000, 18),
        ("west", "panel", 1, 105000, 7), ("start", "panel", 1, 110000, 1),
    ]
    # Worker receives commit but dies before delivering its result to the application.
    cut("COMMIT", lab.dir)
    first = stream.publish(*expected[0])
    CHECK.assertEqual(first, stream.publish(*expected[0]))
    with CHECK.assertRaises(ValueError):
        stream.publish("retry", "cable", 0, 120000, 21)
    with CHECK.assertRaises(ValueError):
        stream.publish("moved", "cable", 1, 150000, 1)
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        same = [pool.submit(Stream(titan_client.Client()).publish, *expected[1]) for _ in range(2)]
        CHECK.assertEqual(same[0].result(), same[1].result())
    for change in expected[2:]:
        stream.publish(*change)
    before = persisted(client)
    with CHECK.assertRaises(Backpressure):
        stream.publish("blocked", "cable", 0, 200000, 1)
    CHECK.assertEqual(persisted(client), before)
    emit("producer-and-pressure", sources=before["source"], lag=stream.status())
    cut("UPDATE omega_offsets", lab.dir)
    CHECK.assertEqual(persisted(client), before)
    CHECK.assertEqual(first, stream.consume("risk", 0))
    with CHECK.assertRaises(Backpressure):
        stream.publish("blocked", "cable", 0, 200000, 1)
    # Two competing consumers race for the same group/partition.
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(Stream(titan_client.Client()).consume, "ops", 0) for _ in range(2)]
        seqs = [f.result().seq for f in futures]
        CHECK.assertEqual(sorted(seqs), [1, 2])
    expected.append(("blocked", "cable", 0, 200000, 1))
    stream.publish(*expected[-1])
    checkpoint = persisted(client)
    lab.action("kill", "-s", "SIGKILL")
    lab.action("up", "-d")
    CHECK.assertEqual(persisted(titan_client.Client()), checkpoint)
    CHECK.assertEqual(first, stream.publish(*expected[0]))
    emit("full-restart-with-backlog", duplicate=first.event_id, voters=len(lab.children),
         concurrent_consumed=sorted(seqs), offsets=stream.status())
    output = subprocess.check_output(CLI + ["follow", "ops", "1", "--events", "2"], text=True, timeout=30)
    processed = [json.loads(line) for line in output.splitlines()]
    CHECK.assertEqual([x["processed"] for x in processed], ["west", "start"])
    emit("continuous-consumer", entities=[x["processed"] for x in processed],
         materialized_rows=[len(x["windows"]) for x in processed])
    for group in GROUPS:
        for part in (0, 1):
            while stream.consume(group, part) is not None:
                pass
    final = persisted(client)
    independent(final, expected)
    view = stream.view("risk", 0)
    CHECK.assertTrue(any(row["closed"] for row in view))
    CHECK.assertTrue(any(not row["closed"] for row in view))
    CHECK.assertTrue(all(row["current_qty"] == 20 for row in view if row["entity"] == "cable"))
    emit("joined-window-view", rows=view)
    frame = subprocess.check_output(
        CLI + ["watch", "risk", "0", "--once"], text=True, timeout=30)
    CHECK.assertIn("offset 5/5 | lag 0 | late 1 | watermark 195000", frame)
    CHECK.assertIn("cable", frame)
    emit("terminal-view", frame=frame)
    replicas = aligned(1)
    CHECK.assertEqual(len({s["applied_index"] for s in replicas}), 1)
    emit("converged", replicas=[{"id": s["id"], "index": s["applied_index"],
                                "data_sha256": s["engine"]["data_sha256"]} for s in replicas])
    # Negative control on disposable cluster: remove sequence 3 from part 1
    # before consumption. Reader must not skip straight to sequence 4.
    stream.publish("hole", "panel", 1, 119000, 1)
    stream.publish("after", "panel", 1, 120000, 1)
    CHECK.assertEqual(client.sql("DELETE FROM omega_events WHERE event_id='hole'")["affected"], 1)
    broken = persisted(client)
    with CHECK.assertRaises(InvariantError):
        stream.consume("ops", 1)
    CHECK.assertEqual(persisted(client), broken)
    emit("missing-ordinal-rejected", slot="1:3")
    emit("complete", status="passed")


class Contract(unittest.TestCase):
    def test_windows(self):
        for stamp in (0, 1, 29999, 30000, 59999, 60000, 60001, 119999, 120000, 124000):
            self.assertEqual(set(windows(stamp)), {
                (kind, start) for kind, step in (("tumbling", 60000), ("sliding", 30000))
                for start in range(0, 180000, step) if start <= stamp < start + 60000
            })

    def test_digest(self):
        event = Event("alpha", 1, 3, 60000, "k", 2, 1, 3, "0" * 64)
        row = ["alpha", "1:3", 1, 3, 60000, "k", 2, 1, 3, "0" * 64, event.digest()]
        self.assertEqual(Event.decode(row), event)
        for i in range(len(row)):
            mutated = row.copy()
            mutated[i] += 1 if type(row[i]) is int else "x"
            with self.assertRaises(InvariantError):
                Event.decode(mutated)

    def test_strict_keys(self):
        for invalid in ("", "evil:1", "x" * 49, "name\n", 4, "a b", None):
            with self.assertRaises(ValueError):
                key(invalid)
        for invalid in (False, 1.0, -1, 4, "2", None):
            with self.assertRaises(ValueError):
                int_range(invalid, 0, 3)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--binary", type=Path)
    p.add_argument("--child", choices=("INSERT INTO omega_events", "UPDATE omega_offsets", "COMMIT"))
    p.add_argument("--guard", type=Path)
    args = p.parse_args()
    if args.child:
        if not (args.guard and args.guard.is_dir() and args.guard.name.startswith("p3-stream-")
                and os.environ.get("TITAN_TOKEN")):
            p.error("Missing temporary worker context")
        crash_worker(args.child)
    elif args.binary:
        emit("native-binary", sha256=hashlib.sha256(args.binary.read_bytes()).hexdigest(),
             base=BASE, max_lag=4)
        with tempfile.TemporaryDirectory(prefix="p3-stream-") as work:
            folder = Path(work).resolve()
            lab = Native(args.binary, folder)
            lab.endpoints = {i: f"127.0.0.1:{BASE+i}" for i in range(1, 6)}
            lab.peers = ",".join(f"{i}={addr}" for i, addr in lab.endpoints.items())
            with local_scope(lab):
                test(lab)
    else:
        unittest.main(argv=[sys.argv[0]], verbosity=2)
