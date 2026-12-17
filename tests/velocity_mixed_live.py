#!/usr/bin/env python3
"""Mixed-shape regression, not a benchmark, deployment or power-loss test.

cargo build --locked --release --bin titan
python3 -B tests/velocity_mixed_live.py --binary target/release/titan --require-overlap

Three disposable Linux loopback voters; no hooks. SQL schema replacement
uses quiescent barriers. Both read paths race a guarded mutation, then
must see its effect *after* acknowledgment. The extra overlap gate used
for the archived run requires both windows to contain the guarded
ACK and both post-ACK read replies before selection. Schedule dependent.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
import os
from pathlib import Path
import secrets
import subprocess
import tempfile
from threading import Barrier

from core_qualification_guarded_live import PrivateCluster, check, evidence, guard, update

POINT = "SELECT balance, label FROM ledger WHERE id=$1"
FOLD = "SELECT COUNT(*), SUM(balance) FROM ledger WHERE balance >= $1"
KEY = 3
N = 4097  # cross 64-lane boundaries, including a one-row tail
OPTIONS = dict(TITAN_INCREMENTAL_SQL="1", TITAN_RAFT_PIPELINE="1",
               TITAN_QUERY_WORKERS="2", TITAN_QUERY_LIMIT="8",
               TITAN_PREPARED_READS="1", TITAN_CHECKPOINT_MODE="background",
               TITAN_CHECKPOINT_THRESHOLD_BYTES="0")


class Cluster(PrivateCluster):
    def __init__(self, binary, root):
        super().__init__(binary, root)
        self.reader = secrets.token_hex(16)
        self.options = {"TITAN_INCREMENTAL_SQL": "1"}

    def env(self):
        clean = {k: v for k, v in os.environ.items() if not k.upper().startswith("TITAN_")}
        return dict(clean, **self.options, TITAN_TOKEN=self.admin, TITAN_PEER_TOKEN=self.peer,
                    TITAN_READER_TOKEN=self.reader, TITAN_READER_TABLES='["ledger"]')

    def boot(self):
        for i in self.ports:
            check(i not in self.processes, "unexpected double start")
            with (self.root / f"voter-{i}.log").open("ab") as log:
                self.processes[i] = subprocess.Popen(
                    [str(self.binary), "--id", str(i), "--peers", self.peers,
                     "--data", str(self.root / f"voter-{i}")], env=self.env(),
                    stdin=subprocess.DEVNULL, stdout=log, stderr=log)
        s = self.elect()
        self.leader, self.term = s["id"], s["term"]
        return s["applied_index"]

    def halt(self):
        for i in self.ports:
            self.stop(i)

    def call(self, kind, **fields):
        return self.ok(self.leader, dict(type=kind, **fields))

    def barrier(self, index, phase, previous=None):
        voters = [self.caught(i, index) for i in self.ports]
        check(all(s["applied_index"] == s["commit_index"] == index
                  and s["term"] == self.term for s in voters), "unexpected frontier")
        hashes = [s["engine"]["data_sha256"] for s in voters]
        check(len(set(hashes)) == 1 and (previous is None or hashes[0] == previous),
              "different voter or reopened data")
        check(all(s["engine"]["incremental_metadata"] is True for s in voters),
              "V4 not active across voters")
        leader = voters[self.leader - 1]
        pipes = [p["pipeline"] for p in leader["peers"] if p.get("pipeline")]
        check(leader["role"] == "leader" and len(pipes) == 2
              and all(p["frames_written"] > 0 for p in pipes), "expected two active Raft links")
        evidence("barrier", phase=phase, applied=index, leader=self.leader, term=self.term,
                 data_sha256=hashes, frames_written=[p["frames_written"] for p in pipes])
        return hashes[0]

    def counters(self):
        s = self.call("status")["result"]
        w, p = s["parallel_reads"], s["engine"]["prepared_reads"]
        check(s["role"] == "leader" and s["term"] == self.term
              and w["workers"] == 2 and w["outstanding"] == w["charged_bytes"] == 0
              and w["worker_failed"] == w["busy"] == w["cancelled"] == 0
              and p["available"] and p["indexed"] == p["fallback"] == 0,
              "unavailable read paths, failed job or leaked budget")
        return {k: w[k] for k in ("submitted", "completed", "fallback")} | {
            k: p[k] for k in ("aggregates", "prepared", "hits", "invalidated")}

    def maintenance(self):
        m = self.call("maintenance_status")["result"]
        check(m["generations_enabled"] and m["execution"] == "background-generation"
              and m["leader_id"] == self.leader and m["term"] == self.term
              and not m["failed"] and not m["poisoned"], "unexpected maintenance state")
        return m


def seed(c, layout):
    # Reuse the same table, key and query texts, but move both filter and
    # projection slots. Different values make stale reads externally visible.
    if layout:
        c.call("sql", sql="DROP TABLE ledger")
    cols = ("id INTEGER PRIMARY KEY, balance INTEGER, label TEXT",
            "label TEXT, id INTEGER PRIMARY KEY, balance INTEGER")[layout]
    c.call("sql", sql=f"CREATE TABLE ledger ({cols})")
    model, rows = {}, []
    for i in range(1, N + 1):
        amount = None if i % 7 == 0 else i % 97 - 50 + layout * 29
        label = f"g{layout}-{i}"
        model[i] = (amount, label)
        val = "NULL" if amount is None else str(amount)
        rows.append(f"('{label}',{i},{val})" if layout else f"({i},{val},'{label}')")
    ack = c.call("sql", sql="INSERT INTO ledger VALUES " + ",".join(rows))
    check(ack["result"]["affected"] == N, "incomplete seed")
    return model, ack["index"]


def read(c, sql, arg):
    reply = c.call("query", sql=sql, params=[arg], token=c.reader)
    check(reply["term"] == c.term and reply["read_path"] == "quorum", "wrong read fence")
    return reply["index"], reply["result"]["rows"]


def verify(result, sql, arg, versions):
    index, rows = result
    check(index in versions, f"read at {index} outside permitted indexes {list(versions)}")
    model = versions[index]
    if sql == POINT:
        expected = [list(model[arg])] if arg in model else []
    else:
        selected = [a for a, _ in model.values() if a is not None and a >= arg]
        expected = [[len(selected), sum(selected) if selected else None]]
    check(rows == expected, f"wrong rows at {index}: {rows} vs {expected}")


def check_paths(c, phase, before, n, plans=0, invalidations=0, **observed):
    after = c.counters()
    delta = {k: v - before[k] for k, v in after.items()}
    # There is exactly one worker shape and one actor shape. The worker's
    # serial fallback counter is specifically the actor aggregate dispatch.
    check(delta == dict(submitted=n, completed=n, fallback=n, aggregates=n,
                        prepared=plans, hits=n-plans, invalidated=invalidations),
          f"{phase}: read routing changed: {delta}")
    evidence("paths", phase=phase, delta=delta, cumulative=after, **observed)


def probe(c, phase, front, model, cold=False, rebound=False):
    before = c.counters()
    seen = []
    for key, threshold in ((KEY, -100), (7, 0), (N, 45), (N + 1, 100000)):
        point, fold = read(c, POINT, key), read(c, FOLD, threshold)
        verify(point, POINT, key, {front: model})
        verify(fold, FOLD, threshold, {front: model})
        seen.append(dict(key=key, point=point, threshold=threshold, fold=fold))
    check_paths(c, phase, before, len(seen), int(cold or rebound), int(rebound),
                floor=front, readings=seen)


def race(c, model, front, layout):
    before = c.counters()
    m = c.maintenance()
    check(m["state"] == "idle" and m["applied_index"] == front, "wrong capture barrier")
    request = update(KEY, 139, rid=guard(front + 100, 900 + layout))
    changed = dict(model)
    amount, label = model[KEY]
    changed[KEY] = (amount + 139, label)
    threshold = 40
    gate = Barrier(4, timeout=10)

    def task(fn, *args):
        gate.wait()
        return fn(*args)

    with ThreadPoolExecutor(max_workers=3) as pool:
        write = pool.submit(task, c.ok, c.leader, request)
        point = pool.submit(task, read, c, POINT, KEY)
        fold = pool.submit(task, read, c, FOLD, threshold)
        accepted = c.call("engine_checkpoint")["result"]
        check(accepted["accepted"] and not accepted["completed"], "not background admission")
        gate.wait()
        ack, point, fold = write.result(), point.result(), fold.result()
    index = ack["index"]
    check(index == front + 1 and ack["result"]["affected"] == 1, "wrong guarded effect")
    versions = {front: model, index: changed}
    verify(point, POINT, KEY, versions)
    verify(fold, FOLD, threshold, versions)
    post_point, post_fold = read(c, POINT, KEY), read(c, FOLD, threshold)
    marker = c.maintenance()
    verify(post_point, POINT, KEY, {index: changed})
    verify(post_fold, FOLD, threshold, {index: changed})

    def retired():
        status = c.maintenance()
        last = status["last"]
        if last and last["id"] == accepted["id"] and last["complete_ns"] is not None:
            return status

    end = c.until(retired, "checkpoint retirement")
    last = end["last"]
    check(last["failure"] is None and end["published"] == m["published"] + 1
          and end["selector_commits"] == m["selector_commits"] + 1
          and last["capture_applied_index"] == front and not end["cleanup_pending"]
          and last["capture_sequence"] == end["checkpoint_sequence"] == m["sequence"],
          "wrong generation selected")
    in_window = marker["state"] == "building" and marker["active_id"] == accepted["id"]
    check(last["prepublish_applied_index"] in (front, index), "unexpected applied index")
    if last["prepublish_applied_index"] == index:
        check(last["retained_suffix_frames"] == 1 and last["retained_suffix_bytes"] > 0
              and last["durable_sequence"] == m["sequence"] + 1, "missing durable suffix")
    if in_window:
        check(last["prepublish_applied_index"] == marker["applied_index"] == index
              and marker["now_ns"] < last["publish_start_ns"], "bad selection barrier")
    apply = c.call("status")["result"]["engine"]["last_local_apply"]
    check(apply["incremental"] and apply["index"] == index and apply["logical_image_bytes"] == 0,
          "guarded update lost the incremental path")
    check_paths(c, f"race-{layout}", before, 2, floor=front, ack=index, point=point, fold=fold,
                incremental_index=apply["index"], logical_image_bytes=apply["logical_image_bytes"],
                key=KEY, threshold=threshold, post_point=post_point, post_fold=post_fold)
    evidence("generation", layout=layout, trace=last, selector_commits=end["selector_commits"],
             all_race_replies_before_selection=in_window, marker_ns=marker["now_ns"],
             marker_state=marker["state"])
    return changed, index, request, in_window


def run(c, require_overlap):
    c.boot()
    # A few MiB of unrelated data give the native builder real work. A
    # tiny initial fixture can publish before even one loopback round trip.
    c.call("sql", sql="CREATE TABLE documents (id INTEGER PRIMARY KEY, excerpt TEXT)")
    docs = ",".join(f"({i},$1)" for i in range(128))
    result = c.call("sql", sql="INSERT INTO documents VALUES " + docs, params=["z" * 65536])
    check(result["result"]["affected"] == 128, "failed to seed checkpoint payload")
    model, index = seed(c, 0)
    for i in c.ports:
        c.caught(i, index)
    c.halt()
    for i in c.ports:
        subprocess.run([str(c.binary), "migrate-metadata", "--data", str(c.root / f"voter-{i}")],
                       env=c.env(), stdin=subprocess.DEVNULL, capture_output=True, timeout=20, check=True)
    c.options = dict(OPTIONS, TITAN_CHECKPOINT_ALLOW_MIGRATION="1")
    front = c.boot()
    del c.options["TITAN_CHECKPOINT_ALLOW_MIGRATION"]
    windows = 0
    for layout in (0, 1):
        if layout:
            model, front = seed(c, layout)
        c.barrier(front, f"layout-{layout}")
        probe(c, f"bind-{layout}", front, model, cold=not layout, rebound=bool(layout))
        model, front, request, in_window = race(c, model, front, layout)
        windows += int(in_window)
        probe(c, f"selected-{layout}", front, model)
        retry = c.ok(c.leader, request)
        check(retry["result"]["affected"] == 1, "retained result missing")
        front = retry["index"]
        probe(c, f"selected-retry-{layout}", front, model)
        digest = c.barrier(front, f"selected-{layout}")
        # Kill all three only after acknowledgments, caught-up followers and
        # retirement. Never present this as a mid-publish crash test.
        c.halt()
        front = c.boot()
        c.barrier(front, f"reopened-{layout}", digest)
        check(not any(c.counters().values()), "read counters survived restart")
        probe(c, f"reopened-{layout}", front, model, cold=True)
        retry = c.ok(c.leader, request)
        check(retry["result"]["affected"] == 1, "reopened receipt result missing")
        front = retry["index"]
        probe(c, f"reopened-retry-{layout}", front, model)
        c.barrier(front, f"reopened-retry-{layout}", digest)
    if require_overlap and windows != 2:
        evidence("coverage-miss", reason="missed a pre-selection window")
        raise RuntimeError("missed a pre-selection window")
    evidence("complete", experimental=True, publications=2, witnessed_windows=windows,
             cold_reopens=2, schema_replacements=1, fresh_guarded=2, retries=4)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--require-overlap", action="store_true")
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    evidence("begin", binary_sha256=sha256(binary.read_bytes()).hexdigest(),
             source_sha256=sha256(Path(__file__).read_bytes()).hexdigest(),
             options=OPTIONS, voters=3, rows=N, unrelated_document_bytes=128 * 65536,
             point=POINT, fold=FOLD, guarded_delta=139,
             require_overlap=args.require_overlap)
    with tempfile.TemporaryDirectory(prefix="velocity-mixed-") as root:
        cluster = Cluster(binary, Path(root))
        try:
            run(cluster, args.require_overlap)
        finally:
            cluster.dispose()
