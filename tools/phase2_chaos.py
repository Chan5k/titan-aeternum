"""Independent, destructive only to the isolated local titan-phase2-chaos lab. See docs/phase2-chaos.md."""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import random
import re
import secrets
import socket
import subprocess
import sys
import tempfile
import threading
import time

import titan_client as tc

NODES = (1, 2, 3, 4, 5)
PROJECT = "titan-phase2-chaos"
INITIAL = 10_000_000
READERS = 2
WRITERS = 2


class CheckFailure(RuntimeError):
    pass


def check(ok, *msg):
    if not ok:
        raise CheckFailure(" ".join(map(str, msg)))


def balances(rows):
    check(len(rows) == 2 and [r[0] for r in rows] == [1, 2], "bad account set", rows)
    a, b = rows[0][1], rows[1][1]
    check(type(a) is int and type(b) is int and a >= 0 and b >= 0
          and a + b == 2 * INITIAL, "non-atomic balances", rows)
    return a


def history(events, *, prefix_only=False):
    """Check all submitted operations against a unique monotone serial witness.

    Positive transfers require a particular source balance. Observers therefore
    determine an exact prefix without looking at TITAN's log or apply index.
    """
    starts, ends, txs, ranks = {}, {}, {}, defaultdict(list)
    markers, probes = {}, {}
    observations = []
    for i, e in enumerate(events):
        if e["event"] == "invoke":
            k = e["id"]
            check(k not in starts, "duplicate invocation", k)
            starts[k] = (i, e)
        elif e["event"] == "return":
            k = e["id"]
            check(k in starts and k not in ends, "unmatched return or duplicate ack", k)
            ends[k] = (i, e)
        elif e["event"] == "majority":
            k = e["key"]
            check(k not in markers and e["leader"] not in e["minority"], "bad majority receipt")
            markers[k] = e["value"]
        elif e["event"] == "minority":
            k = e["key"]
            check(k in markers and k not in probes and markers[k] != e["value"], "bad minority probe")
            check(e["outcome"] in ("TIMEOUT", "NOT_LEADER", "LEADERSHIP_CHANGED", "SOCKET_UNKNOWN"),
                  "minority unexpectedly acknowledged or probe invalid", e)
            probes[k] = e["outcome"]
        elif e["event"] == "observation":
            observations.append(e)

    check(starts.keys() == ends.keys(), "incomplete recorded operations")
    check(markers.keys() == probes.keys(), "missing minority probe")
    if prefix_only:
        check(observations and observations[0]["stage"] == "before", "missing pre-crash witness")
        after = observations[0]
    else:
        check([o["stage"] for o in observations] == ["before", "after"], "missing recovery pair")
        before, after = observations
        for key in ("ledger", "balances", "fences"):
            check(before[key] == after[key], "changed on restart", key)
    check(after["fences"] == [[k, v] for k, v in sorted(markers.items())], "bad partition fence")
    cursor = INITIAL
    prefix = {cursor: 0}
    for k, delta, prior in sorted(after["ledger"], key=lambda row: -row[2]):
        check(k not in txs and k in starts, "duplicate or uninvoked row", k)
        start, op = starts[k]
        end, result = ends[k]
        check(op["kind"] == "transfer" and op["delta"] == delta and type(delta) is int
              and 1 <= delta <= 73, "altered transfer", k)
        check(result["outcome"] in ("ack", "commit_unknown"), "aborted operation became visible", k)
        check(prior == result["prior"] == cursor, "broken serial chain", k, prior, cursor)
        cursor -= delta
        txs[k] = len(txs) + 1
        prefix[cursor] = txs[k]
        # Unknown outcomes may linearize after a transport failure.
        ranks[2 * txs[k] - 1].append((start, end if result["outcome"] == "ack" else len(events)))
    check(balances(after["balances"]) == cursor, "final balances disagree with ledger", cursor)

    counts = Counter()
    read_paths = Counter()
    for k, (start, op) in starts.items():
        end, result = ends[k]
        outcome = result["outcome"]
        counts[outcome] += 1
        if op["kind"] == "transfer":
            check(outcome in ("ack", "conflict", "commit_unknown", "not_submitted"), "invalid result", k)
            if outcome == "ack":
                check(k in txs, "lost acknowledgement", k)
        else:
            check(op["kind"] == "read" and outcome in ("read", "read_unknown"), "bad read", k)
            if outcome == "read":
                read_paths[op.get("path", "sql")] += 1
                cursor_read = balances(result["balances"])
                check(cursor_read in prefix, "read did not match any committed state", k, cursor_read)
                ranks[prefix[cursor_read] * 2].append((start, end))
    # Operations at the same rank are reads of the same state and can commute.
    latest_start = -1
    for rank in sorted(ranks):
        check(min(b for _, b in ranks[rank]) > latest_start, "real-time inversion at rank", rank)
        latest_start = max(latest_start, max(a for a, _ in ranks[rank]))
    return {"client_operations": len(starts), "read_paths": dict(read_paths), "outcomes": dict(counts), "verified_ledger_rows" if prefix_only else "recovered_transfers": len(txs),
            "unknown_in_scan" if prefix_only else "unknown_but_recovered": len(txs) - counts["ack"], "balances": after["balances"],
            "minority_results": dict(Counter(probes.values()))}


def verify(path):
    events = [json.loads(line) for line in path.read_bytes().splitlines()]
    check(all(e["seq"] == i and (i == 0 or events[i - 1]["ns"] <= e["ns"])
              for i, e in enumerate(events)), "discontinuous journal")
    check(events[0]["event"] == "config" and events[-1]["event"] == "complete", "incomplete journal")
    result = history(events)
    faults = {}
    workers = Counter()
    commits, retries = {}, {}
    enhanced = events[0].get("proof_version", 1) >= 2
    quorum = events[0].get("quorum_read", False)
    exit_code = -9 if events[0]["project"] == "native-linux" else 137
    for e in events:
        if e["event"] == "invoke":
            workers[e["client"]] += 1
        if e["event"] == "return" and e["outcome"] == "ack":
            commits[e["id"]] = e["version"]
        if e["event"] == "retry":
            check(e["id"] in commits and e["id"] not in retries and
                  commits[e["id"]] == e["version"], "COMMIT retry receipt mismatch")
            retries[e["id"]] = e["version"]
        if e["event"] == "fault":
            check(e["number"] not in faults, "duplicate fault")
            faults[e["number"]] = [e["kind"], e["seq"], None]
        if e["event"] == "heal":
            f = faults[e["number"]]
            check(f[2] is None, "duplicate heal")
            f[2] = e["seq"]
    if enhanced:
        if quorum:
            check(all(result["read_paths"].get(p, 0) > 0 for p in ("sql", "quorum")), "missing reader path")
        check(retries and set(retries) == {k for k in commits if k % 4 == 1}, "missing retry evidence")
        check(len(set(commits.values())) == len(commits), "duplicate committed version")
        check(events[-1]["duration"] >= events[0]["seconds"], "workload too short")
    check(len(workers) == READERS + WRITERS, "missing workers")
    check(result["outcomes"].get("ack", 0) > 0 and result["outcomes"].get("read", 0) > 0, "no progress")
    check(all(b is not None and a < b for _, a, b in faults.values()), "unhealed fault")
    for kind, a, b in faults.values():
        span = events[a + 1:b]
        check(any(e["event"] == "invoke" for e in span), "no clients active during", kind)
        if kind == "partition":
            probes = [e for e in span if e["event"] == "minority"]
            check(len(probes) == 1, "partition not probed")
            if enhanced:
                probe = probes[0]
                if quorum:
                    denials = [e for e in span if e["event"] == "minority_read"]
                    check(len(denials) == 1 and denials[0]["outcome"] in ("NOT_LEADER", "TIMEOUT", "LEADERSHIP_CHANGED"),
                          "old leader gave minority quorum read or probe failed")
                check(probe["outcome"] != "SOCKET_UNKNOWN", "no response from minority")
                if probe["outcome"] == "TIMEOUT":
                    check(type(probe["index"]) is int and max(probe["commits"]) < probe["index"],
                          "minority committed unconfirmed proposal")
                check(len([e for e in span if e["event"] == "cut"]) == 1, "partition not confirmed")
        else:
            exit_events = [e for e in span if e["event"] == "exited"]
            check(len(exit_events) == 1 and exit_events[0]["code"] == exit_code and
                  exit_events[0]["node"] == events[a]["target"], "missing SIGKILL proof")
    kinds = Counter(k for k, _, _ in faults.values())
    check(all(kinds[k] >= 1 for k in ("leader", "follower", "partition")), "insufficient fault mix")
    crashes = [e for e in events if e["event"] == "crash_all"]
    check(len(crashes) == 1 and crashes[0]["code"] == exit_code and crashes[0]["nodes"] == list(NODES),
          "missing crash")
    stages = [e for e in events if e["event"] == "converged"]
    check(len(stages) == 2, "missing convergence check")
    for s in stages:
        check(len(s["states"]) == 5 and len({(i["index"], i["hash"]) for i in s["states"]}) == 1
              and sorted(i["node"] for i in s["states"]) == list(NODES)
              and all(i["index"] == i["applied"] and re.fullmatch("[a-f0-9]{64}", i["hash"])
                      for i in s["states"]), "unconverged replica")
    check(stages[0]["states"][0]["hash"] == stages[1]["states"][0]["hash"], "image changed on restart")
    check(stages[0]["states"][0]["index"] <= stages[1]["states"][0]["index"], "commit index regressed")
    return {**result, "commit_retries_verified": len(retries), "faults": dict(kinds), "seed": events[0]["seed"], "workers": dict(workers),
            "workload_seconds": events[-1]["duration"], "journal_sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
            "run": events[0]["run"], "image": events[0]["image"], "deployment": events[0]["project"], "verified_index": stages[-1]["states"][0]["index"]}


class Journal:
    def __init__(self, path):
        self.f = path.open("x", encoding="utf-8", newline="\n")
        self.lock = threading.Lock()
        self.seq = 0

    def write(self, event, **fields):
        with self.lock:
            data = dict(seq=self.seq, event=event, ns=time.monotonic_ns(), utc_ns=time.time_ns(), **fields)
            self.f.write(json.dumps(data, separators=(",", ":"), allow_nan=False) + "\n")
            self.f.flush()
            os.fsync(self.f.fileno())
            self.seq += 1
            if event not in ("invoke", "return", "observation"):
                print(json.dumps(data), flush=True)


def docker(*args):
    # Avoid a shell and the Compose subprocess: a detached CLI plugin can keep
    # stdout pipes open after Windows times out the parent docker.exe.
    return subprocess.run(["docker", *args], cwd=tc.ROOT, check=True, timeout=30,
                          capture_output=True, text=True).stdout


def identity(n):
    check(n in NODES, "bad node")
    return f"{PROJECT}-titan{n}-1"


def inspect(nodes=NODES):
    fmt = ('{"id":{{json .Id}},"project":{{json (index .Config.Labels "com.docker.compose.project")}},'
           '"service":{{json (index .Config.Labels "com.docker.compose.service")}},'
           '"image":{{json .Image}},"tag":{{json .Config.Image}},"nets":{{json .NetworkSettings.Networks}},'
           '"ports":{{json .HostConfig.PortBindings}},"running":{{json .State.Running}},'
           '"exit":{{json .State.ExitCode}},"mounts":{{json .Mounts}}}')
    data = docker("inspect", "--type", "container", "--format", fmt, *(identity(n) for n in nodes))
    entries = [json.loads(line) for line in data.splitlines()]
    check(len(entries) == len(nodes), "missing isolated services")
    for n, item in zip(nodes, entries):
        mounts = [m.get("Name") for m in item["mounts"] if m["Destination"] == "/data"]
        check(item["project"] == PROJECT and item["service"] == f"titan{n}" and
              item["tag"] == "titan-phase2:dev" and mounts == [f"{PROJECT}_node{n}"] and
              item["ports"] == {"9411/tcp": [{"HostIp": "127.0.0.1", "HostPort": str(9520 + n)}]},
              "not an isolated test service", n)
        if item["running"]:
            check(list(item["nets"]) == [PROJECT + "_cluster"], "unexpected networks", n)
    return entries


def guard(lab):
    if lab:
        return lab.guard()
    check(tc.ADDR == "127.0.0.1" and tc.PORT_BASE == 9520, "not isolated")
    entries = inspect()
    check(all(i["running"] for i in entries), "a node is already down")
    images = {i["image"] for i in entries}
    check(len(images) == 1, "mixed images")
    return images.pop()


def cluster(nodes=NODES):
    c = tc.Client(timeout=2)
    found = [c.status(n) for n in nodes]
    check([s["id"] for s in found] == list(nodes), "node identity mismatch")
    return found


def links(states, minority=()):
    for s in states:
        check(sorted(p["id"] for p in s["peers"]) == [n for n in NODES if n != s["id"]], "peers mismatch")
        for p in s["peers"]:
            for direction in ("incoming", "outgoing"):
                expect = (p["id"] in minority) != (s["id"] in minority)
                check(p[direction]["blocked"] == expect and p[direction]["delay_ms"] == p[direction]["drop_pct"] == 0,
                      "unexpected link state", s["id"], p["id"])


def stable(nodes=NODES, *, converge=False, timeout=35):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            states = cluster(nodes)
        except OSError:
            time.sleep(.15)
            continue
        leaders = [s for s in states if s["role"].lower() == "leader"]
        if len(leaders) == 1 and all(s["term"] == leaders[0]["term"] and
                                     s["leader_id"] == leaders[0]["id"] for s in states):
            if not converge or (len({(s["commit_index"], s["engine"]["data_sha256"]) for s in states}) == 1
                                and all(s["commit_index"] == s["applied_index"] for s in states)):
                return leaders[0]["id"], states
        time.sleep(.12)
    raise CheckFailure(f"no stable leader/convergence on {nodes}")


def converged(j):
    _, states = stable(converge=True)
    links(states)
    j.write("converged", states=[{"node": s["id"], "index": s["commit_index"],
                                 "applied": s["applied_index"], "hash": s["engine"]["data_sha256"],
                                 "term": s["term"], "snapshot_index": s.get("snapshot_index")} for s in states])


class ProcessLab:
    """Linux-only: hold each child and prevent any user-supplied PID or path."""
    def __init__(self, base):
        self.base = Path(base).resolve(strict=True)
        self.endpoint = {n: f"127.0.0.1:{9520+n}" for n in NODES}
        self.peers = ",".join(f"{n}={addr}" for n, addr in self.endpoint.items())
        self.children = {}
        self.token = secrets.token_hex(24)
        self.env = {"TITAN_TOKEN": self.token, "TITAN_PEER_TOKEN": secrets.token_hex(24)}
        self.binary = self.base / "titan"
        source = (tc.ROOT / "target/release/titan").resolve(strict=True)
        check(source.is_relative_to(tc.ROOT) and source.name == "titan", "unknown build path")
        self.binary.write_bytes(source.read_bytes())
        self.binary.chmod(0o500)
        self.digest = "sha256:" + hashlib.sha256(self.binary.read_bytes()).hexdigest()

    def start(self, n):
        check(n in NODES and (n not in self.children or self.children[n].poll() is not None), "invalid start")
        data = (self.base / f"node{n}").resolve()
        check(data.parent == self.base, "invalid node directory")
        data.mkdir(mode=0o700, exist_ok=True)
        with (data / "node.log").open("ab") as log:
            self.children[n] = subprocess.Popen(
                [str(self.binary), "--id", str(n), "--peers", self.peers, "--bind", self.endpoint[n],
                 "--data", str(data)], cwd=self.base, env=self.env, stdout=log, stderr=log, start_new_session=True)

    def verify_child(self, n):
        child = self.children[n]
        check(child.poll() is None and (Path("/proc") / str(child.pid) / "exe").resolve() == self.binary,
              "unexpected child state", n, child.pid)
        return child

    def guard(self):
        check(tc.ADDR == "127.0.0.1" and tc.PORT_BASE == 9520, "wrong target")
        for n in NODES:
            self.verify_child(n)
        return self.digest

    @contextmanager
    def down(self, nodes):
        self.guard()
        subset = [self.verify_child(n) for n in nodes]
        for p in subset:
            p.kill()
        check(all(p.wait(timeout=10) == -9 for p in subset), "native SIGKILL unconfirmed")
        try:
            yield [p.pid for p in subset]
        finally:
            for n in nodes:
                self.start(n)

    @contextmanager
    def launched(self):
        old = os.environ.get("TITAN_TOKEN")
        try:
            for n in NODES:
                with socket.socket() as sock:
                    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                    sock.bind(("127.0.0.1", 9520 + n))
            os.environ["TITAN_TOKEN"] = self.token
            for n in NODES:
                self.start(n)
            time.sleep(.15)
            self.guard()
            yield
        finally:
            if old is None:
                os.environ.pop("TITAN_TOKEN", None)
            else:
                os.environ["TITAN_TOKEN"] = old
            for child in self.children.values():
                if child.poll() is None:
                    child.kill()
                child.wait(timeout=10)


@contextmanager
def down(nodes, lab):
    if lab:
        with lab.down(nodes) as pids:
            yield pids
        return
    entries = inspect(nodes)
    check(all(i["running"] for i in entries), "not running")
    ids = [i["id"] for i in entries]
    try:
        docker("kill", "-s", "SIGKILL", *ids)
        stopped = inspect(nodes)
        check([i["id"] for i in stopped] == ids and all(not i["running"] and i["exit"] == 137 for i in stopped),
              "SIGKILL not confirmed")
        yield ids
    finally:
        docker("start", *ids)


@contextmanager
def isolate(pair):
    c = tc.Client(timeout=5)
    changes = []
    try:
        for i in NODES:
            for n in NODES:
                if (i in pair) != (n in pair):
                    changes.append((i, n))
                    reply = c.request(i, {"type": "partition", "peer": n, "blocked": True})
                    check(reply["ok"], "cut rejected", i, n)
        links(cluster(), pair)
        yield
    finally:
        # Even if the cut failed halfway, attempt every corresponding restore.
        failed = []
        for i, n in changes:
            try:
                reply = c.request(i, {"type": "partition", "peer": n, "blocked": False})
                if not reply["ok"]:
                    failed.append((i, n))
            except OSError:
                failed.append((i, n))
        check(not failed, "restore rejected", failed)


def perform(j, worker_id, run, seed, stop, quorum):
    rng = random.Random((seed << 8) | worker_id)
    c = tc.Client(timeout=1.6)
    count = 0
    read = f"SELECT id,balance FROM a_{run} ORDER BY id"
    while not stop.is_set():
        count += 1
        k = worker_id * 10_000_000 + count
        if worker_id < WRITERS:
            delta = rng.randint(1, 73)
            tx = f"{run}-{k}"
            j.write("invoke", id=k, client=worker_id, kind="transfer", delta=delta, tx=tx)
            prior = None
            submitted = False
            try:
                def query(stmt, params=None, tag=""):
                    return c.sql(stmt, params, tx=tx, request_id=f"{tx}-{tag}", retry_for=15)

                check(query("BEGIN", tag="begin")["status"] == "BEGIN", "BEGIN did not start")
                prior = balances(query(read, tag="read")["rows"])
                check(query(f"UPDATE a_{run} SET balance = balance - ? WHERE id = 1", [delta], "d")["affected"] == 1,
                      "debit not performed", k)
                check(query(f"UPDATE a_{run} SET balance = balance + ? WHERE id = 2", [delta], "c")["affected"] == 1,
                      "credit not performed", k)
                check(query(f"INSERT INTO x_{run} VALUES (?, ?, ?)", [k, delta, prior], "ledger")["affected"] == 1,
                      "entry not staged", k)
                submitted = True
                result = query("COMMIT", tag="commit")
                check(result["status"] == "COMMIT", "unexpected commit response", k)
                j.write("return", id=k, prior=prior, outcome="ack", version=result["version"])
                if k % 4 == 1:
                    try:
                        retry = query("COMMIT", tag="commit")
                    except (tc.TitanError, TimeoutError) as exc:
                        raise CheckFailure(f"unverified duplicate COMMIT {k}: {exc}") from exc
                    check(retry == result, "duplicate COMMIT returned a different receipt", k)
                    j.write("retry", id=k, version=retry["version"])
            except tc.TitanError as exc:
                if not submitted or exc.code != "SQL_ERROR" or not exc.response.get("error", "").startswith("40001 "):
                    raise
                j.write("return", id=k, prior=prior, outcome="conflict")
            except TimeoutError:
                j.write("return", id=k, prior=prior, outcome="commit_unknown" if submitted else "not_submitted")
                if not submitted:
                    try:
                        c.sql("ROLLBACK", tx=tx, retry_for=5)
                    except (tc.TitanError, TimeoutError):
                        j.write("rollback_unconfirmed", id=k)
        else:
            fast = quorum and worker_id == WRITERS
            j.write("invoke", id=k, client=worker_id, kind="read", path="quorum" if fast else "sql")
            try:
                result = (c.query(read, retry_for=15) if fast else
                          c.sql(read, request_id=f"{run}-{k}-read", retry_for=15))
                j.write("return", id=k, outcome="read", balances=result["rows"])
                balances(result["rows"])
            except TimeoutError:
                j.write("return", id=k, outcome="read_unknown")
        stop.wait(rng.uniform(.09, .27))


def partition(j, run, rng, leader, number, quorum):
    pair = [leader, rng.choice([n for n in NODES if n != leader])]
    majority = [n for n in NODES if n not in pair]
    v = rng.randint(101, 1000000)
    query = f"INSERT INTO f_{run} VALUES (?, ?)"
    c = tc.Client(timeout=7)
    with isolate(pair):
        j.write("cut", minority=pair, majority=majority)
        new, _ = stable(majority)
        check(c.sql(query, [number, v], node=new)["affected"] == 1, "majority did not insert")
        j.write("majority", key=number, value=v, leader=new, minority=pair)
        try:
            answer = c.request(leader, {"type": "sql", "sql": query, "params": [number, -v],
                                        "request_id": f"{run}-minority-{number}"})
            code = "ACK" if answer["ok"] else answer["code"]
        except OSError:
            answer, code = {}, "SOCKET_UNKNOWN"
        if quorum:
            read_reply = c.request(leader, {"type": "query", "sql": f"SELECT v FROM f_{run} WHERE id = ?",
                                            "params": [number]})
            read_code = "ACK" if read_reply["ok"] else read_reply["code"]
            j.write("minority_read", key=number, leader=leader, outcome=read_code)
            check(read_code in ("NOT_LEADER", "TIMEOUT", "LEADERSHIP_CHANGED"), "minority read", read_code)
        time.sleep(rng.uniform(.8, 1.8))
        commits = [s["commit_index"] for s in cluster(pair)]
        j.write("minority", key=number, value=-v, leader=leader, outcome=code, index=answer.get("index"), commits=commits)
        check(code in ("NOT_LEADER", "LEADERSHIP_CHANGED", "TIMEOUT", "SOCKET_UNKNOWN"),
              "minority probe failure", code)
        links(cluster(), pair)
    _, states = stable()
    links(states)
    rows = c.sql(f"SELECT id,v FROM f_{run} WHERE id = ?", [number])["rows"]
    check(rows == [[number, v]], "conflicting minority commit", number, rows)


def exercise(j, run, seed, seconds, quorum, lab):
    c = tc.Client(timeout=8)
    c.sql(f"CREATE TABLE a_{run} (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL)")
    c.sql(f"INSERT INTO a_{run} VALUES (1, ?), (2, ?)", [INITIAL, INITIAL])
    c.sql(f"CREATE TABLE x_{run} (id INTEGER PRIMARY KEY, delta INTEGER NOT NULL, prior INTEGER NOT NULL)")
    c.sql(f"CREATE TABLE f_{run} (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)")
    stop = threading.Event()
    rng = random.Random(seed)
    number, deck = 0, []
    start = time.monotonic()
    with ThreadPoolExecutor(WRITERS + READERS) as pool:
        jobs = [pool.submit(perform, j, i, run, seed, stop, quorum) for i in range(WRITERS + READERS)]
        try:
            while time.monotonic() - start < seconds:
                pause = min(max(0, seconds - time.monotonic() + start), rng.uniform(3.2, 6.8))
                time.sleep(pause)
                if time.monotonic() - start >= seconds:
                    break
                for job in jobs:
                    if job.done():
                        job.result()
                        raise CheckFailure("worker exited early")
                if not deck:
                    deck = ["leader", "follower", "partition"]
                    rng.shuffle(deck)
                kind = deck.pop()
                number += 1
                leader, _ = stable()
                target = rng.choice([n for n in NODES if n != leader]) if kind == "follower" else leader
                j.write("fault", number=number, kind=kind, leader=leader, target=target)
                if kind == "partition":
                    partition(j, run, rng, leader, number, quorum)
                else:
                    with down([target], lab) as ids:
                        j.write("exited", node=target, code=-9 if lab else 137, ids=ids)
                        time.sleep(rng.uniform(.8, 2.4))
                        elected, _ = stable([n for n in NODES if n != target])
                        j.write("remaining", leader=elected)
                    stable()
                j.write("heal", number=number)
        finally:
            stop.set()
        for job in jobs:
            job.result()
    duration = time.monotonic() - start
    j.write("drained", duration=duration)

    def observe(stage):
        j.write("observation", stage=stage, ledger=c.sql(f"SELECT id,delta,prior FROM x_{run} ORDER BY id")["rows"],
                balances=c.sql(f"SELECT id,balance FROM a_{run} ORDER BY id")["rows"],
                fences=c.sql(f"SELECT id,v FROM f_{run} ORDER BY id")["rows"])
        converged(j)

    observe("before")
    with down(NODES, lab) as ids:
        j.write("crash_all", nodes=NODES, code=-9 if lab else 137, ids=ids)
    stable()
    observe("after")
    guard(lab)
    j.write("complete", duration=round(duration, 3))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--replay", type=Path, help="offline journal verification; never connects to Docker or TITAN")
    mode.add_argument("--run-isolated", action="store_true", help="inject faults ONLY into titan-phase2-chaos")
    mode.add_argument("--run-native", action="store_true", help="Linux only: use five private child processes")
    mode.add_argument("--preflight", action="store_true", help="read-only scope and health checks")
    mode.add_argument("--verify-prefix", type=Path, help="check only pre-crash operations of a blocked run")
    parser.add_argument("--seconds", type=int, default=120)
    parser.add_argument("--seed", type=int, default=secrets.randbits(48))
    args = parser.parse_args()
    if args.verify_prefix:
        events = [json.loads(line) for line in args.verify_prefix.read_bytes().splitlines()]
        end = next(i for i, e in enumerate(events) if e["event"] == "observation")
        prefix = events[:end + 1]
        check(all(e["seq"] == i for i, e in enumerate(prefix)), "discontinuous journal")
        print(json.dumps({"scope": "PRE-CRASH ONLY; full recovery NOT verified by this command",
                          **history(prefix, prefix_only=True)}, indent=2))
        return
    if args.replay:
        print(json.dumps(verify(args.replay), indent=2))
        return
    check(60 <= args.seconds <= 900 and 0 <= args.seed < 2**63, "seconds 60..900 and seed non-negative <2^63")
    tc.PORT_BASE = 9520
    if args.run_native:
        check(sys.platform.startswith("linux"), "native mode requires Linux")
        with tempfile.TemporaryDirectory(prefix="titan-chaos-") as base:
            lab = ProcessLab(base)
            with lab.launched():
                run_lab(args, lab)
    else:
        run_lab(args, None)


def run_lab(args, lab):
    image = guard(lab)
    leader, states = stable(converge=True)
    links(states)
    check(sum(t["rows"] for t in states[0]["catalog"]) < 20000, "use a dedicated small fixture")
    quorum = all("quorum_read_rounds" in s for s in states)
    if args.preflight:
        print(f"healthy {PROJECT} {image} leader={leader} quorum={quorum}")
        return
    run = secrets.token_hex(6)
    evidence = tc.ROOT / "evidence"
    evidence.mkdir(exist_ok=True)
    path = evidence / f"phase2-chaos-{run}.jsonl"
    print(path, flush=True)
    j = Journal(path)
    try:
        j.write("config", proof_version=2, quorum_read=quorum, seed=args.seed, run=run, project="native-linux" if lab else PROJECT, image=image, seconds=args.seconds,
                harness_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
        exercise(j, run, args.seed, args.seconds, quorum, lab)
    except BaseException as exc:
        j.write("failed", reason=str(exc))
        raise
    finally:
        j.f.close()
    result = verify(path)
    with path.with_suffix(".summary.json").open("x", encoding="utf-8") as f:
        json.dump(result, f, indent=2)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()

