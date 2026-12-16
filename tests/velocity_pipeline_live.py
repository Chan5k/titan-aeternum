#!/usr/bin/env python3
"""Opt-in Raft stream acceptance. Fresh loopback voters and test credentials only."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from hashlib import sha256
import json
import os
from pathlib import Path
import socket
import ssl
import subprocess
import sys
import tempfile
import time

import core_qualification_guarded_live as harness
from core_qualification_guarded_live import PrivateCluster, check, evidence, guard, update
from core_serving_checkpoint_live import Serving
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
from phase2_tls import issue_certs


def digest(path):
    return sha256(Path(path).read_bytes()).hexdigest()


def launch(c, i, **settings):
    check(i not in c.processes, "unexpected double start")
    env = {k: v for k, v in os.environ.items() if k in {"PATH", "LANG", "LC_ALL", "TMPDIR"}}
    env.update(TITAN_TOKEN=c.admin, TITAN_PEER_TOKEN=c.peer, TITAN_INCREMENTAL_SQL="1",
               **settings)
    with (c.root / f"voter-{i}.log").open("ab") as log:
        c.processes[i] = subprocess.Popen(
            [str(c.binary), "--id", str(i), "--peers", c.peers, "--data", str(c.root / f"voter-{i}")],
            env=env, stdin=subprocess.DEVNULL, stdout=log, stderr=log)


class PipelineCheckpoint(Serving):
    # Reuse the complete native checkpoint harness without changing its
    # archived source or weakening any assertions. Only launcher differs.
    def start(self, i, debt=False):
        launch(self, i, TITAN_RAFT_PIPELINE="1", TITAN_CHECKPOINT_MODE="background",
               TITAN_CHECKPOINT_THRESHOLD_BYTES="1" if debt else "67108864",
               TITAN_CHECKPOINT_MAX_DEBT_BYTES="1" if debt else "201326592",
               TITAN_CHECKPOINT_CANCEL_MS="0", TITAN_CHECKPOINT_TEST_DIR=str(self.gates[i]))

    def current(self, i):
        state = super().current(i)
        check(state["raft_pipeline"] is True, "checkpoint drill did not enable streaming")
        return state


class Cluster(PrivateCluster):
    def __init__(self, binary, root, size=3, *, tls=False, pipeline=True):
        super().__init__(binary, root)
        with ExitStack() as stack:
            self.ports = {}
            for i in range(1, size+1):
                sock = stack.enter_context(socket.socket())
                sock.bind(("127.0.0.1", 0))
                self.ports[i] = sock.getsockname()[1]
        self.peers = ",".join(f"{i}=127.0.0.1:{port}" for i, port in self.ports.items())
        self.pipeline = pipeline
        self.tls = tls
        if tls:
            check(size == 3, "the native TLS fixture issues exactly three voter leaves")
            self.pins = issue_certs(root)
            self.ctx = ssl.create_default_context(cafile=str(root / "ca.pem"))
            self.ctx.minimum_version = self.ctx.maximum_version = ssl.TLSVersion.TLSv1_3
            self.ctx.load_cert_chain(root / "admin.pem", root / "admin.key")

    def start(self, i):
        opts = {"TITAN_RAFT_PIPELINE": str(int(self.pipeline))}
        if self.tls:
            opts.update(TITAN_REQUIRE_TLS="1", TITAN_TLS_CA=str(self.root / "ca.pem"),
                        TITAN_TLS_CERT=str(self.root / f"{i}.pem"),
                        TITAN_TLS_KEY=str(self.root / f"{i}.key"),
                        TITAN_TLS_PEER_PINS=json.dumps({j: self.pins[str(j)] for j in self.ports}),
                        TITAN_TLS_ROLE_PINS=json.dumps({"admin": self.pins["admin"]}))
        launch(self, i, **opts)

    def connect(self, i, req):
        if not self.tls:
            return super().connect(i, req)
        check(i in self.processes, "not a fixture member")
        with socket.create_connection(("127.0.0.1", self.ports[i]), timeout=3) as raw:
            stream = self.ctx.wrap_socket(raw, server_hostname="127.0.0.1")
        try:
            check(stream.version() == "TLSv1.3"
                  and sha256(stream.getpeercert(binary_form=True)).hexdigest() == self.pins[str(i)],
                  "missing or wrong server identity")
            stream.settimeout(8)
            stream.sendall((json.dumps({"token": self.admin, **req}, separators=(",", ":")) + "\n").encode())
            return stream
        except BaseException:
            stream.close()
            raise

    def initialize(self):
        for i in self.ports:
            self.start(i)
        leader = self.elect()["id"]
        self.ok(leader, {"type": "sql", "sql": "CREATE TABLE ledger (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL)"})
        index = self.ok(leader, {"type": "sql", "sql": "INSERT INTO ledger VALUES (1,0)"})["index"]
        for i in self.ports:
            state = self.caught(i, index)
            check(state["raft_pipeline"] == self.pipeline, "wrong transport setting")
            check(state["security"]["peer_pinning"] == self.tls, "TLS setting not honored")
        return leader, index

    def agree(self, leader, expected):
        result = self.rows(leader)
        check(result["result"]["rows"] == [[1, expected]], "independent balance disagreement")
        states = [self.caught(i, result["index"]) for i in self.processes]
        hashes = {s["engine"]["data_sha256"] for s in states}
        check(all(s["applied_index"] == s["commit_index"] == result["index"] for s in states)
              and len(hashes) == 1 and len(next(iter(hashes))) == 64, "replica disagreement")
        return dict(leader=leader, index=result["index"], rows=result["result"]["rows"],
                    data_sha256=next(iter(hashes)), voters=list(self.processes))

    def configure(self, leader, *, blocked=False, delay=0, direction="both"):
        for i in self.ports:
            if i != leader:
                self.ok(leader, {"type": "partition", "peer": i, "direction": direction,
                                 "blocked": blocked, "delay_ms": delay})


def acceptance(c):
    leader, index = c.initialize()
    n = len(c.ports)
    c.configure(leader, delay=40, direction="in")
    # Independent serial oracle: all increments commute, two requests each
    # with the same receipt. No newer receipt can evict a test ID here.
    # Distinct powers of three encode every outcome count 0,1,2 as a
    # separate trit, unlike a simple sum where duplicates can cancel losses.
    requests = [update(1, 3**i, rid=guard(index+90, i)) if i % 2 else update(1, 3**i, legacy=f"l-{i}")
                for i in range(24)]

    def invoke(i):
        start = time.perf_counter_ns()
        reply = c.ok(leader, requests[i % 24])
        return dict(id=i % 24, mode="guarded" if i % 2 else "legacy", sent_ns=start,
                    ack_ns=time.perf_counter_ns(), index=reply["index"], term=reply["term"],
                    affected=reply["result"]["affected"])

    with ThreadPoolExecutor(8) as pool:
        replies = list(pool.map(invoke, range(48)))
    check(all(r["affected"] == 1 for r in replies)
          and sorted(r["index"] for r in replies) == list(range(index+1, index+49)), "missing ordered entries")
    c.configure(leader)
    total = sum(3**i for i in range(24))
    result = c.agree(leader, total)
    current = c.status(leader)
    peers = [p["pipeline"] for p in current["peers"]]
    check(all(p["peak_depth"] <= p["depth_limit"] == 4 and p["peak_bytes"] <= p["byte_limit"]
              and 0 < p["connections"] < p["frames_written"] and p["invalid"] == 0 for p in peers)
          and max(p["peak_depth"] for p in peers) > 1, "no authenticated stream overlap or reuse")
    evidence("mixed_retries", size=n, tls=c.tls, peers=peers, history=replies, **result)

    # Delay responses on the followers, after persistence, not at the
    # leader's actor. Require multiple complete writes to the SAME socket
    # with zero intervening response bytes or generation/connection changes.
    def drained():
        st = c.status(leader)
        return st if all(p["pipeline"]["in_flight"] == 0 for p in st["peers"]) else None

    initial = c.until(drained, "idle streams before withholding acknowledgments")
    gate = dict(type="partition", peer=leader, direction="out", blocked=False)
    for i in c.ports:
        if i != leader:
            c.ok(i, {**gate, "delay_ms": 320})
    batch = [update(1, 3**(24+i), rid=guard(result["index"]+60, 200+i)) for i in range(6)]
    with ExitStack() as stack:
        for req in batch:
            stack.enter_context(c.connect(leader, req))

        def pending():
            state = c.status(leader)
            spans = []
            fields = ("generation", "connections", "rx_frame_bytes", "frames_written")
            for a,b in zip(initial["peers"],state["peers"],strict=True):
                check(a["id"] == b["id"], "peer order drift")
                x,y = a["pipeline"], b["pipeline"]
                spans.append(dict(peer=a["id"], before={k:x[k] for k in fields},
                                  after={k:y[k] for k in fields}))
            if state["metrics"]["pending"] >= 2 and any(
                s["after"]["frames_written"] >= s["before"]["frames_written"] + 2
                and all(s["before"][k] == s["after"][k] for k in fields[:-1])
                for s in spans
            ):
                return state, spans
            return None

        held, spans = c.until(pending, "multiple wire sends before reply", timeout=0.3)
        check(held["commit_index"] == initial["commit_index"], "unexpected quorum")
        c.stop(leader)
    for i in c.processes:
        c.ok(i, gate)
    new = c.elect()
    check(new["term"] > held["term"] and new["id"] != leader, "no valid replacement")
    retried = [c.ok(new["id"], req) for req in batch]
    check(all(r["result"]["affected"] == 1 for r in retried), "lost guarded retry")
    total += sum(3**i for i in range(24,30))
    c.start(leader)
    result = c.agree(new["id"], total)
    evidence("replace_with_pending", tls=c.tls, prior_term=held["term"], new_term=new["term"],
             wire=spans, retried=[r["index"] for r in retried], pending=held["metrics"]["pending"], depths=[p["pipeline"]["in_flight"] for p in held["peers"]],
             **result)

    # Isolate all links of the new leader; payloads are staged locally but
    # cannot form a quorum. None should be acknowledged before termination.
    leader = new["id"]
    c.configure(leader, blocked=True)
    with ExitStack() as stack:
        sockets = [stack.enter_context(c.connect(leader, update(1, 999, legacy=f"lost-{i}")))
                   for i in range(4)]

        def staged():
            st = c.status(leader)
            return st if st["last_log_index"] == result["index"]+4 else None
        state = c.until(staged, "minority durable staging", timeout=0.4)
        check(state["metrics"]["pending"] == 4 and state["commit_index"] == state["applied_index"]
              == result["index"], "minority advanced the frontier")
        # TLS 1.3 can make a socket readable for a session ticket. Require
        # NO application bytes and NO EOF on each still-pending fixture call.
        for stream in sockets:
            stream.setblocking(False)
            try:
                payload = stream.recv(1)
            except (BlockingIOError, ssl.SSLWantReadError):
                continue
            raise AssertionError(f"minority application bytes or EOF: {len(payload)}")
        c.stop(leader)
    new = c.elect()
    check(new["term"] > state["term"] and new["id"] != leader, "no minority replacement")
    c.ok(new["id"], update(1, 1, legacy="after-isolation"))
    total += 1
    c.start(leader)
    result = c.agree(new["id"], total)
    evidence("uncommitted_suffix_replaced", tls=c.tls, prior_tail=state["last_log_index"],
             prior_commit=state["commit_index"], pending=state["metrics"]["pending"],
             prior_term=state["term"], new_term=new["term"], **result)
    for i in c.ports:
        c.stop(i)
    for i in c.ports:
        c.start(i)
    result = c.agree(c.elect()["id"], total)
    evidence("reopened", tls=c.tls, **result)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--work-parent", required=True, type=Path)
    parser.add_argument("--checkpoint-oracle", type=Path,
                        help="run the instrumented checkpoint suite only, with the supplied native oracle")
    args = parser.parse_args()
    binary, parent = args.binary.resolve(strict=True), args.work_parent.resolve(strict=True)
    if args.checkpoint_oracle:
        oracle = args.checkpoint_oracle.resolve(strict=True)
        evidence("begin", trace_schema=2, raft_pipeline=True, binary_sha256=digest(binary),
                 oracle_sha256=digest(oracle), sources={p.name: digest(p) for p in
                    [Path(__file__), Path(__file__).with_name("core_serving_checkpoint_live.py"),
                     Path(__file__).with_name("core_incremental_representation_live.py"),
                     Path(__file__).with_name("core_incremental_three_voter.py"),
                     Path(harness.__file__), Path(__file__).resolve().parents[1]/"examples/core_serving_snapshot_replay.rs"]})
        with tempfile.TemporaryDirectory(prefix="pipeline-cp-", dir=parent) as tmp:
            c = PipelineCheckpoint(binary, Path(tmp), oracle)
            try:
                c.run()
            finally:
                c.dispose()
        return
    before = digest(binary)
    evidence("pipeline_begin", binary_sha256=before, source_sha256=digest(__file__))
    for size, tls, run in [(3, False, harness.run), (3, True, acceptance), (5, False, acceptance)]:
        with tempfile.TemporaryDirectory(prefix="pipeline-live-", dir=parent) as tmp:
            c = Cluster(binary, Path(tmp), size, tls=tls)
            try:
                run(c)
            finally:
                c.dispose()
    check(before == digest(binary), "binary changed during verification")
    evidence("pipeline_complete", status="passed")


if __name__ == "__main__":
    main()
