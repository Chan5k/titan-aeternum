#!/usr/bin/env python3
"""Native failover capture using only disposable WSL/Linux loopback voters."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import sys
import tempfile
from threading import Barrier
from time import monotonic_ns as now

from verify import (AFTER, BASE, BEFORE, MEMBERS, PINS, QUERY, check, digest,
                    guarded, self_hashes, verify)


def read_fields(voter, reply, request=QUERY):
    check(reply.get("ok") is True, "read did not acknowledge")
    return dict(voter=voter, request=request, term=reply["term"], index=reply["index"],
                read_path=reply["read_path"], rows=reply["result"]["rows"])


def write_fields(voter, reply, req):
    check(reply.get("ok") is True, "write did not acknowledge; do not retry")
    return dict(voter=voter, request=req, term=reply["term"], index=reply["index"],
                affected=reply["result"]["affected"])


class Run:
    def __init__(self, c, sink):
        self.c, self.sink, self.events = c, sink, []

    def emit(self, kind, **fields):
        e = dict(kind=kind, at=now(), **fields)
        raw = json.dumps(e, separators=(",", ":"), allow_nan=False)
        check(not any(secret in raw for secret in (self.c.admin, self.c.peer)),
              "throwaway credential in capture")
        print(raw, file=self.sink, flush=True)
        self.events.append(e)

    def mixed(self, kind, leader, index, increments, serial):
        with ThreadPoolExecutor(2) as pool:
            for delta in increments:
                req = guarded(index, serial, 1, delta)
                sent = Barrier(2, timeout=4)

                def operation(request, parse):
                    started = now()
                    with self.c.connect(leader, request) as conn, conn.makefile("rb") as stream:
                        sent_ns = now()
                        sent.wait()
                        payload = stream.readline(65_536)
                    ended = now()
                    check(payload.endswith(b"\n"), "missing acknowledgement; do not retry")
                    return dict(start=started, sent=sent_ns, end=ended,
                                **parse(leader, json.loads(payload), request))

                a = pool.submit(operation, QUERY, read_fields)
                b = pool.submit(operation, req, write_fields)
                q, w = a.result(timeout=14), b.result(timeout=14)
                check(w["index"] == index+1 and w["affected"] == 1, "wrong guarded write frontier")
                self.emit(kind, reader=q, writer=w)
                index += 1
                serial += 1
        return index

    def barrier(self, leader, index, members):
        check(set(self.c.processes) == members, "unexpected owned process set")
        self.c.alive()
        q = read_fields(leader, self.c.ok(leader, QUERY))
        states = []
        for i in sorted(members):
            s = self.c.caught(i, index)
            e = s["engine"]
            states.append(dict(id=s["id"], term=s["term"], role=s["role"],
                               commit=s["commit_index"], applied=s["applied_index"], last=s["last_log_index"],
                               hash=e["data_sha256"], hash_error=e["data_hash_error"],
                               pipeline=s["raft_pipeline"], incremental=e["incremental_sql"]))
        self.c.alive()
        return dict(read=q, voters=states)

    def exercise(self):
        c = self.c
        old, ix = c.initialize()
        added = c.ok(old, {"type": "sql", "sql": "INSERT INTO ledger VALUES (2,0),(3,0)"})
        term, index = added["term"], added["index"]
        check(index == ix+1 and added["result"]["affected"] == 2, "wrong fixture seed")
        self.emit("seed", leader=old, term=term, index=index)
        index = self.mixed("before", old, index, BEFORE, 1)
        self.emit("all_before", **self.barrier(old, index, MEMBERS))

        # Drop/withhold this client-observed result on purpose. The *separate*
        # SQL observer proves application, not that no kernel bytes arrived.
        request = guarded(index, 40, 2, 17)
        with c.connect(old, request):
            c.caught(old, index+1)
            index += 1
            self.emit("discarded_response", target=old, request=request, read_response=False,
                      **self.barrier(old, index, MEMBERS))

        c.configure(old, blocked=True)
        uncertain = guarded(index, 41, 3, 19)
        with c.connect(old, uncertain) as stream:
            def staged():
                s = c.status(old)
                return s if s and s["last_log_index"] == index+1 else None
            s = c.until(staged, "own minority request staged", timeout=0.4)
            check(s["role"] == "leader" and s["term"] == term
                  and s["commit_index"] == s["applied_index"] == index
                  and s["metrics"]["pending"] == 1, "invalid staged request")
            stream.setblocking(False)
            try:
                stream.recv(1)
            except BlockingIOError:
                pass
            else:
                raise RuntimeError("minority produced a byte or EOF")
            links = [{"id": p["id"], "in": p["in_blocked"], "out": p["out_blocked"]}
                     for p in s["peers"]]
            self.emit("minority_staged", request=uncertain, target=old, term=term,
                      commit=s["commit_index"], applied=s["applied_index"], role=s["role"],
                      pending=s["metrics"]["pending"], entry=s["log"][-1],
                      no_application_bytes=True, links=links)
            process = c.processes[old]
            c.stop(old)
            self.emit("stopped", voter=old, exit_code=process.returncode)

        n = c.elect()
        leader, index = n["id"], n["applied_index"]
        self.emit("elected", leader=leader, term=n["term"], entry=n["log"][-1])
        self.emit("reconciled", **self.barrier(leader, index, MEMBERS-{old}))
        # Do not make any retry decision until the independent verifier agrees
        # on both request identities, the replacement fence, all live images,
        # exact application witnesses, and the original request's deadline.
        decision = verify(self.events, prefix=True)
        check(decision["request"] == uncertain, "retry changed original request")
        # No retry of this attempt if transport or reply is ambiguous again.
        w = write_fields(leader, c.ok(leader, uncertain), uncertain)
        check(w["term"] == decision["term"] and w["index"] == decision["next_index"]
              and w["affected"] == 1, "unexpected sole replay result")
        self.emit("one_retry", **w)
        index = self.mixed("after", leader, w["index"], AFTER, 10)
        self.emit("survivors", **self.barrier(leader, index, MEMBERS-{old}))
        c.start(old)
        self.emit("restarted", voter=old)
        self.emit("all_after", **self.barrier(leader, index, MEMBERS))
        check(digest(c.binary) == BASE, "fixture binary changed under trial")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--source-root", required=True, type=Path)
    p.add_argument("--binary", required=True, type=Path)
    p.add_argument("--out", required=True, type=Path, help="new directory under existing private parent")
    a = p.parse_args()
    check(sys.platform.startswith("linux"), "Linux or WSL2 required")
    base, binary = a.source_root.resolve(strict=True), a.binary.resolve(strict=True)
    check(digest(binary) == BASE, "wrong native binary")
    for path, digest_expected in PINS.items():
        check(digest(base/path) == digest_expected, "fixture module differs from pinned input")
    sys.path.insert(0, str(base/"tests"))
    from velocity_pipeline_live import Cluster
    a.out.mkdir(mode=0o700, parents=False, exist_ok=False)
    with (a.out/"events.jsonl").open("x", encoding="utf-8") as sink:
        try:
            with tempfile.TemporaryDirectory(prefix="owned-", dir=a.out) as folder:
                c = Cluster(binary, Path(folder), size=5, tls=False, pipeline=True)
                run = Run(c, sink)
                try:
                    run.emit("begin", schema=1, voters=5, pipeline=True, tls=False,
                             binary_sha256=BASE, sources=PINS, **self_hashes())
                    run.exercise()
                finally:
                    c.dispose()
            terminal = dict(kind="complete", at=now())
            result = verify(run.events + [terminal])
            run.emit("complete")
        except BaseException as e:
            print(json.dumps(dict(kind="failed", at=now(), exception=type(e).__name__)),
                  file=sink, flush=True)
            raise
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
