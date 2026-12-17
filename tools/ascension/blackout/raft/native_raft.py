#!/usr/bin/env python3
"""BLACKOUT Stage 1. Read CONTRACT.md. No production cluster, credential, port or path options."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
import json
import os
from pathlib import Path
import random
import shutil
import subprocess
import sys
import tempfile
from threading import Barrier
from time import monotonic_ns as now

from verify_raft import require

DDL = "CREATE TABLE ledger (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL, tag TEXT UNIQUE)"
INSERT = "INSERT INTO ledger VALUES (?,?,?)"
ADD = "UPDATE ledger SET balance=balance+? WHERE id=?"
RETAG = "UPDATE ledger SET tag=? WHERE id=?"
DELETE = "DELETE FROM ledger WHERE id=?"
SNAPSHOT = "SELECT id,balance,tag FROM ledger ORDER BY id"
INDEX = "SELECT id,balance,tag FROM ledger WHERE tag=?"
OPTIONS = {"TITAN_INCREMENTAL_SQL":"1", "TITAN_RAFT_PIPELINE":"1"}


def digest(path):
    return sha256(Path(path).read_bytes()).hexdigest()


def query(sql, *params):
    return dict(type="query", sql=sql, params=list(params))


class Run:
    def __init__(self, args, c, sink):
        self.args, self.c, self.sink = args, c, sink
        self.seq = self.batch = self.nonce = self.term = self.index = 0
        self.leader = None
        self.phase = "seed"
        self.boot = {i:0 for i in c.ports}
        self.rng = random.Random(args.seed)
        self.model = {}
        self.dedup = 0

    def emit(self, kind, **fields):
        line = json.dumps(dict(kind=kind, phase=self.phase, **fields),
                          separators=(",", ":"), allow_nan=False)
        require(not any(secret in line for secret in (self.c.admin, self.c.peer)), "secret in transcript")
        self.sink.write(line + "\n")
        self.sink.flush()

    def start(self, i):
        self.c.start(i)
        self.boot[i] += 1

    def elect(self):
        st = self.c.elect()
        require(st["term"] > self.term and st["applied_index"] == self.index + 1
                and st["log"][-1]["kind"] == "noop", "unexpected election fence")
        self.term, self.index, self.leader = st["term"], st["applied_index"], st["id"]
        self.emit("election", index=self.index, term=self.term, leader=self.leader)

    def guard(self, sql, *params):
        self.nonce += 1
        rid = f"r1.{self.index+80}.{self.args.seed:016x}{self.nonce:016x}"
        return dict(type="sql", sql=sql, params=list(params), guarded_request_id=rid)

    def call(self, job, barrier=None):
        label, req = job
        if barrier:
            barrier.wait(timeout=10)
        t = now()
        try:
            reply = self.c.request(self.leader, req)
            extra = dict(response=reply, outcome="ack" if reply.get("ok") is True
                         else "ambiguous" if reply.get("code") in ("TIMEOUT","LEADERSHIP_CHANGED")
                         else "rejected")
        except Exception as exc:
            extra = dict(response=None, outcome="ambiguous", error=type(exc).__name__)
        return dict(voter=self.leader, label=label, start_ns=t, end_ns=now(), request=req, **extra)

    def apply(self, jobs):
        self.batch += 1
        if len(jobs) == 1:
            events = [self.call(jobs[0])]
        else:
            barrier = Barrier(len(jobs))
            with ThreadPoolExecutor(len(jobs)) as pool:
                events = list(pool.map(lambda j:self.call(j, barrier), jobs))
        for event in sorted(events, key=lambda x:x["end_ns"]):
            self.seq += 1
            self.emit("op", seq=self.seq, batch=self.batch, **event)
        require(all(e["outcome"] == "ack" for e in events), "unexpected outcome")
        for e in sorted(events, key=lambda x:x["response"]["index"]):
            req, resp = e["request"], e["response"]
            if req["type"] == "sql":
                self.index += 1
                require(resp["result"]["affected"] == int(req["sql"] != DDL), "affected rows")
            else:
                require(resp["read_path"] == "quorum", "quorum read bypass")
            require(resp["index"] == self.index and resp["term"] == self.term, "wrong SQL frontier")
        return events

    def op(self, label, request):
        return self.apply([(label,request)])[0]["response"]

    def snapshot(self, phase):
        self.phase = phase
        result = self.op("snapshot", query(SNAPSHOT))
        require(result["result"]["rows"] == [[i,*self.model[i]] for i in sorted(self.model)], "ledger disagrees")
        states = []
        for i in self.c.ports:
            s = self.c.caught(i, self.index)
            e = s["engine"]
            require(not e["data_hash_error"] and e["deduplicated"] == self.dedup,
                    "hash failed or receipt replay counter disagrees")
            states.append(dict(**{k:s[k] for k in ("id","role","term","commit_index","applied_index",
                                "last_log_index","snapshot_index","raft_pipeline","log")},
                               **{k:e[k] for k in ("incremental_metadata","incremental_sql",
                                                  "data_sha256","deduplicated")},
                               group_max=s["group_commit"]["max_commands"]))
        self.emit("frontier", seqof=self.seq, voters=states)
        require(len({v["data_sha256"] for v in states}) == 1, "disagreement")
        return states

    def sample(self):
        self.c.alive()
        rss = 0
        voters = []
        for i in self.c.ports:
            s = self.c.status(i)
            pid = self.c.processes[i].pid
            mem = Path(f"/proc/{pid}/status").read_text().splitlines()
            rss += next(int(line.split()[1]) for line in mem if line.startswith("VmRSS:"))
            st = {k:v for k,v in s.items() if k not in {"catalog","security","events","log"}}
            for k in ("history","catalog","index_layout","page_layout"):
                st["engine"].pop(k, None)
            st.update(pid=pid, voter_id=i, boot_id=self.boot[i])
            voters.append(st)
        size = sum(p.stat().st_size for i in self.c.ports
                   for p in (self.c.root / f"voter-{i}").rglob("*") if p.is_file())
        self.emit("sample", at_ns=now(), rss_kib=rss, storage_bytes=size,
                  voter_status=voters, status=next(v for v in voters if v["id"] == self.leader))

    def initialize(self):
        c = self.c
        for i in c.ports:
            self.start(i)
        self.elect()
        self.op("schema", dict(type="sql", sql=DDL, params=[]))
        for i, tag in enumerate(("alpha","beta","gamma"), 1):
            req = self.guard(INSERT, i, 0, tag)
            self.op("insert", req)
            self.model[i] = [0,tag]
            if i == 1:
                retained = req
        self.snapshot("seed")
        for i in c.ports:
            c.stop(i)
        self.phase = "migrated"
        for i in c.ports:
            subprocess.run([str(c.binary),"migrate-metadata","--data",str(c.root/f"voter-{i}")],
                           env={k:os.environ[k] for k in ("PATH","LANG","LC_ALL") if k in os.environ},
                           stdin=subprocess.DEVNULL, capture_output=True, check=True, timeout=30)
        self.emit("fault", label="migration", migrated=list(c.ports))
        for i in c.ports:
            self.start(i)
        self.elect()
        self.op("retry_migrated", retained)
        self.dedup += 1
        self.snapshot("migrated")

    def transport(self, lag):
        c, lead = self.c, self.leader
        self.phase = "delay"
        controls = [dict(id=i, observed=c.ok(i, dict(type="partition", peer=lead, direction="out",
                                 blocked=False, delay_ms=40))["result"])
                    for i in c.ports if i != lead]
        self.emit("fault", label="delays", leader=lead, links=controls)
        self.phase = "load"
        self.sample()
        jobs = []
        for j in range(8):
            key, delta = self.rng.choice((1,2,3)), 1 << j
            jobs.append(("add", self.guard(ADD, delta, key)))
            self.model[key][0] += delta
        events = self.apply(jobs)
        self.emit("window", start_ns=min(e["start_ns"] for e in events),
                  end_ns=max(e["end_ns"] for e in events))
        self.sample()
        self.phase = "delay"
        self.emit("fault", label="stream", peers=c.status(lead)["peers"])
        for i in c.ports:
            if i != lead:
                c.ok(i, dict(type="partition", peer=lead, direction="out", blocked=False, delay_ms=0))
        self.snapshot("delayed")
        self.phase = "drop"
        req = dict(type="partition", peer=lag, direction="out", blocked=False)
        prior = self.index
        before = c.ok(lead, req | {"drop_pct":100})["result"]
        self.op("during_drop", self.guard(ADD, 17, 1))
        self.model[1][0] += 17
        after = next(p for p in c.status(lead)["peers"] if p["id"] == lag)
        observed = c.status(lag)["applied_index"]
        self.emit("fault", label="drop", before=before, after=after, lag_index=observed)
        require(observed == prior and after["dropped"] > before["dropped"], "drop did not withhold update")
        c.ok(lead,req | {"drop_pct":0})
        self.snapshot("healed")

    def install(self, lag):
        c = self.c
        self.phase = "install"
        before = self.index
        lagging = c.processes[lag]
        c.stop(lag)
        self.emit("fault", label="kill_follower", voter=lag, exit_code=lagging.returncode)
        self.op("retag", self.guard(RETAG, "omega", 2))
        self.model[2][1] = "omega"
        self.op("delete", self.guard(DELETE, 3))
        del self.model[3]
        retained = self.guard(INSERT, 4, 701, "beta")
        self.op("insert", retained)
        self.model[4] = [701,"beta"]
        cut = c.snapshot(self.leader)
        require(cut == self.index, "wrong compaction cut")
        self.op("suffix", self.guard(ADD, 13, 4))
        self.model[4][0] += 13
        t = now()
        self.start(lag)
        st = c.caught(lag, self.index)
        event = next(e for e in st["events"] if e["kind"] == "snapshot-installed")
        self.emit("recovery", label="snapshot_catchup", start_ns=t, end_ns=now())
        self.emit("fault", label="install", voter=lag, before=before, cut=cut, tail=self.index,
                  snapshot_index=st["snapshot_index"], applied_index=st["applied_index"],
                  retained_log_entries=st["retained_log_entries"], event=event)
        self.op("retry_installed", retained)
        self.dedup += 1
        for label,tag,key in (("index_old","gamma",None), ("index_new","beta",4)):
            actual = self.op(label,query(INDEX,tag))
            require(actual["result"]["rows"] == ([] if key is None else [[key,*self.model[key]]]),
                    "index ownership")
        self.snapshot("caught")

    def minority(self):
        c, old = self.c, self.leader
        self.phase = "minority"
        c.configure(old, blocked=True)
        req = self.guard(ADD, 9999, 1)
        self.batch += 1
        self.seq += 1
        t = now()
        with c.connect(old, req) as sock:
            def pending():
                st = c.status(old)
                return st if st and st["last_log_index"] == self.index + 1 else None
            st = c.until(pending, "isolated proposal", timeout=0.4)
            require(st["role"] == "leader" and st["term"] == self.term and
                    st["applied_index"] == st["commit_index"] == self.index
                    and st["metrics"]["pending"] == 1, "minority advanced")
            sock.setblocking(False)
            try:
                sock.recv(1)
            except BlockingIOError:
                pass
            else:
                raise RuntimeError("minority replied or EOF")
            failed = now()
            doomed = c.processes[old]
            c.stop(old)
            self.emit("op", seq=self.seq, batch=self.batch, voter=old, label="minority_staged",
                      start_ns=t, end_ns=now(), request=req, response=None, outcome="ambiguous",
                      staged_index=st["last_log_index"], staged_term=st["term"],
                      committed_index=st["commit_index"], applied_index=st["applied_index"],
                      pending=st["metrics"]["pending"], no_bytes=True, links=st["peers"])
        self.phase = "replaced"
        self.elect()
        require(self.leader != old, "killed leader elected")
        self.emit("fault", label="replacement", old=old, leader=self.leader, term=self.term,
                  exit_code=doomed.returncode)
        self.start(old)
        self.snapshot("replaced")
        self.emit("recovery", label="leader_replacement", start_ns=failed, end_ns=now())
        self.phase = "retried"
        self.op("minority_retry", req)
        self.model[1][0] += 9999
        self.snapshot("retried")
        self.phase = "reopened"
        exits = []
        for i in c.ports:
            p = c.processes[i]
            c.stop(i)
            exits.append(p.returncode)
        restart = now()
        for i in c.ports:
            self.start(i)
        self.emit("fault", label="cold_restart", stopped=list(c.ports), reopened=list(c.processes),
                  exit_codes=exits)
        self.elect()
        self.op("post_restart_retry", req)
        self.dedup += 1
        self.snapshot("reopened")
        self.emit("recovery", label="full_restart", start_ns=restart, end_ns=now())
        self.sample()

    def run(self):
        self.initialize()
        lag = self.rng.choice([i for i in self.c.ports if i != self.leader])
        self.transport(lag)
        self.install(lag)
        self.minority()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-root", required=True, type=Path)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--seed", type=int, default=4301)
    parser.add_argument("--voters", required=True, type=int, choices=(3,5))
    args = parser.parse_args()
    require(sys.platform.startswith("linux") and 0 <= args.seed < 2**64, "Linux and u64 seed required")
    args.binary = args.binary.resolve(strict=True)
    tests = args.source_root.resolve(strict=True)/"tests"
    sys.path.insert(0,str(tests))
    from velocity_pipeline_live import Cluster
    args.out.mkdir(mode=0o700, exist_ok=False)
    require(shutil.disk_usage(args.out).free > 128*1024**2, "insufficient disk headroom")
    binary_hash = digest(args.binary)
    with (args.out/"events.jsonl").open("x") as sink, tempfile.TemporaryDirectory(
            dir=args.out, prefix="voters-") as work:
        c = Cluster(args.binary, Path(work), size=args.voters, tls=False, pipeline=True)
        r = Run(args,c,sink)
        r.emit("run", voter_count=args.voters, seed=args.seed, options=OPTIONS,
               binary_sha256=binary_hash, driver_sha256=digest(__file__),
               helper_sha256={f:digest(tests/f) for f in
                              ("velocity_pipeline_live.py","core_qualification_guarded_live.py")})
        try:
            r.run()
            c.dispose()
            require(digest(args.binary) == binary_hash, "executable changed")
            r.emit("complete", operations=r.seq, binary_sha256=binary_hash)
        except BaseException as e:
            r.emit("failure", error=type(e).__name__, operations=r.seq)
            raise
        finally:
            c.dispose()


if __name__ == "__main__":
    main()
