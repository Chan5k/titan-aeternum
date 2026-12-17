#!/usr/bin/env python3
"""Paced multi-voter application campaign. Read SOAK.md and CONTRACT.md before running."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import gzip
import json
import os
from pathlib import Path
import random
import subprocess
import sys
import tempfile
from time import monotonic_ns as now, sleep

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"runner"))
import single
from single import ADD, CREATE, INSERT, RETAG, digest, req, require, room

# Deliberately NOT the one-voter group commit configuration.
OPTIONS = dict(TITAN_INCREMENTAL_SQL="1", TITAN_CHECKPOINT_MODE="background",
               TITAN_CHECKPOINT_THRESHOLD_BYTES="131072", TITAN_RAFT_PIPELINE="1",
               TITAN_QUERY_WORKERS="2", TITAN_QUERY_LIMIT="16", TITAN_PREPARED_READS="1")


class Replicated(single.Campaign):
    def __init__(self, args, cluster, sink, workers):
        self.args, self.c, self.sink, self.workers = args, cluster, sink, workers
        self.rng = random.Random(args.seed)
        self.phase, self.leader = "seed", None
        self.index = self.seq = self.batch = self.boot_id = self.nonce = self.term = 0
        self.expected = {}
        self.hashes = {str(f.name):digest(f) for f in [
            Path(__file__),Path(single.__file__),args.tests_dir/"velocity_pipeline_live.py",
            args.tests_dir/"core_qualification_guarded_live.py", args.binary]}

    def call(self, item):
        label, request = item
        start = now()
        try:
            with self.c.connect(self.leader, request) as sock, sock.makefile("rb") as source:
                line = source.readline(9*1024*1024)
                end = now()
            require(line.endswith(b"\n"), "truncated TCP response")
            reply = json.loads(line)
            outcome = ("ack" if reply["ok"] is True else "ambiguous"
                       if reply.get("code") in ("TIMEOUT","LEADERSHIP_CHANGED") else "rejected")
            evidence = dict(response=reply, outcome=outcome)
        except Exception as exc:
            end = now()
            evidence = dict(response=None, outcome="ambiguous", error=type(exc).__name__)
        return dict(voter=self.leader, label=label, request=request, start_ns=start, end_ns=end,
                    **evidence)

    def boot(self):
        self.boot_id += 1
        for i in self.c.ports:
            self.c.start(i)
        st = self.c.elect()
        require(st["applied_index"] == self.index + 1 and st["term"] > self.term and
                st["log"][-1]["kind"] == "noop", "unexpected replay or election frontier")
        self.term, self.index, self.leader = st["term"], st["applied_index"], st["id"]
        self.emit("election", index=self.index, term=self.term, leader=self.leader, boot_id=self.boot_id)

    def stop(self):
        exits = []
        for i in self.c.ports:
            p = self.c.processes[i]
            self.c.stop(i)
            exits.append(p.returncode)
        self.emit("fault", label="cold_restart" if self.boot_id == 2 else "offline_stop",
                  stopped=list(self.c.ports), exit_codes=exits)

    def states(self):
        self.c.alive()
        for i in self.c.ports:
            s = self.c.caught(i,self.index)
            require(s["applied_index"] == s["commit_index"] == s["last_log_index"] == self.index
                    and s["term"] == self.term and s["role"] ==
                    ("leader" if i == self.leader else "follower"), "unstable voters")
            e, m = s["engine"], s["maintenance"]
            require(s["raft_pipeline"] and s["group_commit"]["max_commands"] == 1
                    and e["incremental_sql"] and e["incremental_metadata"] == (self.boot_id > 1)
                    and not e["data_hash_error"] and e["data_sha256"], "unexpected engine mode")
            require(m["mode"] == "background" and m["generations_enabled"]
                    and not m["poisoned"] and not m["failed"], "maintenance failed")
            yield s

    def frontier(self):
        self.snapshot()
        voters = []
        for s in self.states():
            voters.append(dict(**{k:s[k] for k in ("id","role","term","commit_index","applied_index",
                                "last_log_index","snapshot_index","raft_pipeline","log")},
                               **{k:s["engine"][k] for k in ("incremental_metadata","incremental_sql",
                                                        "data_sha256","deduplicated")},
                               group_max=s["group_commit"]["max_commands"]))
        self.emit("frontier", seqof=self.seq, voters=voters)
        require(len({(v["data_sha256"],v["deduplicated"]) for v in voters}) == 1, "digest mismatch")
        self.sink.flush()
        return voters[0]["data_sha256"]

    def sample(self):
        rss = size = 0
        voters = []
        for s in self.states():
            i = s["id"]
            pid = self.c.processes[i].pid
            mem = Path(f"/proc/{pid}/status").read_text().splitlines()
            rss += next(int(line.split()[1]) for line in mem if line.startswith("VmRSS:"))
            st = {k:v for k,v in s.items() if k not in {"catalog","security","events","log"}}
            for k in ("history","catalog","index_layout","page_layout"):
                st["engine"].pop(k, None)
            st.update(pid=pid,voter_id=i,boot_id=self.boot_id)
            voters.append(st)
            for path in (self.c.root/f"voter-{i}").rglob("*"):
                try:
                    if path.is_file():
                        size += path.stat().st_size
                except FileNotFoundError:
                    pass  # Asynchronous retirement between list and stat.
        self.emit("sample", at_ns=now(), rss_kib=rss, storage_bytes=size,
                  voter_status=voters, free_bytes=room(self.args.out))
        self.sink.flush()
        return voters

    def initialize(self):
        c = self.c
        self.boot()
        self.one("create",req(CREATE))
        for k in range(1,17):
            self.one("insert",self.tagged(INSERT,k,0,f"t{k}"))
        first = self.tagged(ADD,7,1)
        self.one("add",first)
        self.one("retry",first)
        original = self.frontier()
        self.stop()
        self.phase = "migrated"
        for i in c.ports:
            t = now()
            result = subprocess.run([str(c.binary),"migrate-metadata","--data",str(c.root/f"voter-{i}")],
                        env={k:os.environ[k] for k in ("PATH","LANG","LC_ALL") if k in os.environ},
                        stdin=subprocess.DEVNULL, capture_output=True, timeout=30)
            self.emit("migration", start_ns=t, end_ns=now(), voter=i, returncode=result.returncode)
            result.check_returncode()
        self.boot()
        self.one("retry",first)
        require(self.frontier() == original, "V4 migration changed logical data")
        self.phase = "warmup"
        for _ in range(16):
            self.apply([("add",self.tagged(ADD,1,k+1)) for k in range(8)])
        self.one("expired",first)
        self.frontier()
        return first

    def run(self):
        self.emit("run", voter_count=self.args.voters, seconds=self.args.seconds,
                  seed=self.args.seed, config=OPTIONS, cycle_floor_ms=100,
                  binary_sha256=digest(self.args.binary), hashes=self.hashes,
                  free_bytes=room(self.args.out), fs_type=subprocess.check_output(
                      ["stat","-f","-c","%T",self.args.out],text=True).strip())
        expired = self.initialize()
        self.phase = "load"
        before = self.sample()
        start = last = now()
        limit = start + self.args.seconds*10**9
        cycle = 0
        while now() < limit:
            t = now()
            self.round(cycle,expired)
            cycle += 1
            if cycle % 10 == 0:
                room(self.args.out)
            if now() - last >= 10**10:
                self.sample()
                last = now()
            remaining = min(t + 100_000_000, limit) - now()
            if remaining > 0:
                sleep(remaining/10**9)
        end = now()
        self.emit("window", start_ns=start, end_ns=end, cycles=cycle)
        after = self.sample()
        require(all(b["maintenance"]["published"] > a["maintenance"]["published"]
                    for a,b in zip(before,after,strict=True)), "no automatic publication on a voter")
        self.phase = "drain"
        final = self.tagged(ADD,3,1)
        self.one("add",final)
        expected = self.frontier()
        self.stop()
        self.phase = "restart"
        t = now()
        self.boot()
        self.one("retry",final)
        self.one("expired",expired)
        require(self.frontier() == expected, "restart changed logical data")
        self.emit("recovery", label="all_spawn_to_retries_quorum_and_convergence", start_ns=t,end_ns=now())
        self.sample()
        self.c.dispose()
        require(self.hashes[self.args.binary.name] == digest(self.args.binary), "binary changed")
        self.emit("complete", operations=self.seq, elapsed_load_ns=end-start, cycles=cycle,
                  binary_sha256=digest(self.args.binary), applied_index=self.index, data_sha256=expected)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-root",required=True,type=Path)
    parser.add_argument("--binary",required=True,type=Path)
    parser.add_argument("--out",required=True,type=Path)
    parser.add_argument("--voters",required=True,type=int,choices=(3,5))
    parser.add_argument("--seconds",required=True,type=int)
    parser.add_argument("--seed",type=int,default=4301)
    args = parser.parse_args()
    require(sys.platform.startswith("linux") and 0 <= args.seed < 2**64 and 0 < args.seconds <= 86400,
            "Linux, u64 seed, 1..86400 seconds required")
    args.binary = args.binary.resolve(strict=True)
    args.tests_dir = args.source_root.resolve(strict=True)/"tests"
    sys.path.insert(0,str(args.tests_dir))
    from velocity_pipeline_live import Cluster, launch
    class Streaming(Cluster):
        def start(self,i):
            launch(self,i,**{k:v for k,v in OPTIONS.items() if k != "TITAN_INCREMENTAL_SQL"})
    args.out.mkdir(mode=0o700,exist_ok=False)
    with tempfile.TemporaryDirectory(dir=args.out,prefix="voters-") as work, \
         gzip.open(args.out/"events.jsonl.gz","xt",encoding="utf-8",compresslevel=3) as sink, \
         ThreadPoolExecutor(max_workers=8) as workers:
        c = Streaming(args.binary,Path(work),size=args.voters,tls=False,pipeline=True)
        run = Replicated(args,c,sink,workers)
        try:
            run.run()
        except BaseException as e:
            run.emit("failure", error=type(e).__name__, detail=str(e), operations=run.seq)
            raise
        finally:
            c.dispose()


if __name__ == "__main__":
    main()
