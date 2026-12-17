#!/usr/bin/env python3
"""BLACKOUT: isolated native single-voter SQL qualification; see SINGLE-VOTER.md."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from gzip import open as gzopen
from hashlib import sha256
import json
import os
from pathlib import Path
import random
import shutil
import subprocess
import sys
import tempfile
from time import monotonic_ns as now


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


CREATE = "CREATE TABLE ledger (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL, tag TEXT UNIQUE)"
INSERT = "INSERT INTO ledger VALUES (?,?,?)"
ADD = "UPDATE ledger SET balance=balance+? WHERE id=?"
RETAG = "UPDATE ledger SET tag=? WHERE id=?"
DELETE = "DELETE FROM ledger WHERE id=?"
SNAPSHOT = "SELECT id,balance,tag FROM ledger ORDER BY id"
POINT = "SELECT balance,tag FROM ledger WHERE id=?"
INDEX = "SELECT id,balance FROM ledger WHERE tag=?"
AGG = "SELECT COUNT(*), SUM(balance) FROM ledger WHERE balance >= $1"
OPTIONS = dict(TITAN_INCREMENTAL_SQL="1", TITAN_CHECKPOINT_MODE="background",
               TITAN_CHECKPOINT_THRESHOLD_BYTES="1048576", TITAN_GROUP_MAX_COMMANDS="8",
               TITAN_GROUP_WAIT_US="2500", TITAN_QUERY_WORKERS="2",
               TITAN_QUERY_LIMIT="16", TITAN_PREPARED_READS="1")
GIB = 1024 ** 3


def digest(path):
    return sha256(Path(path).read_bytes()).hexdigest()


def room(path):
    free = shutil.disk_usage(path).free
    require(free >= GIB // 4, "less than 256 MiB free; preserving the partial trace")
    return free


def req(sql, *params, method="sql", **kw):
    return dict(type=method, sql=sql, params=list(params), **kw)


def query(sql, *params):
    return req(sql, *params, method="query")


class Campaign:
    def __init__(self, args, data, sink, workers, helper):
        self.args, self.data, self.sink, self.workers = args, data, sink, workers
        self.c = helper.PrivateCluster(args.binary, data.parent)
        self.c.peers = self.c.peers.split(",")[0]
        self.env = {k: v for k, v in os.environ.items() if not k.upper().startswith("TITAN_")}
        self.env.update(OPTIONS, TITAN_TOKEN=self.c.admin, TITAN_PEER_TOKEN=self.c.peer)
        self.rng = random.Random(args.seed)
        self.phase = "baseline"
        self.index = self.seq = self.batch = self.boot_id = self.nonce = 0
        self.term = 0
        self.expected = {}   # simple mutation/visible-row checks; SQL oracle run separately

    def emit(self, kind, **fields):
        record = dict(kind=kind, phase=self.phase, **fields)
        self.sink.write(json.dumps(record, separators=(",", ":"), allow_nan=False) + "\n")

    def sample(self):
        c = self.c
        c.alive()
        status = c.status(1)
        require(status and status["commit_index"] == status["applied_index"] ==
                status["last_log_index"] == self.index and status["term"] == self.term,
                "status not at acknowledged frontier")
        st = {k: v for k, v in status.items() if k not in {"log", "events", "security", "catalog"}}
        e = st["engine"]
        for key in ("history", "catalog", "page_layout", "index_layout"):
            e.pop(key, None)
        pid = c.processes[1].pid
        mem = Path(f"/proc/{pid}/status").read_text()
        kib = {s.split(":")[0]: int(s.split()[1]) for s in mem.splitlines()
               if s.startswith(("VmRSS:", "VmHWM:"))}
        size = 0
        for path in self.data.rglob("*"):
            try:
                if path.is_file():
                    size += path.stat().st_size
            except FileNotFoundError:
                # A retired checkpoint can disappear while sampling.
                pass
        self.emit("sample", at_ns=now(), rss_kib=kib["VmRSS"], peak_rss_kib=kib["VmHWM"],
                  storage_bytes=size, status=st, voter_id=1, pid=pid, boot_id=self.boot_id,
                  free_bytes=room(self.data))
        self.sink.flush()
        require(st["maintenance"]["mode"] == "background" and st["maintenance"]["generations_enabled"]
                and not st["maintenance"]["poisoned"] and not st["maintenance"]["failed"],
                "background checkpoint unhealthy")
        require(e["incremental_sql"] and e["incremental_metadata"] == (self.boot_id > 1)
                and e["data_sha256"] and not e["data_hash_error"], "unexpected engine mode")
        return st

    def boot(self):
        c = self.c
        self.boot_id += 1
        with (self.args.out / "native.log").open("ab") as log:
            start = now()
            c.processes[1] = subprocess.Popen(
                [str(self.args.binary), "--id", "1", "--peers", c.peers, "--data", str(self.data)],
                env=self.env, stdout=log, stderr=log, stdin=subprocess.DEVNULL)
        st = c.elect()
        require(st["applied_index"] == self.index + 1 and st["term"] > self.term and
                st["log"][-1]["kind"] == "noop", "unexpected replay or election frontier")
        self.term, self.index = st["term"], st["applied_index"]
        self.emit("election", index=self.index, term=self.term, boot_id=self.boot_id)
        if self.boot_id > 1:
            self.snapshot()
            self.emit("recovery", label="spawn_to_first_quorum_read", start_ns=start, end_ns=now())
        self.sample()

    def tagged(self, sql, *params):
        self.nonce += 1
        rid = f"r1.{self.index + 32}.{self.args.seed:016x}{self.nonce:016x}"
        return req(sql, *params, guarded_request_id=rid)

    def call(self, item):
        label, request = item
        start = now()
        try:
            with self.c.connect(1, request) as sock, sock.makefile("rb") as source:
                line = source.readline(9 * 1024 * 1024)
                end = now()
            require(line.endswith(b"\n"), "truncated response")
            reply = json.loads(line)
            ok = reply["ok"]
            if reply.get("code") in ("TIMEOUT", "LEADERSHIP_CHANGED"):
                outcome = "ambiguous"
            else:
                outcome = "ack" if ok is True else "rejected"
            result = dict(response=reply, outcome=outcome)
        except Exception as exc:
            end = now()
            result = dict(response=None, outcome="ambiguous", error=type(exc).__name__)
        return dict(label=label, request=request, start_ns=start, end_ns=end, **result)

    def apply(self, jobs):
        self.batch += 1
        timed = [self.call(jobs[0])] if len(jobs) == 1 else list(self.workers.map(self.call, jobs))
        for event in sorted(timed, key=lambda x: x["end_ns"]):
            self.seq += 1
            self.emit("op", seq=self.seq, batch=self.batch, **event)
        require(all(e["outcome"] != "ambiguous" for e in timed), f"ambiguous batch {self.batch}")
        prior = 0
        for e in sorted(timed, key=lambda x: x["response"]["index"]):
            request, reply, label = e["request"], e["response"], e["label"]
            if request["type"] == "sql":
                self.index += 1
                require(e["end_ns"] >= prior, "real-time inversion")
                prior = max(prior, e["start_ns"])
            else:
                require(reply["read_path"] == "quorum", "missing read barrier")
            require(reply["term"] == self.term and reply["index"] == self.index,
                    f"unexpected frontier at {label} index {self.index}")
            errors = {"unique": "SQL_ERROR", "retry_unique": "SQL_ERROR", "expired": "REQUEST_EXPIRED",
                      "conflict": "REQUEST_ID_CONFLICT", "too_far": "REQUEST_ID_WINDOW_TOO_FAR"}
            if label in errors:
                require(reply["ok"] is False and reply["code"] == errors[label] and
                        (errors[label] != "SQL_ERROR" or reply["error"] == "unique violation on tag"),
                        f"wrong rejection: {reply}")
                continue
            require(reply["ok"] is True, f"unexpected failure {reply}")
            params = request["params"]
            if label in {"insert", "add", "delete", "retag", "retry", "private_add"}:
                require(reply["result"]["affected"] == 1, "wrong affected count")
            if label == "insert":
                k, value, tag = params
                self.expected[k] = [value, tag]
            elif label == "add":
                self.expected[params[1]][0] += params[0]
            elif label == "retag":
                self.expected[params[1]][1] = params[0]
            elif label == "delete":
                del self.expected[params[0]]
            elif label == "point":
                require(reply["result"]["rows"] == [self.expected[params[0]]], "wrong point rows")
            elif label == "secondary":
                expected = [[k, v] for k, (v, tag) in self.expected.items() if tag == params[0]]
                require(reply["result"]["rows"] == expected, "wrong unique lookup")
            elif label == "aggregate":
                selected = [v for v, _ in self.expected.values() if v >= params[0]]
                require(reply["result"]["rows"] == [[len(selected), sum(selected) if selected else None]],
                        "wrong aggregate result")
            elif label == "snapshot":
                expected = [[k, *row] for k, row in sorted(self.expected.items())]
                require(reply["result"]["rows"] == expected, "wrong full snapshot")
        return timed[0]["response"]

    def one(self, label, request):
        return self.apply([(label, request)])

    def snapshot(self):
        return self.one("snapshot", query(SNAPSHOT))

    def transaction(self, commit):
        tx = f"session-{self.batch}"
        self.one("begin", req("BEGIN", tx=tx))
        self.one("private_add", req(ADD, 17, 1, tx=tx))
        self.one("point", query(POINT, 1))
        private = self.one("private_read", req(POINT, 1, tx=tx))
        value, tag = self.expected[1]
        require(private["result"]["rows"] == [[value + 17, tag]], "private tx visibility")
        if commit:
            self.one("commit", req("COMMIT", tx=tx))
            self.expected[1][0] += 17
        else:
            self.one("rollback", req("ROLLBACK", tx=tx))
        self.one("point", query(POINT, 1))

    def seed(self):
        self.boot()
        self.one("create", req(CREATE))
        for i in range(1, 17):
            self.one("insert", self.tagged(INSERT, i, 0, f"t{i}"))
        first = self.tagged(ADD, 7, 1)
        self.one("add", first)
        self.one("retry", first)
        bad = self.tagged(RETAG, "t1", 2)
        self.one("unique", bad)
        self.one("retry_unique", bad)
        self.transaction(False)
        self.transaction(True)
        self.snapshot()
        self.sample()
        self.c.stop(1)
        self.phase = "migration"
        start = now()
        change = subprocess.run([self.args.binary, "migrate-metadata", "--data", self.data],
                                env=self.env, capture_output=True, text=True, timeout=30)
        self.emit("migration", start_ns=start, end_ns=now(), returncode=change.returncode,
                  stdout=change.stdout, stderr=change.stderr)
        change.check_returncode()
        self.boot()
        self.one("retry", first)
        self.one("retry_unique", bad)
        self.snapshot()
        self.phase = "warmup"
        self.one("conflict", dict(first, params=[9999, 1]))
        self.one("too_far", req(ADD, 9999, 1, guarded_request_id=f"r1.{self.index + 129}.{0:032x}"))
        for step in range(16):
            self.apply([("add", self.tagged(ADD, 1, j + 1)) for j in range(8)])
            if step == 4:
                # Deadline applies on a cache miss, not on a retained receipt.
                require(self.index > int(bad["guarded_request_id"].split(".")[1]), "early retry")
                self.one("retry", first)
                self.one("retry_unique", bad)
        self.one("expired", first)
        self.one("expired", bad)
        self.snapshot()
        return first

    def round(self, cycle, expired):
        rng = self.rng
        hot = cycle % 4 == 0
        adds = [("add", self.tagged(ADD, rng.randint(-7, 12), 1 if hot else rng.randint(1, 16)))
                for _ in range(5)]
        tag = f"m{cycle}"
        scratch = 17 + cycle % 4
        jobs = adds + [("retag", self.tagged(RETAG, tag, 2)),
                       ("insert", self.tagged(INSERT, scratch, -cycle, f"q{cycle}")),
                       ("unique", self.tagged(RETAG, "t1", 3))]
        self.apply(jobs)
        self.apply([("point", query(POINT, rng.randint(1, 16))) for _ in range(4)] +
                   [("secondary", query(INDEX, tag)), ("secondary", query(INDEX, f"q{cycle}")),
                    ("aggregate", query(AGG, rng.randint(-5, 50))),
                    ("aggregate", query(AGG, rng.randint(1, 1000)))])
        self.apply([("delete", self.tagged(DELETE, scratch)), ("retry", adds[0][1]),
                    ("retry_unique", jobs[-1][1]), ("expired", expired)])
        self.one("secondary", query(INDEX, f"q{cycle}"))
        if cycle % 16 == 0:
            self.transaction(cycle % 32 == 0)
            self.snapshot()
        if cycle % 128 == 0:
            self.one("create_aux", req("CREATE TABLE sentinel (id INTEGER PRIMARY KEY)"))
            self.one("drop_aux", req("DROP TABLE sentinel"))

    def run(self):
        self.emit("run", voter_count=1, seed=self.args.seed, seconds=self.args.seconds,
                  config=OPTIONS, binary_sha256=digest(self.args.binary), runner_sha256=digest(__file__),
                  helper_sha256=digest(self.args.tests_dir / "core_qualification_guarded_live.py"),
                  free_bytes=room(self.data.parent), fs_type=subprocess.check_output(
                      ["stat", "-f", "-c", "%T", self.data.parent], text=True).strip())
        expired = self.seed()
        self.phase = "load"
        before = self.sample()
        start = last = now()
        cycle = 0
        while now() - start < self.args.seconds * 1_000_000_000:
            self.round(cycle, expired)
            cycle += 1
            if cycle % 32 == 0:
                room(self.args.out)
            if now() - last >= 10_000_000_000:
                self.sample()
                last = now()
        end = now()
        self.emit("window", start_ns=start, end_ns=end, cycles=cycle)
        after = self.sample()
        self.phase = "drain"
        g, old = after["group_commit"], before["group_commit"]
        grouped = g["commands"] - old["commands"]
        require(grouped > g["journal_frames"] - old["journal_frames"] > 0 and
                grouped > g["engine_frames"] - old["engine_frames"] > 0, "missing grouped durability")
        require(after["parallel_reads"]["completed"] > before["parallel_reads"]["completed"],
                "worker read path missing")
        for key in ("aggregates", "hits"):
            require(after["engine"]["prepared_reads"][key] > before["engine"]["prepared_reads"][key],
                    f"prepared reads: missing {key}")
        if after["maintenance"]["captures"] == before["maintenance"]["captures"]:
            self.emit("manual_checkpoint", response=self.c.ok(1, {"type": "engine_checkpoint"}))
        def published():
            status = self.c.ok(1, {"type": "maintenance_status"})["result"]
            if status["state"] == "idle" and status["published"] > before["maintenance"]["published"]:
                return status
            return None
        self.c.until(published, "successful checkpoint publication")
        self.sample()
        last = self.tagged(ADD, 3, 1)
        self.one("add", last)
        self.snapshot()
        self.sample()
        self.c.stop(1)
        self.phase = "restart"
        self.boot()
        self.one("retry", last)
        self.one("expired", expired)
        self.snapshot()
        engine = self.sample()["engine"]
        self.emit("complete", operations=self.seq, applied_index=self.index, cycles=cycle,
                  data_sha256=engine["data_sha256"], deduplicated=engine["deduplicated"],
                  elapsed_load_ns=end-start)
        print(json.dumps(dict(operations=self.seq, cycles=cycle, elapsed_load_ns=end-start)), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--tests-dir", type=Path, required=True,
                        help="Directory containing core_qualification_guarded_live.py from the tested tree")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--seed", type=int, default=4301)
    parser.add_argument("--seconds", type=int, required=True)
    args = parser.parse_args()
    require(0 < args.seconds <= 86400 and 0 <= args.seed < 2**64, "invalid duration or seed")
    args.binary, args.tests_dir = args.binary.resolve(strict=True), args.tests_dir.resolve(strict=True)
    sys.dont_write_bytecode = True
    sys.path.insert(0, str(args.tests_dir))
    import core_qualification_guarded_live as helper
    args.out.mkdir(mode=0o700, parents=True, exist_ok=False)
    with tempfile.TemporaryDirectory(dir=args.out) as temp, \
         gzopen(args.out / "events.jsonl.gz", "xt", encoding="utf-8", compresslevel=3) as sink, \
         ThreadPoolExecutor(max_workers=8) as workers:
        lab = Campaign(args, Path(temp) / "data", sink, workers, helper)
        try:
            lab.run()
        except BaseException as e:
            lab.emit("failure", error=type(e).__name__, detail=str(e), operations=lab.seq)
            raise
        finally:
            lab.c.dispose()


if __name__ == "__main__":
    main()
