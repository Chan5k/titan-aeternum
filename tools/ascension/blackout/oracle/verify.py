#!/usr/bin/env python3
"""Independent, streaming verification for typed BLACKOUT S1 ledger histories."""
import argparse
from collections import Counter, OrderedDict, deque
from functools import lru_cache
import gzip
import hashlib
import json
from pathlib import Path
import re
import sqlite3


class Invalid(ValueError):
    """History outside the contract or impossible to reconcile."""


def check(ok, message):
    if not ok:
        raise Invalid(message)


def uint(value, minimum=0):
    check(type(value) is int and minimum <= value < 2**64, f"invalid integer {value!r}")
    return value


def canonical(obj):
    return json.dumps(obj, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()


def identical(a, b):
    # JSON booleans and floating-point values must not alias integers.
    if type(a) is not type(b):
        return False
    if isinstance(a, list):
        return len(a) == len(b) and all(identical(x, y) for x, y in zip(a, b))
    if isinstance(a, dict):
        return a.keys() == b.keys() and all(identical(a[k], b[k]) for k in a)
    return a == b


def pairs(items):
    obj = dict(items)
    check(len(obj) == len(items), "duplicate JSON key")
    return obj


def invalid_number(value):
    raise Invalid(f"non-finite number: {value}")


# Compile only these fixed statements, never SQL supplied directly by traces.
CREATE = "CREATE TABLE ledger (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL, tag TEXT UNIQUE)"
SENTINEL = "CREATE TABLE sentinel (id INTEGER PRIMARY KEY)"
INSERT = "INSERT INTO ledger VALUES (?,?,?)"
ADD = "UPDATE ledger SET balance=balance+? WHERE id=?"
RETAG = "UPDATE ledger SET tag=? WHERE id=?"
DELETE = "DELETE FROM ledger WHERE id=?"
SNAPSHOT = "SELECT id,balance,tag FROM ledger ORDER BY id"
AGG = "SELECT COUNT(*), SUM(balance) FROM ledger WHERE balance >= $1"
READS = {
    SNAPSHOT: ["id", "balance", "tag"],
    AGG: ["count", "sum"],
    "SELECT balance,tag FROM ledger WHERE id=?": ["balance", "tag"],
    "SELECT id,balance FROM ledger WHERE tag=?": ["id", "balance"],
    "SELECT id,balance,tag FROM ledger WHERE tag=?": ["id", "balance", "tag"],
}
CONTROL = ("BEGIN", "COMMIT", "ROLLBACK")
WRITES = {
    CREATE: "Create Table", SENTINEL: "Create Table", "DROP TABLE sentinel": "Drop Table",
    INSERT: "Insert", ADD: "Update", RETAG: "Update", DELETE: "Delete",
}


def normalize(sql):
    return " ".join(sql.strip().removesuffix(";").split()).upper()


ALLOW = {normalize(s): s for s in (*WRITES, *CONTROL, *READS)}


@lru_cache(maxsize=64)
def statement(sql):
    actual = ALLOW.get(normalize(sql))
    check(actual, "unsupported SQL shape")
    return actual


def check_args(sql, args):
    if sql == INSERT:
        types = (int, int, str)
    elif sql == ADD:
        types = (int, int)
    elif sql == RETAG:
        types = (str, int)
    elif "WHERE tag=?" in sql:
        types = (str,)
    elif sql == AGG or "WHERE id=?" in sql:
        types = (int,)
    else:
        types = ()
    check(type(args) is list and tuple(map(type, args)) == types, "invalid parameters")


def expected_digest(db):
    """Build the public logical-image serialization from SQLite, not TITAN output."""
    def scalar(v):
        if type(v) is int:
            return f"i{v + 2**63:016x}"
        check(type(v) is str, "unsupported key type")
        return "s" + v

    tables = {}
    for (name,) in db.execute("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name"):
        check(name in ("ledger", "sentinel"), "unknown table")
        cols, owners = [], {}
        for cid, col, kind, required, default, pk in db.execute(f"PRAGMA table_info({name})"):
            unique = col == "tag"
            cols.append(dict(name=col, kind=kind.title(), primary=bool(pk), unique=bool(pk or unique),
                             nullable=not (pk or required), reference=None, default=default))
            if unique:
                owners[str(cid)] = {}
        rows = {}
        for row in db.execute(f"SELECT * FROM {name} ORDER BY id"):
            key = scalar(row[0])
            rows[key] = row
            for cid, index in owners.items():
                if row[int(cid)] is not None:
                    tag = scalar(row[int(cid)])
                    check(tag not in index, "multiple unique owners")
                    index[tag] = key
        unique = {cid: dict(sorted(index.items())) for cid, index in owners.items()}
        tables[name] = dict(cols=cols, rows=rows, unique=unique, serial=0)
    return hashlib.sha256(canonical(dict(tables=tables))).hexdigest()


GUARD = re.compile(r"r1\.(0|[1-9][0-9]{0,19})\.[0-9a-f]{32}")


def rejection(code, text):
    return dict(ok=False, code=code, error=text)


def success(**data):
    return dict(ok=True, result=dict(affected=0, columns=[], rows=[]) | data)


class Model:
    """One role, one serial explicit writer, independent view for quorum reads."""
    def __init__(self):
        self.db = sqlite3.connect(":memory:", isolation_level=None)
        self.tx_db = self.tx = None
        self.version = self.deadline = 0
        self.receipts = OrderedDict()
        self.counts = Counter()

    def close(self):
        if self.tx_db is not None:
            self.tx_db.close()
        self.db.close()

    def query(self, sql, args, reply):
        expected = [list(row) for row in self.db.execute(sql.replace("$1", "?"), args)]
        result = reply["result"]
        check(reply.get("read_path") == "quorum" and reply["ok"] is True, "non-quorum read")
        check(identical(result["rows"], expected), "incorrect visible rows")
        check(result["columns"] == READS[sql] and identical(result["affected"], 0),
              "incorrect read metadata")
        self.counts["quorum_reads"] += 1
        self.counts["read_rows"] += len(expected)

    def apply(self, req, sql, params, index):
        rid = req.get("guarded_request_id")
        if rid is not None:
            match = GUARD.fullmatch(rid)
            check(match and sql in WRITES and "tx" not in req, "invalid guarded operation")
            deadline = uint(int(match.group(1)))
            if rid in self.receipts:
                old_sql, old_args, result = self.receipts[rid]
                self.counts["cache_hits"] += 1
                if req["sql"] != old_sql or not identical(params, old_args):
                    self.counts["conflicts"] += 1
                    return rejection("REQUEST_ID_CONFLICT", "request_id reused with a different command")
                self.counts["retained_replays"] += 1
                if index > deadline:
                    self.counts["retained_past_deadline"] += 1
                return result
            if deadline < index:
                self.counts["expired_misses"] += 1
                return rejection("REQUEST_EXPIRED", "REQUEST_EXPIRED: request ID expired; reconcile the original outcome before any retry")
            if deadline - index >= 128:
                self.counts["too_far"] += 1
                return rejection("REQUEST_ID_WINDOW_TOO_FAR", "REQUEST_ID_WINDOW_TOO_FAR: request ID deadline is outside the maximum bounded apply window")
        result = self.execute(req.get("tx"), sql, params, index)
        if rid is not None:
            if len(self.receipts) == 128:
                self.receipts.popitem(last=False)
                self.counts["fifo_evictions"] += 1
            self.receipts[rid] = req["sql"], params, result
            self.counts["new_receipts"] += 1
        return result

    def execute(self, tx, sql, params, index):
        if sql in CONTROL:
            check(not params and type(tx) is str and tx, "bad transaction identity")
            if sql == "BEGIN":
                check(self.tx is None, "overlapping transaction")
                self.tx = tx
                self.deadline = index + 512
                self.tx_db = sqlite3.connect(":memory:", isolation_level=None)
                self.db.backup(self.tx_db)
                self.dirty = False
                return success(status=sql, snapshot=self.version, expires_at=self.deadline)
            check(self.tx == tx and index < self.deadline, "commit or rollback outside live tx")
            self.tx = None
            self.counts[sql.lower()] += 1
            if sql == "ROLLBACK":
                self.tx_db.close()
                self.tx_db = None
                return success(status=sql)
            snapshot = self.version
            if self.dirty:
                self.version = index
            self.db.close()
            self.db, self.tx_db = self.tx_db, None
            return success(status=sql, snapshot=snapshot, version=self.version)
        check(tx == self.tx and (tx is None or index < self.deadline), "unknown or overlapping tx")
        try:
            cursor = (self.tx_db if tx else self.db).execute(sql, params)
        except sqlite3.IntegrityError as exc:
            check(not tx, "unsupported transaction failure")
            errors = {"UNIQUE constraint failed: ledger.tag": "unique violation on tag",
                      "UNIQUE constraint failed: ledger.id": "duplicate primary key"}
            check(str(exc) in errors, "unexpected constraint failure")
            self.counts["constraint_failures"] += 1
            return rejection("SQL_ERROR", errors[str(exc)])
        if tx:
            self.dirty = True
        else:
            self.version = index
        n = max(0, cursor.rowcount)
        name = "sentinel" if "sentinel" in sql else "ledger"
        self.counts["executed_" + WRITES[sql].lower().replace(" ", "_")] += 1
        plan = dict(actual_rows=n, detail=name, estimated_cost=None, estimated_rows=None,
                    id=0, operator=WRITES[sql], parent=None)
        return success(affected=n, plan=[plan])


def check_result(reply, expected):
    clean = {k: v for k, v in reply.items() if k not in ("index", "term")}
    if "plan" in clean.get("result", {}):
        plan = []
        for step in clean["result"]["plan"]:
            if "elapsed_us" in step:
                uint(step["elapsed_us"])
            plan.append({k: v for k, v in step.items() if k != "elapsed_us"})
        clean["result"] = dict(clean["result"], plan=plan)
    check(identical(clean, expected), f"SQL/receipt result differs: expected {expected}, observed {clean}")


class Replay:
    def __init__(self):
        self.model = Model()
        self.c = self.model.counts
        self.n = self.seq = self.batch = self.last_end = self.index = self.term = 0
        self.last_snapshot = self.last_frontier = 0
        self.recent = deque(maxlen=32)
        self.leader = self.pending = self.retry = None
        self.bases = Counter()
        self.done = self.paced = False
        self.jobs = []

    def advance(self, keyword):
        self.index += 1
        self.recent.append(dict(index=self.index, term=self.term, kind=keyword, committed=True))

    def event(self, row):
        check(not self.done, "trailing records")
        kind = row["kind"]
        if not self.n:
            check(kind == "run" and uint(row["voter_count"]) in (1, 3, 5), "missing valid run")
            self.n = row["voter_count"]
            self.paced = self.n > 1 and "cycle_floor_ms" in row
            return
        if kind == "op":
            if not self.jobs or row["batch"] != self.batch:
                self.flush()
                self.batch += 1
            self.seq += 1
            check(uint(row["seq"]) == self.seq and uint(row["batch"]) == self.batch, "operation gap")
            check(self.last_end <= uint(row["start_ns"], 1) < uint(row["end_ns"], 1), "batch timing")
            check(len(self.jobs) < 128, "oversize batch")
            self.jobs.append(row)
            return
        self.flush()
        if kind == "election":
            check(uint(row["term"]) > self.term and uint(row["index"]) == self.index + 1,
                  "election term/slot")
            self.term = row["term"]
            self.leader = 1 if self.n == 1 else uint(row["leader"], 1)
            check(self.leader <= self.n, "unknown leader")
            self.advance("noop")
            self.last_snapshot = 0
            self.c["elections"] += 1
        elif kind == "sample":
            if self.n == 1:
                s = row["status"]
                self.status(s)
                e = s["engine"]
                self.image(e)
                check(uint(e["version"]) == self.model.version, "version disagreement")
                self.c["single_samples"] += 1
            elif self.paced:
                voters = row["voter_status"]
                check(len(voters) == self.n and {uint(s["id"]) for s in voters} == set(range(1, self.n + 1)),
                      "incomplete voter sample")
                for state in voters:
                    self.status(state)
                    self.image(state["engine"])
                    check(uint(state["engine"]["version"]) == self.model.version, "version disagreement")
                self.c["paced_samples"] += 1
        elif kind == "frontier":
            self.frontier(row)
        elif kind == "complete":
            check(self.seq == uint(row["operations"], 1) == self.last_snapshot, "missing final snapshot")
            check(self.model.tx is None, "unfinished transaction")
            check(not self.pending and not self.retry, "unresolved uncertain write")
            if self.n == 1:
                self.image(row)
            else:
                check(self.last_frontier == self.seq, "missing final voter observations")
                if self.paced:
                    check(row["data_sha256"] == expected_digest(self.model.db)
                          and uint(row["applied_index"]) == self.index, "wrong final frontier")
            self.done = True
        elif kind not in {"window", "migration", "recovery", "fault", "manual_checkpoint"}:
            raise Invalid(f"unexpected record {kind}")

    def image(self, state):
        check(uint(state["applied_index"]) == self.index, "wrong application frontier")
        check(uint(state["deduplicated"]) == self.c["cache_hits"], "deduplication counter")
        check(state["data_sha256"] == expected_digest(self.model.db), "logical image digest")
        self.c["image_comparisons"] += 1

    def status(self, s):
        check(uint(s["term"]) == self.term and s["role"] == (
            "leader" if s["id"] == self.leader else "follower"), "wrong term or leader")
        for field in ("applied_index", "commit_index", "last_log_index"):
            check(uint(s[field]) == self.index, f"divergent {field}")
        check(uint(s["snapshot_index"]) <= self.index, "snapshot past commit")

    def ambiguous(self, op):
        req = op["request"]
        check(self.n > 1 and op["label"] == "minority_staged" and op["response"] is None
              and not self.pending and not self.retry and self.last_frontier == self.seq - 1
              and self.last_frontier, "unwitnessed ambiguous result")
        check(req["type"] == "sql" and statement(req["sql"]) == ADD
              and GUARD.fullmatch(req["guarded_request_id"])
              and req["guarded_request_id"] not in self.model.receipts
              and req["params"][0] != 0 and "tx" not in req, "unusable minority proposal")
        check(uint(op["staged_index"]) == self.index + 1 and uint(op["staged_term"]) == self.term
              and uint(op["committed_index"]) == self.index == uint(op["applied_index"])
              and uint(op["pending"]) == 1 and op["no_bytes"] is True, "minority advanced")
        links = op["links"]
        check(len(links) == self.n - 1 and {uint(link["id"]) for link in links}
              == set(range(1, self.n + 1)) - {self.leader}
              and all(x["in_blocked"] is True and x["out_blocked"] is True for x in links),
              "incomplete minority isolation")
        self.pending = op
        self.c["ambiguous"] += 1

    def frontier(self, row):
        voters = row["voters"]
        check(self.n > 1 and self.last_frontier < self.seq == self.last_snapshot == uint(row["seqof"]),
              "missing or duplicate snapshot link")
        check(len(voters) == self.n and {uint(s["id"]) for s in voters} == set(range(1, self.n + 1)),
              "incomplete or duplicate voter set")
        self.last_frontier = self.seq
        for s in voters:
            self.status(s)
            self.image(s)
            check(s["raft_pipeline"] is True and uint(s["group_max"]) == 1, "wrong topology")
            base = s["snapshot_index"]
            check(base >= self.bases[s["id"]], "snapshot regression")
            self.bases[s["id"]] = base
            expected = [item for item in self.recent if item["index"] > base]
            check(identical(s["log"], expected), "inconsistent committed log suffix")
            if self.pending:
                old = self.pending
                check(self.index == old["staged_index"] and self.term > old["staged_term"]
                      and old["voter"] != self.leader and expected and expected[-1]["kind"] == "noop",
                      "no committed replacement at staged slot")
        if self.pending:
            self.retry = self.pending["request"]
            self.pending = None
        self.c["frontiers"] += 1

    def flush(self):
        if not self.jobs:
            return
        jobs, self.jobs = self.jobs, []
        check(self.term, "no initial election")
        check(len({j["request"]["type"] for j in jobs}) == 1, "mixed read/write batch")
        self.last_end = max(j["end_ns"] for j in jobs)
        prior = 0
        for op in sorted(jobs, key=lambda e: (e["response"] or {}).get("index", -1)):
            check(prior <= op["end_ns"], "real-time inversion")
            prior = max(prior, op["start_ns"])
            check(op["outcome"] != "ambiguous" or len(jobs) == 1, "concurrent ambiguity")
            self.operation(op)

    def operation(self, op):
        req, reply, outcome = op["request"], op["response"], op["outcome"]
        check(uint(op.get("voter", 1 if self.n == 1 else 0)) == self.leader, "operation not at leader")
        check(set(req) <= {"sql", "params", "type", "tx", "guarded_request_id"}, "unknown wire fields")
        sql = statement(req["sql"])
        args = req.get("params", [])
        check_args(sql, args)
        if "tx" in req:
            check(type(req["tx"]) is str and req["tx"], "empty tx")
        if "guarded_request_id" in req:
            check(type(req["guarded_request_id"]) is str, "empty guard")
        if op["label"] == "minority_staged":
            check(outcome == "ambiguous" and reply is None, "minority issued a response")
        if outcome == "ambiguous":
            self.ambiguous(op)
            return
        check(outcome in {"ack", "rejected"} and reply["ok"] is (outcome == "ack"), "outcome vs reply")
        check(uint(reply["term"], 1) == self.term, "wrong term")
        self.c[outcome] += 1
        check((sql == SNAPSHOT) == (op["label"] == "snapshot"), "snapshot label")
        if req["type"] == "query":
            check(sql in READS and not {"guarded_request_id", "tx"}.intersection(req), "bad read")
            check(uint(reply["index"]) == self.index, "stale or future quorum read")
            self.model.query(sql, args, reply)
            if sql == SNAPSHOT:
                self.c["snapshots"] += 1
                self.last_snapshot = op["seq"]
            return
        check(req["type"] == "sql" and not self.pending, "SQL before replacement barrier")
        self.advance(sql.split()[0])
        check(uint(reply["index"]) == self.index, "SQL index gap or duplicate")
        if sql in READS:
            check(req.get("tx") and self.model.tx == req["tx"] and self.index < self.model.deadline
                  and reply["ok"] is True and "guarded_request_id" not in req, "invalid private read")
            want = [list(r) for r in self.model.tx_db.execute(sql.replace("$1", "?"), args)]
            result = reply["result"]
            check(identical(result["rows"], want) and result["columns"] == READS[sql]
                  and identical(result["affected"], 0), "private visibility")
            self.c["private_reads"] += 1
        else:
            if self.retry is not None:
                check(identical(req, self.retry) and reply["ok"] is True, "bad minority retry")
                self.retry = None
                self.c["superseded_then_retried"] += 1
            expected = self.model.apply(req, sql, args, self.index)
            check_result(reply, expected)

    def result(self):
        check(self.done, "incomplete transcript")
        return {"voter_count": self.n, "operations": self.seq, "batches": self.batch,
                "applied": self.index, "term": self.term, "final_data_sha256": expected_digest(self.model.db),
                "counts": dict(self.c)}


def verify(records):
    replay = Replay()
    line = 0
    try:
        for line, item in enumerate(records, 1):
            replay.event(item)
        return replay.result()
    except (ValueError, KeyError, TypeError, AttributeError, IndexError, sqlite3.Error, OverflowError) as err:
        raise Invalid(f"record {line}, through seq {replay.seq}: {err}") from err
    finally:
        replay.model.close()


def read(path):
    with (gzip.open if path.suffix == ".gz" else open)(path, "rb") as stream:
        for line in stream:
            check(line.endswith(b"\n"), "truncated JSONL")
            yield json.loads(line, object_pairs_hook=pairs, parse_constant=invalid_number)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("trace", type=Path)
    args = parser.parse_args()
    try:
        answer = verify(read(args.trace))
    except (Invalid, OSError, EOFError) as exc:
        parser.exit(1, f"Invalid: {exc}\n")
    print(json.dumps(answer, sort_keys=True))
