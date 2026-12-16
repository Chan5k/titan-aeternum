#!/usr/bin/env python3
"""Real native JSON SQL vs a fresh PostgreSQL instance; not TITAN's PgWire adapter.

Linux, non-root, Python 3.10+, psycopg 3 and a PostgreSQL installation:
  python3 -B tests/core_incremental_pg_diff.py --binary target/release/titan \
    --pg-bin "$(pg_config --bindir)" --seed 61429 --count 2000 \
    --trace /tmp/incremental-61429.jsonl.gz
Use --legacy-control for a separate, opt-out reference run. No existing data
directory, authentication setting, or server endpoint is an input. Run this
as a script so it imports the adjacent private TITAN fixture.
"""
import argparse
from collections import Counter
from contextlib import contextmanager
import gzip
import hashlib
import json
import os
from pathlib import Path
import random
import secrets
import socket
import subprocess
import sys
import tempfile
import time

import psycopg

import core_qualification_guarded_live as native


def canonical(obj):
    # JSON comparison, not Python equality: false != 0 and true != 1.
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), allow_nan=False)


def sha(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for chunk in iter(lambda: stream.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


@contextmanager
def postgres(pg_bin, root):
    """SCRAM-only, random credentials, private ephemeral loopback port."""
    data, secret = root / "pg", root / "pw"
    password = secrets.token_hex(24)
    secret.write_text(password + "\n", encoding="ascii")
    env = {k: v for k, v in os.environ.items() if not k.startswith("PG")}
    subprocess.run([pg_bin / "initdb", "-D", data, "-U", "refuser",
                    "--pwfile", secret, "--auth-local=reject", "--auth-host=scram-sha-256",
                    "--locale=C", "--encoding=UTF8"], env=env, check=True,
                   timeout=45, stdout=subprocess.DEVNULL)
    secret.unlink()
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    with (root / "pg.log").open("wb") as log:
        proc = subprocess.Popen([pg_bin / "postgres", "-D", data, "-h", "127.0.0.1",
                                 "-p", str(port), "-k", ""], env=env,
                                stdin=subprocess.DEVNULL, stdout=log, stderr=log)
        try:
            limit = time.monotonic() + 15
            while True:
                native.check(proc.poll() is None, "private PostgreSQL failed to start")
                try:
                    db = psycopg.connect(host="127.0.0.1", hostaddr="127.0.0.1", port=port,
                                         dbname="postgres", user="refuser", password=password,
                                         connect_timeout=2, autocommit=True, sslmode="disable")
                    break
                except psycopg.OperationalError:
                    if time.monotonic() >= limit:
                        raise
                    time.sleep(.05)
            with db:
                # Refuse to run a single mutation against an unexpected endpoint.
                where = db.execute("SHOW data_directory").fetchone()[0]
                native.check(Path(where).samefile(data) and proc.poll() is None,
                             "not the PostgreSQL instance started by this run")
                yield db
        finally:
            if proc.poll() is None:
                proc.terminate()
            proc.wait(timeout=15)


class Voter(native.PrivateCluster):
    """One real voter. Three-voter fault coverage belongs to the live drill."""

    def __init__(self, binary, root, incremental):
        super().__init__(binary, root)
        self.peers = f"1=127.0.0.1:{self.ports[1]}"
        self.incremental = incremental

    def boot(self):
        env = {k: v for k, v in os.environ.items() if not k.upper().startswith("TITAN_")}
        env["TITAN_TOKEN"], env["TITAN_PEER_TOKEN"] = self.admin, self.peer
        if self.incremental:
            env["TITAN_INCREMENTAL_SQL"] = "1"
        with (self.root / "titan.log").open("ab") as log:
            self.processes[1] = subprocess.Popen(
                [str(self.binary), "--id", "1", "--peers", self.peers,
                 "--data", str(self.root / "titan")], env=env,
                stdin=subprocess.DEVNULL, stdout=log, stderr=log)
        return self.elect()["applied_index"]


COLUMNS = "id, balance, label, enabled"
SELECT = f"SELECT {COLUMNS} FROM items"
ALL = SELECT + " ORDER BY id"
PK, UK = SELECT + " WHERE id=?", SELECT + " WHERE label=?"
INSERT = "INSERT INTO items VALUES (?,?,?,?)"
ADD = "UPDATE items SET balance=balance+? WHERE id=?"
RENAME = "UPDATE items SET label=?, enabled=? WHERE id=?"
DELETE = "DELETE FROM items WHERE id=?"
LABELS = ["", "A", "a", "O'Brian", "a:b", "întrebare?", "表", "line\nbreak"] + [
    f"code-{i}" for i in range(32)]
MIN, MAX = -(1 << 63), (1 << 63) - 1
KEYS = [MIN, MAX, -(1 << 53) - 1, (1 << 53) + 1, *range(-30, 51)]
ERRORS = {
    "duplicate primary key": "23505",
    "unique violation on label": "23505",
    "balance may not be NULL": "23502",
    "id may not be NULL": "23502",
    "integer overflow": "22003",
    "division by zero": "22012",
}


def reference(db, sql, params):
    # Templates contain no question marks except for positional bind slots.
    try:
        cur = db.execute(sql.replace("?", "%s"), params)
    except psycopg.Error as error:
        if error.sqlstate not in ERRORS.values():
            raise
        return {"error": error.sqlstate}
    if cur.description is not None:
        return {"columns": [c.name for c in cur.description], "rows": cur.fetchall()}
    # PostgreSQL reports -1, TITAN 0 for DDL and transaction control.
    return {"affected": max(0, cur.rowcount)}


def observed(reply, read):
    if reply.get("ok") is False and reply.get("code") == "SQL_ERROR":
        return {"error": ERRORS.get(reply.get("error"), "unexpected")}
    native.check(reply.get("ok") is True, f"unexpected native failure: {reply}")
    r = reply["result"]
    return ({"columns": r["columns"], "rows": r["rows"]} if read
            else {"affected": r["affected"]})


class Replay:
    def __init__(self, db, voter, trace):
        self.db, self.voter, self.trace = db, voter, trace
        self.counts = Counter()
        self.corpus = hashlib.sha256()
        self.seq = 0
        self.index = voter.boot()
        self.next_request = time.monotonic()

    def emit(self, **fields):
        self.trace.write(canonical(fields) + "\n")

    def exchange(self, req, expected, *, retry=False, probe=False):
        self.seq += 1
        sql, query = req["sql"], req["type"] == "query"
        # Correctness replay, not throughput: stay comfortably below the
        # native 2,000 request/s budget. Never retry a failed RPC implicitly.
        delay = self.next_request - time.monotonic()
        if delay > 0:
            time.sleep(delay)
        self.next_request = time.monotonic() + 0.0008
        reply = self.voter.request(1, req)
        path = None
        if probe:
            path = self.voter.ok(1, {"type": "status"})["result"]["engine"]["last_local_apply"]
        self.emit(seq=self.seq, request=req, expected=expected, titan=reply,
                  replay_without_pg_execution=retry, apply_sample=path)
        native.check(reply.get("index") == self.index + int(not query),
                     f"unexpected applied index at {self.seq}: {reply}")
        self.index = reply["index"]
        got = observed(reply, sql.startswith("SELECT"))
        native.check(canonical(got) == canonical(expected),
                     f"mismatch at {self.seq}: {req} expected={expected} actual={reply}")
        if query:
            native.check(reply["read_path"] == "quorum", "non-quorum read")
            if sql in (PK, UK):
                op = "Primary Key Index Scan" if sql == PK else "Unique Index Scan"
                native.check(any(row["operator"] == op for row in reply["result"]["plan"]),
                             "missing " + op)
                self.counts[op] += 1
        if probe:
            op = sql.split()[0]
            native.check(path["index"] == self.index, "stale apply sample")
            if self.voter.incremental:
                native.check(path.get("incremental") is True
                             and path["logical_image_bytes"] == 0
                             and path["logical_image_encode_us"] == 0,
                             f"{op} did not take incremental path: {path}")
                if probe == "cancel":
                    native.check(path["incremental_payload_bytes"] == 0, "net overlay not removed")
                elif probe != "point":
                    native.check(path["incremental_payload_bytes"] > 0, "no payload staged")
            else:
                native.check(not path.get("incremental"), "opt-out run entered incremental path")
            self.counts[f"path_sample_{op}"] += 1
        return reply

    def compare(self, sql, *params, tag=None, tx=False, retry=False, probe=False):
        query = sql.startswith("SELECT") and not tx
        req = {"type": "query" if query else "sql", "sql": sql, "params": params}
        if tx:
            req["tx"] = "diff"
        if tag == "guard":
            req["guarded_request_id"] = native.guard(self.index + 64, self.seq + 1)
        elif tag == "legacy":
            req["request_id"] = f"case-{self.seq + 1}"
        self.corpus.update((canonical(req) + "\n").encode())
        expected = reference(self.db, sql, params)
        if (not probe and self.seq % 47 < 4 and tag and expected.get("affected") == 1):
            probe = "point"
        reply = self.exchange(req, expected, probe=probe)
        self.counts["pg_statements"] += 1
        self.counts[sql.split()[0]] += 1
        if "error" in expected:
            self.counts["sqlstate_" + expected["error"]] += 1
        if tag:
            self.counts[tag] += 1
        if retry:
            native.check(tag in ("guard", "legacy"), "retry requires an identity")
            self.replay(req, expected, reply)
        return req, expected, reply

    def replay(self, req, expected, original):
        reply = self.exchange(req, expected, retry=True)
        # TITAN strips local plan timings before storing a durable receipt.
        stable = native.semantic(original) if original["ok"] else None
        native.check(canonical(reply.get("result")) == canonical(stable),
                     f"retained SQL result changed on replay at {self.seq}")
        for key in ("error", "code", "ok"):
            native.check(canonical(reply.get(key)) == canonical(original.get(key)),
                         f"retained result changed on replay at {self.seq}: {key}")
        self.counts["replays"] += 1

    def directed(self):
        q = self.compare
        q("CREATE TABLE items (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, "
          "label TEXT UNIQUE, enabled BOOLEAN)")
        q(INSERT, 1, 10, "x", True, tag="guard", retry=True, probe=True)
        q(ADD, 4, 1, tag="guard", retry=True, probe=True)
        q(PK, 1)
        q(RENAME, "y", None, 1, tag="legacy", retry=True, probe=True)
        q(UK, "x")
        q(UK, "y")
        q(INSERT, 2, MAX, "x", False)
        q("UPDATE items SET balance=balance/? WHERE id=?", 0, 2)
        q(ADD, 1, 2, tag="guard", retry=True)  # signed overflow, no effect
        q(RENAME, "x", True, 1)               # secondary unique conflict
        q(INSERT, 3, None, "z", False)
        q(INSERT, None, 19, "z", True)
        failed = q(INSERT, 1, 22, "z", None, tag="guard")
        q(ALL)
        # Deleting an unanchored insertion cancels its net overlay entries:
        # only key removals are published, not new row/index value bytes.
        q(DELETE, 1, tag="guard", retry=True, probe="cancel")
        self.replay(*failed)  # now admissible SQL must still replay its old error
        for state in ("23502", "23505", "22003", "22012"):
            native.check(self.counts["sqlstate_" + state] > 0, "untested error: " + state)
        q(PK, 1)
        q(UK, "y")
        q("UPDATE items SET balance=balance-2 WHERE id>=?", 2)  # non-point fallback
        q("INSERT INTO items VALUES (4,31,NULL,NULL),(5,47,NULL,TRUE)")
        q("BEGIN", tx=True)
        q("SAVEPOINT s", tx=True)
        q(ADD, 77, 4, tx=True)
        q(PK, 4, tx=True)
        q("ROLLBACK TO s", tx=True)
        q(PK, 4, tx=True)
        q("COMMIT", tx=True)
        q(ALL)
        q(ADD, 2, 4, tag="guard", probe=True)  # back to point writes
        q(DELETE, 5, tag="guard", retry=True, probe=True)  # tombstone an anchored row
        q(INSERT, MIN, MAX, "left", True)
        q(INSERT, MAX, MIN, "right", False)
        q(RENAME, None, False, MIN)
        q(RENAME, "left", True, MAX)
        q(RENAME, "right", True, MIN)
        q(UK, "left")
        q(UK, "right")
        q(ALL)

    def random_case(self, rng):
        key = rng.choice(KEYS)
        op = rng.randrange(10)
        label = rng.choice([None] * 10 + LABELS)
        flag = rng.choice((True, False, None))
        if op == 8:
            self.compare(PK, key)
            return
        if op == 9:
            self.compare(UK, rng.choice(LABELS))
            return
        if op < 3:
            stmt = (INSERT, key, rng.randint(-9999, 9999), label, flag)
        elif op < 5:
            stmt = (DELETE, key)
        elif op < 7:
            stmt = (ADD, rng.randint(-75, 75), key)
        else:
            stmt = (RENAME, label, flag, key)
        tag = rng.choice((None, "guard", "guard", "legacy"))
        self.compare(*stmt, tag=tag, retry=bool(tag) and rng.randrange(5) == 0)
        self.compare(PK, key)  # read-after-write, including failed writes and zero rows
        if label is not None and op in (0, 1, 2, 7):
            self.compare(UK, label)

    def run(self, seed, count):
        rng = random.Random(seed)
        self.directed()
        for i in range(count):
            self.random_case(rng)
            if i % 53 == 52:
                self.compare(ALL)
        retained = self.compare(INSERT, 555, 77, "persistent", None, tag="guard", probe=True)
        _, final, _ = self.compare(ALL)
        previous = self.index
        self.voter.stop(1)
        self.index = self.voter.boot()
        native.check(self.index > previous, "reopened voter lost committed progress")
        self.emit(event="cold_reopen", previous=previous, now=self.index)
        self.replay(*retained)
        self.compare(UK, "persistent")
        _, after, _ = self.compare(ALL)
        native.check(canonical(after) == canonical(final), "oracle rows changed at reopen")
        for key in KEYS:
            self.compare(PK, key)
        for label in LABELS + ["x", "y", "z", "left", "right"]:
            self.compare(UK, label)
        self.voter.alive()
        return dict(counts=self.counts, native_sql_requests=self.seq,
                    corpus_sha256=self.corpus.hexdigest(), final_rows=len(final["rows"]),
                    final_sha256=hashlib.sha256(canonical(final).encode()).hexdigest())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--pg-bin", required=True, type=Path)
    parser.add_argument("--trace", required=True, type=Path, help="new .jsonl.gz file")
    parser.add_argument("--seed", type=int, default=61429)
    parser.add_argument("--count", type=int, default=2000)
    parser.add_argument("--legacy-control", action="store_true")
    args = parser.parse_args()
    if args.count < 1:
        parser.error("--count must be positive")
    mode = "legacy-control" if args.legacy_control else "incremental"
    binary, pg_bin = args.binary.resolve(strict=True), args.pg_bin.resolve(strict=True)
    metadata = dict(seed=args.seed, random_cases=args.count, mode=mode,
                    binary_sha256=sha(binary), harness_sha256=sha(__file__),
                    fixture_sha256=sha(native.__file__), python=sys.version.split()[0],
                    pg_binary_sha256=sha(pg_bin / "postgres"), psycopg=psycopg.__version__)
    # Do not let a caller's PG service/profile/options redirect the oracle.
    for key in list(os.environ):
        if key.startswith("PG"):
            del os.environ[key]
    with tempfile.TemporaryDirectory(prefix="titan-pg-diff-") as work:
        root = Path(work)
        with postgres(pg_bin, root) as db, gzip.open(args.trace, "xt", encoding="utf-8") as trace:
            metadata["postgres"] = db.execute("SELECT version()").fetchone()[0]
            trace.write(canonical(metadata) + "\n")
            voter = Voter(binary, root, not args.legacy_control)
            try:
                result = Replay(db, voter, trace).run(args.seed, args.count)
            finally:
                voter.dispose()
    native.check(sha(binary) == metadata["binary_sha256"], "binary changed during test")
    print(canonical(dict(metadata, **result, trace_sha256=sha(args.trace), status="passed")))


if __name__ == "__main__":
    main()

