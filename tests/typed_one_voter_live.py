#!/usr/bin/env python3
"""Explicit opt-in synthetic Unix-only native durability smoke.

Run only after review/approval of the exact source and its local test window.
This fixture starts its own one-voter lab binary twice and sends SIGKILL to
that owned process once between them. It never uses an existing store.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import select
import socket
import stat
import subprocess
import tempfile
import time
import uuid

MAGIC = "titan/typed-one-voter/client/v1"
KEY = "01234567-89ab-cdef-0123-456789abcdef"
ALT = "{0123-4567-89AB-CDEF-0123-4567-89AB-CDEF}"
BEFORE = "9007199254740993.000000000001"
AFTER = "9007199254740993.000000000002"

def call(server, op, **args):
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as conn:
        conn.settimeout(4)
        conn.connect(server["unix_socket"])
        message = {"op": op, "scope": server["scope"], "protocol": MAGIC, **args}
        conn.sendall(json.dumps(message).encode() + b"\n")
        with conn.makefile("rb") as stream:
            output = stream.readline(512 * 1024 + 16)
    assert output.endswith(b"\n"), "lab reply missing or too large"
    return json.loads(output)

def good(server, op, **args):
    r = call(server, op, **args)
    assert r.get("ok") is True, r
    return r["result"]

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("binary", type=Path)
    parser.add_argument("--approved-synthetic-unix-smoke", action="store_true", required=True)
    opt = parser.parse_args()
    binary = opt.binary.resolve(strict=True)
    assert binary.name == "titan-typed-lab" and os.geteuid() != 0
    digest = hashlib.sha256(binary.read_bytes()).hexdigest()
    slot = "native-fixture"
    with tempfile.TemporaryDirectory(prefix="titan-typed-smoke-", dir=Path.home()) as directory:
        vault = Path(directory)
        common = ["--vault", str(vault), "--slot", slot,
                  "--cluster", str(uuid.uuid4()), "--volume", str(uuid.uuid4()),
                  "--artifact-sha256", digest]
        run = lambda op: subprocess.run([binary, op, *common],
            check=True, capture_output=True, text=True, timeout=12)
        init = json.loads(run("init").stdout)
        assert init == {"initialized": True, "scope": init["scope"], "committed": 0, "applied": 0}
        def start():
            p = subprocess.Popen([binary, "serve", *common], stdout=subprocess.PIPE,
                                 stderr=subprocess.PIPE, text=True)
            try:
                assert select.select([p.stdout], [], [], 12)[0], "no lab READY before timeout"
                ready = json.loads(p.stdout.readline())
                endpoint = Path(ready["unix_socket"])
                assert ready["ready"] and ready["transport"] == "unix-owner-only"
                assert ready["scope"] == init["scope"] and ready["voter"] == 1
                assert endpoint.parent == vault / slot / "run"
                m = endpoint.lstat()
                assert stat.S_ISSOCK(m.st_mode) and stat.S_IMODE(m.st_mode) == 0o600 and m.st_uid == os.geteuid()
                return p, ready
            except BaseException:
                if p.poll() is None:
                    p.terminate()
                p.wait(timeout=5)
                raise
        def ask(p, timeout=5):
            if p is not None and p.poll() is None:
                p.terminate()
                try:
                    p.wait(timeout=timeout)
                except subprocess.TimeoutExpired:
                    p.kill()
                    p.wait(timeout=timeout)
        first = second = None
        try:
            first, a = start()
            good(a, "write", sql="CREATE TABLE wallet (id UUID PRIMARY KEY, bal NUMERIC(38,12), memo TEXT)")
            good(a, "write", sql="INSERT INTO wallet VALUES ($1,DECIMAL($2),'fixture')", params=[ALT, BEFORE])
            prior = good(a, "status")
            start_ns = time.monotonic_ns()
            changed = good(a, "write",
                sql="UPDATE wallet SET bal=bal+DECIMAL('0.000000000001') WHERE id=$1 AND bal=DECIMAL($2)",
                params=[ALT, BEFORE])
            write_ack_ns = time.monotonic_ns() - start_ns
            assert changed["result"]["affected"] == 1
            q = {"sql":"SELECT id,bal,memo FROM wallet WHERE id=$1 AND bal>DECIMAL('1')", "params":[ALT]}
            observed = good(a, "read", **q)["rows"]
            assert observed == [[KEY,AFTER,"fixture"]], observed
            assert not call(a, "write", sql="UPDATE wallet SET bal=2.21 WHERE id=$1", params=[ALT])["ok"]
            status = good(a, "status")
            assert status["journal_committed"] == status["engine_applied"] == changed["index"] == prior["engine_applied"]+1
            assert status["journal_wal_sequence"] > prior["journal_wal_sequence"]
            assert status["engine_wal_sequence"] > prior["engine_wal_sequence"]
            first.kill()
            assert first.wait(timeout=5) == -9
            recovery = json.loads(run("verify").stdout)
            assert recovery["committed"] == recovery["applied"] == status["engine_applied"]
            second, b = start()
            assert b["unix_socket"] != a["unix_socket"]
            assert good(b, "read", **q)["rows"] == observed
            reopened = good(b, "status")
            assert reopened["term"] == status["term"] + 1
            assert reopened["journal_committed"] == reopened["engine_applied"] == status["engine_applied"] + 1
            print(json.dumps({
                "artifact_sha256":digest,"voters":1,"transport":"owner-only Unix socket",
                "write_ack_elapsed_ns":write_ack_ns,
                "acked_write_index":changed["index"],
                "read_only_probe_applied":recovery["applied"],
                "reopened_applied":reopened["engine_applied"],
                "killed_first_with_sigkill":True,"fresh_reopen_socket":True,
                "rows_exact_before_and_after_kill": True,
                "scope":"single synthetic native write acknowledgement and process-kill recovery; not replication, power-loss, or benchmark",
            },indent=2))
        finally:
            ask(first)
            ask(second)

if __name__ == "__main__":
    main()
