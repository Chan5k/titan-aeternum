"""Two private Linux groups and one historical restore. Does not use any existing TITAN services."""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import ssl
import sys
import threading
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools"))
from phase4_tenants import Busy, Lab, Offline, Policy
from titan_mtls import Client, Rejected, ProtocolError

ROW = "SELECT balance FROM ledger WHERE id=?"
BUMP = "UPDATE ledger SET balance=balance+1 WHERE id=1"
ROWS = 1024


def check(ok, label):
    if not ok:
        raise AssertionError(label)


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def must_reject(call):
    try:
        call()
    except Rejected as exc:
        check(exc.code == "UNAUTHORIZED", "expected an explicit authorization denial")
        return exc.code
    raise AssertionError("unauthorized operation accepted")


def identity_checks(target, foreign):
    node = target.leader

    def read_as(cert_dir, token_dir):
        client = Client(target.endpoint(node), ca=target.keys / "ca.pem",
                        cert=cert_dir / "reader.pem", key=cert_dir / "reader.key",
                        token_file=token_dir / "reader.token")
        return client.query(ROW, [1])

    def tls_failures():
        state = target._client(node, "admin").status()["result"]
        return state["security"]["handshake_errors"]

    before = tls_failures()
    try:
        # Trust the intended server in both tests. Change only the client side.
        read_as(foreign, foreign)
    except (ssl.SSLError, ConnectionError, ProtocolError):
        pass
    else:
        raise AssertionError("foreign mTLS client accepted")
    observed = tls_failures() - before
    check(observed >= 1, "no server-side TLS denial observed")
    denial = must_reject(lambda: read_as(target.keys, foreign))
    return dict(handshake_error_delta=observed, foreign_token=denial)


def seed(group, amount):
    group.sql("CREATE TABLE ledger (id INTEGER PRIMARY KEY, balance INTEGER)",
              request_id="schema-1", role="admin")
    group.sql("CREATE TABLE reserved_data (id INTEGER PRIMARY KEY)",
              request_id="schema-2", role="admin")
    # Same keys, statements and receipt identifiers in both projects.
    for start in range(1, ROWS + 1, 128):
        params = [x for i in range(start, start + 128) for x in (i, amount)]
        group.sql("INSERT INTO ledger VALUES " + ",".join(["(?,?)"] * 128), params,
                  request_id=f"batch-{start}")
    return group.converge()


def witness(group, amount, added):
    reply = group.query("SELECT id,balance FROM ledger ORDER BY id")
    rows = reply["result"]["rows"]
    check(rows == [[i, amount + (added if i == 1 else 0)] for i in range(1, ROWS + 1)],
          "client ledger disagreed with independent expected records")
    check(reply["read_path"] == "quorum", "quorum path required")
    return dict(balance=rows[0][1], rows=len(rows), index=reply["index"],
                sql_rows_sha256=hashlib.sha256(json.dumps(rows).encode()).hexdigest())


def contend(alpha, beta):
    first_scan, finished = threading.Event(), threading.Event()

    def scan():
        start = time.monotonic()
        reads = 0
        while not finished.is_set():
            result = alpha.query("SELECT SUM(balance) FROM ledger", wait=2)
            check(result["result"]["rows"] == [[ROWS * 103]], "reader saw unrelated balances")
            reads += 1
            first_scan.set()
            check(time.monotonic() - start < 30, "workload deadline exceeded")
        return reads

    with ThreadPoolExecutor(1) as pool:
        future = pool.submit(scan)
        try:
            if not first_scan.wait(5):
                finished.set()
                future.result()
                raise AssertionError("background scan did not start")
            deadline = time.monotonic() + 4
            while True:
                try:
                    alpha.query(ROW, [1])
                except Busy:
                    break
                check(time.monotonic() < deadline, "could not reproduce project overload")
            receipts = []
            for n in range(1, 11):
                reply = beta.sql(BUMP, request_id=f"commit-{n}")
                receipts.append({"request": n, "term": reply["term"], "index": reply["index"]})
                check(beta.query(ROW, [1])["result"]["rows"] == [[907 + n]],
                      "concurrent tenant write missing")
        finally:
            finished.set()
        scans = future.result(timeout=10)
    check(scans >= 2, "insufficient concurrent work")
    counters = alpha.usage()["admission"]
    check(counters["busy"] >= 1 and counters["high_watermark"] == 1,
          "tenant limit was not enforced")
    return dict(alpha_scans=scans, alpha_busy=counters["busy"], beta_writes=receipts)


def run(binary):
    identity = digest(binary)
    report = {"binary_sha256": identity, "tls": ssl.OPENSSL_VERSION, "history": {}}
    started = time.monotonic()
    with Lab(binary) as lab:
        policy = Policy(parallel=1, waiting=1)
        a = lab.provision("alpha", "payments", policy)
        b = lab.provision("beta", "payments")
        check(a.root != b.root and a.keys != b.keys and a.cpu != b.cpu, "project overlap")
        check(not set(a.pins.values()).intersection(b.pins.values()), "identity reuse")
        report["startup"] = [a.start(), b.start()]
        check(set(a.ports.values()).isdisjoint(b.ports.values()), "port overlap")
        seed(a, 103)
        seed(b, 907)
        report["denials"] = {
            "beta_into_alpha": identity_checks(a, b.keys),
            "alpha_into_beta": identity_checks(b, a.keys),
            "reader_write": must_reject(lambda: a.sql(BUMP, role="reader", request_id="forbidden")),
            "writer_ddl": must_reject(lambda: b.sql("CREATE TABLE x (id INTEGER)",
                                                    request_id="writer-ddl")),
            "reader_ungranted": must_reject(lambda: a.query("SELECT * FROM reserved_data")),
            "writer_ungranted": must_reject(lambda: b.sql("INSERT INTO reserved_data VALUES (42)",
                                                          request_id="writer-dml")),
        }
        history = report["history"]
        history["seeded"] = [witness(a, 103, 0), witness(b, 907, 0)]
        report["contention"] = contend(a, b)
        report["usage"] = [a.usage(), b.usage()]
        check(len({proc["pid"] for s in report["usage"] for proc in s["voters"]}) == 6,
              "voter processes not distinct")
        history["after_load"] = [witness(a, 103, 0), witness(b, 907, 10)]
        pre_backup = a.converge()
        healthy = {n: p.pid for n, p in b.children.items()}
        a.stop()
        try:
            a.query(ROW, [1])
        except Offline:
            pass
        else:
            raise AssertionError("offline project accepted traffic")
        b.sql(BUMP, request_id="during-alpha-outage")
        point = a.backup()
        check(point["data_sha256"] == pre_backup["data_sha256"], "snapshot data disagreement")
        report["backup"] = point
        try:
            lab.provision("beta", "wrong", source="payments", point=point["point"])
        except ValueError as exc:
            check(str(exc) == "no such backup in this project", "unexpected restore error")
            # Neither the matching name nor knowing the point grants cross-org access.
            report["denials"]["foreign_point"] = "not_resolved"
        else:
            raise AssertionError("foreign backup resolved")
        previous = a.keys
        a.rotate()
        a.start()
        report["denials"]["retired_alpha"] = identity_checks(a, previous)
        history["rotated"] = [witness(a, 103, 0), witness(b, 907, 11)]
        check(healthy == {n: p.pid for n, p in b.children.items()}, "healthy tenant restarted")
        a.sql(BUMP, request_id="after-backup")
        a.stop()
        b.stop()
        restart = time.monotonic()
        a.start()
        b.start()
        history["restart"] = [witness(a, 103, 1), witness(b, 907, 11)]
        report["restart_to_verified_seconds"] = time.monotonic() - restart
        # A retained receipt must not double-apply after a cold restart.
        a.sql(BUMP, request_id="after-backup")
        b.sql(BUMP, request_id="during-alpha-outage")
        history["replay"] = [witness(a, 103, 1), witness(b, 907, 11)]
        begin = time.monotonic()
        branch = lab.provision("alpha", "history", policy, source="payments", point=point["point"])
        recovered = branch.start()
        check(recovered["data_sha256"] == pre_backup["data_sha256"], "restored SQL hash drift")
        history["historical"] = witness(branch, 103, 0)
        report["fork_to_verified_seconds"] = time.monotonic() - begin
        report["denials"]["source_into_fork"] = identity_checks(branch, a.keys)
        branch.sql("UPDATE ledger SET balance=200 WHERE id=1", request_id="historical-only")
        history["diverged"] = [witness(a, 103, 1), witness(b, 907, 11), witness(branch, 103, 97)]
        report["converged"] = [g.converge() for g in (a, b, branch)]
        check(len({s["data_sha256"] for s in report["converged"]}) == 3, "identical divergent hashes")
        owned = [p for g in lab.projects.values() for p in g.children.values()]
        scope = a.root.parent.parent
        try:
            lab.delete("alpha", "history", confirm="alpha/history")
        except RuntimeError as err:
            check(str(err) == "stop the project first", "unexpected deletion error")
        else:
            raise AssertionError("deletion of running project allowed")
        branch.stop()
        try:
            lab.delete("alpha", "history", confirm="beta/history")
        except ValueError:
            pass
        else:
            raise AssertionError("wrong deletion target accepted")
        lab.delete("alpha", "history", confirm="alpha/history")
        check(not branch.root.exists() and a.data.is_dir() and b.data.is_dir(),
              "project deletion scope mismatch")
        try:
            branch.start()
        except Offline:
            pass
        else:
            raise AssertionError("stale handle resurrected a deleted project")
        history["after_fork_disposal"] = [witness(a, 103, 1), witness(b, 907, 11)]
        report["inputs"] = {
            str(path.relative_to(ROOT)): digest(path)
            for path in (ROOT / "tools/phase4_tenants.py", ROOT / "tools/phase2_tls.py",
                         ROOT / "tools/phase3_backup.py", ROOT / "sdk/python/titan_mtls.py",
                         Path(__file__).resolve())
        }
    check(not scope.exists() and all(p.poll() is not None for p in owned), "incomplete cleanup")
    check(identity == digest(binary), "binary changed during drill")
    report.update(elapsed_seconds=time.monotonic() - started, cleaned_up=True)
    return report


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--binary", required=True, type=Path)
    args = p.parse_args()
    os.umask(0o077)
    print(json.dumps(run(args.binary.resolve(strict=True)), indent=2))
