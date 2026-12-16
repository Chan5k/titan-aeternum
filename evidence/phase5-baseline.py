#!/usr/bin/env python3
"""AETERNUM A: disposable native verification + separate retained-trace checks.

Run from repository root in Ubuntu/WSL:
  python3 -B evidence/phase5-baseline.py
Never connects to an existing cluster, loads .env, creates a global lab, or edits evidence.
All private voters use temporary ext4 storage under HOME and OS-selected loopback ports.
The old local binaries are required for --native; default mode runs both suites.
"""
from argparse import ArgumentParser
from contextlib import ExitStack
from hashlib import sha256
from pathlib import Path
import json
import platform
import secrets
import socket
import subprocess
import sys
import tempfile
import time

BASE = Path(__file__).resolve().parents[1]
CACHE = BASE / ".titan-local"
EXES = {
    "titan-phase4-linux": "ac989c2666856d29a7c649233a2ca51e824a45d5dc78cd3eb7abc336de09109d",
    "titan-phase4-migrate-linux": "0c29e450ec9487343a927ec33b84c221a40aadc36561a4362509081009082794",
    "titan-phase4-record-bench-linux": "e25053875567cdd9da413aade6ef42dcc188407415293879477dca0685e8549a",
}


def demand(predicate, detail):
    if not predicate:
        raise AssertionError(detail)


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def run(*args, timeout=100):
    proc = subprocess.run([sys.executable, "-B", *args], cwd=BASE, stdout=subprocess.PIPE,
                          text=True, timeout=timeout, check=True)
    return proc.stdout


def retained():
    sql = json.loads(run("tests/phase4_baseline_audit.py"))
    replay = run("tests/phase4_storage_audit_replay.py", "evidence").splitlines()
    demand(len(sql["scales"]) == 4 and sql["verified_process_kills"] == 4, "incomplete SQL audit")
    demand(sum(line.startswith("detected altered observation") for line in replay) == 2,
           "expected two negative controls")
    traces = list((BASE/"evidence").glob("phase4_baseline_*.txt"))
    traces += list((BASE/"evidence").glob("phase4-storage-review-*.jsonl"))
    legacy = sql["scales"][-1]
    demand(legacy["rows"] == 10_000_000, "expected 10M final sample")
    n = legacy["p50_manifest_image_bytes"]
    return {
        "scope": "verification of prior traces, not a new scale or failure run",
        "sha256": {p.name: digest(p) for p in sorted(traces)},
        "legacy": sql,
        "point": replay,
        "capacity_estimate": {
            "scope": "analytic, not a 10M replicated run; two distinct equal-length pinned versions",
            "image_bytes": n, "pair_excluding_metadata_bytes": 2*n, "raft_cap_bytes": 512 * 2**20,
            "over_raft_cap_by_bytes": 2*n - 512 * 2**20,
        },
    }


def isolated_voters(binary, path):
    with ExitStack() as reservations:
        reservations_list = [reservations.enter_context(socket.socket()) for _ in range(5)]
        for s in reservations_list:
            s.bind(("127.0.0.1", 0))
        ports = {i: sock.getsockname()[1] for i, sock in enumerate(reservations_list, 1)}
    endpoints = {i: f"127.0.0.1:{port}" for i, port in ports.items()}
    peers = ",".join(f"{i}={addr}" for i, addr in endpoints.items())
    token = secrets.token_urlsafe(27)
    env = {"TITAN_TOKEN": token, "TITAN_PEER_TOKEN": secrets.token_urlsafe(27)}
    children = {}

    def start(i):
        demand(i not in children, "test attempted duplicate start")
        data = path/f"n{i}"
        data.mkdir(exist_ok=True)
        args = [binary, "--id", str(i), "--bind", endpoints[i], "--peers", peers, "--data", data]
        with (path/f"n{i}.log").open("ab") as log:
            children[i] = subprocess.Popen(args, env=env, cwd=path, stdout=log, stderr=log)

    def stop(i):
        p = children[i]
        if p.poll() is None:
            p.kill()
        p.wait(timeout=10)
        del children[i]
        return p.returncode

    def request(i, **body):
        demand(i in children and children[i].poll() is None, "test-owned child exited")
        with socket.create_connection(("127.0.0.1", ports[i]), .5) as conn:
            conn.settimeout(8)
            conn.sendall(json.dumps({"token": token, **body}, separators=(",", ":")).encode()+b"\n")
            with conn.makefile("rb") as stream:
                raw = stream.readline(8*1024*1024+1)
        demand(raw.endswith(b"\n") and len(raw) <= 8*1024*1024, "incomplete response")
        return json.loads(raw)

    def status(i):
        packet = request(i, type="status")
        demand(packet.get("ok"), "no status")
        r = packet["result"]
        return {"id": r["id"], "term": r["term"], "role": r["role"], "commit": r["commit_index"],
                "applied": r["applied_index"], "snapshot": r["snapshot_index"],
                "rounds": r["quorum_read_rounds"], "sql_hash": r["engine"]["data_sha256"]}

    def aligned(min_snap=0):
        end = time.monotonic()+20
        while time.monotonic()<end:
            try:
                view = [status(i) for i in sorted(children)]
                leaders = [s for s in view if s["role"] == "leader"]
                keys = {(s["commit"], s["applied"], s["term"], s["sql_hash"]) for s in view}
                if (len(leaders) == len(keys) == 1 and view[0]["applied"] == view[0]["commit"]
                        and min(s["snapshot"] for s in view) >= min_snap):
                    return leaders[0]["id"], view
            except OSError:
                pass  # listener initialization/election; mutations are never silently retried
            time.sleep(.045)
        raise TimeoutError("no aligned cohort")

    def query(statement):
        r = request(leader, type="query", sql=statement)
        demand(r.get("ok") and r.get("read_path") == "quorum", r)
        return r["result"]["rows"]

    serial = 0

    def sql(statement, *, tx=None, key=None, reject=None):
        nonlocal serial
        serial += 1
        args = dict(type="sql", sql=statement, request_id=key or f"op{serial}")
        if tx is not None:
            args["tx"] = tx
        r = request(leader, **args)
        if reject:
            demand(not r["ok"] and r.get("code")=="SQL_ERROR" and r["error"].startswith(reject), r)
            return r["error"]
        demand(r["ok"], r)
        return r["result"]

    def measured_reads(kind):
        statement = "SELECT balance FROM a WHERE id=2"
        before = status(leader)
        micros = []
        for _ in range(16):
            start_ns = time.perf_counter_ns()
            rows = query(statement) if kind == "quorum" else sql(statement)["rows"]
            micros.append((time.perf_counter_ns()-start_ns)//1000)
            demand(rows == [[200]], "wrong balance")
        after = status(leader)
        demand(before["term"] == after["term"], "election during timing sample")
        delta = after["commit"]-before["commit"]
        demand(delta == (0 if kind == "quorum" else len(micros)), "read path commit count changed")
        return {"mode": kind, "client_us_in_order": micros, "commit_index_delta": delta,
                "leader_rounds_delta": after["rounds"]-before["rounds"]}

    def verify(expected):
        rows = query("SELECT * FROM a ORDER BY id")
        demand(rows == expected, [rows, expected])
        return rows

    result = {"scope": "five disposable local native voters, SQL, plaintext loopback, two rows only",
              "binary_sha256": digest(binary)}
    try:
        for i in ports:
            start(i)
        leader, result["initial"] = aligned()
        sql("CREATE TABLE a (id INTEGER PRIMARY KEY, balance INTEGER)")
        sql("INSERT INTO a VALUES (1,100),(2,200)")
        result["reads"] = [measured_reads("quorum"), measured_reads("replicated")]
        for tx in ["x","y"]:
            sql("BEGIN", tx=tx)
        sql("UPDATE a SET balance=balance+3 WHERE id=1", tx="x")
        sql("UPDATE a SET balance=balance+7 WHERE id=2", tx="y")
        sql("COMMIT", tx="x")
        result["disjoint_second_writer"] = sql("COMMIT", tx="y", reject="40001")
        result["after_disjoint"] = verify([[1,103],[2,200]])

        # Leave one replica behind. Force the remaining four to compact active tx + savepoint.
        leader, aligned_state = aligned()
        lagging = next(i for i in ports if i != leader)
        lag_index = next(s["applied"] for s in aligned_state if s["id"] == lagging)
        demand(stop(lagging)==-9, "lagging replica was not killed")
        sql("BEGIN", tx="f")
        sql("UPDATE a SET balance=balance-8 WHERE id=1", tx="f")
        sql("SAVEPOINT part", tx="f")
        sql("UPDATE a SET balance=balance+88 WHERE id=2", tx="f")
        leader, pre = aligned()
        boundary = pre[0]["applied"]
        demand(boundary > lag_index, "no gap to compact")
        for i in children:
            p = request(i, type="checkpoint")
            demand(p.get("ok") and p["result"]["applied_index"] == boundary, "checkpoint missed")
        start(lagging)
        leader, result["post_install"] = aligned(boundary)
        result["lagging"] = {"id":lagging, "last_applied":lag_index, "compacted":boundary}
        result["public_before_commit"] = verify([[1,103],[2,200]])
        result["staged"] = sql("SELECT * FROM a ORDER BY id", tx="f")["rows"]
        demand(result["staged"]==[[1,95],[2,288]], "active transaction damaged")
        sql("ROLLBACK TO part", tx="f")
        sql("UPDATE a SET balance=balance+8 WHERE id=2", tx="f")
        sql("COMMIT", tx="f")
        update = "UPDATE a SET balance=balance+1 WHERE id=2"
        sql(update, key="receipt")
        result["before_restart"] = verify([[1,95],[2,209]])
        leader, result["pre_kill"] = aligned(boundary)
        result["restart_exit_codes"] = [stop(i) for i in list(children)]
        demand(result["restart_exit_codes"]==[-9]*5, "unexpected voter exit")
        for i in ports:
            start(i)
        leader, result["reopened"] = aligned(boundary)
        result["after_restart"] = verify([[1,95],[2,209]])
        sql(update, key="receipt")
        result["same_request_after_restart"] = verify([[1,95],[2,209]])
        result["different_payload"] = sql("UPDATE a SET balance=1 WHERE id=2", key="receipt",
                                           reject="request_id reused")
        for _ in range(127):
            demand(sql("SELECT balance FROM a WHERE id=2")["rows"] == [[209]], "receipt-fill read changed")
        sql(update, key="receipt")
        result["same_request_after_127"] = verify([[1,95],[2,209]])
        sql("SELECT balance FROM a WHERE id=2")
        sql(update, key="receipt")
        result["same_request_after_128"] = query("SELECT * FROM a ORDER BY id")
        demand(result["same_request_after_128"] in ([[1,95],[2,209]], [[1,95],[2,210]]), "bad late state")
        result["observed_reexecution_at_128"] = result["same_request_after_128"][-1][-1] == 210
        leader, result["final"] = aligned(boundary)
        return result
    finally:
        for i in list(children):
            stop(i)


def native():
    for name, fingerprint in EXES.items():
        demand(digest(CACHE/name) == fingerprint, f"binary differs from 179bc09 lab: {name}")
    binary = CACHE/"titan-phase4-linux"
    report = {}
    with tempfile.TemporaryDirectory(prefix="titan-aeternum-a-", dir=Path.home()) as root:
        fs = subprocess.check_output(["stat", "-f", "-c", "%T", root], text=True).strip()
        demand(fs in {"ext2/ext3","ext4","xfs"}, f"disk-backed home required; got {fs}")
        report["filesystem"] = fs
        report["isolated"] = isolated_voters(binary, Path(root))
    report["migration"] = json.loads(run("tests/phase4_migrate_live.py", "--fixture", binary,
                                          "--migrator", CACHE/"titan-phase4-migrate-linux"))
    records = [json.loads(line) for line in run("tools/phase4_record_job.py","10000","100000",
                                               "--seconds","80").splitlines()]
    demand(records[0]["binary_sha256"] == EXES["titan-phase4-record-bench-linux"], "wrong executable")
    demand([r["rows"] for r in records[1:]] == [10_000,100_000], "point scale missing")
    for record in records[1:]:
        n = record["rows"]
        demand(record["verified_rows_after_reopen"] == n and record["mutations"] == 256
               and record["verified_point_samples"] == 2048, "weak reopen")
        k = {(17+i*10007)%n for i in range(256)} | {(90113*i+317)%n for i in range(2048)}
        record["unique_value_checks_on_reopen"] = len(k)
    report["native_record_test"] = records
    return report


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--native", action="store_true",help="run only fresh native fixtures")
    modes.add_argument("--replay", action="store_true",help="run only prior trace validation")
    args = parser.parse_args()
    files = [Path(__file__), BASE/"tests/phase4_migrate_live.py", BASE/"tools/phase4_record_job.py",
             BASE/"tests/phase4_storage_audit_replay.py", BASE/"tests/phase4_baseline_audit.py"]
    output = {"os":platform.system(), "kernel":platform.release(), "python":platform.python_version(),
              "baseline":"179bc09847bc33faa41586215c0e18e74aa02a00",
              "inputs":{str(p.relative_to(BASE)):digest(p) for p in files}}
    if not args.native:
        output["replayed"] = retained()
    if not args.replay:
        output["fresh"] = native()
    print(json.dumps(output,indent=2))
