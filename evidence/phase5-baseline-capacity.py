#!/usr/bin/env python3
"""Independent snapshot capacity regression on a private native voter.

The baseline and the candidate are always independent. No live port, credential,
directory or service is accepted. An expected legacy failure must be positively
identified; a timeout, signal, allocation issue or unexplained exit is NOT success.
"""
from argparse import ArgumentParser
from hashlib import sha256
from pathlib import Path
import json
import platform
import resource
import secrets
import shutil
import socket
import subprocess
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
CACHE = ROOT/".titan-local"
OLD = "ac989c2666856d29a7c649233a2ca51e824a45d5dc78cd3eb7abc336de09109d"
MB = 1_000_000
CAP = 512 * 1024 * 1024


def check(ok, err):
    if not ok:
        raise AssertionError(err)


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def limit():
    # Bound this disposable voter, not the host or any existing TITAN service.
    size = 3072 * 1024**2
    resource.setrlimit(resource.RLIMIT_AS, (size, size))
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))


def run(root, binary, legacy):
    fs = subprocess.check_output(["stat", "-f", "-c", "%T", root], text=True).strip()
    check(fs in {"ext2/ext3", "ext4", "xfs"}, "disk-backed home required")
    check(shutil.disk_usage(root).free >= 2*1024**3, "need 2 GiB free disk")
    with socket.socket() as reserve:
        reserve.bind(("127.0.0.1", 0))
        port = reserve.getsockname()[1]
    addr = f"127.0.0.1:{port}"
    args = [binary, "--id", "1", "--bind", addr, "--peers", f"1={addr}", "--data", root/"db"]
    token = secrets.token_urlsafe(27)
    env = {"TITAN_TOKEN":token, "TITAN_PEER_TOKEN":secrets.token_urlsafe(27), "MALLOC_ARENA_MAX":"4"}
    log = root/"test.log"

    def start():
        with log.open("ab") as out:
            return subprocess.Popen(args, cwd=root, env=env, stdout=out, stderr=out, preexec_fn=limit)

    def wire(**request):
        check(p.poll() is None, "private voter exited before command")
        with socket.create_connection(("127.0.0.1", port), timeout=.6) as conn:
            conn.settimeout(12)
            body = json.dumps({"token":token, **request}, separators=(",",":")).encode()
            conn.sendall(body+b"\n")
            with conn.makefile("rb") as stream:
                raw = stream.readline(8*1024**2+1)
        if not raw:
            raise ConnectionError("private voter closed connection")
        check(raw.endswith(b"\n"), "invalid reply")
        return json.loads(raw)

    def state():
        packet = wire(type="status")
        check(packet.get("ok"), "no status")
        s = packet["result"]
        return {"role":s["role"], "index":s["applied_index"], "base":s["snapshot_index"],
                "retained":s["retained_log_entries"], "deferred":s.get("snapshot_compaction_deferred"),
                "hash":s["engine"]["data_sha256"], "images":s["engine"]["versions"],
                "savepoints":sum(tx["savepoints"] for tx in s["engine"]["active"])}

    def await_state(pred):
        until = time.monotonic()+25
        s = {}
        while time.monotonic() < until:
            try:
                s = state()
                if s["role"]=="leader" and pred(s):
                    return s
            except OSError:
                pass  # startup only
            time.sleep(.075)
        raise TimeoutError(s)

    def sql(statement, **attrs):
        packet = wire(type="sql", sql=statement, **attrs)
        check(packet.get("ok"), packet.get("error"))
        return packet

    def committed():
        packet = wire(type="query", sql="SELECT * FROM counter")
        check(packet.get("ok") and packet["read_path"]=="quorum", "quorum read unavailable")
        return packet["result"]["rows"]

    def advance(target):
        index = state()["index"]
        while index < target:
            # One logged, untagged SELECT per log index, no state changes.
            answer = sql("SELECT 1")
            check(answer["index"]==index+1 and answer["result"]["rows"]==[[1]], "non-contiguous run")
            index = answer["index"]
        check(index == target, "missed boundary")

    record = {
        "scope":"one private voter, deterministic logical-size boundary; not a large SQL scale run",
        "kernel":platform.release(), "python":platform.python_version(), "filesystem":fs,
        "executable":binary.name, "binary_sha256":digest(binary), "probe_sha256":digest(Path(__file__)),
        "cap_bytes":CAP, "address_space_cap_mib":3072,
    }
    p = start()
    try:
        record["initial"] = await_state(lambda s: s["index"]>0)
        sql("CREATE TABLE counter (id INTEGER PRIMARY KEY, n INTEGER)")
        sql("INSERT INTO counter VALUES (1,0)")
        sql("CREATE TABLE payload (id INTEGER PRIMARY KEY, v TEXT)")
        for i in range(17):
            sql("INSERT INTO payload VALUES (?,?)", params=[i,chr(65+i)*MB])
        sql("BEGIN", tx="pins", timeout_entries=4096)
        for i in range(32):
            sql("UPDATE counter SET n=n+1 WHERE id=1", tx="pins")
            sql(f"SAVEPOINT s{i}", tx="pins")
        pinned = state()
        check(pinned["images"]==33 and pinned["savepoints"]==32, pinned)
        check(committed()==[[1,0]], "private updates became public")
        record["pinned"] = pinned
        lower = 17*MB*pinned["images"]
        check(lower>CAP, "fixture did not exceed capacity")
        record["logical_snapshot_lower_bound_bytes"] = lower
        if legacy:
            try:
                record["manual_reply"] = wire(type="checkpoint")
            except ConnectionError:
                record["manual_reply"] = None
            code = p.wait(timeout=12)
            msg = "snapshot too large or empty"
            check(code > 0 and msg in log.read_text(), "unspecified failure, not the expected capacity refusal")
            record["legacy_exit"] = {"status":code, "reason_checked_in_log":msg}
            return record

        initial_refusal = wire(type="checkpoint")
        check(not initial_refusal["ok"] and initial_refusal["code"]=="SNAPSHOT_TOO_LARGE",
              "manual request before automatic threshold should not force compaction")
        result = state()
        record["early_manual"] = {"reply":initial_refusal, "state":result}
        check(result["deferred"]["retry_at"] == max(pinned["base"]+1024,pinned["index"]+64),
              "retry telemetry points at an index ineligible for automatic compaction")
        advance(1024)
        auto = await_state(lambda s: s["deferred"] is not None and s["deferred"]["applied_index"]==1024)
        check(auto["base"]==0 and auto["retained"]==1024 and auto["deferred"]==
              {"applied_index":1024, "byte_limit":CAP, "retry_at":1088}, auto)
        record["auto_deferral"] = auto
        response = wire(type="checkpoint")
        check(not response["ok"] and response["code"]=="SNAPSHOT_TOO_LARGE", response)
        record["manual_reply"] = response
        check(committed()==[[1,0]], "manual refusal published private data")
        private = sql("SELECT * FROM counter", tx="pins")["result"]["rows"]
        check(private==[[1,32]], "private state lost")
        record["private_after_refusal"] = private
        sql("ROLLBACK TO s2", tx="pins")
        sql("COMMIT", tx="pins")
        check(committed()==[[1,3]], "wrong value after savepoint restore")
        advance(1087)
        time.sleep(.25)  # allow several maintenance ticks
        held = state()
        check(held["base"]==0 and held["deferred"]==auto["deferred"] and held["images"]==1, held)
        record["before_retry"] = held
        advance(1088)
        resumed = await_state(lambda s: s["base"]==1088)
        check(resumed["deferred"] is None and resumed["retained"]==0, resumed)
        check(resumed["hash"]==held["hash"], "compaction changed public records")
        record["resumed"] = resumed
        check(wire(type="checkpoint").get("ok"), "manual checkpoint did not recover")
        p.kill()
        check(p.wait(timeout=10)==-9, "test-owned child did not exit via SIGKILL")
        p = start()
        recovered = await_state(lambda s: s["base"]==1088 and s["index"]>1088)
        check(recovered["hash"]==held["hash"] and committed()==[[1,3]], recovered)
        for i in range(17):
            item = wire(type="query", sql="SELECT v FROM payload WHERE id=?", params=[i])
            check(item["ok"] and item["read_path"]=="quorum" and item["result"]["rows"]==[[chr(65+i)*MB]],
                  f"recovered payload differs at {i}")
        record["reopened"] = recovered
        record["verified_payload_bytes"] = 17*MB
        record["counter_reopened"] = committed()
        return record
    finally:
        if p.poll() is None:
            p.kill()
            p.wait(timeout=10)


if __name__=="__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--legacy",action="store_true",help="verify the original failure separately")
    arg = parser.parse_args()
    exe = CACHE/("titan-phase4-linux" if arg.legacy else "titan-phase5-linux")
    expected = exe.with_suffix(".sha256").read_text().strip().split()[0]
    check(expected==digest(exe) and (expected==OLD)==arg.legacy, "wrong executable for this check")
    with tempfile.TemporaryDirectory(prefix="titan-aeternum-capacity-",dir=Path.home()) as private:
        print(json.dumps(run(Path(private),exe,arg.legacy),indent=2))
