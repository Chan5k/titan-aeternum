"""Independent offline-page-fault drill with three mTLS voters, no external nodes.

Deliberately corrupt a stopped child's SQL data page, not Raft's stable state.
Quarantine only that child's engine; require local replay AND a newer peer
snapshot, then prove this same voter participates in a fresh majority write.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import socket
import ssl
import subprocess
import sys
import tempfile
import time
import zlib

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
from phase2_tls import ephemeral_endpoints, issue_certs

QUERY = "SELECT id, cents FROM ledger ORDER BY id"
PAGE = 4096


def check(ok, reason):
    if not ok:
        raise AssertionError(reason)


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def inventory(path):
    return {str(p.relative_to(path)): sha(p) for p in path.rglob("*") if p.is_file()}


def ssl_client(root):
    ctx = ssl.create_default_context(cafile=str(root / "ca.pem"))
    ctx.minimum_version = ctx.maximum_version = ssl.TLSVersion.TLSv1_3
    ctx.load_cert_chain(root / "admin.pem", root / "admin.key")
    return ctx


def fault(path):
    """Single bit in a payload byte. Check both raw bytes and CRC independently."""
    before = path.read_bytes()
    page = before[PAGE:PAGE * 2]
    check(len(page) == PAGE and page[:4] == b"TITP", "no first data page")
    check(int.from_bytes(page[16:18], "little") > 0, "first data page empty")
    def crc(data):
        return zlib.crc32(data[:28] + data[32:])
    expected = int.from_bytes(page[28:32], "little")
    check(expected == crc(page), "page checksum already wrong")
    offset = 2 * PAGE - 1
    with path.open("r+b") as f:
        f.seek(offset)
        f.write(bytes([before[offset] ^ 1]))
        f.flush()
        os.fsync(f.fileno())
    after = path.read_bytes()
    check(after == before[:offset] + bytes([before[offset] ^ 1]) + before[offset+1:],
          "unexpected bit changes")
    observed = crc(after[PAGE:PAGE * 2])
    check(expected != observed, "fault did not change page checksum")
    return {"file": "engine/titan.pages", "index": 1, "offset": offset, "xor": 1,
            "original_sha256": hashlib.sha256(before).hexdigest(),
            "damaged_sha256": hashlib.sha256(after).hexdigest(),
            "stored_crc32": expected, "damaged_crc32": observed}


def drill(binary, root):
    certs = issue_certs(root)
    endpoints = ephemeral_endpoints()
    peers = ",".join(f"{n}={h}:{p}" for n, (h, p) in endpoints.items())
    ctx = ssl_client(root)
    env = {k: v for k, v in os.environ.items() if k in {"PATH", "LC_ALL", "LANG"}}
    roles = ("admin", "writer", "reader")
    env.update(TITAN_TOKEN=secrets.token_hex(32), TITAN_PEER_TOKEN=secrets.token_hex(32),
               TITAN_READER_TOKEN=secrets.token_hex(32), TITAN_WRITER_TOKEN=secrets.token_hex(32),
               TITAN_READER_TABLES='["ledger"]', TITAN_WRITER_TABLES='["ledger"]',
               TITAN_REQUIRE_TLS="1", TITAN_TLS_CA=str(root / "ca.pem"),
               TITAN_TLS_PEER_PINS=json.dumps({n: certs[n] for n in endpoints}),
               TITAN_TLS_ROLE_PINS=json.dumps({r: certs[r] for r in roles}))
    log = []
    running = {}

    def record(event, **details):
        log.append({"event": event, **details})

    def path(n):
        return root / ("voter-" + n)

    def start(n):
        check(n not in running, "voter already active")
        settings = {**env, "TITAN_TLS_CERT": str(root / (n+".pem")),
                    "TITAN_TLS_KEY": str(root / (n+".key"))}
        logfile = root / f"{n}-{len(log)}.log"
        with logfile.open("xb") as f:
            p = subprocess.Popen([binary, "--id", n, "--peers", peers, "--data", path(n)],
                                 stdin=subprocess.DEVNULL, stdout=f, stderr=subprocess.STDOUT,
                                 env=settings, cwd=root)
        running[n] = p
        record("start_attempt", voter=n, pid=p.pid)
        return p, logfile

    def stop(n):
        p = running[n]
        check(p.poll() is None, "unexpected voter exit")
        p.kill()
        rc = p.wait(timeout=8)
        check(rc == -9, "child did not receive SIGKILL")
        del running[n]
        record("stopped", voter=n, pid=p.pid, code=rc)

    def request(n, kind, **fields):
        check(n in running and running[n].poll() is None, "not a live child")
        payload = json.dumps({"type": kind, "token": env["TITAN_TOKEN"], **fields}).encode()
        with socket.create_connection(endpoints[n], timeout=4) as raw:
            with ctx.wrap_socket(raw, server_hostname="127.0.0.1") as conn:
                check(conn.version() == "TLSv1.3", "wrong TLS version")
                check(hashlib.sha256(conn.getpeercert(binary_form=True)).hexdigest() == certs[n],
                      "server not the expected voter")
                conn.settimeout(8)
                conn.sendall(payload+b"\n")
                with conn.makefile("rb") as f:
                    data = json.loads(f.readline(8 * 1024 * 1024))
        check(data.get("ok") is True, f"voter {n}: {kind} failed: {data.get('code')}")
        if kind == "query":
            check(data.get("read_path") == "quorum", "quorum read was not confirmed")
        return data["result"]

    def aligned(label):
        limit = time.monotonic() + 20
        while time.monotonic() < limit:
            check(len(running) >= 2, "fewer than two live processes")
            try:
                states = {n: request(n, "status") for n in running}
            except (OSError, EOFError):
                time.sleep(.05)
                continue
            for n, s in states.items():
                check(s["id"] == int(n) and s["security"]["transport"] == "mutual_tls"
                      and s["security"]["peer_pinning"] is True, "unverified voter")
            leaders = [n for n, s in states.items() if s["role"] == "leader"]
            indices = {s[k] for s in states.values() for k in
                       ("commit_index", "last_log_index", "applied_index")}
            hashes = {s["engine"]["data_sha256"] for s in states.values()}
            if (len(leaders) == 1 and len(indices) == 1 and min(indices) > 0
                    and all(s["leader_id"] == int(leaders[0]) for s in states.values())
                    and len(hashes) == 1 and len(next(iter(hashes))) == 64):
                record(label, voters=list(states), leader=leaders[0], index=min(indices),
                       term=states[leaders[0]]["term"], data_sha256=next(iter(hashes)),
                       snapshots={n: s["snapshot_index"] for n, s in states.items()})
                return leaders[0], states
            time.sleep(.05)
        raise TimeoutError("no aligned group: " + label)

    def sql(n, text, **kwargs):
        return request(n, "sql", sql=text, request_id=secrets.token_hex(16), **kwargs)

    def expect(n, rows, label):
        actual = request(n, "query", sql=QUERY)["rows"]
        check(rows == actual and sum(r[1] for r in actual) == 200000, label)
        record(label, actual=actual, cents=sum(r[1] for r in actual))

    def transfer(n, amount):
        tx = secrets.token_hex(12)
        sql(n, "BEGIN", tx=tx)
        for key, delta in [(1, -amount), (2, amount)]:
            check(sql(n, "UPDATE ledger SET cents = cents + ? WHERE id = ?",
                      params=[delta, key], tx=tx)["affected"] == 1, "transfer leg")
        sql(n, "COMMIT", tx=tx)

    binary_hash = sha(binary)
    script_hash = sha(Path(__file__))
    try:
        for n in endpoints:
            start(n)
        leader, _ = aligned("initial")
        target, spare = [n for n in endpoints if n != leader]
        sql(leader, "CREATE TABLE ledger (id INTEGER PRIMARY KEY, cents INTEGER NOT NULL)")
        sql(leader, "INSERT INTO ledger VALUES (1,100000),(2,100000)")
        aligned("before_checkpoint")
        expect(leader, [[1, 100000], [2, 100000]], "pre_fault")
        local = request(target, "checkpoint")["applied_index"]
        _, states = aligned("victim_checkpoint")
        check(states[target]["snapshot_index"] == local, "missing local snapshot")
        stop(target)
        journal = path(target) / "raft"
        raft_before = inventory(journal)
        check(any(f.startswith("snapshot-") for f in raft_before), "no Raft snapshot")
        engine = path(target) / "engine"
        damage = fault(engine / "titan.pages")
        record("injected", voter=target, **damage)
        rejected, logfile = start(target)
        rc = rejected.wait(timeout=8)
        del running[target]
        diagnostic = logfile.read_text()
        check(rc == 1 and "InvalidData" in diagnostic and "bad storage page 1" in diagnostic
              and "checksum" in diagnostic and '"kind":"listen"' not in diagnostic,
              "damaged replica did not fail before serving")
        check(inventory(journal) == raft_before, "Raft files changed during failed restart")
        record("startup_rejected", voter=target, exit=rc, message=diagnostic.strip()[:240])
        leader, _ = aligned("healthy_majority")
        transfer(leader, 1703)
        newest = request(leader, "checkpoint")["applied_index"]
        check(newest > local, "leader checkpoint did not advance")
        transfer(leader, 108)
        _, progress = aligned("quorum_progress")
        check(progress[leader]["commit_index"] > newest, "no retained suffix")
        expected = [[1, 98189], [2, 101811]]
        expect(leader, expected, "while_replica_absent")
        quarantine = root / "quarantine"
        engine.rename(quarantine)
        check(inventory(journal) == raft_before, "stable Raft state no longer identical")
        check(sha(quarantine / "titan.pages") == damage["damaged_sha256"], "lost original evidence")
        record("quarantine_only_sql_engine", voter=target, preserved_raft_files=raft_before)
        start(target)
        leader, states = aligned("rejoined")
        events = [e["detail"] for e in states[target]["events"] if e["kind"] == "snapshot-installed"]
        check(events == [f"Restored engine through index {i}" for i in (local, newest)],
              "missing or out-of-order local and peer snapshot installation")
        check(states[target]["snapshot_index"] == newest, "did not install exact peer snapshot")
        check(states[target]["applied_index"] > newest, "did not replay suffix")
        check(states[target]["engine"]["data_sha256"] == next(iter(progress.values()))["engine"]["data_sha256"],
              "rebuilt state differs from the pre-rejoin majority")
        record("local_then_remote", voter=target, local=local, peer=newest, installed=events)
        expect(leader, expected, "after_rejoin")
        stop(spare)
        leader, ready = aligned("require_rebuilt_voter")
        check(set(ready) == set(endpoints) - {spare} and target in ready, "wrong quorum")
        transfer(leader, 500)
        leader, fresh = aligned("fresh_commit")
        check(fresh[target]["commit_index"] > ready[target]["commit_index"], "no new commit")
        expected = [[1, 97689], [2, 102311]]
        expect(leader, expected, "rebuilt_voter_in_quorum")
        start(spare)
        _, states = aligned("all_recovered")
        for n in list(running):
            stop(n)
        for n in endpoints:
            start(n)
        leader, final = aligned("after_total_restart")
        check(final[target]["engine"]["data_sha256"] == states[target]["engine"]["data_sha256"],
              "database digest changed after full restart")
        expect(leader, expected, "durable_after_full_restart")
        check(sha(binary) == binary_hash, "binary changed during exercise")
        return {"sha256": binary_hash, "script_sha256": script_hash, "scope": "private local three-voter mTLS process-failure test",
                "repaired_voter": target, "listen_ports": endpoints, "events": log}
    finally:
        for process in running.values():
            if process.poll() is None:
                process.kill()
        for process in running.values():
            process.wait(timeout=8)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    opt = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="titan-p3-rejoin-", dir=Path.home()) as private:
        print(json.dumps(drill(opt.binary.resolve(strict=True), Path(private)), indent=2))
