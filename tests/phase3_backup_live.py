"""Restore a destructive transaction on a private native three-voter TITAN group."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import secrets
import socket
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager, ExitStack
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TOOL = ROOT / "tools" / "phase3_backup.py"
READ = "SELECT id,balance FROM balances ORDER BY id"
ROWS = [[1, 1500], [2, 500]]


def require(cond, message):
    if not cond:
        raise AssertionError(message)


def digest(path):
    with path.open("rb") as f:
        h = hashlib.sha256()
        while data := f.read(1024 * 1024):
            h.update(data)
        return h.hexdigest()


def inventory(root):
    return {str(p.relative_to(root)): digest(p) for p in root.rglob("*") if p.is_file()}


@contextmanager
def cluster(binary, root):
    env = {k: v for k, v in os.environ.items() if not k.startswith("TITAN_")}
    env.update(TITAN_TOKEN=secrets.token_hex(24), TITAN_PEER_TOKEN=secrets.token_hex(24))
    with ExitStack() as stack:
        sockets = {n: stack.enter_context(socket.socket()) for n in range(1, 4)}
        for s in sockets.values():
            s.bind(("127.0.0.1", 0))
        ports = {n: s.getsockname()[1] for n, s in sockets.items()}
        peers = ",".join(f"{n}=127.0.0.1:{port}" for n, port in ports.items())
        children = {}

        def request(n, kind, **fields):
            packet = json.dumps({"type": kind, "token": env["TITAN_TOKEN"], **fields}).encode()
            with socket.create_connection(("127.0.0.1", ports[n]), timeout=6) as conn:
                conn.sendall(packet + b"\n")
                with conn.makefile("rb") as f:
                    data = json.loads(f.readline(8 * 1024 * 1024))
            require(data.get("ok") is True, data)
            if kind == "query":
                require(data.get("read_path") == "quorum", data)
            return data["result"]

        def aligned():
            deadline = time.monotonic() + 16
            while time.monotonic() < deadline:
                require(all(c.poll() is None for c in children.values()), "native voter died")
                try:
                    statuses = [request(n, "status") for n in ports]
                except OSError:
                    time.sleep(.025)
                    continue
                leaders = [s for s in statuses if s["role"] == "leader"]
                if (len(leaders) == 1 and len({s["engine"]["data_sha256"] for s in statuses}) == 1
                        and len({s[k] for s in statuses
                                 for k in ("commit_index", "last_log_index", "applied_index")}) == 1
                        and leaders[0]["commit_index"] > 0):
                    return leaders[0]
                time.sleep(.05)
            raise TimeoutError("replicas did not converge")

        try:
            for n, sock in sockets.items():
                sock.close()
                children[n] = subprocess.Popen(
                    [str(binary), "--id", str(n), "--peers", peers, "--data", str(root / f"voter{n}")],
                    env=env, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            yield aligned, request
        finally:
            for child in children.values():
                if child.poll() is None:
                    child.kill()
            for child in children.values():
                child.wait(timeout=10)


def drill(binary, temp):
    source, repo, restored = (temp / n for n in ("source", "archive", "restore"))
    voters = [arg for n in range(1, 4) for arg in ("--voter", f"{n}={source / f'voter{n}'}")]
    rejected = []

    def cli(action, *args, fail=None):
        p = subprocess.run([sys.executable, "-B", "-O", str(TOOL), action, str(repo), "--binary",
                            str(binary), *map(str, args)], capture_output=True, text=True, timeout=100)
        if fail is None:
            require(p.returncode == 0, (action, p.stderr))
            return json.loads(p.stdout)
        require(p.returncode == 1 and fail in p.stderr and not p.stdout, (fail, p.stderr))
        rejected.append(fail)

    with cluster(binary, source) as (aligned, request):
        leader = aligned()["id"]
        cli("create", *voters, fail="cannot lock")
        request(leader, "sql", sql="CREATE TABLE balances(id INTEGER PRIMARY KEY, balance INTEGER)")
        request(leader, "sql", sql="INSERT INTO balances VALUES (1, 1000), (2, 1000)")
        request(leader, "sql", sql="CREATE TABLE payloads(id INTEGER PRIMARY KEY, message TEXT)")
        payloads = [f"payload-{i}:" + "abc123" * 22000 for i in range(10)]
        for i, body in enumerate(payloads):
            request(leader, "sql", sql="INSERT INTO payloads VALUES (?,?)", params=[i, body])
        aligned()
        for n in range(1, 4):
            request(n, "checkpoint")
        for sql in ("BEGIN", "UPDATE balances SET balance=1500 WHERE id=1",
                    "UPDATE balances SET balance=500 WHERE id=2", "COMMIT"):
            request(leader, "sql", sql=sql, tx="transfer", request_id=secrets.token_hex(16))
        original = aligned()
        require(request(leader, "query", sql=READ)["rows"] == ROWS, "precondition mismatch")
    initial = inventory(source)
    before = cli("create", *voters)
    require(any(p.stat().st_size > 1024 * 1024 for p in source.rglob("snapshot-*.bin")),
            "expected multi-block snapshot")
    require(before["data_sha256"] == original["engine"]["data_sha256"], before)
    require(before["commit_index"] == original["commit_index"], before)
    require(initial == inventory(source), "backup changed source")
    duplicate = cli("create", *voters)
    require(duplicate["new_block_bytes"] == 0, "unchanged data did not deduplicate")
    verified = cli("verify", "--point", before["point"])
    require(before["snapshot_sha256"] == verified["snapshot_sha256"], verified)
    with cluster(binary, source) as (aligned, request):
        leader = aligned()["id"]
        request(leader, "sql", sql="DELETE FROM balances", request_id=secrets.token_hex(16))
        aligned()
        require(request(leader, "query", sql=READ)["rows"] == [], "destructive control failed")
    damaged = inventory(source)
    after = cli("create", *voters)
    require(after["data_sha256"] != before["data_sha256"] and
            0 < after["new_block_bytes"] < after["bytes"], "expected incremental capture")
    cli("restore", source, "--point", before["point"], fail="restore target must not exist")
    cli("restore", restored, "--at", "1970-01-01T00:00:00Z", fail="no captured backup")
    cli("restore", restored, "--point", "../bad", fail="invalid backup point")
    restored_at = cli("restore", restored, "--at", before["captured_utc"])
    require(restored_at["point"] == before["point"], "wrong capture selected")
    require(initial == inventory(restored), "restore differs from original durable bytes")
    require(damaged == inventory(source), "source overwritten")
    mixed = list(voters)
    mixed[-1] = f"3={restored / 'voter3'}"
    cli("create", *mixed, fail="voters disagree on recovered state")
    with cluster(binary, restored) as (aligned, request):
        recovered = aligned()
        rows = request(recovered["id"], "query", sql=READ)["rows"]
        require(rows == ROWS and recovered["engine"]["data_sha256"] == before["data_sha256"],
                "recovery failed")
        body_rows = request(recovered["id"], "query", sql="SELECT id,message FROM payloads ORDER BY id")["rows"]
        require(body_rows == [[i, body] for i, body in enumerate(payloads)], "payload restore mismatch")
        request(recovered["id"], "sql", sql="INSERT INTO balances VALUES (3, 10)")
        aligned()
        require(request(recovered["id"], "query", sql=READ)["rows"] == ROWS + [[3, 10]],
                "restored cluster did not accept new commits")

    point = repo / "points" / before["point"]
    raw = point.read_bytes()
    point.write_bytes(raw + b" ")
    target = temp / "must-not-exist"
    cli("restore", target, "--point", before["point"], fail="manifest checksum mismatch")
    point.write_bytes(raw)
    manifest = json.loads(raw)
    key = manifest["files"]["1"]["engine/titan.wal"]["blocks"][0]
    block = repo / "blocks" / key
    data = block.read_bytes()
    block.write_bytes(bytes([data[0] ^ 1]) + data[1:])
    cli("restore", target, "--point", before["point"], fail="invalid block")
    block.write_bytes(data)
    require(not target.exists(), "corrupt backup reached destination")

    # A store damaged BEFORE capture should not become trusted just because
    # its bytes were freshly hashed. Change the private copy's WAL CRC.
    wal = source / "voter1/engine/titan.wal"
    data = wal.read_bytes()
    wal.write_bytes(data[:24] + bytes([data[24] ^ 1]) + data[25:])
    points = set((repo / "points").iterdir())
    cli("create", *voters, fail="native recovery rejected voter")
    require(set((repo / "points").iterdir()) == points, "damaged source published")
    return {"binary_sha256": digest(binary), "before": before, "after": after,
            "unchanged_new_bytes": duplicate["new_block_bytes"],
            "payload_bytes_recovered": sum(map(len, payloads)), "recovered_rows": rows,
            "restored_data_sha256": recovered["engine"]["data_sha256"],
            "restored_replicas": 3, "new_commit_after_restore": True,
            "identical_physical_files": len(initial), "negative_controls": rejected}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    with tempfile.TemporaryDirectory(prefix="titan-recovery-drill-") as directory:
        print(json.dumps(drill(parser.parse_args().binary.resolve(strict=True), Path(directory)), indent=2))
