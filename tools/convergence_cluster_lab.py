#!/usr/bin/env python3
"""Run a bounded TITAN lab smoke test; the default emits a plan without side effects."""

from __future__ import annotations

import argparse
from contextlib import ExitStack
from dataclasses import dataclass
import errno
import hashlib
import hmac
import json
import os
from pathlib import Path
import re
import secrets
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import time

sys.dont_write_bytecode = True

from convergence_cluster_plan import PlanError, make_plan, read_manifest

HOST = "127.0.0.1"
TABLE = "convergence_lab_smoke"
VALUE = "titan-local-smoke"
MAX_REPLY = 512 * 1024
MAX_LOG_SCAN = 128 * 1024
SHA = re.compile(r"[0-9a-f]{64}")
CREDENTIALS = ("TITAN_TOKEN", "TITAN_PEER_TOKEN", "TITAN_READER_TOKEN", "TITAN_WRITER_TOKEN")


_CANCELLED = False


def signal_interruption(signum, frame):
    # Defer cancellation to a safe point. Do not lose an owned Popen handle
    # because a signal interrupted its creation or interrupt the reap loop.
    global _CANCELLED
    _CANCELLED = True


def check_cancelled():
    if _CANCELLED:
        raise KeyboardInterrupt


class LabError(ValueError):
    """Fixed diagnostic strings only; do not print native replies or environment data."""


def checked_path(path: Path) -> Path:
    path = path.absolute()
    if ".." in path.parts:
        raise LabError("path traversal is not allowed")
    for p in (path, *path.parents):
        info = p.lstat()
        if stat.S_ISLNK(info.st_mode):
            raise LabError("symlink paths are not allowed")
    return path


def private_parent(path: Path) -> Path:
    path = checked_path(path)
    info = path.stat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o700:
        raise LabError("work parent must be an existing private directory owned by this user (0700)")
    return path


def new_fixture(parent: Path) -> Path:
    fixture = Path(tempfile.mkdtemp(prefix="convergence-lab-", dir=parent))
    info = fixture.stat()
    if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o700:
        raise LabError("scratch filesystem did not create an owner-only fixture (0700)")
    return fixture


def fingerprint(info):
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


@dataclass(frozen=True)
class NativeBinary:
    path: Path
    digest: str
    fingerprint: tuple

    @classmethod
    def verify(cls, file: Path, expected: str) -> NativeBinary:
        if not SHA.fullmatch(expected):
            raise LabError("expected SHA-256 must be 64 lowercase hex characters")
        path = checked_path(file)
        info = path.stat()
        if not stat.S_ISREG(info.st_mode) or path.name != "titan" or not os.access(path, os.X_OK):
            raise LabError("provide a trusted executable file named titan")
        digest = hashlib.sha256()
        with path.open("rb") as stream:
            if stream.read(4) != b"\x7fELF":
                raise LabError("execution requires the native Linux TITAN ELF binary")
            stream.seek(0)
            for block in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(block)
            if fingerprint(os.fstat(stream.fileno())) != fingerprint(info):
                raise LabError("binary changed during verification")
        if not hmac.compare_digest(digest.hexdigest(), expected):
            raise LabError("binary SHA-256 does not match the supplied trusted digest")
        return cls(path, expected, fingerprint(info))

    def assert_unchanged(self):
        if fingerprint(self.path.lstat()) != self.fingerprint:
            raise LabError("binary changed after verification")


def clean_lab_env() -> dict:
    tokens = set()
    while len(tokens) < len(CREDENTIALS):
        tokens.add(secrets.token_hex(32))
    # No inherited flags or sensitive variables, even ones not prefixed TITAN_.
    env = dict(zip(CREDENTIALS, sorted(tokens)))
    grants = json.dumps([TABLE], separators=(",", ":"))
    env.update(TITAN_READER_TABLES=grants, TITAN_WRITER_TABLES=grants)
    return env


def topology(plan: dict) -> dict[int, int]:
    return {entry["id"]: int(entry["listen"].split(":")[1]) for entry in plan["voters"]}


def socket_reservations(ports: dict[int, int], stack: ExitStack) -> dict:
    out = {}
    for voter, port in ports.items():
        sock = stack.enter_context(socket.socket(socket.AF_INET, socket.SOCK_STREAM))
        # Reserve by binding only: this must not start a TCP service.
        # REUSEADDR permits immediate cold reopen after our own TIME_WAIT on Linux.
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            sock.bind((HOST, port))
        except OSError:
            raise LabError(f"loopback port for voter {voter} is already in use or unavailable") from None
        out[voter] = sock
    return out


def bounded_json_reply(conn, deadline):
    raw = bytearray()
    while len(raw) <= MAX_REPLY:
        check_cancelled()
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError
        conn.settimeout(min(remaining, 1.0))
        data = conn.recv(min(4096, MAX_REPLY + 1 - len(raw)))
        if not data:
            break
        raw.extend(data)
        if b"\n" in data:
            line, trailing = bytes(raw).split(b"\n", 1)
            if not line or trailing or len(line) > MAX_REPLY:
                break
            def reject_constant(_):
                raise ValueError
            try:
                result = json.loads(line.decode("utf-8"), parse_constant=reject_constant)
            except (UnicodeError, ValueError, RecursionError):
                break
            if type(result) is dict:
                return result
            break
    raise LabError("native response did not contain one bounded NDJSON object")


def canonical_status(res: dict, voter: int, ports: dict[int, int]) -> dict:
    expected_peers = {pid: f"{HOST}:{port}" for pid, port in ports.items() if pid != voter}
    peers = res.get("peers")
    actual_peers = {}
    if type(peers) is list:
        for peer in peers:
            if (type(peer) is not dict or type(peer.get("id")) is not int
                    or type(peer.get("addr")) is not str or peer["id"] in actual_peers):
                raise LabError("native status peer records are invalid")
            actual_peers[peer["id"]] = peer["addr"]
    security = res.get("security")
    engine = res.get("engine")
    sha = engine.get("data_sha256") if type(engine) is dict else None
    if (type(res.get("id")) is not int or res["id"] != voter or type(peers) is not list
            or actual_peers != expected_peers or type(security) is not dict
            or security.get("transport") != "plaintext"
            or any(security.get(flag) is not True for flag in (
                "reader", "writer", "reader_table_scope", "writer_table_scope"))
            or res.get("role") not in ("follower", "candidate", "leader")
            or type(sha) is not str or not SHA.fullmatch(sha)):
        raise LabError("native status does not match requested voter, topology or lab policy")
    for field in ("term", "commit_index", "last_log_index", "applied_index"):
        if type(res.get(field)) is not int or res[field] < 0:
            raise LabError("native status has invalid consensus progress")
    if res.get("leader_id") is not None and (type(res["leader_id"]) is not int or res["leader_id"] not in ports):
        raise LabError("native status reported a leader outside the lab topology")
    return {"id": voter, "role": res["role"], "leader_id": res.get("leader_id"),
            "term": res["term"], "commit_index": res["commit_index"],
            "applied_index": res["applied_index"], "last_log_index": res["last_log_index"],
            "engine_data_sha256": sha}


def aligned(statuses: list[dict], required_index: int):
    leaders = [item for item in statuses if item["role"] == "leader"]
    if len(leaders) != 1:
        return None
    lead = leaders[0]
    index = lead["commit_index"]
    if index < required_index or any(
        item["role"] not in ("leader", "follower")
        or item["leader_id"] != lead["id"]
        or item["term"] != lead["term"]
        or item["engine_data_sha256"] != lead["engine_data_sha256"]
        or any(item[key] != index for key in ("commit_index", "applied_index", "last_log_index"))
        for item in statuses
    ):
        return None
    return {"leader": lead["id"], "term": lead["term"], "aligned_index": index, "status": statuses}


def bound_log(file: Path, voter: int, port: int) -> bool:
    with file.open("rb") as stream:
        raw = stream.read(MAX_LOG_SCAN + 1)
    target = f"Node {voter} listening at {HOST}:{port}"
    for line in raw.split(b"\n")[:-1]:
        try:
            record = json.loads(line)
        except (UnicodeError, ValueError, RecursionError):
            continue
        if (type(record) is dict and record.get("kind") == "listen"
                and type(record.get("node")) is int and record["node"] == voter
                and record.get("detail") == target):
            return True
    if len(raw) > MAX_LOG_SCAN:
        raise LabError(f"native voter {voter} did not produce bounded listener evidence")
    return False


class Cluster:
    def __init__(self, binary: NativeBinary, fixture: Path, ports: dict[int, int], timeout: int):
        self.binary, self.fixture, self.ports, self.timeout = binary, fixture, ports, timeout
        self.children = {}
        self.logs = {}
        self.bound = set()
        self.env = {}

    def live(self, voter: int):
        if voter not in self.children or self.children[voter].poll() is not None:
            raise LabError(f"owned native voter {voter} is not running")

    def start(self, generation: str):
        check_cancelled()
        if self.children or self.bound:
            raise LabError("cannot start lab before the prior owned children have exited")
        self.env = clean_lab_env()
        peer_arg = ",".join(f"{n}={HOST}:{port}" for n, port in self.ports.items())
        with ExitStack() as stack:
            held = socket_reservations(self.ports, stack)
            for voter, port in self.ports.items():
                check_cancelled()
                self.binary.assert_unchanged()
                data = self.fixture / f"voter-{voter}"
                if generation == "initial":
                    data.mkdir(mode=0o700)
                elif not data.is_dir() or data.is_symlink():
                    raise LabError("cannot reopen a missing or substituted voter directory")
                log = self.fixture / f"{generation}-voter-{voter}.log"
                with log.open("xb") as output:
                    self.logs[voter] = log
                    held[voter].close()
                    self.children[voter] = subprocess.Popen(
                        [str(self.binary.path), "--id", str(voter), "--peers", peer_arg,
                         "--bind", f"{HOST}:{port}", "--data", str(data)],
                        stdin=subprocess.DEVNULL, stdout=output, stderr=output,
                        env=self.env, cwd=self.fixture, start_new_session=True,
                    )
        deadline = time.monotonic() + self.timeout
        while time.monotonic() < deadline:
            check_cancelled()
            for voter, port in self.ports.items():
                self.live(voter)
                if voter not in self.bound and bound_log(self.logs[voter], voter, port):
                    self.bound.add(voter)
            if self.bound == self.ports.keys():
                return
            time.sleep(0.035)
        raise LabError("deadline waiting for owned native listeners")

    def request(self, voter: int, role: str, kind: str, *, deadline=None, **fields):
        check_cancelled()
        self.live(voter)
        if voter not in self.bound:
            raise LabError("refusing to contact a listener without owned bind evidence")
        p = self.ports[voter]
        packet = json.dumps({"type": kind, "token": self.env[role], **fields},
                            separators=(",", ":")).encode("utf-8") + b"\n"
        deadline = deadline if deadline is not None else time.monotonic() + min(self.timeout, 8)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as conn:
            conn.settimeout(min(remaining, 1.0))
            conn.connect((HOST, p))   # A numeric IPv4 address, never DNS or redirect.
            self.live(voter)
            conn.sendall(packet)
            result = bounded_json_reply(conn, deadline)
        self.live(voter)
        if result.get("ok") is not True:
            raise LabError(f"native {kind} request failed for owned voter {voter}; no retry or redirect followed")
        return result

    def wait_aligned(self, required_index: int):
        deadline = time.monotonic() + self.timeout
        while time.monotonic() < deadline:
            try:
                statuses = []
                for voter in self.ports:
                    reply = self.request(voter, "TITAN_TOKEN", "status", deadline=deadline)
                    status = reply.get("result")
                    if type(status) is not dict:
                        raise LabError("native status result is missing")
                    statuses.append(canonical_status(status, voter, self.ports))
                result = aligned(statuses, required_index)
                if result is not None:
                    return result
            except OSError as error:
                if not isinstance(error, TimeoutError) and error.errno not in (
                    errno.ECONNREFUSED, errno.ECONNRESET, errno.ECONNABORTED, errno.EPIPE
                ):
                    raise
            time.sleep(0.05)
        raise LabError("deadline waiting for unanimous native leader, index and digest agreement")

    def stop(self):
        # Retain exact Popen handles, never signal a scanned PID/process name.
        failed = set()
        for voter, child in self.children.items():
            try:
                if child.poll() is None:
                    child.terminate()
            except ProcessLookupError:
                pass
            except OSError:
                failed.add(voter)
        deadline = time.monotonic() + 4
        for voter, child in list(self.children.items()):
            try:
                try:
                    child.wait(timeout=max(0, deadline - time.monotonic()))
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait(timeout=2)
                del self.children[voter]
                failed.discard(voter)
            except (OSError, subprocess.TimeoutExpired):
                failed.add(voter)
        self.bound.clear()
        self.logs.clear()
        self.env.clear()
        if failed:
            raise LabError("unable to confirm all owned native voters exited")

    def read_row(self, leader: int, at_least: int) -> dict:
        row = self.request(leader, "TITAN_READER_TOKEN", "query",
                           sql=f"SELECT id, marker FROM {TABLE} WHERE id = ?", params=[1])
        result, index = row.get("result"), row.get("index")
        rows = result.get("rows") if type(result) is dict else None
        if (row.get("read_path") != "quorum" or type(index) is not int or index < at_least
                or type(rows) is not list or len(rows) != 1 or type(rows[0]) is not list
                or rows[0] != [1, VALUE] or type(rows[0][0]) is not int):
            raise LabError("scoped quorum read did not return the exact synthetic row")
        return {"index": index, "read_path": "quorum", "exact_fixture_match": True}


def receipt_index(reply: dict, previous: int):
    index = reply.get("index")
    if type(index) is not int or index <= previous:
        raise LabError("native mutation response lacked a newer consensus index")
    return index


def conduct(cluster: Cluster, reopen: bool) -> dict:
    restarted = None
    try:
        cluster.start("initial")
        ready = cluster.wait_aligned(1)
        created = cluster.request(
            ready["leader"], "TITAN_TOKEN", "sql",
            sql=f"CREATE TABLE {TABLE} (id INTEGER PRIMARY KEY, marker TEXT NOT NULL)",
            request_id=secrets.token_hex(16),
        )
        created_at = receipt_index(created, ready["aligned_index"])
        writable = cluster.wait_aligned(created_at)
        changed = cluster.request(
            writable["leader"], "TITAN_WRITER_TOKEN", "sql",
            sql=f"INSERT INTO {TABLE} VALUES (?, ?)", params=[1, VALUE],
            request_id=secrets.token_hex(16),
        )
        write_at = receipt_index(changed, created_at)
        applied = cluster.wait_aligned(write_at)
        read = cluster.read_row(applied["leader"], write_at)
    finally:
        cluster.stop()
    if reopen:
        try:
            cluster.start("reopen")
            rebuilt = cluster.wait_aligned(write_at)
            restarted = {"consensus": rebuilt, "read": cluster.read_row(rebuilt["leader"], write_at)}
        finally:
            cluster.stop()
    check_cancelled()
    return {"initial": ready, "create_index": created_at, "insert_index": write_at,
            "after_insert": applied, "read": read, "reopen": restarted}


def main(argv=None):
    global _CANCELLED
    _CANCELLED = False
    cli = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    cli.add_argument("manifest", type=Path)
    cli.add_argument("--execute-lab", action="store_true", help="explicitly start and stop a fresh synthetic lab")
    cli.add_argument("--binary", type=Path, help="trusted native Linux TITAN executable")
    cli.add_argument("--expected-sha256", help="digest obtained independently from the trusted build")
    cli.add_argument("--work-parent", type=Path, help="private existing scratch directory (0700)")
    cli.add_argument("--timeout-seconds", type=int, default=None, help="per-stage deadline, from 2 to 60 (default 15)")
    cli.add_argument("--reopen", action="store_true", help="stop all children and prove the same synthetic row after cold reopen")
    args = cli.parse_args(argv)
    fixture = None
    try:
        plan = make_plan(read_manifest(args.manifest))
        if not args.execute_lab:
            if any(v is not None for v in (args.binary, args.expected_sha256, args.work_parent,
                                            args.timeout_seconds)) or args.reopen:
                raise LabError("execution options require --execute-lab")
            print(json.dumps(plan, sort_keys=True, indent=2))
            return 0
        if not sys.platform.startswith("linux") or os.geteuid() == 0:
            raise LabError("execute mode requires Linux or WSL as an ordinary non-root user")
        if not args.binary or not args.expected_sha256 or not args.work_parent:
            raise LabError("execution requires --binary, --expected-sha256 and --work-parent")
        timeout = 15 if args.timeout_seconds is None else args.timeout_seconds
        if not 2 <= timeout <= 60:
            raise LabError("timeout must be between 2 and 60 seconds")
        binary = NativeBinary.verify(args.binary, args.expected_sha256)
        parent = private_parent(args.work_parent)
        fixture = new_fixture(parent)
        handlers = {sig: signal.signal(sig, signal_interruption)
                    for sig in (signal.SIGINT, signal.SIGTERM)}
        try:
            result = conduct(Cluster(binary, fixture, topology(plan), timeout), args.reopen)
            check_cancelled()
        finally:
            for sig, prior in handlers.items():
                signal.signal(sig, prior)
    except (OSError, PlanError, LabError, KeyboardInterrupt) as error:
        if isinstance(error, KeyboardInterrupt):
            message, code = "lab interrupted", 130
        elif isinstance(error, (PlanError, LabError)):
            message, code = str(error), 2
        else:
            message, code = "local filesystem, child launch or transport error", 2
        print(f"lab refused: {message}", file=sys.stderr)
        if fixture is not None:
            print("Private synthetic fixture retained for local diagnostics.", file=sys.stderr)
        return code
    print(json.dumps({"state": "verified_lab_smoke_and_stopped", "profile": plan["profile"],
                      "quorum": plan["quorum"], "voters": [
                          {"id": v["id"], "listen": v["listen"], "fixture_subdir": f"voter-{v['id']}"}
                          for v in plan["voters"]],
                      "binary_sha256": binary.digest, "fixture": str(fixture), "evidence": result,
                      "scope": "local fixed-membership synthetic lab; not a production cluster or migration"},
                     sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
