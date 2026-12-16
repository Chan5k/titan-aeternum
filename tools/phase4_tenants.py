"""Local disposable TITAN projects for trusted Linux operators; see docs/phase4-tenants.md."""
from __future__ import annotations

from collections import deque
from contextlib import contextmanager, ExitStack
from dataclasses import dataclass
import json
import math
import os
from pathlib import Path
import re
import secrets
import subprocess
import sys
import tempfile
import threading
import time

_ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(_ROOT / "sdk" / "python"), str(_ROOT / "tools")]
from titan_mtls import Client, Endpoint, Rejected, OutcomeUnknown
from phase2_tls import issue_certs
import phase3_backup as archive

ROLES = ("reader", "writer", "admin")
HOST = "127.0.0.1"


class Busy(Exception):
    """No slot; no request was sent."""


class Offline(Exception):
    """The operator stopped admission; no request was sent."""


class Gate:
    """Bounded local FIFO. Refuse disruption rather than killing an active caller."""

    def __init__(self, limit: int, queue: int):
        if type(limit) is not int or not 1 <= limit <= 64:
            raise ValueError("limit must be an integer in [1,64]")
        if type(queue) is not int or not 0 <= queue <= 256:
            raise ValueError("queue must be an integer in [0,256]")
        self._limit, self._queue = limit, queue
        self._cv = threading.Condition()
        self._waiting = deque()
        self._open = False
        self._active = self._peak = self._admitted = self._busy = 0

    def snapshot(self):
        with self._cv:
            return dict(open=self._open, limit=self._limit, queue_limit=self._queue,
                        waiting=len(self._waiting), active=self._active,
                        high_watermark=self._peak, admitted=self._admitted, busy=self._busy)

    def set_open(self, on: bool):
        with self._cv:
            if self._active or self._waiting:
                raise RuntimeError("wait for local traffic to drain")
            self._open = on

    def drain(self):
        """Close admission, cancel queued work and finish only admitted calls."""
        with self._cv:
            self._open = False
            self._cv.notify_all()
            self._cv.wait_for(lambda: not self._active and not self._waiting)

    @contextmanager
    def permit(self, wait=0):
        if type(wait) not in (int, float) or not 0 <= wait <= 30 or not math.isfinite(wait):
            raise ValueError("admission wait must be in [0,30] seconds")
        deadline = time.monotonic() + wait
        with self._cv:
            if not self._open:
                raise Offline("project is offline")
            if self._waiting or self._active == self._limit:
                if wait == 0 or len(self._waiting) >= self._queue:
                    self._busy += 1
                    raise Busy("project at capacity")
                ticket = object()
                self._waiting.append(ticket)
                try:
                    while True:
                        if not self._open:
                            raise Offline("project is closing")
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            self._busy += 1
                            raise Busy("admission timeout")
                        if self._active < self._limit and self._waiting[0] is ticket:
                            break
                        self._cv.wait(remaining)
                finally:
                    self._waiting.remove(ticket)
                    self._cv.notify_all()
            self._active += 1
            self._admitted += 1
            self._peak = max(self._peak, self._active)
        try:
            yield
        finally:
            with self._cv:
                self._active -= 1
                self._cv.notify_all()


def _slug(name):
    if type(name) is not str or not re.fullmatch(r"[a-z][a-z0-9_-]{0,39}", name):
        raise ValueError("expected lowercase org/project slug, at most 40 characters")
    return name


@dataclass(frozen=True)
class Policy:
    replicas: int = 3
    parallel: int = 2
    waiting: int = 8
    tables: tuple[str, ...] = ("ledger",)

    def __post_init__(self):
        if type(self.replicas) is not int or self.replicas not in (3,):
            raise ValueError("requires exactly three static voters")
        Gate(self.parallel, self.waiting)
        if (type(self.tables) is not tuple or not self.tables
            or not all(type(t) is str and re.fullmatch(r"[a-z][a-z0-9_]{0,39}", t)
                       for t in self.tables)
            or len(set(self.tables)) != len(self.tables)):
            raise ValueError("explicit nonempty, unique SQL table grants required")


def _credentials(path):
    path.mkdir(mode=0o700)
    pins = issue_certs(path)
    for role in (*ROLES, "peer"):
        token = path / (role + ".token")
        fd = os.open(token, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        with os.fdopen(fd, "w", encoding="ascii") as f:
            f.write(secrets.token_hex(32))
    for key in path.glob("*.key"):
        key.chmod(0o600)
    return pins


class Project:
    """One independent static Raft group. Lifecycle belongs to the operator thread."""

    def __init__(self, binary, root, cpu, policy, owner):
        self.binary, self.root, self.cpu, self.policy = binary, root, cpu, policy
        self._owner, self._deleted, self._points = owner, False, set()
        self.ids = tuple(range(1, policy.replicas + 1))
        self.ports, self.children = {}, {}
        self.data = root / "data"
        self.keys = root / "keys-0"
        self.archive = root / "archive"
        self.pins = _credentials(self.keys)
        self._gate = Gate(policy.parallel, policy.waiting)
        self._mu = threading.Lock()
        self._counts = dict(success=0, rejected=0, unknown=0, failure=0)
        self.leader = None

    def _operator(self):
        if self._deleted:
            raise Offline("project no longer exists")
        if self._owner is not threading.current_thread():
            raise RuntimeError("operator thread required")

    def _require_down(self):
        self._operator()
        if self.children:
            raise RuntimeError("stop the project first")

    def rotate(self):
        """Cold replacement, never mutate an existing identity directory."""
        self._require_down()
        path = self.root / ("keys-" + secrets.token_hex(10))
        pins = _credentials(path)
        self.keys, self.pins = path, pins

    def endpoint(self, n):
        return Endpoint(HOST, self.ports[n], HOST, self.pins[str(n)])

    def _client(self, n, role):
        if type(role) is not str or role not in ROLES:
            raise ValueError("unknown role")
        return Client(self.endpoint(n), ca=self.keys / "ca.pem",
                      cert=self.keys / (role + ".pem"), key=self.keys / (role + ".key"),
                      token_file=self.keys / (role + ".token"))

    def _env(self, n):
        def token(role):
            return (self.keys / (role + ".token")).read_text(encoding="ascii")

        grants = json.dumps(self.policy.tables)
        return dict(PATH=os.defpath, TITAN_TOKEN=token("admin"), TITAN_PEER_TOKEN=token("peer"),
                    TITAN_WRITER_TOKEN=token("writer"), TITAN_READER_TOKEN=token("reader"),
                    TITAN_READER_TABLES=grants, TITAN_WRITER_TABLES=grants,
                    TITAN_REQUIRE_TLS="1", TITAN_TLS_CA=str(self.keys / "ca.pem"),
                    TITAN_TLS_CERT=str(self.keys / f"{n}.pem"),
                    TITAN_TLS_KEY=str(self.keys / f"{n}.key"),
                    TITAN_TLS_PEER_PINS=json.dumps({i: self.pins[str(i)] for i in self.ids}),
                    TITAN_TLS_ROLE_PINS=json.dumps({r: self.pins[r] for r in ROLES}))

    def start(self):
        self._require_down()
        self.data.mkdir(mode=0o700, exist_ok=True)
        try:
            with ExitStack() as stack:
                bound = archive.reserve(stack, self.ids)
                self.ports = {i: sock.getsockname()[1] for i, sock in bound.items()}
                peers = ",".join(f"{i}={HOST}:{port}" for i, port in self.ports.items())
                for i in self.ids:
                    with (self.root / f"{i}.log").open("ab") as log:
                        bound[i].close()
                        self.children[i] = subprocess.Popen(
                            ["taskset", "-c", str(self.cpu), self.binary, "--id", str(i),
                             "--data", self.data / f"voter{i}", "--peers", peers],
                            cwd=self.root, env=self._env(i), stdin=subprocess.DEVNULL,
                            stdout=log, stderr=subprocess.STDOUT)
            state = self.converge()
            self._gate.set_open(True)
            return state
        except BaseException:
            self.stop()
            raise

    def converge(self, timeout=16):
        self._operator()
        until = time.monotonic() + timeout
        while time.monotonic() < until:
            if set(self.children) != set(self.ids) or any(
                    p.poll() is not None for p in self.children.values()):
                raise RuntimeError("incomplete or exited voter set")
            try:
                rows = {i: self._client(i, "admin").status()["result"] for i in self.ids}
            except ConnectionRefusedError:
                time.sleep(.04)
                continue
            if not all(s["id"] == i and s["security"]["transport"] == "mutual_tls"
                       and s["security"]["peer_pinning"] for i, s in rows.items()):
                raise RuntimeError("unexpected voter identity or transport")
            leaders = [i for i, s in rows.items() if s["role"] == "leader"]
            hashes = {s["engine"]["data_sha256"] for s in rows.values()}
            indexes = {s[k] for s in rows.values()
                       for k in ("commit_index", "last_log_index", "applied_index")}
            if (len(leaders) == len(indexes) == len(hashes) == 1 and 0 not in indexes
                and all(s["leader_id"] == leaders[0] for s in rows.values())):
                self.leader = leaders[0]
                return dict(leader=self.leader, voters=len(rows), index=indexes.pop(),
                            data_sha256=hashes.pop())
            time.sleep(.05)
        raise TimeoutError("replicas did not converge")

    def stop(self):
        self._operator()
        self._gate.set_open(False)
        for process in self.children.values():
            if process.poll() is None:
                process.kill()
        for i, process in list(self.children.items()):
            process.wait(timeout=10)
            del self.children[i]
        self.leader = None

    def backup(self):
        self._require_down()
        capture = archive.create(self.archive, {i: self.data / f"voter{i}" for i in self.ids},
                                 self.binary)
        self._points.add(capture["point"])
        return capture

    def _submit(self, kind, role, statement, params, wait, **options):
        with self._gate.permit(wait):
            outcome = "failure"
            try:
                client = self._client(self.leader, role)
                result = getattr(client, kind)(statement, params, **options)
                outcome = "success"
                return result
            except Rejected:
                outcome = "rejected"
                raise
            except OutcomeUnknown:
                outcome = "unknown"
                raise
            finally:
                with self._mu:
                    self._counts[outcome] += 1

    def query(self, statement, params=(), *, role="reader", wait=0):
        return self._submit("query", role, statement, params, wait)

    def sql(self, statement, params=(), *, request_id, role="writer", wait=0, tx=None):
        return self._submit("sql", role, statement, params, wait, request_id=request_id, tx=tx)

    def usage(self):
        """Advisory point-in-time measurements, not hard storage or memory quotas."""
        self._operator()
        procs = []
        for n, child in self.children.items():
            if child.poll() is not None:
                raise RuntimeError("voter exited before accounting")
            proc = Path("/proc") / str(child.pid)
            fields = (proc / "stat").read_text().rsplit(")", 1)[1].split()  # starts at field 3
            tasks = [int(p.name) for p in (proc / "task").iterdir()]
            if not tasks or any(os.sched_getaffinity(t) != {self.cpu} for t in tasks):
                raise RuntimeError("invalid project CPU affinity")
            procs.append(dict(id=n, pid=child.pid, threads=len(tasks),
                              rss_bytes=int(fields[21]) * os.sysconf("SC_PAGE_SIZE"),
                              cpu_ticks=int(fields[11]) + int(fields[12])))
        size = sum(p.stat().st_size for p in self.data.rglob("*") if p.is_file())
        with self._mu:
            counters = self._counts.copy()
        return dict(cpu=self.cpu, ticks_per_second=os.sysconf("SC_CLK_TCK"), voters=procs,
                    data_bytes=size, admission=self._gate.snapshot(), local_calls=counters)


class Lab:
    """Single-operator local API. All projects are deleted on normal context exit."""

    def __init__(self, binary: Path):
        self.binary = binary.resolve(strict=True)
        self._owner = threading.current_thread()
        self._cpus = sorted(os.sched_getaffinity(0))
        self._scope = None
        self.projects = {}
        self._directories = {}

    def __enter__(self):
        if self._scope or self.projects:
            raise RuntimeError("use a new lab")
        self._scope = tempfile.TemporaryDirectory(prefix="titan-tenants-", dir=Path.home())
        return self

    def _operator(self):
        if self._owner is not threading.current_thread() or self._scope is None:
            raise RuntimeError("active lab operator required")

    def provision(self, org, name, policy=Policy(), *, source=None, point=None):
        self._operator()
        if type(policy) is not Policy:
            raise ValueError("project Policy required")
        key = _slug(org), _slug(name)
        if key in self.projects:
            raise ValueError("project exists")
        if len(self.projects) >= len(self._cpus):
            raise RuntimeError("no unassigned logical CPU in this lab")
        if (source is None) != (point is None):
            raise ValueError("restore requires both source project and backup point")
        if source is not None:
            if (org, _slug(source)) not in self.projects:
                raise ValueError("restore source must belong to this organization")
            origin = self.projects[org, source]
            if policy != origin.policy:
                raise ValueError("restored copy must preserve project policy")
            if type(point) is not str or point not in origin._points:
                raise ValueError("no such backup in this project")
        base = Path(self._scope.name) / org
        base.mkdir(mode=0o700, exist_ok=True)
        assigned = {project.cpu for project in self.projects.values()}
        cpu = next(c for c in self._cpus if c not in assigned)
        stage = tempfile.TemporaryDirectory(prefix=name + "-", dir=base)
        try:
            group = Project(self.binary, Path(stage.name), cpu, policy, self._owner)
            if source is not None:
                archive.recover(origin.archive, self.binary, point=point, destination=group.data)
        except BaseException:
            stage.cleanup()
            raise
        self.projects[key], self._directories[key] = group, stage
        return group

    def delete(self, org, name, *, confirm):
        """Dispose only a stopped temporary project created by this lab, including its archive."""
        self._operator()
        key = _slug(org), _slug(name)
        if confirm != f"{org}/{name}":
            raise ValueError("confirm with the exact org/project name")
        project = self.projects[key]
        project._require_down()
        self._directories[key].cleanup()
        project._deleted = True
        del self.projects[key], self._directories[key]

    def __exit__(self, *exc):
        self._operator()
        with ExitStack() as closing:
            for project in self.projects.values():
                closing.callback(project.stop)
                closing.callback(project._gate.drain)
        for org, name in list(self.projects):
            self.delete(org, name, confirm=f"{org}/{name}")
        self._scope.cleanup()
        self._scope = None
