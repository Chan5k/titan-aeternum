"""Supervise five TITAN-only WSL nodes on isolated loopback ports."""
from __future__ import annotations

import argparse
from dataclasses import dataclass
import contextlib
import fcntl
from hashlib import file_digest
import json
import os
from pathlib import Path
import re
import signal
import socket
import subprocess
import time

ROOT = Path(__file__).resolve().parents[1]
LOCAL = ROOT / ".titan-local"
STATE = Path.home() / ".local/share/titan-phase3"
PORTS = {node: 9530 + node for node in range(1, 6)}
STOP = LOCAL / "stop-wsl"
READY = LOCAL / "wsl-ready.json"


def request_stop(_sig, _frame):
    raise KeyboardInterrupt


def validate_tokens():
    env = {k: v for k, v in os.environ.items() if not k.startswith("TITAN_")}
    for line in (ROOT / ".env").read_text(encoding="utf-8").splitlines():
        key, sep, value = line.partition("=")
        if key in {"TITAN_TOKEN", "TITAN_PEER_TOKEN"} and sep:
            if key in env or not re.fullmatch(r"[a-zA-Z0-9_-]{32,100}", value):
                raise ValueError(f"Malformed local configuration: {key}")
            env[key] = value
    if not all(key in env for key in ("TITAN_TOKEN", "TITAN_PEER_TOKEN")):
        raise ValueError("Missing credentials. Run tools/configure.py first.")
    if env["TITAN_TOKEN"] == env["TITAN_PEER_TOKEN"]:
        raise ValueError("Client and peer credentials must be distinct.")
    return env


def bound_node(node, token):
    try:
        with socket.create_connection(("127.0.0.1", PORTS[node]), 0.3) as sock:
            sock.settimeout(0.35)
            sock.sendall(json.dumps({"type": "status", "token": token}).encode() + b"\n")
            response = json.loads(sock.makefile("rb").readline(65536))
            if response.get("ok") and response.get("result", {}).get("id") == node:
                return response["result"]
    except (OSError, ValueError):
        return None


@dataclass
class RestartBudget:
    """Only retry an exited child; do not touch data or the voter set."""
    streak: int = 0
    due: float | None = None
    blocked_reported: bool = False

    def observe(self, running: bool, now: float, started: float) -> str:
        if running:
            if now - started >= 60:
                self.streak = 0
            return "idle"
        if self.streak >= 3:
            if not self.blocked_reported:
                self.blocked_reported = True
                return "blocked"
            return "idle"
        if self.due is None:
            self.due = now + min(8, 2 ** (self.streak + 1))
        if now < self.due:
            return "waiting"
        self.streak += 1
        self.due = None
        return "restart"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    with binary.open("rb") as binary_file:
        binary_sha256 = file_digest(binary_file, "sha256").hexdigest()
    env = validate_tokens()
    os.umask(0o077)
    STATE.mkdir(parents=True, exist_ok=True)
    LOCAL.mkdir(exist_ok=True)
    peers = ",".join(f"{node}=127.0.0.1:{port}" for node, port in PORTS.items())
    signal.signal(signal.SIGTERM, request_stop)
    with (STATE / "supervisor.lock").open("a") as fence, contextlib.ExitStack() as stack:
        try:
            fcntl.flock(fence.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise SystemExit("A Phase III WSL supervisor already owns this cluster.")
        READY.unlink(missing_ok=True)
        STOP.unlink(missing_ok=True)
        for port in PORTS.values():
            with socket.socket() as sock:
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                sock.bind(("127.0.0.1", port))
        processes = {}
        logs = {}
        started = {}
        budgets = {node: RestartBudget() for node in PORTS}

        def spawn(node, port):
            target = STATE / f"node{node}"
            target.mkdir(exist_ok=True)
            if node not in logs:
                logs[node] = stack.enter_context((target / "node.log").open("ab"))
            processes[node] = subprocess.Popen(
                [str(binary), "--id", str(node), "--bind", f"127.0.0.1:{port}",
                 "--peers", peers, "--data", str(target)],
                env=env, stdin=subprocess.DEVNULL, stdout=logs[node], stderr=logs[node],
            )
            started[node] = time.monotonic()

        try:
            for node, port in PORTS.items():
                spawn(node, port)
            deadline = time.monotonic() + 30
            while not STOP.exists():
                for node,p in list(processes.items()):
                    decision = budgets[node].observe(p.poll() is None, time.monotonic(), started[node])
                    if decision == "restart":
                        print(f"Restarting exited voter {node} (attempt {budgets[node].streak}/3).", flush=True)
                        spawn(node, PORTS[node])
                    elif decision == "blocked":
                        print(f"Voter {node} is offline after three failed restarts; healthy voters left running.", flush=True)
                if not READY.exists():
                    states = [bound_node(n, env["TITAN_TOKEN"]) for n in PORTS]
                    if all(states) and sum(s.get("role") == "leader" for s in states if s) == 1:
                        stage = READY.with_suffix(".tmp")
                        stage.write_text(json.dumps({"pid": os.getpid(), "binary_sha256": binary_sha256, "ports": PORTS}) + "\n")
                        stage.replace(READY)
                        print("Five TITAN Phase III nodes are accepting local requests.", flush=True)
                    elif time.monotonic() > deadline:
                        raise TimeoutError("Five healthy nodes and one elected leader were not observed.")
                time.sleep(0.3)
        except KeyboardInterrupt:
            pass
        finally:
            process_list = list(processes.values())
            for p in process_list:
                if p.poll() is None:
                    with contextlib.suppress(ProcessLookupError):
                        p.terminate()
            for p in process_list:
                try:
                    p.wait(timeout=4)
                except subprocess.TimeoutExpired:
                    p.kill()
                    p.wait()
            READY.unlink(missing_ok=True)
            STOP.unlink(missing_ok=True)


if __name__ == "__main__":
    raise SystemExit("Never use the historical supervisor from Phase IV; use tools/phase4_wsl.py.")
