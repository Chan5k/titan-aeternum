#!/usr/bin/env python3
"""Tiny private one-voter status schema check; never executes a workload."""
import argparse
from hashlib import sha256
import json, os, secrets, socket, subprocess, tempfile, time
from pathlib import Path

from flight_capture import sanitize_flight


def status(binary, diagnostic):
    with tempfile.TemporaryDirectory(prefix="schema-smoke-") as root:
        with socket.socket() as reserve:
            reserve.bind(("127.0.0.1", 0))
            port = reserve.getsockname()[1]
        admin = secrets.token_hex(16)
        env = {k: os.environ[k] for k in ("PATH", "LANG", "LC_ALL") if k in os.environ}
        env.update(TITAN_TOKEN=admin, TITAN_PEER_TOKEN=secrets.token_hex(16))
        proc = subprocess.Popen([str(binary), "--id", "1", "--peers", f"1=127.0.0.1:{port}",
                                 "--data", str(Path(root) / "voter-1")], env=env,
                                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                stderr=subprocess.DEVNULL)
        try:
            deadline = time.monotonic() + 6
            while time.monotonic() < deadline:
                if proc.poll() is not None:
                    raise RuntimeError(f"owned fixture exited code {proc.returncode}")
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=.25) as conn:
                        conn.sendall((json.dumps({"type":"status", "token":admin}) + "\n").encode())
                        with conn.makefile("rb") as source:
                            line = source.readline(512 * 1024)
                    msg = json.loads(line)
                    data = msg["result"] if msg["ok"] is True else {}
                except (OSError, ValueError):
                    time.sleep(.025)
                    continue
                if data.get("role") != "leader" or (diagnostic and data.get("term", 0) < 1):
                    time.sleep(.025)
                    continue
                expected = "blackout_diagnostics" in data
                if expected != diagnostic:
                    raise AssertionError("diagnostic key exposure differs from build flag")
                record_kinds = []
                if diagnostic:
                    validated = sanitize_flight(data["blackout_diagnostics"], 1, (1,))
                    record_kinds = [rec["kind"] for rec in validated["records"]]
                    if "election_timeout" not in record_kinds:
                        raise AssertionError("native one-voter campaign event missing")
                return dict(binary_sha256=sha256(binary.read_bytes()).hexdigest(),
                            diagnostic_exposed=expected, observed_role=data["role"],
                            native_record_kinds=record_kinds)
            raise TimeoutError("owned fixture did not produce a leader status in time")
        finally:
            if proc.poll() is None:
                proc.terminate()
            try:
                proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=3)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--default", type=Path, required=True)
    cli.add_argument("--flight", type=Path, required=True)
    a = cli.parse_args()
    print(json.dumps(dict(default=status(a.default.resolve(strict=True), False),
                          instrumented=status(a.flight.resolve(strict=True), True))))

