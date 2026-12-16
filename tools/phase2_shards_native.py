"""Start a private POSIX nine-process lab using the real compiled TITAN binary."""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import secrets
import signal
import socket
import subprocess
import sys
import tempfile
import uuid

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "tools" / "phase2_shards.py"
TEST = ROOT / "tests" / "phase2_shards_live.py"
GROUPS = ("catalog", "east", "west")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=ROOT / "target/release/titan")
    parser.add_argument("--base", type=int, default=19600)
    parser.add_argument("--seed", type=int, default=34177)
    parser.add_argument("--transfers", type=int, default=32)
    parser.add_argument("--interactive", action="store_true")
    args = parser.parse_args()
    if not 1024 <= args.base <= 65502 or not 1 <= args.transfers <= 2000:
        parser.error("base must be 1024..65502; transfers 1..2000")
    binary = args.binary.resolve(strict=True)
    identity = "sha256:" + hashlib.sha256(binary.read_bytes()).hexdigest()
    project = "titan-p2-shards-" + uuid.uuid4().hex[:16]
    print(json.dumps({"project": project, "binary": identity, "python": sys.version,
                      "base": args.base, "start_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
                      "sha256": {p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                                 for p in (SCRIPT, TEST, Path(__file__))}}),
          flush=True, file=sys.stderr if args.interactive else sys.stdout)
    with tempfile.TemporaryDirectory(prefix=project) as tmp:
        folder = Path(tmp)
        # Pin the executable for every restart even if cargo rebuilds the caller's target.
        exe = folder / "titan"
        exe.write_bytes(binary.read_bytes())
        exe.chmod(0o700)
        if identity != "sha256:" + hashlib.sha256(exe.read_bytes()).hexdigest():
            raise RuntimeError("binary changed while starting")
        env = {"PATH": os.environ["PATH"], "P2_NATIVE_BASE": str(args.base), "P2_GATE": tmp,
               "PYTHONPATH": str(ROOT / "tools"), "PYTHONDONTWRITEBYTECODE": "1"}
        configs = {}
        for group, name in enumerate(GROUPS, 1):
            token = secrets.token_hex(32)
            peer = secrets.token_hex(32)
            env["SQL_" + name.upper()] = token
            for i in range(1, 4):
                service = f"{name}{i}"
                peers = ",".join(f"{n}=127.0.0.1:{args.base + group*10 + n}" for n in range(1, 4))
                params = [str(exe), "--id", str(i), "--peers", peers, "--data", str(folder/service)]
                configs[service] = (params, {"TITAN_TOKEN": token, "TITAN_PEER_TOKEN": peer,
                                             "TOKIO_WORKER_THREADS": "2"})
                # No service discovery: test the exact requested bind addresses only.
                with socket.socket() as guard:
                    guard.bind(("127.0.0.1", args.base + group*10 + i))
        running = {}

        def start(names):
            for name in names:
                if name in running:
                    raise RuntimeError(f"duplicate launch {name}")
                params, keys = configs[name]
                with (folder / f"{name}.log").open("ab") as log:
                    running[name] = subprocess.Popen(params, cwd=folder, env=keys,
                        stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT)

        def stop(strict=True):
            for proc in running.values():
                if proc.poll() is None:
                    proc.kill()
            exits = {name: proc.wait(timeout=15) for name, proc in running.items()}
            if strict and (len(exits) != 9 or set(exits.values()) != {-signal.SIGKILL}):
                raise RuntimeError(f"Expected nine confirmed SIGKILL exits, got {exits}")
            running.clear()

        def run(*cmd, **kw):
            subprocess.run([sys.executable, "-B", str(TEST), *cmd], check=True, env=env, **kw)

        sizes = str(args.seed), str(args.transfers)
        try:
            start(configs)
            if args.interactive:
                run("bootstrap", stdout=sys.stderr)
                subprocess.run([sys.executable, "-B", str(SCRIPT)], check=True, env=env)
                return
            run("initial", *sizes)
            stop()
            unavailable = {"west2", "west3"}
            start(sorted(set(configs) - unavailable))
            run("unavailable")
            start(sorted(unavailable))
            run("recovery", *sizes)
            stop()
            start(configs)
            run("restart", *sizes)
            stop()
        except BaseException:
            for name, proc in running.items():
                if proc.poll() not in (None, -signal.SIGKILL):
                    # Never print tokens even if an untrusted binary logged one.
                    msg = (folder / f"{name}.log").read_text(errors="replace")[-1024:]
                    for token in configs[name][1].values():
                        if len(token) > 16:
                            msg = msg.replace(token, "[redacted]")
                    print(name, msg, file=sys.stderr)
            raise
        finally:
            stop(strict=False)


if __name__ == "__main__":
    main()
