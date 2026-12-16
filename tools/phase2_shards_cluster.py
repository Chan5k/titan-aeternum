"""Launch a fresh, disposable 3x3 TITAN cluster on private Docker networks.

    python tools/phase2_shards_cluster.py [--image titan-phase2:dev] [--interactive]
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import uuid

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "tools" / "phase2_shards.py"
TEST = ROOT / "tests" / "phase2_shards_live.py"
GROUPS = ("catalog", "east", "west")
VOTERS = [f"{g}{i}" for g in GROUPS for i in range(1, 4)]
SETTINGS = {"read_only": True, "cap_drop": ["ALL"], "security_opt": ["no-new-privileges:true"],
            "pids_limit": 64, "init": True, "mem_limit": "192m", "tmpfs": ["/tmp:size=16m"],
            "pull_policy": "never"}


def image_id(name):
    value = subprocess.check_output(
        ["docker", "image", "inspect", "--format", "{{.Id}}", name], text=True).strip()
    if not value.startswith("sha256:") or len(value) != 71:
        raise RuntimeError("Cannot pin the requested image")
    return value


def compose_spec(img, python):
    spec = {"networks": {g: {"internal": True} for g in GROUPS},
            "volumes": {v: {} for v in [*VOTERS, "gate"]}, "services": {}}
    # Leave only variable references (no secret values) in the generated file.
    tokens = {}
    router_env = {"PYTHONDONTWRITEBYTECODE": "1", "PYTHONUNBUFFERED": "1"}
    for g in GROUPS:
        client, peer = f"SQL_{g.upper()}", f"RAFT_{g.upper()}"
        tokens[client] = secrets.token_hex(32)
        tokens[peer] = secrets.token_hex(32)
        router_env[client] = "$" + "{" + client + ":?missing}"
        peers = ",".join(f"{i}={g}{i}:9411" for i in range(1, 4))
        for i in range(1, 4):
            name = g + str(i)
            spec["services"][name] = {
                **SETTINGS, "image": img, "networks": [g], "volumes": [name + ":/data"],
                "environment": {"TITAN_TOKEN": router_env[client], "TITAN_PEER_TOKEN": "$" + "{" + peer + ":?missing}",
                                "TITAN_ALLOW_PRIVATE_BIND": "1"},
                "command": ["--id", str(i), "--bind", "0.0.0.0:9411", "--peers", peers, "--data", "/data"]}
    spec["services"]["router"] = {
        **SETTINGS, "image": python, "networks": list(GROUPS), "environment": router_env,
        "working_dir": "/app", "command": ["python3", "-c", "import signal; signal.pause()"],
        "volumes": ["gate:/gate"] + [
            {"type": "bind", "source": str(p), "target": "/app/" + p.name, "read_only": True}
            for p in (SCRIPT, TEST)]}
    return spec, tokens


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", default="titan-phase2:dev")
    parser.add_argument("--runner", default="rust:1-bookworm", help="Local Linux image with Python >=3.10")
    parser.add_argument("--interactive", action="store_true", help="Empty test history; read JSON lines from stdin")
    parser.add_argument("--transfers", type=int, default=32)
    parser.add_argument("--seed", type=int, default=34177)
    args = parser.parse_args()
    if not 1 <= args.transfers <= 2000:
        parser.error("--transfers must be 1..2000")
    img, runner = image_id(args.image), image_id(args.runner)
    spec, tokens = compose_spec(img, runner)
    project = "titan-p2-shards-" + uuid.uuid4().hex[:16]
    print(json.dumps({"project": project, "image": img, "runner": runner,
                      "start_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
                      "sha256": {p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                                 for p in (SCRIPT, TEST, Path(__file__))}}),
          flush=True, file=sys.stderr if args.interactive else sys.stdout)
    with tempfile.TemporaryDirectory(prefix=project) as tmp:
        path = Path(tmp) / "compose.json"
        path.write_text(json.dumps(spec), encoding="utf-8")
        env = {**os.environ, **tokens, "COMPOSE_DISABLE_ENV_FILE": "1"}
        base = ["docker", "compose", "-p", project, "-f", str(path)]
        def compose(*cmd, **kw):
            return subprocess.run(base + list(cmd), env=env, check=True, **kw)
        def run(*cmd, **kw):
            compose("exec", "-T", "router", "python3", TEST.name, *cmd, **kw)
        try:
            compose("up", "-d", "--pull", "never", stdout=sys.stderr)
            if args.interactive:
                run("bootstrap", stdout=sys.stderr)
                compose("exec", "-T", "router", "python3", SCRIPT.name)
                return
            run("initial", str(args.seed), str(args.transfers))
            # Kill all nine actual database processes while a durable COMMIT
            # is only partially installed. Do not remove any named volumes.
            compose("kill", "-s", "SIGKILL", *VOTERS, stdout=sys.stderr)
            compose("start", *VOTERS, stdout=sys.stderr)
            # Removing quorum on the unfinished leg must NOT expose half a payment.
            compose("kill", "-s", "SIGKILL", "west2", "west3", stdout=sys.stderr)
            run("unavailable")
            compose("start", "west2", "west3", stdout=sys.stderr)
            run("recovery", str(args.seed), str(args.transfers))
            compose("kill", "-s", "SIGKILL", *VOTERS, stdout=sys.stderr)
            compose("start", *VOTERS, stdout=sys.stderr)
            run("restart", str(args.seed), str(args.transfers))
        except BaseException:
            subprocess.run([*base, "ps", "-a"], env=env, stdout=sys.stderr)
            raise
        finally:
            # This UUID project has only its own disposable volumes and networks.
            compose("down", "--volumes", "--timeout", "2", stdout=sys.stderr)


if __name__ == "__main__":
    main()
