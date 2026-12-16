"""Observe only the five local TITAN containers. No workloads or cluster writes.

Run python -B tools/resource_check.py after the workload under test.
Reports elapsed times and rounded Docker CLI counters, not a leak or peak test.
"""
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import subprocess
import time

ROOT = Path(__file__).resolve().parents[1]
PROJECT = "titan-phase5"
SERVICES = {f"{PROJECT}-titan{i}-1": (f"titan{i}", 9590 + i) for i in range(1, 6)}
TARGET = ROOT / "evidence" / "resources.json"
SAMPLES = 4
PAUSE_S = 3


def docker(*args):
    result = subprocess.run(["docker", *args], cwd=ROOT, timeout=30,
                            capture_output=True, text=True, encoding="utf-8")
    if result.returncode:
        # Docker diagnostics could include sensitive environment data.
        raise RuntimeError(f"Docker {args[0]} returned {result.returncode}")
    text = result.stdout.strip()
    rows = json.loads(text) if text.startswith("[") else [
        json.loads(line) for line in text.splitlines() if line.strip()
    ]
    if len(rows) != len(SERVICES) or {r["Name"] for r in rows} != SERVICES.keys():
        raise ValueError(f"{args[0]}: expected exactly the five local TITAN nodes")
    return {r["Name"]: r for r in rows}


def inventory():
    rows = docker("compose", "-p", PROJECT, "-f", "compose.yaml",
                  "ps", "--all", "--format", "json", *(s for s, _ in SERVICES.values()))
    result = {}
    for name, (service, port) in SERVICES.items():
        row = rows[name]
        if (row["Project"], row["Service"], row["State"]) != (PROJECT, service, "running"):
            raise ValueError(f"{name}: invalid service identity or not running")
        if not re.fullmatch(r"[a-f0-9]{12,64}", row["ID"]):
            raise ValueError(f"{name}: invalid container ID")
        published = [(p["URL"], p["PublishedPort"], p["TargetPort"], p["Protocol"])
                     for p in (row.get("Publishers") or [])]
        if published != [("127.0.0.1", port, 9411, "tcp")]:
            raise ValueError(f"{name}: localhost-only publishing check failed")
        result[name] = {"id": row["ID"][:12], "state": "running",
                        "tcp": f"127.0.0.1:{port} -> 9411"}
    if len({n["id"] for n in result.values()}) != len(SERVICES):
        raise ValueError("Nonunique container identities")
    return result


def mib(value):
    match = re.fullmatch(r"([\d.]+)\s*([KMGT]?i?B)", value.strip())
    if not match:
        raise ValueError("Unexpected Docker memory units")
    unit = match.group(2)
    power = "BKMGT".index(unit[0])
    return round(float(match.group(1)) * (1024 if "i" in unit else 1000)**power / 2**20, 3)


def snapshot(nodes):
    stats = docker("stats", "--no-stream", "--format", "{{json .}}", *SERVICES)
    sampled = {}
    for name in SERVICES:
        row = stats[name]
        if row["ID"][:12] != nodes[name]["id"]:
            raise ValueError(f"{name}: container changed during sampling")
        usage, limit = map(mib, row["MemUsage"].split("/"))
        cpu = float(row["CPUPerc"].removesuffix("%"))
        pids = int(row["PIDs"])
        if not (0 < usage <= limit and pids > 0 and cpu >= 0):
            raise ValueError(f"{name}: invalid sample")
        sampled[name] = {"cpu_pct": cpu, "memory_mib": usage, "limit_mib": limit,
                         "pids": pids, "net_rx_tx": row["NetIO"],
                         "block_read_write": row["BlockIO"]}
    return sampled


def main():
    nodes = inventory()
    started = time.monotonic()
    samples = []
    for i in range(SAMPLES):
        if i:
            time.sleep(PAUSE_S)
        readings = snapshot(nodes)
        totals = {k: round(sum(row[k] for row in readings.values()), 3)
                  for k in ("cpu_pct", "memory_mib", "pids")}
        samples.append({"utc": datetime.now(timezone.utc).isoformat(),
                        "elapsed_s": round(time.monotonic() - started, 3),
                        "totals": totals, "nodes": readings})
    if inventory() != nodes:
        raise ValueError("Container inventory changed during sampling")
    summary = {}
    for metric in samples[0]["totals"]:
        values = [sample["totals"][metric] for sample in samples]
        summary[metric] = {"min": min(values), "max": max(values),
                           "last_minus_first": round(values[-1] - values[0], 3)}
    report = {"project": PROJECT, "containers": nodes, "samples": samples,
              "aggregate_observed_range": summary,
              "limitations": [
                  "Docker stats --no-stream; no SQL or load issued by this observer.",
                  "Network and block I/O are rounded cumulative counters, not throughput.",
                  "100% CPU represents one logical core. PID counts may include threads.",
                  "Memory is Docker-reported usage, not application heap size.",
                  "Brief snapshots cannot establish peak load, recovery to a pre-test baseline or absence of leaks."
              ]}
    TARGET.parent.mkdir(exist_ok=True)
    TARGET.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    print(json.dumps({"containers": nodes, "aggregate_range": summary,
                      "last": samples[-1]}, indent=2))


if __name__ == "__main__":
    main()
