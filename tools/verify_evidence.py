"""Replay TITAN demo and benchmark evidence offline, without opening a socket.

Run python tools/verify_evidence.py --self-test to check the published summary
and exercise rejection paths. Use --write intentionally to replace the baseline
after collecting new logs. Neither the baseline nor the logs are signed.
"""
from __future__ import annotations

import argparse
from copy import deepcopy
from hashlib import sha256
import json
import math
from pathlib import Path
import re
import sys

EVIDENCE = Path(__file__).resolve().parents[1] / "evidence"
NODES = {1, 2, 3, 4, 5}
REASONS = {"NOT_LEADER", "TIMEOUT", "BUSY", "UNAVAILABLE", "LEADERSHIP_CHANGED", "CLIENT_TIMEOUT"}


def require(ok, message):
    if not ok:
        raise ValueError(message)


def unique_pairs(items):
    result = {}
    for key, value in items:
        require(key not in result, f"duplicate JSON field: {key}")
        result[key] = value
    return result


def decode(raw):
    return json.loads(raw, object_pairs_hook=unique_pairs)


def count(n, maximum=None):
    require(type(n) is int and n > 0 and (maximum is None or n <= maximum), f"invalid count: {n}")
    return n


def positive(x):
    require(type(x) in (float, int) and math.isfinite(x) and x > 0, f"invalid measurement: {x}")
    return x


def rate(n, seconds, reported, precision):
    # Bound the true rate using both printed time and printed rate precision.
    half = .5 * 10 ** -precision
    require(positive(seconds) > half and
            n / (seconds + half) - .05 <= positive(reported) <= n / (seconds - half) + .05,
            "reported throughput disagrees with duration and count")


def percentiles(row):
    require(positive(row["p50_ms"]) <= positive(row["p99_ms"]), "latency percentiles inverted")


def replay(run, events):
    require(re.fullmatch("[0-9a-f]{8}", run), "bad demo filename")
    ledger = "ledger_" + run
    pos = 0

    def next_is(name):
        return pos < len(events) and events[pos]["event"] == name

    def take(name):
        nonlocal pos
        require(next_is(name), f"expected {name} at line {pos + 1}")
        pos += 1
        return events[pos - 1]

    start = take("leader")
    leader = count(start["node"], 5)
    load = take("bulk-load")
    n = count(load["records"], 100000)
    rate(n, load["seconds"], load["records_per_second"], 3)
    plan = take("indexed-plan")["plan"]["plan"]
    require(any(op["operator"] == "Primary Key Index Scan" and op["actual_rows"] == 1
                and op["detail"].split(" | ")[0] == ledger for op in plan), "wrong indexed plan")
    balance = count(take("balance-before")["total"])
    require(balance == 200000, "incorrect starting total")
    result = {"kind": "preliminary-no-chaos", "table": ledger, "records": n,
              "bulk_records_per_second": load["records_per_second"]}
    elapsed_min = load["seconds"]
    if not next_is("pass"):
        require(start["ledger_table"] == ledger and start["accounts_table"] == "accounts_" + run,
                "run/table mismatch")
        ids = []
        while next_is("durable-ack") or next_is("leader-failover"):
            if next_is("leader-failover"):
                require(ids and "failover_seconds" not in result, "misplaced or repeated failover")
                failover = take("leader-failover")
                require(count(failover["old"], 5) == leader and count(failover["new"], 5) != leader,
                        "invalid leader change")
                result["failover_seconds"] = positive(failover["seconds"])
                result["acks_before_failover_report"] = len(ids)
            else:
                ack = take("durable-ack")
                i = ack["id"]
                require(type(i) is int and 0 <= i < 100 and i not in ids, "invalid or duplicate ACK ID")
                require(count(ack["value"]) == 1000 + i * 7, "wrong acknowledged value")
                ids.append(i)
        require(0 < result.get("acks_before_failover_report", 0) < len(ids), "failover outside writes")
        latency = take("concurrent-write-latency")
        require(count(latency["count"]) == len(ids) and len(ids) % 2 == 0, "write count mismatch")
        # Two independent writers may interleave but each emits its own IDs in order.
        half = len(ids) // 2
        for first in (0, half):
            expected = range(first, first + half)
            require([i for i in ids if i in expected] == list(expected), "writer order or missing ACK")
        percentiles(latency)
        ack = take("durable-ack")
        require(count(ack["id"]) == 8000001 and count(ack["value"]) == 31415, "bad majority ACK")
        split = take("minority-refused")
        minority, majority = split["minority"], split["majority"]
        require(len(minority) == 2 and len(majority) == 3 and
                {count(i, 5) for i in minority + majority} == NODES and
                count(split["leader"], 5) in majority, "invalid partition")
        reason = split.get("reason")
        image = take("replicas-converged").get("data_sha256")
        # The 1k rehearsal predates both fields; do not infer them from later runs.
        if n == 100000 or reason is not None or image is not None:
            require(reason in REASONS, "invalid refusal reason")
            require(isinstance(image, str) and re.fullmatch("[0-9a-f]{64}", image), "bad image digest")
        require(take("crash-during-transaction")["tx"] == "crash-" + run, "wrong unfinished transaction")
        require(count(take("verified-full-ledger-after-restart")["rows"]) == n, "incomplete ledger check")
        recovery = take("recovery")
        require(count(recovery["verified_acknowledgements"]) == len(ids) + 1, "wrong recovery ACK count")
        indices = recovery["replica_indices"]
        require(set(indices) == {str(i) for i in NODES}, "wrong voter set")
        common = count(indices["1"][0])
        for pair in indices.values():
            require(len(pair) == 2 and all(count(i) == common for i in pair), "divergent indices")
        result.update(kind="full-chaos" if n == 100000 else "chaos-rehearsal",
                      acknowledgements=len(ids) + 1, minority_reason=reason,
                      reported_pre_crash_image_sha256=image, reported_common_recovery_index=common,
                      reported_verified_rows=n, recovery_seconds=positive(recovery["seconds"]))
        elapsed_min += result["failover_seconds"] + result["recovery_seconds"]
    end = take("pass")
    require(pos == len(events), "trailing events after pass")
    require(count(end["records"]) == n and count(end["total_balance"]) == balance,
            "reported record count or account total mismatch")
    require(positive(end["elapsed_s"]) + .002 >= elapsed_min, "impossible total runtime")
    return dict(result, total_balance=balance, elapsed_seconds=end["elapsed_s"])


def benchmark(data, demos):
    table = data["table"]
    require(table in demos and demos[table]["records"] == count(data["records"]), "benchmark dataset mismatch")
    require(data["seed"] == 632, "benchmark seed mismatch")
    runs = data["runs"]
    require([count(r["workers"]) for r in runs] == [1, 8], "invalid worker comparison")
    for row in runs:
        n = count(row["operations"], 2000)
        require(n == runs[0]["operations"], "unequal operation counts")
        rate(n, row["seconds"], row["ops_per_second"], 4)
        percentiles(row)
        require(row["p99_ms"] <= row["seconds"] * 1000 + .051, "latency exceeds runtime")
    return {"table": table, "dataset_kind": demos[table]["kind"], "runs": runs}


def controls(run, log, data, demos):
    """Fault injection only in private copies of the input records."""
    rejected = []

    def reject(label, fn, *args):
        try:
            fn(*args)
        except ValueError:
            rejected.append(label)
            return
        raise RuntimeError(f"accepted malformed evidence: {label}")

    changes = {
        "wrong-value": ("durable-ack", {"value": 42}),
        "wrong-row-count": ("verified-full-ledger-after-restart", {"rows": 99999}),
        "wrong-ack-count": ("recovery", {"verified_acknowledgements": 1}),
        "wrong-total": ("pass", {"total_balance": 200001}),
        "bad-partition": ("minority-refused", {"minority": [1, 1]}),
        "bad-hash": ("replicas-converged", {"data_sha256": "abc"}),
    }
    for label, (name, fields) in changes.items():
        events = deepcopy(log)
        target = next(e for e in events if e["event"] == name)
        target.update(fields)
        reject(label, replay, run, events)
    writers = [i for i, e in enumerate(log) if e["event"] == "durable-ack"]
    a, b = writers[:2]
    duplicate = list(log)
    duplicate[b] = duplicate[a]
    reject("duplicate-ack", replay, run, duplicate)
    if len(writers) >= 5:
        reversed_ids = list(log)
        a, b = [next(i for i in writers if log[i]["id"] == key) for key in (0, 1)]
        reversed_ids[a], reversed_ids[b] = reversed_ids[b], reversed_ids[a]
        reject("writer-order", replay, run, reversed_ids)
    swapped = list(log)
    swapped[-2], swapped[-3] = swapped[-3], swapped[-2]
    reject("event-order", replay, run, swapped)
    reject("no-full-verify", replay, run, log[:-3] + log[-2:])
    reject("truncated", replay, run, log[:-1])
    divergent = deepcopy(log)
    divergent[-2]["replica_indices"]["4"][1] += 1
    reject("index-drift", replay, run, divergent)
    wrong = deepcopy(data)
    wrong["runs"][0]["ops_per_second"] *= 2
    reject("benchmark-rate", benchmark, wrong, demos)
    reject("benchmark-link", benchmark, dict(data, table="ledger_wrong"), demos)
    return rejected


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--self-test", action="store_true", help="run in-memory negative controls")
    parser.add_argument("--write", action="store_true", help="replace baseline from validated inputs")
    parser.add_argument("--directory", type=Path, default=EVIDENCE)
    args = parser.parse_args()
    directory = args.directory
    target = directory / "verification-summary.json"
    demos, files, full = {}, {}, []
    for path in sorted(directory.glob("demo-*.jsonl")):
        try:
            raw = path.read_bytes()
            run = path.stem[5:]
            events = [decode(line) for line in raw.decode("utf-8-sig").splitlines()]
            result = replay(run, events)
        except (ValueError, KeyError, TypeError, IndexError, AttributeError) as exc:
            raise ValueError(f"{path.name}: {exc}") from exc
        files[path.name] = sha256(raw).hexdigest()
        demos[result["table"]] = result
        if result["kind"] == "full-chaos":
            full.append((run, events))
    require(full, "no complete 100k chaos run")
    raw = (directory / "benchmark.json").read_bytes()
    files["benchmark.json"] = sha256(raw).hexdigest()
    data = decode(raw)
    summary = {
        "scope": "Offline log consistency and file hashes only; no database read, physical recovery "
                 "test, or independent recomputation of the reported image hash or timing samples.",
        "source_sha256": files, "demos": list(demos.values()), "benchmark": benchmark(data, demos)
    }
    require(summary["benchmark"]["dataset_kind"] == "full-chaos", "current benchmark not on full run")
    initial = directory / "benchmark-initial.json"
    if initial.exists():
        raw = initial.read_bytes()
        files[initial.name] = sha256(raw).hexdigest()
        summary["initial_benchmark"] = benchmark(decode(raw), demos)
        require(summary["initial_benchmark"]["dataset_kind"] == "preliminary-no-chaos",
                "initial benchmark not on preliminary run")
    if args.self_test:
        rejected = controls(*full[0], data, demos)
        print(f"Rejected {len(rejected)} negative controls: " + ", ".join(rejected))
    if args.write:
        target.write_bytes((json.dumps(summary, indent=2) + "\n").encode())
    else:
        require(decode(target.read_bytes()) == summary, "evidence differs from baseline; investigate changes")
    print(f"PASS: {len(demos)} demos, {len(full)} full 100k chaos, benchmark on {data['table']} (offline)")


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError, TypeError, IndexError, AttributeError, OverflowError, RuntimeError) as exc:
        sys.exit(f"FAIL: {exc}")
