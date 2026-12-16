#!/usr/bin/env python3
"""Check paired native benchmark JSONL files and recompute their comparison.

Usage: python3 tools/core_incremental_report.py legacy.jsonl candidate.jsonl [--workloads patterns.jsonl]
All files may alternatively be gzip-compressed. Exit nonzero on any missing or
inconsistent evidence. This verifies trace consistency, not hardware identity
or the authenticity of measurements; rerun the benchmark to reproduce them.
"""
from argparse import ArgumentParser
import gzip
import hashlib
from itertools import chain
import json
from pathlib import Path
import random
import re

REQUIRED = [10_000, 100_000, 1_000_000]
OPTIONAL = 10_000_000
COUNT = 1000
SEGMENT = 250
METRICS = (
    "latency_ns", "engine_wal_B", "raft_wal_B", "total_wal_B", "metadata_B",
    "receipt_B", "image_encoded_B", "overlay_encoded_B", "new_chunks_B",
)


def require(ok, label):
    if not ok:
        raise ValueError(f"unverified benchmark: {label}")


def digest(value):
    return re.fullmatch(r"[a-f0-9]{64}", value) is not None


def percentiles(samples, metrics=METRICS):
    quantiles = {}
    for key in metrics:
        column = sorted(r[key] for r in samples)
        quantiles[key] = {"p50": column[499], "p95": column[949], "p99": column[989]}
    return quantiles


def trace(path):
    source = path.read_bytes()
    plain = gzip.decompress(source) if source.startswith(b"\x1f\x8b") else source
    return (json.loads(line) for line in plain.splitlines()), hashlib.sha256(plain).hexdigest()


def read_trace(path, mode):
    events, plain_hash = trace(path)

    def expected(event, n=None):
        row = next(events, None)
        require(row is not None and row["event"] == event and row.get("rows") == n,
                f"{mode}: expected {event} for {n} rows")
        return row

    header = expected("start")
    require(header["mode"] == mode and header["operations"] == COUNT
            and header["sizes"] in (REQUIRED, REQUIRED + [OPTIONAL])
            and header["seed_batch"] == 40_000 and header["segment_size"] == SEGMENT,
            "wrong benchmark configuration")
    source_hash = hashlib.sha256(Path(__file__).with_name("core_incremental_bench.py").read_bytes()).hexdigest()
    require(header["harness_sha256"] == source_hash and digest(header["binary_sha256"]),
            "harness or executable identity")
    results = {}
    for n in header["sizes"]:
        if n == OPTIONAL:
            event = next(events)
            if event["event"] == "skipped":
                require(event["rows"] == n and event["reason"]
                        and (event["available_ram_KiB"] < 12 * 1024**2
                             or event["available_disk_B"] < 10 * 1024**3), "unexplained skip")
                results[n] = event
                continue
            events = chain([event], events)
        fixture = expected("fixture", n)
        require(fixture["operations"] == COUNT and fixture["index"] == (n + 39_999) // 40_000 + 3,
                "unexpected seeded index")
        samples, segments, edits = [], [], {n - 1: 10001}
        for op in range(1, COUNT + 1):
            row = expected("sample", n)
            key = (499729 * op + 1234) % n
            edits[key] = edits.get(key, 10000) + 1
            require((row["op"], row["key"], row["amount"], row["index"])
                    == (op, key, edits[key], fixture["index"] + op), f"workload mismatch at {n}/{op}")
            require(all(type(row[k]) is int and row[k] >= 0 for k in METRICS)
                    and row["latency_ns"] > 0 and row["raft_wal_B"] > 48
                    and row["total_wal_B"] == row["engine_wal_B"] + row["raft_wal_B"]
                    and row["metadata_B"] > 0 and row["receipt_B"] > 0
                    and row["engine_wal_B"] > (row["metadata_B"] + row["receipt_B"]
                        + row["new_chunks_B"] + row["overlay_encoded_B"] + 48), "impossible sample")
            if mode == "incremental":
                require(row["image_encoded_B"] == row["new_chunks_B"] == 0
                        and row["overlay_encoded_B"] > 0, "missing row or image fallback")
            else:
                require(row["overlay_encoded_B"] == 0 and row["image_encoded_B"] > n,
                        "missing logical image")
            samples.append(row)
            if op % SEGMENT:
                continue
            segment = expected("segment", n)
            profile = segment["engine_last_apply"]
            require(segment["through"] == op and profile["index"] == row["index"]
                    and segment["duration_ns"] >= sum(x["latency_ns"] for x in samples[-SEGMENT:])
                    and segment["checkpoint_before_ns"] > 0
                    and 0 < segment["rss_KiB"] <= segment["peak_rss_KiB"],
                    "segment accounting")
            require(profile.get("incremental", False) is (mode == "incremental"),
                    "serving apply path")
            if mode == "incremental":
                require(profile["logical_image_bytes"] == 0 and not profile["incremental_reanchored"]
                        and profile["incremental_payload_bytes"] == row["overlay_encoded_B"],
                        "incremental telemetry and physical bytes disagree")
            for db in ("engine", "raft"):
                after = segment["after_fences"][db]
                require(after == segment["previous_fences"][db] + SEGMENT
                        and after == segment[db + "_last_write"]["sequence"], "commit fence")
                if segments:
                    require(segment["previous_fences"][db] == segments[-1]["after_fences"][db]
                            + int(db == "raft"), "unaccounted storage commit between segments")
            segments.append(segment)
        result = expected("verified", n)
        elapsed = sum(s["duration_ns"] for s in segments)
        checkpoints = sum(s["checkpoint_before_ns"] for s in segments)
        require(result["operations"] == COUNT
                and result["metrics"] == percentiles(samples)
                and result["total_wal_B"] == sum(x["total_wal_B"] for x in samples)
                and result["timed_segments_ns"] == elapsed
                and result["timed_mutations_per_s"] == COUNT * 1e9 / elapsed
                and result["checkpoint_total_ns"] == checkpoints
                and result["all_segments_including_checkpoints_and_inspection_ns"] >= elapsed + checkpoints
                and result["peak_rss_KiB"] == max(x["peak_rss_KiB"] for x in segments),
                f"{n}: summary differs from raw samples")
        require(result["verified_keys"] == len(edits)
                and result["applied_before_kill"] == samples[-1]["index"]
                and result["applied_after_restart"] > result["applied_before_kill"]
                and digest(result["recovered_digest"]), "incomplete recovery")
        results[n] = result
    end = expected("end")
    require(end["failures"] == 0 and next(events, None) is None
            and end["unix_end_ns"] > header["unix_start_ns"], "trace did not complete")
    return header, results, plain_hash


def read_workloads(path, comparison):
    """Reconstruct expected transitions independently of the workload generator."""
    events, plain_hash = trace(path)
    header = next(events)
    driver = Path(__file__).with_name("core_incremental_workloads.py")
    require(header["event"] == "start" and header["sizes"] == REQUIRED
            and header["binary_sha256"] == comparison["candidate_binary_sha256"]
            and header["source_sha256"] == hashlib.sha256(driver.read_bytes()).hexdigest()
            and header["base_source_sha256"] == comparison["harness_sha256"]
            and header["operations_each"] == COUNT and header["random_seed"] == 438912
            and header["patterns"] == ["hot", "random", "insert_delete"], "workload configuration")
    verified = []
    for n in REQUIRED:
        fixture = next(events)
        index = version = 2 + (n + 39_999) // 40_000
        require(fixture["event"] == "fixture" and fixture["rows"] == n
                and fixture["anchor"] == index, "workload fixture")
        expected = {}
        for pattern in header["patterns"]:
            rng = random.Random(header["random_seed"])
            samples, payload = [], {}
            for op in range(1, COUNT + 1):
                row = next(events)
                index += 1
                if pattern == "insert_delete":
                    key = n + op // 2 if op % 2 else op // 2 - 1
                    expected[key] = 5353 if op % 2 else None
                else:
                    key = n // 2 if pattern == "hot" else rng.randrange(n)
                    expected[key] = expected.get(key, 10000) + 1
                require((row["event"], row["rows"], row["pattern"], row["op"], row["index"],
                         row["key"], row["after"]) ==
                        ("work_sample", n, pattern, op, index, key, expected[key]), "workload mutation")
                payload[key] = row["row_B"]
                require(row["overlay_rows"] == len(payload) and row["latency_ns"] > 0
                        and row["row_B"] > 0 and row["metadata_B"] > 0
                        and row["engine_wal_B"] > row["row_B"] + row["metadata_B"] + 48
                        and row["raft_wal_B"] > 48 and row["engine_ops"] >= row["engine_puts"] >= 3
                        and row["raft_ops"] >= row["raft_puts"] >= 2, "workload physical accounting")
                samples.append(row)
            end = next(events)
            overlay, profile = end["post_write_overlay"], end["last_apply"]
            metrics = ("latency_ns", "engine_wal_B", "raft_wal_B", "row_B", "metadata_B", "engine_ops")
            total = n * 10000 + sum((a or 0) - 10000 * (k < n) for k, a in expected.items())
            require(end["event"] == "work_verified" and end["rows"] == n and end["pattern"] == pattern
                    and end["summary"] == percentiles(samples, metrics) and end["count"] == COUNT
                    and end["total_mutation_wal_B"] == sum(s["engine_wal_B"] + s["raft_wal_B"] for s in samples)
                    and end["aggregate"] == [[n, total]] and digest(end["sha256"])
                    and 0 < end["rss_KiB"] <= end["peak_rss_KiB"], "workload summary")
            require(overlay["anchor"] == version == end["start_version"]
                    and overlay["rows"] == end["distinct_keys"] == len(payload)
                    and overlay["indexes"] == 0 and overlay["payload_bytes"] == sum(payload.values())
                    and profile["index"] == index and profile["incremental"]
                    and not profile["incremental_reanchored"] and profile["logical_image_bytes"] == 0
                    and profile["incremental_payload_bytes"] == samples[-1]["row_B"], "overlay mismatch")
            maintenance = end["maintenance"]
            phases = ("v3_checkpoint_ns", "materialize_begin_ns", "rollback_ns", "materialized_checkpoint_ns")
            steady = end["steady_ns"]
            full = end["including_maintenance_and_observers_ns"]
            require(steady >= sum(s["latency_ns"] for s in samples)
                    and all(maintenance[k] > 0 for k in phases)
                    and full >= steady + sum(maintenance[k] for k in phases)
                    and end["steady_mutations_per_s"] == COUNT * 1e9 / steady
                    and end["including_maintenance_and_observers_mutations_per_s"] == COUNT * 1e9 / full
                    and maintenance["materialize_profile"]["logical_image_bytes"] > n
                    and maintenance["materialize_profile"]["index"] == index + 1, "maintenance mismatch")
            version, index = index, index + 2
            verified.append(end)
        reopened = next(events)
        require(reopened["event"] == "reopened" and reopened["rows"] == n
                and reopened["applied_index"] > index and reopened["sha256"] == end["sha256"],
                "reopen mismatch")
    require(next(events) == {"event": "end", "cases": len(verified)} and next(events, None) is None,
            "incomplete workload trace")
    return {"scope": header["scope"], "source_sha256": header["source_sha256"],
            "jsonl_sha256": plain_hash, "results": verified}


def compare(legacy, candidate):
    old, before, h1 = read_trace(legacy, "baseline")
    new, after, h2 = read_trace(candidate, "incremental")
    for field in ("harness_sha256", "schema", "mutation", "scope", "sizes", "platform",
                  "clock", "cpu_count", "total_ram_KiB", "seed_batch", "segment_size", "operations"):
        require(old[field] == new[field], f"unmatched {field}")
    results = []
    for n in old["sizes"]:
        a, b = before[n], after[n]
        if n == OPTIONAL and "skipped" in (a["event"], b["event"]):
            results.append({"rows": n, "comparison": "not qualified", "baseline": a, "candidate": b})
            continue
        require(a["recovered_digest"] == b["recovered_digest"], "different recovered SQL images")
        results.append({
            "rows": n, "operations_per_mode": COUNT, "recovered_digest": a["recovered_digest"],
            "baseline": a, "candidate": b,
            "ratio_baseline_to_incremental_p50_ack_ns":
                a["metrics"]["latency_ns"]["p50"] / b["metrics"]["latency_ns"]["p50"],
            "ratio_baseline_to_incremental_total_wal": a["total_wal_B"] / b["total_wal_B"],
        })
    return {"scope": old["scope"], "harness_sha256": old["harness_sha256"],
            "baseline_binary_sha256": old["binary_sha256"], "baseline_jsonl_sha256": h1,
            "candidate_binary_sha256": new["binary_sha256"], "candidate_jsonl_sha256": h2,
            "results": results}


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("--workloads", type=Path)
    args = parser.parse_args()
    comparison = compare(args.baseline, args.candidate)
    if args.workloads:
        comparison["candidate_workloads"] = read_workloads(args.workloads, comparison)
    print(json.dumps(comparison, indent=2, allow_nan=False))
