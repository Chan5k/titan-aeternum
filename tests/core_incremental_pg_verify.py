#!/usr/bin/env python3
"""Check two saved core_incremental_pg_diff runs without a server or driver.

python3 -B tests/core_incremental_pg_verify.py legacy.json incremental.json

Each summary needs a sibling <stem>.jsonl.gz. Compare all recorded requests,
PostgreSQL expectations, native success and error replies, and restart indexes.
Only local apply telemetry and plan.elapsed_us are excluded from equality.
A matching trace is not proof of authorship: check source, binary and archive
hashes independently and rerun the native experiment for live qualification.
"""
from collections import Counter
import gzip
import hashlib
import json
from pathlib import Path
import sys


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def encode(frame):
    return json.dumps(frame, sort_keys=True, allow_nan=False).encode() + b"\n"


def frames(summary, mode):
    meta = json.loads(summary.read_bytes())
    trace = summary.with_suffix(".jsonl.gz")
    require(digest(trace) == meta["trace_sha256"], f"wrong trace hash: {trace}")
    require(meta["mode"] == mode and meta["status"] == "passed", f"wrong run: {summary}")
    require(meta["harness_sha256"] == digest(Path(__file__).with_name("core_incremental_pg_diff.py"))
            and meta["fixture_sha256"] == digest(Path(__file__).with_name("core_qualification_guarded_live.py")),
            "local harness sources differ from the trace")
    samples, seq, replays, reopens = Counter(), 0, 0, 0
    with gzip.open(trace, "rt", encoding="utf-8") as file:
        header = json.loads(next(file))
        require(all(meta[k] == v for k, v in header.items()), "trace and summary disagree")
        yield {key: header[key] for key in ("seed", "random_cases", "postgres", "pg_binary_sha256",
                                           "fixture_sha256", "harness_sha256")}
        for line in file:
            item = json.loads(line)
            if item.get("event") == "cold_reopen":
                reopens += 1
                require(item["now"] > item["previous"], "wrong restart index")
                yield item
                continue
            seq += 1
            require(seq == item["seq"], "missing or duplicated exchange")
            replays += int(item["replay_without_pg_execution"])
            reply = item["titan"]
            for step in reply.get("result", {}).get("plan", []):
                step.pop("elapsed_us", None)
            profile = item.pop("apply_sample")
            item["sampled"] = profile is not None
            if profile is not None:
                op = item["request"]["sql"].split()[0]
                require(reply["ok"] and reply["result"]["affected"] == 1
                        and profile["index"] == reply["index"], "non-mutation or stale sample")
                if mode == "incremental":
                    require(profile["incremental"] is True and profile["logical_image_bytes"] == 0
                            and profile["logical_image_encode_us"] == 0, "legacy mutation on candidate")
                else:
                    require(not profile.get("incremental"), "incremental mutation on control")
                samples[op] += 1
            yield item
    require(reopens == 1 and seq == meta["native_sql_requests"]
            and seq == replays + meta["counts"]["pg_statements"]
            and replays == meta["counts"]["replays"], "incomplete run")
    for op in ("INSERT", "UPDATE", "DELETE"):
        require(samples[op] == meta["counts"]["path_sample_" + op] > 0, "missing " + op)


def compare(control, candidate):
    old, new = frames(control, "legacy-control"), frames(candidate, "incremental")
    transcript = hashlib.sha256()
    exchanges = 0
    for i, (a, b) in enumerate(zip(old, new, strict=True)):
        require(encode(a) == encode(b), f"non-timing difference at frame {i}")
        if "seq" in a:
            exchanges += 1
        transcript.update(encode(a))
    print(json.dumps({"native_exchanges": exchanges, "cold_reopens": 1,
                      "normalized_sha256": transcript.hexdigest(), "result": "match"}))


if __name__ == "__main__":
    if len(sys.argv) != 3:
        raise SystemExit(__doc__)
    compare(Path(sys.argv[1]), Path(sys.argv[2]))

