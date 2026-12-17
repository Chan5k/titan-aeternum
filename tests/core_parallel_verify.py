#!/usr/bin/env python3
"""Check an archived or fresh parallel read trace against independent index/value rules.

This cannot attest that an executable produced its log. Re-run both native
fixtures against the exact built binary for that. No Python assert gates.
"""
import argparse
from hashlib import sha256
import json
from pathlib import Path


def require(value, message):
    if not value:
        raise ValueError(message)


def verify(native, matrix):
    require([x["check"] for x in native] == ["parallel_start", "parallel_fenced",
            "parallel_history", "parallel_replacement"], "incomplete native run")
    start, auth, record, recovered = native
    require(start["binary_sha256"] == matrix[0]["binary_sha256"] and
            matrix[0]["check"] == "parallel_matrix_start" and matrix[0]["voters"] == 1
            and matrix[0]["measurement"] is False, "mixed binaries or wrong campaign")
    require(matrix[0]["helpers"] == {"core_parallel_reads_live.py": start["source_sha256"],
            "core_qualification_guarded_live.py": start["fixture_sha256"]}, "mismatched fixtures")
    require(auth["rejected"] == auth["serial_fallback"] == 2 and
            auth["authorized_comparisons"] == 6 and auth["explicit_read"] == 91
            and auth["autocommit_read"] == 0, "missing controls")
    # No intervening proposals in this part of the workload. On this fixture
    # every next index advances exactly one row's value by exactly one.
    first = auth["initial"]
    require(record["writes"] == [[first + i, i] for i in range(25)], "mutation sequence")
    require(record["last_incremental"] == first + 24 and record["logical_image_bytes"] == 0,
            "V3 last mutation profile")
    require(len(record["histories"]) == 6, "reader count")
    for slot, calls in enumerate(record["histories"]):
        require(len(calls) == 18, "reader length")
        last, last_floor = first, first
        for seq, (floor, index, kind, value) in enumerate(calls):
            require(last_floor <= floor <= index <= first + 24 and last <= index,
                    "acknowledged or previous version absent")
            require(kind == (slot + seq) % 3 and value == index - first, "wrong read")
            last, last_floor = index, floor
    s = record["counters"]
    require(s["submitted"] == s["completed"] == 140 and s["fallback"] == 2 and
            s["workers"] == 4 and 1 <= s["peak_active"] <= 4 and
            0 < s["peak_charged_bytes"] <= s["budget_bytes"], "wrong resource totals")
    for key in ["cancelled", "worker_failed", "busy", "timed_out", "stale", "charged_bytes",
                "outstanding", "active"]:
        require(s[key] == 0, f"unexpected {key}")
    require(recovered["old"] == recovered["reopened"] == auth["leader"] != recovered["new"]
            and recovered["term"] > auth["term"] and recovered["index"] >= first + 24
            and recovered["balance"] == 24, "bad failover")
    require([x["workers"] for x in matrix[1:]] == [0, 1, 2, 4, 8, 12, 16, 24],
            "missing worker variant")
    for x in matrix[1:]:
        require(x["check"] == "parallel_matrix" and x["workload"] == "mixed"
                and x["quorum_reads"] == 288 and x["guarded_writes"] == 12
                and x["verified_frontiers"] == 13, "matrix coverage")
        if x["workers"]:
            require(1 <= x["peak_active"] <= x["workers"]
                    and 0 < x["peak_charged_bytes"] <= 16 * 1024 * 1024,
                    "impossible worker counters")
        else:
            require(x["peak_active"] is None and x["peak_charged_bytes"] is None,
                    "disabled pool reported activity")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--native", type=Path, required=True)
    p.add_argument("--matrix", type=Path, required=True)
    p.add_argument("--binary", type=Path)
    a = p.parse_args()
    traces = [[json.loads(s) for s in path.read_text().splitlines()] for path in (a.native, a.matrix)]
    verify(*traces)
    if a.binary:
        require(sha256(a.binary.read_bytes()).hexdigest() == traces[0][0]["binary_sha256"],
                "binary mismatch")
    print("verified: 108 indexed histories, 24 guarded effects, one replacement, 8 worker configurations")
