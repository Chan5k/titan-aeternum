#!/usr/bin/env python3
"""Check SQL baseline raw logs independently and recompute the summary. Python 3.9+."""
import argparse
import json
import re
from pathlib import Path
from statistics import median

SCALES = (10_000, 100_000, 1_000_000, 10_000_000)
STAGES = ("clone_and_expire_us", "execute_and_receipt_us", "logical_image_encode_us",
          "image_hash_and_dedup_us", "gc_and_metadata_us", "durable_store_us", "publish_us")


def require(ok, why):
    if not ok:
        raise ValueError(why)


def read_run(path, prefix):
    raw = path.read_text(encoding="utf-8")
    require("test result: ok. 1 passed; 0 failed;" in raw, f"{path}: no Rust success")
    return [json.loads(line.split(prefix, 1)[1]) for line in raw.splitlines() if prefix in line]


def verify(rows, data):
    milestones = [{"event": "ingest", "loaded": x} for x in range(1_000_000, rows + 1, 1_000_000)]
    expected = ["ingest"] * len(milestones) + ["fixture"] + ["mutation"] * 9 + ["verified"]
    require([d["event"] for d in data] == expected, f"{rows}: missing, reordered or duplicate event")
    require(all(d["rows"] == rows for d in data), f"{rows}: wrong row count")
    for record, marker in zip(data, milestones):
        require(record["loaded"] == marker["loaded"], "missing load milestone")
    fixture, *updates, final = data[len(milestones):]
    batch = min(rows, 100_000)
    require(fixture["batch"] == batch and fixture["pages_bytes"] > 0, "missing checkpoint")
    offset = 1 + rows // batch
    for i, u in enumerate(updates):
        seq = offset + 1 + i
        a, f, disk, sysio = u["apply"], u["frame"], u["store"], u["io"]
        require(u["i"] == i and a["index"] == seq == f["frame_seq"] == disk["sequence"], "sequence mismatch")
        require(all(a[k] >= 0 for k in STAGES), "negative stage time")
        require(u["commit_ns"] >= 1000 * sum(a[k] for k in STAGES), "impossible commit timing")
        require(u["payload_bytes"] == 8 and u["wal_ratio"] == u["wal_delta_bytes"]/8, "wrong ratio")
        require(f["manifest_image_bytes"] > rows and f["manifest_bytes"] > 48, "missing image manifest")
        require(f["new_chunks"] > 0 and f["new_chunk_bytes"] > 0, "missing update chunks")
        require(u["wal_delta_bytes"] > f["manifest_bytes"] + f["new_chunk_bytes"] +
                f["transaction_metadata_bytes"], "impossible frame sizes")
        if sysio is not None:
            require(sysio["wchar"] == u["wal_delta_bytes"] + 4096, "WAL + fence disagree with process writes")
    # 17 is coprime to 173, so every complete residue cycle sums to 0+...+172.
    cycles, tail = divmod(rows, 173)
    expected_sum = cycles * (172 * 173 // 2) + sum((17*x) % 173 for x in range(tail))
    expected_sum += 908 - (17 * 1234) % 173
    require(final["recovered_sum"] == expected_sum and final["recovered_index"] == offset+9,
            "wrong recovered row sum or index")
    require(bool(re.fullmatch(r"[a-f0-9]{64}", final["recovered_hash"])), "bad digest")
    require(final["read_count"] == 2048 and final["writes"] == len(updates), "incomplete sample")
    require(any(op["operator"] == "Primary Key Index Scan" and op["actual_rows"] == 1
                for op in final["read_plan"]), "no point lookup")
    commits = [u["commit_ns"] for u in updates]
    require((min(commits), median(commits), max(commits)) ==
            (final["min_commit_ns"], final["p50_commit_ns"], final["max_commit_ns"]),
            "commit quantiles disagree")
    wal = median(u["wal_delta_bytes"] for u in updates)
    require(wal == final["p50_wal_bytes"], "WAL median mismatch")
    proc_io = all(u["io"] is not None for u in updates)
    return {
        "rows": rows, "verified_writes": len(updates), "p50_commit_ns": median(commits),
        "p50_wal_bytes": wal, "p50_wal_to_value": wal/8,
        "p50_process_wchar": median(u["io"]["wchar"] for u in updates) if proc_io else None,
        "p50_linux_write_bytes": median(u["io"]["linux_write_bytes"] for u in updates) if proc_io else None,
        "p50_manifest_image_bytes": median(u["frame"]["manifest_image_bytes"] for u in updates),
        "p50_manifest_bytes": median(u["frame"]["manifest_bytes"] for u in updates),
        "p50_new_chunk_bytes": median(u["frame"]["new_chunk_bytes"] for u in updates),
        "p50_transaction_metadata_bytes": median(u["frame"]["transaction_metadata_bytes"] for u in updates),
        "p50_stage_us": {k:median(u["apply"][k] for u in updates) for k in STAGES},
        "p50_unattributed_ns": median(u["commit_ns"]-1000*sum(u["apply"][k] for k in STAGES)
                                      for u in updates),
        "peak_rss_kib": final["peak_rss_kib"], "p50_read_ns": final["p50_read_ns"],
        "p99_read_ns": final["p99_read_ns"], "read_io": final["read_io"],
        "reopen_us": final["reopen_us"], "reopen_io": final["reopen_io"],
    }


def durability(records):
    cases = {"wal":3, "savepoint":7, "commit":8, "checkpoint":8}
    require([r["mode"] for r in records] == list(cases), "missing or repeated process kill case")
    for r in records:
        mode = r["mode"]
        require(r["ack_index"] == cases[mode] and r["writer_excluded"], "lost exclusive ownership")
        require("SIGKILL" in r["exit"], "expected actual Linux SIGKILL")
        initial = [[51], [50]]
        transferred = [[34], [67]]
        require(r["post_kill_rows"] == (initial if mode in ("wal", "savepoint") else transferred),
                "wrong post-kill visibility")
        require(r["after_retry_and_reopen"] == (initial if mode == "wal" else transferred),
                "wrong final state or duplicated increment")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--evidence", type=Path, default=Path(__file__).resolve().parents[1] / "evidence")
    args = parser.parse_args()
    base = args.evidence
    result = []
    for n in SCALES:
        result.append(verify(n, read_run(base / f"phase4_baseline_{n}.txt", "P4_SQL ")))
    durability(read_run(base / "phase4_baseline_durability.txt", "P4_DURABILITY "))
    print(json.dumps({"scope": "SQL engine baseline, not record API, no consensus",
                      "verified_process_kills": 4, "scales": result}, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
