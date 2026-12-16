"""Independently verify the retained native storage interruption trace."""
import argparse
from collections import Counter
import gzip
import hashlib
import json
from pathlib import Path
import re

PRE = ("commit.invoke", "wal.before_append", "wal.header", "wal.payload")
WRITE = ("wal.appended", "wal.synced", "fence.before_write", "fence.written",
         "fence.synced", "index.before_publish", "index.mutated", "index.published",
         "commit.returned", "commit.ack")
CHECKPOINT = ("checkpoint.invoke", "checkpoint.staging_created", "checkpoint.before_finish",
              "checkpoint.file_synced", "checkpoint.before_publish", "checkpoint.published",
              "checkpoint.directory_barrier", "checkpoint.before_truncate", "checkpoint.truncated",
              "checkpoint.wal_synced", "checkpoint.ack")
MODES = ("update", "insert", "delete", "install", "migrate", "activate", "materialize")
EXPECTED = {(mode, point, None) for mode in MODES for point in PRE + WRITE}
EXPECTED.update(("update", point, None) for point in CHECKPOINT)
EXPECTED.update(("update", point, reopen) for point, reopen in (
    ("wal.payload", "recover.before_trim"), ("wal.synced", "recover.refenced"),
    ("checkpoint.file_synced", "open.staging_removed"),
    ("checkpoint.published", "recover.trimmed"),
))


def check(ok, where):
    if not ok:
        raise ValueError(f"unverified crash history: {where}")


def verify(path):
    raw = gzip.decompress(path.read_bytes())
    cases = [json.loads(line) for line in raw.splitlines()]
    coverage = Counter((c["operation"], c["target"], c["recovery"]) for c in cases)
    check(coverage == Counter(EXPECTED), "coverage")
    old = [[1, 100, "alpha"], [2, 200, "beta"]]
    modified = [[1, 107, "gamma"], [2, 200, "beta"]]
    final = {"insert": old + [[3, 300, "gamma"]], "delete": old[1:]}
    grouped = {}
    for case in cases:
        mode, point, recovery = (case[k] for k in ("operation", "target", "recovery"))
        tag = mode, point, recovery
        after_rows = final.get(mode, modified)
        before_rows = modified if mode == "migrate" else old
        before_applied = 4 if mode == "migrate" else 3
        before_format = {"activate": "tx/state/1", "migrate": "tx/state/2"}.get(mode, "tx/state/3")
        complete = point not in PRE
        events = case["events"]
        names = [e["event"] for e in events]
        check(names[:2] == ["preexisting.ack", "spawn"] and names[-2:] == ["cold_open"] * 2, tag)
        check(case["complete_at_first_restart"] is complete and
              case["ack_observed"] is ("commit.ack" in names), tag)
        windows = [i for i, name in enumerate(names) if name == "spawn"]
        check(len(windows) == 1 + (recovery is not None), tag)
        for i, target_role, target_site in zip(windows, [mode, "recovery"], [point, recovery]):
            end = names.index("killed", i)
            check(events[i]["role"] == target_role and events[i]["target"] == target_site and
                  names[end - 1] == target_site and events[end]["pid"] == events[i]["pid"] and
                  events[end]["status"] == "signal: 9 (SIGKILL)", tag)
        before, cold, second = events[0]["state"], events[-2]["state"], events[-1]["state"]
        check(cold == second and before["rows"] == before_rows and
              before["format_key"] == before_format and before["applied"] == before_applied and
              cold["format_key"] == ("tx/state/3" if complete else before_format) and
              cold["applied"] == (4 if complete else before_applied) and
              cold["rows"] == (after_rows if complete else before_rows) and
              cold["sequence"] == before["sequence"] + int(complete), tag)
        check(case["retry_affected"] == 1 and case["final_index"] == 6 and
              case["final_rows"] == after_rows, tag)
        for state in (before, cold):
            check(all(re.fullmatch(r"[a-f0-9]{64}", state[k])
                      for k in ("snapshot_sha256", "namespace_sha256")), tag)
        key = mode, complete
        check(grouped.setdefault(key, cold) == cold, (tag, "inconsistent recovered bytes"))
    return {"cases": len(cases), "operations": list(MODES), "snapshot_groups": len(grouped),
            "raw_sha256": hashlib.sha256(raw).hexdigest(),
            "limit": "archived observations; not a new native execution or a power-loss test"}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    print(json.dumps(verify(parser.parse_args().archive), sort_keys=True))
