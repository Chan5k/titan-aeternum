#!/usr/bin/env python3
"""Check that the benchmark observer rejects damaged evidence from a real voter.

All alterations are to private, post-shutdown copies. This is a test of the
observer, not a fault test of TITAN's server or an alternate benchmark run.
"""
import argparse
import json
from pathlib import Path
import shutil
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
import core_incremental_bench as bench  # noqa: E402


def require_rejection(test, probe):
    try:
        probe()
    except (RuntimeError, ValueError, KeyError) as err:
        return {"test": test, "rejected": True, "reason": str(err)}
    raise RuntimeError(f"observer accepted invalid evidence: {test}")


def check_observer(root, binary, enabled):
    data = root / "voter"
    v = bench.Voter(data, binary, enabled)
    try:
        v.start()
        v.request(type="sql", sql=bench.SCHEMA)
        seeded = v.request(type="sql", sql="INSERT INTO ledger VALUES (1,10000), (2,10000)")
        idx = seeded["index"] + 1
        v.request(**bench.operation(0, 1, idx))
        start = v.checkpoint(idx)
        target = []
        for i in [1, 2]:
            result = v.request(**bench.operation(i, 2, idx + i))
            target.append({"index": result["index"], "key": 2, "amount": 10000 + i})
    finally:
        if v.proc and v.proc.poll() is None:
            v.kill()
    bench.inspect_wals(data, start, target, enabled)
    checks = [
        require_rejection("wrong_storage_mode",
                          lambda: bench.inspect_wals(data, start, target, not enabled)),
        require_rejection("missing_sample",
                          lambda: bench.inspect_wals(data, start, target[1:], enabled)),
        require_rejection("wrong_fence_origin",
                          lambda: bench.inspect_wals(data, dict(start, engine=start["engine"] - 1),
                                                     target, enabled)),
    ]
    if enabled:
        bad = [dict(target[0], amount=0), target[1]]
        checks.append(require_rejection("wrong_changed_row",
                                        lambda: bench.inspect_wals(data, start, bad, enabled)))
    # Mutate one bit in each integrity boundary. Test both stores separately.
    for name in ("engine", "raft"):
        for filename, offset, part in (
            ("titan.meta", 120, "commit_fence"), ("titan.wal", 28, "header_crc"),
            ("titan.wal", 44, "payload"), ("titan.wal", -1, "footer"),
        ):
            with tempfile.TemporaryDirectory(dir=root) as scratch:
                copy = Path(scratch) / "copy"
                shutil.copytree(data, copy)
                path = copy / name / filename
                raw = bytearray(path.read_bytes())
                raw[offset] ^= 1
                path.write_bytes(raw)
                checks.append(require_rejection(f"{name}_{part}",
                                                lambda: bench.inspect_wals(copy, start, target, enabled)))
    return checks


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--work-parent", type=Path, required=True)
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    for enabled in (False, True):
        with tempfile.TemporaryDirectory(dir=args.work_parent, prefix="titan-bench-observer-") as work:
            checks = check_observer(Path(work), binary, enabled)
            print(json.dumps({"incremental": enabled, "binary_sha256": bench.sha(binary),
                              "harness_sha256": bench.sha(Path(bench.__file__)),
                              "test_sha256": bench.sha(Path(__file__)),
                              "intact_stream_accepted": True, "checks": checks}, sort_keys=True))


if __name__ == "__main__":
    main()
