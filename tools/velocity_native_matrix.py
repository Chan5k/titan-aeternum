#!/usr/bin/env python3
"""Run or audit three counterbalanced replications per engine checkpoint arm."""
import argparse
from collections import defaultdict
import hashlib
import json
from pathlib import Path
import statistics
import subprocess
import sys

from velocity_native_bench import check, sha
from velocity_native_report import report

MODES = ("legacy-sync", "generation-sync", "background")
BINARY_TOOL = Path(__file__).with_name("velocity_native_bench.py")


def trials():
    for replicate in (1, 2, 3):
        offset = replicate-1
        for n in (100_000, 1_000_000):
            for mode in MODES[offset:] + MODES[:offset]:
                yield n, mode, f"r{replicate}-{n}-{mode}.jsonl"


def run(args):
    check(args.binary and args.work_parent, "supply --binary and --work-parent to run")
    fixed = sha(args.binary)
    check(fixed == args.binary_sha256, "wrong executable")
    args.directory.mkdir(exist_ok=False)
    for n, mode, name in trials():
        check(sha(args.binary) == fixed, "binary changed during experiment")
        with (args.directory/name).open("xb") as trace:
            result = subprocess.run(
                [sys.executable, "-B", str(BINARY_TOOL), "--binary", str(args.binary),
                 "--source-root", str(args.source_root), "--work-parent", str(args.work_parent),
                 "--rows", str(n), "--pairs", "100", "--checkpoint-after", "50", "--mode", mode],
                stdout=trace, timeout=180, check=False)
        print(f"{name}: exit {result.returncode}", file=sys.stderr, flush=True)
        check(sha(args.binary) == fixed, "binary changed during experiment")


def audit(directory, binary_sha256):
    check({f.name for f in directory.glob("*.jsonl")} == {name for _, _, name in trials()},
          "missing or unexpected raw trials")
    good, failed, filenames = defaultdict(list), [], {}
    for n, mode, name in trials():
        path = directory/name
        raw = path.read_bytes()
        rows = [json.loads(line) for line in raw.splitlines()]
        header, footer = rows[0], rows[-1]
        check(header["binary_sha256"] == binary_sha256 and header["mode"] == mode
              and header["rows"] == n and header["pairs"] == 100
              and header["checkpoint_after"] == [50], f"wrong trace: {name}")
        digest = hashlib.sha256(raw).hexdigest()
        check(digest not in filenames, "duplicate trace")
        filenames[digest] = name
        if footer["event"] == "failed":
            failed.append(dict(trace=name, sha256=digest, reason=footer["reason"],
                               samples=sum(s["event"] == "sample" for s in rows)))
        else:
            good[n].append(path)
    groups = defaultdict(list)
    for paths in good.values():
        for trial in report(paths):
            t = trial["timed"]
            actor = trial["actor_endpoints"]
            cut, = actor["cuts"]
            observed = t["actor"]["acks_during_build"]
            row = dict(trace=filenames[trial["trace_sha256"]], sha256=trial["trace_sha256"],
                       worst=trial["worst_foreground"], ack_gap_ns=t["max_foreground_ack_gap_ns"],
                       drained_ops_per_s=t["ops_per_s_including_drain"],
                       writes=t["latency"]["write"]["ack"], reads=t["latency"]["read"]["ack"],
                       acks_during_build=observed, cut=cut, suffix_frames=actor["suffix_frames"][0],
                       suffix_B=actor["suffix_B"][0], start_debt_B=actor["pre_debt_B"],
                       end_debt_B=actor["final_debt_B"], rss_peak_sample_KiB=trial["sampled_max_rss_sum_KiB"],
                       disk_growth_sample_B=trial["sampled_peak_growth_B"], digest=trial["digest"])
            groups[f"{trial['rows']}/{trial['mode']}"].append(row)
    result = {}
    for name, rows in groups.items():
        stats = {}
        for label, fn in (
            ("max_ack_ns", lambda r: r["worst"]["ack_ns"]),
            ("p99_write_ns", lambda r: r["writes"]["p99_ns"]),
            ("p99_read_ns", lambda r: r["reads"]["p99_ns"]),
            ("drained_ops_per_s", lambda r: r["drained_ops_per_s"]),
            ("checkpoint_ns", lambda r: r["cut"]["phase_ns"]["checkpoint_ns"]),
        ):
            samples = [fn(r) for r in rows]
            stats[label] = dict(min=min(samples), median=statistics.median(samples), max=max(samples))
        result[name] = dict(verified_runs=len(rows), range_and_median=stats, trials=rows)
    return dict(binary_sha256=binary_sha256, failed=failed, groups=result)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--binary-sha256", required=True)
    parser.add_argument("--binary", type=Path)
    parser.add_argument("--work-parent", type=Path)
    parser.add_argument("--source-root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--verify-only", action="store_true")
    args = parser.parse_args()
    if not args.verify_only:
        run(args)
    summary = audit(args.directory, args.binary_sha256)
    print(json.dumps(summary, sort_keys=True, indent=2, allow_nan=False))
    sys.exit(int(bool(summary["failed"])))
