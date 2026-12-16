#!/usr/bin/env python3
"""Observer controls. Input is a genuine completed, checkpointed native trace."""
import argparse
import copy
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
from velocity_native_bench import check, construction, dist
from velocity_native_report import verify


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("trace", type=Path)
    args = parser.parse_args()
    original = [json.loads(s) for s in args.trace.read_bytes().splitlines()]
    result = verify(original)
    check(result["checkpoint_after"], "need at least one checkpoint")
    controls = {
        "sample_missing": ("sample", 0, None),
        "wrong_write_key": ("sample", 0, {"key": -1}),
        "wrong_read_path": ("sample", 1, {"read_path": "local"}),
        "wrong_amount": ("sample", 2, {"amount": 0}),
        "write_latency": ("sample", 0, {"ack_latency_ns": 0}),
        "non_monotonic_time": ("sample", 1, {"received_ns": -1}),
        "term_jump": ("sample", 1, {"term": 99_999_999}),
        "missing_trigger": ("checkpoint_rpc", 0, None),
        "moved_trigger": ("checkpoint_rpc", 0, {"after_pair": -1}),
        "missing_restart": ("frontier", -1, None),
        "missing_replica": ("frontier", 1, {"voters": []}),
        "replay_different_result": ("replay", 0, {"replay": {}}),
        "missing_verification": ("verified", 0, None),
        "bad_digest": ("verified", 0, {"digest": "broken"}),
        "wrong_throughput": ("verified", 0, {"summary": dict(
            original[-1]["summary"], foreground_ops_per_s=1e12)}),
    }
    for name, (event, pos, changes) in controls.items():
        data = copy.deepcopy(original)
        index = [i for i, row in enumerate(data) if row["event"] == event][pos]
        if changes is None:
            data.pop(index)
        else:
            data[index].update(changes)
        try:
            verify(data)
        except RuntimeError:
            continue
        raise RuntimeError(f"observer accepted {name}")
    # Unit cases for arithmetic; never fed to the performance reporter.
    check(dist(range(1,1001)) == dict(n=1000, p50_ns=500, p95_ns=950, p99_ns=990,
                                     p99_9_ns=999, max_ns=1000), "nearest rank")
    bounded = construction([dict(kind="write", ack_ns=t) for t in (108,113,116,119,123,128)],
                           [dict(start_ns=100, received_ns=104, status=dict(now_ns=0))],
                           [dict(build_start_ns=10, build_end_ns=20)])
    check(bounded["acks_during_build"]["write"] == dict(definite=2, possible_including_definite=4),
          "clock uncertainty must not count possible-only ACKs as definite")
    print(json.dumps({"trace": args.trace.name, "observer_mutations_rejected": sorted(controls),
                      "nearest_rank": "passed", "uncertainty_bounds": "passed"}, sort_keys=True))


if __name__ == "__main__":
    main()
