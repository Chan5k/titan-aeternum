#!/usr/bin/env python3
"""Check G1 generation + prior cut traces against the local, test-hook executable.

No database invocation here. A PASS requires the separate native command log;
this process by itself cannot authenticate a capture or observe SIGKILL.
"""
import argparse
from copy import deepcopy
import json
from pathlib import Path

from archived_g1 import MANIFEST, negative, reconcile, sha
from verify import check, identical, Invalid, read, uint


def digest(path):
    return sha(path.read_bytes()).hex()


def checked_inputs(repo):
    manifest = repo / "evidence/velocity-group/g1/run.sha256"
    check(digest(manifest) == MANIFEST, "not the pinned G1 manifest")
    files = {}
    for entry in manifest.read_text().splitlines():
        expected, name = entry.split("  ", 1)
        if not name.startswith("evidence/"):
            check(digest(repo / name) == expected, f"source changed: {name}")
        files[name] = expected
    return files


def cut_checks(cuts, binary):
    check(identical(cuts[0], dict(check="executable", hooks_expected=True,
                                 instrumented_cuts=True, sha256=binary)), "wrong cuts binary")
    cases = [("native-kill", "collect"), ("native-kill", "journal"),
             ("native-kill", "durable"), ("native-fail-stop", "journal"),
             ("native-fail-stop", "durable")]
    check([(r["check"], r["cut"]) for r in cuts[1:-1]] == cases
          and cuts[-1] == dict(check="complete", result="pass"), "prior cuts schedule")
    for record in cuts[1:-1]:
        journal, engine = record["journal"], record["engine"]
        committed = int(record["cut"] != "collect")
        applied = int(record["cut"] == "durable")
        check(record["no_early_ack"] is True and uint(record["after_retry"]) == 10
              and uint(record["after_reopen"]) == 4 + 4 * committed
              and uint(record["before_retry"]) == 10 * committed, "cut retry")
        for state, base, n in [(journal, 4, committed), (engine, 3, applied)]:
            check(uint(state["frames"]) == n and uint(state["through"]) == base + n
                  and (uint(state["wal_bytes"]) > 0) == bool(n), "cut frontier")


def extra_checks(rows, header):
    check(identical(rows[0], header), "wrong G1 executable or driver")
    schedule = [("begin", None)]
    for case, gates, states in [("ack", 3, 1), ("journal", 1, 3), ("between", 2, 3),
                                ("durable", 3, 1)]:
        schedule += [("selected", case)] + [("silent-gate", case)] * gates
        if case == "ack":
            schedule += [("ack", None)]
        schedule += [("canonical", case)] * states + [("retry", case)] + [("canonical", case)] * 2
        if case == "ack":
            schedule += [("public-history", None)]
        schedule.append(("arm-pass", case))
    schedule.append(("complete", None))
    check([(r["check"], r.get("case")) for r in rows] == schedule, "G1 record order")
    for row in rows:
        if row["check"] == "selected":
            s = row["trace"]
            check(s["failure"] is None and s["cleanup_pending"] is False
                  and uint(s["capture_applied_index"]) == uint(s["prepublish_applied_index"]) == 132
                  and uint(s["capture_sequence"]) == uint(s["durable_sequence"]) ==
                  uint(s["checkpoint_sequence"]) == 133
                  and uint(s["capture_start_ns"]) <= uint(s["build_start_ns"]) <= uint(s["build_end_ns"])
                  <= uint(s["publish_start_ns"]) <= uint(s["publish_end_ns"]) <= uint(s["retire_start_ns"])
                  <= uint(s["retire_end_ns"]) <= uint(s["complete_ns"]), "checkpoint boundary")
        if row["check"] == "ack":
            metrics = row["metrics"]
            expected = dict(commands=12, engine_frames=2, journal_frames=1, frame_bytes=4096,
                            last_engine_sequence=135, last_index=144, last_journal_sequence=134,
                            max_commands=12, max_wait_us=0, sizes={"12": 1})
            check(all(identical(metrics[k], v) for k, v in expected.items()), "group split")


def extra_controls(rows, cuts, header):
    rejected = []
    for path, replacement, expected in [
        (("begin", "oracle_sha256"), "0" * 64, "wrong G1 executable"),
        (("selected", "trace", "durable_sequence"), 132, "checkpoint boundary"),
        (("ack", "metrics", "engine_frames"), 1, "group split"),
        (("native-kill", "no_early_ack"), False, "cut retry"),
        (("native-fail-stop", "journal", "frames"), 0, "cut frontier"),
    ]:
        r, c = deepcopy(rows), deepcopy(cuts)
        target = next(x for x in r + c if x["check"] == path[0])
        for key in path[1:-1]:
            target = target[key]
        check(not identical(target[path[-1]], replacement), "ineffective control")
        target[path[-1]] = replacement
        try:
            extra_checks(r, header)
            cut_checks(c, header["binary_sha256"])
        except Invalid as exc:
            check(expected in str(exc), f"wrong control failure: {exc}")
            rejected.append(".".join(path))
        else:
            raise RuntimeError(f"accepted corrupted {path}")
    return rejected


def inspect(repo, binary, example, native, prior):
    files = checked_inputs(repo)
    rows, cuts = list(read(native)), list(read(prior))
    header = dict(check="begin", mode="single voter, instrumented SIGKILL",
                  binary_sha256=digest(binary), oracle_sha256=digest(example),
                  driver_sha256=files["tests/velocity_group_generation_live.py"])
    check(digest(native) != files["evidence/velocity-group/g1/native.jsonl"],
          "archived native output is not fresh evidence")
    extra_checks(rows, header)
    cut_checks(cuts, header["binary_sha256"])
    answer = reconcile(rows)
    answer.update(scope="offline model of supplied hook traces; pair with native invocation evidence",
                  executables=header, native_sha256=digest(native), prior_sha256=digest(prior), prior_cuts=5,
                  corruptions_rejected=negative(rows) + extra_controls(rows, cuts, header))
    return answer


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("repo", "binary", "example", "native", "prior"):
        parser.add_argument(name, type=Path)
    print(json.dumps(inspect(**vars(parser.parse_args())), sort_keys=True))
