#!/usr/bin/env python3
"""Pair the one-voter client's observed RPCs with TITAN's native process log.

Run alongside (not instead of) the independent ledger oracle. Streaming,
bounded state. No TITAN code or imports; no device-level durability claim.
"""
from collections import Counter
import argparse
import gzip
import json
from itertools import groupby
from pathlib import Path


def check(ok, message):
    if not ok:
        raise ValueError(message)


def unique(pairs):
    result = dict(pairs)
    check(len(result) == len(pairs), "duplicate JSON key")
    return result


def rows(path):
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt", encoding="utf-8") as audit:
        for line in iter(lambda: audit.readline(1 << 20), ""):
            check(line.endswith("\n"), "oversize or truncated record")
            yield json.loads(line, object_pairs_hook=unique)


def records(folder):
    log = folder / "native.log.gz"
    return rows(folder / "events.jsonl.gz"), rows(log if log.exists() else folder / "native.log")


def witness(log, counts):
    for line in log:
        event = line["kind"]
        check(line["node"] == 1, "wrong native voter")
        counts[event] += 1
        if event in {"startup", "commit"}:
            yield line
        else:
            check(event in {"listen", "role", "snapshot-compacted", "checkpoint"},
                  f"unexpected native event: {event}")


def block_type(e):
    return e["kind"], e.get("batch") if e["kind"] == "op" else None


def verify(events, log):
    native = Counter()
    commits = witness(log, native)
    timings = {}
    stats = Counter()
    all_sizes = Counter()
    labels = Counter()
    by_phase = Counter()
    proc = Counter()
    sizes = Counter()
    frontier = boot = attempt = fresh = batch = 0
    run = next(events)
    check(run["kind"] == "run" and run["voter_count"] == 1, "not a single-voter run")
    check(run["config"]["TITAN_GROUP_MAX_COMMANDS"] == "8", "incorrect configuration")
    complete = None
    load = []
    before_reopen = None
    for (kind, _), segment in groupby(events, key=block_type):
        check(complete is None, "events after completion")
        if kind == "op":
            entries = []
            for item in segment:
                check(len(entries) < 8, "oversize batch")
                entries.append(item)
            batch += 1
            floor = frontier
            nonces = []
            for item in entries:
                attempt += 1
                check(item["seq"] == attempt and item["batch"] == batch, "noncontiguous attempts")
                request, response = item["request"], item["response"]
                check(response["term"] == boot, "client term mismatch")
                proc["requests"] += 1
                proc["rejected"] += response["ok"] is False
                label = item["label"]
                by_phase[item["phase"]] += 1
                if item["phase"] == "load":
                    labels[label] += 1
                if request["type"] == "query":
                    check(response["index"] == floor and response["read_path"] == "quorum",
                          "quorum frontier mismatch")
                    proc["indexed"] += label in {"point", "secondary"}
                    proc["aggregate"] += label == "aggregate"
                    continue
                rid = request.get("guarded_request_id")
                if rid:
                    proc["guarded"] += 1
                if label in {"insert", "add", "delete", "retag", "unique"}:
                    nonce = rid.split(".")[-1]
                    check(nonce[:16] == f"{run['seed']:016x}" and
                          rid.startswith(f"r1.{floor + 32}."), "new receipt seed/deadline mismatch")
                    nonces.append(int(nonce[16:], 16))
            check(sorted(nonces) == list(range(fresh + 1, fresh + 1 + len(nonces))),
                  "fresh receipt sequence mismatch")
            fresh += len(nonces)
            writes = [e for e in entries if e["request"]["type"] == "sql"]
            check(not writes or len(writes) == len(entries), "mixed batch")
            group_end = frontier
            for item in sorted(writes, key=lambda x: x["response"]["index"]):
                frontier += 1
                verb = item["request"]["sql"].split()[0]
                reply = item["response"]
                line = next(commits, None)
                action = "applied" if reply["ok"] is True else "rejected"
                check(line and line["kind"] == "commit" and line["term"] == boot and
                      line["role"] == "leader" and reply["index"] == frontier and
                      line["detail"] == f"#{frontier} {verb} {action}", f"native slot mismatch at {frontier}")
                proc["slots"] += 1
                if frontier > group_end:
                    group_end = line["commit"]
                    check(frontier <= group_end <= floor + len(writes), "impossible committed frontier")
                    width = group_end + 1 - frontier
                    if width > 1:
                        sizes[str(width)] += 1
                        all_sizes[str(width)] += 1
                check(line["commit"] == group_end, "inconsistent grouped frontier")
            continue

        for e in segment:
            check(complete is None, "duplicate completion")
            phase = e["phase"]
            if kind == "election":
                boot += 1
                # A quiescent kill with all replies received: no lost or extra slots.
                initial, noop = next(commits, None), next(commits, None)
                check(initial and initial["kind"] == "startup" and initial["commit"] == frontier and
                      initial["term"] == boot - 1 and initial["role"] == "follower",
                      "incorrect reopened frontier")
                frontier += 1
                check(noop and noop["kind"] == "commit" and noop["term"] == boot == e["term"] == e["boot_id"]
                      and noop["commit"] == frontier == e["index"] and
                      noop["detail"] == f"#{frontier} noop applied", "election noop mismatch")
                sizes.clear()
                proc.clear()
                proc["slots"] = 1
            elif kind == "sample":
                st = e["status"]
                check(st["term"] == boot == e["boot_id"] and
                      st["commit_index"] == st["applied_index"] == st["last_log_index"] == frontier,
                      "sample frontier mismatch")
                m, engine, groups = st["metrics"], st["engine"], st["group_commit"]
                check(m["sql_requests"] == m["sql_completed"] == proc["requests"] and
                      m["sql_errors"] == proc["rejected"] and m["sql_timeouts"] == 0 and
                      m["applied"] == proc["slots"], "native request totals mismatch")
                check(engine["incremental_sql"] and engine["incremental_metadata"] is (boot > 1),
                      "metadata migration not demonstrated")
                if before_reopen is not None and before_reopen[0] != boot:
                    check(before_reopen[1] == engine["data_sha256"], "reopen hash mismatch")
                before_reopen = (boot, engine["data_sha256"])
                check(groups["sizes"] == dict(sizes) and sum(sizes.values()) == groups["journal_frames"]
                      and sum(n * int(k) for k, n in sizes.items()) == groups["commands"]
                      and groups["singletons"] + groups["commands"] == proc["guarded"],
                      "native group histogram mismatch")
                check(st["parallel_reads"]["submitted"] == st["parallel_reads"]["completed"] == proc["indexed"]
                      and engine["prepared_reads"]["aggregates"] == proc["aggregate"],
                      "read-path totals mismatch")
                if phase == "load":
                    load.append(st)
                if phase == "drain":
                    check(st["maintenance"]["published"] > 0, "missing publication")
                    stats["drain"] += 1
                stats[kind] += 1
            elif kind == "recovery":
                check(phase not in timings and e["label"] == "spawn_to_first_quorum_read"
                      and e["end_ns"] > e["start_ns"], "wrong recovery event")
                timings[phase] = e["end_ns"] - e["start_ns"]
            elif kind == "migration":
                check(e["returncode"] == 0 and boot == 1, "failed offline metadata migration")
                stats[kind] += 1
            elif kind == "window":
                cycles = e["cycles"]
                check(cycles > 0 and e["end_ns"] - e["start_ns"] >= run["seconds"] * 10**9,
                      "incomplete wall interval")
                stats[kind] += 1
            elif kind == "complete":
                complete = e
            else:
                check(kind == "manual_checkpoint" and e["response"]["ok"] is True,
                      "unknown control or failed request")
    check(not next(commits, None), "unmatched native slots")
    check(complete and complete["operations"] == attempt and complete["applied_index"] == frontier
          and complete["data_sha256"] == before_reopen[1], "incomplete native trace")
    check(stats["drain"] == 2 and stats["window"] == stats["migration"] == 1 and
          native["startup"] == native["listen"] == native["role"] == boot == 3 and
          set(timings) == {"migration", "restart"} and
          set(by_phase) == {"baseline", "migration", "warmup", "load", "drain", "restart"},
          "incomplete checkpoint or phase evidence")
    tx = (cycles + 15) // 16
    commits_count = (cycles + 31) // 32
    schema = (cycles + 127) // 128
    expected = Counter(add=cycles*5, insert=cycles, unique=cycles, retag=cycles,
                       point=cycles*4 + tx*2, secondary=cycles*3, aggregate=cycles*2,
                       delete=cycles, retry=cycles, retry_unique=cycles, expired=cycles,
                       begin=tx, private_add=tx, private_read=tx, snapshot=tx,
                       commit=commits_count, rollback=tx-commits_count, create_aux=schema,
                       drop_aux=schema)
    check(expected == labels and complete["cycles"] == cycles, "workload composition mismatch")
    check(len(load) >= 2 and
          load[-1]["group_commit"]["commands"] > load[0]["group_commit"]["commands"]
          and load[-1]["engine"]["prepared_reads"]["hits"] > load[0]["engine"]["prepared_reads"]["hits"],
          "missing native paths during load")
    return dict(binary_sha256=run["binary_sha256"], runner_sha256=run["runner_sha256"],
                operation_counts_by_phase=by_phase, load_labels=labels, native_events=native,
                all_group_sizes=all_sizes, all_fresh_receipts=fresh, status_observations=stats["sample"],
                final_index=frontier, first_quorum_ns=timings)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    args = parser.parse_args()
    print(json.dumps(verify(*records(args.folder)), indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
