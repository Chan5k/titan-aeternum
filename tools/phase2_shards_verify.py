"""Independent offline verifier for the multi-Raft ledger transcript.

Reads JSONL, never imports the router, never talks to Docker. This detects
inconsistencies and missing evidence, not malicious fabrication of a whole run.
"""
from collections import Counter
import copy
from hashlib import sha256
import json
from pathlib import Path
import random
import re
import sys


def require(value, message):
    if not value:
        raise ValueError(message)


def debited(balances, src, dst, cents):
    x = balances.copy()
    require(src != dst and 0 < cents <= x[src], "invalid amount")
    x[src] -= cents
    x[dst] += cents
    return x


def balances(entry):
    return {int(a): b for a, b in entry.items()}


def totals(event, current):
    groups = {name: {"count": sum(1 for a in current if a % 2 == i),
                     "cents": sum(v for a, v in current.items() if a % 2 == i)}
              for i, name in enumerate(("east", "west"))}
    require(event["totals"] == {"groups": groups, "cents": sum(current.values())}, "bad aggregate")


def validate(rows):
    meta, *events = rows
    require(re.fullmatch("titan-p2-shards-[0-9a-f]{16}", meta["project"]), "unrecognized project")
    native = "binary" in meta
    executables = ("binary",) if native else ("image", "runner")
    launcher = "phase2_shards_native.py" if native else "phase2_shards_cluster.py"
    require(all(re.fullmatch("sha256:[0-9a-f]{64}", meta[key]) for key in executables),
            "unidentified binary or image")
    root = Path(__file__).resolve().parents[1]
    require(meta["sha256"] == {p.name: sha256(p.read_bytes()).hexdigest() for p in
           (root/"tools"/"phase2_shards.py", root/"tools"/launcher,
            root/"tests"/"phase2_shards_live.py")}, "code changed since run")
    cases = [e["case"] for e in events]
    pattern = (["initialized", "nine-voter-convergence"] + ["process-cut", "resolved"]*6 +
               ["late-intent-fenced", "process-cut", "process-cut", "logical-bucket-moves",
                "concurrent", "process-cut", "read-refused-with-missing-quorum",
                "recovery", "nine-voter-convergence", "restart", "nine-voter-convergence"])
    require(cases == pattern, "missing or reordered events")
    histories = [e["groups"] for e in events if e["case"] == "nine-voter-convergence"]
    last = {}
    for groups in histories:
        require(set(groups) == {"east", "west", "catalog"}, "missing group")
        for group, voters in groups.items():
            require(set(voters) == {"1", "2", "3"}, "missing voter")
            nodes = list(voters.values())
            require(Counter(n["role"] for n in nodes) == {"leader": 1, "follower": 2},
                    "wrong election outcome")
            state = {(n["term"], n["commit"], n["applied"], n["sha256"]) for n in nodes}
            require(len(state) == 1, "nonconverged replica")
            term, commit, applied, digest = state.pop()
            prev_term, prev_commit = last.get(group, (0, 0))
            require(term > prev_term and commit == applied > prev_commit and
                    re.fullmatch("[0-9a-f]{64}", digest) and int(digest, 16), "invalid progress")
            last[group] = term, commit
        require(len({v["1"]["sha256"] for v in groups.values()}) == 3, "identical groups")
    current = {i: 100000 + (i*13) for i in range(1, 17)}
    require(events[0]["placement"] == {str(i): ("west" if i%2 else "east") for i in range(8)},
            "unexpected placement")
    totals(events[0], current)
    expected = {}
    for i, stage in enumerate(("intent", "prepared1", "prepared2", "decision", "applied1", "applied2")):
        cut, report = events[2+2*i:4+2*i]
        ref, ticket = "window-" + stage, i+1
        require(cut["stage"] == stage and cut["details"] ==
                {"ref": ref, "ticket": ticket, "state": "preparing" if i < 3 else "commit"},
                "missing decision window")
        left, right = report["before_repair"]
        expected_hold_s = ticket if 1 <= i < 4 else 0
        expected_hold_d = ticket if 2 <= i < 5 else 0
        require(left == [current[2] - 102*(i >= 4), ticket if i >= 1 else ticket-1,
                         expected_hold_s, current[2]-102 if expected_hold_s else 0]
                and right == [current[1] + 102*(i >= 5), ticket if i >= 2 else ticket-1,
                              expected_hold_d, current[1]+102 if expected_hold_d else 0],
                "unexpected physical state at process cut")
        if i >= 3:
            current = debited(current, 2, 1, 102)
        require(report["ref"] == ref and report["decision"] == ("aborted" if i < 3 else "committed")
                and balances(report["snapshot"]) == current, "invalid recovery state")
        expected[ticket] = [ref, 2, 1, 102, 4 if i < 3 else 3]
    require(events[14]["ticket"] == 7, "late intent regression")
    expected[7] = ["late-intent", 2, 1, 13, 4]
    expected[8] = ["during-copy", 4, 3, 73, 3]
    current = debited(current, 4, 3, 73)
    move = events[17]
    require([events[k]["stage"] for k in (15, 16)] == ["copied", "published"] and
            not move["rejected"]["moved"] and move["returned"] ==
            {"moved": True, "slot": 4, "group": "east", "count": 2} and
            balances(move["snapshot"]) == current, "migration invariant")
    run = events[18]
    n = run["unique"]
    rng = random.Random(run["seed"])
    jobs = []
    for i in range(n):
        src, dst = rng.sample(list(current), 2)
        jobs.append([f"payment-{i}", src, dst, rng.randint(1, 50)])
    requests = run["history"]
    require(n >= 1 and len(requests) == run["requests"] == n + 2*((n+3)//4), "missing operations")
    require(run["cross_shard"] == sum(s % 2 != d % 2 for _, s, d, _ in jobs)
            and run["duplicate_requests"] == (n+3)//4, "incorrect request counts")
    require(Counter(tuple(j) for j, _, _, _ in requests if j)
            == Counter(map(tuple, jobs + jobs[::4])), "trace differs from seeded workload")
    windows = {}
    scans = []
    for job, start, end, result in requests:
        require(start < end, "invalid invocation window")
        if not job:
            scans.append((start, end, balances(result)))
            continue
        key = result["ticket"]
        require(key in range(9, n+9) and result["ref"] == job[0] and result["state"] == "committed",
                "bad client acknowledgment")
        require(expected.setdefault(key, job + [3]) == job + [3], "ticket assigned twice")
        a, b = windows.get(key, (start, end))
        windows[key] = (min(a, start), min(b, end))
    require(len(windows) == n, "bad ticket count")
    prefixes = {8: current}
    earliest = 0
    for ticket, (start, end) in sorted(windows.items()):
        earliest = max(start, earliest)
        require(earliest <= end, "no real-time serial order")
        current = debited(current, *expected[ticket][1:4])
        prefixes[ticket] = current
    # Match each observed balance vector to the earliest feasible prefix in
    # real time, independent of the test driver's reported prefix choices.
    verified = []
    for start, end, vector in sorted(scans, key=lambda it: it[1]):
        low = max([8] + [k for k, (_, b) in windows.items() if b < start]
                  + [p for b, p in verified if b < start])
        high = min([n+8] + [k-1 for k, (a, _) in windows.items() if a > end])
        candidates = [i for i in range(low, high+1) if vector == prefixes[i]]
        require(candidates, "nonserializable account snapshot")
        verified.append((end, min(candidates)))
    require([p-8 for _, p in verified] == run["read_prefixes"] and
            balances(run["snapshot"]) == current, "witness or balance mismatch")
    totals(run, current)
    require(events[19]["stage"] == "applied1" and events[19]["details"] ==
            {"ticket": n+9, "ref": "restart-during-commit", "state": "commit"}
            and events[20]["error"].startswith("west:"), "no blocked half-commit witness")
    current = debited(current, 2, 1, 102)
    expected[n+9] = ["restart-during-commit", 2, 1, 102, 3]
    for after in (events[21], events[23]):
        totals(after, current)
        require(after["receipts"] == [[i, *r] for i, r in sorted(expected.items())]
                and balances(after["snapshot"]) == current, "bad restart ledger")
    return {executables[0]: meta[executables[0]], "unique_concurrent_transfers": n, "cross_shard": run["cross_shard"],
            "concurrent_snapshots": len(scans), "verified_receipts": len(expected),
            "total_cents": sum(current.values()), "coordinator_kills": cases.count("process-cut")}


def main():
    raw = Path(sys.argv[1]).read_bytes()
    text = raw.decode("utf-16" if raw.startswith((b"\xff\xfe", b"\xfe\xff")) else "utf-8-sig")
    rows = [json.loads(line) for line in text.splitlines() if line.strip()]
    summary = validate(rows)
    def mutate_scan(data):
        scan = next(r for r in data[19]["history"] if r[0] is None)
        scan[3]["1"] += 1
        scan[3]["2"] -= 1
    mutations = [
        lambda d: d.pop(3),
        lambda d: d[2]["groups"]["west"]["3"].pop("sha256"),
        lambda d: d[12]["before_repair"][1].__setitem__(2, 0),
        lambda d: d[18]["rejected"].__setitem__("moved", True),
        lambda d: d[19].__setitem__("cross_shard", -1),
        mutate_scan,
        lambda d: d[22]["receipts"].pop(),
        lambda d: d[24]["snapshot"].__setitem__("2", 0),
    ]
    for mutate in mutations:
        copy_rows = copy.deepcopy(rows)
        mutate(copy_rows)
        try:
            validate(copy_rows)
        except (ValueError, KeyError):
            continue
        raise RuntimeError("negative control escaped verification")
    print(json.dumps({**summary, "rejected_negative_controls": len(mutations)}))


if __name__ == "__main__":
    main()
