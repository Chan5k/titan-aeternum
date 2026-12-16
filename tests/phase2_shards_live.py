"""Live adversarial checks only. Run via tools/phase2_shards_cluster.py."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import json
import os
import random
import signal
import subprocess
import sys
import threading
import time

from phase2_shards import (ABORTED, COMMIT, COMMITTED, PREPARING, DATA, GROUPS, Group,
                           Ledger, MAX, check)

OPENING = {i: 100000 + (i * 13) for i in range(1, 17)}
CUTS = ("intent", "prepared1", "prepared2", "decision", "applied1", "applied2")
TAIL = ("restart-during-commit", 2, 1, 102)


def emit(case, **data):
    print(json.dumps({"case": case, **data}), flush=True)


def post(reference, src, dst, cents):
    check(reference[src] >= cents, "Overdraft in independent model")
    reference[src] -= cents
    reference[dst] += cents


def expect_error(kind, run):
    try:
        run()
    except kind:
        return
    raise AssertionError(f"Expected {kind.__name__}")


def inspect_groups():
    groups = {g: Group(g) for g in GROUPS}
    until = time.monotonic() + 30
    while time.monotonic() < until:
        evidence = {}
        try:
            for g, cluster in groups.items():
                replicas = {}
                for i in (1, 2, 3):
                    a = cluster._rpc(i, {"type": "status"})["result"]
                    check(a["id"] == i, "Wrong voter")
                    digest = a["engine"]["data_sha256"]
                    check(len(digest) == 64 and int(digest, 16) != 0, "Missing digest")
                    replicas[i] = {"role": a["role"], "term": a["term"], "commit": a["commit_index"],
                                   "applied": a["applied_index"], "sha256": digest}
                evidence[g] = replicas
        except OSError:
            time.sleep(.15)
            continue
        def coherent(nodes):
            return (sum(n["role"] == "leader" for n in nodes) == 1
                    and len({(n["term"], n["commit"], n["applied"], n["sha256"]) for n in nodes}) == 1
                    and all(n["commit"] == n["applied"] > 0 for n in nodes))
        if all(coherent(nodes.values()) for nodes in evidence.values()):
            check(len({rep[1]["sha256"] for rep in evidence.values()}) == 3, "Groups not distinct")
            emit("nine-voter-convergence", groups=evidence)
            return
        time.sleep(.15)
    raise RuntimeError(f"No convergence: {evidence}")


def cut_process(phase, ref):
    def kill(stage, info):
        if stage == phase:
            emit("process-cut", stage=stage, details=info, pid=os.getpid())
            os.kill(os.getpid(), signal.SIGKILL)
    db = Ledger(kill)
    if phase in ("copied", "published"):
        db.move(4, 1)
    else:
        db.transfer(ref, 2, 1, 102)
    raise AssertionError("Cut not reached")


def crash(stage, ref):
    child = subprocess.run([sys.executable, __file__, "cut", stage, ref], capture_output=True, text=True)
    check(child.returncode == -signal.SIGKILL, (child.returncode, child.stderr))
    event = json.loads(child.stdout)
    check(event["stage"] == stage, "Process exited at wrong event")
    print(child.stdout, end="", flush=True)


def crash_matrix(db, expected):
    for i, stage in enumerate(CUTS):
        ref = f"window-{stage}"
        crash(stage, ref)
        # Privileged test-only observation of physical state, never exposed by the API.
        actual = db._lookup(ref)
        check(actual.phase == (PREPARING if i < 3 else COMMIT), "Unexpected decision")
        routes = db._routes()
        src = db._row(routes[2], 2)
        dst = db._row(routes[1], 1)
        check(bool(src[2]) == (1 <= i < 4) and bool(dst[2]) == (2 <= i < 5),
              "Incorrect durable reservations")
        check(src[0] == expected[2] - 102 * (i >= 4) and dst[0] == expected[1] + 102 * (i >= 5),
              "Unexpected physical install stage")
        if i >= 3:
            post(expected, 2, 1, 102)
        check(db.snapshot() == expected, "Partial outcome leaked to reader")
        state = "aborted" if i < 3 else "committed"
        answer = db.transfer(ref, 2, 1, 102)
        check(answer["state"] == state and answer["ticket"] == actual.ticket,
              "Retry changed decision")
        expect_error(ValueError, lambda: db.transfer(ref, 2, 1, 103))
        # Replay an old PREPARE against an unprepared aborted leg, with a new SQL
        # request_id. The durable per-wallet fence, not transport dedup, must stop it.
        if stage == "prepared1":
            old = db._row(routes[1], 1)
            expect_error(RuntimeError, lambda: db._prepare(routes[1], 1, old[0], old[0] + 102, actual.ticket))
            check(db._row(routes[1], 1) == old, "Stale packet resurrected reservation")
        emit("resolved", ref=ref, decision=state, before_repair=[src, dst], snapshot=expected)


def delayed_intent(db, expected):
    # A dead writer sent this INSERT before its death; force delivery AFTER
    # recovery looked for incomplete work. The candidate must collide (not skip).
    receipt = {}
    def late_insert(stage, event):
        if stage == "after_recovery":
            receipt.update(event)
            db.cat.sql("INSERT INTO receipts VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                       event["ticket"], "late-intent", 2, 1, 13, expected[2], expected[1], PREPARING)
    expect_error(RuntimeError, lambda: Ledger(late_insert).transfer("racing", 2, 1, 50))
    check(db._lookup("late-intent").ticket == receipt["ticket"] and not db._lookup("racing"),
          "Ticket collision not fenced")
    check(db.snapshot() == expected and db.receipt("late-intent")["state"] == "aborted",
          "Delayed intent broke recovery")
    emit("late-intent-fenced", ticket=receipt["ticket"])


def migration_matrix(db, expected):
    crash("copied", "move")
    check(db.placement()[4] == "east" and db.snapshot() == expected, "Orphan became visible")
    copied = threading.Event()
    release = threading.Event()
    def pause(stage, info):
        if stage == "copied":
            copied.set()
            check(release.wait(30), "Migration barrier timed out")
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(Ledger(pause).move, 4, 1)
        try:
            check(copied.wait(30), "Copy never reached barrier")
            check(db.transfer("during-copy", 4, 3, 73)["state"] == "committed", "Online transfer")
            post(expected, 4, 3, 73)
            check(db.snapshot() == expected, "Active copy affected read")
        finally:
            release.set()
        rejected = future.result()
        check(not rejected["moved"] and db.placement()[4] == "east", "Lost concurrent write")
    crash("published", "move")
    check(db.placement()[4] == "west" and db.snapshot() == expected, "Lost publication")
    installed = db.move(4, 0)
    check(installed["moved"] and db.snapshot() == expected, "Relocation back was lossy")
    # Same physical owner as at startup, different generation. Reusing the stale
    # origin copy here would resurrect pre-transfer balances.
    check(db.balance(4) == expected[4], "ABA slot relocation")
    emit("logical-bucket-moves", rejected=rejected, returned=installed, snapshot=expected)


def workload(seed, n):
    rng = random.Random(seed)
    tasks = []
    for i in range(n):
        src, dst = rng.sample(list(OPENING), 2)
        tasks.append((f"payment-{i}", src, dst, rng.randint(1, 50)))
    return tasks


def concurrent(db, expected, seed, n):
    tasks = workload(seed, n)
    jobs = []
    for i, task in enumerate(tasks):
        jobs.append(task)
        if i % 4 == 0:
            jobs.extend([None, task])
    def run(job):
        router = Ledger()
        start = time.monotonic_ns()
        answer = router.transfer(*job) if job else router.snapshot()
        return (job, start, time.monotonic_ns(), answer)
    started = time.monotonic()
    with ThreadPoolExecutor(max_workers=6) as pool:
        observations = list(pool.map(run, jobs))
    seconds = time.monotonic() - started
    # Verify a concrete serial witness using actual durable ticket order, not
    # merely a conserved sum or the participants' own notion of success.
    orders = {}
    seen = {}
    for job, begin, end, result in observations:
        if job:
            check(result["state"] == "committed", result)
            key = result["ticket"]
            check(seen.setdefault(job[0], key) == key and orders.setdefault(key, job) == job,
                  "Duplicate receipt mismatch")
    check(len(orders) == n, "Lost or extra transfers")
    states = [expected.copy()]
    rank = {}
    for i, (ticket, (ref, src, dst, cents)) in enumerate(sorted(orders.items()), 1):
        post(expected, src, dst, cents)
        rank[ref] = i
        states.append(expected.copy())
    first = {t: min(b for j, b, _, _ in observations if j == t) for t in tasks}
    reads = []
    for job, begin, end, result in observations:
        # Treat concurrent duplicate calls as one operation which starts at
        # the earliest attempt and must complete by the earliest success.
        lower = max([0] + [rank[t[0]] for t, _, fin, _ in observations if t and fin < begin])
        upper = min([n] + [rank[t[0]] - 1 for t in tasks
                           if first[t] > end])
        if not job:
            candidates = [i for i in range(lower, upper + 1) if states[i] == result]
            check(bool(candidates), f"Reader observed no legal serial prefix: {result}")
            reads.append((begin, end, candidates))
        elif begin == first[job]:
            check(lower < rank[job[0]] <= upper, "Durable order violated real time")
    ordered_reads = []
    for begin, end, candidates in sorted(reads, key=lambda x: x[1]):
        earliest = max([0] + [p for fin, p in ordered_reads if fin < begin])
        choices = [c for c in candidates if c >= earliest]
        check(choices, "Read history reversed real time")
        ordered_reads.append((end, min(choices)))
    check(db.snapshot() == expected, "Final independent balance mismatch")
    totals = db.snapshot(totals=True)
    check(totals["cents"] == sum(expected.values()) and all(
        totals["groups"][group] == {
            "count": sum(1 for acct in expected if acct % 2 == i),
            "cents": sum(v for a, v in expected.items() if a % 2 == i)}
        for i, group in enumerate(DATA)), "Distributed aggregate mismatch")
    emit("concurrent", seed=seed, unique=n, requests=len(jobs), threads=6,
         elapsed_seconds=seconds, cross_shard=sum(s % 2 != d % 2 for _, s, d, _ in tasks),
         duplicate_requests=len(jobs)-len(reads)-n, read_prefixes=[p for _, p in ordered_reads],
         totals=totals, history=observations, snapshot=expected)


def main():
    mode, *args = sys.argv[1:]
    db = Ledger()
    if mode == "cut":
        return cut_process(*args)
    if mode in ("bootstrap", "initial"):
        db.bootstrap(OPENING)
        check(db.snapshot() == OPENING, "Bootstrap/routing mismatch")
        if mode == "bootstrap":
            return
        emit("initialized", placement=db.placement(), totals=db.snapshot(totals=True))
        inspect_groups()
        expect_error(ValueError, lambda: db.transfer("overdraft", 2, 1, MAX))
        expect_error(ValueError, lambda: db.transfer("negative", 2, 1, -3))
        expect_error(ValueError, lambda: db.transfer("same", 1, 1, 3))
        expect_error(KeyError, lambda: db.transfer("absent", 1, 199, 101))
        expected = OPENING.copy()
        crash_matrix(db, expected)
        delayed_intent(db, expected)
        migration_matrix(db, expected)
        concurrent(db, expected, *map(int, args))
        crash("applied1", TAIL[0])
        check(db._lookup(TAIL[0]).phase == COMMIT, "Lost restart witness")
        return
    if mode == "unavailable":
        check(db._lookup(TAIL[0]).phase == COMMIT, "Decision did not survive restart")
        started = time.monotonic()
        try:
            db.balance(2)  # East alone can serve this, but west has no quorum.
        except TimeoutError as e:
            check(str(e).startswith("west:"), "Failure happened on wrong participant")
            emit("read-refused-with-missing-quorum", error=str(e), seconds=time.monotonic()-started)
            return
        raise AssertionError("Incomplete transfer visible while west has no quorum")
    check(mode in ("recovery", "restart"), "Unknown mode")
    seed, n = map(int, args)
    expected = OPENING.copy()
    for _ in range(3):
        post(expected, 2, 1, 102)
    post(expected, 4, 3, 73)
    for _, src, dst, cents in workload(seed, n):
        post(expected, src, dst, cents)
    post(expected, *TAIL[1:])
    check(db.snapshot() == expected, "Recovery disagrees with all acknowledged transfers")
    check(db.transfer(*TAIL)["state"] == "committed" and db.snapshot() == expected, "Duplicate on retry")
    # Inspect the complete durable history; ensure no missing or unexpected decision.
    receipts = db.cat.read("SELECT ticket, ref, src, dst, cents, phase FROM receipts ORDER BY ticket")
    known = {f"window-{stage}": (2, 1, 102, ABORTED if i < 3 else COMMITTED)
             for i, stage in enumerate(CUTS)}
    known.update({ref: (s, d, c, COMMITTED) for ref, s, d, c in workload(seed, n)})
    known["late-intent"] = (2, 1, 13, ABORTED)
    known["during-copy"] = (4, 3, 73, COMMITTED)
    known[TAIL[0]] = (*TAIL[1:], COMMITTED)
    check(len(receipts) == len(known) and {r[1]: tuple(r[2:]) for r in receipts} == known,
          "Missing, duplicated, mutated or unresolved receipt")
    emit(mode, snapshot=expected, receipts=receipts, totals=db.snapshot(totals=True))
    inspect_groups()


if __name__ == "__main__":
    main()
