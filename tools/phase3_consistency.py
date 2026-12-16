"""Finite transition-system checker and projection of TITAN ledger traces.

No network, engine imports, randomness or assert-based gates. The mutants only
modify these reference specifications, never the TITAN implementation.
"""
from __future__ import annotations

import argparse
import hashlib
import json
from collections import defaultdict, deque
from pathlib import Path
from typing import NamedTuple


def require(condition, message):
    if not condition:
        raise ValueError(message)


class Reach:
    """Breadth-first search to a fixed point with shortest violating traces."""
    def __init__(self, initial, successors, invariant, mutant=None):
        self.parents = {initial: None}
        self.edges = defaultdict(list)
        self.witness = None
        queue = deque([initial])
        while queue:
            s = queue.popleft()
            failed = invariant(s)
            if failed:
                actions = []
                cursor = s
                while self.parents[cursor] is not None:
                    cursor, label = self.parents[cursor]
                    actions.append(label)
                self.witness = dict(violated=failed, actions=actions[::-1], end=s._asdict())
                return
            for label, t in successors(s, mutant):
                if t == s:  # no-op retry, delay and loss are stutters
                    continue
                self.edges[s].append((label, t))
                if t not in self.parents:
                    require(len(self.parents) < 200_000, "state budget exceeded; inconclusive")
                    self.parents[t] = s, label
                    queue.append(t)

    def stats(self):
        require(not self.witness, f"violating execution: {self.witness}")
        return dict(states=len(self.parents), edges=sum(map(len, self.edges.values())))

    def must_reach(self, required, target, allowed):
        """Check AF(target) on non-stuttering paths restricted by allowed().
        Deadlocks outside target or infinite cycles avoiding target fail.
        """
        remaining = defaultdict(int)
        predecessors = defaultdict(list)
        done = set(s for s in self.parents if target(s))
        queue = deque(done)
        for s, edges in self.edges.items():
            for event, t in edges:
                if allowed(event):
                    predecessors[t].append(s)
                    remaining[s] += 1
        while queue:
            t = queue.popleft()
            for s in predecessors[t]:
                remaining[s] -= 1
                if remaining[s] == 0 and s not in done:
                    done.add(s)
                    queue.append(s)
        domain = {s for s in self.parents if required(s)}
        require(domain, "empty progress domain")
        require(not (domain - done), f"non-progress states: {len(domain - done)}")
        return len(domain)


class Read(NamedTuple):
    # Already a leader with a current-term commit. Four bits = other voters.
    higher: int = 0       # peer persisted a higher term; may no longer ack us
    newer_write: bool = False
    started: int = -1     # -1 pending, 0 overlaps a new write, 1 starts after
    applied: bool = False
    network: int = 0      # authentic, fresh ack sent (duplicates possible)
    voters: int = 0       # distinct accepted peers, excluding the leader
    counted: int = 0
    counted_rejection: bool = False
    returned: bool = False


def read_next(s, mutant):
    if s.returned:
        return
    for bit in (1, 2, 4, 8):
        peer = bit.bit_length() + 1
        if not (bit & s.higher):
            yield f"vote-new-term:{peer}", s._replace(higher=s.higher | bit)
    if s.higher.bit_count() >= 3 and not s.newer_write:
        yield "commit-new-value", s._replace(newer_write=True)
    if not s.applied:
        yield "apply-fence", s._replace(applied=True)
    if s.started < 0:
        yield "invoke-read", s._replace(started=int(s.newer_write))
        return
    if s.counted >= 2 and (s.applied or mutant == "skip-apply"):
        yield "serve-old-leader-value", s._replace(returned=True)
        return
    for bit in (1, 2, 4, 8):
        peer = bit.bit_length() + 1
        if not (s.higher & bit):
            yield f"probe-ack:{peer}", s._replace(network=s.network | bit)
        # Repeated delivery of a genuine packet. Also allow adversarial timing
        # of *previously valid* packets, never an impersonated majority.
        variants = (("fresh", bool(s.network & bit)), ("prior-context", True),
                    ("prior-term", True), ("negative", not (s.higher & bit or s.network & bit)))
        for kind, available in variants:
            if not available:
                continue
            if kind != "fresh" and mutant != "count-" + kind:
                continue
            if bit & s.voters and mutant != "count-duplicate":
                continue
            if s.counted < 2:
                yield f"deliver-{kind}:{peer}", s._replace(
                    voters=s.voters | bit, counted=s.counted + 1,
                    counted_rejection=s.counted_rejection or kind == "negative")


def read_bad(s):
    if s.returned and s.counted_rejection:
        return "quorum certificate includes a rejected probe"
    if s.returned and not s.applied:
        return "returned before applying the captured fence"
    if s.returned and s.started == 1:
        return "returned an old value after a newer write had already committed"



class Prefix(NamedTuple):
    # Three voters. Leader 1 has proposed x; only 2 may campaign next.
    logs: tuple = ("x", "", "")  # ghost logical prefix including snapshot
    compacted: int = 0
    promised: int = 0             # durable term-2 promises
    grants: int = 0
    committed: str = ""           # ghost, learned by any legitimate leader
    delayed: int = 0              # in-flight install from leader 1 to 2 or 3


def prefix_next(s, mutant):
    def replicate(i, text):
        rows = list(s.logs)
        rows[i] = text
        return s._replace(logs=tuple(rows))

    if not s.promised & 1:
        if s.committed == "" and s.logs.count("x") >= 2:
            yield "commit-term1", s._replace(committed="x")
        if s.committed == "x" and not s.compacted & 1:
            yield "compact-1", s._replace(compacted=s.compacted | 1)
        for i in (1, 2):
            flag = 1 << i
            if s.logs[i] == "" and not s.promised & flag:
                if s.compacted & 1:
                    yield f"stage-snapshot:{i+1}", s._replace(delayed=s.delayed | flag)
                else:
                    yield f"append-x:{i+1}", replicate(i, "x")
    for i in (1, 2):
        flag = 1 << i
        if s.delayed & flag:
            update = s
            if (not s.promised & flag and not s.logs[i]) or mutant == "rollback-install":
                update = replicate(i, "x")._replace(compacted=s.compacted | flag)
            yield f"deliver-snapshot:{i+1}", update._replace(delayed=s.delayed ^ flag)
    if not s.promised:
        yield "begin-term2", s._replace(promised=2, grants=2)
        return
    if not s.logs[1].endswith("y"):
        for i in (0, 2):
            flag = 1 << i
            if s.promised & flag:
                continue
            current = s.logs[i]
            if mutant == "ignore-snapshot-tail" and s.compacted & flag:
                current = ""
            grant = len(s.logs[1]) >= len(current) or mutant == "ignore-freshness"
            yield f"vote-request:{i+1}", s._replace(
                promised=s.promised | flag, grants=s.grants | (flag if grant else 0))
        if s.grants.bit_count() >= 2 or mutant == "minority-election":
            yield "elect-2-and-append-y", replicate(1, s.logs[1] + "y")
        return
    for i in (0, 2):
        if s.logs[i] != s.logs[1]:
            yield f"replicate-term2:{i+1}", replicate(i, s.logs[1])._replace(
                promised=s.promised | (1 << i))
    if s.logs.count(s.logs[1]) >= 2:
        yield "commit-term2", s._replace(committed=s.logs[1])


def prefix_bad(s):
    if s.logs[1].endswith("y") and not s.logs[1].startswith(s.committed):
        return "elected leader omitted a committed prefix"
    if s.committed and sum(log.startswith(s.committed) for log in s.logs) < 2:
        return "lost a quorum of durable committed prefixes"


class Tx(NamedTuple):
    # Single durable intent. ticket-relative participant states:
    # 0 untouched, 1 reserved, 2 abort-fenced, 3 commit-installed.
    recovering: bool = False
    sent: int = 0           # prepare-source, prepare-destination, commit CAS
    decision: str = "pending"
    first: str = "pending"  # specification-only ghost: first chosen decision
    src: int = 0
    dst: int = 0
    done: bool = False


def tx_next(s, mutant):
    if not s.recovering and not s.done:
        yield "coordinator-dies", s._replace(recovering=True)
    if s.decision == "pending" and not s.recovering:
        if s.src == 0:
            yield "send-prepare-source", s._replace(sent=s.sent | 1)
        elif s.dst == 0:
            yield "send-prepare-destination", s._replace(sent=s.sent | 2)
        else:
            yield "send-commit", s._replace(sent=s.sent | 4)
    if s.decision == "pending" and s.recovering:
        yield "recover-abort-CAS", s._replace(decision="abort", first="abort")
    if s.sent & 4 and (s.decision == "pending" or mutant == "overwrite-decision"):
        yield "commit-CAS", s._replace(decision="commit",
                                        first="commit" if s.first == "pending" else s.first)
    # A previous sender can still have queued duplicates after its process died.
    for field, bit in (("src", 1), ("dst", 2)):
        row = getattr(s, field)
        if s.sent & bit and (row == 0 or (row == 2 and mutant == "ignore-fence")):
            yield "deliver-prepare-" + field, s._replace(**{field: 1})
    if s.decision == "pending" or s.done:
        return
    goal = 3 if s.decision == "commit" else 2
    if s.src != goal:
        yield "resolve-source", s._replace(src=goal)
    elif s.dst != goal:
        yield "resolve-destination", s._replace(dst=goal)
        if mutant == "half-ack" and s.decision == "commit":
            yield "premature-final-receipt", s._replace(done=True)
    else:
        yield "final-receipt", s._replace(done=True)


def tx_bad(s):
    if s.decision != s.first:
        return "durable decision changed"
    if s.decision == "commit" and not (s.src in (1, 3) and s.dst in (1, 3)):
        return "committed without both reservations"
    if s.done:
        target = 3 if s.decision == "commit" else 2
        if (s.src, s.dst) != (target, target):
            return "final receipt exposes partial or resurrected participant"


class Move(NamedTuple):
    # One cutover and one transfer affecting its bucket; initial owner A.
    phase: str = "idle"
    epoch: int = 0
    checked_epoch: int = -1
    image: int = -1         # captured generation's version
    active: int = 0         # current visible version
    expected: int = 0       # ghost: version published by serialized transfer
    moved: bool = False


def move_next(s, mutant):
    if s.phase == "idle":
        yield "capture-source", s._replace(phase="copying", image=s.active)
    if s.phase == "copying":
        yield "copy-complete", s._replace(phase="copied")
    if s.phase == "copied":
        if s.image == s.active or mutant == "skip-revalidation":
            yield "gate-verify-and-send", s._replace(phase="guarded", checked_epoch=s.epoch)
        else:
            yield "reject-stale-copy", s._replace(phase="end")
    if s.phase == "guarded":
        yield "mover-dies-with-packet", s._replace(phase="delayed")
    if s.phase in ("guarded", "delayed"):
        if s.checked_epoch == s.epoch or mutant == "skip-epoch":
            yield "publish", s._replace(active=s.image, phase="end", moved=True)
        else:
            yield "fence-delayed-publication", s._replace(phase="end")
    if not s.expected and s.phase != "guarded":
        yield "gate-transfer", s._replace(active=1, expected=1, epoch=s.epoch + 1)


def move_bad(s):
    if s.active != s.expected:
        return "cutover discarded an acknowledged transfer"


def memberships():
    # Static quorum algebra only. Does not install configurations in TITAN.
    a, b = 0b00111, 0b11100
    old = {m for m in range(32) if (m & a).bit_count() >= 2}
    new = {m for m in range(32) if (m & b).bit_count() >= 2}
    joint = old & new
    counts, witnesses = {}, {}
    for label, x, y, safe in (("old-joint", old, joint, True),
                             ("new-joint", new, joint, True),
                             ("joint-joint", joint, joint, True),
                             ("skip-joint", old, new, False),
                             ("either-majority", old | new, old | new, False)):
        pairs = [(m, n) for m in sorted(x) for n in sorted(y)]
        disjoint = [(m, n) for m, n in pairs if m & n == 0]
        require(safe == (not disjoint), "unexpected quorum intersection " + label)
        counts[label] = dict(pairs=len(pairs), disjoint=len(disjoint))
        if disjoint:
            witnesses[label] = [[i + 1 for i in range(5) if row & (1 << i)]
                                for row in disjoint[0]]
    return dict(pairs=counts, disjoint_witnesses=witnesses,
                available_joint_masks=len(joint), total_availability_masks=32)


def check_model(start, relation, invariant, mutants):
    graph = Reach(start, relation, invariant)
    stats = graph.stats()
    controls = {}
    for mutant in mutants:
        altered = Reach(start, relation, invariant, mutant)
        require(altered.witness, f"mutation escaped: {mutant}")
        controls[mutant] = altered.witness
    return graph, dict(**stats, counterexamples=controls)


def models():
    read, rd = check_model(Read(), read_next, read_bad,
                           ("skip-apply", "count-prior-context", "count-prior-term",
                            "count-negative", "count-duplicate"))
    rd["progress_states"] = read.must_reach(
        lambda s: s.started >= 0 and not s.returned and s.higher.bit_count() <= 2,
        lambda s: s.returned, lambda a: not a.startswith("vote-new-term"))
    rd["takeover_before_invocation"] = sum(s.started == 1 for s in read.parents)
    rd["overlap_accepted"] = sum(s.returned and s.newer_write for s in read.parents)
    require(rd["takeover_before_invocation"] and rd["overlap_accepted"], "unexercised takeover")
    prefix, pd = check_model(Prefix(), prefix_next, prefix_bad,
                             ("ignore-snapshot-tail", "ignore-freshness",
                              "minority-election", "rollback-install"))
    pd["progress_states"] = prefix.must_reach(
        lambda s: s.logs[1].endswith("y") and not s.committed.endswith("y"),
        lambda s: s.committed.endswith("y"), lambda a: True)
    tx, td = check_model(Tx(), tx_next, tx_bad, ("ignore-fence", "half-ack", "overwrite-decision"))
    td["progress_states"] = tx.must_reach(lambda s: not s.done, lambda s: s.done, lambda a: True)
    move, md = check_model(Move(), move_next, move_bad, ("skip-revalidation", "skip-epoch"))
    md["progress_states"] = move.must_reach(lambda s: s.phase != "end",
                                           lambda s: s.phase == "end", lambda a: True)
    return tx, dict(read_barrier=rd, log_prefix=pd, ledger=td, migration=md, quorum_algebra=memberships())


# Stages emitted synchronously in tests/phase2_shards_live.py. The intervening
# labels are *inferred*, not observed packet logs. No successful receipt before
# the participant checks and no pending command beyond the selected callback.
CUTS = (
    ("intent", ()),
    ("prepared1", ("send-prepare-source", "deliver-prepare-src")),
    ("prepared2", ("send-prepare-destination", "deliver-prepare-dst")),
    ("decision", ("send-commit", "commit-CAS")),
    ("applied1", ("resolve-source",)),
    ("applied2", ("resolve-destination",)),
)


def load_jsonl(data):
    def no_duplicates(pairs):
        require(len(dict(pairs)) == len(pairs), "duplicate JSON key")
        return dict(pairs)
    codec = "utf-16" if data.startswith((b"\xff\xfe", b"\xfe\xff")) else "utf-8-sig"
    return [json.loads(line, object_pairs_hook=no_duplicates) for line in
            data.decode(codec).splitlines() if line.strip()]


def same(actual, expected, what):
    # JSON equality with strict type distinctions (True is not the integer 1).
    require(json.dumps(actual, sort_keys=True, allow_nan=False)
            == json.dumps(expected, sort_keys=True, allow_nan=False), what)


def step(graph, s, event):
    options = [t for label, t in graph.edges[s] if label == event]
    require(len(options) == 1, f"unreachable or ambiguous: {event}")
    return options[0]


def recovered(graph, state):
    todo = [step(graph, state, "coordinator-dies")]
    seen = set()
    outcomes = set()
    while todo:
        t = todo.pop()
        if t in seen:
            continue
        seen.add(t)
        if t.done:
            outcomes.add((t.decision, t.src, t.dst))
        todo.extend(node for _, node in graph.edges[t])
    return outcomes


def project(graph, rows):
    """Refinement check for the six coordinator-cut prefix of the 9-voter run.
    Deliberately separate from the complete Phase II serial-history checker.
    """
    require(len(rows) >= 15, "missing cut prefix")
    require(rows[1]["case"] == "initialized" and
            rows[2]["case"] == "nine-voter-convergence", "invalid prelude")
    base = {str(i): 100000 + 13*i for i in range(1, 17)}
    same(rows[1]["totals"]["cents"], sum(base.values()), "opening total")
    snapshot = base.copy()
    state = Tx()
    checked = []
    for ticket, (stage, events) in enumerate(CUTS, 1):
        for label in events:
            state = step(graph, state, label)
        cut, report = rows[2*ticket+1:2*ticket+3]
        require(cut["case"] == "process-cut" and cut["stage"] == stage and
                report["case"] == "resolved", "missing or reordered cut")
        phase = "preparing" if state.decision == "pending" else state.decision
        ref = "window-" + stage
        same(cut["details"], dict(ticket=ticket, ref=ref, state=phase), "unexpected decision")
        accounts = (("2", -102), ("1", 102))
        physical = []
        for (key, delta), cell in zip(accounts, (state.src, state.dst)):
            balance = snapshot[key]
            physical.append([balance + (delta if cell == 3 else 0),
                             ticket if cell else ticket-1, ticket if cell == 1 else 0,
                             balance + delta if cell == 1 else 0])
        same(report["before_repair"], physical, "invalid pre-recovery projection at " + stage)
        possible = recovered(graph, state)
        require(len(possible) == 1, "ambiguous completion at " + stage)
        [(decision, left, right)] = possible
        require(report["ref"] == ref and report["decision"] == {"abort":"aborted", "commit":"committed"}[decision],
                "recovery outcome not admitted by model at " + stage)
        for (key, delta), cell in zip(accounts, (left, right)):
            if cell == 3:
                snapshot[key] += delta
        same(report["snapshot"], snapshot, "post-repair projection at " + stage)
        checked.append(dict(stage=stage, ticket=ticket,
                            physical=[state.src, state.dst], decision=decision))
    for name in ("recovery", "restart"):
        [after] = [row for row in rows if row.get("case") == name]
        prefix = [[i["ticket"], "window-" + i["stage"], 2, 1, 102,
                   3 if i["decision"] == "commit" else 4] for i in checked]
        same(after["receipts"][:len(prefix)], prefix, "receipt prefix changed at " + name)
    return dict(binary=rows[0].get("binary", rows[0].get("image")),
                cuts=checked, receipts_rechecked_per_restart=len(checked))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trace", type=Path,
                        default=Path(__file__).resolve().parents[1] /
                        "evidence" / "phase2-shards-ext4.jsonl")
    args = parser.parse_args()
    graph, report = models()
    data = args.trace.read_bytes()
    report["trace_projection"] = {
        "source": args.trace.name, "sha256": hashlib.sha256(data).hexdigest(),
        **project(graph, load_jsonl(data))}
    report["checker_sha256"] = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
    print(json.dumps(report, sort_keys=True, indent=2))


if __name__ == "__main__":
    main()
