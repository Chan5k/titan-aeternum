#!/usr/bin/env python3
"""Private three-voter TITAN driver and offline durable-prefix checker.

The scheduler does not decide quorum, issue votes, synthesize peer RPCs,
resolve transactions, or write voter files. Every packet references its origin.
All directories are new and private. See docs/phase5_replicated_points.md.
"""
import argparse
from collections import Counter, deque
from copy import deepcopy
from hashlib import sha256
import json
import os
from pathlib import Path
import random
import subprocess
import tempfile
import time

VOTERS = (1, 2, 3)
BOUNDARIES = {81: "before_append", 82: "after_append", 83: "before_apply", 84: "after_apply"}


def require(ok, msg):
    if not ok:
        raise ValueError(msg)


def dump(value):
    return json.dumps(value, separators=(",", ":"), sort_keys=True)


def digest(path):
    return sha256(Path(path).read_bytes()).hexdigest()


class Driver:
    def __init__(self, binary, directory, tape, group):
        self.binary, self.directory, self.tape, self.group = binary, directory, tape, group
        self.workers, self.states = {}, {}
        self.queue = deque()
        self.serial = 0
        self.record("start", binary_sha256=digest(binary), group=group, voters=VOTERS,
                    transport="private_stdin_stdout", time_ns=time.time_ns())

    def record(self, event, **fields):
        self.serial += 1
        self.tape.write(dump(dict(n=self.serial, event=event, **fields)) + "\n")
        self.tape.flush()
        os.fsync(self.tape.fileno())
        return self.serial

    def boot(self, v, mode="recover"):
        require(v not in self.workers, "double boot")
        proc = subprocess.Popen([self.binary, mode, str(self.directory / str(v)), str(self.group), str(v)],
                                stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, bufsize=1)
        self.workers[v] = proc
        self.record("boot", voter=v, mode=mode, pid=proc.pid)
        self.call(v, "audit")

    def kill(self, v):
        proc = self.workers.pop(v)
        proc.kill()
        self.record("kill", voter=v, code=proc.wait(timeout=10))
        proc.stdin.close()
        proc.stdout.close()

    def call(self, v, op, source=None, expect_exit=None, **kw):
        proc = self.workers[v]
        req = dict(op=op, **kw)
        self.record("invoke", voter=v, request=req, source=source)
        proc.stdin.write(dump(req) + "\n")
        proc.stdin.flush()
        line = proc.stdout.readline()
        if not line:
            code = proc.wait(timeout=10)
            self.record("exit", voter=v, code=code)
            del self.workers[v]
            proc.stdin.close()
            proc.stdout.close()
            require(expect_exit == code, f"unexpected voter exit {v}:{code}")
            return None
        response = json.loads(line)
        n = self.record("result", voter=v, response=response)
        require(expect_exit is None, f"failpoint {expect_exit} not hit")
        self.states[v] = response
        for ordinal, (dest, packet) in enumerate(response["packets"]):
            self.queue.append((v, dest, packet, [n, ordinal]))
        return response

    def drain(self, *, group=VOTERS, crash=None, rng=None):
        completed = []
        steps = 0
        while self.queue:
            steps += 1
            require(steps < 4096, "transport did not drain")
            if rng:
                self.queue.rotate(rng.randrange(len(self.queue)))
            sender, target, rpc, source = self.queue.popleft()
            if sender not in group or target not in group or target not in self.workers:
                continue
            exit_code = crash[1] if crash and target == crash[0] else None
            answer = self.call(target, "deliver", source=source, expect_exit=exit_code,
                               rpc=rpc, **{"from": sender})
            if answer is None:
                self.queue.clear()
                break
            completed.extend(answer["completed"])
        return completed

    def elect(self, candidate, group=VOTERS):
        # Controllable scheduling: only the chosen candidate's clock advances.
        # It still needs real, persisted peer votes and a current-term commit.
        for _ in range(80):
            self.call(candidate, "tick")
            self.drain(group=group)
            r = self.states[candidate]
            if r["role"] == "Leader" and r["state"]["commit"] == r["state"]["last"]:
                return
        raise RuntimeError("no quorum election")

    def sync(self, leader):
        for _ in range(4):
            self.call(leader, "tick")
            self.drain()
        obs = [self.call(v, "audit")["audit"] for v in VOTERS]
        require(obs[0] == obs[1] == obs[2], "durable observations differ")
        return obs[0]

    def submit(self, leader, cmd, status="ok"):
        reply = self.call(leader, "propose", command=cmd)
        require(reply["proposal"] and not reply["completed"], "proposal not staged")
        got = self.drain()
        require(len(got) == 1 and got[0]["index"] == reply["proposal"]
                and got[0]["receipt"]["status"] == status, "unexpected disposition")
        return got[0]["receipt"]


def transfer(request_id, amount=1):
    return {"id": request_id, "ops": [{"op": "transfer", "from": 1, "to": 2, "amount": amount}]}


def run(d):
    for v in VOTERS:
        d.boot(v, "init")
    d.elect(1)
    d.submit(1, {"id": 1, "ops": [{"op": "set", "key": k, "value": v}
                                  for k, v in [(1, 1000), (2, 1000), (3, 2**63-1)]]})
    first = d.submit(1, transfer(2, 13))
    require(d.submit(1, transfer(2, 13)) == first, "lost original receipt")
    d.submit(1, transfer(2, 14), "id_reused")
    conflict = {"id": 3, "ops": transfer(3)["ops"] +
                [{"op": "set", "key": 9, "value": 54}, {"op": "check", "key": 1, "value": 987}]}
    d.submit(1, conflict, "conflict")
    d.submit(1, {"id": 4, "ops": [{"op": "transfer", "from": 1, "to": 3, "amount": 1}]}, "overflow")
    d.submit(1, {"id": 5, "ops": [{"op": "absent", "key": 9}, {"op": "delete", "key": 3},
                                   {"op": "check", "key": 1, "value": 987}]})
    d.submit(1, transfer(6, -1), "invalid_transfer")
    d.submit(1, {"id": 7, "ops": [{"op": "transfer", "from": 1, "to": 3, "amount": 1}]}, "missing")
    require(d.call(2, "propose", command=transfer(8))["error"] == "not_leader", "follower proposed")

    # The minority gets two durable *uncommitted* entries. The other side
    # elects a new leader; healing overwrites one and removes the trailing key.
    d.record("partition", isolated=1)
    for i in (10, 11):
        r = d.call(1, "propose", command=transfer(i, 100))
        require(r["proposal"] > r["state"]["commit"] and not r["completed"], "minority success")
        d.queue.clear()
    d.elect(2, group=(2, 3))
    d.record("heal")
    obs = d.sync(2)
    require(obs["data"] == {"1": 987, "2": 1013} and not any(
        x["id"] in (10, 11) for x in obs["receipts"]), "isolated effects leaked")

    for code, boundary in BOUNDARIES.items():
        cmd = transfer(code, 2)
        d.call(2, "arm", boundary=boundary)
        if code <= 82:
            d.call(2, "propose", command=cmd, expect_exit=code)
        else:
            d.call(2, "propose", command=cmd)
            d.drain(crash=(2, code))
        require(2 not in d.workers, "planned process exit missing")
        d.boot(2)
        d.elect(2)
        obs = d.sync(2)
        found = [r for r in obs["receipts"] if r["id"] == code]
        require(len(found) == int(code != 81), "unresolved staged request")
        got = d.submit(2, cmd)
        require(not found or got == found[0], "retry repeated a durable effect")

    # Kill the leader immediately after a client result, before broadcasting
    # the commit. The newly elected follower commits the inherited prefix.
    cmd = transfer(90, 5)
    d.call(2, "propose", command=cmd)
    while True:
        sender, target, rpc, source = d.queue.popleft()
        answer = d.call(target, "deliver", source=source, rpc=rpc, **{"from": sender})
        if answer["completed"]:
            acknowledged = answer["completed"][0]["receipt"]
            break
    d.kill(2)
    d.queue.clear()
    d.elect(3, group=(1, 3))
    require(d.submit(3, cmd) == acknowledged, "acknowledged effect lost")
    d.boot(2)
    d.sync(3)

    # Overlap six invocations per batch, deliver peer packets out of order.
    rng = random.Random(d.group)
    for base in range(100, 148, 6):
        for i in range(base, base+6):
            d.call(3, "propose", command=transfer(i))
        got = d.drain(rng=rng)
        require(sorted(x["receipt"]["id"] for x in got) == list(range(base, base+6)), "batch did not settle")
    obs = d.sync(3)
    for v in VOTERS:
        d.kill(v)
    for v in VOTERS:
        d.boot(v)
    d.elect(1)
    require(d.submit(1, transfer(2, 13)) == first, "stale retry not deduplicated")
    got = d.submit(1, {"id": 200, "ops": [{"op": "read", "key": k} for k in (1, 2)]})
    require(got["values"] == obs["data"] and sum(got["values"].values()) == 2000, "funds changed")
    d.sync(1)
    for v in VOTERS:
        d.kill(v)
    d.record("end", time_ns=time.time_ns())


def model(log, commit):
    """Independent transition oracle. No Rust execution or stored results."""
    data, requests, results = {}, {}, {}
    for idx, e in enumerate(log[:commit], 1):
        cmd = e["command"]
        if cmd is None:
            continue
        rid = cmd["id"]
        if rid in requests:
            prev, r = requests[rid]
            results[idx] = r if prev == cmd else dict(id=rid, first_index=r["first_index"],
                                                      status="id_reused", values={})
            continue
        trial = data.copy()
        touched = {str(op[field]) for op in cmd["ops"] for field in ("key", "from", "to") if field in op}
        status = "ok"
        for op in cmd["ops"]:
            k = str(op.get("key"))
            action = op["op"]
            if action == "set":
                trial[k] = op["value"]
            elif action == "delete":
                trial.pop(k, None)
            elif action == "check":
                if trial.get(k) != op["value"]:
                    status = "conflict"
            elif action == "absent":
                if k in trial:
                    status = "conflict"
            elif action == "transfer":
                a, b = str(op["from"]), str(op["to"])
                qty = op["amount"]
                if a not in trial or b not in trial:
                    status = "missing"
                elif qty <= 0 or a == b or qty > trial[a] or trial[b] < 0:
                    status = "invalid_transfer"
                elif trial[b] + qty >= 2**63:
                    status = "overflow"
                else:
                    trial[a] -= qty
                    trial[b] += qty
            elif action != "read":
                raise ValueError("unknown transaction operation")
            if status != "ok":
                break
        if status == "ok":
            data = trial
        results[idx] = dict(id=rid, first_index=idx, status=status,
                            values={k: data.get(k) for k in touched})
        requests[rid] = (cmd, results[idx])
    return data, [requests[k][1] for k in sorted(requests)], results

def verify(events):
    """Check a concrete schedule against point semantics and durable prefixes.

    Supports this instrumented driver, one RPC invocation at a time per pipe.
    Rejects unobserved, duplicated or altered packets; omissions = packet loss.
    This is not a checker for arbitrary black-box service histories.
    """
    require(events[0]["event"] == "start" and events[-1]["event"] == "end", "truncated trace")
    group = events[0]["group"]
    require(events[0]["voters"] == list(VOTERS), "wrong membership")
    live, opening, armed, crash = set(), set(), {}, {}
    packets, leaders, previous, seen_votes = {}, {}, {}, {}
    logs = {v: [] for v in VOTERS}
    pending = {v: {} for v in VOTERS}
    durable_prefix, acknowledged, audits, calls = [], {}, {}, []
    current, isolated = None, None
    exits, kills, reopens, elected, deliveries = Counter(), 0, 0, 0, 0
    peak_outstanding, appends, removed, recovered = 0, [], 0, 0
    for n, row in enumerate(events, 1):
        def check(ok, msg):
            require(ok, f"event {n}: {msg}")
        check(n == row["n"], "missing or reordered event")
        kind, v = row["event"], row.get("voter")
        if kind in ("start", "end"):
            check(n in (1, len(events)) and current is None, "invalid framing")
            continue
        if kind in ("partition", "heal"):
            check(current is None, "partition mid-event")
            isolated = row.get("isolated")
            continue
        check(v in VOTERS, "nonmember")
        if kind == "boot":
            check(current is None and v not in live, "invalid boot")
            check(row["mode"] == ("recover" if v in previous else "init"), "invalid startup mode")
            live.add(v)
            opening.add(v)
            if v in previous:
                reopens += 1
            continue
        check(v in live, "voter not running")
        if kind == "kill":
            check(current is None and row["code"] == -9, "unexpected process kill")
            live.remove(v)
            pending[v].clear()
            kills += 1
            continue
        if kind == "invoke":
            check(current is None, "overlap on controller")
            current = row
            req = row["request"]
            source = row.get("source")
            if req["op"] == "deliver":
                check(packets.pop(tuple(source), None) == (req["from"], v, req["rpc"]), "unmatched packet")
                check(isolated not in (v, req["from"]), "delivered through partition")
                deliveries += 1
            else:
                check(source is None, "unexpected packet source")
            if req["op"] == "propose":
                calls.append(req["command"])
            if v in opening:
                check(req["op"] == "audit", "missing recovery audit")
            continue
        check(current is not None and current["voter"] == v, "reply without invocation")
        req = current["request"]
        current = None
        op = req["op"]
        rpc = req.get("rpc", {})
        if kind == "exit":
            code = row["code"]
            check(code in BOUNDARIES and armed.pop(v, None) == BOUNDARIES[code], "wrong crash boundary")
            check((code in (81, 82) and op == "propose") or
                  (code in (83, 84) and rpc.get("type") == "AppendReply" and rpc.get("success")),
                  "crash at wrong operation")
            crash[v] = (code, req)
            pending[v].clear()
            live.remove(v)
            exits[BOUNDARIES[code]] += 1
            continue
        check(kind == "result", "unknown event")
        answer = row["response"]
        state, role = answer["state"], answer["role"]
        check(state["voter"] == v and state["group"] == group, "identity mismatch")
        if op == "arm":
            armed[v] = req["boundary"]
        prev = previous.get(v)
        old = prev["state"] if prev else dict(term=0, vote=None, last=0, commit=0)
        term, commit = state["term"], state["commit"]
        check(term >= old["term"] and old["commit"] <= commit <= state["last"] <= 256, "term or index rollback")
        if term == old["term"] and old["vote"] is not None:
            check(state["vote"] == old["vote"], "voter changed retained ballot")
        if state["vote"] is not None:
            check(seen_votes.setdefault((term, v), state["vote"]) == state["vote"], "double vote")

        log = logs[v]
        old_log = log.copy()
        cold = v in opening
        if cold:
            opening.remove(v)
            check(role == "Follower", "retained leadership")
            code, failed_req = crash.pop(v, (0, {}))
            if code == 82:
                log.append(dict(term=term, command=failed_req["command"]))
            want = old["commit"] if code != 84 else failed_req["rpc"]["index"]
            check(term == old["term"] and commit == want and state["vote"] == old["vote"],
                  "wrong side of crash boundary")
            if code == 84:
                check(commit > old["commit"], "commit not durable")
        elif role == "Leader" and prev["role"] != "Leader":
            check(rpc.get("type") == "Vote" and rpc["granted"] and state["vote"] == v and
                  seen_votes.get((term, req["from"])) == v, "election lacks durable votes")
            log.append(dict(term=term, command=None))
            elected += 1
        if role == "Leader":
            check(leaders.setdefault(term, v) == v, "multiple leaders same term")
        else:
            pending[v].clear()

        if op == "propose" and role == "Leader":
            check(answer["proposal"] == len(log)+1 and answer["error"] is None, "invalid staging")
            log.append(dict(term=term, command=req["command"]))
            pending[v][len(log)] = req["command"]
            peak_outstanding = max(peak_outstanding, len(pending[v]))
        elif op == "propose":
            check(answer["error"] == "not_leader" and answer["proposal"] is None, "follower success")

        if rpc.get("type") == "AppendEntries":
            check(len(answer["packets"]) == 1, "missing append response")
            target, ack = answer["packets"][0]
            check(target == req["from"] and ack["type"] == "AppendReply", "incorrect follower reply")
            if ack["success"]:
                p = rpc["prev_index"]
                check(p <= len(log) and (log[p-1]["term"] if p else 0) == rpc["prev_term"], "bad anchor")
                for i, entry in enumerate(rpc["entries"], p):
                    if i >= len(log) or entry != log[i]:
                        check(i >= old["commit"], "committed suffix overwritten")
                        del log[i:]
                        log.append(entry)
                end = p+len(rpc["entries"])
                check(ack["index"] == end and commit == max(old["commit"], min(end, rpc["leader_commit"])),
                      "bad follower match or commit")
        check(len(log) == state["last"], "wrong durable tail")
        if not cold:
            pos = next((i for i, (a, b) in enumerate(zip(log, old_log)) if a != b), min(len(log), len(old_log)))
            check(answer["appended"] == len(log)-pos and answer["removed"] == max(0, len(old_log)-len(log)),
                  "log delta accounting mismatch")
            removed += answer["removed"]
        if prev:
            dirty = state != old or log != old_log
            check(answer["sequence"] == prev["sequence"] + int(dirty), "non-atomic persistence transition")
            growth = answer["wal_bytes"] - prev["wal_bytes"]
            check(growth > 0 if dirty else growth == 0, "WAL growth mismatch")
            if op == "propose" and answer["proposal"]:
                appends.append(growth)

        if commit > old["commit"]:
            check(sum(1 for other in logs.values() if other[:commit] == log[:commit]) >= 2,
                  "no observed durable quorum for commit")
            if role == "Leader":
                check(log[commit-1]["term"] == term, "direct commit from old term")
                check(rpc.get("type") == "AppendReply" and rpc["success"] and rpc["term"] == term
                      and rpc["index"] >= commit, "leader did not receive durable quorum reply")
            elif not cold:
                check(rpc.get("type") == "AppendEntries" and answer["packets"][0][1]["success"],
                      "follower committed without leader's append")
            k = min(commit, len(durable_prefix))
            check(durable_prefix[:k] == log[:k], "committed history diverged")
            if len(durable_prefix) < commit:
                durable_prefix = log[:commit]
        if op == "audit" or commit > old["commit"] or answer["completed"]:
            data, saved, outcomes = model(log, commit)
            if op == "audit":
                check(answer["audit"] == dict(log=log, data=data, receipts=saved), "replay disagrees with durable state")
                audits[v] = answer["audit"]
                if cold and prev:
                    recovered += 1
            expected = []
            for index in sorted(list(pending[v])):
                if index > commit:
                    break
                check(log[index-1]["command"] == pending[v].pop(index), "replaced proposal acknowledged")
                expected.append(dict(index=index, receipt=outcomes[index]))
                acknowledged[index] = outcomes[index]
            check(expected == answer["completed"], "wrong/missing acknowledgment")
        for ordinal, (dest, packet) in enumerate(answer["packets"]):
            check(dest in VOTERS and dest != v and packet["term"] == term, "invalid outgoing packet")
            if packet["type"] == "AppendEntries":
                start = packet["prev_index"]
                check(role == "Leader" and start <= len(log) and packet["leader_commit"] == commit and
                      packet["entries"] == log[start:start+len(packet["entries"])] and
                      packet["prev_term"] == (log[start-1]["term"] if start else 0), "packet not durable")
            if packet["type"] == "Vote" and packet["granted"]:
                check(state["vote"] == dest, "vote sent before durable")
            packets[(n, ordinal)] = (v, dest, packet)
        previous[v] = answer

    require(not live and not crash and not opening and not armed and not current, "open crash or event")
    require(set(exits) == set(BOUNDARIES.values()) and reopens == recovered, "missing boundary recovery")
    require(set(audits) == set(VOTERS) and audits[1] == audits[2] == audits[3], "final replicas differ")
    require(all(r["state"]["commit"] == len(durable_prefix) for r in previous.values()) and
            audits[1]["log"] == durable_prefix, "final committed state missing")
    data, saved, outcomes = model(durable_prefix, len(durable_prefix))
    require(all(outcomes[i] == receipt for i, receipt in acknowledged.items()), "lost acknowledged outcome")
    retained = {x["id"] for x in saved}
    require(not retained.intersection((8, 10, 11)) and {81, 82, 83, 84, 90, 200} <= retained,
            "ambiguous result resolution failed")
    require(len(data) == 2 and sum(data.values()) == 2000, "incorrect balances")
    require(removed > 0 and peak_outstanding >= 6 and kills >= 7 and recovered >= 8,
            "incomplete failure or overlap coverage")
    return dict(binary_sha256=events[0]["binary_sha256"], group=group, events=len(events),
                elections=elected, packets_delivered=deliveries, packets_undelivered=len(packets),
                forced_exits=dict(exits), sigkills=kills, verified_restarts=recovered,
                invocations=len(calls), acknowledged_log_positions=len(acknowledged),
                unacknowledged_or_rejected=len(calls)-len(acknowledged),
                committed_positions_including_noops=len(durable_prefix),
                unique_durable_requests=len(saved), unique_dispositions=dict(Counter(r["status"] for r in saved)),
                distinct_retry_positions=len(outcomes)-len(saved), peak_pending_proposals=peak_outstanding,
                trailing_entries_removed=removed, values=data, final_voters_verified=len(audits),
                local_stage_wal_bytes_min=min(appends), local_stage_wal_bytes_max=max(appends),
                wal_bytes_per_voter={str(v): r["wal_bytes"] for v, r in previous.items()})


def controls(events):
    """Semantically corrupt five separate observations, rerun the checker."""
    passed = []
    tests = {
        "forged_ack": (lambda x: x.get("response", {}).get("completed"),
                       lambda x: x["response"]["completed"][0]["receipt"].update(status="fabricated")),
        "unmatched_rpc": (lambda x: x.get("source"),
                          lambda x: x["request"]["rpc"].update(term=999)),
        "minority_commit": (lambda x: x.get("response", {}).get("proposal") and
                            any(p.get("entries") and p["entries"][-1].get("command") and
                                p["entries"][-1]["command"]["id"] == 10 for _, p in x["response"]["packets"]),
                            lambda x: x["response"]["state"].update(commit=x["response"]["proposal"])),
        "wrong_crash_boundary": (lambda x: x.get("code") == 82, lambda x: x.update(code=81)),
        "wrong_recovery_data": (lambda x: x.get("response", {}).get("audit") and
                                x["response"]["audit"]["data"] and events[x["n"]-3]["event"] == "boot",
                                lambda x: x["response"]["audit"]["data"].update({"1": -99})),
    }
    for label, (select, mutate) in tests.items():
        altered = deepcopy(events)
        mutate(next(x for x in altered if select(x)))
        try:
            verify(altered)
        except ValueError as err:
            passed.append(dict(control=label, rejected=str(err)))
        else:
            raise RuntimeError(f"invalid trace accepted: {label}")
    return passed


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--binary", type=Path)
    action.add_argument("--verify", type=Path)
    parser.add_argument("--trace", type=Path, help="new file for raw JSONL observations")
    parser.add_argument("--group", type=int, default=50001)
    parser.add_argument("--work-parent", type=Path, help="existing private directory on a local durable filesystem")
    args = parser.parse_args()
    path = args.verify or args.trace
    if args.binary:
        if os.name != "posix" or not path or not args.work_parent:
            parser.error("Linux run requires --trace NEW.jsonl --work-parent EXISTING_DIRECTORY")
        with tempfile.TemporaryDirectory(prefix="titan-points-", dir=args.work_parent) as root:
            with path.open("x", encoding="utf-8") as tape:
                d = Driver(str(args.binary.resolve()), Path(root), tape, args.group)
                try:
                    run(d)
                finally:
                    for proc in d.workers.values():
                        proc.kill()
                        proc.wait(timeout=10)
                        proc.stdin.close()
                        proc.stdout.close()
    with path.open(encoding="utf-8") as f:
        events = [json.loads(line) for line in f]
    report = verify(events)
    report.update(trace_sha256=digest(path), negative_controls=controls(events))
    print(json.dumps(report, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
