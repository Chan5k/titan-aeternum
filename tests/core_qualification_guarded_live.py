#!/usr/bin/env python3
"""P0.1 guarded request regression against an explicitly supplied candidate.

Three private native TITAN voters; no existing directory or port reused. The
child processes and peer fault gates are owned by the fixture. The input
binary must be a guarded-request candidate, not an earlier release; this does
not attempt to validate historical behavior after legacy receipt eviction.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import tempfile
import time


def check(condition, message):
    if not condition:
        raise RuntimeError(message)


def evidence(check_name, **fields):
    print(json.dumps({"check": check_name, **fields}, sort_keys=True), flush=True)


class PrivateCluster:
    def __init__(self, binary, root):
        self.binary, self.root = binary, root
        # Reserve all three until the start set is complete. There remains a
        # small kernel bind race; abort if any child fails to start.
        with socket.socket() as a, socket.socket() as b, socket.socket() as c:
            for s in (a, b, c):
                s.bind(("127.0.0.1", 0))
            self.ports = {i: s.getsockname()[1] for i, s in enumerate((a, b, c), 1)}
        self.peers = ",".join(f"{i}=127.0.0.1:{port}" for i, port in self.ports.items())
        self.admin, self.peer = secrets.token_hex(16), secrets.token_hex(16)
        self.processes = {}

    def start(self, i):
        check(i not in self.processes, "unexpected double start")
        env = {k: v for k, v in os.environ.items() if not k.upper().startswith("TITAN_")}
        env["TITAN_TOKEN"], env["TITAN_PEER_TOKEN"] = self.admin, self.peer
        with (self.root / f"voter-{i}.log").open("ab") as log:
            self.processes[i] = subprocess.Popen(
                [str(self.binary), "--id", str(i), "--peers", self.peers,
                 "--data", str(self.root / f"voter-{i}")],
                env=env, stdin=subprocess.DEVNULL, stdout=log, stderr=log,
            )

    def stop(self, i):
        p = self.processes.pop(i)
        check(p.poll() is None, f"voter {i} exited before requested kill")
        p.kill()
        rc = p.wait(timeout=10)
        check(rc == -9, f"unexpected kill return code {rc}")

    def dispose(self):
        for p in self.processes.values():
            if p.poll() is None:
                p.kill()
            p.wait(timeout=10)

    def alive(self):
        for i, p in self.processes.items():
            rc = p.poll()
            check(rc is None, f"voter {i} unexpectedly exited ({rc})")

    def connect(self, i, req):
        check(i in self.processes, "RPC target not started by fixture")
        s = socket.create_connection(("127.0.0.1", self.ports[i]), timeout=1.5)
        try:
            s.settimeout(8)
            s.sendall((json.dumps({"token": self.admin, **req}, separators=(",", ":")) + "\n").encode())
            return s
        except BaseException:
            s.close()
            raise

    def request(self, i, req):
        with self.connect(i, req) as s, s.makefile("rb") as source:
            line = source.readline(9 * 1024 * 1024)
        check(line.endswith(b"\n"), f"missing response from voter {i} for {req['type']}")
        return json.loads(line)

    def ok(self, i, req):
        reply = self.request(i, req)
        check(reply.get("ok") is True, f"voter {i}: expected request success: {reply}")
        return reply

    def status(self, i):
        try:
            reply = self.request(i, {"type": "status"})
        except OSError:
            return None
        return reply.get("result") if reply.get("ok") else None

    def until(self, probe, label, timeout=16):
        limit = time.monotonic() + timeout
        while True:
            self.alive()
            value = probe()
            if value is not None:
                return value
            check(time.monotonic() < limit, f"timed out: {label}")
            time.sleep(0.025)

    def elect(self):
        def probe():
            states = [self.status(i) for i in self.processes]
            choices = [s for s in states if s and s["role"] == "leader" and s["applied_index"] > 0
                       and s["log"] and s["log"][-1]["term"] == s["term"]
                       and s["applied_index"] == s["commit_index"] == s["last_log_index"]]
            return choices[0] if len(choices) == 1 else None
        return self.until(probe, "unique leader with applied current-term entry")

    def caught(self, i, index):
        def probe():
            s = self.status(i)
            return s if s and s["applied_index"] >= index else None
        return self.until(probe, f"voter {i} to apply index {index}")

    def rows(self, leader):
        result = self.ok(leader, {"type": "query", "sql": "SELECT id, balance FROM ledger ORDER BY id"})
        check(result["read_path"] == "quorum", "not a native quorum read")
        return result

    def snapshot(self, i):
        result = self.ok(i, {"type": "checkpoint"})["result"]
        s = self.status(i)
        check(s and s["snapshot_index"] == result["applied_index"]
              and s["snapshot_index"] > 0 and s["retained_log_entries"] == 0,
              "requested snapshot did not compact exact applied index")
        return s["snapshot_index"]


def guard(deadline, nonce):
    return f"r1.{deadline}.{nonce:032x}"


def update(key, delta, *, rid=None, legacy=None):
    req = {"type": "sql", "sql": "UPDATE ledger SET balance=balance+? WHERE id=?",
           "params": [delta, key]}
    if legacy is not None:
        req["request_id"] = legacy
    if rid is not None:
        req["guarded_request_id"] = rid
    return req


def semantic(reply):
    r = dict(reply["result"])
    if "plan" in r:
        r["plan"] = [{k: v for k, v in step.items() if k != "elapsed_us"} for step in r["plan"]]
    return r


def expiry(cluster, leader, request, name, expected):
    before = cluster.rows(leader)
    check(before["result"]["rows"] == expected, f"incorrect state before {name}")
    reply = cluster.request(leader, request)
    check(reply.get("ok") is False and reply.get("code") == "REQUEST_EXPIRED",
          f"{name}: must fail with explicit REQUEST_EXPIRED; got {reply}")
    after = cluster.rows(leader)
    check(after["result"]["rows"] == expected, f"{name}: rejection mutated the rows")
    evidence(name, before_index=before["index"], after_index=after["index"], reply=reply,
             before_rows=before["result"]["rows"], after_rows=after["result"]["rows"])


def run(c):
    for i in (1, 2, 3):
        c.start(i)
    s = c.elect()
    leader, term = s["id"], s["term"]
    lag = leader % 3 + 1
    keeper = lag % 3 + 1
    c.ok(leader, {"type": "sql",
                  "sql": "CREATE TABLE ledger (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL)"})
    seeded = c.ok(leader, {"type": "sql", "sql": "INSERT INTO ledger VALUES (1,0),(2,0),(3,0)"})
    seed_index = seeded["index"]
    c.caught(lag, seed_index)
    c.caught(keeper, seed_index)
    c.stop(lag)
    ack = update(1, 7, rid=guard(seed_index + 24, 1))
    first = c.ok(leader, ack)
    again = c.ok(leader, ack)
    check(semantic(first) == semantic(again) and first["result"]["affected"] == 1,
          "identical retry did not return original affected rows")
    check(c.rows(leader)["result"]["rows"] == [[1, 7], [2, 0], [3, 0]], "ack retry double-applied")
    evidence("acknowledged_retry", voter=leader, first_index=first["index"],
             retry_index=again["index"], first_result=semantic(first), retry_result=semantic(again),
             rows=[[1, 7], [2, 0], [3, 0]])

    # Require wire exclusivity and legacy success inside its old history
    # window. No stale legacy replay is attempted.
    invalid = c.request(leader, update(1, 50, rid=guard(seed_index + 24, 3), legacy="old-style"))
    check(invalid.get("ok") is False and invalid.get("code") == "BAD_REQUEST",
          f"mutually exclusive public request fields accepted: {invalid}")
    old = update(3, 1, legacy="bounded-legacy-retry")
    old_first, old_retry = c.ok(leader, old), c.ok(leader, old)
    check(semantic(old_first) == semantic(old_retry), "legacy bounded retry regressed")
    check(c.rows(leader)["result"]["rows"] == [[1, 7], [2, 0], [3, 1]], "legacy retry double-applied")
    evidence("wire_mode_and_legacy", mixed_fields=invalid["code"], legacy_indexes=[old_first["index"], old_retry["index"]])

    # The paused laggard and a blocked outbound link to the only remaining
    # voter prevent replication of this new command until we reopen the gate.
    # Prove the request was in the durable Raft tail, but uncommitted, BEFORE
    # disconnecting without consuming any bytes of its reply.
    before = c.status(leader)
    expected_next = before["last_log_index"] + 1
    uncertain = update(2, 13, rid=guard(expected_next + 24, 2))
    link = {"type": "partition", "peer": keeper, "direction": "out"}
    c.ok(leader, {**link, "blocked": True})
    with c.connect(leader, uncertain):
        def staged():
            st = c.status(leader)
            return st if st and st["last_log_index"] == expected_next else None
        frozen = c.until(staged, "uncertain command locally staged before disconnect", timeout=0.7)
        check(frozen["role"] == "leader" and frozen["term"] == term
              and frozen["commit_index"] < expected_next and frozen["applied_index"] < expected_next,
              f"uncertain write already applied or leadership lost at disconnect: {frozen['log'][-1:]}")
    c.ok(leader, {**link, "blocked": False})
    c.caught(keeper, expected_next)
    after_close = c.rows(leader)
    check(after_close["result"]["rows"] == [[1, 7], [2, 13], [3, 1]], "disconnected write not committed once")
    recovered = c.ok(leader, uncertain)
    check(recovered["result"]["affected"] == 1 and c.rows(leader)["result"]["rows"] == [[1, 7], [2, 13], [3, 1]],
          "uncertain identical retry double-applied or lost result")
    evidence("uncertain_retry", staged_index=expected_next, committed_index_at_disconnect=frozen["commit_index"],
             applied_index_at_disconnect=frozen["applied_index"], client_read_reply=False,
             observed_after_disconnect_index=after_close["index"], result=semantic(recovered),
             observed_rows=after_close["result"]["rows"])

    # No snapshot or sufficiently new log was available on the stopped
    # follower. Require an actual installation and an applied post-image tail.
    boundary = c.snapshot(leader)
    tail = c.ok(leader, update(3, 1))
    c.start(lag)
    received = c.caught(lag, tail["index"])
    check(received["snapshot_index"] == boundary
          and any(e["kind"] == "snapshot-installed" for e in received["events"])
          and received["retained_log_entries"] >= 1,
          "lagging voter did not install snapshot and replay its tail")
    evidence("lagging_voter_catchup", voter=lag, prior_index=seed_index, snapshot_index=boundary,
             applied_tail_index=tail["index"], retained_entries=received["retained_log_entries"])

    c.stop(leader)
    new = c.elect()
    replacement = new["id"]
    check(replacement != leader and new["term"] > term, "no replacement leader")
    # Both original receipts were retained in the snapshot; serial retry is
    # valid on the surviving majority. Distinct indices are envelope metadata,
    # not changes to the previously returned logical result.
    p, q = c.ok(replacement, ack), c.ok(replacement, uncertain)
    check(semantic(p) == semantic(first) and semantic(q) == semantic(recovered), "failover lost retry receipt")
    check(c.rows(replacement)["result"]["rows"] == [[1, 7], [2, 13], [3, 2]], "failover retry changed ledger")
    evidence("replacement_leader", old_leader=leader, old_term=term, leader=replacement,
             term=new["term"], retained_ack_result=semantic(p), retained_uncertain_result=semantic(q))

    # Age through more than the legacy 128 bounded slots without touching
    # protected rows. Request IDs/deadlines differ and each body must apply.
    start = q["index"]
    observed = []
    for offset in range(129):
        expected_index = start + offset + 1
        response = c.ok(replacement, update(3, 1, rid=guard(expected_index + 4, 1000 + offset)))
        check(response["index"] == expected_index and response["result"]["affected"] == 1,
              f"unrelated tagged apply missing at {expected_index}")
        observed.append({"index": response["index"], "affected": response["result"]["affected"]})
    final = [[1, 7], [2, 13], [3, 131]]
    evidence("bounded_history_aged", first_index=observed[0]["index"], last_index=observed[-1]["index"],
             observed=observed, ack_deadline=seed_index+24, uncertain_deadline=expected_next+24)
    expiry(c, replacement, ack, "expired_ack_on_replacement", final)
    expiry(c, replacement, uncertain, "expired_uncertain_on_replacement", final)

    # Rejoin the killed voter with the compacted aged state before a full
    # stop/reopen. This avoids starting a mix of old and live test databases.
    aged_boundary = c.snapshot(replacement)
    c.start(leader)
    for i in (1, 2, 3):
        c.caught(i, aged_boundary)
    for i in (1, 2, 3):
        c.stop(i)
    for i in (1, 2, 3):
        c.start(i)
    reopened = c.elect()
    check(reopened["applied_index"] >= aged_boundary, "restart regressed applied frontier")
    reopened_leader = reopened["id"]
    expiry(c, reopened_leader, ack, "expired_ack_after_restart", final)
    expiry(c, reopened_leader, uncertain, "expired_uncertain_after_restart", final)
    reread = c.rows(reopened_leader)
    check(reread["result"]["rows"] == final, "full restart changed ledger")
    statuses = [c.caught(i, reread["index"]) for i in (1, 2, 3)]
    hashes = [s["engine"]["data_sha256"] for s in statuses]
    check(hashes[0] == hashes[1] == hashes[2], "replica state hashes disagree")
    evidence("complete", status="passed", aged_snapshot_index=aged_boundary,
             reopened_term=reopened["term"], final_index=reread["index"],
             voter_indexes=[s["applied_index"] for s in statuses], replica_data_sha256=hashes, rows=final)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--work-parent", required=True, type=Path,
                        help="existing disk-backed directory for newly-created private fixture data")
    args = parser.parse_args()
    binary, parent = args.binary.resolve(strict=True), args.work_parent.resolve(strict=True)
    check(parent.is_dir() and binary.is_file() and os.name == "posix", "expected a private Linux fixture")
    evidence("begin", binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),
             source_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
             scope="three native Linux voters, ephemeral loopback, private process loss, no power-loss claim")
    with tempfile.TemporaryDirectory(prefix="titan-core-guarded-", dir=parent) as tmp:
        c = PrivateCluster(binary, Path(tmp))
        try:
            run(c)
        finally:
            c.dispose()


if __name__ == "__main__":
    main()

