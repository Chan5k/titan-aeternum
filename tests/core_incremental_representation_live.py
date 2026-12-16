#!/usr/bin/env python3
"""B2: V3 -> Raft snapshot and failover -> full image -> V3 -> receipt ageing.

Run: python3 -B tests/core_incremental_representation_live.py \
    --binary target/release/titan --work-parent /tmp > representation-live.jsonl

Linux, three authenticated native loopback voters; stdout is a JSONL witness.
SQL reads are quorum reads on the elected leader, compared with an independent
Python ledger. Local engine digest, version and counters are checked on each
running voter at identical applied frontiers. No machine power-loss claim.
"""
import argparse
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import tempfile

from core_incremental_three_voter import IncrementalCluster
from core_qualification_guarded_live import PrivateCluster, check, evidence, guard, semantic

IDS = (1, 2, 3)
CAPACITY = 128
SEED = {1: (10, "alpha"), 2: (20, "beta"), 3: (30, "gamma"), 4: (40, "delta")}
SELECT = "SELECT id, balance, label FROM ledger"
RENAME = "UPDATE ledger SET label=?, balance=balance+? WHERE id=?"
ADD = "UPDATE ledger SET balance=balance+? WHERE id=?"


def equal(left, right):
    # JSON scalars of different types are not interchangeable (e.g. true and 1).
    return json.dumps(left, sort_keys=True) == json.dumps(right, sort_keys=True)


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


class Drill(PrivateCluster):
    # Reuse only the V3 process launcher, not the UPDATE-specific interceptor.
    start = IncrementalCluster.start

    def __init__(self, binary, root):
        super().__init__(binary, root)
        self.model = dict(SEED)
        self.leader = self.index = self.term = 0

    def elect_next(self):
        new = self.elect()
        check(new["term"] > self.term and new["applied_index"] > self.index,
              "no fresh current-term commit after election")
        self.leader, self.term, self.index = new["id"], new["term"], new["applied_index"]

    def current(self, voter):
        s = self.caught(voter, self.index)
        check(s["id"] == voter and s["term"] == self.term
              and s["applied_index"] == s["commit_index"] == s["engine"]["applied_index"] == self.index
              and s["engine"]["incremental_sql"] is True, "unexpected frontier or disabled V3")
        return s

    def write(self, stage, sql, params, affected=1, mode="guarded"):
        req = {"type": "sql", "sql": sql, "params": params}
        if mode == "guarded":
            # Immediately past deadline on retry: only a retained receipt can win.
            req["guarded_request_id"] = guard(self.index + 1, self.index + 1)
        elif mode == "legacy":
            req["request_id"] = f"b2-{self.index + 1}"
        else:
            check(mode == "untagged", "unknown wire mode")
        reply = self.ok(self.leader, req)
        check(reply["index"] == self.index + 1 and reply["term"] == self.term
              and equal(reply["result"]["affected"], affected), f"{stage}: unexpected reply {reply}")
        self.index = reply["index"]
        engine = self.current(self.leader)["engine"]
        p, o = engine["last_local_apply"], engine["incremental_overlay"]
        check(p["index"] == self.index == engine["version"], "stale apply or uncommitted write")
        if stage in ("create", "seed"):
            check(o is None and p["incremental"] is False and p["logical_image_bytes"] > 0,
                  "expected a legacy image before the first point write")
        elif stage == "fallback":
            check(p["incremental"] is False and p["incremental_reanchored"] is True
                  and p["logical_image_bytes"] > 0 and p["incremental_payload_bytes"] == 0
                  and o == {"anchor": self.index, "indexes": 0, "rows": 0, "payload_bytes": 0},
                  f"fallback did not encode and re-anchor: {p} {o}")
        else:
            check(p["incremental"] is True and p["incremental_reanchored"] is False
                  and p["logical_image_bytes"] == p["logical_image_encode_us"] == 0
                  and p["incremental_payload_bytes"] > 0 and o["rows"] > 0
                  and o["payload_bytes"] > 0 and 0 < o["anchor"] < self.index,
                  f"{stage}: not a physical point write: {p} {o}")
        evidence("write", stage=stage, voter=self.leader, index=self.index, term=self.term,
                 mode=mode, request=req, affected=reply["result"]["affected"], profile=p, overlay=o)
        return req, reply

    def add(self, key, delta, label=None):
        balance, old = self.model[key]
        self.model[key] = (balance + delta, old if label is None else label)

    def verify_rows(self, stage):
        expected = [[k, *self.model[k]] for k in sorted(self.model)]

        def query(suffix, keys, wanted):
            reply = self.ok(self.leader, {"type": "query", "sql": SELECT + suffix, "params": keys})
            check(reply["read_path"] == "quorum" and reply["index"] == self.index
                  and reply["term"] == self.term and equal(reply["result"]["rows"], wanted),
                  f"{stage}: expected {wanted} for {suffix} {keys}, got {reply}")
            return reply

        scan = query(" ORDER BY id", [], expected)
        lookups = []
        # Probe both absent and present keys. Include the old names even after
        # their owners change; a table scan alone can conceal a stale UNIQUE index.
        for field, column, values, operator in (
            ("id", 0, range(1, 6), "Primary Key Index Scan"),
            ("label", 2, ("alpha", "beta", "gamma", "delta", "omega"), "Unique Index Scan"),
        ):
            for key in values:
                wanted = [r for r in expected if r[column] == key]
                result = query(f" WHERE {field}=?", [key], wanted)
                step = next((p for p in result["result"]["plan"] if p["operator"] == operator), None)
                check(step and step["actual_rows"] == len(wanted), f"missing {operator} for {key}")
                lookups.append(dict(field=field, value=key, operator=step["operator"],
                                    rows=result["result"]["rows"], read_path=result["read_path"],
                                    index=result["index"]))
        voters = []
        for i in sorted(self.processes):
            s = self.current(i)
            e = s["engine"]
            digest = e["data_sha256"]
            check(not e["data_hash_error"] and isinstance(digest, str)
                  and len(bytes.fromhex(digest)) == 32, "invalid engine digest")
            voters.append(dict(id=i, applied_index=s["applied_index"], commit_index=s["commit_index"],
                               data_sha256=digest, version=e["version"], writes=e["writes"],
                               deduplicated=e["deduplicated"], snapshot_index=s["snapshot_index"],
                               overlay=e["incremental_overlay"]))
        for key in ("data_sha256", "version", "writes", "deduplicated"):
            check(len({v[key] for v in voters}) == 1, f"{stage}: divergent {key}")
        rows = scan["result"]["rows"]
        evidence("state", stage=stage, voter=self.leader, index=self.index, expected=expected,
                 rows=rows, read_path=scan["read_path"], lookups=lookups, voters=voters)
        return rows, voters

    def retry(self, stage, operation, disposition):
        req, original = operation
        before = self.current(self.leader)["engine"]
        reply = self.request(self.leader, req)
        check(reply["index"] == self.index + 1 and reply["term"] == self.term, "retry index gap")
        self.index = reply["index"]
        after = self.current(self.leader)["engine"]
        for key in ("data_sha256", "writes", "version", "committed", "incremental_overlay"):
            check(before[key] == after[key], f"{stage}: retry changed {key}")
        if disposition == "retained":
            check(reply.get("ok") is True and equal(semantic(original), semantic(reply)),
                  f"lost retained outcome: {reply}")
        else:
            check(disposition == "expired" and reply.get("ok") is False
                  and reply.get("code") == "REQUEST_EXPIRED", f"expired token admitted: {reply}")
        check(after["deduplicated"] == before["deduplicated"] + int(disposition == "retained"),
              "replay counter mismatch")
        evidence("retry", stage=stage, voter=self.leader, disposition=disposition,
                 original_index=original["index"], request=req, first_result=semantic(original),
                 reply=reply, before_digest=before["data_sha256"], after_digest=after["data_sha256"],
                 deduplicated_before=before["deduplicated"], deduplicated_after=after["deduplicated"])

    def pressure(self):
        counts, guarded = Counter(), []
        for _ in range(66):
            for mode, delta in (("guarded", 7), ("legacy", 3), ("untagged", 5)):
                op = self.write("pressure", ADD, [delta, 3], mode=mode)
                self.add(3, delta)
                counts[mode] += 1
                if mode == "guarded":
                    guarded.append(op)
        check(counts["guarded"] + counts["legacy"] > CAPACITY, "insufficient tagged receipts")
        evidence("pressure", capacity=CAPACITY, **counts)
        # 129 and 127 newer receipts, respectively. Untagged writes consume
        # log positions but not FIFO slots; the third guarded entry must survive.
        return [(guarded[1], "expired"), (guarded[2], "retained"), (guarded[-1], "retained")]

    def run(self):
        for i in IDS:
            self.start(i)
        self.elect_next()
        old, old_term = self.leader, self.term
        lag = old % 3 + 1
        self.write("create", "CREATE TABLE ledger (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL,"
                   " label TEXT UNIQUE)", [], affected=0, mode="untagged")
        self.write("seed", "INSERT INTO ledger VALUES (?,?,?),(?,?,?),(?,?,?),(?,?,?)",
                   [x for k, row in SEED.items() for x in (k, *row)], affected=4, mode="untagged")
        self.verify_rows("seed")
        anchor = self.index
        self.stop(lag)
        evidence("lagging_voter_stopped", voter=lag, index=anchor)
        initial = [self.write("update", RENAME, ["omega", 7, 1])]
        self.add(1, 7, "omega")
        self.verify_rows("update")
        initial.append(self.write("insert", "INSERT INTO ledger VALUES (?,?,?)", [5, 50, "alpha"]))
        self.model[5] = (50, "alpha")
        self.verify_rows("insert")
        initial.append(self.write("delete", "DELETE FROM ledger WHERE id=?", [2]))
        del self.model[2]
        _, voters = self.verify_rows("delete")
        for v in voters:
            o = v["overlay"]
            check(o["anchor"] == anchor and o["rows"] == 3 and o["indexes"] > 0,
                  "expected changed, inserted and tombstoned rows on the original anchor")
        boundary = self.snapshot(old)
        check(boundary == self.index, "checkpoint missed deletion")
        self.write("tail", ADD, [13, 3])
        self.add(3, 13)
        self.start(lag)
        s = self.current(lag)
        event = next((e for e in s["events"] if e["kind"] == "snapshot-installed"
                      and e["node"] == lag and e["detail"] == f"Restored engine through index {boundary}"), None)
        check(event and anchor < boundary < self.index and s["snapshot_index"] == boundary
              and s["retained_log_entries"] == 1 and s["engine"]["incremental_overlay"]["anchor"] == boundary,
              "no exact snapshot install plus V3 tail on lagging voter")
        evidence("snapshot_installed", voter=lag, prior_index=anchor, snapshot_index=s["snapshot_index"],
                 applied_tail_index=s["applied_index"], retained_entries=s["retained_log_entries"], event=event)
        self.verify_rows("catchup")
        self.stop(old)
        self.elect_next()
        check(self.leader != old, "did not replace failed leader")
        evidence("replacement_leader", old_leader=old, old_term=old_term,
                 leader=self.leader, term=self.term, index=self.index)
        for op in initial:
            self.retry("after_failover", op, "retained")
        self.verify_rows("after_failover")
        self.write("fallback", "UPDATE ledger SET balance=balance+?", [100], affected=len(self.model))
        for key in self.model:
            self.add(key, 100)
        reanchor = self.index
        _, voters = self.verify_rows("fallback")
        check(all(v["overlay"] == {"anchor": reanchor, "indexes": 0, "rows": 0, "payload_bytes": 0}
                  for v in voters), "replicas did not converge to fresh anchor")
        self.write("resume", RENAME, ["beta", 9, 4])
        self.add(4, 9, "beta")
        _, voters = self.verify_rows("resume")
        check(all(v["overlay"]["anchor"] == reanchor and v["overlay"]["indexes"] == 2
                  and v["overlay"]["rows"] == 1 for v in voters), "missing resumed indexed point")
        trials = [(op, "expired") for op in initial] + self.pressure()
        self.verify_rows("pressure")
        for op, disposition in trials:
            self.retry("before_restart", op, disposition)
        self.verify_rows("before_restart")
        aged = self.snapshot(self.leader)
        check(aged == self.index, "missing aged receipt snapshot")
        self.start(old)
        s = self.current(old)
        check(s["snapshot_index"] == aged and any(e["kind"] == "snapshot-installed"
              and e["detail"] == f"Restored engine through index {aged}" for e in s["events"]),
              "old leader did not install the post-pressure snapshot")
        for i in IDS:
            check(self.snapshot(i) == aged, f"voter {i} missed checkpoint")
        _, voters = self.verify_rows("checkpoint")
        evidence("checkpoint", index=aged, voters=voters)
        for i in IDS:
            self.stop(i)
        for i in IDS:
            self.start(i)
        self.elect_next()
        evidence("restart", leader=self.leader, term=self.term, index=self.index)
        self.verify_rows("reopened")
        for op, disposition in trials:
            self.retry("after_restart", op, disposition)
        rows, voters = self.verify_rows("final")
        check([v["id"] for v in voters] == list(IDS), "missing voter")
        evidence("complete", status="passed", final_index=self.index, rows=rows,
                 voter_indexes=[v["applied_index"] for v in voters],
                 replica_data_sha256=[v["data_sha256"] for v in voters])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--work-parent", required=True, type=Path)
    args = parser.parse_args()
    binary, parent = args.binary.resolve(strict=True), args.work_parent.resolve(strict=True)
    check(os.name == "posix" and binary.is_file() and parent.is_dir(), "expected Linux fixture")
    source = Path(__file__)
    evidence("begin", binary_sha256=sha(binary), source_sha256=sha(source),
             inherited_harness_sha256=sha(source.with_name("core_qualification_guarded_live.py")),
             launcher_sha256=sha(source.with_name("core_incremental_three_voter.py")))
    with tempfile.TemporaryDirectory(prefix="titan-b2-", dir=parent) as tmp:
        cluster = Drill(binary, Path(tmp))
        try:
            cluster.run()
        finally:
            cluster.dispose()


if __name__ == "__main__":
    main()

