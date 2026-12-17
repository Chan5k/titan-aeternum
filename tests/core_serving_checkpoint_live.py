#!/usr/bin/env python3
"""Native three-voter serving checkpoint drill. Linux, local scratch only.

cargo build --release --locked --features velocity-checkpoint-test-hooks \
    --bin titan --example core_serving_snapshot_replay
python3 -B tests/core_serving_checkpoint_live.py --binary target/release/titan \
    --oracle target/release/examples/core_serving_snapshot_replay --work-parent /tmp \
    > serving-checkpoint-live.jsonl

The instrumented build pauses after the first real pages::Builder::push,
not necessarily after its first disk flush. A fresh TCP
connection must complete each write and quorum read before this client lets
the builder proceed. No claim about power loss or arbitrary schedules.
"""
import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import signal
import struct
import subprocess
import tempfile
import time
from zlib import crc32

import core_incremental_representation_live as b2
import core_incremental_three_voter as launcher
import core_qualification_guarded_live as harness
from core_incremental_representation_live import ADD, IDS, RENAME, SEED, Drill, sha
from core_qualification_guarded_live import check, evidence, guard


def selector(path):
    """Independently decode this fixture's V1 selection, not the status claim."""
    raw = (path / "titan.pages").read_bytes()
    check(raw[:11] == b"TITGEN01\x01\x00\x01" and sha256(raw[:-32]).digest() == raw[-32:],
          "not a checksummed generation selector with a checkpoint")
    n = raw[11]
    check(n <= 8 and len(raw) == 140 + 32 * n, "unexpected generation chain length")
    epoch, cp, cut, size = struct.unpack_from("<4Q", raw, 28)
    pages = path / f"checkpoint-{cp:016x}.pages"
    check(pages.stat().st_size == size and sha(pages) == raw[60:92].hex(),
          "selected pages do not match selector")
    first = cut + 1
    for pos in range(92, 92 + 32 * n, 32):
        file_id, start, end, size = struct.unpack_from("<4Q", raw, pos)
        check(start == first and end >= start and size == (path / f"wal-{file_id:016x}.seg").stat().st_size,
              "sealed WAL gap or length mismatch")
        first = end + 1
    active, start = struct.unpack_from("<2Q", raw, 92 + 32 * n)
    check(start == first, "WAL does not follow the sealed prefix")
    return dict(selector_sha256=raw[-32:].hex(), store=raw[12:28].hex(), epoch=epoch,
                checkpoint_id=cp, checkpoint_sequence=cut, pages_sha256=raw[60:92].hex(),
                sealed=n, active=active, first=first)


def suffix(path, manifest, through):
    """Read the actual WAL after ACK; require a contiguous, checksummed suffix."""
    raw = (path / f"wal-{manifest['active']:016x}.seg").read_bytes()
    first = manifest["first"]
    header = struct.pack("<4sHH16sQQI", b"TWLS", 1, 0, bytes.fromhex(manifest["store"]),
                         manifest["active"], first, 0)
    check(raw[:48] == header + struct.pack("<I", crc32(header)), "WAL identity mismatch")
    pos = 48
    for seq in range(first, through + 1):
        magic, version, found, size, crc, checksum = struct.unpack_from("<4sIQQII", raw, pos)
        end = pos + 32 + size
        check(magic == b"TWL1" and version == 1 and seq == found
              and crc32(raw[pos:pos + 28]) == checksum
              and crc32(raw[pos + 32:end]) == crc
              and raw[end:end + 16] == struct.pack("<4sQI", b"DONE", seq, crc),
              f"bad committed frame at physical sequence {seq}")
        pos = end + 16
    check(pos == len(raw), "unaccounted active WAL bytes")
    return dict(first=first, last=through, frames=through - first + 1,
                payload_and_framing_bytes=pos - 48, sha256=sha256(raw).hexdigest())


class Serving(Drill):
    def __init__(self, binary, root, oracle):
        super().__init__(binary, root)
        self.oracle = oracle
        self.history = []
        self.cuts = {}
        self.gates = {i: root / f"test-gate-{i}" for i in IDS}
        for path in self.gates.values():
            path.mkdir(mode=0o700)

    def engine(self, voter):
        return self.root / f"voter-{voter}" / "engine"

    def start(self, i, debt=False):
        check(i not in self.processes, "unexpected double start")
        env = {k: v for k, v in os.environ.items() if not k.upper().startswith("TITAN_")}
        env.update(TITAN_TOKEN=self.admin, TITAN_PEER_TOKEN=self.peer, TITAN_INCREMENTAL_SQL="1",
                   TITAN_CHECKPOINT_MODE="background", TITAN_CHECKPOINT_THRESHOLD_BYTES="67108864",
                   TITAN_CHECKPOINT_CANCEL_MS="0", TITAN_CHECKPOINT_TEST_DIR=str(self.gates[i]))
        if debt:
            env.update(TITAN_CHECKPOINT_THRESHOLD_BYTES="1", TITAN_CHECKPOINT_MAX_DEBT_BYTES="1")
        with (self.root / f"voter-{i}.log").open("ab") as log:
            self.processes[i] = subprocess.Popen(
                [str(self.binary), "--id", str(i), "--peers", self.peers,
                 "--data", str(self.root / f"voter-{i}")],
                env=env, stdin=subprocess.DEVNULL, stdout=log, stderr=log)

    def elect_next(self):
        super().elect_next()
        current = self.current(self.leader)
        check(self.index == len(self.history) + 1 and current["log"][-1] == {
            "index": self.index, "kind": "noop", "term": self.term, "committed": True},
              "missing unique committed election noop")
        self.history.append(dict(index=self.index, request=None, kind="noop"))
        evidence("election", leader=self.leader, term=self.term, **self.history[-1])

    def request(self, i, req):
        sent = time.perf_counter_ns()
        reply = super().request(i, req)
        if req["type"] in ("sql", "query"):
            received = time.perf_counter_ns()
            if req["type"] == "sql":
                check(reply["index"] == len(self.history) + 1, "unaccounted apply index")
                entry = dict(index=reply["index"], request=req)
                if reply.get("ok") is True:
                    entry.update(kind="success", affected=reply["result"]["affected"])
                else:
                    check(reply["code"] == "REQUEST_EXPIRED", f"unexpected error {reply}")
                    entry.update(kind="expired")
                self.history.append(entry)
            evidence("rpc", voter=i, sent_ns=sent, received_ns=received, request=req, response=reply)
        return reply

    def exact(self, stage, ids):
        check(not set(self.processes).intersection(ids), "never inspect a running Store")
        voters = []
        for i in ids:
            row = dict(voter=i, engine=str(self.engine(i)))
            if i in self.cuts:
                cut, expected = self.cuts[i]
                selected = selector(self.engine(i))
                check(selected["checkpoint_id"] == expected, "unrequested checkpoint selected")
                row.update(capture_index=cut, checkpoint_id=expected)
            voters.append(row)
        with tempfile.TemporaryDirectory(dir=self.root) as scratch:
            run = subprocess.run([self.oracle, Path(scratch) / "copies"], check=True, text=True,
                                 input=json.dumps(dict(history=self.history, voters=voters)),
                                 stdout=subprocess.PIPE, timeout=90)
        result = json.loads(run.stdout)
        check(result["index"] == self.index == len(self.history)
              and [v["voter"] for v in result["voters"]] == list(ids)
              and all(v["snapshot_sha256"] == result["synchronous_legacy_sha256"]
                      and v["index"] == self.index for v in result["voters"]), "bad oracle witness")
        evidence("canonical", stage=stage, **result)

    def setup(self):
        for i in IDS:
            self.start(i)
        self.elect_next()
        self.write("create", "CREATE TABLE ledger (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL,"
                   " label TEXT UNIQUE)", [], affected=0, mode="untagged")
        self.write("seed", "INSERT INTO ledger VALUES (?,?,?),(?,?,?),(?,?,?),(?,?,?)",
                   [x for k, row in SEED.items() for x in (k, *row)], affected=4, mode="untagged")
        anchor = self.index
        self.write("update", RENAME, ["omega", 7, 1])
        self.add(1, 7, "omega")
        self.write("insert", "INSERT INTO ledger VALUES (?,?,?)", [5, 50, "alpha"])
        self.model[5] = (50, "alpha")
        deleted = self.write("delete", "DELETE FROM ledger WHERE id=?", [2])
        del self.model[2]
        _, voters = self.verify_rows("transferred_alpha_deleted_beta")
        check(all(v["overlay"]["anchor"] == anchor and v["overlay"]["rows"] == 3
                  and v["overlay"]["indexes"] > 0 for v in voters), "missing V3 tombstones")
        self.retry("delete_cached", deleted, "retained")
        return self.pressure()

    def maintenance(self, i):
        status = self.ok(i, {"type": "maintenance_status"})["result"]
        check(status["mode"] == "background" and status["worker_count"] == 1
              and status["generations_enabled"] is True and status["poisoned"] is False,
              "not using healthy background maintenance")
        return status

    def pause(self, i, stage):
        start = self.current(i)
        cut = start["engine"]["storage"]["sequence"]
        path, gate = self.engine(i), self.gates[i]
        previous = self.maintenance(i)
        before = selector(path)
        check(cut >= before["first"] and not any(gate.iterdir()), "no new work or stale marker")
        (gate / "pause").touch(exist_ok=False)
        ack = self.ok(i, {"type": "engine_checkpoint"})["result"]
        check(ack["accepted"] is True and ack["completed"] is False, "synchronous acceptance")
        self.until(lambda: True if (gate / "paused").is_file() else None, "first physical copy")
        captured = selector(path)
        check(captured["store"] == before["store"] and captured["epoch"] == before["epoch"] + 1
              and captured["checkpoint_id"] == before["checkpoint_id"]
              and captured["first"] == cut + 1 and captured["sealed"] == before["sealed"] + 1
              and captured["active"] != before["active"], "no real fixed-sequence rotation")
        m = self.maintenance(i)
        check(m["state"] == "building" and m["captures"] == previous["captures"] + 1
              and m["published"] == previous["published"] and m["capture_sequence"] == cut,
              f"wrong capture state: {m}")
        check(len(list(path.glob("checkpoint-*.staging"))) == 1, "no unique real build staging file")
        busy = self.request(i, {"type": "checkpoint"})
        check(busy.get("ok") is False and busy.get("code") == "MAINTENANCE_BUSY"
              and self.current(i)["snapshot_index"] == start["snapshot_index"],
              "manual full checkpoint must not race the worker")
        evidence("paused", stage=stage, voter=i, index=self.index, ack=ack, before=before,
                 captured=captured, maintenance=m, manual_response=busy, at_ns=time.perf_counter_ns())
        return dict(voter=i, stage=stage, index=self.index, cut=cut, captured=captured, ack=ack,
                    maintenance=m, read_rounds=self.current(self.leader)["quorum_read_rounds"])

    def heartbeats(self, pause):
        # No writes or quorum queries during this interval: on a caught-up,
        # healthy cluster the new traffic is periodic Raft peer traffic.
        def counts():
            result = {}
            for voter in IDS:
                status = self.current(voter)
                check(status["leader_id"] == self.leader and status["last_log_index"] == self.index,
                      "leadership or log changed during idle maintenance")
                for link in status["peers"]:
                    if self.leader in (voter, link["id"]):
                        result[f"{link['id']}->{voter}"] = link["received"]
            check(len(result) == 4, "expected both directions of both Raft links")
            return result
        before = counts()

        def advanced():
            now = counts()
            return now if all(now[k] >= n + 2 for k, n in before.items()) else None
        after = self.until(advanced, "idle Raft progress")
        check((self.gates[pause["voter"]] / "paused").exists(), "gate lifted before peer progress")
        evidence("idle_peer_traffic", stage=pause["stage"], leader=self.leader, term=self.term,
                 index=self.index, before=before, after=after)

    def overlap(self, pause):
        stage, i = pause["stage"], pause["voter"]
        self.verify_rows(f"{stage}_during")
        start = pause["index"]
        def successful_guards(entries):
            return {e["request"]["guarded_request_id"] for e in entries
                    if e["kind"] == "success" and "guarded_request_id" in e["request"]}
        count = len(successful_guards(self.history[start:]) - successful_guards(self.history[:start]))
        status = self.current(i)
        through = status["engine"]["storage"]["sequence"]
        current = self.maintenance(i)
        check(count >= 2 and through > pause["cut"] and current["state"] == "building"
              and current["captures"] == pause["maintenance"]["captures"]
              and current["published"] == pause["maintenance"]["published"]
              and current["capture_sequence"] == pause["cut"]
              and (self.gates[i] / "paused").exists()
              and selector(self.engine(i)) == pause["captured"], "lost overlap with builder")
        rounds = self.current(self.leader)["quorum_read_rounds"] - pause["read_rounds"]
        check(rounds >= 11, "quorum rounds did not advance")
        wal = suffix(self.engine(i), pause["captured"], through)
        check(wal["frames"] == self.index - start, "unaccounted physical effects in this fixture")
        evidence("overlap", stage=stage, voter=i, from_index=start, to_index=self.index,
                 fresh_guarded_mutations=count, quorum_rounds=rounds, wal=wal, maintenance=current,
                 at_ns=time.perf_counter_ns())
        return wal

    def release(self, pause, wal, hold_retirement=False):
        i, publication_index = pause["voter"], self.index
        gate = self.gates[i]
        if hold_retirement:
            (gate / "pause_retire").touch(exist_ok=False)
        (gate / "pause").unlink()
        if hold_retirement:
            self.until(lambda: True if (gate / "paused_retire").is_file() else None,
                       "retirement barrier")
            retiring = self.maintenance(i)
            check(retiring["state"] == "retiring" and retiring["active_id"] == pause["ack"]["id"]
                  and retiring["retirement_count"] == retiring["limits"]["retire_limit"] == 1
                  and 0 < retiring["retirement_bytes"] <= retiring["reserved_bytes"]
                  <= retiring["limits"]["retire_bytes"], f"unbounded retirement: {retiring}")
            first = selector(self.engine(i))
            check(first["checkpoint_sequence"] == pause["cut"]
                  and suffix(self.engine(i), first, wal["last"]) == wal,
                  "incomplete publication before retirement")
            old = self.engine(i) / f"checkpoint-{pause['captured']['checkpoint_id']:016x}.pages"
            check(old.exists(), "old pages reclaimed before retirement")
            refused = [self.request(i, {"type": "engine_checkpoint"}) for _ in range(3)]
            check(all(r.get("ok") is False and r.get("code") == "MAINTENANCE_BUSY" for r in refused),
                  "second capture admitted during retirement")
            self.change("retirement")
            self.verify_rows("during_retirement")
            current = self.maintenance(i)
            check((gate / "paused_retire").exists() and current["retirement_count"] == 1
                  and current["captures"] == retiring["captures"] and old.exists()
                  and current["active_id"] == retiring["active_id"], "retirement escaped its slot")
            evidence("retiring", voter=i, index=self.index, maintenance=current, refusals=refused)
            (gate / "pause_retire").unlink()

        def done():
            m = self.maintenance(i)
            return m if m["published"] > pause["maintenance"]["published"] else None
        m = self.until(done, "worker publication")
        check(m["published"] == pause["maintenance"]["published"] + 1
              and m["retired"] == pause["maintenance"]["retired"] + 1 and m["retirement_count"] == 0
              and not (gate / "paused").exists(), "missing unique publication and retirement")
        selected, captured = selector(self.engine(i)), pause["captured"]
        check(selected["store"] == captured["store"] and selected["epoch"] == captured["epoch"] + 1
              and selected["sealed"] == 0 and selected["active"] == captured["active"]
              and selected["checkpoint_sequence"] == pause["cut"]
              and selected["checkpoint_id"] != captured["checkpoint_id"], "selected wrong base")
        current_wal = suffix(self.engine(i), selected, m["sequence"])
        if hold_retirement:
            check(not old.exists() and selected == first and current_wal["frames"] == wal["frames"] + 2,
                  "retired pages leaked or concurrent appends missing")
        else:
            check(current_wal == wal, "altered the acknowledged suffix")
        last = m["last"]
        check(last["id"] == pause["ack"]["id"] and last["capture_applied_index"] == pause["index"]
              and last["prepublish_applied_index"] == publication_index and last["checkpoint_sequence"] == pause["cut"]
              and last["durable_sequence"] == wal["last"] and last["retained_suffix_frames"] == wal["frames"]
              and last["retained_suffix_bytes"] == wal["payload_and_framing_bytes"]
              and 0 <= last["runtime_swap_ns"] <= last["publish_ns"]
              and last["build_end_ns"] <= last["publish_start_ns"] <= last["publish_end_ns"]
              <= last["retire_start_ns"] <= last["retire_end_ns"] <= last["complete_ns"]
              and last["retire_ns"] == last["retire_end_ns"] - last["retire_start_ns"]
              and last["cleanup_pending"] is False,
              f"publication telemetry disagrees with durable files: {last}")
        self.cuts[i] = (pause["index"], selected["checkpoint_id"])
        evidence("published", voter=i, stage=pause["stage"], index=self.index, selector=selected,
                 maintenance=m, at_ns=time.perf_counter_ns())

    def cycle(self, stage):
        self.verify_rows(f"{stage}_before")
        for i in IDS:
            self.stop(i)
        self.exact(stage, IDS)
        for i in IDS:
            self.start(i)
        self.elect_next()
        self.verify_rows(f"{stage}_after")

    def change(self, stage):
        op = self.write(stage, ADD, [13, 3])
        self.add(3, 13)
        self.write(stage, ADD, [17, 5])
        self.add(5, 17)
        return op

    def fault(self, marker):
        # Use a follower so a test-induced fail-stop cannot accidentally pass
        # through a concurrent leadership change. Both ACKs must be visible in
        # its *own* reopened engine before it can replay Raft or contact peers.
        i = self.leader % 3 + 1
        gate = self.gates[i]
        held = self.pause(i, marker)
        ack = self.change(marker)
        wal = self.overlap(held)
        log = self.root / f"voter-{i}.log"
        offset = log.stat().st_size
        shutdown = {"pause": signal.SIGTERM, "pause_retire": signal.SIGINT}.get(marker)
        if marker != "pause":
            (gate / marker).touch(exist_ok=False)
            (gate / "pause").unlink()
        if shutdown:
            ack_name = "paused" if marker == "pause" else "paused_retire"
            self.until(lambda: True if (gate / ack_name).exists() else None, "shutdown barrier")
            state = self.maintenance(i)["state"]
            check(state == ("building" if marker == "pause" else "retiring"), "wrong shutdown phase")
            self.processes[i].send_signal(shutdown)
            code = self.processes[i].wait(timeout=12)
            del self.processes[i]
            check(code == 0 and not (gate / ack_name).exists() and (gate / marker).exists()
                  and not list(self.engine(i).glob("*.staging")),
                  f"worker not cleanly joined on {shutdown.name}, exit={code}")
        elif marker == "pause_sync":
            self.until(lambda: True if (gate / "paused_sync").exists() else None,
                       "selector rename before directory sync")
            self.stop(i)
            (gate / "paused_sync").unlink()
            code = -9
        else:
            code = self.processes[i].wait(timeout=12)
            del self.processes[i]
            check(code == 1 and f"injected checkpoint {marker}".encode() in log.read_bytes()[offset:],
                  f"expected fail-stop due to {marker}, exit={code}")
        (gate / marker).unlink()
        captured = held["captured"]
        selected = selector(self.engine(i))
        if marker in ("fail_publish", "pause"):
            check(selected == captured, "interruption before selector rename changed authoritative state")
        else:
            check(selected["store"] == captured["store"] and selected["epoch"] == captured["epoch"] + 1
                  and selected["checkpoint_sequence"] == held["cut"] and selected["sealed"] == 0
                  and selected["checkpoint_id"] != captured["checkpoint_id"],
                  "expected newly selected checkpoint after selector rename")
            self.cuts[i] = (held["index"], selected["checkpoint_id"])
        check(suffix(self.engine(i), selected, wal["last"]) == wal, "suffix changed on interruption")
        # No credentials or raw process logs in the witness.
        evidence("interruption", marker=marker, voter=i, index=self.index, exit_code=code,
                 shutdown_signal=shutdown.name if shutdown else None, selector=selected,
                 log_tail_sha256=sha256(log.read_bytes()[offset:]).hexdigest())
        self.exact(f"{marker}_before_raft_replay", [i])
        self.start(i)
        self.verify_rows(f"{marker}_reopened")
        self.retry(f"{marker}_retry", ack, "retained")
        check(selector(self.engine(i)) == selected and not list(self.engine(i).glob("*.staging")),
              "startup changed selection or kept orphan staging")

    def debt(self):
        # Restart warm. Every voter has a real committed suffix. Trigger the
        # automatic policy (not the manual RPC) and hold all three builders.
        for i in IDS:
            (self.gates[i] / "pause").touch(exist_ok=False)
            self.start(i, debt=True)
        self.elect_next()
        for i in IDS:
            self.until(lambda: True if (self.gates[i] / "paused").exists() else None,
                       "automatic threshold")
        waiting = [self.maintenance(i) for i in IDS]
        check(all(m["state"] == "building" and m["captures"] == 1
                  and m["debt_bytes"] >= m["limits"]["max_debt_bytes"] == 1 for m in waiting),
              "expected active threshold builds and debt on every voter")
        request = dict(type="sql", sql=ADD, params=[3, 5],
                       guarded_request_id=guard(self.index + 1, self.index + 1))
        def proposal_frontier():
            status = self.current(self.leader)
            frontier = {field: status[field] for field in
                        ("last_log_index", "applied_index", "commit_index", "term", "leader_id")}
            frontier["admission_refusals"] = self.maintenance(self.leader)["admission_refusals"]
            return frontier

        # This is not a committed reply and must NOT enter the replay stream.
        proposal_before = proposal_frontier()
        refused = super().request(self.leader, request)
        proposal_after = proposal_frontier()
        check(refused.get("ok") is False and refused.get("code") == "BUSY"
              and refused.get("reason") == "MAINTENANCE_DEBT" and refused.get("proposed") is False
              and "index" not in refused and proposal_before["last_log_index"] == self.index
              and proposal_after == dict(proposal_before, admission_refusals=
                                         proposal_before["admission_refusals"] + 1),
              "post-commit debt refusal")
        self.verify_rows("precommit_refusal")
        evidence("debt_refusal", request=request, reply=refused, waiting=waiting, index=self.index,
                 proposal_before=proposal_before, proposal_after=proposal_after)

        def drained(i):
            m = self.maintenance(i)
            return m if m["state"] == "idle" and m["debt_bytes"] == 0 else None
        (self.gates[self.leader] / "pause").unlink()
        self.until(lambda: drained(self.leader), "leader debt to drain")
        accepted, reply = self.write("after_debt", ADD, [3, 5])
        self.add(5, 3)
        check(accepted == request, "did not retry refused identity")
        self.verify_rows("committed_despite_follower_debt")
        for i in IDS:
            if i != self.leader:
                m = self.maintenance(i)
                check((self.gates[i] / "paused").exists() and m["state"] == "building"
                      and m["debt_bytes"] > 1 and m["applied_index"] == reply["index"],
                      "follower failed to apply while independently indebted")
                (self.gates[i] / "pause").unlink()
        for i in IDS:
            m = self.until(lambda: drained(i), f"voter {i} debt to drain")
            selected = selector(self.engine(i))
            check(m["published"] >= 2 and selected["checkpoint_sequence"] == m["sequence"]
                  and m["last"]["capture_applied_index"] == self.index, "wrong final automatic cut")
            self.cuts[i] = (self.index, selected["checkpoint_id"])
            evidence("automatic_checkpoint", voter=i, index=self.index, maintenance=m, selector=selected)

    def run(self):
        trials = self.setup()
        for op, disposition in trials:
            self.retry("prior_boundary", op, disposition)
        held = self.pause(self.leader, "publish")
        self.heartbeats(held)
        # Reuse the UNIQUE name of a deleted row across the cut, then evict
        # the oldest retained guarded receipt; its original retry must not run.
        moved = self.write("move_unique", RENAME, ["beta", 9, 4])
        self.add(4, 9, "beta")
        self.write("tail", ADD, [6, 3])
        self.add(3, 6)
        oldest, latest = trials[1][0], trials[-1][0]
        self.retry("cross_cut", oldest, "expired")
        self.retry("cross_cut", latest, "retained")
        self.release(held, self.overlap(held))
        self.cycle("published_restart")
        self.retry("recovered", oldest, "expired")
        self.retry("recovered", latest, "retained")
        self.retry("recovered", moved, "retained")

        old = self.leader
        held = self.pause(old, "leader_loss")
        ack = self.change("before_kill")
        self.overlap(held)
        self.stop(old)
        evidence("killed_during_copy", voter=old, term=self.term, index=self.index, signal=9)
        self.exact("failed_leader_before_raft_replay", [old])
        self.elect_next()
        check(self.leader != old, "failed to replace dead leader")
        self.verify_rows("survivors")
        self.retry("new_leader", ack, "retained")
        self.retry("new_leader", oldest, "expired")
        self.change("while_old_offline")
        for marker in ("pause", "paused"):
            (self.gates[old] / marker).unlink()
        self.start(old)
        self.verify_rows("rejoined")
        check(selector(self.engine(old)) == held["captured"], "orphan worker published on restart")

        # A cancelled copy must not consume the next attempt's completion.
        held = self.pause(self.leader, "cancel")
        acknowledged = self.change("before_cancel")
        self.overlap(held)
        gate = self.gates[self.leader]
        (gate / "cancel").touch(exist_ok=False)

        def cancelled():
            m = self.maintenance(self.leader)
            return m if m["cancelled"] > held["maintenance"]["cancelled"] and not (gate / "paused").exists() else None
        aborted = self.until(cancelled, "cancelled worker exit")
        (gate / "pause").unlink()
        check(aborted["published"] == held["maintenance"]["published"]
              and selector(self.engine(self.leader)) == held["captured"], "cancel published")
        evidence("cancelled", voter=self.leader, index=self.index, maintenance=aborted)
        self.retry("after_cancel", acknowledged, "retained")
        self.until(lambda: True if self.maintenance(self.leader)["state"] == "idle" else None,
                   "worker eligibility after cancellation")
        held = self.pause(self.leader, "retry")
        self.change("after_cancel")
        self.release(held, self.overlap(held), hold_retirement=True)
        self.cycle("retry_restart")
        for marker in ("fail_publish", "fail_sync", "pause_sync", "pause", "pause_retire"):
            self.fault(marker)
        self.retry("final", ack, "retained")
        self.retry("final", oldest, "expired")
        self.verify_rows("final")
        for i in IDS:
            self.stop(i)
        self.exact("pre_debt", IDS)
        self.debt()
        self.verify_rows("final_debt_drain")
        for i in IDS:
            self.stop(i)
        self.exact("final", IDS)
        evidence("complete", status="passed", final_index=self.index, leader=self.leader,
                 term=self.term, rows=[[k, *v] for k, v in sorted(self.model.items())])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("--binary", "--oracle", "--work-parent"):
        parser.add_argument(name, required=True, type=Path)
    args = parser.parse_args()
    binary, oracle, parent = [p.resolve(strict=True) for p in (args.binary, args.oracle, args.work_parent)]
    check(os.name == "posix" and binary.is_file() and oracle.is_file() and parent.is_dir(),
          "Linux candidate binary, oracle and existing scratch parent required")
    source = Path(__file__).resolve().parents[1] / "examples/core_serving_snapshot_replay.rs"
    evidence("begin", trace_schema=2, binary_sha256=sha(binary), oracle_sha256=sha(oracle),
             sources={Path(p).name: sha(Path(p)) for p in
                      (__file__, b2.__file__, harness.__file__, launcher.__file__, source)})
    with tempfile.TemporaryDirectory(prefix="titan-serving-", dir=parent) as tmp:
        cluster = Serving(binary, Path(tmp), oracle)
        try:
            cluster.run()
        finally:
            cluster.dispose()


if __name__ == "__main__":
    main()
