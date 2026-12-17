#!/usr/bin/env python3
"""Velocity G1: kill a real native guarded group over a selected V4 checkpoint.

No existing node directory is used. Linux/loopback only. Requires both
velocity-{group,checkpoint}-test-hooks; never deploy this binary. The public
requests determine the oracle history *before* disk inspection. Each client
is admitted before sending its successor; TCP connect order is not assumed.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import select
import struct
import subprocess as sp
import tempfile
import time
from zlib import crc32

from core_qualification_guarded_live import check, evidence, guard, semantic, update
from velocity_group_live import One, replies

LIMIT = 4096
FIFO = 128
GROUP = 12
LATCH = "collect"
JOURNAL = "journal"
DURABLE = "durable"


def digest(data):
    return hashlib.sha256(data).hexdigest()


def internal(request):
    """Public admin wire input -> expected private, scoped Journal command."""
    if request is None:
        return None
    cmd = dict(request)
    rid = cmd.pop("guarded_request_id", None)
    if rid:
        raw = json.dumps(["titan-guarded-sql/v1", "admin", rid], separators=(",", ":")).encode()
        cmd.update(guarded_request=True, request_id=f"r1.{rid.split('.')[1]}.{digest(raw)}")
    return cmd


def frames(data, offset, seq):
    """Check all framing, checksums and ordered operations, not just WAL sizes."""
    found = []
    while offset < len(data):
        magic, version, physical, size, crc, header = struct.unpack_from("<4sIQQII", data, offset)
        start = offset + 32
        end = start + size
        seq += 1
        check(magic == b"TWL1" and version == 1 and seq == physical
              and crc32(data[offset:start-4]) == header and crc32(data[start:end]) == crc
              and data[end:end+16] == struct.pack("<4sQI", b"DONE", seq, crc),
              f"bad frame at {offset}")
        count, = struct.unpack_from("<I", data, start)
        ops = []
        p = start + 4
        for _ in range(count):
            put, k, v = struct.unpack_from("<BIQ", data, p)
            p += 13
            check(put in (0, 1) and (put or not v) and p+k+v <= end, "bad op")
            ops.append((data[p:p+k], data[p+k:p+k+v] if put else None))
            p += k + v
        check(ops and p == end, "invalid batch length")
        offset = end + 16
        found.append((seq, size, ops))
    check(offset == len(data), "missing frame")
    return found


def fences(path, seq):
    meta = (path / "titan.meta").read_bytes()
    check(len(meta) == 8192, "both fence slots required")
    tips = []
    for i in range(2):
        slot = meta[4096*i:4096*(i+1)]
        magic, version, value = struct.unpack_from("<4sIQ", slot)
        check(magic == b"TFNC" and version == 1 and value % 2 == i
              and crc32(slot[:-4]) == int.from_bytes(slot[-4:], "little"), "bad fence")
        tips.append(value)
    check(sorted(tips) == [seq-1, seq], f"wrong fenced tip {tips} vs {seq}")
    return tips


def generation(path, cp):
    manifest = (path / "titan.pages").read_bytes()
    magic, version, present, sealed, store_id, epoch = struct.unpack_from("<8sHBB16sQ", manifest)
    check((magic, version, present, sealed) == (b"TITGEN01", 1, 1, 0)
          and epoch > 0 and store_id != bytes(16) and len(manifest) == 140
          and digest(manifest[:-32]) == manifest[-32:].hex(), "invalid idle generation selector")
    cid, through, length, expected = struct.unpack_from("<QQQ32s", manifest, 36)
    pages = (path / f"checkpoint-{cid:016x}.pages").read_bytes()
    check(cid > 0 and through == cp and length == len(pages) > 0 and digest(pages) == expected.hex(),
          "selected checkpoint differs from capture")
    aid, first = struct.unpack_from("<QQ", manifest, 92)
    wal = (path / f"wal-{aid:016x}.seg").read_bytes()
    head = struct.pack("<4sI16sQQI", b"TWLS", 1, store_id, aid, first, 0)
    check(aid > 0 and first == cp + 1 and wal[:48] == head + struct.pack("<I", crc32(head)),
          "wrong active segment identity")
    records = frames(wal, 48, cp)
    return dict(selector_sha256=digest(manifest), epoch=epoch, checkpoint_id=cid,
                checkpoint_sequence=cp, pages_sha256=digest(pages), segment=aid, first=first,
                wal_sha256=digest(wal), fences=fences(path, cp + len(records))), records


def journal(path, history, base, stop):
    """This bounded fixture never rotates or compacts the Raft log."""
    wal = (path / "titan.wal").read_bytes()
    records = frames(wal, 0, 0)
    observed = 0
    witnesses = []
    for seq, size, ops in records:
        headers = [json.loads(v) for k, v in ops if k == b"raft/state/1"]
        check(len(headers) == 1, "expected one Journal header")
        h = headers[0]
        indices = []
        for k, v in ops:
            if k == b"raft/state/1":
                continue
            observed += 1
            indices.append(observed)
            check(k == b"raft/log/" + observed.to_bytes(8, "big") and observed <= len(history),
                  "nonadjacent or unexpected Journal entry")
            entry = json.loads(v)
            check(entry["command"] == internal(history[observed-1]["request"])
                  and entry["term"] == h["term"], f"Journal/wire mismatch at {observed}")
        check(h["length"] == h["committed"] == observed and h["members"] == [1],
              "Journal header is not the committed tail")
        if seq > base:
            witnesses.append(dict(sequence=seq, payload=size, through=observed, indices=indices))
    check(observed == len(history), "Journal dropped command")
    check(witnesses and witnesses[0]["indices"] == list(range(stop+1, stop+1+GROUP)),
          "whole burst not committed in a single Journal frame")
    check(all(len(x["indices"]) == 1 for x in witnesses[1:]), "nonserial suffix")
    return dict(sha256=digest(wal), fences=fences(path, len(records)), physical=len(records),
                committed=observed, frames=witnesses)


def v4_frames(records, logical):
    result = []
    for seq, size, ops in records:
        indices = [json.loads(v)[0] for k, v in ops if k == b"tx/meta/4/a"]
        check(indices and indices == list(range(logical+1, logical+1+len(indices))),
              "V4 logical gap or reordered metadata")
        check(sum(k == b"tx/state/4" and v is not None for k, v in ops) == len(indices),
              "V4 seal missing")
        results = [(int(k[10:]), v is not None) for k, v in ops if k.startswith(b"tx/result/")]
        receipts = [(int.from_bytes(k[-8:], "big"), v is not None)
                    for k, v in ops if k.startswith(b"tx/meta/4/r")]
        check(results == receipts, "result payload and metadata tombstones differ")
        logical = indices[-1]
        result.append(dict(sequence=seq, indices=indices, payload=size,
                           inserted=[n for n, put in results if put],
                           evicted=[n for n, put in results if not put]))
    return result, logical


def op(request, kind="success", affected=1):
    record = dict(request=request, kind=kind)
    if kind == "success":
        record["affected"] = affected
    return record


def sql(statement, **fields):
    return dict(type="sql", sql=statement, params=[], **fields)


def mixed(start, seed):
    # All new IDs expire at the end of the burst. Subsequent replay must
    # therefore retrieve each *retained* outcome, not execute a second time.
    def fresh(i):
        return guard(start + GROUP, 2000 + i)

    a = update(1, 7, rid=fresh(1))
    b = sql("INSERT INTO ledger VALUES (1,99)", guarded_request_id=fresh(2))
    c = sql("UPDATE ledger SET balance=balance*2+3 WHERE id=1", guarded_request_id=fresh(3))
    d = update(1, -8, rid=fresh(4))
    changed = update(1, 999, rid=seed[-1]["guarded_request_id"])
    steps = [
        op(a), op(seed[-1]), op(changed, "conflict"), op(b, "sql_error"),
        op(a), op(seed[0], "expired"), op(c), op(b, "sql_error"),
        op(update(1, 13, rid=fresh(1)), "conflict"), op(d), op(c), op(d),
    ]
    check(len(steps) == GROUP, "wrong fixture size")
    return steps


def verify(reply, item):
    check(reply.get("index") == item["index"], f"wrong logical reply index: {reply}")
    kind = item["kind"]
    if kind == "success":
        check(reply.get("ok") is True and reply["result"]["affected"] == item["affected"],
              f"bad native success: {reply}")
        return semantic(reply)
    code = dict(conflict="REQUEST_ID_CONFLICT", expired="REQUEST_EXPIRED", sql_error="SQL_ERROR")[kind]
    check(reply.get("ok") is False and reply.get("code") == code, f"bad native error: {reply}")
    return dict(code=code, error=reply["error"])


class Voter(One):
    def __init__(self, binary, oracle, root, case):
        super().__init__(binary, root, GROUP, 0)
        self.oracle, self.case = oracle, case
        self.options = dict(TITAN_INCREMENTAL_SQL="1", TITAN_GROUP_TEST_DIR=str(root),
                            TITAN_CHECKPOINT_TEST_DIR=str(root))
        self.history = []

    def env(self):
        env = {k: v for k, v in os.environ.items() if not k.upper().startswith("TITAN_")}
        return dict(env, **self.options, TITAN_TOKEN=self.admin, TITAN_PEER_TOKEN=self.peer)

    def launch(self):
        check(not self.processes, "double start")
        with (self.root / "node.log").open("ab") as log:
            self.processes[1] = sp.Popen(
                [str(self.binary), "--id", "1", "--peers", self.peers, "--data", str(self.data)],
                env=self.env(), stdin=sp.DEVNULL, stdout=log, stderr=log)

    def record(self, item):
        self.history.append(dict(index=len(self.history)+1, **item))
        return self.history[-1]

    def boot(self):
        self.launch()
        elected = self.elect()
        self.record(op(None, "noop"))
        check(elected["applied_index"] == len(self.history), "wrong election frontier")
        return elected

    def send(self, item):
        return verify(self.request(1, item["request"]), self.record(item))

    def initialize(self):
        self.boot()
        self.send(op(sql("CREATE TABLE ledger (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL)"), affected=0))
        self.send(op(sql("INSERT INTO ledger VALUES (1,0)")))
        self.seed_ids = []
        self.seed_replies = []
        for n in range(FIFO):
            if n == 1:
                live = self.status(1)["engine"]
                check(live["incremental_overlay"] and not live["incremental_metadata"], "expected V3 overlay")
                self.stop(1)
                before = (self.data / "engine/titan.wal").read_bytes()
                check(any(k == b"tx/state/3" and v for k, v in frames(before, 0, 0)[-1][2]),
                      "last V3 update did not persist V3 state")
                sp.run([str(self.binary), "migrate-metadata", "--data", str(self.data)],
                       env=self.env(), timeout=20, check=True, stdin=sp.DEVNULL)
                self.options.update(TITAN_GROUP_MAX_COMMANDS=str(GROUP), TITAN_GROUP_WAIT_US="0",
                                    TITAN_GROUP_FRAME_BYTES=str(LIMIT), TITAN_CHECKPOINT_MODE="background",
                                    TITAN_CHECKPOINT_ALLOW_MIGRATION="1")
                ready = self.boot()
                del self.options["TITAN_CHECKPOINT_ALLOW_MIGRATION"]
                check(ready["engine"]["incremental_metadata"] and ready["engine"]["incremental_overlay"],
                      "V4 migration lost overlay")
            req = update(1, 1, rid=guard(len(self.history)+1, n+1))
            self.seed_ids.append(req)
            self.seed_replies.append(self.send(op(req)))
        check(self.balance() == FIFO, "incorrect seed balance")
        phase = self.ok(1, dict(type="maintenance_status"))["result"]
        check(phase["generations_enabled"] and phase["execution"] == "background-generation",
              "generation mode not active")
        self.cp = phase["sequence"]
        self.stop_index = len(self.history)
        request = self.ok(1, dict(type="engine_checkpoint"))["result"]
        check(request["accepted"] and not request["completed"], "not a background checkpoint")

        def finished():
            state = self.ok(1, dict(type="maintenance_status"))["result"]
            last = state.get("last") or {}
            return last if last.get("id") == request["id"] and last.get("complete_ns") is not None else None

        trace = self.until(finished, "selected Engine checkpoint")
        check(trace["failure"] is None and trace["capture_applied_index"] == self.stop_index
              and trace["capture_sequence"] == self.cp == trace["checkpoint_sequence"]
              and trace["durable_sequence"] == self.cp and not trace["cleanup_pending"],
              "wrong selected checkpoint")
        status = self.status(1)
        self.base = status["storage"]["sequence"]
        check(status["group_commit"]["frame_bytes"] == LIMIT and status["group_commit"]["max_commands"] == GROUP
              and status["group_commit"]["commands"] == 0 and self.cp != self.stop_index,
              "pre-burst group policy or frontier incorrect")
        self.burst = mixed(self.stop_index, self.seed_ids)
        evidence("selected", case=self.case, trace=trace, raft_applied=self.stop_index,
                 journal_sequence=self.base, seed_receipts=FIFO, frame_bytes=LIMIT, burst=self.burst)

    def hold(self, stage):
        (self.root / f"{stage}.hold").touch(exist_ok=False)

    def wait(self, stage, depth=0):
        marker = self.root / f"{stage}.ready"
        deadline = time.monotonic() + 5
        while not marker.exists() or marker.stat().st_size != depth:
            self.alive()
            check(time.monotonic() < deadline, f"missing hook {stage} at depth {depth}")
            time.sleep(.001)

    def release(self, stage):
        (self.root / f"{stage}.hold").unlink()
        if not self.processes:
            (self.root / f"{stage}.ready").unlink()

    def interrupt(self):
        calls = []
        gates = [JOURNAL, f"frame-{self.cp+1}", DURABLE]
        stop = {"journal": 1, "between": 2, "durable": 3, "ack": 3}[self.case]
        self.hold(LATCH)
        for stage in gates[:stop]:
            self.hold(stage)
        try:
            for depth, item in enumerate(self.burst):
                calls.extend(self.submit([item["request"]]))
                self.record(item)
                self.wait(LATCH, depth)
            self.release(LATCH)
            for i, stage in enumerate(gates[:stop], 1):
                self.wait(stage)
                check(not select.select([s for _, s in calls], [], [], .05)[0], f"early reply: {stage}")
                evidence("silent-gate", case=self.case, barrier=stage, sockets=len(calls))
                if i == stop and self.case != "ack":
                    self.stop(1)  # checks termination by SIGKILL
                    for _, sock in calls:
                        try:
                            check(sock.recv(1) == b"", "unexpected buffered reply")
                        except ConnectionResetError:
                            pass
                self.release(stage)
            if self.case == "ack":
                self.answers = [verify(r, item) for (_, _, r), item in
                                zip(replies(calls), self.history[-GROUP:], strict=True)]
                stats = self.status(1)["group_commit"]
                check(stats["commands"] == GROUP and stats["journal_frames"] == 1
                      and stats["last_index"] == len(self.history) and stats["engine_frames"] >= 2,
                      "expected one split group")
                self.metrics = stats
                self.stop(1)
                evidence("ack", metrics=stats, replies=self.answers)
        finally:
            for _, sock in calls:
                sock.close()

    def inspect(self, stage, applied):
        check(not self.processes, "offline inspection only")
        j = journal(self.data / "raft", self.history, self.base, self.stop_index)
        e, records = generation(self.data / "engine", self.cp)
        detailed, observed = v4_frames(records, self.stop_index)
        e.update(frames=detailed, physical=self.cp + len(records), applied=observed)
        check(applied == observed <= j["committed"], "unexpected applied boundary")
        # Exact incidence, independent of status counters. These four effects
        # include a deterministic rejection (new receipt, no row mutation).
        admitted = [self.stop_index + i for i in (1, 4, 7, 10) if self.stop_index + i <= applied]
        evicted = [x["index"] for x in self.history[:self.stop_index]
                   if (x["request"] or {}).get("guarded_request_id")][:len(admitted)]
        check([n for r in detailed for n in r["inserted"]] == admitted
              and [n for r in detailed for n in r["evicted"]] == evicted,
              "wrong receipt insertion or eviction sequence")
        if stage == "cut":
            check(len(j["frames"]) == 1, "extra Journal flush")
            if self.case == "journal":
                check(not records, "expected checkpoint-only Engine")
            elif self.case == "between":
                check(len(records) == 1 and self.stop_index < applied < j["committed"]-1,
                      "expected strictly partial group with replayable suffix")
            else:
                check([len(r["indices"]) for r in detailed] == [7, 5]
                      and all(r["payload"] <= LIMIT for r in detailed), "not a budget split")
                if self.case == "ack":
                    m = self.metrics
                    check(m["last_journal_sequence"] == j["physical"]
                          and m["last_engine_sequence"] == e["physical"]
                          and m["engine_frames"] == len(records), "status vs. disk mismatch")
        if stage in ("interrupted", "caught-up"):
            check(j == self.first_journal, "Journal changed before recovery finished")
        if stage == "interrupted":
            check(e["physical"] == self.first_engine["physical"] + 1
                  and detailed[-1]["indices"] == [applied], "not one ordinary recovery frame")
        if stage != "cut":
            check(e["selector_sha256"] == self.first_engine["selector_sha256"]
                  and detailed[:len(self.first_engine["frames"])] == self.first_engine["frames"],
                  "selected generation or grouped prefix changed")
            check(all(len(x["indices"]) == 1 for x in detailed[len(self.first_engine["frames"]):]),
                  "expected serial replay and retry frames")

        report = sp.run([str(self.oracle), str(self.root / f"compare-{stage}")],
                        input=json.dumps(dict(history=self.history[:applied], engine=str(self.data / "engine"))),
                        text=True, check=True, stdout=sp.PIPE, timeout=30, env=self.env())
        proof = json.loads(report.stdout)
        check(proof["synchronous_legacy_sha256"] == proof["snapshot_sha256"]
              and proof["receipt_count"] == FIFO and proof["incremental_metadata"]
              and proof["index"] == applied and proof["sequence"] == e["physical"]
              and proof["checkpoint_sequence"] == self.cp, "oracle and measured frontier disagree")
        evidence("canonical", case=self.case, stage=stage, journal=j, engine=e, proof=proof)
        return j, e, proof["snapshot_sha256"]

    def kill_replay(self, seq):
        stage = f"frame-{seq}"
        self.hold(stage)
        self.launch()
        self.wait(stage)
        self.stop(1)
        self.release(stage)

    def run(self, reference):
        self.initialize()
        self.interrupt()
        end = len(self.history)
        first = self.stop_index
        if self.case == "between":
            first += len(reference["frames"][0]["indices"])
        elif self.case != "journal":
            first = end
        self.first_journal, self.first_engine, cut_hash = self.inspect("cut", first)
        if reference:
            count = len(self.first_engine["frames"])
            check(self.first_engine["frames"] == reference["frames"][:count],
                  "wrong grouped frame layout vs ACK control")
        missing = end - first
        if missing:
            # Ordinary startup replay (before election/listen). No waiter,
            # no proposal, no grouped reapply. Stop after exactly one frame.
            self.kill_replay(self.first_engine["physical"] + 1)
            self.inspect("interrupted", first+1)
            # Prove exact canonical equality to the ACK control *before*
            # appending a new election noop or retrying any client request.
            self.kill_replay(self.first_engine["physical"] + missing)
            _, _, completed = self.inspect("caught-up", end)
            check(completed == reference["cut_hash"], "replayed group differs from ACK control")
        elected = self.boot()
        check(any(ev["kind"] == "startup" and ev["detail"] ==
                  "Durable state loaded; replayed 0 entries" for ev in elected["events"]),
              "wrong startup replay count")
        expected = (FIFO + 7)*2 + 3 - 8
        check(self.balance() == expected, "wrong SQL balance before guarded retries")
        answers = [self.send(item) for item in self.burst]
        check(answers[1] == self.seed_replies[-1] and answers[3] == answers[7]
              and answers[3]["error"] == "duplicate primary key", "wrong cached result")
        if reference:
            check(answers == reference["answers"], "retries differ from acknowledged control outcomes")
        else:
            check(answers == self.answers, "retry changed acknowledged result")
        # All four newly admitted IDs, including the SQL rejection, evicted
        # exactly four old receipts. Oldest surviving ID must still replay.
        expired = [self.send(op(req, "expired")) for req in self.seed_ids[:4]]
        check(self.send(op(self.seed_ids[4])) == self.seed_replies[4], "wrong FIFO survivor")
        check(self.balance() == expected, "guarded retries duplicated or lost effects")
        after = self.status(1)
        check(after["applied_index"] == after["commit_index"] == len(self.history), "wrong final index")
        self.stop(1)
        evidence("retry", case=self.case, replies=answers, expired=expired,
                 ordinary_replay_frames=missing, balance=expected, post_retry_index=len(self.history))
        _, _, final = self.inspect("retried", len(self.history))
        self.boot()
        check(self.send(op(self.seed_ids[0], "expired")) == expired[0], "eviction not durable")
        check(self.send(self.burst[3]) == answers[3] and self.send(self.burst[0]) == answers[0],
              "retained outcomes changed after second restart")
        check(self.balance() == expected, "cold restart duplicated or lost effects")
        self.stop(1)
        _, _, reopened = self.inspect("reopened", len(self.history))
        if self.case == "ack":
            evidence("public-history", entries=self.history)
        history_hash = digest(json.dumps(self.history, sort_keys=True, separators=(",", ":")).encode())
        if reference:
            check(history_hash == reference["history_sha256"], "control and cut wire schedules differ")
            check((final, reopened) == (reference["final"], reference["reopened"]),
                  "post-recovery canonical state differs from ACK control")
            if self.case == "durable":
                check(reference["cut_hash"] == cut_hash, "pre-reply state differs from ACK control")
        return dict(frames=self.first_engine["frames"], answers=answers, history_sha256=history_hash,
                    cut_hash=cut_hash, final=final, reopened=reopened)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--oracle", required=True, type=Path)
    parser.add_argument("--work-parent", required=True, type=Path)
    args = parser.parse_args()
    binary, oracle = (p.resolve(strict=True) for p in (args.binary, args.oracle))
    evidence("begin", binary_sha256=digest(binary.read_bytes()), oracle_sha256=digest(oracle.read_bytes()),
             driver_sha256=digest(Path(__file__).read_bytes()), mode="single voter, instrumented SIGKILL")
    reference = None
    for case in ("ack", "journal", "between", "durable"):
        with tempfile.TemporaryDirectory(prefix="g1-", dir=args.work_parent.resolve(strict=True)) as tmp:
            node = Voter(binary, oracle, Path(tmp), case)
            try:
                outcome = node.run(reference)
                if reference is None:
                    reference = outcome
                evidence("arm-pass", case=case, **outcome)
            finally:
                node.dispose()
    evidence("complete", result="pass")


if __name__ == "__main__":
    main()
