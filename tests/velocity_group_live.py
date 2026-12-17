#!/usr/bin/env python3
"""Native JSON/TCP one-voter group-commit verification, disposable Linux data only.

--cuts requires a binary built with --features velocity-group-test-hooks.
The comparison uses new connections and a single hot key, not distributed
throughput. Physical frame counts come from CRC-checked WAL records and
matching durable fences, not kernel syscall traces or a power-loss model.
"""
import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import select
import struct
import subprocess
import tempfile
import time
from zlib import crc32

from core_qualification_guarded_live import PrivateCluster, check, evidence, guard, update


class One(PrivateCluster):
    def __init__(self, binary, root, size, delay):
        super().__init__(binary, root)
        self.peers = self.peers.split(",")[0]
        self.size, self.delay = size, delay
        self.data = self.root / "node"

    def boot(self):
        check(not self.processes, "double start")
        env = {k: v for k, v in os.environ.items() if not k.startswith("TITAN_")}
        env.update(TITAN_TOKEN=self.admin, TITAN_PEER_TOKEN=self.peer, TITAN_INCREMENTAL_SQL="1",
                   TITAN_GROUP_MAX_COMMANDS=str(self.size), TITAN_GROUP_WAIT_US=str(self.delay),
                   TITAN_GROUP_TEST_DIR=str(self.root))
        with (self.root / "stdout.log").open("ab") as out:
            self.processes[1] = subprocess.Popen(
                [str(self.binary), "--id", "1", "--peers", self.peers, "--data", str(self.data)],
                env=env, stdin=subprocess.DEVNULL, stdout=out, stderr=out)
        return self.elect()

    def seed(self):
        self.boot()
        self.ok(1, dict(type="sql", sql="CREATE TABLE ledger (id INTEGER PRIMARY KEY, balance INTEGER)"))
        self.ok(1, dict(type="sql", sql="INSERT INTO ledger VALUES (1,0)"))
        before = self.status(1)
        check(before["group_commit"]["max_commands"] == self.size, "wrong batch size")
        check(before["engine"]["incremental_sql"] and before["applied_index"] == 3, "unexpected seed")
        return before

    def balance(self):
        return self.rows(1)["result"]["rows"][0][1]

    def submit(self, items):
        calls = []
        try:
            for body in items:
                sent = time.perf_counter_ns()
                calls.append((sent, self.connect(1, body)))
            return calls
        except BaseException:
            for _, sock in calls:
                sock.close()
            raise


def physical(path, initial):
    # Read only a stopped test node, excluding all startup/seed frames. No
    # checkpoints or rotations are expected in this short qualification run.
    offset, seq = initial["wal_bytes"], initial["sequence"]
    data = (path / "titan.wal").read_bytes()
    check(len(data) >= offset, "unexpected WAL truncation")
    while offset < len(data):
        magic, version, found, size, checksum, header = struct.unpack_from("<4sIQQII", data, offset)
        end = offset + 32 + size
        seq += 1
        check(magic == b"TWL1" and version == 1 and found == seq
              and crc32(data[offset:offset+28]) == header
              and crc32(data[offset+32:end]) == checksum
              and data[end:end+16] == struct.pack("<4sQI", b"DONE", seq, checksum),
              "unexpected WAL frame, checksum or sequence")
        offset = end + 16
    fence = (path / "titan.meta").read_bytes()
    slot = fence[4096*(seq % 2):4096*(1 + seq % 2)]
    check(len(slot) == 4096 and slot[:4] == b"TFNC" and crc32(slot[:-4]) == int.from_bytes(slot[-4:], "little")
          and int.from_bytes(slot[8:16], "little") == seq, "missing matching durable fence")
    return dict(frames=seq - initial["sequence"], wal_bytes=offset - initial["wal_bytes"], through=seq)


def layers(c, before):
    check(not c.processes, "never inspect live files")
    return dict(journal=physical(c.data / "raft", before["storage"]),
                engine=physical(c.data / "engine", before["engine"]["storage"]))


def cut(c, label, inject_error=False):
    before = c.seed()
    gateway = c.root / f"{label}.hold"
    gateway.touch()
    items = [update(1, n, rid=guard(60, n)) for n in range(1, 5)]
    calls = c.submit(items)
    try:
        c.until(lambda: True if (c.root / f"{label}.ready").exists() else None, label, timeout=5)
        check(not select.select([s for _, s in calls], [], [], 0.06)[0], "early client reply")
        calls[0][1].close()  # disconnect one client before it gets any response
        if inject_error:
            failure = c.root / f"{label}.fail"
            failure.touch()
            gateway.unlink()
            check(c.processes[1].wait(timeout=8) != 0, "fatal error failed to stop actor")
            c.processes.pop(1)
            failure.unlink()
            for _, sock in calls[1:]:
                try:
                    line = sock.makefile("rb").readline(65536)
                except ConnectionResetError:
                    line = b""
                check(not line or json.loads(line).get("code") == "TIMEOUT",
                      "success or logical rejection released after fail-stop")
        else:
            c.stop(1)
    finally:
        for _, sock in calls:
            sock.close()
    gateway.unlink(missing_ok=True)
    physicals = layers(c, before)
    check(physicals["journal"]["frames"] == int(label != "collect")
          and physicals["engine"]["frames"] == int(label == "durable"), "wrong physical frontier")
    after = c.boot()
    expected = 0 if label == "collect" else 10
    check(c.balance() == expected, "reopen did not replay the exact committed prefix")
    check(after["applied_index"] == (4 if label == "collect" else 8), "missing index after reelection")
    for item in items:
        c.ok(1, item)
    check(c.balance() == 10, "ambiguous retry doubled or lost effect")
    evidence("native-fail-stop" if inject_error else "native-kill", cut=label, before_retry=expected, after_retry=10,
             after_reopen=after["applied_index"], no_early_ack=True, **physicals)


def cpu_ns(proc):
    stat = Path(f"/proc/{proc.pid}/stat").read_text().rsplit(")", 1)[1].split()
    return (int(stat[11]) + int(stat[12])) * 1_000_000_000 // os.sysconf("SC_CLK_TCK")


def replies(calls):
    # Timestamp complete newline reception before JSON decode. A burst begins
    # by submitting all requests, so early replies include client dispatch.
    active = {s: [i, sent, b""] for i, (sent, s) in enumerate(calls)}
    out = [None] * len(calls)
    try:
        while active:
            ready = select.select(list(active), [], [], 8)[0]
            check(ready, "timeout awaiting native replies")
            for sock in ready:
                chunk = sock.recv(65536)
                check(chunk, "EOF before reply")
                active[sock][2] += chunk
                i, sent, buf = active[sock]
                if buf.endswith(b"\n"):
                    done = time.perf_counter_ns()
                    del active[sock]
                    out[i] = (sent, done, json.loads(buf))
    finally:
        for _, sock in calls:
            sock.close()
    return out


def compare(c, concurrency, rounds):
    before = c.seed()
    proc = c.processes[1]
    samples = []
    first = before["applied_index"] + 1
    # Deliberately use noncommutative operations, not just SUM(delta).
    def request(n, deadline):
        return dict(type="sql", sql="UPDATE ledger SET balance=(balance*2+?) WHERE id=1",
                    params=[n], guarded_request_id=guard(deadline, n))
    workloads = [[request(r * concurrency + j + 1, first + (r + 1)*concurrency - 1)
                  for j in range(concurrency)] for r in range(rounds)]
    start_cpu = cpu_ns(proc)
    start = time.perf_counter_ns()
    for burst in workloads:
        samples.extend(replies(c.submit(burst)))
    ns = time.perf_counter_ns() - start
    cpu = cpu_ns(proc) - start_cpu
    final = c.status(1)
    for _, _, reply in samples:
        check(reply.get("ok") is True and reply["result"]["affected"] == 1, f"failed command: {reply}")
    expected, previous = 0, []
    history = []
    for index, (n, (sent, done, reply)) in enumerate(
            sorted(enumerate(samples, 1), key=lambda x: x[1][2]["index"]), first):
        check(index == reply["index"] and reply["term"] == before["term"], "bad apply order")
        check(all(prior <= done for prior in previous), "real-time inversion")
        previous.append(sent)
        expected = 2 * expected + n
        history.append(dict(n=n, index=index, start_ns=sent-start, end_ns=done-start))
    check(c.balance() == expected, "history disagrees with visible SQL")
    c.stop(1)
    physicals = layers(c, before)
    j, e = physicals["journal"], physicals["engine"]
    summary = final["group_commit"]
    count = len(samples)
    check(final["applied_index"] == final["commit_index"] == first + count - 1, "wrong boundary")
    check(j["through"] == final["storage"]["sequence"]
          and e["through"] == final["engine"]["storage"]["sequence"], "status disagrees with disk")
    singles = count - summary["commands"]
    check(j["frames"] == singles + summary["journal_frames"]
          and e["frames"] == singles + summary["engine_frames"], "incorrect frame accounting")
    check(sum(int(k)*v for k, v in summary["sizes"].items()) == summary["commands"],
          "incorrect group size accounting")
    if c.size == 1:
        check(j["frames"] == e["frames"] == count, "default barriers were altered")
    elif concurrency > 1:
        check(summary["commands"] > 0 and j["frames"] < count and e["frames"] < count,
              "no physical grouping demonstrated")
    c.boot()
    check(c.balance() == expected, "grouped state lost on reboot")
    check(c.status(1)["engine"]["data_sha256"] == final["engine"]["data_sha256"],
          "data hash changed on restart")
    durations = sorted((end-sent)/1000 for sent, end, _ in samples)
    lat = {str(p): durations[math.ceil(p/100*count)-1] for p in (50,95,99,99.9,100)}
    evidence("native-burst", max_commands=c.size, wait_us=c.delay, concurrency=concurrency,
             count=count, elapsed_ns=ns, node_cpu_ns_tick_granularity=cpu,
             latency_us=lat, ordered_value=expected, history=history, metrics=summary,
             store_wal_bytes_per_write=(j["wal_bytes"]+e["wal_bytes"])/count,
             **physicals)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--cuts", action="store_true")
    parser.add_argument("--work-parent", type=Path)
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    evidence("executable", sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),
             hooks_expected=args.cuts, instrumented_cuts=args.cuts)
    for label in (["collect", "journal", "durable", "journal.fail", "durable.fail"] if args.cuts else [1,8]):
        with tempfile.TemporaryDirectory(dir=args.work_parent) as tmp:
            c = One(binary, Path(tmp), 8 if args.cuts else label, 20_000 if args.cuts else 1500)
            try:
                if args.cuts:
                    cut(c, label.split(".")[0], label.endswith(".fail"))
                else:
                    compare(c, 8, 6)
            finally:
                c.dispose()
    evidence("complete", result="pass")


if __name__ == "__main__":
    main()
