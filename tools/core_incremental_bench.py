#!/usr/bin/env python3
"""Measure guarded indexed UPDATE via a real, private native one-voter TCP server.

Linux only. No dependency other than Python 3.10+ and the supplied titan binary.
Every size gets a fresh process, directory, SQL fixture and election. Measurements
include transport and durability, not availability or multi-host performance.
"""
from argparse import ArgumentParser
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import platform
import secrets
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import time
import zlib

BATCH = 40_000
SEGMENT = 250
SIZES = (10_000, 100_000, 1_000_000, 10_000_000)
SQL = "UPDATE ledger SET amount=amount+? WHERE id=?"
SCHEMA = "CREATE TABLE ledger (id INTEGER PRIMARY KEY, amount INTEGER NOT NULL)"
POINT = "SELECT amount FROM ledger WHERE id=?"
SUMMARY = "SELECT COUNT(*), SUM(amount) FROM ledger"
CLOCK = time.perf_counter_ns


def check(ok, reason):
    if not ok:
        raise RuntimeError(reason)


def dump(obj):
    return json.dumps(obj, separators=(",", ":"), sort_keys=True, allow_nan=False)


def record(event, **details):
    print(dump({"event": event, **details}), flush=True)


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def kib(path, *keys):
    fields = {line.split(":")[0]: line for line in Path(path).read_text().splitlines()}
    return [int(fields[k].split()[1]) for k in keys]


def pct(values):
    ordered = sorted(values)
    return {f"p{p}": ordered[(len(ordered) * p - 1) // 100] for p in (50, 95, 99)}


def fence(directory):
    """Read both redundant 4 KiB commit-fence sectors independently of TITAN."""
    raw = (directory / "titan.meta").read_bytes()
    check(len(raw) == 8192, "short commit fence")
    seqs = []
    for i in range(2):
        slot = raw[4096 * i:4096 * (i + 1)]
        magic, version, seq = struct.unpack_from("<4sH2xQ", slot)
        check((magic, version, seq % 2) == (b"TFNC", 1, i), "invalid fence header")
        check(zlib.crc32(slot[:-4]) == int.from_bytes(slot[-4:], "little"), "fence CRC")
        seqs.append(seq)
    check(abs(seqs[0] - seqs[1]) == 1, "non-contiguous fence sectors")
    return max(seqs)


def frames(directory, previous):
    """Read a full post-checkpoint WAL; reject truncation or unrelated commits."""
    path = directory / "titan.wal"
    with path.open("rb") as f:
        while header := f.read(32):
            magic, version, seq, size, crc, hcrc = struct.unpack("<4sH2xQQII", header)
            check((magic, version, seq) == (b"TWL1", 1, previous + 1), "WAL frame sequence")
            check(hcrc == zlib.crc32(header[:28]) and size <= (1 << 30), "WAL header")
            payload = f.read(size)
            check(len(payload) == size and crc == zlib.crc32(payload), "WAL payload")
            check(f.read(16) == struct.pack("<4sQI", b"DONE", seq, crc), "WAL footer")
            ops, pos = {}, 4
            count, = struct.unpack_from("<I", payload)
            for _ in range(count):
                present, kn, vn = struct.unpack_from("<BIQ", payload, pos)
                pos += 13
                key = payload[pos:pos + kn]
                pos += kn
                value = payload[pos:pos + vn]
                pos += vn
                check(present in (0, 1) and (present or not vn) and key not in ops,
                      "invalid or repeated WAL operation")
                if present:
                    ops[key] = value
            check(pos == size, "WAL operation size")
            yield size + 48, ops
            previous = seq
        check(f.tell() == path.stat().st_size, "WAL changed during inspection")
    check(previous == fence(directory), "fence and WAL disagree")


def inspect_wals(root, start, samples, incremental):
    """All parsing is after timing. Check each request, not just file length."""
    engine = frames(root / "engine", start["engine"])
    raft = frames(root / "raft", start["raft"])
    for row, (ewal, sql), (rwal, log) in zip(samples, engine, raft, strict=True):
        idx = row["index"]
        logged = json.loads(log[b"raft/log/" + idx.to_bytes(8, "big")])["command"]
        check(logged["sql"] == SQL and logged["params"] == [1, row["key"]]
              and logged["guarded_request"] is True, "unexpected Raft command")
        check(json.loads(log[b"raft/state/1"])["committed"] == idx, "wrong Raft commit")
        meta = sql[b"tx/state/3" if incremental else b"tx/state/2"]
        state = json.loads(meta)
        if incremental:
            check(state["format"] == 3, "not V3")
            state = state["state"]
        receipt = state["receipts"][-1]
        answer = sql[f"tx/result/{idx}".encode()]
        check(state["applied"] == receipt["index"] == idx and receipt["guarded"]
              and receipt["id"] == logged["request_id"]
              and bytes(receipt["result_hash"]) == hashlib.sha256(answer).digest(),
              "effect, guard and index not published in the same frame")
        images = [v for k, v in sql.items() if k.startswith(b"tx/image/")]
        blocks = sum(len(v) for k, v in sql.items() if k.startswith(b"tx/block/"))
        edits = [v for k, v in sql.items() if k.startswith(b"tx/overlay/3/")]
        if incremental:
            check(not images and not blocks and len(edits) == 1, "expected exactly one row edit")
            change = json.loads(edits[0])
            check(change["table"] == "ledger" and change["key"] == row["key"]
                  and change["after"] == [row["key"], row["amount"]], "wrong changed row")
            logical = 0
        else:
            check(not edits and len(images) == 1, "baseline did not persist a full logical image")
            image = images[0]
            logical = (struct.unpack_from("<Q", image, 8)[0] if image.startswith(b"TITCHK01")
                       else len(image))
        row.update(engine_wal_B=ewal, raft_wal_B=rwal, total_wal_B=ewal + rwal,
                   metadata_B=len(meta), receipt_B=len(answer), new_chunks_B=blocks,
                   image_encoded_B=logical, overlay_encoded_B=sum(map(len, edits)))
    for name in start:
        check(sum(row[name + "_wal_B"] for row in samples)
              == (root / name / "titan.wal").stat().st_size, "unaccounted WAL bytes")


class Voter:
    def __init__(self, path, binary, incremental):
        self.path, self.binary = path, binary
        self.proc = None
        self.env = {k: v for k, v in os.environ.items() if not k.startswith("TITAN_")}
        self.env.update(TITAN_TOKEN=secrets.token_hex(24), TITAN_PEER_TOKEN=secrets.token_hex(24))
        if incremental:
            self.env["TITAN_INCREMENTAL_SQL"] = "1"

    def start(self):
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            self.addr = sock.getsockname()
        self.proc = subprocess.Popen(
            [str(self.binary), "--id", "1", "--peers", f"1=127.0.0.1:{self.addr[1]}",
             "--data", str(self.path)], stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, env=self.env)
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            check(self.proc.poll() is None, "voter exited before election")
            try:
                status = self.request(type="status")["result"]
            except ConnectionRefusedError:
                status = None
            if (status and status["role"] == "leader" and status["applied_index"] > 0
                    and status["commit_index"] == status["applied_index"] == status["last_log_index"]):
                return status
            time.sleep(.04)
        raise TimeoutError("voter election timeout")

    def kill(self):
        if self.proc and self.proc.poll() is None:
            self.proc.kill()
            check(self.proc.wait(timeout=10) == -9, "unexpected voter termination")
        else:
            raise RuntimeError("voter exited unexpectedly")

    def memory(self):
        return kib(f"/proc/{self.proc.pid}/status", "VmRSS", "VmHWM")

    def request(self, **args):
        packet = dump({**args, "token": self.env["TITAN_TOKEN"]}).encode() + b"\n"
        with socket.create_connection(self.addr, timeout=15) as sock:
            sock.sendall(packet)
            with sock.makefile("rb") as src:
                raw = src.readline(8 * 1024 * 1024 + 1)
        check(raw.endswith(b"\n"), "invalid reply")
        reply = json.loads(raw)
        check(reply.get("ok") is True, f"RPC failed: {reply.get('code')}: {reply.get('error')}")
        return reply

    def query(self, sql, *params):
        reply = self.request(type="query", sql=sql, params=params)
        check(reply["read_path"] == "quorum", "expected quorum read")
        return reply["result"]

    def checkpoint(self, index):
        result = self.request(type="checkpoint")["result"]
        check(result["commit_index"] == result["applied_index"] == index, "checkpoint frontier")
        check(all((self.path / name / "titan.wal").stat().st_size == 0
                  for name in ("engine", "raft")), "WAL not reset")
        return {name: fence(self.path / name) for name in ("engine", "raft")}


def operation(i, key, index):
    return dict(type="sql", sql=SQL, params=[1, key], guarded_request_id=f"r1.{index + 8}.{i:032x}")


def run(v, n, ops, incremental):
    v.start()
    start = CLOCK()
    v.request(type="sql", sql=SCHEMA)
    for lo in range(0, n, BATCH):
        hi = min(n, lo + BATCH)
        sql = "INSERT INTO ledger VALUES " + ",".join(f"({k},10000)" for k in range(lo, hi))
        batch = v.request(type="sql", sql=sql)
        check(batch["result"]["affected"] == hi - lo, "short ingest")
    seeded = batch["index"]
    check(v.query(SUMMARY)["rows"] == [[n, n * 10000]], "fixture aggregate")
    # First eligible guarded point activation happens outside the measured region.
    warm = v.request(**operation(0, n - 1, seeded + 1))
    index = warm["index"]
    check(index == seeded + 1 and warm["result"]["affected"] == 1, "warmup did not commit")
    counts = Counter({n - 1: 1})
    check(v.query(POINT, n - 1)["rows"] == [[10001]], "warmup verification")
    record("fixture", rows=n, ingest_and_warmup_ns=CLOCK() - start, index=index,
           rss_and_hwm_KiB=v.memory(), operations=ops)
    samples, timed_ns, checkpoints_ns = [], 0, 0
    elapsed = CLOCK()
    for pos in range(0, ops, SEGMENT):
        before = CLOCK()
        fences = v.checkpoint(index)
        checkpoint_ns = CLOCK() - before
        checkpoints_ns += checkpoint_ns
        group = []
        first = CLOCK()
        for i in range(pos + 1, min(ops, pos + SEGMENT) + 1):
            # Prime stride is coprime to all supported fixture sizes.
            key = (499729 * i + 1234) % n
            req = operation(i, key, index + 1)
            t = CLOCK()
            res = v.request(**req)
            ns = CLOCK() - t
            index += 1
            check(res["index"] == index and res["result"]["affected"] == 1, "missing mutation")
            counts[key] += 1
            group.append(dict(op=i, key=key, index=index, amount=10000 + counts[key], latency_ns=ns))
        duration = CLOCK() - first
        timed_ns += duration
        rss, peak = v.memory()
        inspect_wals(v.path, fences, group, incremental)
        status = v.request(type="status")["result"]
        eng = status["engine"]
        profile = eng["last_local_apply"]
        check(profile["index"] == index and profile.get("incremental", False) is incremental,
              "last apply path mismatch")
        if incremental:
            check(profile["logical_image_bytes"] == 0 and profile["incremental_payload_bytes"] > 0,
                  "incremental apply reports full-image encoding or missing payload")
        for db, st in (("engine", eng["storage"]), ("raft", status["storage"])):
            check(st["sequence"] == fences[db] + len(group)
                  and st["wal_bytes"] == sum(x[db + "_wal_B"] for x in group),
                  "engine and independent WAL counters differ")
        for row in group:
            record("sample", rows=n, **row)
        record("segment", rows=n, through=group[-1]["op"], duration_ns=duration,
               checkpoint_before_ns=checkpoint_ns, rss_KiB=rss, peak_rss_KiB=peak,
               previous_fences=fences, after_fences={k: fence(v.path / k) for k in fences},
               engine_last_apply=profile, engine_last_write=eng["storage"]["last_local_write"],
               raft_last_write=status["storage"]["last_local_write"])
        samples.extend(group)
    elapsed = CLOCK() - elapsed
    # SIGKILL without a final checkpoint; verify every modified key and the last
    # receipt after reopening. This is not a storage-device power-loss test.
    v.kill()
    reopened = v.start()
    check(reopened["applied_index"] >= index, "restart regressed the applied index")
    check(v.request(**req)["result"]["affected"] == 1, "final guarded retry failed")
    check(v.query(SUMMARY)["rows"] == [[n, n * 10000 + ops + 1]], "aggregate after restart and retry")
    for key, count in counts.items():
        result = v.query(POINT, key)
        check(result["rows"] == [[10000 + count]], "recovered wrong row")
        check(any(p["operator"] == "Primary Key Index Scan" for p in result["plan"]),
              "recovered query did not use primary index")
    final_hash = v.request(type="status")["result"]["engine"]["data_sha256"]
    check(len(final_hash) == 64 and final_hash == eng["data_sha256"], "recovered digest mismatch")
    metrics = {k: pct([s[k] for s in samples]) for k in samples[0]
               if k.endswith("_B") or k == "latency_ns"}
    record("verified", rows=n, operations=len(samples), metrics=metrics, peak_rss_KiB=peak,
           timed_segments_ns=timed_ns, timed_mutations_per_s=ops * 1e9 / timed_ns,
           all_segments_including_checkpoints_and_inspection_ns=elapsed,
           checkpoint_total_ns=checkpoints_ns, applied_before_kill=index,
           applied_after_restart=reopened["applied_index"], verified_keys=len(counts),
           recovered_digest=final_hash, total_wal_B=sum(x["total_wal_B"] for x in samples))


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--mode", choices=("baseline", "incremental"), required=True)
    parser.add_argument("--work-parent", type=Path, required=True)
    parser.add_argument("--rows", nargs="+", type=int, choices=SIZES, default=SIZES[:3])
    parser.add_argument("--ops", type=int, default=1000)
    args = parser.parse_args()
    if not 1 <= args.ops <= 1000 or len(set(args.rows)) != len(args.rows):
        parser.error("use 1..1000 operations and distinct dataset sizes")
    binary = args.binary.resolve(strict=True)
    parent = args.work_parent.resolve(strict=True)
    check(sys.platform == "linux" and binary.is_file() and parent.is_dir(), "expected Linux paths")
    record("start", binary_sha256=sha(binary), harness_sha256=sha(Path(__file__)),
           scope="one native TITAN voter over loopback TCP; sequential guarded mutation ACKs; no TLS",
           sizes=args.rows, mode=args.mode, operations=args.ops, schema=SCHEMA, mutation=SQL,
           segment_size=SEGMENT, seed_batch=BATCH, platform=platform.platform(),
           cpu_count=os.cpu_count(), total_ram_KiB=kib("/proc/meminfo", "MemTotal")[0],
           clock="perf_counter_ns", unix_start_ns=time.time_ns())
    failures = 0
    for n in args.rows:
        free_kib, = kib("/proc/meminfo", "MemAvailable")
        free_disk = shutil.disk_usage(parent).free
        if n == 10_000_000 and (free_kib < 12 * 1024**2 or free_disk < 10 * 1024**3):
            record("skipped", rows=n, available_ram_KiB=free_kib, available_disk_B=free_disk,
                   reason="10M safety floor: 12 GiB available memory and 10 GiB free disk")
            continue
        try:
            with tempfile.TemporaryDirectory(dir=parent, prefix="titan-inc-bench-") as root:
                v = Voter(Path(root), binary, args.mode == "incremental")
                try:
                    run(v, n, args.ops, args.mode == "incremental")
                finally:
                    if v.proc and v.proc.poll() is None:
                        v.kill()
        except Exception as exc:
            failures += 1
            record("failed", rows=n, reason=f"{type(exc).__name__}: {exc}")
    record("end", failures=failures, unix_end_ns=time.time_ns())
    return int(failures != 0)


if __name__ == "__main__":
    sys.exit(main())
