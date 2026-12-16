#!/usr/bin/env python3
"""Measure guarded native SQL mutation and quorum read ACKs on three private TITAN voters."""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import socket
import sys
import subprocess
import tempfile
import threading
import time

CLOCK = time.perf_counter_ns
VOTERS = (1, 2, 3)
SCHEMA = "CREATE TABLE ledger (id INTEGER PRIMARY KEY, amount INTEGER NOT NULL)"
WRITE = "UPDATE ledger SET amount=amount+? WHERE id=?"
READ = "SELECT amount FROM ledger WHERE id=?"
TOTAL = "SELECT COUNT(*), SUM(amount) FROM ledger"
BATCH = 40_000


def check(ok, why):
    if not ok:
        raise RuntimeError(why)


def emit(event, **details):
    print(json.dumps({"event": event, **details}, separators=(",", ":"), sort_keys=True,
                     allow_nan=False), flush=True)


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def proc(path, *keys):
    lines = dict(line.split(":", 1) for line in Path(path).read_text().splitlines() if ":" in line)
    return {k: int(lines[k].split()[0]) for k in keys}


def host(parent):
    cpu = Path("/proc/cpuinfo").read_text().split("\n\n")[0]
    model = next((s.split(":", 1)[1].strip() for s in cpu.splitlines()
                  if s.startswith("model name")), None)
    device = parent.stat().st_dev
    major_minor = f"{os.major(device)}:{os.minor(device)}"
    fs = next((s.split(" - ")[1].split()[0] for s in Path("/proc/self/mountinfo").read_text().splitlines()
               if s.split()[2] == major_minor), None)
    return dict(kernel=platform.release(), arch=platform.machine(), python=platform.python_version(),
                model=model, cpu_count=os.cpu_count(), cpu_affinity=sorted(os.sched_getaffinity(0)),
                memory_KiB=proc("/proc/meminfo", "MemTotal", "MemAvailable"),
                filesystem=fs, free_disk_B=shutil.disk_usage(parent).free,
                clock_ticks_s=os.sysconf("SC_CLK_TCK"), load_avg=os.getloadavg())


def resources(c):
    # Process-wide counters. high water marks are per PID since process start.
    voters = []
    for voter, p in c.processes.items():
        path = Path("/proc") / str(p.pid)
        stats = (path / "stat").read_text().rsplit(")", 1)[1].split()
        voters.append(dict(voter=voter, user_ticks=int(stats[11]), system_ticks=int(stats[12]),
                           memory_KiB=proc(path / "status", "VmRSS", "VmHWM"),
                           io=proc(path / "io", "read_bytes", "write_bytes", "rchar", "wchar",
                                   "syscr", "syscw", "cancelled_write_bytes")))
    return dict(at_ns=CLOCK(), voters=voters)


def usage(c):
    # Sampling path-visible files only. Renames/deletions can occur while walking.
    apparent, allocated = 0, 0
    for root, dirs, names in os.walk(c.root):
        for name in names:
            try:
                st = os.stat(os.path.join(root, name))
            except FileNotFoundError:
                continue
            apparent += st.st_size
            allocated += st.st_blocks * 512
    return dict(at_ns=CLOCK(), path_size_B=apparent, path_allocated_B=allocated,
                rss_sum_KiB=sum(proc(f"/proc/{p.pid}/status", "VmRSS")["VmRSS"]
                                for p in c.processes.values()))


def sample_usage(c, delay, stop, records):
    while not stop.wait(delay):
        records.append(usage(c))


def dist(values):
    ordered = sorted(values)
    if not ordered:
        return None
    return dict(n=len(ordered), max_ns=ordered[-1], **{
        label: ordered[(p * len(ordered) - 1) // 1000]
        for label, p in (("p50_ns", 500), ("p95_ns", 950), ("p99_ns", 990), ("p99_9_ns", 999))
    })


def transact(c, voter, req, sent=None):
    """Client view: start before serialization; ACK ends when reply decoded, prior to close."""
    check(voter in c.processes and c.processes[voter].poll() is None, "not a live fixture voter")
    start = CLOCK()
    wire = (json.dumps({"token": c.admin, **req}, separators=(",", ":")) + "\n").encode()
    prepared = CLOCK()
    with socket.create_connection(("127.0.0.1", c.ports[voter]), timeout=12) as sock:
        connected = CLOCK()
        sock.sendall(wire)
        dispatched = CLOCK()
        if sent is not None:
            sent.set()
        with sock.makefile("rb") as stream:
            raw = stream.readline(9 * 1024 * 1024)
            received = CLOCK()
            check(raw.endswith(b"\n"), f"incomplete {req['type']} response")
            reply = json.loads(raw)
            ack = CLOCK()
    trace = dict(start_ns=start, encoded_ns=prepared, connected_ns=connected,
                 sent_ns=dispatched, received_ns=received, ack_ns=ack, ack_latency_ns=ack-start,
                 sent_B=len(wire), received_B=len(raw))
    if reply.get("ok") is not True:
        emit("rejected_rpc", voter=voter, rpc=req["type"], **trace,
             **{k: reply.get(k) for k in ("code", "index", "term", "leader_id")})
        raise RuntimeError(f"voter {voter} {req['type']}: {reply.get('code')}")
    return reply, trace


def diagnostics(c):
    # Observation only, after timings have stopped. Never replay a failed request.
    for voter in VOTERS:
        try:
            s = c.status(voter)
            if s:
                emit("after_failure", voter=voter, **{k:s.get(k) for k in (
                    "term", "leader_id", "role", "commit_index", "applied_index",
                    "snapshot_index", "last_log_index", "metrics")})
            else:
                emit("after_failure", voter=voter, status="unavailable")
        except Exception as exc:
            emit("after_failure", voter=voter, status=type(exc).__name__)



def mutation(i, k, previous):
    return dict(type="sql", sql=WRITE, params=[1, k],
                guarded_request_id=f"r1.{previous+9}.{i:032x}")


def verify_frontier(c, stage, leader, term, index, expect_incremental=True):
    views = []
    for voter in VOTERS:
        s = c.caught(voter, index)
        e = s["engine"]
        check(s["id"] == voter and s["term"] == term and s["leader_id"] == leader
              and (s["role"] == "leader") == (voter == leader)
              and s["applied_index"] == s["commit_index"] == e["applied_index"] == index
              and e["incremental_sql"] is True, f"{stage}: bad frontier or membership at {voter}")
        check(not e["data_hash_error"] and isinstance(e["data_sha256"], str)
              and len(e["data_sha256"]) == 64, f"{stage}: invalid digest")
        p = e["last_local_apply"]
        if expect_incremental:
            check(p["index"] == index and p["incremental"] is True and p["logical_image_bytes"] == 0
                  and p["incremental_payload_bytes"] > 0, f"{stage}: last apply not V3")
        views.append(dict(voter=voter, term=term, role=s["role"], leader=leader, index=index,
                          data_sha256=e["data_sha256"], snapshot_index=s["snapshot_index"],
                          deduplicated=e["deduplicated"], metrics=s["metrics"], local_apply=p,
                          engine_storage=e["storage"],
                          raft_storage=s["storage"]))
    check(len({(v["data_sha256"], v["deduplicated"]) for v in views}) == 1,
          f"{stage}: digest or deduplication counter mismatch")
    emit("frontier", stage=stage, voters=views)
    return views


def verified_read(reply, term, index, amount):
    check(reply["term"] == term and reply["index"] == index and reply["read_path"] == "quorum"
          and reply["result"]["rows"] == [[amount]]
          and any(p["operator"] == "Primary Key Index Scan" and p["actual_rows"] == 1
                  for p in reply["result"]["plan"]), "non-quorum, stale, wrong or unindexed result")


def clock_bound(views):
    # For each successful local probe the actor sampled now_ns between client
    # request start and reply receipt. Intersect the possible clock offsets.
    lo = max(t["start_ns"] - t["status"]["now_ns"] for t in views)
    hi = min(t["received_ns"] - t["status"]["now_ns"] for t in views)
    check(lo <= hi, "inconsistent client/actor monotonic clocks")
    return lo, hi


def construction(rows, views, jobs):
    lo, hi = clock_bound(views)
    windows = []
    for job in jobs:
        if job.get("build_start_ns") is None or job.get("build_end_ns") is None:
            continue
        a, b = job["build_start_ns"], job["build_end_ns"]
        check(a <= b and (not windows or a >= windows[-1][1]), "invalid build intervals")
        windows.append((a, b))
    witness = {}
    if windows:
        check(len(windows) == len(jobs), "missing build intervals")
        for kind in ("write", "read"):
            definite = possible = i = 0
            for row in rows:
                if row["kind"] != kind:
                    continue
                ack = row["ack_ns"]
                while i < len(windows) and ack >= windows[i][1] + hi:
                    i += 1
                if i < len(windows):
                    a, b = windows[i]
                    definite += a + hi <= ack < b + lo
                    possible += a + lo <= ack < b + hi
            witness[kind] = dict(definite=definite, possible_including_definite=possible)
    return dict(client_minus_actor_ns=[lo, hi], acks_during_build=witness or None,
                timing={field: dist([job[field] for job in jobs if job.get(field) is not None])
                        for field in ("capture_ns", "build_ns", "publish_ns", "runtime_swap_ns",
                                      "retire_ns", "checkpoint_ns")})


def inspect_actor(c, leader, term, index):
    reply, trace = transact(c, leader, {"type": "maintenance_status"})
    status = reply["result"]
    check(status["mode"] == c.mode and status["role"] == "leader" and status["term"] == term
          and status["leader_id"] == leader and status["applied_index"] == index
          and status["commit_index"] == index, "wrong actor mode or frontier")
    return dict(status=status, **trace)


def collect(c, lead, term, index, cp, probes, jobs, drain):
    deadline = CLOCK()+30_000_000_000
    while True:
        observation = inspect_actor(c, lead, term, index)
        probes.append(observation)
        status = observation["status"]
        if status["state"] == "idle":
            job = status["last"]
            check(job and job["id"] == cp["id"] and status["published"] == len(jobs)+1,
                  "missing or unexpected publication")
            jobs.append(job)
            return
        check(drain and CLOCK() < deadline, "checkpoint did not finish before next trigger or timeout")
        time.sleep(0.005)


def checkpoint(c, leader, after_pair, sent):
    if c.mode != "full":
        reply, trace = transact(c, leader, {"type": "engine_checkpoint"}, sent)
        result = reply["result"]
        check(result["accepted"] is True and result["completed"] is (c.mode != "background"),
              "wrong engine checkpoint mode")
        return dict(after_pair=after_pair, id=result["id"], **trace)
    reply, trace = transact(c, leader, {"type": "checkpoint"}, sent)
    result = reply["result"]
    check(result["id"] == leader and result["applied_index"] == result["commit_index"],
          "checkpoint returned inconsistent frontier")
    return dict(after_pair=after_pair, index=result["applied_index"], **trace)


def summarize(rows, cps, begin, end, drained):
    output = {}
    for kind in ("write", "read"):
        samples = [r for r in rows if r["kind"] == kind]
        overlap, inside, cursor = [], 0, 0
        for row in samples:
            while cursor < len(cps) and cps[cursor]["ack_ns"] <= row["start_ns"]:
                cursor += 1
            if cursor < len(cps) and cps[cursor]["sent_ns"] < row["ack_ns"]:
                overlap.append(row["ack_latency_ns"])
                inside += row["ack_ns"] < cps[cursor]["ack_ns"]
        output[kind] = dict(ack=dist([r["ack_latency_ns"] for r in samples]),
                            intersects_checkpoint_rpc=dist(overlap), acks_inside_checkpoint_rpc=inside)
    return dict(latency=output, checkpoint_rpc=dist([cp["ack_latency_ns"] for cp in cps]),
                max_foreground_ack_gap_ns=max(b["ack_ns"]-a["ack_ns"]
                                              for a, b in zip(rows, rows[1:])),
                start_ns=begin, foreground_end_ns=end, drain_end_ns=drained,
                foreground_ops_per_s=len(rows)*1e9/(end-begin),
                ops_per_s_including_drain=len(rows)*1e9/(drained-begin))


def measure(c, args, lead, term, index, counts):
    checkpoints, rows, usage_records = [], [], [usage(c)]
    stop, future = threading.Event(), None
    probes, jobs = [], []
    if c.mode != "full":
        for _ in range(3):
            probes.append(inspect_actor(c, lead, term, index))
        check(probes[-1]["status"]["state"] == "idle" and probes[-1]["status"]["published"] == 0,
              "pre-existing maintenance")
    before = resources(c)
    with ThreadPoolExecutor(max_workers=2) as pool:
        monitor = pool.submit(sample_usage, c, args.sample_ms/1000, stop, usage_records)
        try:
            begin = CLOCK()
            for i in range(1, args.pairs + 1):
                if i-1 in args.checkpoint_after:
                    if future is not None:
                        check(future.done(), "previous checkpoint RPC still in flight")
                        checkpoints.append(future.result())
                        if c.mode != "full":
                            collect(c, lead, term, index, checkpoints[-1], probes, jobs, False)
                    sent = threading.Event()
                    future = pool.submit(checkpoint, c, lead, i-1, sent)
                    if not sent.wait(5):
                        future.result()
                        raise RuntimeError("no checkpoint send confirmation")
                k = (499729*i + 1234) % args.rows
                req = mutation(i, k, index)
                write, timing = transact(c, lead, req)
                check(write["term"] == term and write["index"] == index+1
                      and write["result"]["affected"] == 1, "wrong write frontier or effect")
                index += 1
                counts[k] += 1
                value = 10000 + counts[k]
                rows.append(dict(kind="write", pair=i, key=k, amount=value, index=index, term=term,
                                 affected=write["result"]["affected"], **timing))
                read, timing = transact(c, lead, {"type": "query", "sql": READ, "params": [k]})
                verified_read(read, term, index, value)
                rows.append(dict(kind="read", pair=i, key=k, amount=value, index=index, term=term,
                                 read_path=read["read_path"], **timing))
            end = CLOCK()
            if future is not None:
                checkpoints.append(future.result())
                if c.mode != "full":
                    collect(c, lead, term, index, checkpoints[-1], probes, jobs, True)
            drained = CLOCK()
            if c.mode != "full":
                for _ in range(3):
                    probes.append(inspect_actor(c, lead, term, index))
        finally:
            stop.set()
            monitor.result()
            if future is not None and sys.exc_info()[0] is not None:
                try:
                    final = future.result()
                    if not checkpoints or final != checkpoints[-1]:
                        checkpoints.append(final)
                except Exception as exc:
                    emit("checkpoint_failure", error_type=type(exc).__name__)
            for row in rows:
                emit("sample", **row)
            for cp in checkpoints:
                emit("checkpoint_rpc", **cp)
            for view in probes:
                emit("actor_probe", **view)
    after = resources(c)
    usage_records.append(usage(c))
    for sample in usage_records:
        emit("usage", **sample)
    emit("resource_endpoints", before=before, after=after)
    metrics = summarize(rows, checkpoints, begin, end, drained)
    if probes:
        metrics["actor"] = construction(rows, probes, jobs)
    return index, req, write, metrics, checkpoints


def run(c, args, semantic):
    started = CLOCK()
    for voter in VOTERS:
        c.start(voter)
    elected = c.elect()
    lead, term, index = elected["id"], elected["term"], elected["applied_index"]
    emit("elected", leader=lead, term=term, index=index)
    n = args.rows
    created = c.ok(lead, {"type": "sql", "sql": SCHEMA})
    check(created["index"] == index+1 and created["term"] == term, "bad schema ACK")
    index = created["index"]
    for lo in range(0, n, BATCH):
        hi = min(n, lo+BATCH)
        sql = "INSERT INTO ledger VALUES " + ",".join(f"({k},10000)" for k in range(lo, hi))
        batch = c.ok(lead, {"type": "sql", "sql": sql})
        check(batch["index"] == index+1 and batch["term"] == term
              and batch["result"]["affected"] == hi-lo, "short or stale seed")
        index = batch["index"]
        emit("seed_batch", rows_through=hi, index=index)
    warm = c.ok(lead, mutation(0, n-1, index))
    check(warm["index"] == index+1 and warm["term"] == term and warm["result"]["affected"] == 1,
          "warmup failed")
    index += 1
    counts = Counter({n-1:1})
    verified_read(c.ok(lead, {"type": "query", "sql": READ, "params": [n-1]}), term, index, 10001)
    verify_frontier(c, "warm", lead, term, index)
    emit("ready", fixture_ns=CLOCK()-started, index=index, leader=lead, term=term)
    index, retry, receipt, metrics, cps = measure(c, args, lead, term, index, counts)
    views = verify_frontier(c, "after", lead, term, index)
    digest = views[0]["data_sha256"]
    if cps and c.mode == "full":
        check(next(v for v in views if v["voter"] == lead)["snapshot_index"] >= cps[-1]["index"],
              "missing acknowledged snapshot")
    # Crash all processes; do not request a clean final checkpoint. Check retained result + state.
    for voter in VOTERS:
        c.stop(voter)
    for voter in VOTERS:
        c.start(voter)
    restart = c.elect()
    leader, reopened, fresh_term = restart["id"], restart["applied_index"], restart["term"]
    check(reopened > index and fresh_term > term, "restart did not establish new term")
    answer = c.ok(leader, retry)
    check(answer["index"] == reopened+1 and answer["term"] == fresh_term
          and semantic(answer) == semantic(receipt), "last guarded retry result mismatch")
    replayed = answer["index"]
    total = c.ok(leader, {"type": "query", "sql": TOTAL})
    emit("replay", index=reopened, reply_index=replayed, observed=total,
         retained=semantic(receipt), replay=semantic(answer))
    check(total["read_path"] == "quorum" and total["index"] == replayed and total["term"] == fresh_term
          and total["result"]["rows"] == [[n,10000*n+args.pairs+1]], "restart count/sum or retry effect")
    for key, times in counts.items():
        reply = c.ok(leader, {"type": "query", "sql": READ, "params": [key]})
        verified_read(reply, fresh_term, replayed, 10000+times)
    recovered = verify_frontier(c, "restart", leader, fresh_term, replayed, False)
    check(recovered[0]["data_sha256"] == digest and all(
        v["deduplicated"] == views[0]["deduplicated"]+1 for v in recovered),
        "replay was not deduplicated or restart changed logical data")
    emit("verified", digest=digest, touched_keys=len(counts), pre_kill=index,
         reopened=reopened, stable_measured_term=term, summary=metrics)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--work-parent", type=Path, required=True)
    parser.add_argument("--mode", choices=("full", "legacy-sync", "generation-sync", "background"),
                        default="full", help="full = original admin Raft+both stores; others engine only")
    parser.add_argument("--rows", type=int, required=True)
    parser.add_argument("--pairs", type=int, required=True)
    parser.add_argument("--checkpoint-after", type=int, nargs="+", default=[])
    parser.add_argument("--sample-ms", type=int, default=20)
    args = parser.parse_args()
    if not 100 <= args.rows <= 1_000_000 or not 2 <= args.pairs <= 100_000:
        parser.error("use 100..1000000 rows and 2..100000 pairs")
    if args.checkpoint_after != sorted(set(args.checkpoint_after)) or not all(
            0 < i < args.pairs for i in args.checkpoint_after) or not 5 <= args.sample_ms <= 1000:
        parser.error("use increasing distinct checkpoint positions within workload; sample-ms 5..1000")
    check(sys.platform == "linux", "requires Linux")
    binary = args.binary.resolve(strict=True)
    parent = args.work_parent.resolve(strict=True)
    tests = args.source_root.resolve(strict=True) / "tests"
    sys.path.insert(0, str(tests))
    from core_qualification_guarded_live import PrivateCluster, semantic
    from core_incremental_three_voter import IncrementalCluster

    class Cluster(PrivateCluster):
        mode = args.mode

        def start(self, i):
            if self.mode == "full":
                return IncrementalCluster.start(self, i)
            check(i not in self.processes, "unexpected double start")
            env = {k: v for k, v in os.environ.items() if not k.upper().startswith("TITAN_")}
            env.update(TITAN_TOKEN=self.admin, TITAN_PEER_TOKEN=self.peer, TITAN_INCREMENTAL_SQL="1",
                       TITAN_CHECKPOINT_MODE=self.mode, TITAN_CHECKPOINT_THRESHOLD_BYTES="0",
                       TITAN_CHECKPOINT_MAX_DEBT_BYTES="0")
            with (self.root / f"voter-{i}.log").open("ab") as log:
                self.processes[i] = subprocess.Popen(
                    [str(self.binary), "--id", str(i), "--peers", self.peers,
                     "--data", str(self.root / f"voter-{i}")],
                    env=env, stdin=subprocess.DEVNULL, stdout=log, stderr=log)

    machine = host(parent)
    emit("start", format_version=2, binary_sha256=sha(binary), harness_sha256=sha(Path(__file__)),
         fixture_sha256={p: sha(tests/p) for p in ("core_incremental_three_voter.py",
                                                 "core_qualification_guarded_live.py")},
         scope="3 native loopback voters; V3 guarded SQL + quorum reads; auth; no TLS; durable defaults",
         workload="closed-loop serial write/read; optional parallel checkpoint RPC; no timed retries",
         mode=args.mode, checkpoint_scope="Raft snapshot + both stores" if args.mode == "full"
         else "engine-only, explicit trigger, engine automatic threshold and debt watermark disabled",
         schema=SCHEMA, mutation=WRITE, read=READ, rows=args.rows, seed_batch=BATCH, pairs=args.pairs,
         checkpoint_after=args.checkpoint_after, sample_ms=args.sample_ms, host=machine,
         clock="perf_counter_ns", unix_start_ns=time.time_ns())
    check(machine["free_disk_B"] >= max(128*1024**2, args.rows*2048)
          and machine["memory_KiB"]["MemAvailable"] >= max(256*1024, args.rows*4), "resource floor")
    with tempfile.TemporaryDirectory(dir=parent, prefix="velocity-native-") as root:
        cluster = Cluster(binary, Path(root))
        try:
            run(cluster, args, semantic)
        except Exception:
            diagnostics(cluster)
            raise
        finally:
            cluster.dispose()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        emit("failed", error_type=type(exc).__name__, reason=str(exc)[:300])
        raise
