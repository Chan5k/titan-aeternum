#!/usr/bin/env python3
"""Native one-voter functional matrix. Use --measure only on a quiet host.

No framing changes, rate-limit overrides or relaxed durability. The mixed
case is 8 concurrent readers plus 1 synchronous guarded writer. This is
not an in-process benchmark or distributed throughput qualification.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
import os
from pathlib import Path
import tempfile
from threading import Barrier, Lock
from time import perf_counter_ns

from core_parallel_reads_live import AGG, POINT, RANGE, QueryCluster
from core_qualification_guarded_live import check, evidence, guard, update


def usage(pid):
    proc = Path("/proc") / str(pid)
    if not (proc / "stat").is_file():
        return None, None
    clocks = (proc / "stat").read_text().rsplit(")", 1)[1].split()
    rss = next(line for line in (proc / "status").read_text().splitlines() if line.startswith("VmHWM:"))
    return (int(clocks[11]) + int(clocks[12])) / os.sysconf("SC_CLK_TCK"), int(rss.split()[1]) * 1024


def run(cluster, workload, measure):
    c = cluster
    c.peers = f"1=127.0.0.1:{c.ports[1]}"
    c.start(1)
    state = c.elect()
    check(state["parallel_reads"]["workers"] == c.workers, "worker count not applied")
    c.ok(1, {"type": "sql", "sql": "CREATE TABLE ledger (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL)"})
    values = ",".join(f"({i},0)" for i in range(1, 161))
    first = c.ok(1, {"type": "sql", "sql": "INSERT INTO ledger VALUES " + values})["index"]
    nc, steps = 8, 36
    mutations = 12 if workload == "mixed" else 0
    barrier = Barrier(nc + bool(mutations) + 1, timeout=10)
    latest = [(first, 0)]
    lock = Lock()
    samples = []

    def writer():
        barrier.wait()
        for value in range(1, mutations + 1):
            t0 = perf_counter_ns()
            reply = c.ok(1, update(1, 1, rid=guard(first + 100, value)))
            elapsed = perf_counter_ns() - t0
            check(reply["result"]["affected"] == 1, "wrong guard result")
            with lock:
                latest.append((reply["index"], value))
                samples.append(("write", elapsed))

    def reader(slot):
        barrier.wait()
        seen = []
        for j in range(steps):
            i = (j + slot) % 3 if workload == "mixed" else 0
            text = (POINT, RANGE, AGG)[i]
            with lock:
                floor = latest[-1][0]
            t0 = perf_counter_ns()
            response = c.ok(1, {"type": "query", "token": c.reader, "sql": text})
            elapsed = perf_counter_ns() - t0
            check(response["read_path"] == "quorum" and response["index"] >= floor,
                  "missing quorum or stale frontier")
            rows = response["result"]["rows"]
            if i == 1:
                check(rows[0][0] == 1 and rows[1:] == [[v, 0] for v in range(2, 129)],
                      "bad range")
            if i == 2:
                check(len(rows) == 1 and rows[0][1] == 128, "bad aggregate")
            seen.append((response["index"], rows[0][int(i == 1)]))
            with lock:
                samples.append((("point", "range", "aggregate")[i], elapsed))
        return seen

    with ThreadPoolExecutor(max_workers=nc + 1) as threads:
        writes = threads.submit(writer) if mutations else None
        tasks = [threads.submit(reader, i) for i in range(nc)]
        if measure:
            cpu_start, _ = usage(c.processes[1].pid)
            t0 = perf_counter_ns()
        barrier.wait()
        histories = [task.result() for task in tasks]
        if writes:
            writes.result()
        if measure:
            duration = perf_counter_ns() - t0
            cpu_end, rss = usage(c.processes[1].pid)
    versions = dict(latest)
    check(len(versions) == mutations + 1, "missing or repeated mutation index")
    for seq in histories:
        check(len(seq) == steps, "incomplete reader")
        for idx, value in seq:
            check(idx in versions and versions[idx] == value, "wrong version at reported cut")
    end = c.status(1)
    s = end["parallel_reads"]
    check(end["applied_index"] == latest[-1][0], "unexpected applied suffix")
    check(len(samples) == nc * steps + mutations, "missing samples")
    if mutations:
        profile = end["engine"]["last_local_apply"]
        check(profile["incremental"] and profile["logical_image_bytes"] == 0,
              "last guarded mutation did not use incremental apply")
    if c.workers:
        check(s["submitted"] == s["completed"] == nc * steps and not s["fallback"]
              and not s["worker_failed"] and not s["outstanding"] and not s["charged_bytes"]
              and not s["busy"] and 1 <= s["peak_active"] <= c.workers,
              "worker eligibility or resource accounting mismatch")
    result = dict(workers=c.workers, workload=workload, quorum_reads=nc * steps,
                  guarded_writes=mutations, verified_frontiers=len(versions),
                  peak_active=s.get("peak_active"), peak_charged_bytes=s.get("peak_charged_bytes"))
    if measure:
        result.update(duration_ns=duration, end_to_end_ops_s=1e9 * len(samples) / duration,
                      client_samples_ns=samples, peak_rss_bytes=rss, worker_stats=s,
                      process_cpu_pct=None if cpu_start is None else 1e11 * (cpu_end - cpu_start) / duration)
    return result


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--binary", required=True, type=Path)
    p.add_argument("--work-parent", required=True, type=Path)
    p.add_argument("--measure", action="store_true", help="include raw samples; use a quiet host")
    p.add_argument("--workers", type=int, nargs="+", default=[0, 1, 2, 4, 8, 12, 16, 24])
    args = p.parse_args()
    binary, parent = args.binary.resolve(strict=True), args.work_parent.resolve(strict=True)
    evidence("parallel_matrix_start", binary_sha256=sha256(binary.read_bytes()).hexdigest(),
             source_sha256=sha256(Path(__file__).read_bytes()).hexdigest(),
             helpers={f: sha256(Path(__file__).with_name(f).read_bytes()).hexdigest()
                      for f in ["core_parallel_reads_live.py", "core_qualification_guarded_live.py"]},
             measurement=args.measure, voters=1, clients=8)
    for count in args.workers:
        for workload in (["point", "mixed"] if args.measure else ["mixed"]):
            with tempfile.TemporaryDirectory(prefix="titan-query-matrix-", dir=parent) as tmp:
                cluster = QueryCluster(binary, Path(tmp), workers=count)
                try:
                    evidence("parallel_matrix", **run(cluster, workload, args.measure))
                finally:
                    cluster.dispose()
