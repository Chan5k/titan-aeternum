#!/usr/bin/env python3
"""Run the identical release profiler and live three-voter drill in alternating order.

Linux only (wait4 RSS units); no ambient credentials are inherited by test voters.
This runner never writes to the source tree unless expressly given an output there.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]


def fingerprint(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def measure(command, path, enabled):
    env = {k: v for k, v in os.environ.items() if not k.upper().startswith("TITAN_")}
    env["TITAN_PREPARED_READS"] = "1" if enabled else "0"
    start = time.perf_counter_ns()
    with path.open("x") as f, subprocess.Popen(command, env=env, stdout=f) as child:
        _, status, usage = os.wait4(child.pid, 0)
        child.returncode = os.waitstatus_to_exitcode(status)
        elapsed = time.perf_counter_ns() - start
        if child.returncode:
            raise RuntimeError(f"{path.name} exited {child.returncode}; evidence kept, no complete run")
    return dict(file=path.name, trace_sha256=fingerprint(path), process_ns=elapsed,
                user_s=usage.ru_utime, system_s=usage.ru_stime, max_rss_kib=usage.ru_maxrss,
                voluntary_switches=usage.ru_nvcsw, involuntary_switches=usage.ru_nivcsw)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for key in ("base", "base-profile", "candidate", "candidate-profile", "out"):
        p.add_argument("--"+key, required=True, type=Path)
    p.add_argument("--rounds", default=2, type=int, choices=range(1,11))
    args = p.parse_args()
    if platform.system() != "Linux":
        p.error("Linux is required for comparable wait4 accounting")
    args.out.mkdir(parents=True, exist_ok=False)
    cpu = Path("/proc/cpuinfo").read_text().split("\n\n")[0]
    with (args.out/"environment.json").open("x") as f:
        json.dump(dict(
            kernel=platform.release(), arch=platform.machine(), allowed_cpus=sorted(os.sched_getaffinity(0)),
            mem_total=Path("/proc/meminfo").read_text().splitlines()[0],
            cpu=[x for x in cpu.splitlines() if x.split(":")[0].strip() in
                 {"model name","cache size","flags","cache_alignment"}],
            cpu_max=Path("/sys/fs/cgroup/cpu.max").read_text().strip() if Path("/sys/fs/cgroup/cpu.max").exists() else None,
            mem_max=Path("/sys/fs/cgroup/memory.max").read_text().strip() if Path("/sys/fs/cgroup/memory.max").exists() else None,
            scratch_free_bytes=shutil.disk_usage(args.out).free, perf=bool(shutil.which("perf")),
            rustc=subprocess.check_output(["rustc","-Vv"],text=True).splitlines(),
            cargo=subprocess.check_output(["cargo","-V"],text=True).strip(),
            python=platform.python_version(), rounds=args.rounds), f,indent=2,sort_keys=True)
        f.write("\n")
    with (args.out/"index.jsonl").open("x") as out:
        for i in range(args.rounds):
            variants = ("base","off","on")
            for mode in variants if i%2==0 else reversed(variants):
                node = (args.base if mode == "base" else args.candidate).resolve(strict=True)
                profile = (args.base_profile if mode == "base" else args.candidate_profile).resolve(strict=True)
                for name, binary in (("engine",profile),("wire",node)):
                    command = [profile,"10000"] if name=="engine" else [
                        sys.executable,"-B",ROOT/"tests"/"velocity_execution_live.py","--binary",node]
                    if name=="wire" and mode=="on":
                        command.append("--prepared")
                    row=measure(command,args.out/f"{i}-{mode}-{name}.jsonl",mode=="on")
                    print(json.dumps(dict(**row,trial=i,mode=mode,kind=name,sha256=fingerprint(binary)),
                                     sort_keys=True),file=out,flush=True)
                    print(row["file"],flush=True)


if __name__=="__main__":
    main()
