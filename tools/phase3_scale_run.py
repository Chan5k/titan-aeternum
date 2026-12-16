"""Run the checked scale probe on private ext4, with a bounded child budget."""
import argparse
from hashlib import file_digest
import json
import os
from pathlib import Path
import resource
import subprocess
import tempfile

ROOT=Path(__file__).resolve().parents[1]
LOCAL=ROOT/".titan-local"


def limits():
    budget=9_000_000*1024
    resource.setrlimit(resource.RLIMIT_AS,(budget,budget))
    os.nice(10)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows",type=int,default=10_000_000)
    parser.add_argument("--seconds",type=int,default=330)
    a=parser.parse_args()
    if not 100_000<=a.rows<=10_000_000 or a.rows%50_000 or not 1<=a.seconds<=600:
        parser.error("use 100kâ€“10M rows in 50k increments and a 1â€“600 second budget")
    binary=LOCAL/"titan-phase3-scale-linux"
    with binary.open("rb") as f:
        digest=file_digest(f,"sha256").hexdigest()
    if digest!=binary.with_suffix(".sha256").read_text().strip().lower():
        raise ValueError("checked scale executable hash mismatch")
    with tempfile.TemporaryDirectory(prefix="titan-phase3-scale-",dir=Path.home()) as private:
        fs=subprocess.check_output(["stat","-f","-c","%T",private],text=True).strip()
        if fs not in {"ext2/ext3","ext4","xfs"}:
            raise RuntimeError(f"Select native WSL storage, not a Windows mount: {fs}")
        print(json.dumps({"scope":"single engine only","target_rows":a.rows,"timeout_s":a.seconds,
                          "address_space_limit_kib":9_000_000,"fs":fs, "benchmark_binary_sha256":digest}),flush=True)
        args=[str(binary),"--ignored","--nocapture","--test-threads=1"]
        try:
            child=subprocess.run(args,timeout=a.seconds,check=False,preexec_fn=limits,
                                 env={**os.environ,"TMPDIR":private,"TITAN_SCALE_ROWS":str(a.rows)})
        except subprocess.TimeoutExpired:
            print(json.dumps({"status":"timeout","verified_target":False}),flush=True)
            return 124
    return child.returncode


if __name__=="__main__":
    raise SystemExit(main())
