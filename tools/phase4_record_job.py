"""Run the checked native point-record benchmark on private WSL disk storage."""
import argparse
from hashlib import file_digest
import json
import os
from pathlib import Path
import resource
import subprocess
import tempfile

ROOT=Path(__file__).resolve().parents[1]
CACHE=ROOT/".titan-local"


def cap():
    budget=8_500_000*1024
    resource.setrlimit(resource.RLIMIT_AS,(budget,budget))
    os.nice(10)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("rows",nargs="+",type=int,choices=(10000,100000,1000000,10000000))
    parser.add_argument("--seconds",type=int,default=300)
    args=parser.parse_args()
    if not 1<=args.seconds<=600:
        parser.error("seconds must be in 1..600")
    binary=CACHE/"titan-phase4-record-bench-linux"
    with binary.open("rb") as f:
        digest=file_digest(f,"sha256").hexdigest()
    if digest!=binary.with_suffix(".sha256").read_text().strip().split()[0]:
        raise ValueError("checked record benchmark digest mismatch")
    with tempfile.TemporaryDirectory(prefix="titan-phase4-record-",dir=Path.home()) as private:
        fs=subprocess.check_output(["stat","-f","-c","%T",private],text=True).strip()
        if fs not in {"ext2/ext3","ext4","xfs"}:
            raise RuntimeError(f"Native disk-backed home required, not {fs}")
        print(json.dumps({"case":"durable point-record scale","binary_sha256":digest,"filesystem":fs,
                          "target_rows":args.rows,"address_space_limit_kib":8500000,"timeout_s":args.seconds}),flush=True)
        try:
            completed=subprocess.run([binary,*map(str,args.rows)],timeout=args.seconds,preexec_fn=cap,
                                     check=False,env={**os.environ,"TMPDIR":private})
        except subprocess.TimeoutExpired:
            print(json.dumps({"case":"bounded scale run","status":"timeout","verify":"review completed entries only"}))
            return 124
    return completed.returncode


if __name__=="__main__":
    raise SystemExit(main())
