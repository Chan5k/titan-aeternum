"""Run the Phase IV scoped acceptance drills on private Linux fixtures."""
from argparse import ArgumentParser
from hashlib import file_digest
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time

ROOT=Path(__file__).resolve().parents[1]


def digest(path):
    with path.open("rb") as f:
        return file_digest(f,"sha256").hexdigest()


def run(args):
    binary=args.binary.resolve(strict=True)
    migrator=args.migrator.resolve(strict=True)
    if os.name!="posix" or not sys.platform.startswith("linux"):
        raise ValueError("Use native Linux or Ubuntu WSL; no Windows test-process targets.")
    with tempfile.TemporaryDirectory(prefix="leviathan-acceptance-",dir=Path.home()) as area:
        fs=subprocess.check_output(["stat","-f","-c","%T",area],text=True).strip()
        if fs not in {"ext2/ext3","ext4","xfs"}:
            raise RuntimeError(f"Native disk-backed temporary data required: {fs}")
        cmds=[
            ("offline witnesses","tools/phase4_acceptance.py",["--self-test"]),
            ("offline SQL-to-record migration","tests/phase4_migrate_live.py",
                ["--fixture",str(binary),"--migrator",str(migrator)]),
            ("loopback PostgreSQL wire","tests/phase4_pgwire_live.py",["--binary",str(binary)]),
            ("tenant API policy","tests/phase4_tenants_unit.py",[]),
            ("tenant isolation, recovery and restore","tests/phase4_tenants_live.py",["--binary",str(binary)]),
        ]
        output=args.output.resolve()
        metadata={"kind":"started","scope":"local private processes only",
            "backend_sha256":digest(binary),"migration_cli_sha256":digest(migrator),
            "pg_gateway_sha256":digest(ROOT/"tools/phase4_pgwire.py"),"data_filesystem":fs}
        with output.open("x",encoding="utf-8") as journal:
            def emit(entry):
                journal.write(json.dumps(entry)+"\n")
                journal.flush()
                os.fsync(journal.fileno())
            emit(metadata)
            for label, script, params in cmds:
                start=time.monotonic()
                # Nonproduction scripts create isolated fresh data and launch only owned subprocesses.
                result=subprocess.run([sys.executable,"-B",str(ROOT/script),*params],
                    cwd=ROOT,env={**os.environ,"TMPDIR":area},stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,text=True,timeout=180,check=False)
                emit({"kind":"test","name":label,"source":script,"source_sha256":digest(ROOT/script),
                      "status_code":result.returncode,"seconds":time.monotonic()-start,"report":result.stdout})
                if result.returncode:
                    raise RuntimeError(f"Qualification drill failed: {label}; see transcript")
                print("Verified "+label,flush=True)
            emit({"kind":"complete","passed":len(cmds),"scope":"subset; no full Operation Extinction claim"})


if __name__=="__main__":
    p=ArgumentParser(description=__doc__)
    p.add_argument("--binary",required=True,type=Path)
    p.add_argument("--migrator",required=True,type=Path)
    p.add_argument("--output",required=True,type=Path)
    run(p.parse_args())
