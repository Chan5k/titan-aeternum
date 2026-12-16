"""Record only this native lab launcher's child SIGKILL calls and verified filesystems.

Linux only. No attach, external tracer, process list, payload, tokens or node logs.
Run with a dedicated ext4 TMPDIR; stdout is the usual test transcript, stderr the witness.
"""
import json
import os
from pathlib import Path
import runpy
import signal
import subprocess
import sys
import tempfile


def main():
    directory = Path(tempfile.gettempdir()).resolve()
    kind = subprocess.check_output(["findmnt", "-n", "-o", "FSTYPE", "-T", str(directory)],
                                   text=True).strip()
    if kind != "ext4":
        raise RuntimeError(f"Expected an ext4 TMPDIR, found {kind!r}")
    observed = []

    def observe(event, args):
        if event != "os.kill" or args[1] != signal.SIGKILL:
            return
        pid = args[0]
        if pid <= 0:
            raise RuntimeError("Not a single PID")
        # Only the PID that this instrumented supervisor is itself about to stop.
        process = Path("/proc") / str(pid)
        parent = next(line for line in (process / "status").read_text().splitlines()
                      if line.startswith("PPid:"))
        exe = (process / "exe").resolve(strict=True)
        if (int(parent.split()[1]) != os.getpid() or exe.name != "titan"
                or exe.parent.parent != directory or not exe.parent.name.startswith("titan-p2-shards-")):
            raise RuntimeError("Refusing to stop a non-lab process")
        observed.append(pid)

    sys.addaudithook(observe)
    runpy.run_path(str(Path(__file__).with_name("phase2_shards_native.py")), run_name="__main__")
    if len(observed) != 27 or len(set(observed)) != 27:
        raise RuntimeError("Expected three stopped sets of nine child processes")
    print(json.dumps({"filesystem": kind, "verified_parent": os.getpid(),
                      "round_1_sigkill": observed[:9], "round_2_sigkill": observed[9:18],
                      "teardown_sigkill": observed[18:]}), file=sys.stderr)


if __name__ == "__main__":
    main()

