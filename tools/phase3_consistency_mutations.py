"""Run read-barrier actor mutations in an isolated source + cargo target tree."""
from pathlib import Path
import hashlib
import json
import os
import re
import shutil
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
MODULE = "node::phase3_consistency::"
# Restrict fault injection to temporary copies of the actor implementation.
CASES = {
    "weaken-quorum": [(r"round\.voters\.len\(\)\s*<\s*self\.quorum(?=\s*\|\|)", "round.voters.len()+1 < self.quorum")],
    "forget-context": [(r"round\.context\s*==\s*context", "true")],
    "forget-both-ack-term-checks": [
        (r"if\s+self\.raft\.role\s*==\s*Role::Leader\s*&&\s*term\s*==\s*self\.raft\.stable\.current_term\s*\{",
         "if self.raft.role == Role::Leader {"),
        (r"if\s+round\.term\s*==\s*term\s*&&", "if ")],
    "count-negative-ack": [(r"accepted:\s*true", "accepted: _")],
    "strand-queue-on-demotion": [
        (r"let mut jobs\s*=\s*std::mem::take\(&mut self\.read_queue\);",
         "let mut jobs = Vec::new();")],
}


def single(work, source, kind, edits):
    for pattern, replacement in edits:
        source, n = re.subn(pattern, replacement, source)
        if n != 1:
            raise RuntimeError(f"{kind}: expected exactly one matching statement, saw {n}")
    code = source.encode()
    (work / "src/node.rs").write_bytes(code)
    cmd = ["cargo", "test", "--offline", "--release", "--locked", "--bin", "titan",
           "-j2", MODULE, "--", "--test-threads=1"]
    proc = subprocess.run(cmd, encoding="utf-8", errors="replace", timeout=420,
                          cwd=work, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                          env={**os.environ, "CARGO_TARGET_DIR": str(work / "target"),
                               "CARGO_TERM_COLOR": "never"})
    matches = re.findall(r"^test node::phase3_consistency::(\w+) \.\.\. (ok|FAILED)$",
                         proc.stdout, re.M)
    failures = [name for name, result in matches if result == "FAILED"]
    result = re.search(r"^test result: (?:ok|FAILED)\..*$", proc.stdout, re.M)
    if (len(matches) != 4 or not result or (edits and (proc.returncode != 101 or not failures))
            or (not edits and (proc.returncode != 0 or failures))):
        raise RuntimeError(f"{kind}: unexpected test result (not a kill)\n{proc.stdout[-4000:]}")
    print(json.dumps({"variant": kind, "sha256_node_rs": hashlib.sha256(code).hexdigest(),
                      "exit": proc.returncode, "failures": failures, "summary": result[0]}), flush=True)


def main():
    scratch = ROOT / "target"
    scratch.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir=scratch, prefix="phase3-read-check-") as directory:
        work = Path(directory)
        for filename in ("Cargo.toml", "Cargo.lock"):
            shutil.copyfile(ROOT / filename, work / filename)
        shutil.copytree(ROOT / "src", work / "src")
        source = (work / "src/node.rs").read_text(encoding="utf-8")
        single(work, source, "original", [])
        for name, edits in CASES.items():
            single(work, source, name, edits)
        single(work, source, "unmodified-rerun", [])


if __name__ == "__main__":
    main()
