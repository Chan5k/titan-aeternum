#!/usr/bin/env python3
"""Replay the private five-voter check against the Phase V candidate only."""
from pathlib import Path
import tempfile, runpy, json
base = Path(__file__).resolve().parents[1]
test = runpy.run_path(str(base/"evidence/phase5-baseline.py"))
exe = base/".titan-local/titan-phase5-linux"
if test["digest"](exe) != exe.with_suffix(".sha256").read_text().strip() or test["digest"](exe) == test["EXES"]["titan-phase4-linux"]:
    raise ValueError("Phase V executable mismatch or legacy build")
with tempfile.TemporaryDirectory(prefix="titan-aeternum-recheck-", dir=Path.home()) as home:
    report = test["isolated_voters"](exe, Path(home))
print(json.dumps(report,indent=2))
