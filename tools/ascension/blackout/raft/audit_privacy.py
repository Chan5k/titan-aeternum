#!/usr/bin/env python3
"""Reject secret-shaped fields, non-loopback addresses, absolute paths and unknown files.
Only allow the bounded qualification artifacts, not arbitrary logs or database files.
A match reports a line number and category only; never prints matching text.
"""
import gzip
import ipaddress
import json
from pathlib import Path
import re
import sys
import hashlib

ALLOWED = {"commands.txt","inputs.sha256","start.utc","end.utc","gate.json","trace.sha256",
           "capture/events.jsonl","capture/events.jsonl.gz","schedule.json","oracle.json",
           "negative.json","metrics.json","privacy.json","driver.rc","driver.stderr","driver.stdout"}
PATTERNS = [
    ("authorization",r"(?i)\b(?:authorization|bearer|private.key|password|cookie|secret|access.token|api.key|token|titan_token|titan_peer_token|admin_token|peer_token)\b"),
    ("private field",r'(?i)"[^\"]*(?:token|password|authorization|cookie|secret|private_key|api_key)[^\"]*"\s*:'),
    ("credential",r"(?:gh[pousr]_[A-Za-z0-9]+|github_pat_|sk-[A-Za-z0-9]{16,}|-----BEGIN|ssh-(?:rsa|ed25519))"),
    ("random secret",r"(?<![.0-9a-f])[a-f0-9]{32}(?![a-f0-9])"),
    ("personal path",r'(?i)(?:[A-Z]:[\\/]|/(?:home|users|mnt|tmp|workspace|root|var|etc|opt)/|\\\\wsl)'),
    ("email",r"[\w.-]+@[\w.-]+\.[A-Za-z]+"),
    ("external url",r"(?i)https?://"),
]
CHECKS = [(name,re.compile(pattern)) for name,pattern in PATTERNS]
IP = re.compile(r'(?<![\d.])(?:\d{1,3}\.){3}\d{1,3}(?![\d.])')


def audit(root):
    paths = sorted(root.rglob("*"))
    report = []
    for p in paths:
        name = p.relative_to(root).as_posix()
        if p.is_symlink() or (p.is_dir() and name != "capture"):
            raise ValueError(f"unapproved directory/symlink {name}")
        if p.is_dir():
            continue
        if name not in ALLOWED or not p.is_file():
            raise ValueError("unapproved file type")
        if name == "privacy.json":
            continue
        h = hashlib.sha256()
        with p.open("rb") as f:
            for chunk in iter(lambda: f.read(1024*1024),b""):
                h.update(chunk)
        n = 0
        with (gzip.open if name.endswith(".gz") else open)(p,"rt",encoding="utf-8") as f:
            for n,line in enumerate(f,1):
                for label,check in CHECKS:
                    if check.search(line):
                        raise ValueError(f"{name}, line {n}: {label}")
                for value in IP.findall(line):
                    if not ipaddress.ip_address(value).is_loopback:
                        raise ValueError(f"{name}, line {n}: non-loopback address")
        if name in ("driver.stderr","driver.stdout") and n:
            raise ValueError(f"{name}: manually review nonempty diagnostic")
        if p.stat().st_size and not name.startswith("driver."):
            report.append({"path":name,"sha256":h.hexdigest(),"lines":n})
    if not any(r["path"].startswith("capture/") for r in report):
        raise ValueError("missing capture")
    return {"safe_files":report,"scan":"bounded text checks; review raw fields before sharing"}


if __name__ == "__main__":
    print(json.dumps(audit(Path(sys.argv[1])),sort_keys=True))
