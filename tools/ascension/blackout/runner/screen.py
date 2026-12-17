#!/usr/bin/env python3
"""Conservative screening and byte manifest for the local one-voter evidence."""
from hashlib import sha256
from pathlib import Path
import argparse
import gzip
import json
import re


DISALLOWED = re.compile(
    rb"(?:password|passwd|secret|credential|api[_-]?key|authori[zs]ation|bearer |cookie|"
    rb"ssh-rsa|BEGIN [A-Z ]*PRIVATE KEY|github_pat_|gh[pousr]_|TITAN_[A-Z_]*TOKEN|"
    rb"[A-Z]:[\\/]|/(?:home|Users|mnt|workspace|tmp|root|var|etc|proc)/|@|https?://|"
    rb"(?<![a-zA-Z0-9])(?:[a-f0-9]{32}|[a-f0-9]{40})(?![a-zA-Z0-9]))", re.I)
IPS = re.compile(rb"\b(?:[0-9]{1,3}\.){3}[0-9]{1,3}\b")
GUARD = re.compile(rb'"guarded_request_id":"r1\.[0-9]+\.[a-f0-9]{32}"')


def screen(data):
    # Guard nonces are synthetic workload input, not authorization tokens.
    public = GUARD.sub(b"", data)
    return not (DISALLOWED.search(public) or b'"token"' in public.lower() or any(
        address != b"127.0.0.1" for address in IPS.findall(public)))


def scan(folder, names):
    manifest = {}
    for name in names:
        path = folder / name
        if not path.is_file() or path.is_symlink() or path.parent != folder:
            raise ValueError(f"unapproved path: {name}")
        sha = sha256()
        with path.open("rb") as f:
            for chunk in iter(lambda: f.read(1048576), b""):
                sha.update(chunk)
        opener = gzip.open if path.suffix == ".gz" else open
        plain = sha256()
        with opener(path, "rb") as source:
            lines = 0
            for line in source:
                lines += 1
                plain.update(line)
                if not screen(line):
                    raise ValueError(f"review manually before release: {name} line {lines}")
        if not lines:
            raise ValueError(f"empty file: {name}")
        manifest[name] = dict(sha256=sha.hexdigest(), bytes=path.stat().st_size,
                              uncompressed_sha256=plain.hexdigest(), lines=lines)
    return manifest


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("files", nargs="+")
    args = parser.parse_args()
    print(json.dumps(scan(args.folder, args.files), sort_keys=True, indent=2))
