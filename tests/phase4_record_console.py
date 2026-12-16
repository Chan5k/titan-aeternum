"""Cross-process regression tests for the actual Linux RecordStore JSON bridge."""
import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile


def demand(condition, message):
    if not condition:
        raise AssertionError(message)


def verify(binary, home):
    data = home / ".local/share/titan-phase4-browser-records"
    runs, rejected = 0, 0

    def request(command, *, ok=True, dest=home):
        nonlocal runs, rejected
        if isinstance(command, dict):
            command = json.dumps(command, ensure_ascii=False).encode("utf-8")
        run = subprocess.run(
            [binary], input=command, env=dict(os.environ, HOME=str(dest)),
            capture_output=True, check=True, timeout=8,
        )
        runs += 1
        demand(run.stderr == b"" and run.stdout.count(b"\n") == 1, "output framing")
        demand(str(home).encode() not in run.stdout, "path leaked")
        demand(b"secret-control-sentinel" not in run.stdout, "private field echoed")
        reply = json.loads(run.stdout)
        demand(reply["ok"] is ok, f"incorrect status on call {runs}")
        if ok:
            demand(set(reply) == {"ok", "result"}, "unexpected success envelope")
        else:
            rejected += 1
            demand(set(reply) == {"ok", "result", "error"} and reply["result"] is None
                   and isinstance(reply["error"], str) and reply["error"], "error envelope")
        return reply["result"]

    stat = {"op": "stats"}
    key = "café/Șță\x00\n"
    get = {"op": "get", "key": key}
    value = 'A "\\n"\n💾'
    put = {"op": "put", "key": key, "value": value}
    invalid = [
        b"", b"\xff", b"[]", b'{"op":"stats"}\n{}', b'{"op":"stats","op":"stats"}',
        b'{"op":"stats"}'.ljust(32769), b'{"op":"get","key":"a","key":"b"}',
        {**put, "token": "secret-control-sentinel"}, {**get, "value": None},
        {**get, "key": ""}, {**get, "key": "ș" * 49}, {**put, "value": "💾" * 1025},
        {**stat, "path": "/tmp"}, {**get, "op": "delete"}, {**put, "value": 2},
    ]
    for bad in invalid:
        request(bad, ok=False)
    demand(not data.exists(), "malformed frame initialized a data directory")
    initial = request(stat)
    demand(initial == {"records": 0, "sequence": 1}, "format sentinel counted as data")
    demand((data.stat().st_mode & 0o777) == 0o700, "store not private")
    miss = request(get)
    demand(miss == dict(initial, key=key, exists=False, value=None), "missing read")
    saved = request(put)
    demand(saved == dict(key=key, value=value, exists=True, records=1, sequence=2), "write")
    demand(request(get) == saved, "new process did not recover committed data")
    with (data / "titan.meta").open("rb") as fence:
        fcntl.flock(fence.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        request({**put, "value": "must not commit"}, ok=False)
    demand(request(get) == saved, "writer bypassed lock")
    changed = request({**put, "value": ""})
    demand(changed == dict(saved, sequence=3, value=""), "overwrite count/empty value")
    demand(request(get) == changed, "empty value lost on restart")
    boundary = {"op": "put", "key": "ș" * 48, "value": "💾" * 1024}
    accepted = request(boundary)
    demand(accepted == dict(key=boundary["key"], value=boundary["value"],
                            exists=True, sequence=4, records=2), "max-size write")
    demand(request({"op": "get", "key": boundary["key"]}) == accepted, "max-size recovery")
    request({**put, "op": "delete"}, ok=False)
    final = request(stat)
    demand(final == {"records": 2, "sequence": 4}, "read or invalid op changed sequence")
    demand(request(stat, dest=home / "independent") == initial, "cross-home leakage")
    nested = home / "redirect"
    sibling = nested / ".local/share"
    sibling.mkdir(parents=True)
    (sibling / data.name).symlink_to(data, target_is_directory=True)
    request(put, ok=False, dest=nested)
    demand(request(stat) == final, "unexpected mutation through symbolic link")
    return {"ok": True, "binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
            "runs": runs, "rejections": rejected, "initial": initial, "final": final,
            "recovered_in_separate_process": True, "concurrent_writer_refused": True,
            "scope": "disposable HOME; local point store; not SQL or Raft"}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path,
                        default=Path("target/release/examples/phase4_record_console"))
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="titan-browser-") as temp:
        print(json.dumps(verify(args.binary.resolve(strict=True), Path(temp)), indent=2))
