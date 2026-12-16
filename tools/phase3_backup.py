"""TITAN offline, content-addressed, full-voter-set backups (Python 3.10+)."""
from __future__ import annotations

import argparse
import ctypes
import hashlib
import json
import os
import re
import secrets
import socket
import stat
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack, contextmanager
from datetime import datetime, timezone
from pathlib import Path

BLOCK = 1024 * 1024
DIGEST = re.compile(r"[0-9a-f]{64}")
SNAPSHOT = re.compile(r"snapshot-([1-9][0-9]{0,19})-([1-9][0-9]{0,19})-([0-9a-f]{64})\.bin")
POINT = re.compile(r"([0-9]{8}T[0-9]{12}Z)-([0-9a-f]{64})\.json")
FMT = "%Y%m%dT%H%M%S%fZ"
FORMAT = "TITAN/offline-group/v1"
LIMIT = 16 * 1024 * 1024
MANDATORY = {f"{area}/titan.{ext}" for area in ("raft", "engine") for ext in ("wal", "meta")}
OPTIONAL = {f"{area}/titan.pages" for area in ("raft", "engine")}


def check(condition, message):
    if not condition:
        raise ValueError(message)


def plain(path: Path, *, directory=False):
    """Refuse symlinks, junctions, special files and aliased file contents."""
    info = path.lstat()
    kind = stat.S_ISDIR if directory else stat.S_ISREG
    check(kind(info.st_mode) and not getattr(info, "st_file_attributes", 0) & 0x400
          and (directory or info.st_nlink == 1), f"not a private ordinary path: {path}")
    return path


def parented(path: Path) -> Path:
    check(path.name not in ("", ".", ".."), "expected a named path")
    return path.parent.resolve(strict=True) / path.name


def separate(a, b):
    check(not a.is_relative_to(b) and not b.is_relative_to(a), "locations must be disjoint")


def flush_dir(path):
    if os.name == "posix":
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def publish(source, destination):
    """Atomic no-clobber, even if somebody concurrently creates an empty target."""
    if sys.platform.startswith("linux"):
        libc = ctypes.CDLL(None, use_errno=True)
        rename = getattr(libc, "renameat2", None)
        check(rename is not None, "libc.renameat2 is required")
        if rename(-100, os.fsencode(source), -100, os.fsencode(destination), 1) != 0:
            no = ctypes.get_errno()
            raise OSError(no, os.strerror(no), str(destination))
    elif os.name == "nt":
        # Unlike POSIX rename, Windows rename fails even for an empty existing directory.
        os.rename(source, destination)
    else:
        raise RuntimeError("no verified no-replace primitive on this OS")
    flush_dir(destination.parent)


def write_new(path: Path, data: bytes):
    fd, name = tempfile.mkstemp(prefix=".staging-", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        publish(Path(name), path)
    finally:
        Path(name).unlink(missing_ok=True)


@contextmanager
def locked(path: Path):
    plain(path)
    with path.open("r+b" if os.name == "nt" else "rb", buffering=0) as f:
        try:
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as e:
            raise RuntimeError(f"cannot lock {path}; stop the entire group first") from e
        yield f  # closing this private non-inheritable descriptor releases the lock


def sha(data):
    return hashlib.sha256(data).hexdigest()


def read_block(repo: Path, key: str):
    check(isinstance(key, str) and DIGEST.fullmatch(key), "invalid block key")
    path = plain(repo / "blocks" / key)
    with path.open("rb") as stream:
        data = stream.read(BLOCK + 1)
    check(0 < len(data) <= BLOCK and sha(data) == key, f"invalid block {key}")
    return data


def capture(repo, stream):
    whole = hashlib.sha256()
    chunks = []
    size = new = 0
    before = os.fstat(stream.fileno())
    while data := stream.read(BLOCK):
        key = sha(data)
        path = repo / "blocks" / key
        if path.exists():
            read_block(repo, key)
        else:
            write_new(path, data)
            new += len(data)
        chunks.append(key)
        whole.update(data)
        size += len(data)
    after = os.fstat(stream.fileno())
    check(before.st_size == size == after.st_size and before.st_mtime_ns == after.st_mtime_ns,
          "source changed under lock")
    return {"size": size, "sha256": whole.hexdigest(), "blocks": chunks}, new


def valid_name(name):
    return (name in MANDATORY | OPTIONAL or
            (name.startswith("raft/") and SNAPSHOT.fullmatch(name[5:])))


def capture_group(repo, voters):
    with ExitStack() as stack:
        locks = {}
        for node, root in sorted(voters.items()):
            for name in ("node.lock", "raft/titan.meta", "engine/titan.meta"):
                plain((root / name).parent, directory=True)
                locks[node, name] = stack.enter_context(locked(root / name))
        captured = datetime.now(timezone.utc).strftime(FMT)
        files, total, new = {}, 0, 0
        for node, root in sorted(voters.items()):
            group = files[str(node)] = {}
            for area in ("engine", "raft"):
                for file in sorted((root / area).iterdir()):
                    plain(file)
                    name = f"{area}/{file.name}"
                    check(valid_name(name), f"unexpected durable file {file.name}; inspect before backup")
                    if (node, name) in locks:
                        record, added = capture(repo, locks[node, name])
                    else:
                        with file.open("rb") as f:
                            record, added = capture(repo, f)
                    group[name] = record
                    total += record["size"]
                    new += added
            check(MANDATORY <= group.keys(), "incomplete durable set")
    return {"format": FORMAT, "captured": captured, "files": files, "bytes": total}, new


def node_ids(files):
    check(type(files) is dict and 3 <= len(files) <= 31, "need all 3..31 voters")
    ids = sorted(map(int, files))
    check(all(0 < n < 2**64 and str(n) in files for n in ids)
          and len(set(ids)) == len(ids), "invalid voter set")
    return ids


def populate(repo, manifest, stage):
    size = 0
    ids = node_ids(manifest["files"])
    for node in ids:
        files = manifest["files"][str(node)]
        check(type(files) is dict and MANDATORY <= files.keys(), "missing required file")
        root = stage / f"voter{node}"
        root.mkdir(mode=0o700)
        for area in ("raft", "engine"):
            (root / area).mkdir(mode=0o700)
        (root / "node.lock").touch(mode=0o600, exist_ok=False)
        for name, row in files.items():
            check(valid_name(name) and type(row) is dict, "invalid manifest path")
            n = row["size"]
            blocks = row["blocks"]
            check(type(n) is int and n >= 0 and type(blocks) is list
                  and len(blocks) == (n + BLOCK - 1) // BLOCK, "bad file length")
            check(not name.endswith(".meta") or n in (4096, 8192), "bad commit fence size")
            whole = hashlib.sha256()
            with (root / name).open("xb") as f:
                for i, key in enumerate(blocks):
                    data = read_block(repo, key)
                    check(len(data) == min(BLOCK, n - i * BLOCK), "unexpected block size")
                    f.write(data)
                    whole.update(data)
                check(f.tell() == n and whole.hexdigest() == row["sha256"], "file checksum mismatch")
                f.flush()
                os.fsync(f.fileno())
                size += n
        for area in ("raft", "engine"):
            flush_dir(root / area)
        flush_dir(root)
    check(size == manifest["bytes"], "inconsistent backup size")
    flush_dir(stage)
    return ids


def call(port, token, payload):
    with socket.create_connection(("127.0.0.1", port), timeout=10) as conn:
        conn.sendall(json.dumps({"token": token, **payload}).encode("utf-8") + b"\n")
        with conn.makefile("rb") as f:
            line = f.readline(8 * 1024 * 1024 + 1)
        check(line.endswith(b"\n"), "truncated node response")
        data = json.loads(line)
        check(data["ok"] is True, f"probe returned {data.get('code')}")
        return data["result"]


def child_env():
    return {**{k: v for k, v in os.environ.items() if not k.startswith("TITAN_")},
            "TITAN_TOKEN": secrets.token_hex(24), "TITAN_PEER_TOKEN": secrets.token_hex(24)}


def reserve(stack, ids):
    sockets = {}
    for i in ids:
        s = stack.enter_context(socket.socket())
        if os.name == "nt":
            s.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        s.bind(("127.0.0.1", 0))
        sockets[i] = s
    return sockets


def run_node(binary, node, root, ports, env):
    peers = ",".join(f"{n}=127.0.0.1:{port}" for n, port in ports.items())
    return subprocess.Popen([str(binary), "--id", str(node), "--peers", peers, "--data", str(root)],
                            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                            stderr=subprocess.DEVNULL, env=env)


def stop(p):
    if p.poll() is None:
        p.kill()
    p.wait(timeout=10)


def inspect_copy(binary, folder, node, ids):
    # Reopen one DISPOSABLE copy at a time through the production binary. Other
    # loopback ports stay reserved but never listen; no quorum can mask a bad copy.
    with ExitStack() as stack:
        sockets = reserve(stack, ids)
        ports = {n: sock.getsockname()[1] for n, sock in sockets.items()}
        sockets[node].close()
        env = child_env()
        process = run_node(binary, node, folder, ports, env)
        stack.callback(stop, process)
        deadline = time.monotonic() + 30
        while True:
            check(process.poll() is None, f"native recovery rejected voter {node} or startup failed")
            check(time.monotonic() < deadline, "native probe timed out")
            try:
                status = call(ports[node], env["TITAN_TOKEN"], {"type": "status"})
                break
            except ConnectionRefusedError:
                time.sleep(0.025)
        index = status["applied_index"]
        check(status["id"] == node and 0 < index == status["commit_index"] == status["last_log_index"],
              "expected a settled non-empty committed prefix; cannot preserve an ambiguous tail")
        result = call(ports[node], env["TITAN_TOKEN"], {"type": "checkpoint"})
        check(index == result["applied_index"] == result["commit_index"], "probe boundary changed")
        snaps = list((folder / "raft").glob(f"snapshot-{index}-*.bin"))
        check(len(snaps) == 1, "expected one compacted snapshot at the recovered boundary")
        m = SNAPSHOT.fullmatch(snaps[0].name)
        check(m is not None, "bad snapshot descriptor name")
        term = int(m[2])
        h = hashlib.sha256(b"TITAN/RaftSnapshot/v1\0")
        for value in (index, term, snaps[0].stat().st_size):
            h.update(value.to_bytes(8, "big"))
        with snaps[0].open("rb") as data:
            while block := data.read(BLOCK):
                h.update(block)
        check(h.hexdigest() == m[3], "independent snapshot digest mismatch")
        return {"commit_index": index, "commit_term": term, "snapshot_sha256": m[3],
                "data_sha256": status["engine"]["data_sha256"]}


def validate(repo, manifest, binary):
    with tempfile.TemporaryDirectory(prefix="titan-verify-") as tmp:
        stage = Path(tmp)
        ids = populate(repo, manifest, stage)
        result = None
        for node in ids:
            current = inspect_copy(binary, stage / f"voter{node}", node, ids)
            check(result is None or current == result, "voters disagree on recovered state")
            result = current
        return result


def create(repo, voters, binary):
    repo = parented(repo)
    node_ids({str(n): {} for n in voters})
    for node, path in voters.items():
        check(type(node) is int, "invalid voter ID")
        plain(path, directory=True)
        separate(repo, path.resolve())
    if not repo.exists():
        repo.mkdir(mode=0o700)
        for name in ("blocks", "points"):
            (repo / name).mkdir(mode=0o700)
        write_new(repo / "FORMAT", FORMAT.encode())
        flush_dir(repo.parent)
    verify_layout(repo)
    with locked(repo / "FORMAT"):
        manifest, added = capture_group(repo, voters)
        manifest["state"] = validate(repo, manifest, binary)
        data = json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode()
        check(len(data) <= LIMIT, "manifest exceeds format limit")
        point = manifest["captured"] + "-" + sha(data) + ".json"
        write_new(repo / "points" / point, data)
        return {"point": point, "new_block_bytes": added, **summary(manifest)}


def verify_layout(repo):
    plain(repo, directory=True)
    for name in ("blocks", "points"):
        plain(repo / name, directory=True)
    with plain(repo / "FORMAT").open("rb") as f:
        check(f.read(len(FORMAT) + 1) == FORMAT.encode(), "unsupported repository")


def summary(manifest):
    return {"captured_utc": datetime.strptime(manifest["captured"], FMT).replace(
                tzinfo=timezone.utc).isoformat(timespec="microseconds"),
            "bytes": manifest["bytes"], "voters": node_ids(manifest["files"]), **manifest["state"]}


def select(repo, point=None, at=None):
    verify_layout(repo)
    check(bool(point) != bool(at), "specify a point or UTC timestamp")
    if at is not None:
        when = datetime.fromisoformat(at.replace("Z", "+00:00"))
        check(when.tzinfo is not None, "timestamp must have a UTC offset")
        cutoff = when.astimezone(timezone.utc).strftime(FMT)
        found = sorted(p.name for p in (repo / "points").iterdir()
                       if (m := POINT.fullmatch(p.name)) and m[1] <= cutoff)
        check(found, "no captured backup at or before that timestamp")
        check(len(found) == 1 or found[-2][:22] != found[-1][:22], "ambiguous time, specify --point")
        point = found[-1]
    match = POINT.fullmatch(point)
    check(match, "invalid backup point")
    path = plain(repo / "points" / point)
    with path.open("rb") as f:
        data = f.read(LIMIT + 1)
    check(len(data) <= LIMIT and sha(data) == match[2], "manifest checksum mismatch")
    manifest = json.loads(data)
    check(manifest["format"] == FORMAT and manifest["captured"] == match[1], "manifest header mismatch")
    return point, manifest


def recover(repo, binary, *, point=None, at=None, destination=None):
    repo = parented(repo)
    if destination is not None:
        destination = parented(destination)
        separate(repo, destination)
        check(not os.path.lexists(destination), "restore target must not exist")
    point, manifest = select(repo, point, at)
    check(validate(repo, manifest, binary) == manifest["state"], "recovery state mismatch")
    if destination is not None:
        # Never publish native probe mutations. Re-read all original blocks
        # and verify them once more while assembling the pristine restore.
        with tempfile.TemporaryDirectory(prefix=".titan-restore-", dir=destination.parent) as tmp:
            stage = Path(tmp) / "verified"
            stage.mkdir(mode=0o700)
            populate(repo, manifest, stage)
            publish(stage, destination)
    return {"point": point, **summary(manifest)}


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    sub = parser.add_subparsers(dest="action", required=True)
    for mode in ("create", "verify", "restore"):
        p = sub.add_parser(mode, allow_abbrev=False)
        p.add_argument("repo", type=Path)
        p.add_argument("--binary", required=True, type=Path, help="trusted local TITAN executable")
        if mode == "create":
            p.add_argument("--voter", action="append", required=True, help="ID=OFFLINE_DIR (each voter)")
        else:
            pick = p.add_mutually_exclusive_group(required=True)
            pick.add_argument("--point", help="full captured point name, including SHA-256")
            pick.add_argument("--at", help="nearest captured point at/before ISO time (not WAL PITR)")
            if mode == "restore":
                p.add_argument("destination", type=Path)
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    if args.action == "create":
        voters = {}
        for item in args.voter:
            key, directory = item.split("=", 1)
            check(int(key) not in voters and directory, "duplicate voter or missing directory")
            voters[int(key)] = parented(Path(directory))
        result = create(args.repo, voters, binary)
    else:
        result = recover(args.repo, binary, point=args.point, at=args.at,
                         destination=getattr(args, "destination", None))
    print(json.dumps({"action": args.action, **result}, indent=2))


if __name__ == "__main__":
    try:
        main()
    except (OSError, RuntimeError, TypeError, ValueError, KeyError, subprocess.SubprocessError) as err:
        print(f"backup refused: {err}", file=sys.stderr)
        sys.exit(1)
