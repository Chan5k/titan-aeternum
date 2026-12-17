#!/usr/bin/env python3
"""Read-only, post-failure instrumentation for the unmodified BLACKOUT Raft driver."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
import importlib.util
import json
from pathlib import Path
import re
import socket
import sys
from time import monotonic, monotonic_ns

CAP = 512 * 1024
TAIL = 128 * 1024 * 1024
ROLES = {"follower", "candidate", "leader"}
PHASES = {"idle", "blocked", "retry", "building", "cancelling", "retiring"}
KINDS = {"startup", "role", "checkpoint", "checkpoint-deferred",
         "snapshot-compacted", "snapshot-installed", "snapshot-deferred"}
MARKERS = tuple(b'"kind":"' + k.encode() + b'"' for k in KINDS)
ROLE_DETAIL = re.compile(r"(follower|candidate|leader) in term (\d{1,20}); leader (unknown|\d{1,20})")
COUNTER_FIELDS = ("term", "commit_index", "applied_index", "last_log_index",
                  "snapshot_index", "retained_log_entries", "quorum_read_rounds",
                  "replication_tx_frame_bytes")
MAINT_FIELDS = ("captures", "published", "failed", "refused", "cancelled", "stale",
                "retired", "selector_commits", "last_selector_commit_ns", "debt_bytes",
                "sequence", "checkpoint_sequence", "capture_sequence")
PEER_FIELDS = ("match_index", "last_seen_ms", "received", "dropped")
PIPE_FIELDS = ("generation", "active_term", "in_flight", "frames_written",
               "connections", "retries", "stale", "invalid", "conflicts", "backoff_ms")


def uint(x):
    return type(x) is int and 0 <= x < (1 << 64)


def counters(value, fields):
    if not isinstance(value, dict):
        return {}
    return {k: value[k] for k in fields if k in value and (value[k] is None or uint(value[k]))}


def member(x, voters):
    return type(x) is int and x in voters


def safe_status(status, voter, voters):
    if not isinstance(status, dict) or not member(status.get("id"), voters) or status["id"] != voter:
        raise ValueError("unexpected status")
    result = counters(status, COUNTER_FIELDS)
    if status.get("role") in ROLES:
        result["role"] = status["role"]
    for k in ("leader_id", "voted_for"):
        if k in status and (status[k] is None or member(status[k], voters)):
            result[k] = status[k]
    maintenance = status.get("maintenance")
    if isinstance(maintenance, dict):
        result["maintenance"] = counters(maintenance, MAINT_FIELDS)
        if maintenance.get("state") in PHASES:
            result["maintenance"]["state"] = maintenance["state"]
        for k in ("poisoned", "cleanup_pending"):
            if type(maintenance.get(k)) is bool:
                result["maintenance"][k] = maintenance[k]
    peers = status.get("peers")
    if isinstance(peers, list):
        result["peers"] = []
        for p in peers:
            if not isinstance(p, dict) or not member(p.get("id"), voters):
                continue
            result["peers"].append(dict(id=p["id"], **counters(p, PEER_FIELDS),
                                        pipeline=counters(p.get("pipeline"), PIPE_FIELDS)))
    return result


def last_status(cluster, voter, voters, timeout):
    t = monotonic_ns()
    report = {"kind": "last-status", "voter": voter, "start_ns": t}
    try:
        # Only the existing disposable fixture, never a configurable host.
        proc = cluster.processes.get(voter)
        if proc is None or proc.poll() is not None:
            report["outcome"] = "not-running"
            return report
        deadline = monotonic() + timeout
        request = json.dumps({"type": "status", "token": cluster.admin}).encode() + b"\n"
        with socket.create_connection(("127.0.0.1", cluster.ports[voter]), timeout) as sock:
            def set_deadline():
                remaining = deadline - monotonic()
                if remaining <= 0:
                    raise TimeoutError
                sock.settimeout(remaining)

            set_deadline()
            sock.sendall(request)
            buf = bytearray()
            sep = b""
            while len(buf) < CAP:
                set_deadline()
                part = sock.recv(min(65536, CAP - len(buf)))
                if not part:
                    break
                first, sep, _ = part.partition(b"\n")
                buf.extend(first)
                if sep:
                    break
            else:
                sep = b""
        if not sep or len(buf) >= CAP:
            report["outcome"] = "truncated-or-over-budget"
            return report
        data = json.loads(buf)
        if not isinstance(data, dict) or data.get("ok") is not True:
            report["outcome"] = "status-rejected"
            return report
        report.update(status=safe_status(data.get("result"), voter, voters), outcome="observed")
    except (TimeoutError, socket.timeout):
        report["outcome"] = "timeout"
    except (OSError, ValueError, TypeError, RecursionError):
        report["outcome"] = "unavailable-or-invalid"
    finally:
        report["end_ns"] = monotonic_ns()
    return report


def safe_event(ev, voter, voters):
    if not isinstance(ev, dict) or not member(ev.get("node"), voters) or ev["node"] != voter:
        return None
    kind, role = ev.get("kind"), ev.get("role")
    if kind not in KINDS or role not in ROLES:
        return None
    if not all(uint(ev.get(k)) for k in ("ts_ms", "term", "commit")):
        return None
    out = {"kind": kind, "voter": voter, "role": role, **counters(ev, ("ts_ms", "term", "commit"))}
    detail = ev.get("detail")
    if kind == "role" and isinstance(detail, str):
        m = ROLE_DETAIL.fullmatch(detail)
        if m and m[1] == role and int(m[2]) == out["term"]:
            if m[3] == "unknown":
                out["leader_id"] = None
            elif member(int(m[3]), voters):
                out["leader_id"] = int(m[3])
    if kind == "checkpoint" and isinstance(detail, str):
        if detail == "Engine generation published and retirement completed":
            out["checkpoint_action"] = "published-and-retired"
        elif detail == "State machine and Raft store checkpointed":
            out["checkpoint_action"] = "manual-completed"
        elif re.fullmatch(r"WAL threshold reached: engine=\d{1,20}, raft=\d{1,20}", detail):
            out["checkpoint_action"] = "wal-threshold-reached"
    return out


def emit(fp, item):
    fp.write(json.dumps(item, separators=(",", ":"), allow_nan=False) + "\n")


def save_logs(cluster, wrapper_hash, driver_hash):
    voters = tuple(cluster.ports)
    with (cluster.root.parent / "diagnostic-lifecycle.jsonl").open("x", encoding="utf-8") as dest:
        emit(dest, {"kind": "diagnostic-metadata", "wrapper_sha256": wrapper_hash,
                    "driver_sha256": driver_hash, "max_tail_bytes_per_voter": TAIL,
                    "timebase": "native wall-clock milliseconds; not a global event order"})
        for voter in voters:
            count = 0
            offset = 0
            try:
                with (cluster.root / f"voter-{voter}.log").open("rb") as source:
                    size = source.seek(0, 2)
                    offset = max(0, size - TAIL)
                    source.seek(offset)
                    if offset:
                        source.readline(CAP)  # discard the leading partial line
                    while raw := source.readline(CAP):
                        # Native event JSON lines are short; discard any overlong line entirely.
                        if not raw.endswith(b"\n"):
                            while raw and not raw.endswith(b"\n"):
                                raw = source.readline(CAP)
                            continue
                        if not any(marker in raw for marker in MARKERS):
                            continue
                        try:
                            result = safe_event(json.loads(raw), voter, voters)
                        except (ValueError, TypeError, RecursionError):
                            continue
                        if result is not None:
                            emit(dest, result)
                            count += 1
                outcome = "captured"
            except FileNotFoundError:
                outcome = "missing"
            except OSError:
                outcome = "unreadable"
            emit(dest, {"kind": "lifecycle-voter-summary", "voter": voter, "count": count,
                        "offset_bytes": offset, "outcome": outcome})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--driver", type=Path, required=True, help="original soak_raft.py")
    parser.add_argument("--status-timeout", type=float, default=1.0, metavar="SECONDS",
                        help="post-failure deadline per voter, all five checked concurrently")
    raw = sys.argv[1:]
    if "--" not in raw:
        parser.error("put -- before the original driver's unchanged arguments")
    ix = raw.index("--")
    args = parser.parse_args(raw[:ix])
    if not 0.1 <= args.status_timeout <= 3.0:
        parser.error("--status-timeout must be 0.1..3.0")
    path = args.driver.resolve(strict=True)
    if path.name != "soak_raft.py":
        parser.error("expected a BLACKOUT soak_raft.py driver")
    original_argv = sys.argv
    original_bytecode = sys.dont_write_bytecode
    original_import_path = sys.path[:]
    sys.dont_write_bytecode = True
    sys.argv = [str(path), *raw[ix + 1:]]
    try:
        spec = importlib.util.spec_from_file_location("blackout_original_raft_soak", path)
        driver = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(driver)
        wrapper_hash = sha256(Path(__file__).read_bytes()).hexdigest()
        driver_hash = sha256(path.read_bytes()).hexdigest()
        original_run = driver.Replicated.run

        def run_with_failure_capture(self):
            try:
                return original_run(self)
            except BaseException:
                # The gating failure is already decided. Do not retry, follow leaders, or mutate.
                try:
                    voters = tuple(self.c.ports)
                    with ThreadPoolExecutor(max_workers=len(voters)) as pool:
                        futures = [pool.submit(last_status, self.c, v, voters, args.status_timeout)
                                   for v in voters]
                        with (self.args.out / "diagnostic-last-status.jsonl").open("x", encoding="utf-8") as dest:
                            for future in futures:
                                emit(dest, future.result())
                    # The normal driver emits the canonical failure row after we re-raise.
                except Exception as exc:
                    print("diagnostic last-status unavailable: " + type(exc).__name__, file=sys.stderr)
                raise

        # Intercept native-log collection only after the driver's own disposal, while the
        # temp directory still exists. Do not override status gates, waits, or worker methods.
        def dispose_with_log_capture(self):
            try:
                return self._blackout_original_dispose()
            finally:
                if not self._blackout_diagnostics_attempted:
                    self._blackout_diagnostics_attempted = True
                    try:
                        save_logs(self, wrapper_hash, driver_hash)
                    except Exception as exc:
                        print("diagnostic lifecycle unavailable: " + type(exc).__name__, file=sys.stderr)

        def init_with_dump(self, args_, cluster, sink, workers):
            original_init(self, args_, cluster, sink, workers)
            cluster._blackout_original_dispose = cluster.dispose
            cluster._blackout_diagnostics_attempted = False
            cluster.dispose = dispose_with_log_capture.__get__(cluster)

        original_init = driver.Replicated.__init__
        driver.Replicated.__init__ = init_with_dump
        driver.Replicated.run = run_with_failure_capture
        driver.main()
    finally:
        sys.argv = original_argv
        sys.dont_write_bytecode = original_bytecode
        sys.path[:] = original_import_path


if __name__ == "__main__":
    main()

