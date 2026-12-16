#!/usr/bin/env python3
"""Replay or regenerate TITAN's bounded, single-writer process-kill experiment.

Standard library only. Does not import TITAN, Rust test code, or a store decoder.
Run with no arguments to replay the checked-in evidence. Use --run on Linux
to collect a fresh log and independent summary under --output (default: target).
"""
from __future__ import annotations

import argparse
import copy
import hashlib
import json
import os
from pathlib import Path
import platform
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
NAME = "phase5_failpoints"
SOURCES = ("src/storage.rs", "src/storage/wal.rs", "src/storage/index.rs",
           "src/storage/pages.rs", "src/phase4_storage.rs", "src/storage/phase5_failpoints.rs",
           "tools/phase5_failpoints.py")
COMMAND = ["cargo", "test", "--release", "--locked", "--lib",
           "storage::phase5_failpoints::kill_matrix", "--", "--exact", "--nocapture",
           "--test-threads=1"]

# This is the protocol the observations must conform to, not a parsed list
# of probes. A crash cuts a prefix at the first occurrence of its target.
FENCE = "fence.before_write fence.written fence.synced".split()
WRITE = ("commit.invoke wal.before_append wal.header wal.payload wal.appended wal.synced".split()
         + FENCE + ["index.before_publish"] + ["index.mutated"] * 6
         + "index.published commit.returned commit.ack checkpoint.invoke "
           "checkpoint.staging_created checkpoint.before_finish checkpoint.file_synced "
           "checkpoint.before_publish checkpoint.published checkpoint.directory_barrier "
           "checkpoint.before_truncate checkpoint.truncated checkpoint.wal_synced checkpoint.ack".split())
TRIM = "recover.before_trim recover.trimmed recover.log_ready".split()
SECOND = {
    "wal.payload": TRIM,
    "wal.synced": ["recover.scanned", "recover.log_synced"] + FENCE + ["recover.refenced"],
    "commit.ack": "open.invoke open.locked open.snapshot_loaded recover.decoded open.recovered open.returned".split(),
    "checkpoint.file_synced": ["open.staging_removed"],
    "checkpoint.published": TRIM,
}
EXPECTED = ({(w, None, "none") for w in WRITE}
            | {(w, r, "none") for w in SECOND for r in SECOND[w]}
            | {("commit.ack", None, c) for c in ("lost_frame", "coherent_rollback")})


def require(ok, why):
    if not ok:
        raise ValueError(why)


def sources():
    return {f: hashlib.sha256((ROOT / f).read_bytes().replace(b"\r\n", b"\n")).hexdigest()
            for f in SOURCES}


def recovery_path(cut):
    path = "open.invoke open.locked open.snapshot_loaded".split()
    if cut != "checkpoint.published":
        path += ["recover.decoded"] * (1 if cut == "wal.payload" else 2)
    path += ["recover.scanned"]
    path += TRIM if cut in ("wal.payload", "checkpoint.published") else ["recover.log_ready"]
    if cut == "wal.synced":
        path += ["recover.log_synced"] + FENCE + ["recover.refenced"]
    path += ["open.recovered"]
    if cut == "checkpoint.file_synced":
        path += ["open.staging_removed"]
    return path + ["open.returned"]


def model(applied):
    state = {"a": [100], "b": [50], "removed_key": [17], "empty": None,
             "payload_sha256": None, "receipt": None, "sentinel": [19], "keys": 5, "seq": 3}
    if applied:
        state["a"][0] -= 37
        state["b"][0] += 37
        state.update(removed_key=None, empty=[], seq=4, keys=7, receipt=list(b"3:37"),
                     payload_sha256=hashlib.sha256(bytes([167]) * 8200).hexdigest())
    return state


def verify(h):
    write, reopen, control = h["write"], h["recovery"], h["control"]
    require((write, reopen, control) in EXPECTED, "unknown case")
    require(h["tx"] == "transfer:17" and h["args"] == {"expected": 3, "amount": 37}, "wrong request")
    events = iter(h["events"])

    def take(name):
        event = next(events, None)
        require(event is not None and event.get("event") == name, f"missing or out-of-order {name}")
        return event

    def process(role, point, path):
        birth = take("spawn")
        require(birth["role"] == role and birth["target"] == point and birth["pid"] > 0, "spawn mismatch")
        prefix = path[:path.index(point) + 1]
        for name in prefix:
            seq = 4 if name in ("commit.returned", "commit.ack", "checkpoint.ack", "open.returned") else None
            require(take(name)["seq"] == seq, f"{name}: wrong completion sequence")
        end = take("killed")
        require(end["pid"] == birth["pid"] and "SIGKILL" in end["status"], "missing SIGKILL")
        return prefix

    seed = take("seed.ack")
    require(seed["state"] == model(False) and seed["wal_bytes"] > 0, "invalid baseline")
    prefix = process("writer", write, WRITE)
    if reopen:
        process("recovery", reopen, recovery_path(write))
    ack = "commit.ack" in prefix
    require(h["client_outcome"] == ("acknowledged" if ack else "unknown"), "misclassified ACK")

    # Enumerate admissible atomic histories of this one outstanding request.
    # An unacknowledged but complete unsynced frame may or may not survive.
    # Under process termination a successful log sync is binding even if
    # the fence was not yet updated. It does NOT prove power-cut durability.
    possible = {False, True}
    if "wal.appended" not in prefix:
        possible = {False}
    if ack or "wal.synced" in prefix:
        possible &= {True}

    if control == "lost_frame":
        take("remove_acknowledged_frame")
    elif control == "coherent_rollback":
        take("restore_old_store")
    for _ in range(2):
        take("restart")
        if control == "lost_frame":
            reason = take("rejected")["reason"]
            require("missing committed data: found 3, expected at least 4" in reason, "wrong lost-frame failure")
            continue
        read = take("read")
        observed, stats = read["state"], read["stats"]
        require(stats["sequence"] == observed["seq"] and stats["keys"] == observed["keys"], "telemetry mismatch")
        published = "checkpoint.published" in prefix
        require(stats["checkpoint_sequence"] == (4 if published else 2), "wrong snapshot generation")
        require((stats["wal_bytes"] == 0) == published, "WAL not reclaimed at recovery")
        require(stats["recovered_batches"] == observed["seq"] - stats["checkpoint_sequence"], "wrong replay count")
        possible = {b for b in possible if observed == model(b)}
        if control == "coherent_rollback":
            require(ack and observed == model(False) and not possible, "external witness missed rollback")
        else:
            require(len(possible) == 1, "no admissible durable history")

    recovered = None
    if control == "none":
        recovered = done = possible.pop()
        for want in [(2, 37), (3, 37), (3, 37), (3, 22)]:
            req = take("retry.invoke")
            pair = (req["expected"], req["amount"])
            require(pair == want, "unexpected retry")
            if done:
                result = "duplicate" if pair == (3, 37) else "conflict"
            elif pair[0] != 3:
                result = "stale"
            else:
                result, done = "applied", True
            response = take("retry.ack")
            require(response["status"] == result and response["seq"] == model(done)["seq"]
                    and response["state"] == model(done), "invalid retry response or extra debit")
        require(done and take("final_restart.read")["state"] == model(True), "lost reconciled result")
    require(next(events, None) is None, "extra events")
    return {"write": write, "recovery": reopen, "control": control, "ack": ack,
            "applied_before_retry": recovered, "kills": 1 + bool(reopen)}


def check_controls(histories):
    """Negative mutations of a real ACKed trace. Never counted as process runs."""
    original = next(h for h in histories if h["write"] == "commit.ack" and
                    h["control"] == "none" and h["recovery"] is None)
    tests = {
        "lost_ack": ("read", {"state": model(False)}),
        "mixed_transaction": ("read", {"state": {**model(True), "b": [50]}}),
        "repeat_recovery_regression": ("read", {"state": {**model(True), "sentinel": None}}),
        "skipped_sync": ("wal.synced", {"event": "unobserved"}),
        "false_reply": ("commit.ack", {"seq": 5}),
        "wrong_process": ("killed", {"pid": 0}),
        "double_debit": ("retry.ack", {"state": {**model(True), "a": [26]}}),
        "post_retry_regression": ("final_restart.read", {"state": model(False)}),
    }
    for kind, (name, mutation) in tests.items():
        bad = copy.deepcopy(original)
        copies = [e for e in bad["events"] if e["event"] == name]
        target = copies[-1] if kind == "repeat_recovery_regression" else copies[0]
        if kind == "lost_ack":
            target["stats"].update(sequence=3, keys=5, recovered_batches=1)
        target.update(mutation)
        try:
            verify(bad)
        except ValueError:
            continue
        raise ValueError(f"verifier accepted the {kind} negative control")
    return list(tests)


def replay(text):
    lines = text.splitlines()
    require(lines and lines[0].startswith("P5HOST:"), "missing runtime record")
    host = json.loads(lines[0][7:])
    require(host["sources"] == sources(), "source hash mismatch; rerun against current source")
    require(host["system"] == "Linux" and host["command"] == COMMAND, "unexpected collection platform")
    require(sum(line.startswith("test result: ok. 1 passed; 0 failed; 0 ignored;") for line in lines) == 1,
            "missing passing Rust test or multiple runs")
    histories = [json.loads(line[3:]) for line in lines if line.startswith("P5:")]
    keys = [(h["write"], h["recovery"], h["control"]) for h in histories]
    require(len(keys) == len(set(keys)) and set(keys) == EXPECTED, "duplicate, missing or unexpected case")
    cases = [verify(h) for h in histories]
    clean = [c for c in cases if c["control"] == "none"]
    unknown = [c for c in clean if not c["ack"]]
    return {
        "scope": "RecordStore single writer; process SIGKILL only. Not a power loss or consensus test.",
        "host": host,
        "log_sha256_lf": hashlib.sha256(text.encode()).hexdigest(),
        "ordinary_histories": len(clean),
        "interrupted_recoveries": sum(c["recovery"] is not None for c in clean),
        "acknowledged_preserved": sum(c["ack"] and c["applied_before_retry"] for c in clean),
        "unacknowledged_recovered_old": sum(not c["applied_before_retry"] for c in unknown),
        "unacknowledged_recovered_new": sum(c["applied_before_retry"] for c in unknown),
        "control_observations": {"lost_frame": "rejected twice", "coherent_rollback": "external witness only"},
        "sigkills_including_controls": sum(c["kills"] for c in cases),
        "synthetic_verifier_controls_rejected": check_controls(histories),
        "cases": cases,
    }


def collect(output):
    require(platform.system() == "Linux", "SIGKILL evidence collection requires Linux")
    output.mkdir(parents=True, exist_ok=True)
    metadata = dict(system=platform.system(), kernel=platform.release(), arch=platform.machine(),
                    rustc=subprocess.check_output(["rustc", "-V"], text=True).strip(),
                    command=COMMAND, sources=sources())
    with tempfile.TemporaryDirectory(dir=output.resolve()) as tmp:
        result = subprocess.run(COMMAND, cwd=ROOT, env={**os.environ, "TMPDIR": tmp},
                                stdout=subprocess.PIPE, text=True, check=True, timeout=600)
    return "P5HOST:" + json.dumps(metadata, sort_keys=True) + "\n" + result.stdout


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", action="store_true", help="collect a new isolated Linux run")
    parser.add_argument("--output", type=Path, default=ROOT / "target" / NAME,
                        help="destination for new .txt and .json evidence when using --run")
    parser.add_argument("--log", type=Path, default=ROOT / "evidence" / (NAME + ".txt"),
                        help="existing log to verify without running TITAN")
    args = parser.parse_args()
    text = collect(args.output) if args.run else args.log.read_text(encoding="utf-8")
    summary = replay(text)
    if args.run:
        (args.output / (NAME + ".txt")).write_bytes(text.encode())
        (args.output / (NAME + ".json")).write_bytes((json.dumps(summary, indent=2) + "\n").encode())
    else:
        saved = args.log.with_suffix(".json")
        if saved.is_file():
            require(json.loads(saved.read_text(encoding="utf-8")) == summary, "published summary mismatch")
    print(json.dumps({k: v for k, v in summary.items() if k not in ("cases", "host")}, indent=2))


if __name__ == "__main__":
    main()
