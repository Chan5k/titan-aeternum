#!/usr/bin/env python3
"""Schema gate for the BLACKOUT test-only status payload; no requests of its own."""
import argparse
import importlib.util
import json
from pathlib import Path
import sys

CAPACITY = 256
SIDECAR_CAP = 1536 * 1024
ROLES = ("Follower", "Candidate", "Leader")
PEER_MSGS = ("read_probe", "append_heartbeat", "append_entries", "install_snapshot")
ALL_RPC = PEER_MSGS + ("read_ack", "snapshot_ack", "request_vote", "vote", "append_reply")
PHASES = ("journal_persist", "apply_committed", "raft_compaction",
          "maintenance_tick", "maintenance_complete", "journal_checkpoint_tick")
OUTCOMES = ("observed", "not-running", "truncated-or-over-budget", "status-rejected",
            "timeout", "unavailable-or-invalid")


class SchemaError(ValueError):
    """No raw source values are included in schema errors."""


def need(condition):
    if not condition:
        raise SchemaError("flight-recorder schema rejected")


def keys(obj, names):
    need(type(obj) is dict and obj.keys() == set(names.split()))


def uint(value, ceiling=2**64 - 1):
    need(type(value) is int and 0 <= value <= ceiling)
    return value


def boolean(value):
    need(type(value) is bool)
    return value


def one_of(value, choices):
    need(type(value) is str and value in choices)
    return value


def nullable_uint(value, ceiling=2**64 - 1):
    if value is not None:
        uint(value, ceiling)
    return value


def peer(value, members, *, nullable=False):
    if value is None and nullable:
        return None
    need(uint(value) in members)
    return value


def leader_message(obj, members, time_limit, tick_limit):
    if obj is None:
        return
    keys(obj, "at_ns tick peer term rpc")
    uint(obj["at_ns"], time_limit)
    uint(obj["tick"], tick_limit)
    peer(obj["peer"], members)
    uint(obj["term"])
    one_of(obj["rpc"], PEER_MSGS)


def sanitize_flight(obj, voter, voters):
    """Strict versioned allowlist. Reject the entire diagnostic on any unknown field."""
    voters = set(voters)
    peer(voter, voters)
    peers = voters - {voter}
    keys(obj, "version origin_unix_ns captured_at_ns record_capacity records_overwritten "
              "logical_ticks last_tick_ns latest_gap_ns peak_gap_ns timeout_budget_ticks "
              "last_timer_reset_ns last_leader_message last_vote_grant actor_spans records")
    need(uint(obj["version"]) == 1 and uint(obj["record_capacity"]) == CAPACITY)
    n = uint(obj["captured_at_ns"])
    t = uint(obj["logical_ticks"])
    uint(obj["origin_unix_ns"])
    need((nullable_uint(obj["last_tick_ns"], n) is None) == (t == 0))
    need((nullable_uint(obj["latest_gap_ns"], n) is None) == (t <= 1))
    peak = uint(obj["peak_gap_ns"], n)
    if t >= 2:
        uint(obj["latest_gap_ns"], peak)
    need(10 <= uint(obj["timeout_budget_ticks"]) <= 19)
    uint(obj["last_timer_reset_ns"], n)
    leader_message(obj["last_leader_message"], peers, n, t)
    if (vote := obj["last_vote_grant"]) is not None:
        keys(vote, "peer term at_ns")
        peer(vote["peer"], peers)
        uint(vote["term"])
        uint(vote["at_ns"], n)

    spans = obj["actor_spans"]
    need(type(spans) is list and len(spans) == len(PHASES))
    for phase, span in zip(PHASES, spans):
        keys(span, "phase stats")
        need(span["phase"] == phase)
        stats = span["stats"]
        keys(stats, "count failures last_end_ns last_duration_ns peak_duration_ns")
        count = uint(stats["count"])
        uint(stats["failures"], count)
        uint(stats["last_end_ns"], n)
        uint(stats["last_duration_ns"], uint(stats["peak_duration_ns"], n))
        if count == 0:
            need(all(v == 0 for v in stats.values()))

    rows = obj["records"]
    need(type(rows) is list and len(rows) <= CAPACITY)
    if uint(obj["records_overwritten"]):
        need(len(rows) == CAPACITY)
    prev_at = prev_tick = 0
    common = "kind at_ns tick "
    for row in rows:
        need(type(row) is dict)
        at = uint(row.get("at_ns"), n)
        tick = uint(row.get("tick"), t)
        need(at >= prev_at and tick >= prev_tick)
        prev_at, prev_tick = at, tick
        match row.get("kind"):
            case "tick_gap":
                keys(row, common + "gap_ns term role")
                need(100_000_000 <= uint(row["gap_ns"], peak))
                uint(row["term"])
                one_of(row["role"], ROLES)
            case "election_timeout":
                keys(row, common + "previous_role previous_term previous_leader new_term "
                                   "resulting_role expired_budget_ticks last_leader_message")
                one_of(row["previous_role"], ("Follower", "Candidate"))
                one_of(row["resulting_role"], ("Candidate", "Leader"))
                need(uint(row["new_term"]) == uint(row["previous_term"]) + 1)
                peer(row["previous_leader"], peers, nullable=True)
                need(10 <= uint(row["expired_budget_ticks"]) <= 19)
                leader_message(row["last_leader_message"], peers, at, tick)
            case "higher_term":
                keys(row, common + "from_peer rpc old_role old_term new_term")
                peer(row["from_peer"], peers)
                one_of(row["rpc"], ALL_RPC)
                one_of(row["old_role"], ROLES)
                need(uint(row["old_term"]) < uint(row["new_term"]))
            case "check_quorum":
                keys(row, common + "term window_ticks responsive_with_self required "
                                   "responsive_peer_sample step_down")
                uint(row["term"])
                need(uint(row["window_ticks"]) == 20)
                required = uint(row["required"])
                need(required == len(voters) // 2 + 1)
                count = uint(row["responsive_with_self"], len(voters))
                sample = row["responsive_peer_sample"]
                need(type(sample) is list and len(sample) <= 8)
                for x in sample:
                    peer(x, peers)
                need(sample == sorted(set(sample)))
                need(count >= 1 and len(sample) == min(count - 1, 8))
                need(boolean(row["step_down"]) == (count < required))
            case "slow_or_failed_actor_span":
                keys(row, common + "phase duration_ns success")
                one_of(row["phase"], PHASES)
                duration = uint(row["duration_ns"], at)
                need(not boolean(row["success"]) or duration >= 25_000_000)
            case _:
                raise SchemaError("flight-recorder schema rejected")
    return obj


def augment(hook, result, voter, voters):
    sanitized = hook(result, voter, voters)
    if "blackout_diagnostics" not in result:
        sanitized["flight_capture"] = "not_exposed"
        return sanitized
    try:
        diagnostic = sanitize_flight(result["blackout_diagnostics"], voter, voters)
    except SchemaError:
        sanitized["flight_capture"] = "rejected_schema"
    else:
        sanitized["flight_capture"] = "recorded"
        sanitized["blackout_diagnostics"] = diagnostic
    return sanitized


def no_duplicate_pairs(pairs):
    out = {}
    for key, value in pairs:
        need(key not in out)
        out[key] = value
    return out


def verify_sidecar(capture, path, voters):
    if path.stat().st_size > SIDECAR_CAP:
        raise SchemaError("status sidecar exceeds maximum size")
    result = {"observed": 0, "missing": 0, "recorded": 0, "not_exposed": 0, "rejected_schema": 0}
    seen = set()
    with path.open("rb") as source:
        for line in source:
            row = json.loads(line, object_pairs_hook=no_duplicate_pairs)
            need(type(row) is dict)
            outcome = one_of(row.get("outcome"), OUTCOMES)
            keys(row, "kind voter start_ns end_ns outcome" + (" status" if outcome == "observed" else ""))
            need(row["kind"] == "last-status")
            voter = peer(row["voter"], voters)
            need(voter not in seen and uint(row["start_ns"]) <= uint(row["end_ns"]))
            seen.add(voter)
            if outcome != "observed":
                result["missing"] += 1
                continue
            result["observed"] += 1
            status = row["status"]
            need(type(status) is dict and "id" not in status)
            flight = one_of(status.get("flight_capture"), ("recorded", "not_exposed", "rejected_schema"))
            baseline = {k: v for k, v in status.items() if k not in ("flight_capture", "blackout_diagnostics")}
            need(capture.safe_status(dict(baseline, id=voter), voter, voters) == baseline)
            need(("blackout_diagnostics" in status) == (flight == "recorded"))
            if flight == "recorded":
                sanitize_flight(status["blackout_diagnostics"], voter, voters)
            result[flight] += 1
    need(seen == set(voters))
    return result


def import_capture(path):
    spec = importlib.util.spec_from_file_location("blackout_original_status_capture", path)
    module = importlib.util.module_from_spec(spec)
    saved = sys.dont_write_bytecode
    sys.dont_write_bytecode = True
    try:
        spec.loader.exec_module(module)
    finally:
        sys.dont_write_bytecode = saved
    return module


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--capture", required=True, type=Path, help="pinned raft_capture.py")
    parser.add_argument("--verify-sidecar", type=Path)
    parser.add_argument("--voters", type=int, choices=(3, 5))
    parser.add_argument("--require-recorded", action="store_true")
    raw = sys.argv[1:]
    sep = raw.index("--") if "--" in raw else len(raw)
    args = parser.parse_args(raw[:sep])
    helper = import_capture(args.capture.resolve(strict=True))
    if args.verify_sidecar:
        if sep != len(raw) or args.voters is None:
            parser.error("sidecar verification requires --voters without forwarded arguments")
        try:
            outcome = verify_sidecar(helper, args.verify_sidecar, tuple(range(1, args.voters + 1)))
            if args.require_recorded and not outcome["recorded"]:
                raise SchemaError("no valid telemetry was observed")
        except (ValueError, RecursionError, OSError):
            parser.exit(1, "sidecar rejected, incomplete or missing required telemetry (no raw values retained)\n")
        print(json.dumps(outcome, sort_keys=True))
    else:
        if sep == len(raw) or args.voters is not None or args.require_recorded:
            parser.error("put -- before the original capture wrapper arguments")
        prior = helper.safe_status
        helper.safe_status = lambda result, voter, voters: augment(prior, result, voter, voters)
        saved = sys.argv
        sys.argv = [str(args.capture), *raw[sep + 1:]]
        try:
            return helper.main()
        finally:
            sys.argv = saved


if __name__ == "__main__":
    main()

