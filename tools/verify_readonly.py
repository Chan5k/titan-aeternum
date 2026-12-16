"""Sample five localhost TITAN status endpoints. No SQL, replay or fault controls.

A passing observation is point-in-time agreement on selected telemetry, not
a proof of durability, linearizability, matching file bytes, or log equality.
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from datetime import datetime, timezone
import json
import re
import sys
import time

from titan_client import Client, TitanError

VOTERS = tuple(range(1, 6))


def require(test, reason):
    if not test:
        raise ValueError(reason)


def check(nodes):
    require(len(nodes) == len(VOTERS), "expected exactly five responses")
    leaders = [n["id"] for n in nodes if n["role"] == "leader"]
    require(len(leaders) == 1, "expected exactly one observed leader")
    ref = nodes[0]
    digest = ref["engine"].get("data_sha256")
    require(isinstance(digest, str) and re.fullmatch(r"[a-fA-F0-9]{64}", digest),
            "missing/malformed committed-image digest")
    ref_index = ref["commit_index"]
    require(type(ref_index) is int and ref_index > 0, "missing committed prefix")
    require(type(ref["term"]) is int and ref["term"] > 0, "missing term")
    for voter, node in zip(VOTERS, nodes):
        engine = node["engine"]
        require(node["id"] == voter, f"wrong voter at port {9590+voter}")
        require(node["role"] in ("leader", "follower") and node["leader_id"] == leaders[0]
                and node["term"] == ref["term"], f"term/leader mismatch: {voter}")
        require(node["last_log_index"] == node["commit_index"] == node["applied_index"]
                == engine["applied_index"] == ref_index, f"index lag: {voter}")
        require(engine.get("data_sha256") == digest, f"committed digest mismatch: {voter}")
        require(engine["catalog"] == ref["engine"]["catalog"], f"catalog mismatch: {voter}")
        require(not engine.get("inspector_error"), f"storage inspector reports error: {voter}")
        require(sorted(p["id"] for p in node["peers"]) == [v for v in VOTERS if v != voter],
                f"unexpected peer IDs: {voter}")
        for p in node["peers"]:
            for direction in ("incoming", "outgoing"):
                link = p[direction]
                require(not link["blocked"] and link["delay_ms"] == link["drop_pct"] == 0,
                        f"fault policy active: {voter} {direction} peer {p['id']}")
            if voter == leaders[0]:
                require(p["match_index"] == ref_index, f"match lag: {p['id']}")
        log = node["log"]
        require(log and log[-1]["index"] == ref_index and log == ref["log"]
                and all(e["committed"] for e in log), f"log tail metadata mismatch: {voter}")
    return {"leader": leaders[0], "term": ref["term"], "common_index": ref_index,
            "committed_image_sha256": digest, "log_tail_entries": len(ref["log"]),
            "voters": [n["id"] for n in nodes],
            "catalog_tables": len(ref["engine"]["catalog"]),
            "catalog_total_rows": sum(t["rows"] for t in ref["engine"]["catalog"])}


def negative_controls(nodes):
    """Alter only copies of telemetry in memory; never send them to a node."""
    def no_hash(copy):
        for node in copy:
            node["engine"].pop("data_sha256", None)
    tests = {
        "all_digests_missing": no_hash,
        "split_digest": lambda c: c[2]["engine"].update(data_sha256="X"*64),
        "duplicate_voter": lambda c: c[3].update(id=1),
        "apply_lag": lambda c: c[4].update(applied_index=0),
        "different_term": lambda c: c[1].update(term=c[1]["term"]+1),
        "missing_peer": lambda c: c[0]["peers"].pop(),
        "changed_log_tail": lambda c: c[2]["log"][-1].update(term=0),
        "outbound_policy": lambda c: c[3]["peers"][0]["outgoing"].update(drop_pct=30),
    }
    for label, change in tests.items():
        sample = deepcopy(nodes)
        change(sample)
        try:
            check(sample)
        except ValueError:
            continue
        raise RuntimeError(f"verifier accepted negative control: {label}")
    return list(tests)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--attempts", type=int, default=1, choices=range(1, 11),
                        help="retry non-atomic snapshots when the cluster is changing")
    args = parser.parse_args()
    client = Client(timeout=3)
    with ThreadPoolExecutor(max_workers=5) as pool:
        for i in range(args.attempts):
            try:
                status = list(pool.map(client.status, VOTERS))
                summary = check(status)
            except (OSError, TitanError, KeyError, TypeError, ValueError) as exc:
                print(f"sample {i+1}: no convergence witness ({exc})", file=sys.stderr)
                if i+1 == args.attempts:
                    return 1
                time.sleep(0.5)
            else:
                print(json.dumps({"utc": datetime.now(timezone.utc).isoformat(),
                                  "attempt": i+1, **summary,
                                  "rejected_negative_controls": negative_controls(status)},
                                 indent=2))
                return 0


if __name__ == "__main__":
    sys.exit(main())
