#!/usr/bin/env python3
"""Replay external point-store evidence using only Python's standard library.

No TITAN code, on-disk database or engine-reported counters are read.
Each begin gets a *whole copy* of a tiny map; monotonic last-write stamps,
including those for tombstones, decide if an update must abort. This is a
separate implementation from the Rust test's ordered sequence of change sets.
"""
from collections import Counter
import json
from pathlib import Path
import sys


def require(condition, msg):
    if not condition:
        raise ValueError(msg)


def replay(events):
    state, written, active = {}, {}, {}
    epoch = 1  # namespace marker
    counts = Counter()
    for i, event in enumerate(events):
        slot, op, result = event["slot"], event["op"], event["observed"]
        expected = "Done"
        where = f"step {i} in slot {slot}: {op}"
        if op == "Begin":
            require(slot not in active, where)
            active[slot] = (epoch, state.copy(), set(), {})
            expected = {"Epoch": epoch}
        elif op == "Abort":
            del active[slot]
        elif op == "Reopen":
            require(not active, where)
            counts["reopens"] += 1
        elif op == "Checkpoint":
            counts["checkpoints"] += 1
        else:
            start, snapshot, touched, changes = active[slot]
            if op == "Commit":
                del active[slot]
                if not changes:
                    expected = {"Epoch": start}
                    counts["read_only"] += 1
                elif any(written.get(k, 0) > start for k in touched):
                    expected = "Conflict"
                    counts["conflicts"] += 1
                else:
                    epoch += 1
                    state.update(changes)
                    written.update(dict.fromkeys(changes, epoch))
                    expected = {"Epoch": epoch}
                    counts["commits"] += 1
            elif isinstance(op, dict) and set(op) == {"Get"}:
                k = op["Get"]
                touched.add(k)
                expected = {"Read": snapshot.get(k)}
                counts["reads"] += 1
            elif isinstance(op, dict) and set(op) == {"Set"}:
                k, v = op["Set"]
                touched.add(k)
                snapshot[k] = changes[k] = (
                    None if v is None else [] if v == 0 else [255, v, 0]
                )
            else:
                raise ValueError(where)
        require(expected == result, f"{where}: expected {expected}, observed {result}")
    require(not active, "trace ends with live clients")
    counts["events"] = len(events)
    return counts


def ring(rows):
    balances, seq, previous = [500] * 4, 2, -1
    require(len(rows) == 48, "missing ring waves")
    for n, (wave, before, txs, after) in enumerate(rows):
        where = f"wave {n}"
        require(wave == n and before == balances and len(txs) == 4, where)
        require(min(t["start_ns"] for t in txs) >= previous, where)
        previous = max(t["done_ns"] for t in txs)
        require(max(t["start_ns"] for t in txs) <= min(t["done_ns"] for t in txs), where)
        winners = set()
        for i, t in enumerate(txs):
            j = (i + 1) % 4
            require([t["from"], t["to"], t["amount"]] == [i, j, i + 1], where)
            require([t["src"], t["dst"]] == [before[i], before[j]], where)
            if t["result"] != "Conflict":
                winners.add(i)
                balances[i] -= i + 1
                balances[j] += i + 1
        # A committed pair touching a common key violates the barrier snapshot.
        require(winners in ({0, 2}, {1, 3}), where)
        require(sorted(txs[i]["result"]["Epoch"] for i in winners) == [seq + 1, seq + 2], where)
        seq += 2
        require(balances == after and sum(balances) == 2000, where)


def main(root):
    def load(name):
        lines = (root / f"phase4-storage-review-{name}.jsonl").read_text().splitlines()
        return [json.loads(line) for line in lines]

    witness, = load("witness")
    require(len(witness) == 29, "truncated witness")
    replay(witness)
    data = load("model")
    require([seed for seed, _ in data] == [
        1, 17, 905, 0xBEEF, 0x7755, 0x992299, 0x1234, 0x102010204040
    ], "seed set changed")
    counts = Counter()
    for seed, events in data:
        stats = replay(events)
        require(stats["reopens"] == 4 and len(events) >= 2048, f"truncated seed {seed}")
        counts.update(stats)
    print("map replay:", dict(counts))
    waves = load("ring")
    ring(waves)
    print("ring replay:", len(waves), "waves verified")
    # Negative controls alter only a local in-memory copy, not the evidence.
    witness[1]["observed"] = {"Read": []}  # a missing record is not an empty value
    waves[-1][-1][0] += 1
    waves[-1][-1][1] -= 1
    for verifier, bad in [(replay, witness), (ring, waves)]:
        try:
            verifier(bad)
        except ValueError as exc:
            print("detected altered observation:", exc)
        else:
            raise RuntimeError("negative control escaped verification")


if __name__ == "__main__":
    main(Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).resolve().parents[1] / "evidence")
