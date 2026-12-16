"""Mutate copies of a real journal to make sure the verifier actually fails closed."""
import json
from pathlib import Path
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
from phase2_chaos import CheckFailure, verify


def main(path):
    source = path.read_bytes()
    result = verify(path)
    print("verified source", result["journal_sha256"])
    legitimate = [json.loads(line) for line in source.splitlines()]
    chunks = [e for e in legitimate if e["event"] == "fault"]
    for fault in chunks:
        events = legitimate[fault["seq"]+1:]
        n = fault["number"]
        stop = next(e["seq"] for e in events if e["event"] == "heal" and e["number"] == n)
        period = legitimate[fault["seq"]+1:stop]
        counts = {k: sum(e.get("outcome") == k for e in period) for k in ("ack", "read", "conflict")}
        if fault["kind"] == "partition":
            cut, receipt, answer = [next(e for e in period if e["event"] == event)
                                    for event in ("cut", "majority", "minority")]
            if (not cut["seq"] < receipt["seq"] < answer["seq"] or
                    sorted(cut["minority"] + cut["majority"]) != list(range(1, 6)) or
                    len(cut["minority"]) != 2 or receipt["leader"] not in cut["majority"] or
                    answer["leader"] != fault["leader"] or fault["leader"] not in cut["minority"] or
                    receipt["key"] != n or answer["key"] != n or receipt["value"] != -answer["value"]):
                raise RuntimeError(f"invalid probe witness for fault {n}")
        elif (fault["kind"] == "leader") != (fault["leader"] == fault["target"]):
            raise RuntimeError(f"wrong target for fault {n}")
        elif next(e["leader"] for e in period if e["event"] == "remaining") == fault["target"]:
            raise RuntimeError(f"stopped process elected during fault {n}")
        print("client completions in orchestration window (not proof of continuous availability)", n, fault["kind"], counts)
    with tempfile.TemporaryDirectory() as dirname:
        child = Path(dirname) / "bad.jsonl"

        def rejected(name, change):
            entries = [json.loads(line) for line in source.splitlines()]
            change(entries)
            child.write_text("".join(json.dumps(e) + "\n" for e in entries), encoding="utf-8")
            try:
                verify(child)
            except CheckFailure as exc:
                print(f"correctly rejected {name}: {exc}")
                return
            raise RuntimeError(f"mutation accepted: {name}")

        def first(entries, event, outcome=None):
            return next(e for e in entries if e["event"] == event and
                        (outcome is None or e.get("outcome") == outcome))

        def erase_transfer(entries):
            for e in entries:
                if e["event"] == "observation":
                    e["ledger"].pop()

        def overwrite_two_balances(entries):
            for e in entries:
                if e["event"] == "observation":
                    e["balances"][0][1] -= 1
                    e["balances"][1][1] += 1

        def stale_read(entries):
            last = [e for e in entries if e.get("outcome") == "read"][-1]
            last["balances"] = [[1, 10_000_000], [2, 10_000_000]]

        def corrupt_index(entries):
            first(entries, "converged")["states"][0]["applied"] -= 1

        def lose_after_crash(entries):
            next(e for e in entries if e.get("stage") == "after")["ledger"].pop()

        def forged_timeout(entries):
            first(entries, "minority").update(outcome="TIMEOUT", index=42, commits=[42, 42])

        rejected("unverified all-node crash", lambda es: first(es, "crash_all").update(code=0))
        rejected("missing tail", lambda es: es.pop())
        rejected("skipped sequence", lambda es: es.pop(1))
        rejected("changed COMMIT response", lambda es: first(es, "retry").update(version=-1))
        rejected("minority write accepted", lambda es: first(es, "minority").update(outcome="ACK"))
        rejected("commit despite timeout", forged_timeout)
        if result["read_paths"].get("quorum"):
            rejected("minority read accepted", lambda es: first(es, "minority_read").update(outcome="ACK"))
        rejected("divergent replica apply", corrupt_index)
        rejected("missing durable transfer", erase_transfer)
        rejected("preserved sum but wrong balances", overwrite_two_balances)
        rejected("read older than prior ACKs", stale_read)
        rejected("post-crash ledger loss", lose_after_crash)
    if path.read_bytes() != source:
        raise RuntimeError("original evidence changed during test")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
