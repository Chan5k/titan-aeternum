#!/usr/bin/env python3
"""Candidate-only hot-key, seeded random and distinct insert/delete SQL workloads.

One fresh Linux voter per size. Each phase starts at a materialized anchor,
measures 1,000 guarded mutations and includes the actual forced maintenance
cycle in a second elapsed rate. No server limits, fences or timers are altered.
"""
from argparse import ArgumentParser
import hashlib
import json
from pathlib import Path
import random
import struct
import tempfile

from core_incremental_bench import (
    BATCH, CLOCK, POINT, SCHEMA, SIZES, SQL, SUMMARY, Voter, check, frames,
    pct, record, sha,
)

COUNT = 1000
SEED = 438_912
INSERT = "INSERT INTO ledger VALUES (?,?)"
DELETE = "DELETE FROM ledger WHERE id=?"
PATTERNS = ("hot", "random", "insert_delete")


def requests(pattern, n, anchor, expected):
    rng = random.Random(SEED)
    for i in range(COUNT):
        if pattern == "insert_delete":
            if i % 2:
                key = i // 2
                sql, params, after = DELETE, [key], None
            else:
                key = n + i // 2
                sql, params, after = INSERT, [key, 5353], 5353
        else:
            key = n // 2 if pattern == "hot" else rng.randrange(n)
            sql, params, after = SQL, [1, key], expected.get(key, 10000) + 1
        expected[key] = after
        idx = anchor + i + 1
        yield ({"type": "sql", "sql": sql, "params": params,
                "guarded_request_id": f"r1.{idx + 8}.{idx:032x}"},
               {"op": i + 1, "index": idx, "key": key, "after": after})


def operation_counts(directory):
    # The independent frames() pass checks the matching sequences and CRCs.
    with (directory / "titan.wal").open("rb") as f:
        while header := f.read(32):
            size, = struct.unpack_from("<Q", header, 16)
            count, = struct.unpack("<I", f.read(4))
            f.seek(size - 4 + 16, 1)
            yield count


def inspect(root, fences, work):
    engine = frames(root / "engine", fences["engine"])
    raft = frames(root / "raft", fences["raft"])
    e_ops, r_ops = [operation_counts(root / k) for k in ("engine", "raft")]
    for pair, (e_bytes, e), (r_bytes, r), ec, rc in zip(work, engine, raft, e_ops, r_ops, strict=True):
        cmd, sample = pair
        idx, key, amount = (sample[f] for f in ("index", "key", "after"))
        log = json.loads(r[b"raft/log/" + idx.to_bytes(8, "big")])["command"]
        check(log["sql"] == cmd["sql"] and log["params"] == cmd["params"]
              and log["guarded_request"] and json.loads(r[b"raft/state/1"])["committed"] == idx,
              "request does not match committed command")
        metadata = e[b"tx/state/3"]
        m = json.loads(metadata)
        s, overlay = m["state"], m["overlay"]
        receipt = s["receipts"][-1]
        answer = e[f"tx/result/{idx}".encode()]
        check(m["format"] == 3 and s["applied"] == idx == s["head"] == receipt["index"]
              and receipt["guarded"] is True and receipt["id"] == log["request_id"]
              and bytes(receipt["result_hash"]) == hashlib.sha256(answer).digest(),
              "inconsistent transaction, guard or apply metadata")
        changes = [v for k, v in e.items() if k.startswith(b"tx/overlay/3/r/")]
        check(len(changes) == 1 and not any(k.startswith((b"tx/image/", b"tx/block/")) for k in e),
              "expected one changed record without a logical image")
        change = json.loads(changes[0])
        check(change["table"] == "ledger" and change["key"] == key
              and change["after"] == (None if amount is None else [key, amount]),
              "wrong persisted row")
        sample.update(engine_wal_B=e_bytes, raft_wal_B=r_bytes, row_B=len(changes[0]),
                      metadata_B=len(metadata), overlay_rows=overlay["rows"],
                      engine_ops=ec, raft_ops=rc, engine_puts=len(e), raft_puts=len(r))
    for k in fences:
        check(sum(s[k + "_wal_B"] for _, s in work) == (root / k / "titan.wal").stat().st_size,
              "WAL total mismatch")


def maintenance(v, previous, index):
    # The first checkpoint captures V3; BEGIN pins the current logical image
    # and forces actual materialization. A rollback releases the pin. The last
    # checkpoint publishes that V1/V2 state, preparing the next fresh phase.
    t = CLOCK()
    first = v.checkpoint(index)
    checkpoint_ns = CLOCK() - t
    t = CLOCK()
    begin = v.request(type="sql", sql="BEGIN", tx="force_materialization")
    begin_ns = CLOCK() - t
    check(begin["index"] == index + 1 and begin["result"]["status"] == "BEGIN", "missing BEGIN")
    pinned = v.request(type="status")["result"]["engine"]
    check(pinned["incremental_overlay"] is None and len(pinned["active"]) == 1
          and pinned["data_sha256"] == previous, "BEGIN did not materialize equivalent state")
    profile = pinned["last_local_apply"]
    check(profile["logical_image_bytes"] > 0, "no materialization observed")
    t = CLOCK()
    rollback = v.request(type="sql", sql="ROLLBACK", tx="force_materialization")
    rollback_ns = CLOCK() - t
    check(rollback["index"] == index + 2 and rollback["result"]["status"] == "ROLLBACK",
          "could not release snapshot pin")
    wal = {}
    for db in first:
        decoded = list(frames(v.path / db, first[db]))
        check(len(decoded) == 2, "wrong maintenance frame count")
        wal[db] = [size for size, _ in decoded]
    t = CLOCK()
    last = v.checkpoint(index + 2)
    return last, {"v3_checkpoint_ns": checkpoint_ns, "materialize_begin_ns": begin_ns,
                  "rollback_ns": rollback_ns, "materialized_checkpoint_ns": CLOCK() - t,
                  "materialize_profile": profile, "begin_rollback_wal_B": wal}


def benchmark(v, n):
    v.start()
    v.request(type="sql", sql=SCHEMA)
    for lo in range(0, n, BATCH):
        hi = min(n, lo + BATCH)
        sql = "INSERT INTO ledger VALUES " + ",".join(f"({k},10000)" for k in range(lo, hi))
        batch = v.request(type="sql", sql=sql)
        check(batch["result"]["affected"] == hi - lo, "short fixture")
    anchor = batch["index"]
    fences, expected = v.checkpoint(anchor), {}
    check(v.query(SUMMARY)["rows"] == [[n, n * 10000]], "fixture aggregate")
    record("fixture", rows=n, anchor=anchor, rss_and_hwm_KiB=v.memory())
    for pattern in PATTERNS:
        work = list(requests(pattern, n, anchor, expected))
        first = v.request(type="status")["result"]["engine"]
        check(first["incremental_overlay"] is None, "initial anchor not materialized")
        start = CLOCK()
        for req, row in work:
            t = CLOCK()
            res = v.request(**req)
            row["latency_ns"] = CLOCK() - t
            check(res["index"] == row["index"] and res["result"]["affected"] == 1,
                  "unexpected mutation result")
        steady_ns = CLOCK() - start
        post = v.request(type="status")["result"]["engine"]
        inspect(v.path, fences, work)
        samples = [s for _, s in work]
        modified = {s["key"] for s in samples}
        overlay = post["incremental_overlay"]
        # A BEGIN/ROLLBACK pair advances applied_index but not the committed
        # logical version. Compare the anchor with the latter, not the former.
        check(overlay["anchor"] == first["version"] and overlay["rows"] == len(modified)
              and overlay["indexes"] == 0, f"incorrect physical record cardinality: {overlay}")
        profile = post["last_local_apply"]
        check(profile["incremental"] and not profile["incremental_reanchored"]
              and profile["logical_image_bytes"] == 0
              and profile["incremental_payload_bytes"] == samples[-1]["row_B"], "apply profile")
        check(post["applied_index"] == anchor + COUNT, "missed mutation")
        fences, cycle = maintenance(v, post["data_sha256"], anchor + COUNT)
        all_ns = CLOCK() - start
        anchor += COUNT + 2
        rss, peak = v.memory()
        for row in samples:
            record("work_sample", rows=n, pattern=pattern, **row)
        summary = {k: pct([s[k] for s in samples]) for k in (
            "latency_ns", "engine_wal_B", "raft_wal_B", "row_B", "metadata_B", "engine_ops",
        )}
        phase_check = v.query(SUMMARY)["rows"]
        check(phase_check == [[n, n * 10000 + sum((a or 0) - (10000 if k < n else 0)
                                                 for k, a in expected.items())]], "phase aggregate")
        for key in sorted(modified):
            x = expected[key]
            point = v.query(POINT, key)
            check(point["rows"] == ([] if x is None else [[x]]), "wrong row after reanchor")
            check(any(step["operator"] == "Primary Key Index Scan" for step in point["plan"]),
                  "post-maintenance read not indexed")
        record("work_verified", rows=n, pattern=pattern, count=COUNT, summary=summary,
               distinct_keys=len(modified), total_mutation_wal_B=sum(
                   s["engine_wal_B"] + s["raft_wal_B"] for s in samples),
               steady_ns=steady_ns, steady_mutations_per_s=COUNT * 1e9 / steady_ns,
               including_maintenance_and_observers_ns=all_ns,
               including_maintenance_and_observers_mutations_per_s=COUNT * 1e9 / all_ns,
               start_version=first["version"], post_write_overlay=overlay, last_apply=profile,
               rss_KiB=rss, peak_rss_KiB=peak,
               maintenance=cycle, aggregate=phase_check, sha256=post["data_sha256"])
    v.kill()
    reopened = v.start()
    check(reopened["applied_index"] > anchor and reopened["engine"]["data_sha256"] == post["data_sha256"]
          and v.query(SUMMARY)["rows"] == phase_check, "reopen mismatch")
    record("reopened", rows=n, applied_index=reopened["applied_index"], sha256=post["data_sha256"])


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--work-parent", type=Path, required=True)
    parser.add_argument("--rows", nargs="+", type=int, choices=SIZES[:3], default=SIZES[:3])
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    check(len(set(args.rows)) == len(args.rows), "repeated sizes")
    record("start", binary_sha256=sha(binary), source_sha256=sha(Path(__file__)),
           base_source_sha256=sha(Path(__file__).with_name("core_incremental_bench.py")),
           patterns=PATTERNS, operations_each=COUNT, random_seed=SEED, sizes=args.rows,
           scope="one native TITAN voter over loopback TCP; candidate only")
    for n in args.rows:
        with tempfile.TemporaryDirectory(dir=args.work_parent, prefix="titan-patterns-") as root:
            voter = Voter(Path(root), binary, True)
            try:
                benchmark(voter, n)
            finally:
                if voter.proc and voter.proc.poll() is None:
                    voter.kill()
    record("end", cases=len(PATTERNS) * len(args.rows))


if __name__ == "__main__":
    main()
