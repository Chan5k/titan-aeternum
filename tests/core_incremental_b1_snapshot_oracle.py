#!/usr/bin/env python3
"""Independent byte oracle for tests/core_incremental_snapshot_equivalence.rs.

    python3 -B tests/core_incremental_b1_snapshot_oracle.py --b1 b1.jsonl.gz [--all]

This verifier reconstructs *expected* snapshots from the fixed B1 fixture, not
from observed DB contents, outcomes, counters, hashes or engine code. It models
only this history, NOT general SQL/Raft or a native rerun. Default coverage is
selected moments: every small operation, first/last rows of both wide fills,
all checkpoint / transfer boundaries, and rollovers. --all additionally hashes
all intermediate fill states (several GiB of cumulative serialization). Both
modes require complete ordered V1 and V2 traces. Verifies recorded lengths
and SHA-256 commitments, not direct access to either native snapshot buffer.
"""
import argparse
from collections import Counter, deque
import gzip
import hashlib
import json
from pathlib import Path
import struct


def check(ok, detail):
    if not ok:
        raise ValueError(f"B1 independent reconstruction failed: {detail}")


def sha(data):
    return hashlib.sha256(data).digest()


def encode(obj, sort=False):
    # Rust structs preserve declaration order; JSON Values use sorted keys.
    return json.dumps(obj, sort_keys=sort, separators=(",", ":"), ensure_ascii=False).encode()


def part(data):
    return struct.pack("<Q", len(data)) + data


def key(value):
    if type(value) is int:
        return f"i{value + (1 << 63):016x}"
    if type(value) is str:
        return "s" + value
    raise ValueError("unexpected fixture key")


def column(name, kind="Integer", *, primary=False, unique=False, ref=None, default=None):
    return dict(name=name, kind=kind, primary=primary, unique=primary or unique,
                nullable=not primary and default is None, reference=ref, default=default)


def image(db):
    tables = {}
    for name in sorted(db):
        columns, raw = db[name]
        rows = {key(i): raw[i] for i in sorted(raw)}
        unique = {}
        for j, spec in enumerate(columns):
            if spec["unique"] and not spec["primary"]:
                owners = [(key(row[j]), pk) for pk, row in rows.items() if row[j] is not None]
                unique[str(j)] = dict(sorted(owners))
                check(len(unique[str(j)]) == len(owners), (name, j, "duplicate owner"))
        tables[name] = dict(cols=columns, rows=rows, unique=unique, serial=0)
    return encode(dict(tables=tables))


class Model:
    def __init__(self, history, events, all_indexes):
        self.history, self.events, self.all_indexes = history, events, all_indexes
        self.i = self.head = self.version = self.compared = self.hashed = 0
        self.active, self.images, self.db = {}, {}, {}
        self.log = deque(maxlen=64)
        self.receipts = deque(maxlen=128)
        self.guard_enabled = False
        self.stats = dict(committed=0, aborted=0, conflicts=0, expired=0,
                          reads=0, writes=0, deduplicated=0)

    def receipt(self, sql, guarded=True, legacy_id=None, failed=False):
        at = self.i + 1
        rid = legacy_id or f"r1.{at}.{at:032x}"
        cmd = dict(type="sql", sql=sql, params=[], request_id=rid)
        meta = dict(id=rid)
        if guarded:
            self.guard_enabled = True
            cmd["guarded_request"] = True
            meta["guarded"] = True
        if failed:
            result = {"Err": "unique violation on code"}
        else:
            update = dict(id=0, parent=None, operator="Update", detail="a",
                          estimated_rows=None, estimated_cost=None, actual_rows=1)
            result = {"Ok": dict(columns=[], rows=[], affected=1, plan=[update])}
        data = encode(result, sort=True)
        meta.update(index=at, hash=list(sha(encode(cmd, sort=True))),
                    result_hash=list(sha(data)))
        self.receipts.append((meta, data))

    def event(self, status, tx="autocommit"):
        self.log.append(dict(index=self.i, tx=tx, status=status, version=self.version))

    def snapshot(self):
        meta = {"guarded_format": True} if self.guard_enabled else {}
        meta.update(applied=self.i, head=self.head, version=self.version, active=self.active,
                    receipts=[r for r, _ in self.receipts], history=list(self.log), **self.stats)
        versions = {self.head}
        for session in self.active.values():
            versions.update([session["base"], session["current"]])
            versions.update(k for _, k in session["points"])
        magic = b"TITNSM02" if self.guard_enabled else b"TITNSM01"
        h = hashlib.sha256()
        length = 0
        for segment in [magic, part(encode(meta)),
                        *(part(self.images[v]) for v in sorted(versions)),
                        *(part(data) for _, data in self.receipts)]:
            h.update(segment)
            length += len(segment)
        h.update(h.digest())  # envelope ends with its body checksum
        return length + 32, h.hexdigest()

    def step(self, label, action="write", *, intermediate=False):
        self.i += 1
        at = self.i
        if action == "write":
            self.stats["writes"] += 1
            if self.active:
                self.active["writer"]["current"] = at
                self.images[at] = image(self.db)
            else:
                self.stats["committed"] += 1
                self.head = self.version = at
                self.event("commit")
                self.images.clear()
                if not intermediate or self.all_indexes:
                    self.images[at] = image(self.db)
        elif action == "read":
            self.stats["reads"] += 1
            if self.active:
                self.active["writer"]["reads"] += 1
        elif action == "error":
            self.stats["aborted"] += 1
            self.event("error")
        elif action == "retry":
            self.stats["deduplicated"] += 1
        elif action == "begin":
            self.active["writer"] = dict(base=self.head, snapshot=self.version, current=self.head,
                                         expires_at=at + 512, failed=False, reads=0, points=[])
            self.event("begin", "writer")
        elif action == "savepoint":
            session = self.active["writer"]
            session["points"].append(["PARTIAL", session["current"]])
        elif action == "restore":
            session = self.active["writer"]
            session["current"] = session["points"][-1][1]
        elif action == "commit":
            self.head = self.active.pop("writer")["current"]
            self.version = at
            self.stats["committed"] += 1
            self.event("commit", "writer")
        elif action == "rollback":
            self.active.pop("writer")
            self.stats["aborted"] += 1
            self.event("rollback", "writer")
        else:
            check(action == "expired_miss", action)

        records = self.events[at]
        check(records[0]["label"] == label, (self.history, at, label))
        if intermediate and not self.all_indexes:
            check(len(records) == 1, (label, at, "unexpected maintenance"))
            return
        length, expected = self.snapshot()
        for rec in records:
            check((rec["bytes"], rec["sha256"]) == (length, expected),
                  (self.history, at, label, rec["event"], "expected", length, expected))
        self.hashed += 1
        self.compared += len(records)
        self.last_digest = expected


def fixture(m):
    # Operations mirror the test scenario, but build relational states directly.
    pk = column("id", primary=True)
    cols = [pk, column("code", "Text", unique=True), column("n"), column("x", "Real")]
    a = {}
    m.db["a"] = (cols, a)
    m.step("seed_schema")
    a.update({1: [1, "one", 10, 0.0], 2: [2, "two", 20, 0.0]})
    m.step("seed_rows")
    inc1 = "UPDATE a SET n=n+1 WHERE id=1"
    inc2 = "UPDATE a SET n=n+1 WHERE id=2"
    m.receipt(inc2, guarded=m.history == "v2")
    a[2][2] += 1
    m.step("seed_receipt")
    for _ in range(2):
        a[1][3] = -0.0
        m.step("negative_zero")
        m.step("zero_read", "read")
        a[1][3] = 0.0
        m.step("positive_zero")
        m.step("zero_read", "read")
    for row, value in [(1, None), (2, "one"), (1, "two")]:
        a[row][1] = value
        m.step("unique_handoff")
    m.step("handoff_owner", "read")
    del a[1]
    m.step("delete_anchor")
    m.step("deleted_absent", "read")
    a[1] = [1, "two", 10, 0.0]
    m.step("reinsert_anchor")
    m.step("zero_rows")

    def crossed():
        a[1][2] += 1
        m.step("cross_source")
        a[2][2] += 5
        m.step("cross_continue")

    crossed()
    m.receipt("INSERT INTO a VALUES(3,'one',30,0)", failed=True)
    m.step("guarded_failure", "error")
    a[2][1] = "three"
    m.step("repair_unique")
    m.step("guarded_retry", "retry")
    a[3] = [3, "one", 30, 0.0]
    m.step("repair_proof")
    for i in range(127):
        if i % 4 == 0:
            a[1][2] += 1
            m.step("fifo_untagged")
        legacy = i % 2 == 1
        m.receipt(inc1, guarded=not legacy, legacy_id=f"legacy-{i}" if legacy else None)
        a[1][2] += 1
        m.step("fifo_legacy" if legacy else "fifo_guarded")
    m.step("fifo_retained", "retry")
    m.receipt(inc2)
    a[2][2] += 1
    m.step("fifo_evict")
    crossed()
    m.step("fifo_expired", "expired_miss")
    m.step("fifo_replay", "retry")

    m.step("tx_begin", "begin")
    a[2][2] = 222
    m.step("tx_write")
    m.step("tx_savepoint", "savepoint")
    a[2][2] = 333
    m.step("tx_discard")
    a[2][2] = 222
    m.step("tx_rollback_to", "restore")
    m.step("tx_view", "read")
    m.step("tx_commit", "commit")
    a[2][2] += 1
    m.step("point_after_commit")
    m.step("abort_begin", "begin")
    old = a.pop(2)
    m.step("abort_write")
    a[2] = old
    m.step("abort_rollback", "rollback")
    m.step("abort_preserved", "read")

    a[1][2] += 1
    m.step("point_before_multi")
    for row in a.values():
        row[2] += 10
    m.step("multi_row")
    a[1][2] += 1
    m.step("before_fallback")
    a[3][2] += 1
    m.step("non_pk_predicate")
    a[1][2] += 1
    m.step("before_fallback")
    a[4] = a.pop(3)
    a[4][0] = 4
    m.step("pk_move")
    a[1][2] += 1
    m.step("before_alter")
    cols.append(column("country", "Text", default="RO"))
    for row in a.values():
        row.append("RO")
    m.step("alter")
    a[1][-1] = "NL"
    m.step("alter_point")
    del m.db["a"]
    m.step("drop")
    m.db["a"] = ([pk, column("n")], {})
    m.step("recreate")
    m.db["a"][1][1] = [1, 9]
    m.step("fresh_parent")
    m.db["child"] = ([pk, column("parent", ref=["a", "id"])], {})
    m.step("fk_schema")
    m.db["child"][1][1] = [1, 1]
    m.step("fk_outbound")
    m.db["a"][1][1][1] = 44
    m.step("fk_inbound")
    m.step("fk_rejected", "error")

    wide = {}
    m.db["wide"] = ([pk] + [column(f"v{j}", unique=True) for j in range(1, 128)], wide)
    m.step("record_schema")
    for i in range(1, 129):
        wide[i] = [i] * 128
        m.step("record_fill", intermediate=i not in (1, 128))
    wide[12][1] = 211
    m.step("record_rollover")
    del m.db["wide"]
    m.step("retire_wide")
    payload = {}
    m.db["payload"] = ([pk, column("tag", "Text", unique=True)], payload)
    m.step("payload_schema")
    # Derive the precise threshold from serialized row & UNIQUE deltas.
    prefix = "Q" * (127 * 1024)
    total = 0
    i = 0
    while total < (32 << 20):
        i += 1
        tag = f"{prefix}-{i}"
        payload[i] = [i, tag]
        total += len(encode(dict(table="payload", key=i, before=None, after=payload[i])))
        total += len(encode(dict(table="payload", column=1, value=key(tag), before=None, after=i)))
        m.step("payload_fill", intermediate=i > 1 and total < (32 << 20))
        observed = m.events[m.i][0]
        check(observed["payload_bytes"] == total and observed["records"] == 2 * i,
              (m.history, m.i, "payload inventory", total))
    payload[1000] = [1000, "end"]
    m.step("payload_rollover")
    payload[1000][1] = "again"
    m.step("payload_resume")
    m.step("payload_verify", "read")


def verify(raw, all_indexes):
    histories = {"v1": {}, "v2": {}}
    for line in raw.splitlines():
        e = json.loads(line)
        slots = histories[e["history"]]
        index = e["index"]
        if e["event"] == "apply":
            check(index == len(slots) + 1, (e["history"], index, "non-contiguous"))
            slots[index] = []
        check(index in slots and index == len(slots), (e["history"], index, "out of order"))
        slots[index].append(e)
    summary = {}
    for name, slots in histories.items():
        events = Counter(e["event"] for recs in slots.values() for e in recs)
        expected = Counter(apply=len(slots), migrate=1, reopen=13, cross_install=2,
                           equal_install=2, conflict_rejected=2)
        check(events == expected, (name, "missing or unexpected maintenance", events))
        m = Model(name, slots, all_indexes)
        fixture(m)
        check(m.i == len(slots), (name, "trailing entries"))
        summary[name] = dict(apply_indexes=m.i, reconstructed_indexes=m.hashed,
                             checked_commitments=m.compared, final_sha256=m.last_digest)
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--b1", type=Path, required=True, help="B1 JSONL or JSONL.gz")
    parser.add_argument("--all", action="store_true", help="include intermediate large fills")
    args = parser.parse_args()
    raw = args.b1.read_bytes()
    if raw.startswith(b"\x1f\x8b"):
        raw = gzip.decompress(raw)
    print(json.dumps(dict(scope="expected envelope vs archived commitments; not a native rerun",
                          mode="all" if args.all else "selected", trace_sha256=sha(raw).hex(),
                          histories=verify(raw, args.all)), sort_keys=True))


if __name__ == "__main__":
    main()
