"""OMEGA bounded transactional outbox and window processor on native TITAN SQL.

Every command here targets a single replicated group. No external offsets,
clock-derived state, or receipt scraping. See docs/phase3-stream.md.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import time
import sys
from dataclasses import dataclass

from titan_client import Client, TitanError
import titan_client

# Schema v1. A small fixed ceiling bounds retained business keys and event rows.
LIMIT = 1024  # per partition; stop, never evict a deduplication key
WIDTH = 60_000
SLIDE = 30_000
LATENESS = 5_000
ORIGIN = "0" * 64
MAX_TIME = 253_402_300_799_999
MAX_DELTA = 10 ** 12
SCHEMA = (
    "CREATE TABLE omega_heads (part INT PRIMARY KEY, tail INT NOT NULL, "
    "digest TEXT NOT NULL, max_lag INT NOT NULL, subscriptions INT NOT NULL)",
    "CREATE TABLE omega_source (entity TEXT PRIMARY KEY, part INT NOT NULL "
    "REFERENCES omega_heads(part), quantity INT NOT NULL)",
    "CREATE TABLE omega_events (event_id TEXT PRIMARY KEY, slot TEXT UNIQUE NOT NULL, "
    "part INT NOT NULL, seq INT NOT NULL, event_ms INT NOT NULL, "
    "entity TEXT NOT NULL REFERENCES omega_source(entity), delta INT NOT NULL, "
    "old_qty INT NOT NULL, new_qty INT NOT NULL, prior_digest TEXT NOT NULL, digest TEXT NOT NULL)",
    "CREATE TABLE omega_offsets (consumer TEXT PRIMARY KEY, group_id TEXT NOT NULL, "
    "part INT NOT NULL REFERENCES omega_heads(part), consumed INT NOT NULL, "
    "digest TEXT NOT NULL, high_ms INT NOT NULL, late_count INT NOT NULL)",
    "CREATE TABLE omega_windows (window_id TEXT PRIMARY KEY, "
    "consumer TEXT NOT NULL REFERENCES omega_offsets(consumer), entity TEXT NOT NULL, "
    "kind TEXT NOT NULL, start_ms INT NOT NULL, end_ms INT NOT NULL, "
    "samples INT NOT NULL, net_delta INT NOT NULL)",
)
STATUS = """
    SELECT o.group_id, o.part, h.tail, o.consumed, h.tail-o.consumed AS lag_entries,
           h.max_lag, o.high_ms, o.late_count
    FROM omega_offsets o JOIN omega_heads h ON h.part=o.part
    ORDER BY o.group_id,o.part"""
VIEW = """
    SELECT w.entity,w.kind,w.start_ms,w.end_ms,w.samples,w.net_delta,
           s.quantity AS current_qty,o.high_ms,h.tail,o.consumed,o.late_count
    FROM omega_offsets o JOIN omega_heads h ON h.part=o.part
    LEFT JOIN omega_windows w ON w.consumer=o.consumer
    LEFT JOIN omega_source s ON s.entity=w.entity
    WHERE o.group_id=? AND o.part=?
    ORDER BY w.end_ms DESC,w.entity,w.kind LIMIT 30"""


class InvariantError(RuntimeError):
    """Stop: continuity, data shape, or retained state was violated."""


class Backpressure(RuntimeError):
    """No mutation was accepted. Drain lagging consumers or provision a new stream."""


def require(ok, message):
    if not ok:
        raise InvariantError(message)


def key(value):
    if not isinstance(value, str) or not re.fullmatch(r"[a-zA-Z0-9._-]{1,48}", value):
        raise ValueError("Expected 1..48 ASCII letters/digits or ._-")
    return value


def int_range(value, low, high):
    if type(value) is not int or not low <= value <= high:
        raise ValueError(f"Expected integer {low}..{high}")
    return value


def change(tx, sql, *params):
    result = tx.sql(sql, params)
    require(result["affected"] == 1, "Expected to mutate exactly one row")


def rows(tx, sql, *params):
    return tx.sql(sql, params)["rows"]


def one(tx, sql, *params):
    answer = rows(tx, sql, *params)
    require(len(answer) == 1, "Required row missing or ambiguous")
    return answer[0]


def windows(event_ms):
    tumbling = event_ms // WIDTH * WIDTH
    yield "tumbling", tumbling
    current = event_ms // SLIDE * SLIDE
    for start in (current - SLIDE, current):
        if start >= 0:
            yield "sliding", start


@dataclass(frozen=True)
class Event:
    event_id: str
    part: int
    seq: int
    event_ms: int
    entity: str
    delta: int
    old_qty: int
    new_qty: int
    prior_digest: str

    def digest(self):
        # Canonical field order, independent of Python's process-local hash().
        body = [1, self.event_id, self.part, self.seq, self.event_ms, self.entity,
                self.delta, self.old_qty, self.new_qty, self.prior_digest]
        return hashlib.sha256(json.dumps(body, separators=(",", ":")).encode("ascii")).hexdigest()

    @property
    def slot(self):
        return f"{self.part}:{self.seq}"

    @classmethod
    def decode(cls, row):
        event_id, slot, *data, digest = row
        event = cls(event_id, *data)
        require(slot == event.slot and digest == event.digest(), "Invalid outbox digest or slot")
        require(event.old_qty + event.delta == event.new_qty, "Invalid source transition")
        return event


def atomic(client, operation, retries=8):
    """Retry whole transactions only for confirmed serialization aborts."""
    for attempt in range(retries + 1):
        try:
            with client.transaction() as tx:
                result = operation(tx)
            return result
        except TitanError as exc:
            if (exc.code != "SQL_ERROR" or not exc.response["error"].startswith("40001 ")
                    or attempt == retries):
                raise
            time.sleep(min(0.005 * 2 ** attempt, 0.1))


class Stream:
    def __init__(self, client: Client):
        self.client = client

    def install(self, groups, partitions=2, max_lag=128):
        names = [key(value) for value in groups]
        if not 1 <= len(names) <= 4 or len(names) != len(set(names)):
            raise ValueError("Expected 1..4 distinct consumer groups")
        int_range(partitions, 1, 4)
        int_range(max_lag, 1, LIMIT)
        # No IF NOT EXISTS: never treat unknown existing schemas as our own.
        with self.client.transaction() as tx:
            for ddl in SCHEMA:
                tx.sql(ddl)
            for part in range(partitions):
                change(tx, "INSERT INTO omega_heads VALUES (?,0,?,?,?)",
                       part, ORIGIN, max_lag, len(names))
                for group in names:
                    change(tx, "INSERT INTO omega_offsets VALUES (?,?,?,0,?,-1,0)",
                           f"{group}:{part}", group, part, ORIGIN)

    def publish(self, event_id, entity, part, event_ms, delta):
        """Mutate a source counter and append its before/after record atomically."""
        key(event_id)
        key(entity)
        int_range(part, 0, 3)
        int_range(event_ms, 0, MAX_TIME)
        int_range(delta, -MAX_DELTA, MAX_DELTA)
        if not delta:
            raise ValueError("Zero deltas are not changes")

        def append(tx):
            seen = rows(tx, "SELECT * FROM omega_events WHERE event_id=?", event_id)
            if seen:
                prior = Event.decode(seen[0])
                if (prior.entity, prior.part, prior.event_ms, prior.delta) != (entity, part, event_ms, delta):
                    raise ValueError("Event ID reused with a different change")
                return prior
            tail, prev, lag, subscribers = one(
                tx, "SELECT tail,digest,max_lag,subscriptions FROM omega_heads WHERE part=?", part)
            offsets = rows(tx, "SELECT consumed FROM omega_offsets WHERE part=?", part)
            require(len(offsets) == subscribers > 0 and
                    all(0 <= n <= tail for n, in offsets), "Missing or inconsistent consumer")
            if tail >= LIMIT:
                raise Backpressure("Retained event cap reached; no keys were discarded")
            if any(tail - n >= lag for n, in offsets):
                raise Backpressure("Consumer backlog at limit")
            source = rows(tx, "SELECT part,quantity FROM omega_source WHERE entity=?", entity)
            if source and source[0][0] != part:
                raise ValueError("Entity cannot change partitions")
            old = source[0][1] if source else 0
            e = Event(event_id, part, tail + 1, event_ms, entity, delta, old, old + delta, prev)
            if source:
                change(tx, "UPDATE omega_source SET quantity=? WHERE entity=?", e.new_qty, entity)
            else:
                change(tx, "INSERT INTO omega_source VALUES (?,?,?)", entity, part, e.new_qty)
            change(tx, "INSERT INTO omega_events VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                   event_id, e.slot, part, e.seq, event_ms, entity, delta, old, e.new_qty, prev, e.digest())
            change(tx, "UPDATE omega_heads SET tail=?,digest=? WHERE part=?", e.seq, e.digest(), part)
            return e
        return atomic(self.client, append)

    @staticmethod
    def _apply_window(tx, consumer, event, kind, start):
        ident = f"{consumer}:{event.entity}:{kind}:{start}"
        previous = rows(tx, "SELECT samples,net_delta FROM omega_windows WHERE window_id=?", ident)
        if previous:
            n, total = previous[0]
            change(tx, "UPDATE omega_windows SET samples=?,net_delta=? WHERE window_id=?",
                   n + 1, total + event.delta, ident)
        else:
            change(tx, "INSERT INTO omega_windows VALUES (?,?,?,?,?,?,?,?)", ident,
                   consumer, event.entity, kind, start, start + WIDTH, 1, event.delta)

    def consume(self, group, part):
        """Apply one ordinal and checkpoint in one transaction; None on observed idle."""
        consumer = f"{key(group)}:{int_range(part, 0, 3)}"

        def advance(tx):
            pos, prev, high, late = one(
                tx, "SELECT consumed,digest,high_ms,late_count FROM omega_offsets "
                    "WHERE consumer=? AND group_id=? AND part=?", consumer, group, part)
            tail, end = one(tx, "SELECT tail,digest FROM omega_heads WHERE part=?", part)
            require(0 <= pos <= tail <= LIMIT, "Offset ahead of stream or invalid tail")
            if pos == tail:
                require(prev == end, "Checkpoint does not match head")
                return None
            event = Event.decode(one(tx, "SELECT * FROM omega_events WHERE slot=?", f"{part}:{pos+1}"))
            require(event.part == part and event.seq == pos + 1 and event.prior_digest == prev,
                    "Non-contiguous outbox")
            require(event.seq != tail or event.digest() == end, "Tail digest mismatch")
            if event.event_ms < high - LATENESS:
                late += 1
            else:
                for kind, start in windows(event.event_ms):
                    self._apply_window(tx, consumer, event, kind, start)
            change(tx, "UPDATE omega_offsets SET consumed=?,digest=?,high_ms=?,late_count=? "
                   "WHERE consumer=?", event.seq, event.digest(), max(high, event.event_ms), late, consumer)
            return event
        return atomic(self.client, advance)

    def status(self):
        result = self.client.query(STATUS)
        return [dict(zip(result["columns"], row)) for row in result["rows"]]

    def dashboard(self, group, part):
        """One consistent quorum read of source quantities, group progress and output."""
        result = self.client.query(VIEW, [key(group), int_range(part, 0, 3)])
        require(result["rows"], "Unknown group/partition")
        records = [dict(zip(result["columns"], row)) for row in result["rows"]]
        header = records[0]
        watermark = None if header["high_ms"] < 0 else header["high_ms"] - LATENESS
        visible = []
        for r in records:
            if r["entity"] is not None:
                key(r["entity"])
                require(r["kind"] in {"sliding", "tumbling"} and watermark is not None,
                        "Invalid window")
                visible.append({k: r[k] for k in ("entity", "kind", "start_ms", "end_ms",
                                "samples", "net_delta", "current_qty")} |
                               {"watermark_ms": watermark, "closed": r["end_ms"] <= watermark})
        return {"group": group, "partition": part, "watermark_ms": watermark,
                "tail": header["tail"], "consumed": header["consumed"],
                "late": header["late_count"], "rows": visible}

    def view(self, group, part):
        return self.dashboard(group, part)["rows"]


def format_frame(snapshot):
    """Fixed columns for a read-only terminal dashboard; no synthetic history."""
    lag = snapshot["tail"] - snapshot["consumed"]
    marks = snapshot["watermark_ms"]
    title = f'OMEGA / {snapshot["group"]} / partition {snapshot["partition"]}'
    data = (f'offset {snapshot["consumed"]}/{snapshot["tail"]} | lag {lag} | '
            f'late {snapshot["late"]} | watermark {marks if marks is not None else "pending"}')
    width = max([18] + [len(row["entity"]) for row in snapshot["rows"]])
    lines = [title, data, "", f'{"Entity":{width}} Window      End (event ms)  Count       Net   Current   State']
    for row in snapshot["rows"]:
        lines.append(f'{row["entity"]:{width}} {row["kind"]:9} {row["end_ms"]:15} '
                     f'{row["samples"]:6} {row["net_delta"]:9} {row["current_qty"]:9}   '
                     f'{"closed" if row["closed"] else "open"}')
    if not snapshot["rows"]:
        lines.append("No on-time events processed yet.")
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port-base", type=int, help="Local voter ports are BASE+1 through BASE+5")
    action = parser.add_subparsers(dest="action", required=True)
    init = action.add_parser("install")
    init.add_argument("groups", nargs="+")
    init.add_argument("--partitions", type=int, default=2)
    init.add_argument("--max-lag", type=int, default=128)
    new = action.add_parser("publish")
    new.add_argument("event_id")
    new.add_argument("entity")
    for field in ("part", "event_ms", "delta"):
        new.add_argument(field, type=int)
    action.add_parser("status")
    for verb in ("view", "consume", "follow", "watch"):
        sub = action.add_parser(verb)
        sub.add_argument("group")
        sub.add_argument("part", type=int)
        if verb == "watch":
            sub.add_argument("--once", action="store_true")
        if verb == "follow":
            sub.add_argument("--events", type=int, help="Stop after this many successful consumes")
    args = parser.parse_args()
    if args.port_base is not None:
        titan_client.PORT_BASE = int_range(args.port_base, 1024, 65530)
    stream = Stream(Client())
    if args.action == "install":
        stream.install(args.groups, args.partitions, args.max_lag)
        print(json.dumps(stream.status()))
    elif args.action == "publish":
        print(json.dumps(vars(stream.publish(args.event_id, args.entity, args.part, args.event_ms, args.delta))))
    elif args.action == "status":
        print(json.dumps(stream.status()))
    elif args.action == "view":
        print(json.dumps(stream.view(args.group, args.part)))
    elif args.action == "watch":
        while True:
            frame = format_frame(stream.dashboard(args.group, args.part))
            prefix = "\033[2J\033[H" if sys.stdout.isatty() and not args.once else ""
            print(prefix + frame, flush=True)
            if args.once:
                break
            time.sleep(1)
    elif args.action == "consume":
        record = stream.consume(args.group, args.part)
        print(json.dumps(vars(record) if record is not None else None))
    else:
        # Idle polls are read-barrier queries, not a stream of empty transaction commits.
        limit = int_range(args.events, 1, LIMIT) if args.events is not None else None
        processed = 0
        while limit is None or processed < limit:
            status = stream.status()
            match = next((r for r in status if r["group_id"] == args.group and r["part"] == args.part), None)
            require(match is not None, "Unknown group/partition")
            if match["lag_entries"]:
                event = stream.consume(args.group, args.part)
                if event is not None:
                    processed += 1
                    print(json.dumps({"processed": event.event_id, "seq": event.seq,
                                      "windows": stream.view(args.group, args.part)}), flush=True)
            else:
                time.sleep(0.5)


if __name__ == "__main__":
    main()
