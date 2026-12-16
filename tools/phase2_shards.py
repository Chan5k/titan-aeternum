"""TITAN multi-Raft ledger. Runs in the trusted Linux router container.

All application operations go through Ledger. Never give its private SQL credentials
or network to clients. See docs/phase2-sharding.md for assumptions and boundaries.
"""
from __future__ import annotations

import fcntl
import json
import os
import re
import socket
import sys
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass

BUCKETS = 8
DATA = ("east", "west")
GROUPS = ("catalog", *DATA)
MAX = (1 << 63) - 1
PREPARING, COMMIT, ABORT, COMMITTED, ABORTED = range(5)
STATES = ("preparing", "commit", "abort", "committed", "aborted")


def check(ok, problem):
    if not ok:
        raise RuntimeError(problem)


class Group:
    """One Raft group, one token. Read via committed SQL, never via status."""
    def __init__(self, name):
        check(name in GROUPS, "Unknown cluster")
        self.name = name
        self._secret = os.environ[f"SQL_{name.upper()}"]
        self.leader = 1

    def _rpc(self, voter, body, timeout=3.0):
        packet = json.dumps({**body, "token": self._secret}, allow_nan=False).encode()
        address = (f"{self.name}{voter}", 9411)
        if "P2_NATIVE_BASE" in os.environ:
            base = int(os.environ["P2_NATIVE_BASE"])
            address = ("127.0.0.1", base + 10 * (GROUPS.index(self.name) + 1) + voter)
        with socket.create_connection(address, timeout) as sock:
            sock.sendall(packet + b"\n")
            with sock.makefile("rb") as stream:
                raw = stream.readline(8 * 1024 * 1024 + 1)
        if not raw.endswith(b"\n"):
            raise OSError("Truncated or oversized reply")
        reply = json.loads(raw)
        check(isinstance(reply.get("ok"), bool), "Invalid TITAN reply")
        return reply

    def sql(self, stmt, *values, retry=12.0):
        body = {"type": "sql", "sql": stmt, "params": list(values), "request_id": uuid.uuid4().hex}
        until = time.monotonic() + retry
        while time.monotonic() < until:
            for n in dict.fromkeys((self.leader, 1, 2, 3)):
                if time.monotonic() >= until:
                    break
                try:
                    reply = self._rpc(n, body, min(3.0, max(0.1, until - time.monotonic())))
                except (OSError, json.JSONDecodeError):
                    continue
                if reply["ok"]:
                    self.leader = n
                    return reply["result"]
                if reply.get("code") not in {"NOT_LEADER", "UNAVAILABLE", "LEADERSHIP_CHANGED",
                                               "TIMEOUT", "BUSY", "RATE_LIMIT"}:
                    raise RuntimeError(f"{self.name}: {reply.get('code')} {reply.get('error')}")
                if reply.get("leader_id") in (1, 2, 3):
                    self.leader = reply["leader_id"]
            time.sleep(0.08)
        raise TimeoutError(f"{self.name}: SQL result unknown; retry through Ledger")

    def read(self, stmt, *values):
        return self.sql(stmt, *values)["rows"]


@dataclass(frozen=True)
class Receipt:
    ticket: int
    ref: str
    src: int
    dst: int
    cents: int
    old_src: int
    old_dst: int
    phase: int

    def legs(self):
        return ((self.src, self.old_src, self.old_src - self.cents),
                (self.dst, self.old_dst, self.old_dst + self.cents))

    def result(self):
        return {"ticket": self.ticket, "ref": self.ref, "state": STATES[self.phase]}


@dataclass(frozen=True)
class Route:
    slot: int
    owner: int
    generation: str
    epoch: int

    def key(self, account):
        return f"{self.generation}:{account}"


class Ledger:
    """Trusted single-host service: one POSIX lock volume shared by every router."""
    def __init__(self, observe=None):
        self.cat = Group("catalog")
        self.data = [Group(name) for name in DATA]
        self.observe = observe

    def _event(self, stage, **details):
        if self.observe is not None:
            self.observe(stage, details)

    @staticmethod
    @contextmanager
    def _exclusive():
        # Separate open description per call: works across threads AND containers.
        with open(os.path.join(os.environ.get("P2_GATE", "/gate"), "ledger.lock"), "a+b") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            yield

    def bootstrap(self, balances):
        """One-time, offline provisioning on an empty cluster. Never reseed on restart."""
        if not balances or any(type(a) is not int or not 1 <= a <= MAX or
                               type(b) is not int or not 0 <= b <= MAX
                               for a, b in balances.items()) or sum(balances.values()) > MAX:
            raise ValueError("Invalid opening ledger")
        with self._exclusive():
            self.cat.sql("CREATE TABLE routes (slot INT PRIMARY KEY, owner INT NOT NULL, "
                         "generation TEXT NOT NULL, epoch INT NOT NULL)")
            self.cat.sql("CREATE TABLE receipts (ticket INT PRIMARY KEY, ref TEXT UNIQUE NOT NULL, "
                         "src INT NOT NULL, dst INT NOT NULL, cents INT NOT NULL, "
                         "old_src INT NOT NULL, old_dst INT NOT NULL, phase INT NOT NULL)")
            for group in self.data:
                group.sql("CREATE TABLE accounts (k TEXT PRIMARY KEY, acct INT NOT NULL, "
                          "slot INT NOT NULL, generation TEXT NOT NULL, balance INT NOT NULL, "
                          "fence INT NOT NULL, held INT NOT NULL, staged INT NOT NULL)")
            for account, balance in sorted(balances.items()):
                slot = account % BUCKETS
                self.data[slot % len(DATA)].sql(
                    "INSERT INTO accounts VALUES (?, ?, ?, ?, ?, 0, 0, 0)",
                    f"origin:{account}", account, slot, "origin", balance)
            # Publish the entire directory only after all initial rows exist.
            routes = [(s, s % len(DATA), "origin", 0) for s in range(BUCKETS)]
            self.cat.sql("INSERT INTO routes VALUES " + ",".join(["(?, ?, ?, ?)"] * BUCKETS),
                         *(v for row in routes for v in row))

    def _routes(self):
        rows = self.cat.read("SELECT slot, owner, generation, epoch FROM routes")
        routes = {slot: Route(slot, *rest) for slot, *rest in rows}
        check(set(routes) == set(range(BUCKETS)) and
              all(r.owner in range(len(DATA)) for r in routes.values()), "Incomplete directory")
        return routes

    def _start(self, for_transfer=False):
        # Fence delayed publication packets from a dead slot mover BEFORE reading
        # routing or deciding/recovering a transfer. Every op has one global gate.
        self.cat.sql("UPDATE routes SET epoch = epoch + 1")
        routes = self._routes()
        # Select a candidate ticket BEFORE scanning incomplete intents. A delayed
        # INSERT from a dead process then either appears in recovery or conflicts
        # on this same PK. Never skip past it and install a later transfer.
        if for_transfer:
            last = self.cat.read("SELECT ticket FROM receipts ORDER BY ticket DESC LIMIT 1")
            ticket = last[0][0] + 1 if last else 1
        pending = self.cat.read("SELECT * FROM receipts WHERE phase < 3 ORDER BY ticket")
        for raw in pending:
            self._resolve(Receipt(*raw), routes, request_commit=False)
        if for_transfer:
            self._event("after_recovery", ticket=ticket)
            return routes, ticket
        return routes

    def _lookup(self, ref):
        rows = self.cat.read("SELECT * FROM receipts WHERE ref = ?", ref)
        return Receipt(*rows[0]) if rows else None

    def _row(self, route, acct):
        rows = self.data[route.owner].read(
            "SELECT balance, fence, held, staged FROM accounts WHERE k = ? AND acct = ? "
            "AND slot = ? AND generation = ?", route.key(acct), acct, route.slot, route.generation)
        if not rows:
            raise KeyError(f"No account {acct}")
        return tuple(rows[0])

    def _decide(self, tx, phase):
        # Two racing packets (late COMMIT vs recovery ABORT) can change this
        # state at most once. ALWAYS read back the winning decision.
        self.cat.sql("UPDATE receipts SET phase = ? WHERE ticket = ? AND phase = ?",
                     phase, tx.ticket, PREPARING)
        actual = self._lookup(tx.ref)
        check(actual and actual.ticket == tx.ticket and actual.phase in (COMMIT, ABORT),
              "Missing or invalid durable decision")
        return actual

    def _prepare(self, route, acct, before, after, ticket):
        self.data[route.owner].sql(
            "UPDATE accounts SET fence = ?, held = ?, staged = ? "
            "WHERE k = ? AND balance = ? AND fence < ? AND held = 0",
            ticket, ticket, after, route.key(acct), before, ticket)
        check(self._row(route, acct) == (before, ticket, ticket, after), "Reservation failed")

    def _resolve(self, tx, routes, request_commit):
        if tx.phase == PREPARING:
            tx = self._decide(tx, COMMIT if request_commit else ABORT)
        check(tx.phase in (COMMIT, ABORT), "Bad resolution state")
        self._event("decision", **tx.result())
        for ordinal, (acct, before, after) in enumerate(tx.legs(), 1):
            route = routes[acct % BUCKETS]
            group = self.data[route.owner]
            if tx.phase == COMMIT:
                group.sql("UPDATE accounts SET balance = staged, held = 0, staged = 0 "
                          "WHERE k = ? AND held = ? AND fence = ? AND balance = ? AND staged = ?",
                          route.key(acct), tx.ticket, tx.ticket, before, after)
                expected = after
            else:
                # Also fence unprepared legs. A delayed PREPARE cannot relock one.
                group.sql("UPDATE accounts SET fence = ?, held = 0, staged = 0 "
                          "WHERE k = ? AND ((fence < ? AND held = 0) OR "
                          "(held = ? AND fence = ?))", tx.ticket, route.key(acct),
                          tx.ticket, tx.ticket, tx.ticket)
                expected = before
            check(self._row(route, acct) == (expected, tx.ticket, 0, 0),
                  "Participant outcome differs from decision; refuse visibility")
            self._event(f"applied{ordinal}", **tx.result())
        end = COMMITTED if tx.phase == COMMIT else ABORTED
        self.cat.sql("UPDATE receipts SET phase = ? WHERE ticket = ? AND phase = ?",
                     end, tx.ticket, tx.phase)
        final = self._lookup(tx.ref)
        check(final and final.ticket == tx.ticket and final.phase == end, "Unconfirmed completion")
        return final.result()

    def transfer(self, ref, src, dst, cents):
        if (not isinstance(ref, str) or not re.fullmatch(r"[a-zA-Z0-9._-]{1,96}", ref)
                or any(type(x) is not int or not 1 <= x <= MAX for x in (src, dst, cents))
                or src == dst):
            raise ValueError("Require a request key, two distinct positive IDs and positive cents")
        with self._exclusive():
            routes, ticket = self._start(for_transfer=True)
            prior = self._lookup(ref)
            if prior:
                if (prior.src, prior.dst, prior.cents) != (src, dst, cents):
                    raise ValueError("Request key belongs to a different transfer")
                check(prior.phase in (COMMITTED, ABORTED), "Unfinished receipt")
                return prior.result()
            s, d = (self._row(routes[a % BUCKETS], a) for a in (src, dst))
            check(s[2:] == d[2:] == (0, 0), "Unresolved reservation")
            if s[0] < cents or d[0] > MAX - cents:
                raise ValueError("Insufficient funds or overflow")
            self.cat.sql("INSERT INTO receipts VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                         ticket, ref, src, dst, cents, s[0], d[0], PREPARING)
            tx = Receipt(ticket, ref, src, dst, cents, s[0], d[0], PREPARING)
            self._event("intent", **tx.result())
            for i, (acct, before, after) in enumerate(tx.legs(), 1):
                self._prepare(routes[acct % BUCKETS], acct, before, after, ticket)
                self._event(f"prepared{i}", **tx.result())
            return self._resolve(tx, routes, request_commit=True)

    def receipt(self, ref):
        with self._exclusive():
            self._start()
            item = self._lookup(ref)
            return item.result() if item else None

    def balance(self, account):
        if type(account) is not int or not 1 <= account <= MAX:
            raise ValueError("Invalid account")
        with self._exclusive():
            route = self._start()[account % BUCKETS]
            amount, _, held, staged = self._row(route, account)
            check(held == staged == 0, "Reserved account")
            return amount

    def _scan_group(self, owner, routes, totals):
        active = [r for r in routes.values() if r.owner == owner]
        if not active:
            return [[0, 0, 0]] if totals else []
        cols = ("COUNT(*), SUM(balance), SUM(held)" if totals else
                "acct, balance, held, staged, slot, generation")
        stmt = f"SELECT {cols} FROM accounts WHERE " + " OR ".join(
            "(slot = ? AND generation = ?)" for _ in active)
        return self.data[owner].read(stmt, *(v for r in active for v in (r.slot, r.generation)))

    def snapshot(self, totals=False):
        with self._exclusive():
            routes = self._start()
            with ThreadPoolExecutor(max_workers=len(DATA)) as pool:
                chunks = list(pool.map(lambda i: self._scan_group(i, routes, totals), range(len(DATA))))
            if totals:
                pieces = {}
                for name, ((n, amount, held),) in zip(DATA, chunks):
                    check(not held, "Unresolved reservation in aggregate")
                    pieces[name] = {"count": n, "cents": amount or 0}
                return {"cents": sum(p["cents"] for p in pieces.values()), "groups": pieces}
            balances = {}
            for owner, rows in enumerate(chunks):
                for account, balance, held, staged, slot, gen in rows:
                    r = routes[account % BUCKETS]
                    check((r.slot, r.owner, r.generation) == (slot, owner, gen)
                          and account not in balances and held == staged == 0,
                          "Duplicate, misplaced, or reserved wallet")
                    balances[account] = balance
            return dict(sorted(balances.items()))

    def _bucket(self, route):
        rows = self.data[route.owner].read(
            "SELECT acct, balance, fence, held, staged FROM accounts "
            "WHERE slot = ? AND generation = ? ORDER BY acct", route.slot, route.generation)
        check(all(a % BUCKETS == route.slot and held == staged == 0
                  for a, _, _, held, staged in rows), "Bad migration source")
        return rows

    def move(self, slot, owner):
        """Optimistic online logical move. May reject if data changed, never overwrites it."""
        if type(slot) is not int or slot not in range(BUCKETS) or type(owner) is not int or owner not in range(len(DATA)):
            raise ValueError("Invalid slot or owner")
        with self._exclusive():
            original = self._start()[slot]
            if original.owner == owner:
                raise ValueError("Already placed at destination")
            source = self._bucket(original)
        # Unique generation: neither an interrupted nor a competing copy is visible.
        target = Route(slot, owner, uuid.uuid4().hex, 0)
        for acct, balance, fence, _, _ in source:
            self.data[owner].sql("INSERT INTO accounts VALUES (?, ?, ?, ?, ?, ?, 0, 0)",
                                 target.key(acct), acct, slot, target.generation, balance, fence)
        self._event("copied", slot=slot, generation=target.generation)
        with self._exclusive():
            current = self._start()[slot]
            if ((current.owner, current.generation) != (original.owner, original.generation)
                    or source != self._bucket(current)):
                return {"moved": False, "reason": "source changed"}
            check(self._bucket(target) == source, "Incomplete migration copy")
            self.cat.sql("UPDATE routes SET owner = ?, generation = ? "
                         "WHERE slot = ? AND owner = ? AND generation = ? AND epoch = ?",
                         owner, target.generation, slot, current.owner, current.generation, current.epoch)
            self._event("published", slot=slot, generation=target.generation)
            actual = self._routes()[slot]
            check((actual.owner, actual.generation) == (owner, target.generation),
                  "Publication unconfirmed; inspect placement")
            return {"moved": True, "slot": slot, "group": DATA[owner], "count": len(source)}

    def placement(self):
        with self._exclusive():
            return {slot: DATA[r.owner] for slot, r in self._start().items()}


if __name__ == "__main__":
    ledger = Ledger()
    methods = {"balance": ledger.balance, "transfer": ledger.transfer, "receipt": ledger.receipt,
               "snapshot": ledger.snapshot, "totals": lambda: ledger.snapshot(totals=True),
               "move": ledger.move, "placement": ledger.placement}
    for line in sys.stdin:
        try:
            op, *args = json.loads(line)
            print(json.dumps({"ok": True, "result": methods[op](*args)}), flush=True)
        except (RuntimeError, ValueError, TypeError, KeyError, OSError) as exc:
            print(json.dumps({"ok": False, "error": str(exc)}), flush=True)
