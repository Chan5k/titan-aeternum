"""Four independent small, deterministic psycopg workloads. No engine-specific SQL branches."""
from __future__ import annotations

import random
import psycopg
from phase4_pgclients_migrate import require

LABEL = "O'Hara café · kit 1"
SCHEMA = {
    "inventory": "id BIGINT PRIMARY KEY, label TEXT UNIQUE NOT NULL, qty BIGINT NOT NULL",
    "sales": "id BIGINT PRIMARY KEY, product BIGINT NOT NULL REFERENCES inventory(id), units BIGINT NOT NULL",
    "accounts": "id BIGINT PRIMARY KEY, balance BIGINT NOT NULL",
    "ledger": "id BIGINT PRIMARY KEY, account BIGINT NOT NULL REFERENCES accounts(id), amount BIGINT NOT NULL",
    "memberships": "id BIGINT PRIMARY KEY, email TEXT UNIQUE NOT NULL, plan TEXT NOT NULL, paid_until BIGINT NOT NULL",
    "events": "id BIGINT PRIMARY KEY, event_key TEXT UNIQUE NOT NULL, payload TEXT, stage TEXT NOT NULL",
}


def populate(db):
    rng = random.Random(7731)
    ids = range(1, 129)
    fixtures = {
        "inventory": [(i, f"O'Hara café · kit {i}", rng.randrange(10, 95)) for i in ids],
        "sales": [(i, rng.choice(ids), rng.randint(1, 5)) for i in ids],
        "accounts": [(i, rng.randint(3000, 100000)) for i in ids],
        "ledger": [(2*i+j, i+j, sign*i*753) for i in range(1, 128, 2)
                   for j, sign in [(0, -1), (1, 1)]],
        "memberships": [(i, f"plan-{i}@example.test", rng.choice(("starter", "team")),
                         rng.randrange(202601, 202612)) for i in ids],
        "events": [(i, f"invoice-{i}", None if i % 4 else f"line 1\nsale={i}", "queued") for i in ids],
    }
    with db.transaction():
        for name, spec in SCHEMA.items():
            db.execute(f"CREATE TABLE {name} ({spec})")
            rows = fixtures[name]
            marks = ",".join(["%s"] * len(rows[0]))
            with db.cursor() as c:
                c.executemany(f"INSERT INTO {name} VALUES ({marks})", rows)


def shop(db):
    with db.transaction():
        before = db.execute("SELECT qty FROM inventory WHERE id=%s", (1,)).fetchone()[0]
        updated = db.execute("UPDATE inventory SET qty=qty-%s WHERE id=%s AND qty>=%s", (3, 1, 3))
        require(updated.rowcount == 1, "stock reservation failed")
        db.execute("INSERT INTO sales VALUES (%s,%s,%s)", (501, 1, 3))
        receipt = db.execute("SELECT qty FROM inventory WHERE id=%s", (1,)).fetchone()[0]
        require(before == receipt + 3, "stock not decremented")
        require(db.execute("UPDATE inventory SET qty=qty-500 WHERE id=1 AND qty>=500").rowcount == 0,
                "oversold stock")
    return [before, receipt]


def transfer(db):
    def pair():
        return [r[0] for r in db.execute("SELECT balance FROM accounts WHERE id<=2 ORDER BY id")]
    before = pair()
    with db.transaction():
        for i, delta in ((1, -245), (2, 245)):
            db.execute("UPDATE accounts SET balance=balance+%s WHERE id=%s", (delta, i))
            db.execute("INSERT INTO ledger VALUES (%s,%s,%s)", (500+i, i, delta))
        after = pair()
        require(after == [before[0]-245, before[1]+245], "unbalanced posting")
    return after


def renew(db):
    with db.transaction():
        changed = db.execute("UPDATE memberships SET plan=%s,paid_until=%s WHERE id=%s AND paid_until<%s",
                             ("annual", 202712, 4, 202712))
        repeat = db.execute("UPDATE memberships SET paid_until=%s WHERE id=%s AND paid_until<%s",
                            (202812, 4, 202712))
        require((changed.rowcount, repeat.rowcount) == (1, 0), "renewal not idempotent")
        return db.execute("SELECT plan,paid_until FROM memberships WHERE email=%s",
                          ("plan-4@example.test",)).fetchone()


def consume(db):
    with db.transaction():
        pending = db.execute("SELECT id FROM events WHERE stage=%s ORDER BY id LIMIT 3", ("queued",))
        ids = [row[0] for row in pending.fetchall()]
        require(len(ids) == 3, "unexpected pending count")
        for i in ids:
            require(db.execute("UPDATE events SET stage=%s WHERE id=%s AND stage=%s",
                               ("processed", i, "queued")).rowcount == 1, "claim failed")
        return [row[0] for row in db.execute("SELECT id FROM events WHERE stage='processed' ORDER BY id")]


def rejection(db, query, expected):
    try:
        db.execute(query)
    except psycopg.Error as error:
        require(error.sqlstate == expected, f"{query}: {expected} != {error.sqlstate}")
        return error.sqlstate
    raise AssertionError(f"invalid statement accepted: {query}")


def suite(db):
    # Four real commits plus rejected DML. Reusing the exact functions on both
    # systems leaves no room for an adapter to quietly rewrite the test SQL.
    outcomes = {op.__name__: op(db) for op in (shop, transfer, renew, consume)}
    outcomes["sqlstates"] = [
        rejection(db, "INSERT INTO inventory VALUES (1,'other',5)", "23505"),
        rejection(db, "INSERT INTO memberships VALUES (600,'plan-4@example.test','trial',0)", "23505"),
        rejection(db, "INSERT INTO sales VALUES (700,730,1)", "23503"),
        rejection(db, "INSERT INTO events VALUES (999,NULL,'bad','queued')", "23502"),
    ]
    db.execute("BEGIN")
    try:
        db.execute("UPDATE accounts SET balance=0 WHERE id=1")
        rejection(db, "INSERT INTO accounts VALUES (1,200)", "23505")
        require(db.info.transaction_status == psycopg.pq.TransactionStatus.INERROR,
                "failed transaction not signalled")
        rejection(db, "SELECT balance FROM accounts WHERE id=1", "25P02")
    finally:
        db.execute("ROLLBACK")
    require(db.info.transaction_status == psycopg.pq.TransactionStatus.IDLE, "rollback not idle")
    require(db.execute("SELECT balance FROM accounts WHERE id=1").fetchone()[0] == outcomes["transfer"][0],
            "rollback leaked an update")
    return outcomes
