"""Independent client + transfer tests on new private TITAN voters and a PG source."""
from __future__ import annotations

import argparse
import asyncio
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import secrets
import select
import socket
import ssl
import subprocess as sp
import sys
import tempfile
import time
from urllib.parse import quote

import psycopg
from phase4_pgclients_migrate import capture, digest, import_snapshot, reconcile, require, validate

BASE = 28540
HERE = Path(__file__).resolve().parent
TOOLS = HERE.parent / "tools"
GATEWAY = TOOLS / "phase4_pgwire.py"
sys.path.insert(0, str(TOOLS))
import titan_client
titan_client.PORT_BASE = BASE
import phase2_native
phase2_native.PORT_BASE = BASE
from demo import wait_leader, wait_converged

import phase4_pgclients_apps as apps
LABEL = apps.LABEL


def emit(check, **data):
    print(json.dumps({"check": check, **data}, sort_keys=True), flush=True)


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


@contextmanager
def oracle(pg, folder):
    """Only SQL source/reference. Private directory and loopback SCRAM. Never a TITAN backend."""
    data = folder / "pg"
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        port = reservation.getsockname()[1]
    pw = secrets.token_hex(18)
    password = folder / "pgpw"
    password.write_text(pw + "\n")
    password.chmod(0o600)
    sp.run([pg / "initdb", "-D", data, "-A", "scram-sha-256", "--pwfile", password, "-U", "titan", "--locale=C", "-E", "UTF8"],
           check=True, stdout=sp.DEVNULL, timeout=40)
    with (folder / "postgres.log").open("wb") as logs:
        server = sp.Popen([pg / "postgres", "-D", data, "-h", "127.0.0.1", "-k", "", "-p", str(port)],
                          stdout=logs, stderr=logs)
        try:
            for _ in range(120):
                if server.poll() is not None:
                    raise RuntimeError((folder / "postgres.log").read_text()[-1200:])
                try:
                    db = psycopg.connect(host="127.0.0.1", port=port, password=pw, user="titan", dbname="postgres",
                                         autocommit=True, connect_timeout=3)
                except psycopg.OperationalError:
                    time.sleep(.05)
                    continue
                with db:
                    emit("reference", postgres=db.info.server_version, loopback_only=True)
                    yield db
                return
            raise TimeoutError("reference startup timeout")
        finally:
            server.terminate()
            try:
                server.wait(timeout=12)
            except sp.TimeoutExpired:
                server.kill()
                server.wait(timeout=5)


@contextmanager
def gateway(lab, folder):
    cert = folder / "ca.pem"
    key = folder / "test.key"
    sp.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
            "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1,DNS:localhost",
            "-keyout", key, "-out", cert], check=True, stderr=sp.PIPE, timeout=20)
    password = secrets.token_hex(18)
    server = sp.Popen([sys.executable, "-B", GATEWAY, "--titan-base", str(BASE),
                       "--cert", cert, "--key", key], stdout=sp.PIPE, text=True,
                      env={**lab.env, "TITAN_PG_PASSWORD": password})
    try:
        require(select.select([server.stdout], [], [], 10)[0], "no ready frame")
        hello = json.loads(server.stdout.readline())
        require(hello["ready"] and hello["listen"] == "127.0.0.1", "unexpected gateway")
        yield dict(host="127.0.0.1", port=hello["port"], dbname="titan", user="titan",
                   password=password, connect_timeout=6, sslmode="verify-full", sslrootcert=str(cert))
    finally:
        server.terminate()
        try:
            server.wait(timeout=8)
        except sp.TimeoutExpired:
            server.kill()
            server.wait(timeout=5)


def ambient():
    # The unmodified third-party clients receive no native TITAN credentials.
    return {k: v for k, v in os.environ.items() if not k.startswith(("TITAN_", "PG", "LAB_"))}


def db_conn(config):
    return psycopg.connect(**config, autocommit=True)


def psql(config, executable, statements, *, command=None):
    env = dict(ambient(), **{"PG" + k.upper(): str(v) for k, v in config.items()})
    env["PGDATABASE"] = env.pop("PGDBNAME")
    mode = ["-f", "-"] if command is None else ["-c", command]
    output = sp.run([executable, "-X", "-A", "-q", "-t", "-w", "-v", "ON_ERROR_STOP=1", *mode], env=env, input=statements, text=True, capture_output=True, timeout=20)
    if output.returncode != 0:
        raise RuntimeError(output.stderr[:360])
    return output.stdout.strip()


def probes(config, args):
    ps = args.psql
    emit("psql-version", version=sp.check_output([ps, "--version"], text=True).strip())
    result = psql(config, ps, """CREATE TABLE p4_smoke (id BIGINT PRIMARY KEY, label TEXT NOT NULL);
INSERT INTO p4_smoke VALUES (1,'sample');
BEGIN;
UPDATE p4_smoke SET label='rolled back' WHERE id=1;
ROLLBACK;
SELECT label FROM p4_smoke WHERE id=1;
""")
    require(result == "sample", f"unexpected psql response {result!r}")
    emit("psql", result=result)
    with db_conn(config) as db:
        emit("psycopg", version=psycopg.__version__, libpq=psycopg.pq.version(),
             server=db.info.parameter_status("server_version"), ssl=db.pgconn.ssl_in_use)
        db.execute("INSERT INTO p4_smoke VALUES (%s,%s),(%s,%s)", (2, LABEL, 3, "more"))
        for binary in [False, True]:
            for i, label in enumerate(["sample", LABEL, "more"], 1):
                row = db.execute("SELECT id,label FROM p4_smoke WHERE id=%s", (i,),
                                 binary=binary, prepare=True).fetchone()
                require(row == (i, label), f"incorrect prepared result: {row!r}")
        emit("prepared", text_and_binary=True)

    for mode, blocked in (("bad password", dict(password=secrets.token_hex(18))),
                          ("no TLS", dict(sslmode="disable"))):
        try:
            with db_conn({**config, **blocked}):
                raise AssertionError(f"accepted {mode}")
        except psycopg.OperationalError as exc:
            detail = str(exc).split("FATAL:")[-1].strip()
            require(("TLS" if mode == "no TLS" else "authentication") in detail,
                    f"unexpected refusal: {detail}")
            emit("auth-rejected", scenario=mode, reason=detail)
    raw = r"4" + "\t" + r"line\twith\\slash\nnext"
    psql(config, ps, "CREATE TABLE p4_copy (id BIGINT PRIMARY KEY, label TEXT NOT NULL);")
    psql(config, ps, raw + "\n", command="COPY p4_copy FROM STDIN")
    require(titan_client.Client().query("SELECT * FROM p4_copy")["rows"] ==
            [[4, "line\twith\\slash\nnext"]], "COPY to EOF did not reach native storage")
    copied = psql(config, ps, f"""CREATE TABLE p4_copy2 (id BIGINT PRIMARY KEY, label TEXT);
COPY p4_copy2 FROM STDIN;
{raw}
5\t\\N
\\.
COPY p4_copy2 TO STDOUT;
""")
    require(sorted(copied.splitlines()) == [raw, "5\t\\N"], "text COPY not round-tripped")
    require(titan_client.Client().query("SELECT * FROM p4_copy2 ORDER BY id")["rows"] ==
            [[4, "line\twith\\slash\nnext"], [5, None]], "COPY did not reach native storage")
    emit("text-copy", eof_rows=1, script_rows=2, verified="native quorum and psql")


def cancel_during_restart(lab, config):
    # The five child processes are ours, not a requester-supplied server.
    from concurrent.futures import ThreadPoolExecutor
    with db_conn(config) as db, ThreadPoolExecutor(max_workers=1) as pool:
        lab.action("kill", "-s", "SIGKILL")
        try:
            result = pool.submit(db.execute, "SELECT 1")
            time.sleep(.25)
            require(not result.done(), "read did not wait for quorum")
            db.cancel_safe(timeout=4)
            try:
                result.result(timeout=6)
            except psycopg.errors.QueryCanceled as exc:
                require(exc.sqlstate == "57014", "incorrect cancellation code")
                emit("libpq-cancel", state=exc.sqlstate, scenario="no voter running")
            else:
                raise AssertionError("read unexpectedly completed")
        finally:
            lab.action("up", "-d")
        wait_leader()
        require(db.execute("SELECT id FROM p4_smoke WHERE id=2").fetchone() == (2,),
                "session lost after cancellation")
        emit("same-session-read-after-cancel")


async def asyncprobe(config):
    import asyncpg
    tls = ssl.create_default_context(cafile=config["sslrootcert"])
    db = await asyncpg.connect(host=config["host"], port=config["port"], ssl=tls, timeout=6,
                               user=config["user"], password=config["password"], database=config["dbname"])
    try:
        stmt = await db.prepare("SELECT label FROM inventory WHERE id=$1")
        return await stmt.fetchval(1, timeout=6)
    finally:
        await db.close(timeout=5)


def sqla(config):
    import sqlalchemy
    from sqlalchemy.orm import Session
    engine = sqlalchemy.create_engine("postgresql+psycopg://", connect_args=config)
    try:
        with Session(engine) as session:
            return session.scalar(sqlalchemy.text("SELECT label FROM inventory WHERE id=:key"), {"key": 1})
    finally:
        engine.dispose()


def django_orm(config):
    import django
    from django.conf import settings
    from django.db import connections, models
    settings.configure(INSTALLED_APPS=[], DATABASES={"default": {
        "ENGINE": "django.db.backends.postgresql", "NAME": config["dbname"],
        "USER": config["user"], "HOST": config["host"], "PORT": config["port"],
        "PASSWORD": config["password"], "OPTIONS": {k: config[k] for k in (
            "sslrootcert", "sslmode", "connect_timeout")}
    }})
    django.setup()

    class Inventory(models.Model):
        id = models.BigIntegerField(primary_key=True)
        label = models.TextField()

        class Meta:
            app_label = "lab"
            db_table = "inventory"
            managed = False

    try:
        return Inventory.objects.get(pk=1).label
    finally:
        connections.close_all()


def clients(config, args):
    from importlib.metadata import version
    dsn = ("postgresql://titan:" + config["password"] + "@127.0.0.1:" + str(config["port"])
           + "/titan?sslmode=verify-full&sslrootcert=" + quote(config["sslrootcert"], safe=""))
    env = {**ambient(), "LAB_PORT": str(config["port"]), "LAB_PW": config["password"],
           "LAB_CERT": config["sslrootcert"], "LAB_DSN": dsn}
    def external(*command):
        result = sp.run(command, env=env, capture_output=True, text=True, timeout=20)
        if result.returncode:
            raise RuntimeError(result.stderr[:750])
        return result.stdout.strip()

    emit("client-versions", python={n: version(n) for n in ["asyncpg", "django", "SQLAlchemy"]},
         node=external("node", "--version"),
         pg=external("node", "-p", "require('pg/package.json').version"),
         prisma=external("node", "-p", "require('@prisma/client/package.json').version"),
         jdbc_sha256=sha(args.jdbc), rust_lock_sha256=sha(HERE / "phase4_pgclients_rs/Cargo.lock"))

    tests = {
        "asyncpg": lambda: asyncio.run(asyncprobe(config)),
        "node-postgres": lambda: external("node", HERE / "phase4_pgclients.cjs", "pg"),
        "JDBC": lambda: external("java", "-Duser.timezone=UTC", "-cp", args.jdbc, HERE / "phase4_pgclients.java"),
        "Prisma raw": lambda: external("node", HERE / "phase4_pgclients.cjs", "prisma-raw"),
        "Prisma": lambda: external("node", HERE / "phase4_pgclients.cjs", "prisma"),
        "SQLAlchemy": lambda: sqla(config),
        "Django": lambda: django_orm(config),
        "SQLx": lambda: external(args.rust, "sqlx"),
        "Diesel": lambda: external(args.rust, "diesel"),
    }
    outcomes = {}
    for driver, run in tests.items():
        try:
            label = run()
        except Exception as exc:
            detail = str(exc).replace(config["password"], "<redacted>").replace(str(HERE), "<tests>")
            emit("driver", name=driver, outcome="failed", error=" ".join(detail.split())[:420])
            outcomes[driver] = False
        else:
            require(label == LABEL, driver + " silently returned wrong result")
            emit("driver", name=driver, outcome="read exact row", label=label)
            outcomes[driver] = True
    return outcomes


def transfer_test(config, args, folder):
    class Interrupt(Exception):
        pass
    checkpoint = []

    def report(status, t):
        emit(status, table=t.name, rows=len(t.rows), checksum=t.checksum)
        checkpoint.append(t.name)

    def cut(status, t):
        report(status, t)
        if len(checkpoint) == 2:
            raise Interrupt

    with oracle(args.pg_bin.resolve(), folder) as source:
        apps.populate(source)
        source.execute("CREATE TABLE out_of_scope (id BIGINT PRIMARY KEY, n NUMERIC)")
        try:
            capture(source, ["out_of_scope"])
        except ValueError as exc:
            require("unsupported type" in str(exc), "unexpected introspection failure")
            emit("unsupported", reason=str(exc))
        else:
            raise AssertionError("unsupported schema silently accepted")
        source.execute("CREATE TABLE indexed_extra (id BIGINT PRIMARY KEY, label TEXT)")
        source.execute("CREATE INDEX extra_secondary ON indexed_extra(label)")
        try:
            capture(source, ["indexed_extra"])
        except ValueError as exc:
            require("unsupported secondary" in str(exc), "unexpected index error")
            emit("unsupported", reason=str(exc))
        else:
            raise AssertionError("secondary index silently dropped")
        tables = capture(source, apps.SCHEMA)
        emit("snapshot", ddl=[t.ddl for t in tables], rows=sum(len(t.rows) for t in tables))
        try:
            with db_conn(config) as dest:
                import_snapshot(dest, tables, cut)
        except Interrupt:
            emit("interrupted", completed=checkpoint.copy())
        else:
            raise AssertionError("requested interruption did not happen")
        with db_conn(config) as dest:
            import_snapshot(dest, capture(source, apps.SCHEMA), report, resume=True)
            with source.transaction():
                source.execute("INSERT INTO events VALUES (210,'invoice-210','new','queued')")
                source.execute("UPDATE inventory SET qty=qty+5 WHERE id=1")
                source.execute("DELETE FROM events WHERE id=64")
            current = capture(source, apps.SCHEMA)
            try:
                import_snapshot(dest, current, report, resume=True)
            except ValueError as exc:
                require("snapshot changed" in str(exc), "unexpected resume error")
                emit("stale-resume-refused", reason=str(exc))
            else:
                raise AssertionError("changed snapshot accepted for resume")
            # Deliberately change a non-key destination value and prove no source
            # delta can be applied until the original table is restored.
            dest.execute("UPDATE inventory SET qty=qty+1 WHERE id=2")
            # Trace only this *post-authentication* operation. Retain no tokens,
            # values from other connections, host paths or complete trace dumps.
            with tempfile.TemporaryFile() as trace:
                dest.pgconn.trace(trace.fileno())
                try:
                    reconcile(dest, current)
                except ValueError as exc:
                    require("destination changed" in str(exc), "unexpected drift error")
                    emit("destination-drift-refused", reason=str(exc))
                else:
                    raise AssertionError("destination divergence went unnoticed")
                finally:
                    dest.pgconn.untrace()
                trace.seek(0)
                records = trace.read().decode("utf-8", errors="replace").splitlines()
            relevant = [line.split("\t", 1)[-1] for line in records if
                        any(tag in line for tag in ("ROLLBACK", "DEALLOCATE", "ErrorResponse"))]
            emit("rollback-trace", protocol=relevant, status=dest.info.transaction_status.name)
            require(any("CommandComplete" in line and "ROLLBACK" in line for line in records),
                    "no successful rollback response")
            require(dest.info.transaction_status == psycopg.pq.TransactionStatus.IDLE, "transaction still open")
            with db_conn(config) as fresh:
                before = next(t for t in tables if t.name == "inventory")
                qty = fresh.execute("SELECT qty FROM inventory WHERE id=2").fetchone()[0]
                require(qty == before.rows[1][-1] + 1, "incorrect state following drift rejection")
                fresh.execute("UPDATE inventory SET qty=qty-1 WHERE id=2")
                emit("independent-rollback-read", verified=validate(fresh, tables))

            validate(dest, tables)
            counts = reconcile(dest, current)
            require(counts == {"inserts": 1, "updates": 1, "deletes": 1}, "wrong delta counts")
            repeats = sum(reconcile(dest, current).values())
            require(repeats == 0, "rescan not idempotent")
            emit("rescan", **counts, repeated_row_changes=repeats, validation=validate(dest, current))

        expected = apps.suite(source)
        final = capture(source, apps.SCHEMA)
        emit("application-suite", backend="postgres", result=expected,
             checksum=digest({t.name: t.rows for t in final}))

    # No PostgreSQL server running during the TITAN application/driver tests.
    emit("reference-stopped")
    with db_conn(config) as dest:
        actual = apps.suite(dest)
        require(expected == actual, "different application outcomes")
        checksums = validate(dest, final)
        emit("application-suite", backend="titan", result=actual, verified=checksums,
             checksum=digest({t.name: dest.execute(t.select).fetchall() for t in final}))
    return final


def native_check(tables, phase):
    native = titan_client.Client()
    states = {}
    for table in tables:
        rows = native.query(table.select)["rows"]
        require(digest(rows) == table.checksum, f"native read disagrees for {table.name}")
        states[table.name] = rows
    wait_converged()
    voters = [native.status(i) for i in range(1, 6)]
    require(len({s["engine"]["data_sha256"] for s in voters}) == 1, "voter states disagree")
    emit("independent-native-read", phase=phase, checksum=digest(states),
         commit_indexes=[s["commit_index"] for s in voters],
         engine_hashes=[s["engine"]["data_sha256"] for s in voters])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--pg-bin", type=Path, required=True)
    parser.add_argument("--psql", type=Path, required=True)
    parser.add_argument("--jdbc", type=Path, required=True)
    parser.add_argument("--rust", type=Path, required=True)
    parser.add_argument("--strict", action="store_true", help="fail if any driver/ORM probe fails")
    args = parser.parse_args()
    for k in list(os.environ):
        if k.startswith(("TITAN_", "PG", "LAB_")):
            del os.environ[k]
    emit("inputs", titan=sha(args.binary), gateway=sha(GATEWAY), psql=sha(args.psql),
         tests={p.name: sha(p) for p in sorted(HERE.glob("phase4_pgclients*")) if p.is_file()})
    with tempfile.TemporaryDirectory(prefix="p4pg-") as root:
        folder = Path(root)
        lab = phase2_native.Native(args.binary, folder)
        with phase2_native.local_scope(lab), gateway(lab, folder) as config:
            emit("cluster", voters=len(lab.children), leader=wait_leader())
            probes(config, args)
            final = transfer_test(config, args, folder)
            outcomes = clients(config, args)
            native_check(final, "after clients")
            cancel_during_restart(lab, config)
            native_check(final, "five-voter restart")
            with db_conn(config) as dest:
                validate(dest, final)
            emit("summary", driver_observations=outcomes, migrated_tables_verified=len(final))
            required = {"asyncpg", "node-postgres", "SQLx", "JDBC", "Diesel", "Prisma raw"}
            failures = [d for d, passed in outcomes.items() if not passed and (args.strict or d in required)]
            require(not failures, "failed client checks: " + ", ".join(failures))


if __name__ == "__main__":
    main()
