"""Small offline PostgreSQL -> TITAN import for the private compatibility lab.

Copy only explicit public tables accepted by inspect_table. No implicit DDL
fallback. Keep readers off the destination until validation. Never use live
credentials in this suite. Caller supplies its own two psycopg connections.
"""
from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass

from psycopg import sql

JOURNAL = "p4_transfer_manifest"


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def digest(value):
    canonical = json.dumps(value, separators=(",", ":"), ensure_ascii=False, sort_keys=True)
    return hashlib.sha256(canonical.encode()).hexdigest()


def ident(name):
    require(re.fullmatch(r"[a-z][a-z0-9_]{0,62}", name), f"unsupported identifier {name!r}")
    return name


@dataclass(frozen=True)
class Table:
    name: str
    columns: tuple
    pk: str
    parents: frozenset
    ddl: str
    rows: tuple

    @property
    def select(self):
        return f"SELECT {','.join(self.columns)} FROM {self.name} ORDER BY {self.pk}"

    @property
    def checksum(self):
        return digest(self.rows)


def inspect_table(source, name):
    """Read a locked PG 15/16/17 relation; reject lossy mappings before destination DDL."""
    require(name != JOURNAL, "reserved transfer table")
    relation = source.execute(
        """SELECT c.oid, c.relkind='r' AND c.relpersistence='p' AND NOT c.relispartition
                  AND NOT c.relrowsecurity AND NOT c.relhasrules
                  AND NOT EXISTS (SELECT FROM pg_trigger t WHERE t.tgrelid=c.oid AND NOT t.tgisinternal)
                  AND NOT EXISTS (SELECT FROM pg_inherits i WHERE c.oid IN (i.inhparent,i.inhrelid))
           FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
           WHERE c.relname=%s AND n.nspname='public'""", (name,)
    ).fetchone()
    require(relation and relation[1], f"{name}: not a plain public table")
    oid = relation[0]
    cols = source.execute(
        """SELECT attnum,attname,atttypid,attnotnull,
           atthasdef OR attidentity<>'' OR attgenerated<>'' OR attcollation NOT IN
           (0, (SELECT oid FROM pg_collation WHERE collname='default' AND collnamespace=11))
           FROM pg_attribute WHERE attrelid=%s AND attnum>0 AND NOT attisdropped ORDER BY attnum""",
        (oid,)
    ).fetchall()
    specs = {}
    names = {}
    types = {20: "BIGINT", 25: "TEXT"}
    for i, col, ty, nn, reject in cols:
        require(not reject and ty in types, f"{name}.{col}: unsupported type, default or collation")
        names[i] = ident(col)
        specs[i] = [col, types[ty]] + (["NOT NULL"] if nn else [])
    checks = source.execute(
        """SELECT c.contype,c.conkey,c.conindid,c.condeferrable OR NOT c.convalidated,
               n.nspname,r.relname,a.attname,
               c.confupdtype='a' AND c.confdeltype='a' AND c.confmatchtype='s'
           FROM pg_constraint c
           LEFT JOIN pg_class r ON r.oid=c.confrelid
           LEFT JOIN pg_namespace n ON n.oid=r.relnamespace
           LEFT JOIN pg_attribute a ON a.attrelid=c.confrelid AND a.attnum=c.confkey[1]
           WHERE c.conrelid=%s ORDER BY c.contype,c.conname""", (oid,)
    ).fetchall()
    parents, indexes, seen_fks = set(), set(), set()
    pk = None
    for kind, keys, idx, reject, ns, parent, target, simple_fk in checks:
        require(not reject and keys and len(keys) == 1, f"{name}: unsupported constraint")
        col = keys[0]
        if kind in ("p", "u"):
            indexes.add(idx)
            if kind == "p":
                require(specs[col][1] == "BIGINT", "only BIGINT primary keys are supported")
                pk = names[col]
            specs[col].append("PRIMARY KEY" if kind == "p" else "UNIQUE")
        elif kind == "f":
            require(simple_fk and ns == "public" and col not in seen_fks, f"{name}: unsupported FK")
            seen_fks.add(col)
            parents.add(ident(parent))
            specs[col].append(f"REFERENCES {parent}({ident(target)})")
        else:
            raise ValueError(f"{name}: unsupported constraint {kind}")
    require(pk is not None, f"{name}: no primary key")
    actual = source.execute(
        """SELECT i.indexrelid,i.indisvalid AND i.indisready AND i.indisunique AND
             NOT i.indnullsnotdistinct AND i.indnatts=1 AND i.indnkeyatts=1 AND
             i.indoption[0]=0 AND i.indpred IS NULL AND i.indexprs IS NULL AND am.amname='btree'
             AND oc.opcdefault
           FROM pg_index i JOIN pg_class ic ON ic.oid=i.indexrelid
           JOIN pg_am am ON ic.relam=am.oid JOIN pg_opclass oc ON oc.oid=i.indclass[0]
           WHERE i.indrelid=%s""", (oid,)
    ).fetchall()
    require(all(good for _, good in actual) and {i for i, _ in actual} == indexes,
            f"{name}: unsupported secondary or nonstandard index")
    ddl = f"CREATE TABLE {name} (" + ", ".join(" ".join(v) for v in specs.values()) + ")"
    query = sql.SQL("SELECT * FROM ONLY public.{} ORDER BY {}").format(
        sql.Identifier(name), sql.Identifier(pk))
    return Table(name, tuple(names.values()), pk, frozenset(parents), ddl,
                 tuple(source.execute(query).fetchall()))


def capture(source, names):
    """Materialize one consistent read-only snapshot. Memory scales with source size."""
    require(source.autocommit and source.info.transaction_status == 0, "source must be idle")
    names = sorted(set(map(ident, names)))
    require(names, "no tables selected")
    with source.transaction():
        source.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        source.execute("SET LOCAL search_path=pg_catalog")
        source.execute("SET LOCAL lock_timeout='3s'")
        for name in names:
            source.execute(sql.SQL("LOCK TABLE ONLY public.{} IN ACCESS SHARE MODE").format(
                sql.Identifier(name)))
        pending = {name: inspect_table(source, name) for name in names}
    ordered = {}
    while pending:
        for name, table in list(pending.items()):
            if table.parents <= ordered.keys():
                ordered[name] = pending.pop(name)
                break
        else:
            raise ValueError("unselected or cyclic foreign key")
    return list(ordered.values())


def batch_insert(target, table, rows):
    items = "(" + ",".join(["%s"] * len(table.columns)) + ")"
    for start in range(0, len(rows), 16):
        batch = rows[start:start + 16]
        target.execute(f"INSERT INTO {table.name} VALUES " + ",".join([items] * len(batch)),
                       [value for row in batch for value in row])


def validate(target, tables):
    checksums = {}
    for t in tables:
        rows = tuple(target.execute(t.select).fetchall())
        require(rows == t.rows and digest(rows) == t.checksum, f"{t.name}: destination mismatch")
        checksums[t.name] = t.checksum
    return checksums


def import_snapshot(target, tables, report, *, resume=False):
    """Commit a table and its progress atomically. Resume only an identical capture."""
    require(target.autocommit and target.info.transaction_status == 0, "target must be idle")
    version = digest([(t.ddl, t.checksum) for t in tables])
    if not resume:
        with target.transaction():
            target.execute(f"CREATE TABLE {JOURNAL} (item TEXT PRIMARY KEY, checksum TEXT NOT NULL)")
            target.execute(f"INSERT INTO {JOURNAL} VALUES ('@snapshot',%s)", (version,))
    manifest = dict(target.execute(f"SELECT item,checksum FROM {JOURNAL}").fetchall())
    require(manifest.pop("@snapshot", None) == version, "snapshot changed; use a fresh destination")
    require(manifest.keys() <= {t.name for t in tables}, "unexpected manifest rows")
    for t in tables:
        if t.name in manifest:
            require(manifest[t.name] == t.checksum, "progress digest mismatch")
            validate(target, [t])
            report("verified_resume", t)
            continue
        with target.transaction():
            target.execute(t.ddl)
            batch_insert(target, t, t.rows)
            validate(target, [t])
            target.execute(f"INSERT INTO {JOURNAL} VALUES (%s,%s)", (t.name, t.checksum))
        report("copied", t)
    return validate(target, tables)


def reconcile(target, tables):
    """Rescan and apply changed keys only, never logical decoding or continuous CDC."""
    counts = dict(inserts=0, updates=0, deletes=0)
    with target.transaction():
        manifest = dict(target.execute(f"SELECT item,checksum FROM {JOURNAL}").fetchall())
        previous = manifest.pop("@snapshot")
        require(manifest.keys() == {t.name for t in tables}, "initial transfer incomplete")
        require(previous == digest([(t.ddl, manifest[t.name]) for t in tables]), "schema drift")
        before, after = {}, {}
        for t in tables:
            old = target.execute(t.select).fetchall()
            require(digest(old) == manifest[t.name], "destination changed independently")
            key = t.columns.index(t.pk)
            before[t.name] = {r[key]: r for r in old}
            after[t.name] = {r[key]: r for r in t.rows}
        for t in reversed(tables):
            for pk in sorted(before[t.name].keys() - after[t.name].keys()):
                target.execute(f"DELETE FROM {t.name} WHERE {t.pk}=%s", (pk,))
                counts["deletes"] += 1
        for t in tables:
            old, new = before[t.name], after[t.name]
            additions = [new[pk] for pk in sorted(new.keys() - old.keys())]
            batch_insert(target, t, additions)
            counts["inserts"] += len(additions)
            indexes = [i for i, name in enumerate(t.columns) if name != t.pk]
            changes = ",".join(f"{t.columns[i]}=%s" for i in indexes)
            for pk in sorted(new.keys() & old.keys()):
                if new[pk] != old[pk]:
                    target.execute(f"UPDATE {t.name} SET {changes} WHERE {t.pk}=%s",
                                   [new[pk][i] for i in indexes] + [pk])
                    counts["updates"] += 1
            if manifest[t.name] != t.checksum:
                target.execute(f"UPDATE {JOURNAL} SET checksum=%s WHERE item=%s",
                               (t.checksum, t.name))
        validate(target, tables)
        version = digest([(t.ddl, t.checksum) for t in tables])
        if version != previous:
            target.execute(f"UPDATE {JOURNAL} SET checksum=%s WHERE item='@snapshot'", (version,))
    return counts
