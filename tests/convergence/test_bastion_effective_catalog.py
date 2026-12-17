"""Pure controls for pinned migration replay and its catalog evidence boundary."""
import copy
import json
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0,str(Path(__file__).resolve().parents[2]/"tools"/"convergence"))
import bastion_effective_catalog as b


class TestEffectiveCatalog(unittest.TestCase):
    def test_exact_reviewed_lock_orders_schema_and_four_data_transitions(self):
        lock=json.loads(b.LOCK.read_bytes())
        self.assertEqual(lock["commit"],b.SOURCE)
        self.assertEqual(lock["tree"],b.TREE)
        self.assertEqual(len(lock["migrations"]),24)
        self.assertEqual(sum(len(x["statement_order"]) for x in lock["migrations"]),148)
        self.assertEqual({x["name"]:[k for k in x["statement_order"] if k.startswith(("update_","delete_"))]
                          for x in lock["migrations"] if any(k.startswith(("update_","delete_")) for k in x["statement_order"])},
                         b.EXPECTED_DML)

    def test_sql_body_quote_and_nested_comment_do_not_split_statements(self):
        sql="""-- preceding stray ;
        /* nested /* ; ; */ end */ CREATE OR REPLACE FUNCTION deny_mutation() RETURNS trigger AS $$
        BEGIN RAISE EXCEPTION 'a; b'; END; $$ LANGUAGE plpgsql;
        CREATE TABLE fixture(id text DEFAULT 'a''b; c');
        """
        self.assertEqual([b.classify(x) for x in b.statements(sql)],
                         ["append_only_function","table"])

    def test_unknown_external_or_privileged_statement_kind_refuses(self):
        for sql in ["CREATE EXTENSION dblink;","TRUNCATE users;","GRANT ALL ON users TO PUBLIC;",
                    "COPY users FROM '/fixture/missing';","SET role=unknown;","BEGIN;",
                    "CREATE FUNCTION unrelated() RETURNS int LANGUAGE sql AS $$ SELECT 1; $$;"]:
            with self.subTest(sql=sql),self.assertRaises(b.Refused):
                for stmt in b.statements(sql): b.classify(stmt)

    def test_incomplete_or_ambiguous_sql_refuses(self):
        for sql in ["CREATE TABLE x(id text)","CREATE TABLE x(a text DEFAULT 'bad",
                    "CREATE FUNCTION x() RETURNS int AS $odd$ unfinished;",
                    "/* incomplete", "\\connect other", "CREATE TABLE x(v text DEFAULT 'a\\b');"]:
            with self.subTest(sql=sql),self.assertRaises(b.Refused):
                b.statements(sql)

    def test_blob_drift_stops_before_classifier(self):
        e=dict(sha256=b.data_sha(b"CREATE TABLE x(id bigint);"),git_blob="f"*40,
               statement_order=["table"])
        with patch.object(b,"classify",side_effect=AssertionError("classifier should not run")):
            with self.assertRaisesRegex(b.Refused,"blob changed"):
                b.audit_blob("0001_fixture.sql","f"*40,b"CREATE TABLE x(id text);",e)
            with self.assertRaisesRegex(b.Refused,"blob changed"):
                b.audit_blob("0001_fixture.sql","e"*40,b"CREATE TABLE x(id bigint);",e)

    def test_no_unknown_dml_even_if_rehashed(self):
        blob=b"UPDATE users SET is_platform_admin=false;"
        e=dict(sha256=b.data_sha(blob),git_blob="f"*40,statement_order=["update_users"])
        with self.assertRaisesRegex(b.Refused,"unexpected data-transition"):
            b.audit_blob("0024_fixture.sql","f"*40,blob,e)

    def test_transaction_applies_exact_raw_blob_then_ledger(self):
        n="0001_fixture.sql"; blob=b"CREATE TABLE x(id bigint);\r\n"
        progress=[];started=[];queries=[]
        def execute(d,c,q,phase,**opts):
            queries.append(q)
            return subprocess.CompletedProcess([],0,b"BEGIN\nSET\nSET\nCREATE TABLE\nINSERT 0 1\nCOMMIT\n",b"")
        with patch.object(b,"pg",side_effect=execute),patch.object(b,"ledger",side_effect=[[],[n]]):
            self.assertEqual(b.apply("d","c",[(n,blob)],progress,started),0)
        self.assertEqual(started,[n])
        self.assertIn(b"BEGIN;\nSET LOCAL search_path TO public;\n",queries[1])
        self.assertIn(blob+b"\nINSERT INTO public.schema_migrations(name)",queries[1])
        self.assertTrue(queries[1].endswith(b"COMMIT;\n"))
        self.assertEqual(progress,[dict(migration=n,ledger_count=1,empty_data_transition_tags=[])])

    def test_sql_failure_stops_and_records_safe_progress_only(self):
        ordered=[("0001_fixture.sql",b"one;"),("0002_fixture.sql",b"two;")]
        err=b.Refused("SQL rehearsal stopped",sqlstates=["42601"])
        progress=[];started=[]
        with patch.object(b,"pg",side_effect=[None,err]) as pg,patch.object(b,"ledger",side_effect=[[],[]]):
            with self.assertRaisesRegex(b.Refused,"SQL rehearsal stopped") as ctx:
                b.apply("d","c",ordered,progress,started)
        self.assertEqual(started,["0001_fixture.sql"])
        self.assertEqual(progress,[])
        self.assertFalse(ctx.exception.details["failed_file_recorded"])
        self.assertEqual(ctx.exception.details["sqlstates"],["42601"])
        self.assertEqual(pg.call_count,2)

    def test_drifted_ledger_never_runs_any_migration(self):
        with patch.object(b,"pg") as pg,patch.object(b,"ledger",return_value=["0002_fixture.sql"]):
            with self.assertRaisesRegex(b.Refused,"ordered prefix"):
                b.apply("d","c",[("0001_fixture.sql",b""),("0002_fixture.sql",b"")],[],[])
        self.assertEqual(pg.call_count,1)  # Only CREATE TABLE IF NOT EXISTS metadata preparation.

    def test_second_pass_skips_all_migrations(self):
        n="0001_fixture.sql"
        with patch.object(b,"pg") as pg,patch.object(b,"ledger",return_value=[n]):
            self.assertEqual(b.apply("d","c",[(n,b"")],[],[]),1)
        self.assertEqual(pg.call_count,1)

    def test_sql_failure_does_not_export_psql_literal_detail(self):
        p=subprocess.CompletedProcess([],3,b"",b"ERROR:  22012\nDETAIL: hidden test literal\n")
        with patch.object(b,"run",return_value=p):
            with self.assertRaises(b.Refused) as ctx:
                b.pg("d","c",b"SELECT 1/0;","failed")
        self.assertEqual(ctx.exception.details["sqlstates"],["22012"])
        self.assertNotIn("hidden",repr(ctx.exception.details))

    def test_catalog_profile_drifts_fail(self):
        cat=dict(catalog_version=1,schema="public",
                 profile=dict(server_version_num=b.SERVER,encoding="UTF8",datcollate="C",datctype="C"),
                 policies=0,relations=[dict(kind=k,persistence="p",partition=False) for k in "Sir"],
                 tables=[dict(rls=False,force_rls=False,partition=False)],constraints=[])
        for category in ("pg_major","locale","rls","extra_view","partition"):
            o=copy.deepcopy(cat)
            if category=="pg_major":o["profile"]["server_version_num"]=170000
            if category=="locale":o["profile"]["datcollate"]="C.UTF-8"
            if category=="rls":o["tables"][0]["rls"]=True
            if category=="partition":o["relations"][0]["partition"]=True
            if category=="extra_view":o["relations"].append(dict(kind="v",persistence="p",partition=False))
            with patch.object(b,"lookup",return_value=[json.dumps(o),""]):
                with self.assertRaises(b.Refused):b.inspect_catalog("d","c")


if __name__=="__main__":
    unittest.main()
