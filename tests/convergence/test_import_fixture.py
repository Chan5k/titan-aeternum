"""Fail-closed unit tests; the separate CLI drives the two real databases."""
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import patch

sys.path.insert(0,str(Path(__file__).resolve().parents[2]/"tools"/"convergence"))
from import_fixture import (Blocked, COLS, IMAGE_ID, INSERT, LIMIT, MAX, MIN, READ, TABLE, Uncertain,
                            corpus, manifest_for, mutation, pinned_source, source_manifest, typed_rows, verify)


def catalog():
    return {"encoding":"UTF8","collation":"C",
            "relations":[[TABLE,"r","p"],[TABLE+"_pkey","i","p"]],
            "columns":[{"name":"id","pg_type":"bigint","nullable":False,"default":None},
                       {"name":"label","pg_type":"text","nullable":False,"default":None}],
            "columns_plain":True,"ordinary_table":True,"plain_key_index":True,
            "constraints":[["p",False,False,True,[1]]],"inherits":False}


def quorum(rows, index=9):
    return {"ok":True,"read_path":"quorum","index":index,"result":{"columns":COLS,"rows":rows}}


class TestImport(unittest.TestCase):
    def test_pinned_source_launches_immutable_image_id_not_tag(self):
        def reply(stdout=b""):
            return SimpleNamespace(stdout=stdout,returncode=0)
        with patch("import_fixture.run",return_value=reply(IMAGE_ID.encode())) as inspect, \
                patch("snapshot_pg_fixture.run",side_effect=[reply(),reply(),reply(b"fixture-run"),reply()]) as docker:
            with pinned_source("docker","fixture-source","fixture-run") as name:
                self.assertEqual(name,"fixture-source")
            inspect.assert_called_once_with(["docker","image","inspect","--format","{{.Id}}",IMAGE_ID])
            command=docker.call_args_list[0].args[0]
            self.assertEqual(command[:3],["docker","run","-d"])
            self.assertEqual(command[-4:],[IMAGE_ID,"postgres","-c","listen_addresses="])
            self.assertIn("--pull",command)
            self.assertEqual(command[command.index("--pull")+1],"never")
            self.assertNotIn("postgres:16-alpine",command)

    def test_source_refuses_image_mismatch_before_container(self):
        result=SimpleNamespace(stdout=("sha256:"+"0"*64).encode())
        with patch("import_fixture.run",return_value=result), patch("import_fixture.cluster") as create:
            with self.assertRaisesRegex(RuntimeError,"does not match the recorded pin"):
                pinned_source("docker","fixture-source","fixture-run")
            create.assert_not_called()

    def test_exact_fixture_gate(self):
        manifest=source_manifest(catalog())
        self.assertEqual(manifest["tables"][0]["primary_key"],["id"])
        self.assertIs(manifest["inventory_complete"],True)

    def test_refuses_unqualified_catalog_properties(self):
        for k,v in [("collation","C.UTF-8"),("encoding","LATIN1"),("columns_plain",False),
                    ("ordinary_table",False),("plain_key_index",False),("inherits",True),
                    ("constraints",[["p",True,False,True,[1]]]),("relations",[[TABLE,"r","u"]])]:
            with self.subTest(k=k), self.assertRaises(Blocked):
                source_manifest(dict(catalog(),**{k:v}))

    def test_refuses_defaults_and_extra_column_despite_compatible_types(self):
        c=catalog(); c["columns"][1]["default"]="'safe-looking'::text"
        with self.assertRaises(Blocked):source_manifest(c)
        c=catalog(); c["columns"].append({"name":"extra","pg_type":"text","nullable":True,"default":None})
        with self.assertRaises(Blocked):source_manifest(c)

    def test_seed_exact_integers_and_unicode(self):
        rows=corpus(61729)
        self.assertEqual(len(rows),LIMIT)
        self.assertEqual(rows[0],[MIN,""])
        self.assertEqual(rows[-1][0],MAX)
        self.assertIn([(1<<53)+1,"precomposed \u00e9"],rows)
        self.assertEqual(rows,typed_rows([[str(k),v] for k,v in rows],postgres=True))

    def test_refuses_lossy_values_missing_order_or_duplicate(self):
        for raw,pg in [([["-0","a"]],True), ([[str(MAX+1),"a"]],True),
                       ([[1,"a"]],True), ([[True,"a"]],False), ([[1.0,"a"]],False),
                       ([[1,None]],False), ([[1,"x\x00"]],False),
                       ([[2,"a"],[1,"b"]],False), ([[1,"a"],[1,"b"]],False),
                       ([[1,"é"*1025]],False), ([],False)]:
            with self.subTest(raw=repr(raw)[:60]), self.assertRaises(Blocked):
                typed_rows(raw,postgres=pg)

    def test_exact_mutation_ack(self):
        reqs=[]
        def send(req):
            reqs.append(req)
            return {"ok":True,"index":4,"result":{"affected":1}}
        self.assertEqual(mutation(send,3,INSERT,[MAX,"a'?"],1),4)
        self.assertEqual(reqs,[{"type":"sql","sql":INSERT,"params":[MAX,"a'?"]}])

    def test_lost_reply_has_no_retry(self):
        reqs=[]
        def lost(req):
            reqs.append(req)
            raise OSError("the response fixture dropped the connection")
        with self.assertRaises(Uncertain): mutation(lost,3,INSERT,[2,"ok"],1)
        self.assertEqual(len(reqs),1)

    def test_reject_stale_wrong_affected_or_lossy_ack(self):
        for result in [{"ok":False},{"ok":True,"index":3,"result":{"affected":1}},
                       {"ok":True,"index":4,"result":{"affected":0}},
                       {"ok":True,"index":4,"result":{"affected":True}}]:
            with self.assertRaises(Uncertain): mutation(lambda _:result,3,INSERT,[2,"ok"],1)

    def test_complete_ordered_quorum_read(self):
        rows=corpus(42)
        def send(req):
            self.assertEqual(req,{"type":"query","sql":READ,"params":[]})
            return quorum(rows)
        self.assertEqual(verify(send,rows,9),(9,rows))
        for bad in [dict(quorum(rows),read_path="local"), quorum(rows,8), quorum(rows[:-1]),
                    quorum(rows[1:]+rows[:1]), quorum([[k,v+" "] for k,v in rows])]:
            with self.assertRaises(RuntimeError): verify(lambda _:bad,rows,9)

    def test_manifest_distinguishes_unicode_without_normalization(self):
        schema=source_manifest(catalog())
        a=manifest_for(schema,[[0,"e\u0301"]])
        self.assertNotEqual(a,manifest_for(schema,[[0,"\u00e9"]]))
        self.assertNotEqual(a,manifest_for(schema,[[0,""]]))


if __name__=="__main__":
    unittest.main()
