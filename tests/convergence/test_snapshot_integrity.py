"""Independent generated values for exact transport and rejection behavior."""
import copy
from pathlib import Path
import sys
import unittest
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[2]/"tools"/"convergence"))
from snapshot_integrity import (
    IntegrityError, InvalidManifestError, ManifestMismatchError, digest_table, encode, reconcile,
)
from snapshot_pg_fixture import require_pg16


def schema(pg_type="text"):
    t={"schema":"public","name":"items","primary_key":["id"],"constraints":[],"columns":[
       {"name":"id","pg_type":"uuid","nullable":False},{"name":"v","pg_type":pg_type,"nullable":True}]}
    s={"version":1,"inventory_complete":True,"source_profile":{"encoding":"UTF8","collation":"C"},
       "tables":[t],"required_features":[]}
    return s,t


ID="ffffffff-ffff-4fff-8fff-ffffffffffff"
ID2="00000000-0000-4000-8000-000000000001"


class TestSnapshot(unittest.TestCase):
    def test_exact_precision_scale_and_signed_64(self):
        for value in ["9007199254740993251.000000000000000000004","1.00","0.00000"]:
            self.assertEqual(encode({"name":"n","pg_type":"numeric"},value),["numeric",value])
        self.assertEqual(encode({"name":"k","pg_type":"bigint"},"9223372036854775807")[1],"9223372036854775807")
    def test_utc_instant_not_walltime(self):
        s,t=schema("timestamptz")
        a=digest_table(s,t,[[ID,"2024-01-02T03:04:05.123456+02:00"]])
        self.assertEqual(a,digest_table(s,t,[[ID,"2024-01-02 01:04:05.123456Z"]]))
        for typ,v in [("timestamptz","2024-01-02T03:04:05"),("timestamp","2024-01-02T03:04:05Z"),("timestamp","2024-01-02T03:04:05.1234567"),("date","infinity")]:
            with self.assertRaises((ValueError,TypeError)): encode({"name":"t","pg_type":typ},v)
    def test_null_empty_unicode_distinct(self):
        s,t=schema()
        ds=[digest_table(s,t,[[ID,v]])["rows_sha256"] for v in [None,"","null","é","e\u0301"]]
        self.assertEqual(len(set(ds)),5)
    def test_jsonb_exact_types(self):
        c={"name":"r","pg_type":"jsonb"}
        self.assertEqual(encode(c,'{"b":[null,true],"a":9007199254740993}'),encode(c,'{"a":9007199254740993,"b":[null,true]}'))
        self.assertNotEqual(encode(c,"true"),encode(c,"1"))
        self.assertNotEqual(encode(c,"null"),encode(dict(c,nullable=True),None))
        for value in ['{"a":1,"a":2}','[NaN]', {'x':1}]:
            with self.assertRaises(ValueError):encode(c,value)
    def test_array_keeps_bounds_and_null(self):
        c={"name":"tags","pg_type":"text[]"}
        a=encode(c,{"dims":[[0,2]],"elements":[None,"","NULL"]})
        b=encode(c,{"dims":[[1,3]],"elements":[None,"","NULL"]})
        self.assertNotEqual(a,b)
        with self.assertRaises(ValueError): encode(c,{"dims":[[1,3]],"elements":["a"]})
    def test_unordered_source_and_composite_identity(self):
        s,t=schema();t["primary_key"]=["id","v"];t["columns"][1].update(collation="C",nullable=False)
        rows=[[ID,"a"],[ID,"b"],[ID2,"a"]]
        self.assertEqual(digest_table(s,t,rows),digest_table(s,t,reversed(rows)))
        with self.assertRaises(IntegrityError): digest_table(s,t,[*rows,rows[0]])
        alt=copy.deepcopy(s);alt["tables"][0]["primary_key"].reverse()
        self.assertNotEqual(digest_table(s,t,rows)["rows_sha256"],digest_table(alt,alt["tables"][0],rows)["rows_sha256"])
    def test_order_and_schema_contract(self):
        s,t=schema(); a=digest_table(s,t,[[ID,"1"],[ID2,"2"]])
        self.assertTrue(reconcile([a],[a],[("public","items")]))
        for other in [[],[a,a],[digest_table(s,t,[[ID,"1"]])],[digest_table(s,t,[[ID,"1"],[ID2,"3"]])]]:
            with self.assertRaises(IntegrityError): reconcile([a],other,[("public","items")])
        with self.assertRaises(IntegrityError): reconcile([a],[a],[('public','items'),('public','missing')])
        t["constraints"]=[{"kind":"unique","columns":["v"]}]
        with self.assertRaises(IntegrityError): reconcile([a],[digest_table(s,t,[[ID,"1"],[ID2,"2"]])],[("public","items")])
    def test_reconcile_rejects_malformed_descriptors_from_either_side(self):
        s,t=schema()
        valid=digest_table(s,t,[])
        roster=[("public","items")]
        malformed=[{"schema":"public","table":"items"},None,[],
                   dict(valid,unexpected=True),dict(valid,row_count=None,schema_sha256=None,rows_sha256=None)]
        for field in valid:
            missing=dict(valid)
            missing.pop(field)
            malformed.append(missing)
        for count in (False,True,-1,1<<64,0.0,"0",None):
            malformed.append(dict(valid,row_count=count))
        for field in ("schema_sha256","rows_sha256"):
            for digest in (None,"x"*64,"a"*63,"A"*64,"a"*64+chr(10),0):
                malformed.append(dict(valid,**{field:digest}))
        for names in (dict(schema=None),dict(table=""),dict(table=5),dict(schema="a"+chr(0)+"b"),
                      dict(table=chr(0xD800))):
            malformed.append(dict(valid,**names))
        for bad in malformed:
            for a,b,who in (([bad],[valid],"expected"),([valid],[bad],"observed"),([bad],[bad],"expected")):
                with self.subTest(descriptor=bad,side=who):
                    with self.assertRaisesRegex(InvalidManifestError,r"^"+who+r"\[0\]"):
                        reconcile(a,b,roster)
        self.assertTrue(reconcile(iter([valid]),iter([valid]),iter(roster)))

    def test_reconcile_checks_required_roster_shape(self):
        s,t=schema()
        valid=digest_table(s,t,[])
        for bad in (None,[],["public.items"],["ab"],[("public",[])],[(None,"items")],
                    {"public":"items"},[("public","items"),("public","items")]):
            with self.subTest(roster=bad), self.assertRaises(InvalidManifestError):
                reconcile([valid],[valid],bad)
        for bad in (None,{},b"fake","fake"):
            with self.subTest(manifest=bad), self.assertRaises(InvalidManifestError):
                reconcile(bad,[valid],[("public","items")])
        with self.assertRaises(InvalidManifestError):
            reconcile([valid,valid],[valid],[("public","items")])

    def test_reconcile_distinguishes_valid_mismatch(self):
        s,t=schema()
        a=digest_table(s,t,[])
        for other in (dict(a,row_count=1),dict(a,schema_sha256="a"*64),dict(a,rows_sha256="b"*64)):
            with self.subTest(manifest=other), self.assertRaisesRegex(ManifestMismatchError,"canonical mismatch"):
                reconcile([a],[other],[("public","items")])
        with self.assertRaisesRegex(ManifestMismatchError,"coverage mismatch"):
            reconcile([a],[],[("public","items")])
        with self.assertRaisesRegex(ManifestMismatchError,"coverage mismatch"):
            reconcile([a],[a],[("public","different")])

    def test_pg_server_major_gate(self):
        for raw in ([],["160015","160015"],["160015.0"],["150011"],["170001"],["16.15"],["160015"+chr(10)]):
            with self.subTest(version=raw), patch("snapshot_pg_fixture.sql",return_value=raw):
                with self.assertRaisesRegex(RuntimeError,"actual PostgreSQL 16"):
                    require_pg16("docker","fixture")
        for raw in ("160000","160015","169999"):
            with self.subTest(version=raw), patch("snapshot_pg_fixture.sql",return_value=[raw]) as query:
                self.assertEqual(require_pg16("docker","fixture"),int(raw))
                query.assert_called_once_with("docker","fixture","SHOW server_version_num;")

    def test_zero_row_rejections(self):
        for mode in ["unsupported","unqualified-key","missing-pk","incomplete","bad-profile","nullable-pk"]:
            s,t=schema()
            if mode=="unsupported": t["columns"][1]["pg_type"]="inet"
            if mode=="unqualified-key": t["primary_key"]=["v"]
            if mode=='nullable-pk': t['columns'][0]['nullable']=True
            if mode=="missing-pk": t["primary_key"]=[]
            if mode=="incomplete": s["inventory_complete"]=False
            if mode=="bad-profile":s["source_profile"]["collation"]="und-x-icu"
            with self.assertRaises(IntegrityError): digest_table(s,t,[])
    def test_no_lossy_fallback(self):
        for typ,value in [("numeric",1.5),("numeric","NaN"),("integer","2147483648"),("bigint",True),("text",7),("uuid","bad"),("bytea","abc"),("boolean",0)]:
            with self.assertRaises(ValueError):encode({"name":"v","pg_type":typ},value)
    def test_equivalent_scale_duplicate_pk(self):
        s,t=schema("numeric"); t["primary_key"]=["v"];t["columns"][1]["nullable"]=False
        with self.assertRaises(IntegrityError):digest_table(s,t,[[ID,"1.00"],[ID2,"1.0"]])


if __name__=="__main__":unittest.main()
