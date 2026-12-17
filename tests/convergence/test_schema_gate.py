import copy
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
GATE = ROOT / "tools/convergence/schema_gate.py"
spec = importlib.util.spec_from_file_location("schema_gate", GATE)
g = importlib.util.module_from_spec(spec); spec.loader.exec_module(g)


def c(n,ty="bigint",null=False,d=None):
    return {"name":n,"pg_type":ty,"nullable":null,"default":d}


def table(n="records"):
    return {"schema":"public","name":n,"columns":[c("id"),c("label","text",True)],
            "primary_key":["id"],"constraints":[]}


def manifest():
    return {"version":1,"inventory_complete":True,"source_profile":{"encoding":"UTF8","collation":"C"},
            "tables":[table()],"required_features":[]}


def uq(cols=("label",)):
    return {"kind":"unique","columns":list(cols),"nulls_not_distinct":False,"validated":True,"deferrable":False}


def fk(n="parent", parent="records", to="id"):
    return {"kind":"foreign_key","columns":[n],"target":{"schema":"public","table":parent,"columns":[to]},
            "on_update":"NO ACTION","on_delete":"NO ACTION","match":"SIMPLE","validated":True,"deferrable":False}


class Gate(unittest.TestCase):
    def assert_code(self,m,code):
        out=g.evaluate(m)
        self.assertIn(code,[f["code"] for f in out["findings"]],out)
        self.assertNotEqual(out["verdict"],"eligible-static-subset",out)
        self.assertFalse(out["cutover_authorized"])
        self.assertFalse(out["import_attempted"])

    def test_scoped_positive_and_order_independent_reference(self):
        m=manifest(); a=m["tables"][0]; a["constraints"]=[uq()]
        b=table("children"); b["columns"].append(c("parent","int8",True))
        b["constraints"]=[fk()]; m["tables"]=[b,a]
        r=g.evaluate(m)
        self.assertEqual((r["verdict"],r["findings"]),("eligible-static-subset",[]))
        self.assertEqual(r["scope"],"static-only"); self.assertFalse(r["cutover_authorized"])
        self.assertFalse(r["import_attempted"])

    def test_deterministic(self):
        m=manifest(); m["tables"][0]["columns"][1]["pg_type"]="CITEXT"
        self.assertEqual(g.evaluate(m),g.evaluate(copy.deepcopy(m)))

    def test_empty_incomplete_and_flags(self):
        m=manifest(); m["tables"]=[]; self.assert_code(m,"empty");m["inventory_complete"]=False;self.assert_code(m,"incomplete")
        for val in (0,"true",None):
            m["inventory_complete"]=val; self.assert_code(m,"invalid-manifest")

    def test_missing_unknown_keys_and_type(self):
        for locator in [lambda m:m,lambda m:m["source_profile"],lambda m:m["tables"][0],
                        lambda m:m["tables"][0]["columns"][0]]:
            for add in [False,True]:
                m=manifest(); d=locator(m)
                if add:d["unexpected"]=True
                else:d.pop(next(iter(d)))
                self.assert_code(m,"invalid-manifest")
        m=manifest();m["version"]=True;self.assert_code(m,"invalid-manifest")
        m=manifest();m["version"]=2;self.assert_code(m,"invalid-manifest")

    def test_unknown_application_or_catalog_features(self):
        for f in ("returning","on_conflict","for_update_skip_locked","check","triggers",
                  "partial_index","row_security","per_column_collation","unknown_extension"):
            m=manifest();m["required_features"]=[f]; self.assert_code(m,"feature")
        m=manifest();m["required_features"]=[{}];self.assert_code(m,"invalid-manifest")

    def test_decimal_precision_and_modifiers_not_float(self):
        for v in ("NUMERIC","dEcImAl","numeric(22,4)","decimal (38, 9)"):
            m=manifest();m["tables"][0]["columns"][1]["pg_type"]=v
            self.assert_code(m,"decimal-precision")

    def test_range_widths(self):
        for v in ("INT","Integer","SMALLINT","int2","int4"):
            m=manifest();m["tables"][0]["columns"][1]["pg_type"]=v
            self.assert_code(m,"integer-width")

    def test_real_bastion_types_and_defaults_never_coerced(self):
        # Sanitized *schema* declarations from Bastion 0001_init.sql and later migrations.
        for v in ("UUID","CITEXT","JSONB","TIMESTAMPTZ","DATE","TEXT[]","BIGSERIAL","char(2)"):
            m=manifest();m["tables"][0]["columns"][1]["pg_type"]=v
            self.assert_code(m,"unqualified-type")
        for v in ("BOOLEAN","real","double precision"):
            m=manifest();m["tables"][0]["columns"][1]["pg_type"]=v
            self.assert_code(m,"outside-importer")
        for d in ("now()","gen_random_uuid()","'free'","42","false"):
            m=manifest();m["tables"][0]["columns"][1]["default"]=d
            self.assert_code(m,"column-default")
            self.assertNotIn(d,json.dumps(g.evaluate(m)["findings"]))

    def test_pk_contract(self):
        for p in ([],["id","label"]):
            m=manifest(); m["tables"][0]["primary_key"]=p; self.assert_code(m,"primary-key")
        m=manifest(); m["tables"][0]["columns"][0]["nullable"]=True;self.assert_code(m,"primary-key")
        m=manifest(); m["tables"][0]["columns"][0]["pg_type"]="TEXT";self.assert_code(m,"primary-key")
        m=manifest(); m["tables"][0]["primary_key"]=["bogus"];self.assert_code(m,"invalid-manifest")

    def test_fk_constraints_and_action_qualification(self):
        for field,value,code in (("on_delete","CASCADE","fk-action"),("on_delete","SET NULL","fk-action"),
            ("on_update","RESTRICT","fk-action"),("match","FULL","fk-action"),("deferrable",True,"constraint-validation"),
            ("validated",False,"constraint-validation"),("columns",["id","parent"],"composite")):
            m=manifest();b=table("children");b["columns"].append(c("parent"));k=fk();k[field]=value
            b["constraints"]=[k];m["tables"].append(b);self.assert_code(m,code)
        m=manifest();b=table("children");b["columns"].append(c("parent","text"))
        b["constraints"]=[fk()];m["tables"].append(b);self.assert_code(m,"fk-type")
        b["constraints"][0]["target"]["columns"]=["label"];self.assert_code(m,"fk-target")

    def test_fk_dependency_validity(self):
        m=manifest();a=m["tables"][0];a["constraints"]=[fk("id","missing")];self.assert_code(m,"fk-target")
        a["constraints"]=[fk("id","records")];self.assert_code(m,"fk-cycle")
        b=table("children");b["constraints"]=[fk("id","records")]
        a["constraints"]=[fk("id","children")];m["tables"].append(b);self.assert_code(m,"fk-cycle")
        a["constraints"]=[]; b["constraints"]=[fk("id"),fk("id")];self.assert_code(m,"multiple-fk")

    def test_unique_and_unsupported_constraints(self):
        for k,code in [({**uq(),"nulls_not_distinct":True},"unique-null"),(uq(("label","id")),"composite"),
            (uq(("id",)),"redundant-constraint"),({"kind":"check","sql":"private_expression"},"constraint-kind")]:
            m=manifest();m["tables"][0]["constraints"]=[k];self.assert_code(m,code)
        m=manifest();m["tables"][0]["constraints"]=[{**uq(),"unknown":True}];self.assert_code(m,"invalid-manifest")

    def test_schema_encoding_collation_name(self):
        m=manifest(); m["tables"][0]["schema"]="internal";self.assert_code(m,"namespace")
        m=manifest();m["source_profile"]["encoding"]="LATIN1";self.assert_code(m,"encoding")
        m=manifest();m["source_profile"]["collation"]="und-x-icu";self.assert_code(m,"collation")
        m=manifest();m["tables"][0]["name"]="p4_transfer_manifest";self.assert_code(m,"reserved-table")
        for n in ("IceCream","records;select","order"):
            m=manifest();m["tables"][0]["name"]=n;self.assert_code(m,"identifier")

    def test_duplicates(self):
        m=manifest();m["tables"].append(table());self.assert_code(m,"invalid-manifest")
        m=manifest();m["tables"][0]["columns"].append(c("id"));self.assert_code(m,"invalid-manifest")

    def test_cli_codes_and_input_safety(self):
        with tempfile.TemporaryDirectory() as td:
            p=Path(td)/"schema.json"
            def invoke():
                run=subprocess.run([sys.executable,"-B",str(GATE),str(p)],capture_output=True,check=False,text=True)
                self.assertEqual(run.stderr,"")
                return run.returncode,json.loads(run.stdout)
            self.assertEqual(invoke()[0],2)
            for s in ('{"version":1,"version":1}','NaN','{"bad":','null'):
                p.write_text(s,encoding="utf-8");self.assertEqual(invoke()[0],2)
            m=manifest();p.write_text(json.dumps(m),encoding="utf-8");self.assertEqual(invoke()[0],0)
            m["required_features"]=["on_conflict"];p.write_text(json.dumps(m),encoding="utf-8")
            self.assertEqual(invoke()[0],1)
            p.write_bytes(b" "* (g.LIMIT+1));self.assertEqual(invoke()[0],2)


if __name__=="__main__":
    unittest.main()
