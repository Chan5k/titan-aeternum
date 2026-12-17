"""Independent offline controls for the pinned actual-catalog prerequisite map."""
from collections import Counter
import copy
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/"tools"/"convergence"))
import catalog_prerequisites as p

ARTIFACT="docs/convergence/BASTION-EFFECTIVE-CATALOG.json"
REPORT_SHA="6ee23fc02452c25c293f198d7e34dfa6a5364394e475926ec611d81865225376"


class TestCatalogMap(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # Reconstruct the one-line historical fixture bytes independently,
        # since an autocrlf checkout may change the line terminator. The
        # production mapper still refuses non-exact bytes (tested below).
        obj=json.loads((ROOT/ARTIFACT).read_bytes())
        cls.raw=(json.dumps(obj,sort_keys=True,ensure_ascii=True,allow_nan=False,
                            separators=(",",":"))+"\n").encode("ascii")
        cls.actual=obj["catalog"]
        cls.answer=p.report(cls.actual)

    def test_exact_source_and_deterministic_sample_digest(self):
        self.assertEqual(hashlib.sha256(self.raw).hexdigest(),p.ARCHIVE_SHA)
        answer=p.canonical(self.answer)+b"\n"
        self.assertEqual(hashlib.sha256(answer).hexdigest(),REPORT_SHA)
        checked_in=ROOT/"docs/convergence/BASTION-CATALOG-PREREQUISITES.json"
        self.assertEqual(json.loads(checked_in.read_bytes()),self.answer)

    def test_input_refuses_changed_bytes_crlf_and_oversize(self):
        for changed in [self.raw.replace(b"160015",b"160016",1),self.raw+b" ",
                        self.raw[:-1]+b"\r\n",b" "* (p.LIMIT+1)]:
            with tempfile.TemporaryDirectory() as d:
                f=Path(d)/"input.json";f.write_bytes(changed)
                with self.assertRaisesRegex(p.Drift,"digest drift"):
                    p.archive(f)

    def test_exact_input_roundtrip_and_decoded_sha(self):
        with tempfile.TemporaryDirectory() as d:
            f=Path(d)/"input.json";f.write_bytes(self.raw)
            self.assertEqual(p.archive(f),self.actual)
        self.assertEqual(p.digest(p.canonical(self.actual)),p.CATALOG_SHA)

    def test_all_tables_and_objects_are_mapped_not_declared_safe(self):
        rows=self.answer["tables"]
        self.assertEqual((len(rows),sum(len(t["columns"]) for t in rows)),(45,408))
        self.assertEqual(sum(len(t["indexes"]) for t in rows),126)
        self.assertEqual(sum(i["partial"] for t in rows for i in t["indexes"]),20)
        self.assertEqual(sum(len(t["sequences"]) for t in rows),7)
        self.assertEqual(sum(len(t["triggers"]) for t in rows),2)
        self.assertEqual(self.answer["serving_qualified_tables"],0)
        self.assertFalse(self.answer["migration_authorized"])
        self.assertFalse(self.answer["cutover_authorized"])
        self.assertTrue(all(t["schema_only_static_readiness"]=="not-qualified" for t in rows))
        self.assertEqual([x["table"] for x in rows if x["source_kind"]=="ledger-not-application-data"],
                         ["schema_migrations"])
        self.assertEqual(self.answer["capabilities"]["uuid"]["status"],p.OFFLINE)
        self.assertEqual(self.answer["capabilities"]["fk_uuid"]["status"],p.BLOCK)
        self.assertEqual(self.answer["capabilities"]["index_uuid_offline"]["status"],p.OFFLINE)
        self.assertEqual(len([x for t in rows for x in t["constraints"] if x["kind"]=="foreign"]),86)

    def test_unconstrained_numeric_paths_must_not_implicitly_map(self):
        observed={(t["table"],a["column"]):a for t in self.answer["tables"]
                  for a in t["columns"] if a["type"]=="numeric"}
        self.assertEqual(set(observed),{
            ("organizations","credit_balance"),("credit_adjustments","amount"),
            ("credit_adjustments","previous_balance"),("credit_adjustments","new_balance"),
            ("usage_records","quantity")})
        for row in observed.values():
            self.assertEqual(row["type_modifier"],-1)
            self.assertIn("unconstrained_numeric",row["requires"])
            self.assertNotIn("fixed_numeric_38_12",row["requires"])
            self.assertIn("silent narrowing",row["numeric_policy"])

    def test_all_tenant_fk_pairs_are_exact_ordered_uuid_tuples(self):
        fk=self.answer["graph"]["matrix_edges"]
        self.assertEqual(Counter((tuple(x["column_types"]),x["on_delete"]) for x in fk),
                         {(('uuid',),'CASCADE'):53,(('uuid','uuid'),'CASCADE'):6,
                          (('uuid',),'SET NULL'):26,(('uuid',),'NO ACTION'):1})
        pairs={x["child"]:(x["child_columns"][1],x["parent"]) for
               x in self.answer["graph"]["tenant_composite_edges"]}
        self.assertEqual(pairs,{"sentinel_ai_investigations":("scan_id","sentinel_scans"),
          "sentinel_dependencies":("scan_id","sentinel_scans"),
          "sentinel_evidence":("finding_id","sentinel_findings"),
          "sentinel_findings":("scan_id","sentinel_scans"),
          "sentinel_scan_artifacts":("scan_id","sentinel_scans"),
          "sentinel_scans":("project_id","sentinel_projects")})
        self.assertTrue(all(e["parent_columns"]==["organization_id","id"] and e["on_update"]=="NO ACTION"
                            for e in self.answer["graph"]["tenant_composite_edges"]))
        self.assertEqual(self.answer["key_facts"]["fk_matching_bigint_cascade_type_arity"],0)

    def test_exact_cycle_actions_and_project_shape_rejection(self):
        cyclic={tuple(x["tables"]):x for x in self.answer["graph"]["components"] if x["cyclic"]}
        for ts,counts,rejected in [
           (("builds","licenses"),{"SET NULL":4},False),
           (("projects","protection_profiles","signing_keys"),{"SET NULL":2,"CASCADE":2},True),
           (("users",),{"SET NULL":1},False),
        ]:
            c=cyclic[ts]
            self.assertEqual(c["internal_on_delete"],counts)
            self.assertEqual(c["internal_on_update"],{"NO ACTION":sum(counts.values())})
            self.assertFalse(c["only_internal_delete_no_action"])
            self.assertEqual(c["corrected_offline_cycle_rule_rejects_graph_projection"],rejected)
            self.assertFalse(c["native_constraint_semantics_qualified"])
        self.assertEqual(len(cyclic),3)

    def test_independent_reachability_oracle_checks_all_components(self):
        graph=self.answer["graph"]; nodes={t["table"] for t in self.answer["tables"]}
        adjacency={x:[] for x in nodes}
        for e in graph["matrix_edges"]:adjacency[e["child"]].append(e["parent"])
        starts={}
        for start in nodes:
            pending=[start];visited={start}
            while pending:
                for n in adjacency[pending.pop()]:
                    if n not in visited:visited.add(n);pending.append(n)
            starts[start]=visited
        oracle=set(frozenset(y for y in starts[x] if x in starts[y]) for x in nodes)
        self.assertEqual(oracle,{frozenset(c["tables"]) for c in graph["components"]})
        order={part:step for step,batch in enumerate(graph["component_batches_parent_first"]) for part in batch}
        self.assertEqual(len(order),len(oracle))
        for c in graph["components"]:
            for pre in c["requires_components"]:
                self.assertLess(order[pre],order[c["id"]])

    def test_generic_graph_rule_distinguishes_ordinary_and_cascade_cycles(self):
        def edge(ch,pa,ac):
            return dict(child=ch,parent=pa,name=ch+"_"+pa,child_columns=["ref"],parent_columns=["id"],
                        on_delete=ac,on_update="NO ACTION")
        g=p.relation_graph(["parent","other","solo"],[
            edge("parent","other","NO ACTION"),edge("other","parent","CASCADE"),
            edge("solo","solo","NO ACTION")])
        self.assertEqual(len(g["cyclic_components"]),2)
        first,second=g["components"]
        self.assertTrue(first["corrected_offline_cycle_rule_rejects_graph_projection"])
        self.assertFalse(second["corrected_offline_cycle_rule_rejects_graph_projection"])
        self.assertTrue(second["only_internal_delete_no_action"])

    def test_unknown_features_are_refused_instead_of_deleted_from_mapping(self):
        for case in range(7):
            c=copy.deepcopy(self.actual)
            fk=next(f for f in c["constraints"] if f["type"]=="f")
            if case==0:c["tables"][0]["columns"][0]["type"]="misnamed"
            if case==1:fk["delete_action"]="UNSUPPORTED"
            if case==2:fk["foreign_target"]["columns"]=["not_in_catalog"]
            if case==3:c["indexes"][0]["operator_classes"]=[["custom","unknown"]]
            if case==4:c["triggers"][0]["extra_unknown_feature"]=True
            if case==5:c["extensions"][0]["name"]="unreviewed_extension"
            if case==6:c["dependencies"][0]["dependency_kind"]="unclassified"
            with self.subTest(case=case),self.assertRaises(p.Drift):
                p.map_catalog(c)

    def test_cli_writes_blocked_output_never_authorized_status(self):
        with tempfile.TemporaryDirectory() as d:
            path=Path(d); f=path/"archive.json";out=path/"report.json"
            f.write_bytes(self.raw)
            cmd=[sys.executable,"-B",str(ROOT/"tools"/"convergence"/"catalog_prerequisites.py"),
                 str(f),"--out",str(out)]
            cp=subprocess.run(cmd,capture_output=True,timeout=5)
            self.assertEqual(cp.returncode,1)
            self.assertEqual(p.digest(out.read_bytes()),REPORT_SHA)
            corrupted=path/"corrupt.out"
            f.write_bytes(b'{"tampered":"not authorized to echo this value"}')
            res=subprocess.run(cmd[:-1]+[str(corrupted)],capture_output=True,timeout=5)
            self.assertEqual(res.returncode,2)
            self.assertFalse(corrupted.exists())
            self.assertNotIn(b"not authorized",res.stdout)


if __name__=="__main__":
    unittest.main()
