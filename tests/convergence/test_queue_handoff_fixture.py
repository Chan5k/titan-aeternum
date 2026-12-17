"""Pure controls for the separate real PostgreSQL/TITAN shadow rehearsal."""
import copy
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0,str(Path(__file__).resolve().parents[2]/"tools"/"convergence"))
import queue_handoff_fixture as q


def catalog():
    return dict(encoding="UTF8",collation="C",
       objects=[[q.TABLE,"r","p"],[q.TABLE+"_pkey","i","p"]],columns=copy.deepcopy(q.COLDEF),
       plain_columns=True,constraints=[["p",False,False,True,[1]]],
       pk=True,plain_table=True,inherits=False)


class TestHandoff(unittest.TestCase):
    def test_schedule_is_one_way_without_any_routed_target_phase(self):
        flow=q.Schedule()
        for phase in (q.Phase.FROZEN,q.Phase.SHADOW,q.Phase.TRIAL,q.Phase.REJECTED,q.Phase.RESTORED):
            flow.go(phase)
        self.assertEqual(len(flow.events),6)
        self.assertEqual(flow.phase,q.Phase.RESTORED)
        with self.assertRaises(q.Refusal):flow.go(q.Phase.TRIAL)

    def test_cannot_restore_writer_from_unverified_shadow(self):
        flow=q.Schedule()
        for premature in (q.Phase.SHADOW,q.Phase.TRIAL,q.Phase.RESTORED):
            with self.assertRaises(q.Refusal):flow.go(premature)
        flow.go(q.Phase.FROZEN)
        with self.assertRaises(q.Refusal):flow.go(q.Phase.RESTORED)

    def test_exact_common_schema_and_unknown_inventory_refuses(self):
        good=q.column_schema(catalog())
        self.assertEqual(good["tables"][0]["primary_key"],["id"])
        for drift in ("default","nullable","partial","fk","collation","extra"):
            actual=catalog()
            if drift=="default":actual["columns"][3]["default"]="1"
            if drift=="nullable":actual["columns"][2]["nullable"]=False
            if drift=="partial":actual["pk"]=False
            if drift=="fk":actual["constraints"].append(["f",False,False,True,[1]])
            if drift=="collation":actual["collation"]="und-x-icu"
            if drift=="extra":actual["objects"].append(["unknown","r","p"])
            with self.subTest(drift=drift),self.assertRaises(q.Refusal):q.column_schema(actual)

    def test_typed_nullable_and_large_int_roundtrip(self):
        transport=[[str(k),s,w,str(e),f] for k,s,w,e,f in q.SEED]
        self.assertEqual(q.typed_rows(transport,pg=True),q.SEED)
        self.assertEqual(q.typed_rows(q.SEED,pg=False),q.SEED)
        self.assertEqual(q.SEED[-1][0],9007199254740993)

    def test_bad_order_lossy_epochs_and_dangling_ownership_fail(self):
        samples=[
            [[1, "queued",None,0,None],[1,"queued",None,0,None]],
            [[2,"queued",None,0,None],[1,"queued",None,0,None]],
            [[1,"queued",None,-1,None]],[[1,"queued",None,1.0,None]],
            [[True,"queued",None,0,None]],[[1,"queued","",0,None]],
            [[1,"running","fixture-w",1,None]],[[1,"running","fixture-w",0,"fixture-f"]],
            [[1,"succeeded","fixture-w",3,"fixture-f"]],[[1,"unknown",None,0,None]],
        ]
        for rows in samples:
            with self.subTest(rows=rows),self.assertRaises(q.Refusal):q.typed_rows(rows,pg=False)

    def test_trial_schema_uses_old_holder_binding_and_exact_zero_ack(self):
        ops=q.trial_ops()
        old=next(x for x in ops if x[0]=="reject-old-31-holder")
        self.assertIn("WHERE id=? AND state=? AND owner=? AND epoch=? AND fence=?",old[1])
        self.assertEqual(old[2][1:],[31,"running","fixture-old-worker",4,"fixture-old-lease"])
        self.assertEqual(old[3],0)
        expected=q.after_trial(q.SEED)
        touched=[row[0] for row,other in zip(expected,q.SEED) if row!=other]
        self.assertEqual(touched,[31,41])

    def test_trial_cannot_promote_even_if_shadow_exact(self):
        schema=q.column_schema(catalog()); baseline=q.sig(schema,q.SEED)
        equal=q.promotion_decision(baseline,baseline,baseline)
        self.assertFalse(equal["promote"])
        self.assertIn("cutover-unavailable-in-this-fixture",equal["reasons"])
        changed=q.promotion_decision(baseline,baseline,q.sig(schema,q.after_trial(q.SEED)))
        self.assertIn("target-differs-from-frozen-authoritative-snapshot",changed["reasons"])
        self.assertFalse(changed["promote"])

    def test_source_drift_blocks_automatic_restore(self):
        schema=q.column_schema(catalog()); baseline=q.sig(schema,q.SEED)
        changed=q.sig(schema,q.after_trial(q.SEED))
        with self.assertRaisesRegex(q.Refusal,"authoritative PostgreSQL drift"):
            q.promotion_decision(baseline,changed,changed)
        with patch.object(q,"read_source",return_value=(schema,q.after_trial(q.SEED))),patch.object(q,"pg") as pg:
            with self.assertRaises(q.Refusal):q.restore_test_source("d","c",schema,q.SEED)
        pg.assert_not_called()

    def test_restore_writes_only_through_expected_local_source_probe(self):
        schema=q.column_schema(catalog())
        with patch.object(q,"read_source",side_effect=[(schema,q.SEED),(schema,q.SEED)]), \
             patch.object(q,"writer_can_update",side_effect=[False,True]), \
             patch.object(q,"pg",side_effect=[[],["1"]]) as pg:
            self.assertEqual(q.restore_test_source("d","c",schema,q.SEED),q.SEED)
        grant,provisional=pg.call_args_list
        self.assertIn(f"GRANT UPDATE ON public.worker_jobs TO {q.WORKER}",grant.args[2])
        self.assertIn("ROLLBACK;",provisional.args[2])
        self.assertTrue(provisional.kwargs["worker"])

    def test_postgres_refusal_uses_real_expected_sqlstate_and_never_errors_raw(self):
        result=subprocess.CompletedProcess([],3,b"",b"ERROR:  42501\nDETAIL: unrelated fixture data\n")
        with patch.object(q,"run",return_value=result) as process:
            self.assertEqual(q.pg("d","c","UPDATE skipped;",worker=True,fail_code="42501"),[])
        self.assertIn(q.WORKER,process.call_args.args[0])
        with patch.object(q,"run",return_value=result):
            with self.assertRaises(q.Refusal) as ctx:q.pg("d","c","UPDATE skipped;")
        self.assertNotIn("unrelated fixture data",str(ctx.exception))

    def test_quorum_and_catalog_are_required_before_native_comparison(self):
        def fake(req):
            if req["type"]=="status":
                return dict(ok=True,result=dict(id=1,role="leader",applied_index=8,commit_index=8,
                    catalog=[dict(name=q.TABLE,columns=q.CATALOG_COLS,rows=len(q.SEED))]))
            return dict(ok=True,read_path="local",index=8,result=dict(columns=q.COLS,rows=q.SEED))
        with self.assertRaisesRegex(q.Refusal,"quorum"):q.read_target(fake,8,q.SEED)


if __name__=="__main__":
    unittest.main()
