"""Independent hypothetical ledger witnesses; never run either database."""
from dataclasses import replace
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/"tools"/"convergence"))
import queue_reversal_ledger as m


def framed(blob):
    return len(blob).to_bytes(8,"big")+blob


def json_bytes(value):
    return json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(",",":")).encode("utf-8")


def independent_rows(rows):
    # Explicit reference framing and tags for this exact fixture, not the
    # mapping library or the proof generator's index/receipt functions.
    domain=b"bastion.snapshot/v1\x00"
    preamble=domain+framed(m.SOURCE_SCHEMA_SHA.encode("ascii"))+framed(b'["public","worker_jobs"]')
    pairs=[]
    for key,state,owner,epoch,fence in rows:
        integer_key=["bigint",str(key)]
        values=[integer_key,["text",state],["null"] if owner is None else ["text",owner],
                ["bigint",str(epoch)],["null"] if fence is None else ["text",fence]]
        pairs.append((json_bytes([integer_key]),hashlib.sha256(json_bytes(values)).digest()))
    body=b"".join(framed(k)+v for k,v in sorted(pairs))
    return hashlib.sha256(preamble+body+len(rows).to_bytes(8,"big")).hexdigest()


def independent_leaf(r):
    obj=[r.scope,r.issuer,r.term,r.index,r.request_id,r.operation.value,
         list(r.before),list(r.after),r.response.value]
    return hashlib.sha256(b"TITAN/synthetic-authoritative-receipt/v1\x00"+framed(json_bytes(obj))).hexdigest()


class TestReversal(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # Recover exact historical one-line bytes even on an autocrlf checkout.
        file=ROOT/"docs/convergence/QUEUE-HANDOFF-EVIDENCE.json"
        cls.raw=(json.dumps(json.loads(file.read_bytes()),sort_keys=True)+"\n").encode()
        cls.old=m.verify_prior(cls.raw)

    def setUp(self):
        self.seal=self.old.source_seal
        self.pins=m.hypothetical_pins(self.seal)
        p=self.pins;start=self.seal.import_index;end=start+4
        self.window=m.Window(self.seal.scope,m.SYNTHETIC_EPOCH,p,(
            m.Boundary(m.Event.SOURCE_FROZEN,p.source_observer,start),
            m.Boundary(m.Event.TARGET_OPENED,p.target_route,start),
            m.Boundary(m.Event.TARGET_FROZEN,p.target_route,end)),1)
        self.source=m.FrozenSource(p.namespace,p.source_observer,end,self.seal.schema_digest,m.BASE_ROWS,
                                   independent_rows(m.BASE_ROWS))
        four=[
            (m.Operation.CLAIM,(42,"queued",None,0,None),
             (42,"running","fixture-hyp-a",1,"fixture-hyp-lease-a"),m.Response.ACKNOWLEDGED),
            (m.Operation.REPLACE,(31,"running","fixture-old-worker",4,"fixture-old-lease"),
             (31,"running","fixture-hyp-b",5,"fixture-hyp-lease-b"),m.Response.DELIVERED_UNKNOWN),
            (m.Operation.COMPLETE,(31,"running","fixture-hyp-b",5,"fixture-hyp-lease-b"),
             (31,"succeeded",None,5,None),m.Response.ACKNOWLEDGED),
            (m.Operation.COMPLETE,(42,"running","fixture-hyp-a",1,"fixture-hyp-lease-a"),
             (42,"failed",None,1,None),m.Response.ACKNOWLEDGED),
        ]
        self.receipts=tuple(m.Receipt(p.namespace,p.receipt_authority,1,start+i,f"{i:032x}",
                                    operation,old,new,ack) for i,(operation,old,new,ack)
                            in enumerate(four,1))
        expected=((13,"queued",None,0,None),(31,"succeeded",None,5,None),(41,"queued",None,0,None),
                  (42,"failed",None,1,None),(77,"failed",None,2,None),
                  (9007199254740993,"succeeded",None,1,None))
        commits=tuple(m.CommitEntry(x.index,1,x.request_id,independent_leaf(x)) for x in self.receipts)
        self.target=m.FrozenTarget(p.namespace,p.target_commit_observer,self.seal.native_binary,end,end,end,self.seal.schema_digest,
                                    commits,expected,independent_rows(expected))

    def proposal(self,**kwargs):
        vals=dict(seal=self.seal,window=self.window,source=self.source,target=self.target,receipts=self.receipts)
        vals.update(kwargs)
        return m.build_proposal(**vals)

    def refuse(self,code,**changes):
        with self.assertRaises(m.Refused) as exc:self.proposal(**changes)
        self.assertIs(exc.exception.code,code)

    def with_receipts(self,rs):
        # A mutually consistent, independently framed sequence witness; used to
        # prove that a well-hashed invalid state transition is still refused.
        return replace(self.target,commits=tuple(m.CommitEntry(r.index,r.term,r.request_id,independent_leaf(r))
                                                 for r in rs))

    def test_historical_trial_is_not_post_authority_receipt_source(self):
        self.assertFalse(self.old.source_authority_ever_switched)
        self.assertFalse(self.old.execute_authorized)
        self.assertFalse(self.old.restore_authorized)
        self.assertEqual(self.old.target_application_acknowledgements,0)
        self.assertEqual(self.old.disposable_trial_rows_digest,m.OLD_TRIAL_SHA)
        self.assertEqual(independent_rows(m.BASE_ROWS),m.SOURCE_ROWS_SHA)
        self.assertEqual(m.row_manifest(m.BASE_ROWS)["rows_sha256"],m.SOURCE_ROWS_SHA)
        for raw in (self.raw+b" ",self.raw[:-1]+b"\r\n",
                    self.raw.replace(b'"route_enabled": false',b'"route_enabled": true')):
            with self.assertRaises(m.Refused) as exc:m.verify_prior(raw)
            self.assertIs(exc.exception.code,m.Code.ARCHIVE_DRIFT)

    def test_positive_typed_hypothesis_preserves_four_original_receipts(self):
        proof=self.proposal()
        self.assertEqual(proof.action,"hypothetical-reconciliation-review-only")
        self.assertFalse(proof.execute_authorized)
        self.assertFalse(proof.restore_authorized)
        self.assertEqual(proof.frozen_source_rows_digest,m.SOURCE_ROWS_SHA)
        self.assertEqual(proof.expected_source_after_reconciliation_digest,independent_rows(self.target.rows))
        self.assertNotEqual(proof.expected_source_after_reconciliation_digest,m.OLD_TRIAL_SHA)
        self.assertEqual(proof.durable_target_close_index,12)
        self.assertNotEqual(proof.immutable_receipt_authority,proof.independent_commit_observer)
        props=proof.forward_ordered_proposals
        self.assertEqual([x.original_index for x in props],[9,10,11,12])
        self.assertEqual([x.original_request_id for x in props],[r.request_id for r in self.receipts])
        self.assertEqual([x.original_receipt_hash for x in props],[independent_leaf(r) for r in self.receipts])
        self.assertEqual([x.originally_acknowledged for x in props],[True,False,True,True])
        self.assertEqual(len({x.original_request_id for x in props}),4)
        self.assertEqual(len(self.window.events),3)

    def test_rejects_bad_source_import_seal(self):
        for kwargs in (dict(import_index=9),dict(import_rows_digest="0"*64),dict(schema_ddl="1"*64),
                       dict(source_evidence="2"*64),dict(scope="3"*64),dict(native_binary="4"*64)):
            with self.subTest(kwargs=kwargs):
                self.refuse(m.Code.SEAL_DRIFT,seal=replace(self.seal,**kwargs))

    def test_pause_or_wrong_route_is_not_promoted_to_authority_window(self):
        for events in [self.window.events[:1],self.window.events[:2],
                       (self.window.events[0],self.window.events[2],self.window.events[1]),
                       (self.window.events[0],replace(self.window.events[1],authority=self.pins.receipt_authority),
                        self.window.events[2]),
                       (replace(self.window.events[0],anchor=8.0),*self.window.events[1:])]:
            self.refuse(m.Code.AUTHORITY,window=replace(self.window,events=events))
        self.refuse(m.Code.AUTHORITY,window=replace(self.window,epoch=True))

    def test_receipt_authority_cannot_alias_target_or_commit_observer(self):
        for issuer in [self.pins.source_observer,self.pins.target_route,self.pins.target_commit_observer]:
            rs=(replace(self.receipts[0],issuer=issuer),*self.receipts[1:])
            self.refuse(m.Code.AUTHORITY,receipts=rs,target=self.with_receipts(rs))
            self.refuse(m.Code.AUTHORITY,window=replace(self.window,pins=replace(self.pins,receipt_authority=issuer)))
        self.refuse(m.Code.UNPROVEN,target=replace(self.target,observer_authority=self.pins.receipt_authority))

    def test_wrong_namespace_before_or_after_cut_is_refused(self):
        r=replace(self.receipts[0],scope=self.seal.scope)
        rs=(r,*self.receipts[1:])
        self.refuse(m.Code.AUTHORITY,receipts=rs,target=self.with_receipts(rs))
        self.refuse(m.Code.GAP,receipts=(*self.receipts,replace(r,index=13)))
        rs=(replace(self.receipts[0],index=8),*self.receipts[1:])
        self.refuse(m.Code.GAP,receipts=rs,target=self.with_receipts(rs))

    def test_missing_ledger_gap_tail_or_unknown_commit_never_produces_plan(self):
        self.refuse(m.Code.GAP,receipts=())
        self.refuse(m.Code.GAP,receipts=self.receipts[:-1])
        self.refuse(m.Code.GAP,receipts=(self.receipts[0],*self.receipts[2:]))
        self.refuse(m.Code.GAP,target=replace(self.target,commits=self.target.commits[:-1]))
        self.refuse(m.Code.UNPROVEN,target=replace(self.target,independent_quorum_read_index=11))
        self.refuse(m.Code.UNPROVEN,target=replace(self.target,applied_index=11))
        impossible=replace(self.target,applied_index=8,committed_index=8,independent_quorum_read_index=8,
                           commits=(),rows=m.BASE_ROWS,rows_digest=m.SOURCE_ROWS_SHA)
        win=replace(self.window,events=(*self.window.events[:2],replace(self.window.events[-1],anchor=8)))
        self.refuse(m.Code.UNPROVEN,window=win,source=replace(self.source,observed_after_target_barrier=8),
                    target=impossible,receipts=())

    def test_duplicate_receipt_or_sequence_refuses_on_both_surfaces(self):
        for k in ("request_id","index"):
            old=getattr(self.receipts[0],k)
            rs=(self.receipts[0],replace(self.receipts[1],**{k:old}),*self.receipts[2:])
            self.refuse(m.Code.DUPLICATE,receipts=rs,target=self.with_receipts(rs))
        for k in ("receipt_id","index"):
            old=getattr(self.target.commits[0],k)
            commits=(self.target.commits[0],replace(self.target.commits[1],**{k:old}),*self.target.commits[2:])
            self.refuse(m.Code.DUPLICATE,target=replace(self.target,commits=commits))

    def test_wrong_body_or_corresponding_independent_id_is_not_trusted(self):
        x=self.receipts[0]
        forged=replace(x,after=(42,"running","fixture-different",1,"fixture-hyp-lease-a"))
        self.refuse(m.Code.BODY,receipts=(forged,*self.receipts[1:]))
        forged=replace(x,response=m.Response.DELIVERED_UNKNOWN)
        self.refuse(m.Code.BODY,receipts=(forged,*self.receipts[1:]))
        wrong=replace(self.target.commits[0],receipt_id="a"*32)
        self.refuse(m.Code.BODY,target=replace(self.target,commits=(wrong,*self.target.commits[1:])))

    def test_well_hashed_but_stale_owner_or_epoch_refused(self):
        stale=(31,"running","fixture-old-worker",4,"fixture-old-lease")
        r=replace(self.receipts[2],before=stale,after=(31,"succeeded",None,4,None))
        rs=(*self.receipts[:2],r,self.receipts[3])
        self.refuse(m.Code.DIVERGENT,receipts=rs,target=self.with_receipts(rs))
        r=replace(self.receipts[0],after=(42,"running","fixture-hyp-a",2,"fixture-hyp-lease-a"))
        rs=(r,*self.receipts[1:])
        self.refuse(m.Code.TRANSITION,receipts=rs,target=self.with_receipts(rs))

    def test_same_post_authority_source_digest_and_exact_rows_required(self):
        changed=((13,"queued",None,1,None),*m.BASE_ROWS[1:])
        self.refuse(m.Code.DIVERGENT,source=replace(self.source,rows=changed,rows_digest=independent_rows(changed)))
        self.refuse(m.Code.DIVERGENT,source=replace(self.source,rows=changed))
        self.refuse(m.Code.DIVERGENT,source=replace(self.source,rows_digest="0"*64))
        self.refuse(m.Code.AUTHORITY,source=replace(self.source,observed_after_target_barrier=11))

    def test_observed_post_authority_schema_must_still_match_seal(self):
        self.refuse(m.Code.SEAL_DRIFT,source=replace(self.source,schema_digest="1"*64))
        self.refuse(m.Code.SEAL_DRIFT,target=replace(self.target,schema_digest="2"*64))

    def test_target_digest_mismatch_and_unproven_effect_refused(self):
        changed=((13,"queued",None,1,None),*self.target.rows[1:])
        self.refuse(m.Code.DIVERGENT,target=replace(self.target,rows=changed,rows_digest=independent_rows(changed)))
        self.refuse(m.Code.DIVERGENT,target=replace(self.target,rows_digest=m.SOURCE_ROWS_SHA))
        self.refuse(m.Code.UNPROVEN,target=replace(self.target,committed_index=True))

    def test_incomplete_or_untyped_receipt_never_becomes_a_proposal(self):
        self.refuse(m.Code.UNPROVEN,receipts=list(self.receipts))
        self.refuse(m.Code.UNPROVEN,receipts=(None,*self.receipts[1:]))
        for row in [(42,"running","fixture-hyp-a",True,"fixture-hyp-lease-a"),
                    (42,"running","fixture-hyp-a",1.0,"fixture-hyp-lease-a"),
                    (42,"running","fixture-hyp-a",1,"x"*50000),
                    (42,"running","fixture-hyp-a",1,None)]:
            rs=(replace(self.receipts[0],after=row),*self.receipts[1:])
            self.refuse(m.Code.TYPES,receipts=rs)

    def test_term_change_and_reordering_are_not_in_scope(self):
        self.refuse(m.Code.GAP,receipts=(self.receipts[1],self.receipts[0],*self.receipts[2:]))
        rs=(replace(self.receipts[0],term=2),*self.receipts[1:])
        self.refuse(m.Code.GAP,receipts=rs,target=self.with_receipts(rs))

    def test_cli_witness_only_and_forbids_unknown_archive(self):
        with tempfile.TemporaryDirectory() as d:
            f=Path(d)/"archive.json";f.write_bytes(self.raw)
            command=[sys.executable,"-B",str(ROOT/"tools/convergence/queue_reversal_ledger.py"),str(f)]
            run=subprocess.run(command,capture_output=True,timeout=5,check=True)
            out=json.loads(run.stdout)
            self.assertFalse(out["restore_authorized"])
            self.assertTrue(out["hypothetical_post_authority_plan_not_executed"])
            f.write_bytes(self.raw+b"\n")
            bad=subprocess.run(command,capture_output=True,timeout=5)
            self.assertEqual(bad.returncode,2)
            self.assertEqual(json.loads(bad.stdout)["reason"],"archive-drift")


if __name__=="__main__":
    unittest.main()
