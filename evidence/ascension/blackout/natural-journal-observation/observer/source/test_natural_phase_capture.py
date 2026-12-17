#!/usr/bin/env python3
"""Ordinary schema and terminal-gating tests; no native I/O."""
import copy
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest import mock

import natural_phase_capture as c


def witness():
    f={"term":2,"last":5,"commit":4,"snapshot":0}
    row={"serial":1,"start_mono_ns":1,"total":{"wall_ns":c.THRESHOLD,"thread_cpu_ns":None},
         "attempt":{"previous":f,"proposed":f,"role":"Leader","vote_changed":False},"success":True,
         "measured":[None]*len(c.PHASE_ORDER)}
    return {"version":1,"timebase":"linux_monotonic_ns","captured_mono_ns":1,
            "thread_cpu_clock":"linux_clock_thread_cputime",
            "guest_scheduler":"disabled","guest_runqueue_ns":None,
            "slow_threshold_ns":c.THRESHOLD,"ring_capacity":c.RING,"top_capacity":c.TOP,
            "total_journal_calls":1,"recorded_slow_or_failed":1,"overwritten":0,
            "phase_order":list(c.PHASE_ORDER),"recent":[copy.deepcopy(row)],"top":[copy.deepcopy(row)]}


class TerminalSchema(unittest.TestCase):
    def test_exact_typed_sample_and_known_missing_wait(self):
        row=witness()
        self.assertEqual(c.sanitize_journal(row),row)
        self.assertIsNone(row["guest_runqueue_ns"])
        row["guest_runqueue_ns"]=0
        with self.assertRaises(c.Rejected):
            c.sanitize_journal(row)

    def test_unknown_nested_field_is_never_retained(self):
        row=witness()
        row["recent"][0]["body"]="synthetic removed field"
        with self.assertRaises(c.Rejected):
            c.sanitize_journal(row)

    def test_reject_inconsistent_cap_index_or_timing(self):
        for key,value in [("overwritten",1),("ring_capacity",10000),("total_journal_calls",False)]:
            row=witness()
            row[key]=value
            with self.assertRaises(c.Rejected):
                c.sanitize_journal(row)
        row=witness()
        row["recent"][0]["attempt"]["previous"]["commit"]=6
        with self.assertRaises(c.Rejected):
            c.sanitize_journal(row)
        row=witness()
        row["recent"][0]["measured"][0]={"wall_ns":c.THRESHOLD+1,"thread_cpu_ns":None}
        with self.assertRaises(c.Rejected):
            c.sanitize_journal(row)

    def test_duplicate_keys_are_refused(self):
        with self.assertRaises(c.Rejected):
            c.distinct_pairs([("observed",True),("observed",False)])


class TerminalGating(unittest.TestCase):
    def check_run(self, plan, expected):
        saved=[]
        probes=[]
        class Stub:
            def __init__(self):
                self.c=SimpleNamespace(ports={i:i+9000 for i in c.VOTERS},tls=False)
                self.args=SimpleNamespace(out=Path("never-opened-offline-fixture"))
            def emit(self,kind,**fields):
                pass
            def run(self):
                for kind in plan:
                    if kind=="fail":
                        raise RuntimeError("original gate failure")
                    self.emit(kind)
        driver=SimpleNamespace(
            Replicated=Stub,
            failures=SimpleNamespace(write_private_json=lambda path,value:saved.append(value)),
        )
        def probe(_,i,validator):
            probes.append(i)
            return {"voter":i,"outcome":"not-running"}
        c.attach_terminal_capture(driver,lambda *_:None)
        with mock.patch.object(c,"_probe",side_effect=probe):
            if "fail" in plan:
                with self.assertRaisesRegex(RuntimeError,"original gate failure"):
                    Stub().run()
            else:
                Stub().run()
        self.assertEqual(sorted(probes),list(c.VOTERS) if expected else [])
        self.assertEqual([x["reason"] for x in saved],[expected] if expected else [])
        if expected:
            self.assertFalse(saved[0]["inside_timed_load"])
            self.assertTrue(saved[0]["no_retry"])

    def test_no_periodic_status_capture(self):
        self.check_run(("sample","sample","op"),None)

    def test_failure_after_end_does_not_repeat_terminal_probe(self):
        self.check_run(("sample","window","sample","fail"),"timed-window-ended-before-cold-restart")

    def test_early_failure_has_one_capture_and_stays_failure(self):
        self.check_run(("sample","fail"),"strict-failure-before-disposal")


if __name__=="__main__":
    unittest.main(verbosity=2)

