"""Synthetic verifier controls only. Never starts any process or opens a socket."""
from copy import deepcopy
import unittest

from verify import BASE, PINS, QUERY, guarded, image, self_hashes, verify


def fixture():
    # Entirely synthetic transcript. The expected rows and frontiers below are
    # a second literal specification, not extracted from the driver or SQLite.
    evs = []

    def ev(k, **kw):
        evs.append(dict(kind=k, at=(len(evs)+1)*100, **kw))

    def read(leader, term, index, model):
        return dict(voter=leader, request=QUERY, term=term, index=index,
                    read_path="quorum", rows=[list(r) for r in model])

    def write(leader, term, index, req):
        return dict(voter=leader, term=term, index=index, affected=1, request=req)

    def cut(leader, term, index, model, members=(1,2,3,4,5)):
        return dict(read=read(leader, term, index, model),
                    voters=[dict(id=i, term=term, commit=index, applied=index, last=index,
                                 role="leader" if i == leader else "follower", hash=image(model),
                                 hash_error=None, pipeline=True, incremental=True) for i in members])

    def mixed(phase, voter, term, prior, req, read_index, model):
        a = len(evs)*100
        ev(phase, reader=read(voter, term, read_index, model)|dict(start=a+2, sent=a+5, end=a+9),
           writer=write(voter, term, prior+1, req)|dict(start=a+1, sent=a+6, end=a+11))

    ev("begin", schema=1, voters=5, pipeline=True, tls=False, binary_sha256=BASE, sources=PINS,
       **self_hashes())
    ev("seed", leader=3, term=2, index=4)
    mixed("before",3,2,4,guarded(4,1,1,2),4,((1,0),(2,0),(3,0)))
    mixed("before",3,2,5,guarded(5,2,1,3),6,((1,5),(2,0),(3,0)))
    mixed("before",3,2,6,guarded(6,3,1,5),7,((1,10),(2,0),(3,0)))
    ev("all_before", **cut(3,2,7,((1,10),(2,0),(3,0))))
    ev("discarded_response", target=3, request=guarded(7,40,2,17), read_response=False,
       **cut(3,2,8,((1,10),(2,17),(3,0))))
    ev("minority_staged", target=3, request=guarded(8,41,3,19), term=2, commit=8, applied=8,
       role="leader", pending=1, no_application_bytes=True,
       links=[{"id":i,"in":True,"out":True} for i in (1,2,4,5)],
       entry={"index":9,"term":2,"kind":"UPDATE","committed":False})
    ev("stopped", voter=3, exit_code=-9)
    ev("elected", leader=4, term=3, entry={"index":9,"term":3,"kind":"noop","committed":True})
    ev("reconciled", **cut(4,3,9,((1,10),(2,17),(3,0)),(1,2,4,5)))
    ev("one_retry", **write(4,3,10,guarded(8,41,3,19)))
    mixed("after",4,3,10,guarded(10,10,1,7),11,((1,17),(2,17),(3,19)))
    mixed("after",4,3,11,guarded(11,11,1,11),11,((1,17),(2,17),(3,19)))
    mixed("after",4,3,12,guarded(12,12,1,13),13,((1,41),(2,17),(3,19)))
    ev("survivors", **cut(4,3,13,((1,41),(2,17),(3,19)),(1,2,4,5)))
    ev("restarted", voter=3)
    ev("all_after", **cut(4,3,13,((1,41),(2,17),(3,19))))
    ev("complete")
    return deepcopy(evs)


class Gate(unittest.TestCase):
    def test_digest_matches_preexisting_native_observation(self):
        # From previously completed planned-redirect-5.events.jsonl at index 6.
        self.assertEqual(image([[1, 18]]),
                         "6e9e9eea7d76d828ebf7c91024b27167db539a332a2b6203800d12ea87c6970d")

    def test_synthetic_valid_control_and_prefix_decision(self):
        a = fixture()
        result = verify(a)
        self.assertEqual(result["final_rows"], [[1,41],[2,17],[3,19]])
        self.assertEqual(result["logical_image_comparisons"], 23)
        self.assertFalse(result["strict_soak_qualified"])
        self.assertEqual(result["discarded_committed_write_retries"], 0)
        self.assertEqual(verify(a[:11], prefix=True),
                         dict(request=guarded(8,41,3,19), leader=4, term=3, next_index=10))

    def test_corrupted_capture_rejected(self):
        cases = {
            "wrong_native_input": (0, "binary_sha256", "0"*64),
            "wrong_driver": (0, "driver_sha256", "0"*64),
            "old_read_stale": (2, "reader.index", 3),
            "before_read_not_quorum": (2, "reader.read_path", "local"),
            "before_guard_lost": (3, "writer.affected", 0),
            "no_overlap": (3, "reader.end", 303),
            "false_commit_discarded": (6, "read.rows.1.1", 0),
            "discarded_consumed": (6, "read_response", True),
            "staged_committed": (7, "entry.committed", True),
            "staged_reply_present": (7, "no_application_bytes", False),
            "minority_not_isolated": (7, "links.0.out", False),
            "wrong_cut": (8, "voter", 5),
            "not_higher_term": (9, "term", 2),
            "not_same_index": (9, "entry.index", 10),
            "reconciliation_not_quorum": (10, "read.read_path", "local"),
            "reconciled_absent_looks_committed": (10, "read.rows.2.1", 19),
            "reconciliation_image_wrong": (10, "voters.0.hash", "0"*64),
            "retry_as_new_id": (11, "request.guarded_request_id", "r1.72."+"0"*32),
            "retry_changes_payload": (11, "request.params.0", 18),
            "writer_routed_to_dead_node": (12, "writer.voter", 3),
            "invented_read": (13, "reader.rows.0.1", 99),
            "premature_rejoin": (15, "voters.0.id", 3),
            "wrong_final_voter_image": (17, "voters.4.hash", "0"*64),
            "missing_restart": (16, "kind", "skip"),
            "noncompletion": (18, "kind", "failed"),
        }
        for label,(i,path,value) in cases.items():
            with self.subTest(label=label):
                a = fixture()
                obj = a[i]
                parts = path.split(".")
                for k in parts[:-1]:
                    obj = obj[int(k) if isinstance(obj, list) else k]
                obj[int(parts[-1]) if isinstance(obj, list) else parts[-1]] = value
                with self.assertRaises((ValueError, KeyError)):
                    verify(a)

    def test_never_return_retry_decision_without_exact_prefix(self):
        a = fixture()
        for bad in (a[:10], a[:12]):
            with self.assertRaises(ValueError):
                verify(bad, prefix=True)
        a[10]["read"]["rows"][2][1] = 19
        with self.assertRaises(ValueError):
            verify(a[:11], prefix=True)

    def test_missing_and_duplicate_operation_rejected(self):
        a = fixture()
        for bad in (a[:18], a[:11]+a[12:], a[:12]+[a[11]]+a[12:]):
            with self.assertRaises(ValueError):
                verify(bad)


if __name__ == "__main__":
    unittest.main()
