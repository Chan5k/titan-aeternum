"""Small synthetic histories for failure modes. No native test claims."""
import unittest
from copy import deepcopy

from verify import ADD, CREATE, INSERT, SNAPSHOT, Invalid, Model, identical, pairs, verify


def seed():
    # The SHA is a known-answer vector for the three published Raft fixture rows,
    # not supplied to the model. The remainder is a synthetic 1-voter history.
    rows = [[1, 0, "alpha"], [2, 0, "beta"], [3, 0, "gamma"]]
    history = [dict(kind="run", voter_count=1), dict(kind="election", index=1, term=1)]
    for i, values in enumerate([[], *rows], 1):
        affected = int(i > 1)
        plan = dict(actual_rows=affected, detail="ledger", estimated_cost=None, estimated_rows=None,
                    id=0, operator="Insert" if affected else "Create Table", parent=None)
        result = dict(affected=affected, rows=[], columns=[], plan=[plan])
        req = dict(type="sql", sql=INSERT if affected else CREATE, params=values)
        if affected:
            req["guarded_request_id"] = f"r1.15.{i:032x}"
        history.append(dict(kind="op", label="test", batch=i, seq=i, outcome="ack",
                            start_ns=10*i, end_ns=10*i+2, request=req,
                            response=dict(ok=True, index=i+1, term=1, result=result)))
    history.append(dict(kind="op", label="snapshot", batch=5, seq=5, outcome="ack",
                        start_ns=50, end_ns=52, request=dict(type="query", sql=SNAPSHOT),
                        response=dict(ok=True, index=5, term=1, read_path="quorum",
                                      result=dict(rows=deepcopy(rows), columns=["id", "balance", "tag"], affected=0))))
    history.append(dict(kind="complete", operations=5, applied_index=5, deduplicated=0,
                        data_sha256="7328edcc69daa37ff73f750c54b05cca381a9e4c3c6e45a3ef5ae5d0a8d8a374"))
    return history


class TranscriptTests(unittest.TestCase):
    def test_seed(self):
        self.assertEqual(verify(seed())["counts"]["new_receipts"], 3)

    def test_incomplete_or_concatenated(self):
        h = seed()
        for bad in ([], h[:-1], h[1:], h + h):
            with self.assertRaises(Invalid):
                verify(bad)

    def test_invalid_claims(self):
        for path, replacement, reason in [
            ((3, "response", "index"), 2, "SQL index"),
            ((3, "outcome"), "ambiguous", "unwitnessed"),
            ((3, "request", "guarded_request_id"), "r1.02." + "a"*32, "invalid guarded"),
            ((3, "request", "guarded_request_id"), "r1.2." + "a"*32, "SQL/receipt result"),
            ((3, "request", "params", 0), False, "invalid parameters"),
            ((3, "request", "sql"), "ATTACH DATABASE 'file' AS other", "unsupported SQL"),
            ((3, "request", "token"), "unexpected", "unknown wire fields"),
            ((3, "start_ns"), 10, "batch timing"),
            ((4, "seq"), 2, "operation gap"),
            ((5, "response", "result", "affected"), 2, "SQL/receipt result"),
            ((5, "response", "result", "plan", 0, "detail"), "wrong", "SQL/receipt result"),
            ((6, "response", "result", "rows", 0, 0), True, "incorrect visible"),
            ((6, "response", "read_path"), "stale", "non-quorum read"),
            ((6, "response", "index"), 4, "stale or future"),
            ((7, "data_sha256"), "0"*64, "logical image digest"),
            ((7, "deduplicated"), 1, "deduplication counter"),
        ]:
            with self.subTest(path=path):
                history = seed()
                node = history
                for field in path[:-1]:
                    node = node[field]
                if not isinstance(node, dict) or path[-1] in node:
                    self.assertFalse(identical(node[path[-1]], replacement))
                node[path[-1]] = replacement
                with self.assertRaisesRegex(Invalid, reason):
                    verify(history)

    def test_duplicate_field(self):
        with self.assertRaisesRegex(Invalid, "duplicate JSON key"):
            pairs([("ok", False), ("ok", True)])

    def test_legal_overlap_and_forbidden_inversion(self):
        h = seed()
        h[4]["batch"], h[5]["batch"], h[6]["batch"] = 2, 3, 4
        h[3]["response"]["index"], h[4]["response"]["index"] = 4, 3
        with self.assertRaisesRegex(Invalid, "real-time inversion"):
            verify(h)
        h[4]["start_ns"] = h[3]["start_ns"] + 1
        self.assertEqual(verify(h)["applied"], 5)

    def test_missing_majority(self):
        history = seed()
        history[0]["voter_count"] = 3
        history[1]["leader"] = 1
        for op in history[2:-1]:
            op["voter"] = 1
        history.insert(-1, dict(kind="frontier", seqof=5, voters=[dict(id=1)]))
        with self.assertRaisesRegex(Invalid, "incomplete or duplicate voter"):
            verify(history)


class GuardTests(unittest.TestCase):
    def setUp(self):
        self.m = Model()
        self.addCleanup(self.m.close)
        self.m.execute(None, CREATE, [], 2)
        self.m.execute(None, INSERT, [1, 0, "x"], 3)

    def add(self, index, nonce, deadline, delta=1):
        req = dict(sql=ADD, guarded_request_id=f"r1.{deadline}.{nonce:032x}")
        return self.m.apply(req, ADD, [delta, 1], index)

    def test_fifo_matching_does_not_refresh(self):
        for i in range(4, 132):
            self.assertTrue(self.add(i, i, i)["ok"])
        self.assertTrue(self.add(132, 4, 4)["ok"])
        self.assertEqual(self.add(133, 4, 4, 42)["code"], "REQUEST_ID_CONFLICT")
        self.assertTrue(self.add(134, 134, 134)["ok"])
        self.assertEqual(self.add(135, 4, 4)["code"], "REQUEST_EXPIRED")
        self.assertTrue(self.add(136, 5, 5)["ok"])
        self.assertEqual(self.m.db.execute("SELECT balance FROM ledger").fetchone(), (129,))

    def test_deadline_boundary(self):
        self.assertEqual(self.add(4, 1, 132)["code"], "REQUEST_ID_WINDOW_TOO_FAR")
        self.assertTrue(self.add(5, 1, 132)["ok"])
        self.assertEqual(self.add(6, 2, 5)["code"], "REQUEST_EXPIRED")
        self.assertEqual(len(self.m.receipts), 1)

    def test_rejections_cached_across_changed_unique_owner(self):
        req = dict(sql=INSERT, guarded_request_id=f"r1.4.{1:032x}")
        result = self.m.apply(req, INSERT, [2, 7, "x"], 4)
        self.assertEqual(result["code"], "SQL_ERROR")
        self.m.db.execute("DELETE FROM ledger WHERE id=1")
        self.assertEqual(self.m.apply(req, INSERT, [2, 7, "x"], 5), result)
        self.assertEqual(self.m.db.execute("SELECT count(*) FROM ledger").fetchone(), (0,))

    def test_private_tx_isolation(self):
        for end, expected in (("ROLLBACK", 0), ("COMMIT", 7)):
            start = 4 if end == "ROLLBACK" else 7
            self.m.execute("writer", "BEGIN", [], start)
            self.m.execute("writer", ADD, [7, 1], start+1)
            self.assertEqual(self.m.db.execute("SELECT balance FROM ledger").fetchone(), (0,))
            self.assertEqual(self.m.tx_db.execute("SELECT balance FROM ledger").fetchone(), (7,))
            self.m.execute("writer", end, [], start+2)
            self.assertEqual(self.m.db.execute("SELECT balance FROM ledger").fetchone(), (expected,))


if __name__ == "__main__":
    unittest.main()
