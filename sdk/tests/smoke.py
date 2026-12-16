"""Run using python -B sdk/tests/smoke.py [--live] from the project root."""
from __future__ import annotations

import sys
import unittest
import uuid
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools"))
from titan_client import Client, TitanError

SQL = "SELECT $1 AS answer, $2 AS label, $3 AS missing"
PARAMS = [42, "TITAN's ✓\nread", None]
LIVE = "--live" in sys.argv


class ClientTests(unittest.TestCase):
    def setUp(self):
        # Offline tests never load credentials or open a socket.
        self.client = Client(token="unused")

    def test_redirect_timeout_and_leader_cache(self):
        err = {"ok": False, "code": "NOT_LEADER", "leader_id": 3}
        success = {"ok": True, "result": {"rows": [PARAMS]}}
        with patch.object(self.client, "request",
                          side_effect=[err, TimeoutError(), success, success]) as rpc:
            self.assertEqual(self.client.sql(SQL, PARAMS)["rows"], [PARAMS])
            self.client.sql(SQL, PARAMS)
        calls = rpc.call_args_list
        self.assertEqual(calls[0].args[0], 1)
        self.assertEqual(calls[-1].args[0], calls[-2].args[0])
        sent = [call.args[1] for call in calls]
        self.assertEqual(sent[:3], [sent[0]] * 3)
        self.assertTrue(sent[0]["request_id"])
        self.assertNotEqual(sent[0]["request_id"], sent[-1]["request_id"])
        self.assertEqual(sent[0]["params"], PARAMS)

    def test_invalid_parameters_do_not_open_a_socket(self):
        cycle = []
        cycle.append(cycle)
        with patch("titan_client.socket.create_connection") as connect:
            for value in (float("nan"), float("inf"), float("-inf"), cycle):
                with self.assertRaises(ValueError):
                    self.client.sql(SQL, [value], retry_for=0.1)
            connect.assert_not_called()

    def test_logical_error_is_not_retried(self):
        with patch.object(self.client, "request", return_value={"ok": False, "code": "SQL_ERROR"}) as rpc:
            with self.assertRaises(TitanError) as caught:
                self.client.sql(SQL, [])
            self.assertEqual(caught.exception.code, "SQL_ERROR")
            rpc.assert_called_once()

    def test_transaction_scope(self):
        for fail in (True, False):
            with self.subTest(fail=fail), patch.object(self.client, "sql") as execute:
                def work():
                    with self.client.transaction() as tx:
                        tx.sql(SQL, PARAMS)
                        if fail:
                            raise ValueError("application error")
                if fail:
                    with self.assertRaisesRegex(ValueError, "application error"):
                        work()
                else:
                    work()
                calls = execute.call_args_list
                self.assertEqual([c.args[0] for c in calls], ["BEGIN", SQL, "ROLLBACK" if fail else "COMMIT"])
                self.assertTrue(calls[0].kwargs["tx"])
                self.assertEqual(len({c.kwargs["tx"] for c in calls}), 1)

    @unittest.skipUnless(LIVE, "requires --live and a stable local cluster")
    def test_live(self):
        client = Client()
        states = {n: client.status(n) for n in range(1, 6)}
        for node, status in states.items():
            self.assertEqual(status["id"], node)
        leaders = [n for n, state in states.items() if state["role"] == "leader"]
        self.assertEqual(len(leaders), 1)
        leader = leaders[0]
        self.assertEqual({state["leader_id"] for state in states.values()}, {leader})
        follower = next(n for n, state in states.items() if state["role"] == "follower")
        key = uuid.uuid4().hex
        with self.assertRaises(TitanError) as caught:
            client.sql(SQL, PARAMS, request_id=key, node=follower)
        self.assertEqual(caught.exception.code, "NOT_LEADER")
        self.assertEqual(caught.exception.response.get("leader_id"), leader)
        client.leader = follower
        result = client.sql(SQL, PARAMS, request_id=key)
        self.assertEqual(result["columns"], ["answer", "label", "missing"])
        self.assertEqual(result["rows"], [PARAMS])
        self.assertEqual(client.leader, leader)
        print(f"Python: follower {follower} -> leader {leader}; bound values verified")


if __name__ == "__main__":
    if LIVE:
        sys.argv.remove("--live")
    unittest.main(verbosity=2)
