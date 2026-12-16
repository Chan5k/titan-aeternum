"""Exercise the actual Python JSON-line framing with scripted sockets."""

from contextlib import redirect_stderr, redirect_stdout
import io
import json
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
import titan_client as titan

TOKEN = "r1.178." + "a05f" * 8
STATEMENT = "UPDATE tally SET n = n + ?"
PARAMS = [12]
SUCCESS = {"ok": True, "result": {"affected": 1}}
EXPIRED = {"ok": False, "code": "REQUEST_EXPIRED", "error": "Valid-through index passed"}


class FakeConnection:
    def __init__(self, response, packets, addr):
        self.raw = (json.dumps(response).encode() + b"\n"
                    if isinstance(response, dict) else response)
        self.packets = packets
        self.addr = addr

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def settimeout(self, _):
        pass

    def sendall(self, packet):
        self.packets.append((self.addr, packet))

    def makefile(self, mode):
        assert mode == "rb"
        if isinstance(self.raw, Exception):
            raise self.raw
        return io.BytesIO(self.raw)


class GuardedSqlClient(unittest.TestCase):
    def setUp(self):
        self.client = titan.Client(token="test-auth")
        self.packets = []
        self.responses = iter(())
        guard = patch.object(titan.socket, "create_connection", self.connect)
        guard.start()
        self.addCleanup(guard.stop)

    def connect(self, addr, timeout):
        self.assertEqual(addr[0], titan.ADDR)
        self.assertEqual(timeout, self.client.timeout)
        return FakeConnection(next(self.responses), self.packets, addr)

    def test_exact_packet_survives_lost_reply_redirect_and_leader_change(self):
        self.responses = iter([b"", {"ok": False, "code": "NOT_LEADER", "leader_id": 3},
                               b"{\n", {"ok": False, "code": "LEADERSHIP_CHANGED"}, SUCCESS])
        with patch.object(titan.uuid, "uuid4", side_effect=AssertionError("unexpected mint")):
            result = self.client.sql(STATEMENT, PARAMS, guarded_request_id=TOKEN)
        self.assertEqual(result, SUCCESS["result"])
        self.assertEqual(self.client.leader, 5)
        self.assertEqual([x[0][1] for x in self.packets], list(range(titan.PORT_BASE + 1, titan.PORT_BASE + 6)))
        only_packet = {
            "type": "sql", "sql": STATEMENT, "params": PARAMS,
            "guarded_request_id": TOKEN, "token": "test-auth",
        }
        self.assertEqual([json.loads(x[1]) for x in self.packets], [only_packet] * 5)
        self.assertTrue(all(x[1] == self.packets[0][1] and x[1].endswith(b"\n") for x in self.packets))

    def test_expiry_is_terminal_even_after_an_ambiguous_attempt(self):
        self.responses = iter([OSError("response lost"), EXPIRED, SUCCESS])
        with self.assertRaises(titan.RequestExpiredError) as failure:
            self.client.sql(STATEMENT, PARAMS, guarded_request_id=TOKEN)
        self.assertEqual(failure.exception.code, "REQUEST_EXPIRED")
        self.assertEqual(failure.exception.guarded_request_id, TOKEN)
        self.assertEqual(failure.exception.response, EXPIRED)
        self.assertIn("prior attempt may have committed", str(failure.exception))
        self.assertEqual(len(self.packets), 2)
        self.assertEqual(self.packets[0][1], self.packets[1][1])

    def test_expiry_is_terminal_at_pinned_voter(self):
        self.responses = iter([EXPIRED, SUCCESS])
        with self.assertRaises(titan.RequestExpiredError) as failure:
            self.client.sql(STATEMENT, PARAMS, guarded_request_id=TOKEN, node=2)
        self.assertEqual(failure.exception.response, EXPIRED)
        self.assertEqual(len(self.packets), 1)
        self.assertEqual(self.packets[0][0][1], titan.PORT_BASE + 2)

    def test_pinned_server_ambiguity_preserves_token_and_reply_without_retry(self):
        for code in ("TIMEOUT", "LEADERSHIP_CHANGED"):
            with self.subTest(code=code):
                self.packets.clear()
                ambiguous = {"ok": False, "code": code, "error": "Commit unconfirmed", "leader_id": 3}
                self.responses = iter([ambiguous, ambiguous, SUCCESS])
                with self.assertRaises(titan.GuardedRequestUncertainError) as failure:
                    self.client.sql(STATEMENT, PARAMS, guarded_request_id=TOKEN, node=2)
                self.assertEqual(len(self.packets), 1)
                self.assertEqual(failure.exception.guarded_request_id, TOKEN)
                self.assertEqual(failure.exception.response, ambiguous)
                self.assertEqual(failure.exception.code, code)
                self.assertIn("do not mint a replacement", str(failure.exception))
                with self.assertRaises(titan.TitanError) as legacy:
                    self.client.sql(STATEMENT, PARAMS, request_id="legacy", node=2)
                self.assertIs(type(legacy.exception), titan.TitanError)
                self.assertEqual(legacy.exception.response, ambiguous)
                self.assertEqual(len(self.packets), 2)

    def test_pinned_voter_unknown_can_be_retried_verbatim_by_caller(self):
        self.responses = iter([b"", SUCCESS])
        with patch.object(titan.uuid, "uuid4", side_effect=AssertionError("unexpected mint")):
            with self.assertRaises(titan.GuardedRequestUncertainError) as failure:
                self.client.sql(STATEMENT, PARAMS, guarded_request_id=TOKEN, node=1)
            self.assertIsInstance(failure.exception, TimeoutError)
            self.assertEqual(failure.exception.guarded_request_id, TOKEN)
            self.assertIn("do not mint a replacement", str(failure.exception))
            self.assertEqual(len(self.packets), 1)
            response = self.client.sql(STATEMENT, PARAMS,
                                       guarded_request_id=failure.exception.guarded_request_id, node=2)
        self.assertEqual(response, SUCCESS["result"])
        self.assertEqual(self.packets[0][1], self.packets[1][1])

    def test_retry_budget_exhaustion_preserves_original_id(self):
        self.responses = iter([{"ok": False, "code": "TIMEOUT"}])
        with patch.object(titan.time, "monotonic", side_effect=[0, 0, 0, 1, 1]), \
             patch.object(titan.time, "sleep"):
            with self.assertRaises(titan.GuardedRequestUncertainError) as failure:
                self.client.sql(STATEMENT, PARAMS, guarded_request_id=TOKEN, retry_for=1)
        self.assertEqual(failure.exception.guarded_request_id, TOKEN)
        self.assertEqual(len(self.packets), 1)

    def test_validation_never_sends_or_mints(self):
        nonce = "0" * 32
        invalid = [True, 123, "", "r2.1." + nonce, "r1.+1." + nonce,
                   "r1.-1." + nonce, "r1.01." + nonce, "r1.\u0661." + nonce,
                   "r1.18446744073709551616." + nonce, TOKEN + "\n",
                   TOKEN.upper(), TOKEN[:-1], TOKEN + "a"]
        with patch.object(titan.uuid, "uuid4", side_effect=AssertionError("unexpected mint")):
            for candidate in invalid:
                with self.subTest(candidate=candidate), self.assertRaises(ValueError):
                    self.client.sql(STATEMENT, PARAMS, guarded_request_id=candidate, node=1)
            for options in ({"request_id": "legacy"}, {"request_id": ""}, {"tx": "session"}):
                with self.subTest(options=options), self.assertRaises(ValueError):
                    self.client.sql(STATEMENT, PARAMS, guarded_request_id=TOKEN, node=1, **options)
        self.assertEqual(self.packets, [])

    def test_mint_is_explicit_and_uses_absolute_index(self):
        largest = (1 << 64) - 1
        self.assertRegex(titan.mint_guarded_request_id(0), r"^r1\.0\.[0-9a-f]{32}$")
        self.assertRegex(titan.mint_guarded_request_id(largest), r"^r1\.18446744073709551615\.[0-9a-f]{32}$")
        for value in (True, -1, largest + 1, 1.5, "12", None):
            with self.subTest(value=value), self.assertRaises(ValueError):
                titan.mint_guarded_request_id(value)
        self.assertEqual(self.packets, [])

    def test_legacy_requests_keep_existing_wire_and_timeout(self):
        self.responses = iter([OSError("lost"), SUCCESS, SUCCESS, OSError("legacy-original")])
        with patch.object(titan.uuid, "uuid4") as mock_uuid:
            mock_uuid.return_value.hex = "existing-auto-id"
            self.assertEqual(self.client.sql(STATEMENT, PARAMS, tx="tx1"), SUCCESS["result"])
            mock_uuid.assert_called_once_with()
            self.assertEqual(self.client.sql(STATEMENT, PARAMS, request_id="caller-id", node=1), SUCCESS["result"])
            mock_uuid.assert_called_once_with()
        auto_packet = {"type":"sql", "sql":STATEMENT, "params":PARAMS,
                       "request_id":"existing-auto-id", "tx":"tx1", "token":"test-auth"}
        self.assertEqual(json.loads(self.packets[0][1]), auto_packet)
        self.assertEqual(self.packets[0][1], self.packets[1][1])
        self.assertEqual(json.loads(self.packets[2][1]), {
            "type":"sql", "sql":STATEMENT, "params":PARAMS, "request_id":"caller-id", "token":"test-auth",
        })
        with self.assertRaisesRegex(OSError, "legacy-original") as failure:
            self.client.sql(STATEMENT, PARAMS, request_id="caller-id", node=1)
        self.assertIs(type(failure.exception), OSError)
        self.assertEqual(len(self.packets), 4)

    def test_cli_rejects_mixed_ids_and_uses_guarded_on_the_wire(self):
        with patch.object(sys, "argv",
                          ["titan_client.py", "sql", STATEMENT, "--request-id", "legacy", "--guarded-request-id", TOKEN]):
            with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as failure:
                titan.main()
            self.assertEqual(failure.exception.code, 2)
        self.assertEqual(self.packets, [])
        self.responses = iter([SUCCESS])
        with patch.object(sys, "argv", ["titan_client.py", "sql", STATEMENT, "--params", "[12]", "--guarded-request-id", TOKEN]), \
             patch.object(titan, "Client", return_value=self.client), redirect_stdout(io.StringIO()) as out:
            titan.main()
        self.assertEqual(json.loads(out.getvalue()), SUCCESS["result"])
        self.assertEqual(json.loads(self.packets[0][1])["guarded_request_id"], TOKEN)
        self.assertNotIn("request_id", json.loads(self.packets[0][1]))


if __name__ == "__main__":
    unittest.main()

