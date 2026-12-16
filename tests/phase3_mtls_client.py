"""Defensive checks under Python's standard unittest runner, including -O."""
from pathlib import Path
import math
import os
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "sdk" / "python"))
from titan_mtls import Endpoint, Client, ProtocolError, OutcomeUnknown, Rejected, _credential, _params, _decode, OUTPUT


class AuthTests(unittest.TestCase):
    def test_bad_endpoint(self):
        for addr, port, name, pin in [
            ("loopback.invalid", 9411, "localhost", "1"*64),
            ("127.0.0.1", True,"localhost", "1"*64),
            ("127.0.0.1", 9411, "", "1"*64),
            ("127.0.0.1", 9411, "localhost", "a" * 63),
            ("127.0.0.1", 9411, "localhost", "x" * 64),
        ]:
            with self.assertRaises(ValueError):
                Endpoint(addr, port, name, pin)

    def test_token_is_one_line(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "token"
            for bad in (b"secret", b"!" * 257, b"a" * 20 + b"\nextra", b"a "*20):
                path.write_bytes(bad)
                path.chmod(0o600)
                with self.assertRaises(ValueError):
                    _credential(path)
            path.write_bytes(b"a" * 64 + b"\r\n")
            self.assertEqual(_credential(path), "a" * 64)
            if os.name == "posix":
                path.chmod(0o640)
                with self.assertRaises(PermissionError):
                    _credential(path)

    def test_bad_params(self):
        for value in (math.inf, math.nan, 2**63, [], {}):
            with self.assertRaises(ValueError):
                _params([value])

    def test_fail_incomplete_frames(self):
        for raw in (b"", b'{"ok":true}', b'{"ok":1}\n', b'{"ok":true,"ok":false}\n',
                    b'{"ok":true,"result":{"v":1e9999}}\n', b'{"ok":true,"n":NaN}\n',
                    b'{"ok":true,"x":"\xff"}\n', b'x' * OUTPUT + b"\n"):
            with self.assertRaises(ProtocolError):
                _decode(raw)

    def test_quorum_confirmation(self):
        command = {"type":"query"}
        ok = {"ok":True,"result":{},"term":1,"index":3,"read_path":"quorum"}
        self.assertEqual(Client._validate(command,ok),ok)
        for changes in ({"read_path":"sql"}, {"term":True}, {"index":-1}, {"result":None}):
            with self.assertRaises(ProtocolError):
                Client._validate(command, {**ok, **changes})

    def test_do_not_retry_uncertain_sql(self):
        command = {"type":"sql","request_id":"private-id"}
        for code in ("TIMEOUT", "LEADERSHIP_CHANGED", "RESPONSE_TOO_LARGE", "unknown", []):
            with self.assertRaises(OutcomeUnknown) as caught:
                Client._validate(command, {"ok":False,"code":code,"error":"private-sql"})
            self.assertEqual(caught.exception.request_id,"private-id")
            self.assertNotIn("private", str(caught.exception))
        with self.assertRaises(Rejected) as caught:
            Client._validate(command, {"ok":False,"code":"NOT_LEADER","leader_id":2})
        self.assertEqual(caught.exception.leader_id,2)


if __name__ == "__main__":
    unittest.main(verbosity=2)
