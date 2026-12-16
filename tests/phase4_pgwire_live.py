"""Independent PG packet client + temporary TLS gateway + five private native voters."""
import argparse
import base64
import hashlib
import hmac
import json
import os
from pathlib import Path
import secrets
import socket
import ssl
import struct
import subprocess
import sys
import tempfile
import time
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools"))
import titan_client
from phase2_native import Native, local_scope

T = unittest.TestCase()
b64 = base64.b64encode


def event(name, **kwargs):
    print(json.dumps({"check": name, **kwargs}), flush=True)


def num(n):
    return struct.pack(">i", n)


def text(value):
    return value.encode() + b"\x00"


def block(data):
    return num(len(data) + 4) + data


def startup():
    return block(num(196608) + b"user\0titan\0database\0titan\0\0")


def connect(port, ca):
    sock = socket.create_connection(("127.0.0.1", port), timeout=12)
    sock.sendall(block(num(80877103)))
    T.assertEqual(sock.recv(1), b"S")
    return ssl.create_default_context(cafile=str(ca)).wrap_socket(sock, server_hostname="127.0.0.1")


class Client:
    def __init__(self, port, cert):
        self.socket = connect(port, cert)
        self.stream = self.socket.makefile("rb")
        self.port = port

    def close(self):
        self.stream.close()
        self.socket.close()

    def send(self, kind, data=b""):
        self.socket.sendall(kind + block(data))

    def message(self, expect=None):
        kind = self.stream.read(1)
        if not kind:
            raise EOFError("unexpected disconnect")
        n = struct.unpack(">i", self.stream.read(4))[0] - 4
        T.assertTrue(0 <= n < 16 * 1024**2)
        data = self.stream.read(n)
        T.assertEqual(n, len(data))
        if expect:
            T.assertEqual(kind, expect, repr(data[:180]))
        return kind, data

    def authenticate(self, password, wrong=False):
        self.socket.sendall(startup())
        T.assertEqual(self.message(b"R")[1], num(10) + b"SCRAM-SHA-256\0\0")
        nonce = b64(os.urandom(18))
        bare = b"n=,r=" + nonce
        initial = b"y,," + bare
        self.send(b"p", b"SCRAM-SHA-256\0" + num(len(initial)) + initial)
        challenge = self.message(b"R")[1]
        T.assertEqual(challenge[:4], num(11))
        items = dict(s.split(b"=", 1) for s in challenge[4:].split(b","))
        T.assertTrue(items[b"r"].startswith(nonce) and len(items[b"r"]) > len(nonce))
        count = int(items[b"i"])
        T.assertGreaterEqual(count, 4096)
        salt = base64.b64decode(items[b"s"])
        secret = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, count)
        def sign(key, message):
            return hmac.new(key, message, hashlib.sha256).digest()
        final = b"c=eSws,r=" + items[b"r"]
        payload = b",".join([bare, challenge[4:], final])
        key = sign(secret, b"Client Key")
        signature = sign(hashlib.sha256(key).digest(), payload)
        proof = (int.from_bytes(key, "big") ^ int.from_bytes(signature, "big")).to_bytes(32, "big")
        self.send(b"p", final + b",p=" + b64(proof))
        if wrong:
            T.assertIn(b"C28P01\0", self.message(b"E")[1])
            return
        server = b64(sign(sign(secret, b"Server Key"), payload))
        T.assertEqual(self.message(b"R")[1], num(12) + b"v=" + server)
        T.assertEqual(self.message(b"R")[1], num(0))
        settings = {}
        while True:
            kind, data = self.message()
            if kind == b"K":
                self.cancel_key = data
                break
            T.assertEqual(kind, b"S")
            key, value, _ = data.decode().split("\0")
            settings[key] = value
        T.assertEqual(self.message(b"Z")[1], b"I")
        event("TLS-SCRAM", tls=self.socket.version(), server=settings["server_version"],
              iterations=count, verified_server_signature=True)

    def replies(self, expected, state=b"I", err=None):
        replies = []
        while True:
            kind, payload = self.message()
            if kind == b"Z":
                T.assertEqual(payload, state)
                break
            replies.append((kind, payload))
        T.assertEqual(b"".join(k for k, _ in replies), expected, str(replies)[:500])
        if err:
            T.assertIn(b"C" + err + b"\0", dict(replies)[b"E"])
        return [r[1] for r in replies]

    def query(self, sql, *args, **kwargs):
        self.send(b"Q", text(sql))
        return self.replies(*args, **kwargs)

    def cancel(self):
        with socket.create_connection(("127.0.0.1", self.port), timeout=5) as cancel:
            cancel.sendall(block(num(80877102) + self.cancel_key))
            T.assertEqual(cancel.recv(1), b"")


def named(c):
    # Parse, describe-before-bind, binary parameter and binary result, portal
    # suspension, two Execute messages and both Close kinds, all over TLS.
    c.send(b"P", b"lookup\0SELECT id,label FROM assets WHERE id > $1 ORDER BY id\0\0\1" + num(20))
    c.send(b"D", b"Slookup\0")
    c.send(b"B", b"cursor\0lookup\0\0\1\0\1\0\1" + num(8) + bytes(8) + b"\0\1\0\1")
    c.send(b"D", b"Pcursor\0")
    c.send(b"E", b"cursor\0" + num(1))
    c.send(b"H")
    for tag in [b"1", b"t", b"T", b"2", b"T"]:
        payload = c.message(tag)[1]
        if tag == b"t":
            T.assertEqual(payload, b"\0\1" + num(20))
    expected = b"\0\2" + num(8) + struct.pack(">q", 1) + num(1) + b"a"
    T.assertEqual(c.message(b"D")[1], expected)
    c.message(b"s")
    c.send(b"E", b"cursor\0" + num(0))
    c.send(b"C", b"Pcursor\0")
    c.send(b"C", b"Slookup\0")
    c.send(b"S")
    rest = c.replies(b"DC33")
    T.assertEqual(rest[1], b"SELECT 2\0")
    T.assertEqual(rest[0], b"\0\2" + num(8) + struct.pack(">q", 2) + num(-1))


def extended(c, native):
    c.send(b"P", b"add\0INSERT INTO assets VALUES ($1,$2)\0\0\0")
    raw = b"O'Brien;$2"
    c.send(b"B", b"\0add\0\0\0\0\2" + num(1) + b"3" + num(len(raw)) + raw + b"\0\0")
    c.send(b"D", b"P\0")
    c.send(b"E", b"\0" + num(0))
    c.send(b"S")
    res = c.replies(b"12nC")
    T.assertEqual(res[3], b"INSERT 0 1\0")
    T.assertEqual(native.query("SELECT label FROM assets WHERE id=3")["rows"], [[raw.decode()]])
    for suffix in ("INSERT INTO assets VALUES (99,'reject')", "SELECT id FROM assets"):
        c.send(b"P", b"\0SELECT 1\0\0\0")
        c.send(b"B", bytes(8))
        c.send(b"E", bytes(5))
        c.send(b"P", b"\0" + text(suffix) + bytes(2))
        c.send(b"B", bytes(8))
        c.send(b"E", bytes(5))
        c.send(b"S")
        c.replies(b"12DC12E", err=b"0A000")
        T.assertEqual(native.query("SELECT * FROM assets WHERE id=99")["rows"], [])
    event("standalone-read-gate", later_write="0A000", second_read="0A000")
    # Cycle must roll back an earlier write if a later bind fails before Sync.
    c.send(b"B", b"\0add\0\0\0\0\2" + num(1) + b"4" + num(-1) + b"\0\0")
    c.send(b"E", b"\0" + num(0))
    c.send(b"B", b"\0add\0\0\0\0\2" + num(1) + b"x" + num(-1) + b"\0\0")
    c.send(b"E", b"\0" + num(0))
    c.send(b"S")
    c.replies(b"2CE", err=b"22P02")
    T.assertEqual(native.query("SELECT * FROM assets WHERE id=4")["rows"], [])
    event("extended", describe=True, prepared=True, text=True, binary=True,
          suspended=True, rollback_before_sync=True, verified_directly=True)


def copy(c, native):
    c.send(b"Q", text("COPY assets FROM STDIN"))
    c.message(b"G")
    c.send(b"d", b"4\tfour\\")
    c.send(b"d", b"titems\\nend\\\\\n5\t\\N\n")
    c.send(b"d", b"\\.\n")
    c.send(b"c")
    T.assertEqual(c.replies(b"C")[0], b"COPY 2\0")
    T.assertEqual(native.query("SELECT label FROM assets WHERE id=4")["rows"], [["four\titems\nend\\"]])
    c.send(b"Q", text("COPY assets (id,label) FROM STDIN"))
    c.message(b"G")
    c.send(b"d", b"6\tsix\n1\trepeated\n")
    c.send(b"c")
    c.replies(b"E", err=b"23505")
    T.assertEqual(native.query("SELECT * FROM assets WHERE id=6")["rows"], [])
    out = c.query("COPY assets TO STDOUT", b"H" + b"d"*5 + b"cC")
    T.assertEqual(out[-1], b"COPY 5\0")
    T.assertEqual(set(out[1:6]), {b"1\ta\n", b"2\t\\N\n", b"3\tO'Brien;$2\n",
                                  b"4\tfour\\titems\\nend\\\\\n", b"5\t\\N\n"})
    event("copy-text", imported=2, exported=5, batch_on_duplicate="atomic failure")


def tests(port, cert, password, lab):
    native = titan_client.Client()
    native.query("SELECT 1")
    with socket.create_connection(("127.0.0.1", port), timeout=5) as plain:
        plain.sendall(startup())
        T.assertIn(b"C28000\0", plain.recv(300))
    wrong = Client(port, cert)
    try:
        wrong.authenticate(secrets.token_hex(18), wrong=True)
    finally:
        wrong.close()
    event("rejected", cleartext=True, wrong_password=True)
    c = Client(port, cert)
    try:
        c.authenticate(password)
        for sql in ("SET TIME ZONE 'UTC'", "SET CLIENT_ENCODING TO 'UTF8'",
                    "SET extra_float_digits = 3", "SET application_name = 'TITAN lab'"):
            c.query(sql, b"SC")
        T.assertEqual(c.query("SHOW application_name", b"TDC")[1], b"\0\1"+num(9)+b"TITAN lab")
        c.query("SET client_encoding TO 'LATIN1'", b"E", err=b"0A000")
        event("session-settings", roundtrip=True, unsupported_encoding="0A000")
        c.query("CREATE TABLE assets (id BIGINT PRIMARY KEY, label TEXT)", b"C")
        c.query("INSERT INTO assets VALUES (1,'a'),(2,NULL)", b"C")
        T.assertEqual(c.query("SELECT label FROM assets WHERE id=1", b"TDC")[1], b"\0\1" + num(1) + b"a")
        c.query("INSERT INTO assets VALUES (3,'no'); SELECT 1", b"E", err=b"0A000")
        c.query("BEGIN", b"C", b"T")
        c.query("UPDATE assets SET label='b' WHERE id=1", b"C", b"T")
        T.assertEqual(native.query("SELECT label FROM assets WHERE id=1")["rows"], [["a"]])
        c.query("SAVEPOINT old", b"C", b"T")
        c.query("INSERT INTO assets VALUES (1,'dup')", b"E", b"E", b"23505")
        c.query("SELECT 1", b"E", b"E", b"25P02")
        c.query("ROLLBACK TO old", b"C", b"T")
        c.query("ROLLBACK", b"C")
        T.assertEqual(native.query("SELECT * FROM assets ORDER BY id")["rows"], [[1,"a"],[2,None]])
        event("simple", failed_tx="25P02", savepoint_recovered=True, isolation=True)
        named(c)
        extended(c, native)
        copy(c, native)
        # No mock delay. Drop a real quorum briefly, ask to cancel this read,
        # restore quorum and require a cancellation response, not a row.
        lab.action("kill", "-s", "SIGKILL", "titan1", "titan2", "titan3")
        c.send(b"Q", text("SELECT id FROM assets"))
        time.sleep(.2)
        c.cancel()
        then = time.monotonic()
        c.replies(b"E", err=b"57014")
        elapsed = time.monotonic() - then
        T.assertLess(elapsed, 8)
        lab.action("up", "-d")
        c.query("SELECT 1", b"TDC")
        event("cancel", state="57014", scope="gateway read cancellation before quorum returns, no native preemption",
              after_cancel_s=round(elapsed, 4))
        c.query("BEGIN", b"C", b"T")
        c.query("DELETE FROM assets", b"C", b"T")
        c.send(b"X")
        T.assertEqual(c.stream.read(1), b"")
        T.assertEqual(len(native.query("SELECT * FROM assets")["rows"]), 5)
        event("terminate", uncommitted_delete_rolled_back=True)
    finally:
        c.close()


def run(binary):
    # Avoid ephemeral TCP source ports occupied by concurrent workload tests.
    base = 16100 + secrets.randbelow(9000)
    titan_client.PORT_BASE = base
    with tempfile.TemporaryDirectory(prefix="pgwire-private-") as work:
        root = Path(work)
        cert, key = root / "pg.crt", root / "pg.key"
        subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                        "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1",
                        "-keyout", str(key), "-out", str(cert)], check=True, capture_output=True)
        lab = Native(binary, root)
        lab.endpoints = {i:f"127.0.0.1:{base+i}" for i in range(1, 6)}
        lab.peers = ",".join(f"{n}={addr}" for n, addr in lab.endpoints.items())
        with local_scope(lab):
            password = secrets.token_urlsafe(27)
            path = ROOT / "tools/phase4_pgwire.py"
            event("begin", binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),
                  gateway_sha256=hashlib.sha256(path.read_bytes()).hexdigest(), voters=5)
            proc = subprocess.Popen([sys.executable, "-B", str(path), "--titan-base", str(base),
                                     "--cert", str(cert), "--key", str(key)],
                                    env=dict(os.environ, TITAN_PG_PASSWORD=password),
                                    stdout=subprocess.PIPE, text=True)
            try:
                status = json.loads(proc.stdout.readline())
                T.assertTrue(status["ready"])
                tests(status["port"], cert, password, lab)
                event("complete", status="passed")
            finally:
                proc.terminate()
                proc.wait(timeout=10)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    run(parser.parse_args().binary)
