"""TITAN loopback PG v3 gateway. Single synthetic principal, TLS mandatory.
All SQL and parameter values go to the native TITAN engine. See docs/phase4_pgwire.md.
"""
from __future__ import annotations

import argparse
import base64
from dataclasses import dataclass
import hashlib
import hmac
import json
import math
import os
import re
import secrets
import socket
import socketserver
import ssl
import struct
import threading
import uuid

import titan_client as titan

MAX_FRAME = 512 * 1024
MAX_PARAMS = 4096
MAX_OBJECTS = 32
MAX_HELD = 8 * 1024 * 1024
SSL_REQUEST, CANCEL_REQUEST, GSS_REQUEST = 80877103, 80877102, 80877104
PG30 = 3 << 16
ITERATIONS = 32768
TYPES = {16: "?", 20: "q", 21: "h", 23: "i", 25: "", 1043: "", 700: "f", 701: "d"}
KINDS = {"Boolean": 16, "Integer": 20, "Real": 701, "Text": 25}
SCALARS = {bool: 16, int: 20, float: 701, str: 25}
b64 = base64.b64encode


class PgError(Exception):
    def __init__(self, state, message):
        super().__init__(message)
        self.state = state

    def packet(self, fatal=False):
        level = b"FATAL" if fatal else b"ERROR"
        return frame(b"E", b"S" + level + b"\0V" + level + b"\0C" + z(self.state)
                     + b"M" + z(str(self).replace("\0", "?")[:1024]) + b"\0")


def need(condition, message="Malformed protocol message", state="08P01"):
    if not condition:
        raise PgError(state, message)


def unsupported(condition, message):
    need(condition, message, "0A000")


def native_error(exc):
    if not isinstance(exc, titan.TitanError):
        return PgError("08007", "TITAN communication failure; transaction outcome may be unknown")
    if exc.code != "SQL_ERROR":
        return PgError({"UNAUTHORIZED": "42501", "FRAME_LIMIT": "54000"}.get(exc.code, "58000"),
                       "TITAN " + exc.code)
    msg = exc.response.get("error", "TITAN SQL error")
    if re.match(r"[0-9A-Z]{5} ", msg):
        return PgError(msg[:5], msg[6:])
    for pattern, state in (
        ("duplicate primary key|unique violation", "23505"), ("foreign key", "23503"),
        ("may not be NULL", "23502"), ("unknown table", "42P01"),
        ("unknown column|unknown field", "42703"), ("table .* exists", "42P07"),
        ("division by zero|modulo by zero", "22012"), ("overflow|out of range", "22003"),
        ("not supported", "0A000"), ("expected (Integer|Real|Text|Boolean)", "42804"),
    ):
        if re.search(pattern, msg):
            return PgError(state, msg)
    return PgError("42601", msg)


def z(s):
    need("\0" not in s, "NUL in string", "22021")
    return s.encode() + b"\0"


def i(n):
    return struct.pack("!i", n)


def h(n):
    return struct.pack("!H", n)


def frame(tag, body=b""):
    return tag + i(len(body) + 4) + body


def decode(raw):
    try:
        return raw.decode("utf-8")
    except UnicodeError:
        raise PgError("22021", "Invalid UTF-8") from None


class Buffer:
    def __init__(self, data):
        self.data, self.pos = data, 0

    def take(self, n):
        pos = self.pos
        need(n >= 0 and pos + n <= len(self.data))
        self.pos += n
        return self.data[pos:self.pos]

    def count(self):
        n = struct.unpack("!H", self.take(2))[0]
        need(n <= MAX_PARAMS, "Too many protocol fields", "54000")
        return n

    def int32(self):
        return struct.unpack("!i", self.take(4))[0]

    def string(self):
        end = self.data.find(b"\0", self.pos)
        need(end >= 0)
        return decode(self.take(end - self.pos + 1)[:-1])

    def name(self):
        value = self.string()
        need(len(value.encode()) <= 255, "Name too long", "42622")
        return value

    def formats(self):
        codes = [self.count() for _ in range(self.count())]
        need(all(c in (0, 1) for c in codes), "Bad format code")
        return codes

    def done(self):
        need(self.pos == len(self.data))


def recv(sock, n):
    buf = bytearray()
    while len(buf) < n:
        part = sock.recv(n - len(buf))
        if not part:
            raise EOFError
        buf.extend(part)
    return bytes(buf)


def body(sock, limit=MAX_FRAME):
    size = struct.unpack("!I", recv(sock, 4))[0]
    need(4 <= size <= limit + 4, "Bad frame size")
    return Buffer(recv(sock, size - 4))


def mac(key, msg):
    return hmac.digest(key, msg, "sha256")


class Scram:
    """RFC 5802/7677, printable ASCII passwords and SCRAM-SHA-256 (not PLUS)."""
    def __init__(self, password):
        self.salt = os.urandom(18)
        salted = hashlib.pbkdf2_hmac("sha256", password.encode("ascii"), self.salt, ITERATIONS)
        self.stored = hashlib.sha256(mac(salted, b"Client Key")).digest()
        self.server = mac(salted, b"Server Key")

    def exchange(self, sock, valid_user):
        sock.sendall(frame(b"R", i(10) + b"SCRAM-SHA-256\0\0"))
        need(recv(sock, 1) == b"p")
        first = body(sock, 4096)
        need(first.string() == "SCRAM-SHA-256")
        initial = first.take(first.int32())
        first.done()
        # As in PostgreSQL, the authoritative identity is the startup user.
        match = re.fullmatch(rb"([ny],,)n=[^,\x00]*,r=([!-+\--~]{12,512})", initial)
        need(match, "Bad SCRAM initial message", "28P01")
        gs2, nonce = match.groups()
        nonce += b64(os.urandom(24))
        challenge = b"r=" + nonce + b",s=" + b64(self.salt) + b",i=" + str(ITERATIONS).encode()
        sock.sendall(frame(b"R", i(11) + challenge))
        need(recv(sock, 1) == b"p")
        final = body(sock, 4096).data
        expected = b"c=" + b64(gs2) + b",r=" + nonce
        unsigned, _, encoded = final.partition(b",p=")
        need(unsigned == expected and len(encoded) == 44, "SCRAM mismatch", "28P01")
        try:
            proof = base64.b64decode(encoded, validate=True)
        except ValueError:
            raise PgError("28P01", "Bad SCRAM proof") from None
        need(len(proof) == 32, "Bad SCRAM proof", "28P01")
        message = b",".join([initial[len(gs2):], challenge, unsigned])
        key = bytes(a ^ b for a, b in zip(proof, mac(self.stored, message)))
        need(hmac.compare_digest(hashlib.sha256(key).digest(), self.stored) and valid_user,
             "SCRAM authentication failed", "28P01")
        sock.sendall(frame(b"R", i(12) + b"v=" + b64(mac(self.server, message))) + frame(b"R", i(0)))


def convert(raw, oid, binary=False):
    if raw is None:
        return None
    fmt = TYPES[oid]
    if not fmt:
        need(b"\0" not in raw, "NUL in text", "22021")
        return decode(raw)
    if binary:
        need(len(raw) == struct.calcsize("!" + fmt), "Bad parameter size", "22P03")
        if oid == 16:
            need(raw in (b"\0", b"\1"), "Bad binary boolean", "22P03")
        val = struct.unpack("!" + fmt, raw)[0]
    else:
        text = decode(raw).strip()
        if oid == 16:
            values = {"t": True, "f": False, "true": True, "false": False, "1": True, "0": False}
            need(text.lower() in values, "Invalid boolean", "22P02")
            return values[text.lower()]
        integer = fmt in "qih"
        pattern = r"[+-]?[0-9]+" if integer else r"[+-]?(?:[0-9]+\.?[0-9]*|\.[0-9]+)(?:[eE][+-]?[0-9]+)?"
        need(len(text) <= 400 and re.fullmatch(pattern, text), "Invalid numeric value", "22P02")
        try:
            val = int(text) if integer else float(text)
            val = struct.unpack("!" + fmt, struct.pack("!" + fmt, val))[0]
        except (OverflowError, struct.error):
            raise PgError("22003", "Numeric parameter out of range") from None
    need(not isinstance(val, float) or math.isfinite(val), "Nonfinite input unsupported", "22003")
    return val


def text_value(val):
    if isinstance(val, bool):
        return b"t" if val else b"f"
    return z(str(val))[:-1]


def expand(formats, width):
    need(len(formats) in (0, 1, width), "Incorrect number of format codes")
    return formats if len(formats) == width else (formats or [0]) * width


def row_description(columns, oids, formats):
    need(len(columns) == len(oids) <= MAX_PARAMS, "Bad result width", "54000")
    out = bytearray(h(len(columns)))
    for name, oid, fmt in zip(columns, oids, expand(formats, len(columns))):
        length = struct.calcsize("!" + TYPES[oid]) if TYPES[oid] else -1
        out.extend(z(name) + struct.pack("!ihihih", 0, 0, oid, length, -1, fmt))
    return frame(b"T", out)


def infer(rows, width):
    result = []
    for col in range(width):
        types = {type(r[col]) for r in rows if r[col] is not None}
        unsupported(len(types) <= 1, "Mixed-type column")
        result.append(SCALARS[next(iter(types))] if types else 25)
    return result


def pack_rows(rows, oids, formats):
    fields = list(zip(oids, expand(formats, len(oids))))
    for row in rows:
        need(len(row) == len(fields), "Result shape changed", "0A000")
        packet = bytearray(h(len(row)))
        for (oid, binary), value in zip(fields, row):
            if value is None:
                packet.extend(i(-1))
                continue
            actual = SCALARS[type(value)]
            compatible = actual == oid or (actual == 20 and oid in (21, 23)) or (
                actual == 25 and oid == 1043) or (actual == 701 and oid == 700)
            unsupported(compatible, "Result type changed; re-prepare statement")
            data = struct.pack("!" + TYPES[oid], value) if binary and TYPES[oid] else text_value(value)
            packet.extend(i(len(data)) + data)
        yield frame(b"D", packet)


# Tokenize only enough to find statement boundaries, placeholders and limited
# catalog hints. Never substitute values into SQL or interpret native SQL here.
TOKEN = re.compile(r"""--[^\n]*|/\*.*?\*/|'(?:''|[^'])*'|"(?:""|[^"])*"|\$[0-9]+|\w+|[^\s]""", re.S)
READ = {"SELECT", "WITH"}
WRITE = {"INSERT", "UPDATE", "DELETE", "CREATE", "ALTER", "DROP"}
CONTROL = {"BEGIN", "COMMIT", "ROLLBACK", "SAVEPOINT", "RELEASE"}


def tokens(sql):
    items = []
    for match in TOKEN.finditer(sql):
        word = match.group()
        if word.startswith(("--", "/*")):
            continue
        need(word not in ("'", '"'), "Unterminated quote", "42601")
        if word == "$" or word == "?":
            raise PgError("42601", "Use $1, $2, ... for parameters")
        items.append(word.lower() if word[0] not in "'\"" else word)
        need(len(items) <= 32768, "Too many tokens", "54000")
    while items and items[-1] == ";":
        items.pop()
    unsupported(";" not in items, "Only one SQL statement per message")
    return items


def catalog(client, name):
    # Status is not a transactional catalog API. Fence the leader first; the
    # native parser is still authoritative. Never read or synthesize pg_catalog.
    client.query("SELECT 1")
    found = next((t for t in client.status(client.leader)["catalog"] if t["name"] == name), None)
    if not found:
        return {}
    return {col["name"]: KINDS[col["kind"]] for col in found["columns"]}


def lookup_columns(client, words):
    table = None
    if words[0] == "insert" and len(words) >= 3 and words[1] == "into":
        table = words[2]
    elif words[0] == "update" and len(words) >= 2:
        table = words[1]
    elif words[0] in ("select", "delete") and words.count("from") == 1 and "join" not in words:
        at = words.index("from") + 1
        if at < len(words):
            table = words[at]
    if table and re.fullmatch(r"[a-z_]\w*", table):
        try:
            return catalog(client, table)
        except titan.TitanError as exc:
            if exc.code != "UNAUTHORIZED":
                raise
    return {}


def arguments(words, supplied, columns):
    positions = [int(x[1:]) for x in words if x.startswith("$") and len(x) <= 6]
    need(not any(x.startswith("$") and len(x) > 6 for x in words), "Bad parameter index", "42P02")
    n = max(positions, default=0)
    need(n <= MAX_PARAMS and len(supplied) <= n and 0 not in positions, "Bad parameter count", "42P02")
    explicit = supplied + [0] * (n - len(supplied))
    unsupported(all(x == 0 or x in TYPES for x in explicit), "Unsupported parameter type")
    hints = [0] * n

    def suggest(slot, oid):
        if slot.startswith("$") and oid:
            idx = int(slot[1:]) - 1
            if not explicit[idx]:
                need(hints[idx] in (0, oid), "Ambiguous parameter type", "42P08")
                hints[idx] = oid

    for j in range(len(words) - 2):
        a, op, b = words[j:j + 3]
        if op in ("=", ">", "<", "+", "-", "*", "/"):
            suggest(a, columns.get(b))
            suggest(b, columns.get(a))
    if words[0] == "insert" and "values" in words:
        v = words.index("values")
        cols = list(columns) if v == 3 else [w for w in words[4:v - 1] if w != ","]
        # Only one expression per field, bare parameter or literal.
        for start in range(v + 1, len(words), 2 * len(cols) + 2):
            end = start + 2 * len(cols)
            if cols and end < len(words) and words[start] == "(" and words[end] == ")":
                for slot, col in zip(words[start + 1:end:2], cols):
                    suggest(slot, columns.get(col))
    return [known or hint or 25 for known, hint in zip(explicit, hints)]


@dataclass
class Statement:
    sql: str
    verb: str
    types: list
    columns: dict
    describe: tuple | None = None


@dataclass
class Portal:
    statement: Statement
    params: list
    formats: list
    packet_size: int
    rows: list | None = None
    description: bytes = b""
    complete: bytes = b""
    cursor: int = 0
    done: bool = False


def classify(words):
    if not words:
        return ""
    verb = words[0].upper()
    unsupported(verb in READ | WRITE | CONTROL | {"COPY", "SET", "SHOW"}, "Statement unsupported by TITAN PG gateway")
    if verb == "ROLLBACK" and len(words) > 1 and words[1] == "to":
        return "ROLLBACK TO"
    return verb


def command(verb, result):
    if verb in READ:
        tag = f"SELECT {len(result['rows'])}"
    elif verb in ("SET", "SHOW"):
        tag = verb
    elif verb == "INSERT":
        tag = f"INSERT 0 {result['affected']}"
    elif verb in ("UPDATE", "DELETE"):
        tag = f"{verb} {result['affected']}"
    elif verb in ("CREATE", "ALTER", "DROP"):
        tag = verb + " TABLE"
    else:
        tag = result["status"]
    return frame(b"C", z(tag))


def static_description(stmt):
    """Describe only projections with knowable types. Never run DML on Describe."""
    if stmt.verb != "SELECT":
        return None
    words = tokens(stmt.sql)
    names, types = [], []
    at = words.index("from") if "from" in words else len(words)
    fields = [[]]
    for word in words[1:at]:
        if word == ",":
            fields.append([])
        else:
            fields[-1].append(word)
    for field in fields:
        alias = None
        if len(field) >= 3 and field[-2] == "as" and re.fullmatch(r"[a-z_]\w*", field[-1]):
            alias = field[-1]
            field = field[:-2]
        name = f"expr{len(names)+1}"
        if field == ["*"] and stmt.columns and not alias:
            names.extend(stmt.columns)
            types.extend(stmt.columns.values())
            continue
        if field == ["count", "(", "*", ")"]:
            oid, name = 20, "count"
        elif len(field) != 1:
            return None
        elif field[0] in stmt.columns:
            oid, name = stmt.columns[field[0]], field[0]
        elif field[0].startswith("$"):
            oid = stmt.types[int(field[0][1:]) - 1]
        elif field[0] in ("true", "false"):
            oid = 16
        elif field[0].isdigit():
            oid = 20
        elif field[0].startswith("'") or field[0] == "null":
            oid = 25
        else:
            return None
        names.append(alias or name)
        types.append(oid)
    return names, types


def copy_unescape(raw):
    if raw == rb"\N":
        return None
    if b"\\" not in raw:
        return raw
    escapes = {92: 92, 116: 9, 110: 10, 114: 13, 98: 8, 118: 11, 102: 12}
    out = bytearray()
    it = iter(raw)
    for b in it:
        if b == 92:
            b = escapes.get(next(it, None))
            need(b is not None, "Unsupported COPY text escape", "22P04")
        out.append(b)
    return bytes(out)


def copy_escape(value):
    if value is None:
        return rb"\N"
    return (text_value(value).replace(b"\\", rb"\\").replace(b"\t", rb"\t")
            .replace(b"\n", rb"\n").replace(b"\r", rb"\r"))


class Backend(titan.Client):
    """Stop read retry loops on a matching PostgreSQL CancelRequest, never mutations."""
    def __init__(self, session):
        super().__init__(token=session.server.token, timeout=4)
        self.session = session

    def request(self, node, payload):
        if self.session.reading and self.session.cancelled:
            raise PgError("57014", "Read cancelled")
        return super().request(node, payload)


class Session:
    def __init__(self, server, sock):
        self.server = server
        self.sock = sock
        self.client = Backend(self)
        self.tx = None
        self.failed = self.implicit = self.skipping = False
        self.statements, self.portals = {}, {}
        self.standalone = False
        self.settings = {}
        self.pending_settings = None
        self.pid = None
        self.reading = self.cancelled = False

    def send(self, packet):
        self.sock.sendall(packet)

    def ready(self):
        state = b"E" if self.failed else b"T" if self.tx else b"I"
        self.send(frame(b"Z", state))

    def startup(self):
        self.sock.settimeout(8)
        first = body(self.sock, 8192)
        version = first.int32()
        if version == GSS_REQUEST:
            first.done()
            self.send(b"N")
            first = body(self.sock, 8192)
            version = first.int32()
        if version == CANCEL_REQUEST:
            self.server.cancel(first)
            return False
        need(version == SSL_REQUEST, "TLS required (SSLRequest)", "28000")
        first.done()
        self.send(b"S")
        self.sock = self.server.context.wrap_socket(self.sock, server_side=True)
        start = body(self.sock, 8192)
        version = start.int32()
        if version == CANCEL_REQUEST:
            self.server.cancel(start)
            self.sock.settimeout(.5)
            try:
                self.sock.unwrap().close()
            except OSError:
                pass  # Some cancellation callers close without their own close_notify.
            return False
        unsupported(version >> 16 == 3, "Only protocol v3")
        settings = {}
        while (key := start.string()):
            need(key not in settings, "Repeated startup field")
            settings[key] = start.string()
        start.done()
        extensions = [z(k) for k in settings if k.startswith("_pq_.")]
        if version != PG30 or extensions:
            self.send(frame(b"v", i(0) + i(len(extensions)) + b"".join(extensions)))
        for key in settings:
            unsupported(key.startswith("_pq_.") or key in {
                "user", "database", "application_name", "client_encoding", "extra_float_digits",
                "DateStyle", "TimeZone"}, "Unsupported startup option: " + key)
        encoding = settings.get("client_encoding", "UTF8")
        if len(encoding) >= 2 and encoding[0] == encoding[-1] and encoding[0] in ("'", '"'):
            encoding = encoding[1:-1]
        unsupported(encoding.upper() in ("UTF8", "UTF-8"), "Only UTF8 is supported")
        # No date/time storage exists. Reject unsupported timezone transformations.
        unsupported(settings.get("TimeZone", "UTC") in {"UTC", "Etc/UTC", "GMT"}, "Only UTC")
        unsupported(settings.get("DateStyle", "ISO").upper().startswith("ISO"), "Only ISO dates")
        unsupported(settings.get("extra_float_digits", "1") in ("1", "2", "3"),
                    "Only round-trip float rendering")
        self.server.scram.exchange(self.sock, settings.get("user") == self.server.user)
        need(settings.get("database", self.server.user) == self.server.database, "Unknown database", "3D000")
        status = {"server_version": "0.1.0-TITAN", "server_encoding": "UTF8", "client_encoding": "UTF8",
                  "standard_conforming_strings": "on", "session_authorization": self.server.user,
                  "application_name": settings.get("application_name", ""), "TimeZone": "UTC"}
        status["extra_float_digits"] = settings.get("extra_float_digits", "1")
        self.settings = status
        for k, v in status.items():
            self.send(frame(b"S", z(k) + z(v)))
        self.pid, key = self.server.register(self)
        self.send(frame(b"K", i(self.pid) + key))
        self.sock.settimeout(120)
        self.ready()
        return True

    def finish(self):
        if self.pid:
            self.server.unregister(self.pid)
        if self.tx:
            try:
                self.client.sql("ROLLBACK", tx=self.tx, retry_for=3)
            except (OSError, titan.TitanError, ValueError):
                # Native logical expiry remains the last resort during an outage.
                print(json.dumps({"warning": "disconnect rollback unconfirmed"}), flush=True)
        self.sock.close()

    def begin(self, implicit=False):
        need(not self.tx, "Transaction already active", "25001")
        tx = uuid.uuid4().hex
        result = self.client.sql("BEGIN", tx=tx)
        self.tx, self.implicit = tx, implicit
        return result

    def end(self, commit):
        need(self.tx, "No active transaction", "25P01")
        try:
            return self.client.sql("COMMIT" if commit and not self.failed else "ROLLBACK", tx=self.tx)
        finally:
            self.tx = None
            self.failed = self.implicit = False
            self.portals.clear()

    def setting(self, stmt):
        # Gateway-local PG wire settings; never pretend these are native tables.
        fields = tokens(stmt.sql)[1:]
        if fields[:1] == ["session"]:
            fields = fields[1:]
        timezone = fields[:2] == ["time", "zone"]
        if timezone:
            fields = ["timezone"] + fields[2:]
        supported = {"client_encoding": "client_encoding", "timezone": "TimeZone",
                     "extra_float_digits": "extra_float_digits", "application_name": "application_name"}
        unsupported(fields and fields[0] in supported, "Unsupported session setting")
        name = supported[fields[0]]
        if stmt.verb == "SHOW":
            need(len(fields) == 1, "Invalid SHOW", "42601")
            return {"columns": [name], "rows": [[self.settings[name]]]}
        unsupported(not self.tx, "SET inside transactions unsupported")
        if not timezone:
            need(len(fields) == 3 and fields[1] in ("=", "to"), "Invalid SET", "42601")
        else:
            need(len(fields) == 2, "Invalid SET TIME ZONE", "42601")
        value = fields[-1]
        if value.startswith("'"):
            value = value[1:-1].replace("''", "'")
        else:
            need(re.fullmatch(r"[a-z0-9_]+", value), "Expected simple literal", "42601")
        if name == "client_encoding":
            unsupported(value.upper() in ("UTF8", "UTF-8"), "Only UTF8")
            value = "UTF8"
        elif name == "TimeZone":
            unsupported(value.upper() in ("UTC", "ETC/UTC", "GMT"), "Only UTC")
            value = "UTC"
        elif name == "extra_float_digits":
            # 1..3 select shortest round-trip rendering, the only implemented mode.
            unsupported(value in ("1", "2", "3"), "Only shortest round-trip floats")
        else:
            need(len(value.encode()) <= 255 and value.isprintable(), "Invalid application name", "22023")
        self.settings[name] = value
        self.send(frame(b"S", z(name) + z(value)))
        return {"columns": [], "rows": []}

    def execute(self, stmt, params, extended=False):
        sql, verb = stmt.sql, stmt.verb
        if self.failed and verb not in ("COMMIT", "ROLLBACK", "ROLLBACK TO"):
            raise PgError("25P02", "Transaction aborted; roll back before continuing")
        unsupported(not self.standalone, "Standalone read already executed; Sync or explicit transaction required")
        if verb in ("SET", "SHOW"):
            unsupported(not params, "Session parameters require literals")
            if extended and not self.tx and verb == "SET" and self.pending_settings is None:
                self.pending_settings = self.settings.copy()
            return self.setting(stmt)
        unsupported(self.pending_settings is None, "Sync required after SET")
        if verb in CONTROL or verb == "ROLLBACK TO":
            need(not params, "No parameters on transaction control")
            command_text = " ".join(tokens(sql)).upper()
            if verb in ("BEGIN", "COMMIT", "ROLLBACK"):
                unsupported(command_text in {verb, verb + " TRANSACTION", verb + " WORK"},
                            "Transaction options unsupported")
                if verb == "BEGIN":
                    return self.begin()
                return self.end(verb == "COMMIT")
            need(self.tx, "No active transaction", "25P01")
            result = self.client.sql(command_text, tx=self.tx)
            if verb == "ROLLBACK TO":
                self.failed = False
                self.portals.clear()
            return result
        if verb in READ:
            if extended and not self.tx:
                # The portal can still be fetched in chunks. A second statement
                # must not silently use a different quorum snapshot in this cycle.
                self.standalone = True
            # Read-only cancellation suppresses delivery of the completed result.
            # The Rust executor has no preemption API. Do not mask committed writes.
            with self.server.lock:
                self.reading, self.cancelled = True, False
            try:
                if self.tx:
                    result = self.client.sql(sql, params, tx=self.tx)
                else:
                    result = self.client.query(sql, params)
            finally:
                with self.server.lock:
                    self.reading = False
            need(not self.cancelled, "Read cancelled", "57014")
            return result
        if extended and not self.tx:
            self.begin(implicit=True)
        return self.client.sql(sql, params, tx=self.tx)

    def prepare(self, sql, supplied, extended=False):
        words = tokens(sql)
        verb = classify(words)
        if not verb:
            need(not supplied)
            return Statement(sql, "", [], {})
        unsupported(not (extended and verb == "COPY"), "COPY requires simple query")
        columns = lookup_columns(self.client, words) if extended else {}
        stmt = Statement(sql, verb, arguments(words, supplied, columns), columns)
        if extended:
            stmt.describe = static_description(stmt)
        return stmt

    def fill(self, portal, extended=True):
        if portal.rows is not None:
            return
        stmt = portal.statement
        if not stmt.verb:
            portal.rows = []
            portal.complete = frame(b"I")
            return
        result = self.execute(stmt, portal.params, extended)
        portal.complete = command(stmt.verb, result)
        if stmt.verb in READ or stmt.verb == "SHOW":
            columns, rows = result["columns"], result["rows"]
            if stmt.describe:
                names, types = stmt.describe
                unsupported(names == columns, "Projection changed; re-prepare statement")
            else:
                types = infer(rows, len(columns))
            portal.description = row_description(columns, types, portal.formats)
            existing = self.held()
            result_rows = []
            for packet in pack_rows(rows, types, portal.formats):
                existing += len(packet)
                need(existing <= MAX_HELD, "Portal result quota", "54000")
                result_rows.append(packet)
            portal.rows = result_rows
        else:
            portal.rows = []

    def fetch(self, portal, max_rows, simple=False):
        need(not portal.done, "Portal exhausted", "34000")
        self.fill(portal, not simple)
        if simple and portal.description:
            self.send(portal.description)
        stop = min(len(portal.rows), portal.cursor + max_rows) if max_rows else len(portal.rows)
        while portal.cursor < stop:
            self.send(portal.rows[portal.cursor])
            portal.cursor += 1
        if stop < len(portal.rows):
            self.send(frame(b"s"))
        else:
            self.send(portal.complete)
            portal.rows.clear()
            portal.done = True

    def held(self):
        # A portal may retain its statement after the named statement is closed.
        held = {id(s): s for s in self.statements.values()}
        held.update((id(p.statement), p.statement) for p in self.portals.values())
        return sum(len(s.sql.encode()) for s in held.values()) + sum(
            p.packet_size + len(p.description) + sum(map(len, p.rows or [])) for p in self.portals.values())

    def copy(self, words):
        # Only unquoted identifiers; no arbitrary filename/program or COPY options.
        need(len(words) >= 4 and re.fullmatch(r"[a-z_][a-z0-9_]*", words[1]), "COPY syntax", "42601")
        table = words[1]
        direction = words[-2:]
        unsupported(direction in (["from", "stdin"], ["to", "stdout"]), "Only STDIN/STDOUT text COPY")
        columns = catalog(self.client, table)
        need(columns, "Unknown COPY table", "42P01")
        fields = list(columns)
        if len(words) > 4:
            inner = words[3:-3]
            need(words[2] == "(" and words[-3] == ")" and inner and len(inner) % 2
                 and all(x == "," for x in inner[1::2]), "Invalid COPY field list", "42601")
            fields = inner[::2]
        need(len(fields) == len(set(fields)) and all(re.fullmatch(r"[a-z_][a-z0-9_]*", x)
             and x in columns for x in fields), "Invalid COPY columns", "42703")
        names = ",".join(fields)
        meta = b"\0" + h(len(fields)) + h(0) * len(fields)
        if direction == ["to", "stdout"]:
            select = Statement(f"SELECT {names} FROM {table}", "SELECT", [], {})
            result = self.execute(select, [])
            rows = result["rows"]
            encoded = [b"\t".join(map(copy_escape, row)) + b"\n" for row in rows]
            need(sum(map(len, encoded)) <= MAX_HELD, "COPY export quota", "54000")
            self.send(frame(b"H", meta))
            for line in encoded:
                self.send(frame(b"d", line))
            self.send(frame(b"c"))
            count = len(rows)
        else:
            self.send(frame(b"G", meta))
            data = bytearray()
            while True:
                tag, packet = recv(self.sock, 1), body(self.sock)
                if tag == b"c":
                    packet.done()
                    break
                if tag in (b"H", b"S"):
                    packet.done()
                    continue
                if tag == b"f":
                    raise PgError("57014", "COPY aborted by client")
                if tag == b"X":
                    raise EOFError
                need(tag == b"d", "Invalid COPY input")
                # There may already be more COPY packets in the socket; terminate
                # rather than treating those bytes as commands after a failed transfer.
                need(len(data) + len(packet.data) <= MAX_FRAME, "COPY input quota", "08P01")
                data.extend(packet.data)
            lines = bytes(data).split(b"\n")
            if lines[-1] == b"":
                lines.pop()
            if lines and lines[-1].removesuffix(b"\r") == rb"\.":
                lines.pop()
            count = len(lines)
            need(count * len(fields) <= MAX_PARAMS, "COPY field quota", "54000")
            params = []
            for line in lines:
                row = line.removesuffix(b"\r").split(b"\t")
                need(len(row) == len(fields), "Incorrect COPY field count", "22P04")
                params.extend(convert(copy_unescape(value), columns[name]) for name, value in zip(fields, row))
            if count:
                group = "(" + ",".join(["?"] * len(fields)) + ")"
                sql = f"INSERT INTO {table} ({names}) VALUES " + ",".join([group] * count)
                result = self.execute(Statement(sql, "INSERT", [], {}), params)
                need(result["affected"] == count, "Unexpected COPY count", "XX000")
        self.send(frame(b"C", z(f"COPY {count}")))

    def handle(self, tag, msg):
        if tag == b"Q":
            sql = msg.string()
            msg.done()
            unsupported(not self.implicit and not self.standalone and self.pending_settings is None,
                        "Sync required before simple query")
            self.statements.pop("", None)
            self.portals.pop("", None)
            stmt = self.prepare(sql, [])
            need(not stmt.types, "Simple query cannot bind parameters", "42P02")
            if stmt.verb == "COPY":
                need(not self.failed, "Transaction aborted", "25P02")
                self.copy(tokens(sql))
            else:
                self.fetch(Portal(stmt, [], [], 0), 0, simple=True)
            self.ready()
        elif tag == b"P":
            name, sql = msg.name(), msg.string()
            supplied = [msg.int32() for _ in range(msg.count())]
            msg.done()
            need(not name or name not in self.statements, "Prepared statement already exists", "42P05")
            self.statements.pop(name, None)
            need(len(self.statements) < MAX_OBJECTS and self.held() + len(msg.data) <= MAX_HELD,
                 "Statement quota", "54000")
            self.statements[name] = self.prepare(sql, supplied, True)
            self.send(frame(b"1"))
        elif tag == b"B":
            name, source = msg.name(), msg.name()
            need(not name or name not in self.portals, "Portal already exists", "42P03")
            self.portals.pop(name, None)
            stmt = self.statements.get(source)
            need(stmt, "No such prepared statement", "26000")
            formats = expand(msg.formats(), len(stmt.types))
            need(msg.count() == len(stmt.types), "Parameter count mismatch")
            params = []
            for oid, binary in zip(stmt.types, formats):
                size = msg.int32()
                params.append(convert(None if size == -1 else msg.take(size), oid, binary))
            out = msg.formats()
            msg.done()
            if stmt.describe:
                expand(out, len(stmt.describe[0]))
            elif stmt.verb not in READ:
                expand(out, 0)
            need(len(self.portals) < MAX_OBJECTS and self.held() + len(msg.data) <= MAX_HELD,
                 "Portal quota", "54000")
            self.portals[name] = Portal(stmt, params, out, len(msg.data))
            self.send(frame(b"2"))
        elif tag in (b"C", b"D"):
            kind, name = msg.take(1), msg.name()
            msg.done()
            need(kind in (b"P", b"S"))
            store = self.portals if kind == b"P" else self.statements
            if tag == b"C":
                store.pop(name, None)
                self.send(frame(b"3"))
                return
            if kind == b"S":
                stmt = store.get(name)
                need(stmt, "No such prepared statement", "26000")
                if stmt.verb in READ or stmt.verb == "SHOW":
                    unsupported(stmt.describe, "Describe before Bind requires a simple typed projection")
                self.send(frame(b"t", h(len(stmt.types)) + b"".join(i(x) for x in stmt.types)))
                self.send(row_description(*stmt.describe, []) if stmt.describe else frame(b"n"))
            else:
                portal = store.get(name)
                need(portal, "No such portal", "34000")
                if portal.statement.describe:
                    self.send(row_description(*portal.statement.describe, portal.formats))
                elif portal.statement.verb in READ or portal.statement.verb == "SHOW":
                    self.fill(portal)
                    self.send(portal.description)
                else:
                    self.send(frame(b"n"))
        elif tag == b"E":
            name, count = msg.name(), msg.int32()
            msg.done()
            need(count >= 0)
            portal = self.portals.get(name)
            need(portal, "No such portal", "34000")
            self.fetch(portal, count)
        elif tag == b"H":
            msg.done()  # Flush: responses are unbuffered.
        elif tag == b"S":
            msg.done()
            self.standalone = False
            revert, self.pending_settings = self.pending_settings, None
            if self.skipping and revert is not None:
                for key, value in revert.items():
                    if self.settings[key] != value:
                        self.send(frame(b"S", z(key) + z(value)))
                self.settings = revert
            self.skipping = False
            if self.implicit:
                self.end(not self.failed)
            if not self.tx:
                self.portals.clear()
            self.ready()
        else:
            raise PgError("0A000", "Unsupported frontend message")

    def serve(self):
        if not self.startup():
            return
        while True:
            tag, msg = recv(self.sock, 1), body(self.sock)
            if tag == b"X":
                msg.done()
                return
            if self.skipping and tag != b"S":
                continue
            try:
                self.handle(tag, msg)
            except (PgError, titan.TitanError, OSError) as exc:
                err = exc if isinstance(exc, PgError) else native_error(exc)
                if err.state.startswith("08"):
                    raise err
                self.failed = self.tx is not None
                self.send(err.packet())
                if tag in (b"Q", b"S"):
                    self.ready()
                else:
                    self.skipping = True


class Gateway(socketserver.ThreadingTCPServer):
    daemon_threads = False
    allow_reuse_address = False
    request_queue_size = 16

    def __init__(self, args, token, password):
        self.token, self.user, self.database = token, args.user, args.database
        self.scram = Scram(password)
        self.context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        self.context.minimum_version = ssl.TLSVersion.TLSv1_2
        self.context.load_cert_chain(args.cert, args.key)
        self.lock = threading.Lock()
        self.sessions = {}
        self.slots = threading.BoundedSemaphore(16)
        super().__init__(("127.0.0.1", args.port), Handler)

    def register(self, session):
        with self.lock:
            pid = secrets.randbelow(2**31 - 1) + 1
            while pid in self.sessions:
                pid = secrets.randbelow(2**31 - 1) + 1
            key = os.urandom(4)
            self.sessions[pid] = (key, session)
            return pid, key

    def unregister(self, pid):
        with self.lock:
            self.sessions.pop(pid, None)

    def cancel(self, packet):
        pid, key = packet.int32(), packet.take(4)
        packet.done()
        with self.lock:
            entry = self.sessions.get(pid)
            if entry and hmac.compare_digest(key, entry[0]) and entry[1].reading:
                entry[1].cancelled = True

    def process_request(self, request, address):
        if not self.slots.acquire(False):
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, address)
        except BaseException:
            self.slots.release()
            raise

    def process_request_thread(self, request, address):
        try:
            super().process_request_thread(request, address)
        finally:
            self.slots.release()


class Handler(socketserver.BaseRequestHandler):
    def handle(self):
        self.request.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        session = Session(self.server, self.request)
        try:
            try:
                session.serve()
            except PgError as exc:
                session.send(exc.packet(fatal=True))
        except (EOFError, OSError):
            pass
        finally:
            session.finish()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=0)
    parser.add_argument("--titan-base", required=True, type=int)
    parser.add_argument("--user", default="titan")
    parser.add_argument("--database", default="titan")
    parser.add_argument("--cert", required=True)
    parser.add_argument("--key", required=True)
    args = parser.parse_args()
    token = os.environ.get("TITAN_TOKEN", "")
    password = os.environ.pop("TITAN_PG_PASSWORD", "")
    if not (1024 <= args.titan_base <= 65530 and (args.port == 0 or 1024 <= args.port <= 65535)):
        parser.error("Use unprivileged ports and five local voters")
    if not all(re.fullmatch(r"[a-zA-Z0-9_-]{1,63}", s) for s in (args.user, args.database)):
        parser.error("Invalid synthetic identity")
    if token == password or not all(re.fullmatch(r"[!-~]{16,256}", x) for x in (token, password)):
        parser.error("Set distinct synthetic TITAN_TOKEN and TITAN_PG_PASSWORD (16..256 graphic ASCII)")
    titan.PORT_BASE = args.titan_base
    with Gateway(args, token, password) as server:
        del password
        print(json.dumps({"ready": True, "port": server.server_address[1],
                          "listen": "127.0.0.1", "backend": "TITAN", "tls": "required"}), flush=True)
        server.serve_forever()


if __name__ == "__main__":
    main()
