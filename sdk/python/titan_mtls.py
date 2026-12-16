"""TITAN v1: standard-library, pinned TLS 1.3 client. See docs/phase3-mtls-client.md."""
from __future__ import annotations

import argparse
from dataclasses import dataclass
import hashlib
import hmac
from ipaddress import ip_address
import json
import math
import os
from pathlib import Path
import re
import socket
import ssl
import stat
import sys
import time
import uuid

INPUT, OUTPUT = 2 * 1024**2, 8 * 1024**2


class TrustError(Exception):
    """The endpoint did not match the provisioned identity."""


class ProtocolError(Exception):
    """Invalid or incomplete supervised protocol exchange."""


class OutcomeUnknown(Exception):
    """A proposal may have reached the server; do not retry automatically."""

    def __init__(self, request_id):
        # Caller-supplied IDs might be sensitive. Never print them implicitly.
        self.request_id = request_id
        super().__init__("TITAN command outcome unknown; reconcile before retrying")


class Rejected(Exception):
    """A confirmed rejection. Hints are IDs, never new network destinations."""

    def __init__(self, code, leader_id=None):
        self.code = code
        self.leader_id = leader_id if type(leader_id) is int and leader_id > 0 else None
        super().__init__("TITAN rejected the request: " + code)


@dataclass(frozen=True)
class Endpoint:
    address: str
    port: int
    server_name: str
    leaf_sha256: str

    def __post_init__(self):
        if type(self.address) is not str or "%" in self.address:
            raise ValueError("Provide a numeric IPv4/IPv6 address")
        ip_address(self.address)  # No DNS resolution or server-supplied redirects.
        if type(self.port) is not int or not 1 <= self.port <= 65535:
            raise ValueError("Invalid port")
        if not isinstance(self.server_name, str) or not re.fullmatch(
                r"[A-Za-z0-9.:-]{1,253}", self.server_name):
            raise ValueError("Expected certificate DNS or IP SAN")
        if not isinstance(self.leaf_sha256, str) or not re.fullmatch(
                r"[0-9A-Fa-f]{64}", self.leaf_sha256):
            raise ValueError("Expected SHA-256 of server leaf DER")


def _safe_file(path):
    info = path.stat()
    if not stat.S_ISREG(info.st_mode):
        raise ValueError("Credential must be a regular file")
    if os.name == "posix" and info.st_mode & 0o077:
        raise PermissionError("Restrict key and token to owner-only permissions")


def _credential(path):
    _safe_file(path)
    with path.open("rb") as f:
        raw = f.read(259)
    if not re.fullmatch(rb"[!-~]{16,256}(?:\r?\n)?", raw):
        raise ValueError("Invalid token file")
    return raw.rstrip(b"\r\n").decode("ascii")


def _unique(items):
    result = {}
    for key, value in items:
        if key in result:
            raise ValueError("Duplicate JSON field")
        result[key] = value
    return result


def _finite(text):
    number = float(text)
    if not math.isfinite(number):
        raise ValueError("Non-finite number")
    return number


def _decode(raw):
    if len(raw) > OUTPUT or not raw.endswith(b"\n"):
        raise ProtocolError("Invalid or oversized response frame")
    try:
        result = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique,
                            parse_constant=_finite, parse_float=_finite)
    except (ValueError, RecursionError):
        raise ProtocolError("Invalid response JSON") from None
    if not isinstance(result, dict) or type(result.get("ok")) is not bool:
        raise ProtocolError("Invalid response envelope")
    return result


def _remaining(deadline):
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("TITAN deadline exceeded")
    return remaining


def _params(values):
    if type(values) not in (tuple, list):
        raise ValueError("Expected a sequence of SQL scalars")
    for value in values:
        if type(value) not in (type(None), str, bool, int, float):
            raise ValueError("Expected SQL scalar")
        if type(value) is int and not -(2**63) <= value < 2**63:
            raise ValueError("Integer outside signed 64-bit range")
        if type(value) is float and not math.isfinite(value):
            raise ValueError("Non-finite SQL number")
    return list(values)


def _identifier(value):
    if not isinstance(value, str) or not re.fullmatch(r"[a-zA-Z0-9_.-]{1,128}", value):
        raise ValueError("Invalid command or transaction ID")
    return value


def _password():
    raise ValueError("Encrypted private keys need an external provisioning step")


class Client:
    """One explicitly trusted voter; fresh authenticated TLS socket per operation."""

    def __init__(self, endpoint: Endpoint, *, ca, cert, key, token_file, timeout=7.0):
        if not isinstance(endpoint, Endpoint):
            raise ValueError("An Endpoint is required")
        if type(timeout) not in (float, int) or not 0 < timeout <= 120:
            raise ValueError("Timeout must be within (0, 120] seconds")
        self._endpoint, self._timeout = endpoint, timeout
        _safe_file(Path(key))
        self._token = _credential(Path(token_file))
        # Deliberately do not use create_default_context: no ambient trust store
        # and no automatic SSLKEYLOGFILE secret logging.
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        ctx.minimum_version = ctx.maximum_version = ssl.TLSVersion.TLSv1_3
        ctx.verify_mode = ssl.CERT_REQUIRED
        ctx.check_hostname = True
        ctx.hostname_checks_common_name = False
        ctx.load_verify_locations(cafile=os.fspath(ca))
        ctx.load_cert_chain(certfile=os.fspath(cert), keyfile=os.fspath(key), password=_password)
        self._context = ctx

    @classmethod
    def from_profile(cls, path, *, timeout=7.0):
        """Read a locally provisioned manifest, never credentials from argv or .env."""
        profile = Path(path).resolve(strict=True)
        config = json.loads(profile.read_text(encoding="utf-8"), object_pairs_hook=_unique)
        files = {"ca", "cert", "key", "token_file"}
        if not isinstance(config, dict) or set(config) != files | {"endpoint"}:
            raise ValueError("Invalid client profile")
        endpoint = Endpoint(**config["endpoint"])
        return cls(endpoint, timeout=timeout, **{
            k: profile.parent / config[k] for k in files
        })

    def status(self):
        return self._call({"type": "status"})

    def query(self, statement, params=()):
        """Read-only SELECT/EXPLAIN outside transactions; must use quorum path."""
        return self._call({"type": "query", "sql": statement, "params": _params(params)})

    def sql(self, statement, params=(), *, request_id=None, tx=None):
        """Replicated SQL. Retain the supplied ID; never auto-replay a mutation."""
        body = {"type": "sql", "sql": statement, "params": _params(params),
                "request_id": uuid.uuid4().hex if request_id is None else _identifier(request_id)}
        if tx is not None:
            body["tx"] = _identifier(tx)
        return self._call(body)

    def _call(self, body):
        if "sql" in body and (not isinstance(body["sql"], str) or not body["sql"].strip()):
            raise ValueError("SQL required")
        packet = json.dumps({**body, "token": self._token}, allow_nan=False,
                            ensure_ascii=False, separators=(",", ":")).encode("utf-8") + b"\n"
        if len(packet) > INPUT:
            raise ValueError("TITAN input frame too large")
        endpoint = self._endpoint
        deadline = time.monotonic() + self._timeout
        with socket.create_connection((endpoint.address, endpoint.port),
                                      timeout=_remaining(deadline)) as raw:
            raw.settimeout(_remaining(deadline))
            with self._context.wrap_socket(raw, server_hostname=endpoint.server_name) as stream:
                fingerprint = hashlib.sha256(stream.getpeercert(binary_form=True)).hexdigest()
                if stream.version() != "TLSv1.3" or not hmac.compare_digest(
                        fingerprint, endpoint.leaf_sha256.lower()):
                    raise TrustError("Server TLS certificate or version mismatch")
                stream.settimeout(_remaining(deadline))
                try:
                    stream.sendall(packet)
                    data = bytearray()
                    while len(data) <= OUTPUT:
                        stream.settimeout(_remaining(deadline))
                        chunk = stream.recv(min(65536, OUTPUT + 1 - len(data)))
                        if not chunk:
                            break
                        data.extend(chunk)
                        if b"\n" in chunk:
                            break
                    return self._validate(body, _decode(data))
                except (OSError, ProtocolError):
                    if body["type"] == "sql":
                        raise OutcomeUnknown(body["request_id"]) from None
                    raise

    @staticmethod
    def _validate(body, reply):
        if not reply["ok"]:
            code = reply.get("code")
            if not isinstance(code, str) or code not in {
                    "NOT_LEADER", "UNAUTHORIZED", "BAD_REQUEST", "SQL_ERROR",
                    "BUSY", "RATE_LIMIT"}:
                if body["type"] == "sql":
                    raise OutcomeUnknown(body["request_id"])
                raise ProtocolError("Unconfirmed TITAN response")
            raise Rejected(code, reply.get("leader_id"))
        if not isinstance(reply.get("result"), dict):
            raise ProtocolError("Invalid response result")
        if body["type"] != "status" and any(
                type(reply.get(field)) is not int or reply[field] < 0
                for field in ("index", "term")):
            raise ProtocolError("No valid index and term")
        if body["type"] == "query" and reply.get("read_path") != "quorum":
            raise ProtocolError("Read lacked quorum evidence")
        return reply


def main():
    parser = argparse.ArgumentParser(description="Run a read-only TITAN quorum query over mTLS")
    parser.add_argument("--profile", required=True, type=Path)
    args = parser.parse_args()
    try:
        statement = sys.stdin.buffer.read(INPUT + 1)
        if len(statement) > INPUT:
            raise ValueError("SQL too large")
        client = Client.from_profile(args.profile)
        print(json.dumps(client.query(statement.decode("utf-8")), allow_nan=False))
    except Rejected as error:
        print(str(error), file=sys.stderr)
        return 2
    except (ValueError, OSError, TypeError, TrustError, ProtocolError, RecursionError):
        print("Check the mTLS profile, target voter, connection and SQL.", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
