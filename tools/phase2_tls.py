#!/usr/bin/env python3
"""Exercise a real, ephemeral, loopback-only mTLS TITAN cluster. No live credentials."""
import argparse
import contextlib
import hashlib
import json
import os
from pathlib import Path
import secrets
import socket
import ssl
import subprocess
import tempfile
import time


def check(ok, label):
    if not ok:
        raise AssertionError(label)


def issue_certs(root):
    """Separate 1-day P-256 leaves and a private in-test CA. Never print keys."""
    def openssl(*args):
        subprocess.run(["openssl", *args], cwd=root, check=True,
                       stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, timeout=15)

    def private(name):
        openssl("genpkey", "-algorithm", "EC", "-pkeyopt", "ec_paramgen_curve:prime256v1",
                "-out", name + ".key")

    private("ca")
    openssl("req", "-new", "-x509", "-key", "ca.key", "-days", "1",
            "-subj", "/CN=TITAN-ephemeral-CA", "-out", "ca.pem",
            "-addext", "basicConstraints=critical,CA:TRUE",
            "-addext", "keyUsage=critical,keyCertSign,cRLSign")
    fingerprints = {}
    for name in ["1", "2", "3", "admin", "writer", "reader", "unregistered"]:
        private(name)
        openssl("req", "-new", "-key", name + ".key", "-subj", "/CN=" + name, "-out", "leaf.csr")
        ext = "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\n"
        ext += ("extendedKeyUsage=serverAuth,clientAuth\nsubjectAltName=IP:127.0.0.1\n"
                if name.isdecimal() else "extendedKeyUsage=clientAuth\n")
        (root / "leaf.ext").write_text(ext, encoding="ascii")
        openssl("x509", "-req", "-in", "leaf.csr", "-CA", "ca.pem", "-CAkey", "ca.key",
                "-CAcreateserial", "-extfile", "leaf.ext", "-days", "1", "-out", name + ".pem")
        der = ssl.PEM_cert_to_DER_cert((root / (name + ".pem")).read_text())
        fingerprints[name] = hashlib.sha256(der).hexdigest()
    return fingerprints


def ephemeral_endpoints():
    with contextlib.ExitStack() as stack:
        ports = {}
        for n in ("1", "2", "3"):
            s = stack.enter_context(socket.socket())
            s.bind(("127.0.0.1", 0))
            ports[n] = s.getsockname()
        return ports


def run(binary, root):
    before_sha256 = hashlib.sha256(binary.read_bytes()).hexdigest()
    certs = issue_certs(root)
    nodes = ephemeral_endpoints()
    peers = ",".join(f"{n}={h}:{p}" for n, (h, p) in nodes.items())
    roles = ("admin", "writer", "reader")
    tokens = {name: secrets.token_hex(32) for name in (*roles, "peer")}
    # Do not inherit host or Compose TITAN settings.
    cfg = {k: v for k, v in os.environ.items() if k in {"PATH","LANG","LC_ALL","TMPDIR"}}
    cfg.update(TITAN_TOKEN=tokens["admin"], TITAN_PEER_TOKEN=tokens["peer"],
               TITAN_READER_TOKEN=tokens["reader"], TITAN_WRITER_TOKEN=tokens["writer"],
               TITAN_READER_TABLES='["ledger"]', TITAN_WRITER_TABLES='["ledger"]',
               TITAN_REQUIRE_TLS="1", TITAN_TLS_CA=str(root / "ca.pem"),
               TITAN_TLS_PEER_PINS=json.dumps({n: certs[n] for n in nodes}),
               TITAN_TLS_ROLE_PINS=json.dumps({r: certs[r] for r in roles}))
    def settings(n):
        return {**cfg, "TITAN_TLS_CERT": str(root / (n + ".pem")),
                "TITAN_TLS_KEY": str(root / (n + ".key"))}

    def args(n):
        return [binary, "--id", n, "--data", str(root / ("node-" + n)), "--peers", peers]

    startup_failures = {}
    for test, changes in {
        "missing_key": {"TITAN_TLS_KEY": None},
        "wrong_node_san": {},
        "mismatched_key": {"TITAN_TLS_KEY": str(root / "3.key")},
        "mismatched_local_pin": {"TITAN_TLS_PEER_PINS": json.dumps({"1": certs["2"], "2": certs["1"], "3": certs["3"]})},
        "missing_role_pin": {"TITAN_TLS_ROLE_PINS": "{}"},
        "duplicate_leaf": {"TITAN_TLS_ROLE_PINS": json.dumps({r: certs["admin"] for r in roles})},
        "malformed_acl": {"TITAN_WRITER_TABLES": "not-json"},
        "typo_in_acl": {"TITAN_WRITER_TABLE": '["other"]'},
    }.items():
        env = {k: v for k, v in {**settings("1"), **changes}.items() if v is not None}
        command = args("1")
        if test == "wrong_node_san":
            command[-1] = peers.replace("1=127.0.0.1:", "1=127.0.0.2:")
        result = subprocess.run(command, env=env, cwd=root, capture_output=True, timeout=5)
        check(result.returncode == 1 and b"InvalidInput" in result.stderr, test)
        check(not any(t.encode() in result.stderr for t in tokens.values()), "startup token logged")
        startup_failures[test] = result.returncode
    check(not (root / "node-1").exists(), "configuration rejected after opening data")

    def connect(n, role="admin", server="127.0.0.1", version=ssl.TLSVersion.TLSv1_3):
        ctx = ssl.create_default_context(cafile=str(root / "ca.pem"))
        ctx.minimum_version = version
        ctx.maximum_version = version
        if role:
            ctx.load_cert_chain(root / (role + ".pem"), root / (role + ".key"))
        with socket.create_connection(nodes[n], timeout=3) as sock:
            stream = ctx.wrap_socket(sock, server_hostname=server)
        if hashlib.sha256(stream.getpeercert(binary_form=True)).hexdigest() != certs[n]:
            stream.close()
            raise AssertionError("incorrect server leaf")
        return stream

    def request(n, role="admin", kind="status", sql=None, as_role=None, **extra):
        payload = dict(type=kind, token=tokens[as_role or role], **extra)
        if sql is not None:
            payload["sql"] = sql
        with connect(n, role) as stream:
            check(stream.version() == "TLSv1.3", "expected TLS v1.3")
            stream.settimeout(10)
            stream.sendall(json.dumps(payload).encode() + b"\n")
            with stream.makefile("rb") as f:
                response = f.readline(8 * 1024 * 1024 + 1)
        check(response.endswith(b"\n"), "truncated response")
        check(not any(t.encode() in response for t in tokens.values()), "token in response")
        return json.loads(response)

    def sql(n, role, text, kind="sql", **extra):
        result = request(n, role, kind, text, **extra)
        check(result["ok"], f"expected {text} success, got {result.get('code')}")
        return result

    running = {}

    def wait_for_leader():
        limit = time.monotonic() + 15
        while time.monotonic() < limit:
            check(all(p.poll() is None for p in running.values()), "unexpected node exit")
            try:
                status = {i: request(i)["result"] for i in running}
                claimed = [i for i in status if status[i]["role"] == "leader"]
                if len(claimed) == 1 and all(s["leader_id"] == int(claimed[0]) for s in status.values()):
                    check(all(s["security"]["transport"] == "mutual_tls" and
                              s["security"]["peer_pinning"] for s in status.values()), "status drift")
                    return claimed[0]
            except (ConnectionError, socket.timeout):
                pass
            time.sleep(.05)
        raise TimeoutError("no converged leader")

    def launch(n):
        with (root / ("node-" + n + ".log")).open("ab") as log:
            running[n] = subprocess.Popen(args(n), cwd=root, env=settings(n),
                                          stdout=log, stderr=subprocess.STDOUT)

    def stop(n):
        process = running[n]
        if process.poll() is None:
            process.kill()  # only this disposable child, never a service or external PID
        process.wait(timeout=8)
        del running[n]

    handshake_denials = []
    role_denials = {}
    observations = []
    try:
        for i in nodes:
            launch(i)
        leader = wait_for_leader()
        before = request(leader)["result"]["security"]
        for test, options in [
            ("no_client_cert", {"role": None}),
            ("unknown_leaf", {"role": "unregistered"}),
            ("wrong_server_name", {"server": "wrong.invalid"}),
            ("TLS1.2", {"version": ssl.TLSVersion.TLSv1_2}),
            ("plaintext", None),
        ]:
            try:
                stream = (socket.create_connection(nodes[leader], timeout=3)
                          if options is None else connect(leader, **options))
                with stream:
                    stream.sendall(b"{}\n")
                    # An application-level error would mean the TLS gate was bypassed.
                    response = stream.recv(256)
                    check(not response or (options is None and response.startswith(b"\x15\x03")),
                          "unexpected application response: " + test)
                    check(test not in ("wrong_server_name", "TLS1.2"), "wrong version or name accepted")
            except ssl.SSLCertVerificationError:
                check(test == "wrong_server_name", "unexpected server verification failure")
            except (ConnectionError, ssl.SSLError):
                check(test != "wrong_server_name", "wrong reason for hostname rejection")
            handshake_denials.append(test)
        # Inbound TLS failures are a process-local counter. Capture them
        # on this leader before killing it, not on its fresh replacement.
        after = request(leader)["result"]["security"]
        check(after["handshake_errors"] - before["handshake_errors"] >= 4, "missing TLS rejections")
        sql(leader, "admin", "CREATE TABLE ledger (id INTEGER PRIMARY KEY, balance INTEGER)")
        sql(leader, "admin", "CREATE TABLE private_data (id INTEGER PRIMARY KEY)")
        sql(leader, "admin", "BEGIN", tx="same-client-id")
        sql(leader, "writer", "BEGIN", tx="same-client-id")
        sql(leader, "writer", "INSERT INTO ledger VALUES (1, 41)", tx="same-client-id")
        sql(leader, "writer", "COMMIT", tx="same-client-id")
        sql(leader, "admin", "ROLLBACK", tx="same-client-id")
        for _ in range(2):
            sql(leader, "writer", "UPDATE ledger SET balance=balance+1 WHERE id=1", request_id="once")
        expected = [[1, 42]]
        def verify_read(stage, node, kind="query"):
            reply = sql(node, "reader", "SELECT * FROM ledger", kind)
            check(reply["result"]["rows"] == expected, stage)
            if kind == "query":
                check(reply["read_path"] == "quorum", "wrong quorum read path")
            observations.append(dict(stage=stage, voter=node, rows=reply["result"]["rows"],
                                     term=reply["term"], index=reply["index"],
                                     path=reply.get("read_path", "replicated_sql")))

        verify_read("deduplicated_update", leader, "sql")
        for test, role, kind, text, extra in [
            ("reader_wrong_token", "reader", "status", None, {"as_role": "admin"}),
            ("reader_write", "reader", "sql", "DELETE FROM ledger", {}),
            ("reader_session", "reader", "sql", "SELECT * FROM ledger", {"tx": "same-client-id"}),
            ("writer_ddl", "writer", "sql", "DROP TABLE ledger", {}),
            ("writer_control", "writer", "checkpoint", None, {}),
            ("writer_unauthorized_table", "writer", "sql", "INSERT INTO private_data VALUES (42)", {}),
            ("reader_subquery", "reader", "sql", "SELECT * FROM ledger WHERE id IN (SELECT id FROM private_data)", {}),
            ("reader_cte", "reader", "query", "WITH q AS (SELECT * FROM private_data) SELECT * FROM q", {}),
            ("admin_mutation_as_query", "admin", "query", "DELETE FROM ledger", {}),
        ]:
            result = request(leader, role, kind, text, **extra)
            check(result.get("code") == "UNAUTHORIZED", "expected denial " + test)
            role_denials[test] = result["code"]
        verify_read("before_kill", leader)
        stop(leader)
        replacement = wait_for_leader()
        verify_read("on_successor", replacement)
        launch(leader)
        current = wait_for_leader()
        verify_read("after_rejoin", current)
        statuses = {n: request(n)["result"] for n in nodes}
    finally:
        for n in list(running):
            stop(n)

    files = [f for f in root.rglob("*") if f.is_file() and f.relative_to(root).parts[0].startswith("node-")]
    check(files and all(not any(t.encode() in f.read_bytes() for t in tokens.values()) for f in files),
          "top-level test token in storage or diagnostics")
    check(hashlib.sha256(binary.read_bytes()).hexdigest() == before_sha256, "binary changed during run")
    return {"ok": True, "binary_sha256": before_sha256,
            "openssl": ssl.OPENSSL_VERSION, "transport": "TLSv1.3 mutual", "voters": len(nodes),
            "leader": leader, "successor": replacement, "after_rejoin": current,
            "server_security": {n: s["security"] for n, s in statuses.items()},
            "failed_startup": startup_failures, "transport_denials": handshake_denials,
            "role_denials": role_denials, "files_checked_for_credentials": len(files),
            "leader_pre_kill_handshake_errors_before": before["handshake_errors"],
            "leader_pre_kill_handshake_errors_after": after["handshake_errors"],
            "reads": observations, "verified_rows": observations[-1]["rows"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="titan-mtls-") as directory:
        print(json.dumps(run(args.binary.resolve(strict=True), Path(directory)), sort_keys=True, indent=2))


if __name__ == "__main__":
    main()
