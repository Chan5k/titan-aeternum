#!/usr/bin/env python3
"""Dependency-free checks; pass a trusted pinned ELF to include real native lab runs."""

import argparse
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import secrets
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

sys.dont_write_bytecode = True
ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tools"))
import convergence_cluster_lab as lab

SCRIPT = ROOT / "tools" / "convergence_cluster_lab.py"
EXAMPLE = ROOT / "deploy" / "convergence" / "bastion-lab.json"
NATIVE = None
DIGEST = None


def status_row(voter, ports):
    return {"id": voter, "role": "leader" if voter == 1 else "follower", "leader_id": 1,
            "term": 2, "commit_index": 3, "applied_index": 3, "last_log_index": 3,
            "peers": [{"id": n, "addr": f"127.0.0.1:{port}"} for n, port in ports.items() if n != voter],
            "engine": {"data_sha256": "a" * 64},
            "security": {"transport": "plaintext", "reader": True, "writer": True,
                         "reader_table_scope": True, "writer_table_scope": True}}


class LabTests(unittest.TestCase):
    def test_default_does_not_launch_or_open_sockets(self):
        with patch.object(lab.Cluster, "start", side_effect=AssertionError), \
             patch.object(lab, "new_fixture", side_effect=AssertionError), \
             patch.object(lab.socket, "socket", side_effect=AssertionError), \
             patch("builtins.print") as output:
            self.assertEqual(lab.main([str(EXAMPLE)]), 0)
        self.assertEqual(json.loads(output.call_args.args[0])["state"], "planned_not_provisioned")

    def test_default_refuses_simulated_execution_flags(self):
        result = subprocess.run([sys.executable, "-B", str(SCRIPT), str(EXAMPLE), "--reopen"],
                                capture_output=True, text=True, timeout=5)
        self.assertEqual(result.returncode, 2)
        self.assertIn("require --execute-lab", result.stderr)
        self.assertFalse(result.stdout)

    def test_dedicated_non_inherited_distinct_scoped_tokens(self):
        with patch.dict(os.environ, {"TITAN_ALLOW_PRIVATE_BIND": "1", "TITAN_TOKEN": "DO_NOT_USE",
                                     "UNRELATED_TEST_SECRET": "DO_NOT_USE", "LD_PRELOAD": "DO_NOT_USE"}):
            first, second = lab.clean_lab_env(), lab.clean_lab_env()
        self.assertEqual(set(first), set(lab.CREDENTIALS) | {"TITAN_READER_TABLES", "TITAN_WRITER_TABLES"})
        self.assertEqual(len({first[key] for key in lab.CREDENTIALS}
                             | {second[key] for key in lab.CREDENTIALS}), 8)
        self.assertTrue(all(lab.SHA.fullmatch(first[key]) for key in lab.CREDENTIALS))
        self.assertEqual(json.loads(first["TITAN_READER_TABLES"]), [lab.TABLE])
        self.assertEqual(json.loads(first["TITAN_WRITER_TABLES"]), [lab.TABLE])

    def test_existing_listener_is_never_contacted_or_closed(self):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.bind((lab.HOST, 0))
            listener.listen()
            with ExitStack() as stack:
                with self.assertRaisesRegex(lab.LabError, "already in use"):
                    lab.socket_reservations({1: listener.getsockname()[1]}, stack)
            listener.settimeout(.03)
            with self.assertRaises(TimeoutError):
                listener.accept()
            self.assertTrue(listener.getsockopt(socket.SOL_SOCKET, socket.SO_ACCEPTCONN))

    def test_request_refuses_to_open_socket_without_owned_bind_evidence(self):
        cluster = lab.Cluster(None, None, {1: 20000}, 2)
        with patch.object(cluster, "live"), patch.object(lab.socket, "socket", side_effect=AssertionError):
            with self.assertRaisesRegex(lab.LabError, "without owned bind evidence"):
                cluster.request(1, "TITAN_TOKEN", "status")

    def test_bind_evidence_must_match_node_port_and_complete_line(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "bind.log"
            record = {"kind": "listen", "node": 1, "detail": "Node 1 listening at 127.0.0.1:20000"}
            path.write_text(json.dumps(record), encoding="utf-8")
            self.assertFalse(lab.bound_log(path, 1, 20000))
            path.write_text("invalid json\n" + json.dumps(record) + "\n", encoding="utf-8")
            self.assertFalse(lab.bound_log(path, 2, 20000))
            self.assertFalse(lab.bound_log(path, 1, 20001))
            self.assertTrue(lab.bound_log(path, 1, 20000))

    def test_ndjson_is_bounded_and_rejects_trailing_or_malformed_data(self):
        for payload in (b'{"ok":true}\n', b'{"ok":true}\n{}\n', b'{"ok":true}', b'{"a":NaN}\n',
                        b'\xff\n', b'{} '.ljust(33, b" ") + b"\n", b'[]\n'):
            with self.subTest(payload=payload), patch.object(lab, "MAX_REPLY", 32):
                a, b = socket.socketpair()
                with a, b:
                    b.sendall(payload)
                    b.shutdown(socket.SHUT_WR)
                    if payload == b'{"ok":true}\n':
                        self.assertEqual(lab.bounded_json_reply(a, time.monotonic() + 1), {"ok": True})
                    else:
                        with self.assertRaisesRegex(lab.LabError, "bounded NDJSON"):
                            lab.bounded_json_reply(a, time.monotonic() + 1)

    def test_negative_status_rejects_wrong_topology_scopes_and_invalid_indices(self):
        ports = {1: 20001, 2: 20002, 3: 20003}
        for change in (
            {"id": True}, {"leader_id": False}, {"applied_index": True}, {"commit_index": -1},
            {"peers": []}, {"engine": {"data_sha256": "bad"}},
            {"security": {"transport": "plaintext"}},
        ):
            with self.subTest(change=change):
                with self.assertRaises(lab.LabError):
                    lab.canonical_status({**status_row(1, ports), **change}, 1, ports)

    def test_consensus_refuses_partial_apply_divergence_and_no_leader(self):
        for count in (1, 3):
            ports = {i: 20000 + i for i in range(1, count + 1)}
            good = [lab.canonical_status(status_row(i, ports), i, ports) for i in ports]
            self.assertEqual(lab.aligned(good, 3)["leader"], 1)
            self.assertIsNone(lab.aligned(good, 4))
            changes = [
                {"applied_index": 2}, {"leader_id": None}, {"engine_data_sha256": "b" * 64},
                {"role": "candidate"}, {"term": 1},
            ]
            if count > 1:
                for change in changes:
                    self.assertIsNone(lab.aligned(good[:-1] + [{**good[-1], **change}], 3))
            self.assertIsNone(lab.aligned([{**row, "role": "follower"} for row in good], 1))

    def test_cancellation_deferred_to_safe_point(self):
        with patch.object(lab, "_CANCELLED", False):
            lab.signal_interruption(signal.SIGTERM, None)
            with self.assertRaises(KeyboardInterrupt):
                lab.check_cancelled()

    @unittest.skipUnless(sys.platform.startswith("linux"), "ownership/mode test needs Linux")
    def test_scratch_refuses_shared_directories_and_symlink_paths(self):
        with tempfile.TemporaryDirectory() as parent:
            root = Path(parent)
            self.assertEqual(lab.private_parent(root), root)
            fixture = lab.new_fixture(root)
            self.assertEqual(stat.S_IMODE(fixture.stat().st_mode), 0o700)
            shared = root / "shared"
            shared.mkdir()
            shared.chmod(0o755)
            with self.assertRaisesRegex(lab.LabError, "private directory"):
                lab.private_parent(shared)
            alias = root / "alias"
            alias.symlink_to(fixture, target_is_directory=True)
            with self.assertRaisesRegex(lab.LabError, "symlink"):
                lab.private_parent(alias)

    @unittest.skipUnless(sys.platform.startswith("linux"), "binary policy test needs Linux")
    def test_binary_policy_is_elf_pinned_and_non_symlink(self):
        with tempfile.TemporaryDirectory() as parent:
            root = Path(parent)
            binary = root / "titan"
            binary.write_bytes(b"#!/bin/sh\nexit 0\n")
            binary.chmod(0o700)
            digest = hashlib.sha256(binary.read_bytes()).hexdigest()
            with self.assertRaisesRegex(lab.LabError, "ELF"):
                lab.NativeBinary.verify(binary, digest)
            # A header-shaped byte fixture exercises hash logic; never execute it.
            binary.write_bytes(b"\x7fELF" + b"\x00" * 200)
            digest = hashlib.sha256(binary.read_bytes()).hexdigest()
            with self.assertRaisesRegex(lab.LabError, "does not match"):
                lab.NativeBinary.verify(binary, "0" * 64)
            checked = lab.NativeBinary.verify(binary, digest)
            checked.assert_unchanged()
            binary.write_bytes(b"\x7fELFchanged")
            with self.assertRaisesRegex(lab.LabError, "changed"):
                checked.assert_unchanged()
            nested = root / "nested"
            nested.mkdir()
            link = nested / "titan"
            link.symlink_to(binary)
            with self.assertRaisesRegex(lab.LabError, "symlink"):
                lab.NativeBinary.verify(link, digest)


def local_fixture_ports(voters):
    for _ in range(40):
        base = 20000 + secrets.randbelow(20000 - voters + 1)
        try:
            with ExitStack() as stack:
                lab.socket_reservations({n: base + n - 1 for n in range(1, voters+1)}, stack)
                return base
        except lab.LabError:
            continue
    raise AssertionError("no disposable policy ports available for the test")


def invocation(root, profile, port, digest=None, reopen=True):
    path = root / "fixture.json"
    path.write_text(json.dumps({"schema_version": 1, "name": "real-smoke-test",
                               "profile": profile, "base_port": port}), encoding="utf-8")
    main = [sys.executable, "-B", str(SCRIPT), str(path), "--execute-lab",
            "--binary", str(NATIVE), "--expected-sha256", digest or DIGEST,
            "--work-parent", str(root), "--timeout-seconds", "6"]
    return main + (["--reopen"] if reopen else [])


class NativeTests(unittest.TestCase):
    def run_profile(self, profile, count, reopen):
        with tempfile.TemporaryDirectory(prefix="titan-convergence-native-test-") as temp:
            root = Path(temp)
            port = local_fixture_ports(count)
            env = {**os.environ, "TITAN_ALLOW_PRIVATE_BIND": "1", "TITAN_REQUIRE_TLS": "1",
                   "TITAN_TOKEN": "unrelated-fixture-placeholder", "TITAN_RAFT_PIPELINE": "not-valid"}
            result = subprocess.run(invocation(root, profile, port, reopen=reopen),
                                    env=env, capture_output=True, text=True, timeout=40)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertFalse(result.stderr)
            report = json.loads(result.stdout)
            self.assertEqual(report["state"], "verified_lab_smoke_and_stopped")
            self.assertEqual(report["binary_sha256"], DIGEST)
            self.assertEqual(len(report["voters"]), count)
            self.assertEqual(report["quorum"], count // 2 + 1)
            fixture = Path(report["fixture"])
            self.assertEqual(fixture.parent, root)
            self.assertEqual(stat.S_IMODE(fixture.stat().st_mode), 0o700)
            self.assertTrue(all((fixture / row["fixture_subdir"]).is_dir() for row in report["voters"]))
            proof = report["evidence"]
            phases = [proof["after_insert"]]
            self.assertEqual(proof["read"]["read_path"], "quorum")
            self.assertTrue(proof["read"]["exact_fixture_match"])
            if reopen:
                phases.append(proof["reopen"]["consensus"])
                self.assertEqual(proof["reopen"]["read"]["read_path"], "quorum")
                self.assertTrue(proof["reopen"]["read"]["exact_fixture_match"])
            else:
                self.assertIsNone(proof["reopen"])
            for p in phases:
                self.assertGreaterEqual(p["aligned_index"], proof["insert_index"])
                self.assertEqual(len(p["status"]), count)
                self.assertEqual(len({row["engine_data_sha256"] for row in p["status"]}), 1)
            with ExitStack() as stack:
                lab.socket_reservations({n: port + n - 1 for n in range(1, count+1)}, stack)
            compact = {"profile": profile, "voters": count, "insert": proof["insert_index"],
                       "aligned_index": proof["after_insert"]["aligned_index"],
                       "reopen_index": proof["reopen"]["read"]["index"] if reopen else None,
                       "after_insert_sha256": proof["after_insert"]["status"][0]["engine_data_sha256"],
                       "reopen_sha256": phases[-1]["status"][0]["engine_data_sha256"] if reopen else None,
                       "ports_released": True}
            print(json.dumps(compact, sort_keys=True), flush=True)

    def test_native_single_voter_and_cold_reopen(self):
        self.run_profile("single-voter", 1, True)

    def test_native_three_voters_and_cold_reopen(self):
        self.run_profile("replicated-three", 3, True)

    def test_native_default_stops_without_a_reopen(self):
        self.run_profile("single-voter", 1, False)

    def test_native_wrong_hash_has_no_fixture_or_native_activity(self):
        with tempfile.TemporaryDirectory(prefix="titan-convergence-denial-") as temp:
            root = Path(temp)
            result = subprocess.run(invocation(root, "single-voter", local_fixture_ports(1), "0" * 64),
                                    capture_output=True, text=True, timeout=5)
            self.assertEqual(result.returncode, 2)
            self.assertIn("SHA-256 does not match", result.stderr)
            self.assertEqual([p.name for p in root.iterdir()], ["fixture.json"])
            self.assertFalse(result.stdout)

    def test_native_occupied_second_voter_refuses_before_launch(self):
        with tempfile.TemporaryDirectory(prefix="titan-convergence-occupied-") as temp:
            root = Path(temp)
            port = local_fixture_ports(3)
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
                listener.bind((lab.HOST, port + 1))
                listener.listen()
                result = subprocess.run(invocation(root, "replicated-three", port),
                                        capture_output=True, text=True, timeout=5)
                self.assertEqual(result.returncode, 2)
                self.assertIn("loopback port for voter 2", result.stderr)
                self.assertFalse(result.stdout)
                fixtures = list(root.glob("convergence-lab-*"))
                self.assertEqual(len(fixtures), 1)
                self.assertEqual(list(fixtures[0].iterdir()), [])
                listener.settimeout(.03)
                with self.assertRaises(TimeoutError):
                    listener.accept()


def main():
    global NATIVE, DIGEST
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--native-binary", type=Path)
    parser.add_argument("--native-sha256")
    options, remaining = parser.parse_known_args()
    NATIVE, DIGEST = options.native_binary, options.native_sha256
    if (NATIVE is None) != (DIGEST is None):
        parser.error("--native-binary and --native-sha256 must be supplied together")
    if NATIVE is not None and (not sys.platform.startswith("linux") or os.geteuid() == 0):
        parser.error("real launches require Linux or WSL as an ordinary non-root user")
    loader = unittest.TestLoader()
    suite = loader.loadTestsFromTestCase(LabTests)
    if NATIVE is not None:
        suite.addTests(loader.loadTestsFromTestCase(NativeTests))
    else:
        print("Native integration tests not requested.", file=sys.stderr)
    runner = unittest.TextTestRunner(verbosity=2 if "-v" in remaining else 1)
    if set(remaining) - {"-v"}:
        parser.error("unknown test flags")
    raise SystemExit(0 if runner.run(suite).wasSuccessful() else 1)


if __name__ == "__main__":
    main()
