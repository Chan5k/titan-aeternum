#!/usr/bin/env python3
"""Offline upgrade and native role workflows, using two real build artifacts.

Pass --legacy-binary (guarded SQL, PR #1) and --binary (incremental SQL).
The corresponding --legacy-sha256 and --sha256 pin the files for this run.
Only an ephemeral single-voter loopback fixture is used. JSONL on stdout.
No binary or credential is a repository fixture.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import tempfile

import core_qualification_guarded_live as native
from core_qualification_guarded_live import check, evidence


def stage(path, destination, expected):
    shutil.copyfile(path, destination)
    digest = hashlib.sha256(destination.read_bytes()).hexdigest()
    check(digest == expected, f"{destination.name} SHA-256 mismatch: {digest}")
    destination.chmod(0o500)
    return destination


def state(engine):
    digest = engine["data_sha256"]
    check(isinstance(digest, str) and len(digest) == 64, "invalid state digest")
    return {k: engine[k] for k in ("data_sha256", "version", "deduplicated", "writes")}


class LocalNode(native.PrivateCluster):
    def __init__(self, binary, legacy, root):
        super().__init__(binary, root)
        self.legacy = legacy
        self.data = root / "node"
        self.peers = f"1=127.0.0.1:{self.ports[1]}"
        self.reader, self.writer = secrets.token_hex(24), secrets.token_hex(24)

    def env(self, writer_tables=("ledger",), opt_in=False):
        clean = {k: v for k, v in os.environ.items() if not k.upper().startswith("TITAN_")}
        clean.update(TITAN_TOKEN=self.admin, TITAN_PEER_TOKEN=self.peer,
                     TITAN_READER_TOKEN=self.reader, TITAN_WRITER_TOKEN=self.writer,
                     TITAN_READER_TABLES=json.dumps(["ledger"]),
                     TITAN_WRITER_TABLES=json.dumps(writer_tables))
        if opt_in:
            clean["TITAN_INCREMENTAL_SQL"] = "1"
        return clean

    def serve(self, binary):
        return [binary, "--id", "1", "--peers", self.peers, "--data", self.data]

    def boot(self, legacy=False, **policy):
        check(not self.processes, "double start")
        with (self.root / "node.log").open("ab") as log:
            self.processes[1] = subprocess.Popen(
                self.serve(self.legacy if legacy else self.binary), env=self.env(**policy),
                stdin=subprocess.DEVNULL, stdout=log, stderr=log)
        return self.elect()["engine"]

    def inspect(self):
        return self.ok(1, {"type": "status"})["result"]["engine"]

    def run_cli(self, command, label, expected_error=None):
        result = subprocess.run(command, env=self.env(), stdin=subprocess.DEVNULL,
                                capture_output=True, text=True, timeout=12)
        if expected_error is None:
            check(result.returncode == 0, f"{label} failed, exit {result.returncode}")
        else:
            check(result.returncode > 0 and expected_error in result.stderr,
                  f"{label} did not fail as expected, exit {result.returncode}")
        evidence(label, exit_code=result.returncode, matched_stderr=expected_error)

    def migrate(self, label, expected_error=None):
        self.run_cli([self.binary, "migrate-incremental", "--data", self.data],
                     label, expected_error)

    def refuse_downgrade(self, label):
        check(not self.processes, "another node is running")
        self.run_cli(self.serve(self.legacy), label, "transaction state missing or unsupported format")

    def denied(self, role_token, req, label):
        before = self.inspect()
        reply = self.request(1, {**req, "token": role_token})
        check(reply.get("ok") is False and reply.get("code") == "UNAUTHORIZED"
              and "result" not in reply, f"{label}: expected authorization denial without result")
        after = self.inspect()
        check(state(before) == state(after) and before["applied_index"] == after["applied_index"],
              f"{label}: denial changed logical state or consumed an entry")
        evidence(label, code=reply["code"], applied_index=after["applied_index"])

    def read(self, token, balance):
        response = self.ok(1, {"type": "query", "token": token,
                               "sql": "SELECT id, balance FROM ledger ORDER BY id"})
        check(response["read_path"] == "quorum" and response["result"]["rows"] == [[1, balance]],
              f"expected quorum read with balance {balance}")
        return response["result"]["rows"]

    def replay(self, token, req, original, balance, label):
        before = self.inspect()
        again = self.ok(1, {**req, "token": token})
        after = self.inspect()
        check(native.semantic(again) == native.semantic(original) and
              again["result"]["affected"] == 1, f"{label}: wrong receipt")
        check(state(after) == {**state(before), "deduplicated": before["deduplicated"] + 1}
              and before["incremental_overlay"] == after["incremental_overlay"],
              f"{label}: request not replayed exactly once")
        evidence(label, original_index=original["index"], retry_index=again["index"],
                 rows=self.read(self.reader, balance), **state(after))


def run(node):
    # A genuine old-format guarded receipt and committed SQL image.
    node.boot(legacy=True)
    node.ok(1, {"type": "sql", "sql": "CREATE TABLE ledger (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL)"})
    seeded = node.ok(1, {"type": "sql", "sql": "INSERT INTO ledger VALUES (1, 0)"})
    deadline = seeded["index"] + 64
    old_req = native.update(1, 5, rid=native.guard(deadline, 1))
    old_reply = node.ok(1, old_req)
    saved = node.inspect()
    evidence("pr1_native", rows=node.read(node.reader, 5), **state(saved))
    node.stop(1)

    node.migrate("offline_upgrade")
    node.migrate("repeat_upgrade")
    node.refuse_downgrade("pr1_refuses_migrated_anchor")
    # Do not let opt-in at startup mask a migration that did nothing.
    cold = node.boot()
    check(state(cold) == state(saved) and cold["incremental_overlay"]["rows"] == 0,
          "offline migration did not preserve the old head as a V3 anchor")
    node.migrate("active_node_lock", "Cannot lock node directory")
    node.replay(node.admin, old_req, old_reply, 5, "retained_pr1_receipt")
    node.stop(1)
    node.boot(opt_in=True)

    # Same guarded public ID and SQL, two distinct roles: two effects.
    req = native.update(1, 7, rid=native.guard(deadline, 2))
    node.denied(node.reader, req, "reader_cannot_update")
    receipts = []
    for role, token, balance in (("admin", node.admin, 12), ("writer", node.writer, 19)):
        prior = node.inspect()
        reply = node.ok(1, {**req, "token": token})
        engine = node.inspect()
        profile = engine["last_local_apply"]
        check(reply["result"]["affected"] == 1 and engine["version"] == reply["index"]
              and profile["index"] == prior["applied_index"] + 1 == reply["index"]
              and engine["writes"] == prior["writes"] + 1
              and engine["deduplicated"] == prior["deduplicated"], f"{role} did not commit once")
        check(profile["incremental"] is True and profile["logical_image_bytes"] == 0
              and profile["incremental_payload_bytes"] > 0
              and engine["incremental_overlay"]["rows"] == 1, f"{role} did not use row overlay")
        evidence(f"{role}_point_commit", rows=node.read(token, balance),
                 payload_bytes=profile["incremental_payload_bytes"],
                 logical_image_bytes=profile["logical_image_bytes"], **state(engine))
        receipts.append(reply)
    node.denied(node.reader, req, "reader_cannot_replay_writer_receipt")
    saved = node.inspect()
    node.stop(1)

    node.refuse_downgrade("pr1_refuses_active_row_overlay")
    prior_writer, node.writer = node.writer, secrets.token_hex(24)
    cold = node.boot(opt_in=True)
    check(state(cold) == state(saved) and cold["incremental_overlay"] == saved["incremental_overlay"],
          "cold open after PR1 refusal did not preserve active overlay")
    node.denied(prior_writer, req, "rotated_credential_rejected")
    node.replay(node.writer, req, receipts[1], 19, "writer_rotation")
    node.replay(node.admin, req, receipts[0], 19, "admin_restart")
    node.stop(1)

    node.boot(writer_tables=[], opt_in=True)
    node.denied(node.writer, req, "revoked_writer_cannot_replay")
    node.denied(node.writer, native.update(1, 9, rid=native.guard(deadline, 3)),
                "revoked_writer_cannot_mutate")
    node.denied(node.writer, {"type": "query", "sql": "SELECT * FROM ledger"},
                "revoked_writer_cannot_read")
    node.read(node.reader, 19)
    node.stop(1)

    # A changed set that includes the original table must retain the old identity.
    node.boot(writer_tables=["other", "ledger"], opt_in=True)
    node.replay(node.writer, req, receipts[1], 19, "restored_grant_replay")
    node.stop(1)
    evidence("cli_acceptance_passed", voters=1, transport="loopback_native_json")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--legacy-binary", required=True, type=Path)
    parser.add_argument("--sha256", required=True)
    parser.add_argument("--legacy-sha256", required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="titan-cli-acceptance-") as directory:
        root = Path(directory)
        candidate = stage(args.binary, root / "candidate", args.sha256)
        legacy = stage(args.legacy_binary, root / "legacy", args.legacy_sha256)
        check(args.sha256 != args.legacy_sha256, "need two distinct builds")
        evidence("binaries", sha256=args.sha256, legacy_sha256=args.legacy_sha256)
        node = LocalNode(candidate, legacy, root)
        try:
            run(node)
        finally:
            node.dispose()


if __name__ == "__main__":
    main()
