#!/usr/bin/env python3
"""Native stopped-node V3 -> V4 conversion, guarded retries, real WAL deltas.

Linux ephemeral loopback fixtures, no customer database, no stored tokens.
The prior unmodified release must be supplied separately for downgrade checks.
"""
import argparse
import hashlib
from pathlib import Path
import secrets
import shutil
import statistics
import subprocess
import tempfile

from core_incremental_cli_acceptance import LocalNode, state
from core_incremental_three_voter import IncrementalCluster
from core_qualification_guarded_live import check, evidence, guard, update, run


def cli(node, name, reason=None):
    node.run_cli([node.binary, "migrate-metadata", "--data", node.data], name, reason)


def seed(node):
    # The *previous release* creates a genuine V3 overlay plus mixed receipt FIFO.
    node.boot(legacy=True, opt_in=True)
    node.ok(1, dict(type="sql", sql="CREATE TABLE ledger (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL)"))
    applied = node.ok(1, dict(type="sql", sql="INSERT INTO ledger VALUES (1, 0)"))["index"]
    for i in range(128):
        r = (update(1, 1, legacy=f"warm-{i}") if i % 2 == 0 else
             update(1, 1, rid=guard(applied+1, 1+i)))
        reply = node.ok(1, r)
        applied += 1
        check(reply["index"] == applied and reply["result"]["affected"] == 1, "warm frontier")
    old = node.inspect()
    check(old["incremental_overlay"]["rows"] == 1 and old["incremental_sql"] is True,
          "warmup did not reach V3")
    node.read(node.reader, 128)
    node.stop(1)
    return old, r, reply


def measure(node, mode, old):
    cold = node.boot()
    check(cold["incremental_metadata"] == (mode == "v4")
          and state(cold) == state(old) and cold["incremental_overlay"] == old["incremental_overlay"],
          "migration changed engine state")
    wal = node.data / "engine" / "titan.wal"
    entries = []
    for i in range(64):
        at = cold["applied_index"] + 1
        size = wal.stat().st_size
        r = update(1, 1, rid=guard(at, 1000+i))
        reply = node.ok(1, r)
        new = node.inspect()
        p = new["last_local_apply"]
        check(reply["index"] == new["applied_index"] == p["index"] == at
              and p["incremental"] and p["logical_image_bytes"] == 0
              and new["storage"]["sequence"] == cold["storage"]["sequence"]+1
              and reply["result"]["affected"] == 1, "not a single guarded point commit")
        delta = wal.stat().st_size - size
        check(delta > 0 and delta == new["storage"]["wal_bytes"]-cold["storage"]["wal_bytes"],
              "engine WAL length and Store metric disagree")
        data = dict(mode=mode, index=at, engine_wal_B=delta, values_B=p["metadata_value_bytes"],
                    keys_B=p["metadata_key_bytes"], row_B=p["incremental_payload_bytes"],
                    staging_us=p["gc_and_metadata_us"])
        evidence("native_apply", **data)
        entries.append(data)
        cold = new
    node.read(node.reader, 192)
    node.stop(1)
    evidence("native_median", mode=mode, n=len(entries),
             **{k: statistics.median(r[k] for r in entries) for k in (
                 "values_B", "keys_B", "engine_wal_B", "row_B", "staging_us")})
    return cold, entries, r, reply


def single(node):
    old, warm, reply = seed(node)
    frozen = node.root / "prior"
    shutil.copytree(node.data, frozen)
    a, v3, _, _ = measure(node, "v3", old)
    node.data = frozen
    cli(node, "migrate")
    cli(node, "idempotent")
    # Attempt to START the actual prior executable, not just parse the marker.
    node.run_cli(node.serve(node.legacy), "old_binary_rejected", "unsupported transaction metadata version")
    b, v4, req, original = measure(node, "v4", old)
    check(state(a) == state(b) and a["applied_index"] == b["applied_index"]
          and a["incremental_overlay"] == b["incremental_overlay"]
          and [(r["index"], r["row_B"]) for r in v3] == [(r["index"], r["row_B"]) for r in v4],
          "paired workload differs")
    cold = node.boot()
    check(cold["incremental_metadata"] and state(cold) == state(b), "V4 not sticky")
    cli(node, "online_refused", "Cannot lock node directory")
    node.replay(node.admin, warm, reply, 192, "pre_migration_expired_but_retained")
    node.replay(node.admin, req, original, 192, "post_migration_reopen")
    # Same public ID for roles with independent identities and credential rotation.
    scoped = update(1, 7, rid=guard(node.inspect()["applied_index"] + 2, 2000))
    node.denied(node.reader, scoped, "reader_cannot_update")
    admin = node.ok(1, scoped)
    writer = node.ok(1, {**scoped, "token":node.writer})
    node.read(node.reader, 206)
    node.stop(1)
    old_writer, node.writer = node.writer, secrets.token_hex(24)
    node.boot()
    node.denied(old_writer, scoped, "old_credential")
    node.replay(node.writer, scoped, writer, 206, "writer_rotation")
    node.replay(node.admin, scoped, admin, 206, "admin_replay")
    node.stop(1)
    node.boot(writer_tables=[])
    node.denied(node.writer, scoped, "revoked_cannot_replay")
    node.denied(node.writer, update(1, 3, rid=guard(node.inspect()["applied_index"] + 1, 2001)),
                "revoked_cannot_mutate")
    node.stop(1)
    node.boot(writer_tables=["other", "ledger"])
    node.replay(node.writer, scoped, writer, 206, "restored_grant")
    node.stop(1)
    evidence("single_passed", final_rows=[[1,206]])


def three(c):
    # Seed with a real Raft no-op, migrate ALL stopped voters, then reuse
    # the existing failover/uncertain ACK/lagging snapshot-install workload.
    for i in (1, 2, 3):
        c.start(i)
    at = c.elect()["applied_index"]
    for i in (1, 2, 3):
        c.caught(i, at)
    for i in (1, 2, 3):
        c.stop(i)
    for i in (1, 2, 3):
        subprocess.run([c.binary, "migrate-metadata", "--data", c.root/f"voter-{i}"],
                       check=True, timeout=15)
    run(c)
    statuses = [c.status(i)["engine"] for i in (1,2,3)]
    check(all(s["incremental_metadata"] is True for s in statuses)
          and len(c.verified_indices) >= 132, "missing V4 or point evidence")
    evidence("v4_cluster_passed", verified_point_applies=sorted(c.verified_indices),
             voters=[s["applied_index"] for s in statuses])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--legacy-binary", required=True, type=Path)
    parser.add_argument("--work-parent", required=True, type=Path)
    args = parser.parse_args()
    binary, prior = [p.resolve(strict=True) for p in (args.binary, args.legacy_binary)]
    hashes = [hashlib.sha256(p.read_bytes()).hexdigest() for p in (binary, prior)]
    check(hashes[0] != hashes[1], "prior and candidate must differ")
    evidence("binaries", candidate=hashes[0], prior=hashes[1])
    with tempfile.TemporaryDirectory(dir=args.work_parent) as tmp:
        path = Path(tmp).resolve()
        node = LocalNode(binary, prior, path)
        try:
            single(node)
        finally:
            node.dispose()
        cluster = IncrementalCluster(binary, path)
        try:
            three(cluster)
        finally:
            cluster.dispose()


if __name__ == "__main__":
    main()
