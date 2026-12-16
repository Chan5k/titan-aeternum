"""Cross-check original/repeat Phase IV traces. No writes or external dependencies."""
from hashlib import sha256
from pathlib import Path
from struct import pack
import json
import math

BASE = Path(__file__).resolve().parents[1]
EV = BASE / "evidence"
BIN = BASE / ".titan-local"


def check(ok, reason):
    if not ok:
        raise ValueError(reason)


def parse(s):
    def unique(fields):
        result = dict(fields)
        check(len(fields) == len(result), "duplicate field")
        return result

    return json.loads(s, object_pairs_hook=unique)


def read(name):
    return parse((EV / name).read_text(encoding="utf-8-sig"))


def scale(file):
    header, *rows = [parse(line) for line in (EV / file).read_text(encoding="utf-8-sig").splitlines()]
    targets = [10_000, 100_000, 1_000_000, 10_000_000]
    check(header["target_rows"] == [r["rows"] for r in rows] == targets, "size progression")
    result = []
    for r in rows:
        n = r["rows"]
        changed = {(17 + t * 10007) % n for t in range(256)}
        samples = {(317 + t * 90113) % n for t in range(2048)}
        stats = r["storage_stats_before_reopen"]
        check(stats["keys"] == r["verified_rows_after_reopen"] + 1 == n + 1, "key count/marker")
        check(stats["checkpoint_sequence"] == 1 + math.ceil(n / 4096), "checkpoint sequence")
        check(stats["sequence"] - stats["checkpoint_sequence"] == r["mutations"] == len(changed) == 256,
              "commit count")
        check(stats["dirty_records"] == 256 and r["verified_point_samples"] == len(samples) == 2048,
              "sample cardinality")
        wal_entry = 32 + 16 + 4 + 13 + (1 + 8) + 8
        check(stats["wal_bytes"] == r["wal_bytes_added"] == wal_entry * 256, "WAL growth")
        check(stats["pages"] * 4096 == r["pages_bytes_before_probe"] == r["pages_bytes_after_probe"],
              "checkpoint length")
        io = r["linux_io_counters_during_probe"]
        check(io["wchar"] == (wal_entry + 4096) * 256, "kernel write characters")
        for group in ("mutation", "point_read"):
            check(0 < r[group+"_p50_us"] <= r[group+"_p99_us"] < math.inf, "latency ordering")
        result.append(dict(records=n, unique_post_reopen_value_checks=len(changed | samples),
                           wal_bytes=r["wal_bytes_added"], write_bytes=io["write_bytes"],
                           update_median_ms=r["mutation_p50_us"]/1000,
                           update_p99_ms=r["mutation_p99_us"]/1000))
    return header, result


def migration():
    m = read("phase4-migrate-live.json")
    check(m == read("phase4-release-review-migrate.json"), "migration rerun disagreed")
    witness = sha256()
    for pk in range(-512, 513):
        label = f'"item-{pk}"' if pk % 7 else 'null'
        active = "false" if pk % 2 else "true"
        payload = f"[{pk},{label},{active},{pk*29}]".encode("ascii")
        witness.update(pack(">QQ", (pk & ((1 << 64)-1)) ^ (1 << 63), len(payload)) + payload)
    check(witness.hexdigest() == m["witness_sha256"] and m["verified_rows"] == 1025,
          "independent migration witness")
    check(m["then_rejected_existing_destination"] is True, "overwrite not rejected")
    return m


def tenants(name, binary):
    report = read(name)
    check(binary == report["binary_sha256"] and report["cleaned_up"] is True, "tenant traces")
    expected = dict(seeded=[103, 907], after_load=[103, 917], rotated=[103, 918],
                    restart=[104, 918], replay=[104, 918], historical=[103],
                    diverged=[104, 918, 200], after_fork_disposal=[104, 918])
    digests = 0
    for stage, balances in expected.items():
        witnesses = report["history"][stage]
        if stage == "historical":
            witnesses = [witnesses]
        check(len(balances) == len(witnesses), stage)
        for group, (balance, witness) in enumerate(zip(balances, witnesses)):
            initial = 907 if group == 1 else 103
            body = "[" + ", ".join(f"[{i}, {initial if i>1 else balance}]" for i in range(1,1025)) + "]"
            check(witness["balance"] == balance and witness["rows"] == 1024 and
                  sha256(body.encode()).hexdigest() == witness["sql_rows_sha256"], stage)
            digests += 1
    for k in ("alpha_into_beta", "beta_into_alpha", "retired_alpha", "source_into_fork"):
        denial = report["denials"][k]
        check(denial["handshake_error_delta"] > 0 and denial["foreign_token"] == "UNAUTHORIZED", k)
    check(report["contention"]["alpha_busy"] >= 1 and len(report["contention"]["beta_writes"]) == 10,
          "contention")
    return digests


if __name__ == "__main__":
    a, first = scale("phase4-record-wsl.jsonl")
    b, repeat = scale("phase4-release-review-repeat.jsonl")
    check(a == b, "benchmark binaries/configs not identical")
    migration_report = migration()
    binaries = {"titan-phase4-linux": migration_report["fixture_binary_sha256"],
                "titan-phase4-record-bench-linux": a["binary_sha256"],
                "titan-phase4-migrate-linux": migration_report["migrator_sha256"]}
    present = []
    for file, digest in binaries.items():
        item = BIN / file
        if item.is_file():
            check(sha256(item.read_bytes()).hexdigest() == digest, file)
            present.append(file)
    tenant_checks = sum(tenants(f, binaries["titan-phase4-linux"]) for f in
                        ["phase4-tenants.json", "phase4-tenants-repeat.json", "phase4-release-review-tenants.json"])
    pg = [parse(row) for row in (EV / "phase4-release-review-gateway.jsonl").read_text(
        encoding="utf-8-sig").splitlines()]
    check(pg[-1] == {"check":"complete", "status":"passed"}, "gateway incomplete")
    check(pg[0]["binary_sha256"] == binaries["titan-phase4-linux"], "gateway binary")
    stages = {r["check"]:r for r in pg}
    check(stages["standalone-read-gate"]["later_write"] == "0A000" and
          stages["standalone-read-gate"]["second_read"] == "0A000", "standalone Sync gate")
    check(stages["cancel"]["state"] == "57014" and stages["extended"]["rollback_before_sync"],
          "gateway rollback or cancel")
    print(json.dumps({"logical_trace_agreement": True, "gateway_at_run_sha256": pg[0]["gateway_sha256"], "local_binary_hashes_checked": present,
                      "migration_witness": migration_report["witness_sha256"],
                      "tenant_ledger_digests_checked": tenant_checks,
                      "primary": first, "repeat": repeat}, indent=2))

