"""Replay the scoped LEVIATHAN scale and conversion witnesses offline."""
from copy import deepcopy
from hashlib import sha256
import argparse
import json
import math
from pathlib import Path
import re

ROOT = Path(__file__).resolve().parents[1]
COUNTS = [10000, 100000, 1000000, 10000000]
HEX = re.compile(r"[a-f0-9]{64}")


def require(ok, message):
    if not ok:
        raise ValueError(message)


def parse(text):
    def pairs(xs):
        d = {}
        for k, v in xs:
            require(k not in d, f"duplicate JSON key {k}")
            d[k] = v
        return d
    return json.loads(text, object_pairs_hook=pairs)


def model_migration_digest():
    md = sha256()
    for i in range(-512, 513):
        row = [i, None if i%7==0 else f"item-{i}", i%2==0, i*29]
        body = json.dumps(row, separators=(",", ":"), ensure_ascii=False).encode()
        md.update((i+2**63).to_bytes(8, "big") + len(body).to_bytes(8, "big") + body)
    return md.hexdigest()


def verify(rows, migration):
    require(len(rows) == 5, "expected four distinct measured datasets")
    config, runs = rows[0], rows[1:]
    require(config.get("target_rows") == COUNTS, "incorrect requested scale")
    require(config.get("filesystem") in {"ext2/ext3", "ext4", "xfs"}, "disk-backed evidence required")
    require(HEX.fullmatch(config.get("binary_sha256","")), "missing build hash")
    require([r["rows"] for r in runs] == COUNTS, "broken size progression")
    result=[]
    for run in runs:
        n=run["rows"]
        stats=run["storage_stats_before_reopen"]
        require(run["scope"]=="single engine record API; no SQL, network, or replication", "scope inflation")
        require(run["verified_rows_after_reopen"]==n and stats["keys"]==n+1 and run["verified_point_samples"]==2048,
                "reopen validation count mismatch")
        require(run["mutations"]==256 and run["wal_bytes_added"]==run["mutations"]*82 and
                run["wal_bytes_per_mutation"]==82 and stats["wal_bytes"]==run["wal_bytes_added"],
                "inconsistent WAL deltas")
        require(run["pages_bytes_after_probe"]==run["pages_bytes_before_probe"]>0,
                "mutation rewrote checkpoint length unexpectedly")
        duration=run["mutation_p50_us"]
        tail=run["mutation_p99_us"]
        require(math.isfinite(duration) and math.isfinite(tail) and 0<duration<=tail,
                "invalid latency summary")
        result.append({"records":n,"wal_bytes_per_mutation":82,"p50_ms":duration/1000,"p99_ms":tail/1000})
    require(migration["verified_rows"]==1025 and migration["witness_sha256"]==model_migration_digest() and
            migration["then_rejected_existing_destination"] is True, "conversion witness differs")
    for key in ("fixture_binary_sha256","migrator_sha256"):
        require(HEX.fullmatch(migration.get(key,"")), "migration build digest missing")
    return {"record_build_sha256":config["binary_sha256"],"records":result,"migrated_rows":1025,
            "note":"offline consistency checks are not signatures or proof of arbitrary storage histories"}


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--self-test", action="store_true")
    args=p.parse_args()
    evidence=ROOT/"evidence"
    rows=[parse(s) for s in (evidence/"phase4-record-wsl.jsonl").read_text(encoding="utf-8-sig").splitlines() if s]
    mig=parse((evidence/"phase4-migrate-live.json").read_text(encoding="utf-8-sig"))
    result=verify(rows,mig)
    if args.self_test:
        controls=(
            ("row_count",lambda r,m:r[-1].__setitem__("verified_rows_after_reopen",1)),
            ("wal",lambda r,m:r[2].__setitem__("wal_bytes_added",12)),
            ("host",lambda r,m:r[0].__setitem__("filesystem","tmpfs")),
            ("scope",lambda r,m:r[-1].__setitem__("scope","replicated SQL")),
            ("migration_digest",lambda r,m:m.__setitem__("witness_sha256","0"*64)),
        )
        result["mutated_witnesses_rejected"]=[]
        for name,change in controls:
            r,m=deepcopy(rows),deepcopy(mig)
            change(r,m)
            try:
                verify(r,m)
            except ValueError:
                result["mutated_witnesses_rejected"].append(name)
            else:
                raise RuntimeError(f"false witness accepted: {name}")
    print(json.dumps(result,indent=2))


if __name__=="__main__":
    main()
