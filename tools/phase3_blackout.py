"""Operation Blackout: bounded native, five-process integral acceptance run."""
from argparse import ArgumentParser, Namespace
from hashlib import file_digest
import json
from pathlib import Path
import subprocess
import tempfile
import time

import demo
import phase2_native
import phase2_read_perf
import verify_evidence
from titan_client import ROOT, PORT_BASE


def sha(path):
    with path.open("rb") as source:
        return file_digest(source, "sha256").hexdigest()


def run(binary, records, bench_ops):
    target=(ROOT / "evidence" / "phase3-blackout")
    target.mkdir(parents=True, exist_ok=True)
    trace=target / f"blackout-{time.time_ns()}.jsonl"
    before=set((ROOT / "evidence").glob("demo-*.jsonl"))
    with tempfile.TemporaryDirectory(prefix="titan-phase3-blackout-", dir=Path.home()) as tmp:
        fstype=subprocess.check_output(["stat","-f","-c","%T",tmp],text=True).strip()
        if fstype not in {"ext2/ext3","ext4","xfs"}:
            raise RuntimeError(f"Use native disk-backed Linux storage, not a volatile lab: {fstype}")
        with phase2_native.local_scope(phase2_native.Native(binary, Path(tmp))) as _:
            phase2_read_perf.proof(trace)
            demo.run(Namespace(records=records,batch=min(1000,records),writes=16,chaos=True))
            created=set((ROOT / "evidence").glob("demo-*.jsonl"))-before
            if len(created)!=1:
                raise RuntimeError("Run Blackout separately from other demo.py invocations")
            journal=created.pop()
            replay=verify_evidence.replay(journal.stem.removeprefix("demo-"),
                [verify_evidence.decode(line) for line in journal.read_text(encoding="utf-8").splitlines()])
            table=replay["table"]
            runs=[phase2_read_perf.measured(table,records,bench_ops,8,mode)
                  for mode in ("replicated","quorum")]
            demo.wait_converged()
            states=phase2_read_perf.aligned(1)
            stats= [{"id":x["id"], "commit_index":x["commit_index"],"snapshot_index":x["snapshot_index"],
                     "sha256":x["engine"]["data_sha256"]} for x in states]
    artifact=target / journal.name
    journal.rename(artifact)
    summary=trace.with_suffix(".json")
    result={"scope":"five actual local voters; no geographic deployment", "binary_sha256":sha(binary), "test_data_filesystem":fstype,
            "snapshot_trace":trace.name, "snapshot_sha256":sha(trace), "integrity_trace":artifact.name,
            "integrity_sha256":sha(artifact), "result":replay, "read_compare":runs, "replicas":stats,
            "not_tested_here":["multi-region","online voter rebalancing","arbitrary cross-shard SQL",
              "online schema changes","JIT","cross-model queries","arbitrary PITR","power loss"]}
    summary.write_text(json.dumps(result,indent=2)+"\n", encoding="utf-8")
    print(summary,flush=True)


if __name__=="__main__":
    p=ArgumentParser(description=__doc__)
    p.add_argument("--binary",required=True,type=Path)
    p.add_argument("--records",type=int,default=100000)
    p.add_argument("--bench-ops",type=int,default=256)
    args=p.parse_args()
    if __debug__ is False:
        p.error("Do not use python -O; the inherited demonstration uses assertions")
    if not 500<=args.records<=100000 or not 8<=args.bench_ops<=512:
        p.error("records 500 to 100000; benchmark requests 8 to 512")
    if PORT_BASE != 9560:
        p.error("Set TITAN_PORT_BASE=9560; this is an isolated cluster, not your console")
    run(args.binary.resolve(strict=True),args.records,args.bench_ops)
