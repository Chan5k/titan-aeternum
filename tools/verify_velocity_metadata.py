#!/usr/bin/env python3
"""Read-only integrity and pairing checks. This is not a new engine run."""
import json
from pathlib import Path
import re
from statistics import median


def require(ok, message):
    if not ok:
        raise ValueError(message)


def verify(folder):
    def records(name):
        return [json.loads(line) for line in (folder/f"{name}.jsonl").read_text().splitlines()]

    micro, prior, live = map(records, ("micro","prior","live"))
    require(len(micro)==129 and len(prior)==66 and micro[-1]["matched_steps"]==prior[-1]["prior_steps"]==64
            and micro[-1]["final_canonical_sha256"]==prior[-1]["final_canonical_sha256"],"micro snapshot")
    old, new = [[r for r in micro if r.get("version")==v] for v in (3,4)]
    v3, v4 = [[r for r in live if r["check"]=="native_apply" and r["mode"]==m] for m in ("v3","v4")]
    prior = prior[1:-1]
    require(len(v3)+len(v4)==sum(r["check"]=="native_apply" for r in live),"unknown live mode")
    for run in (prior,old,new,v3,v4):
        require(len(run)==64 and [r["index"] for r in run]==list(range(run[0]["index"],run[0]["index"]+64)),
                "noncontiguous workload")
        require(all(r["engine_wal_B"]>r["values_B"]+r["keys_B"]+r["row_B"]>0 for r in run),"WAL size")
    for a,b,c in zip(prior,old,new):
        require(all(a[k]==b[k] for k in ("engine_wal_B","values_B","keys_B","index","row_B","result_B")),
                "earlier V3 bytes differ")
        require(all(a[k]==c[k] for k in ("index","row_B","result_B")), "paired micro workload")
    for a,b in zip(v3,v4):
        require((a["index"],a["row_B"])==(b["index"],b["row_B"]), "paired native workload")
    by={r["check"]:r for r in live}
    require(by["old_binary_rejected"]["exit_code"]==1 and
            by["old_binary_rejected"]["matched_stderr"]=="unsupported transaction metadata version",
            "no downgrade refusal")
    for field in ("revoked_cannot_replay","revoked_cannot_mutate","reader_cannot_update","old_credential"):
        require(by[field]["code"]=="UNAUTHORIZED", field)
    require(by["restored_grant"]["rows"]==by["writer_rotation"]["rows"]==[[1,206]],"role rotation")
    require(by["complete"]["status"]=="passed" and len(set(by["complete"]["replica_data_sha256"]))==1
            and by["v4_cluster_passed"]["voters"]==[by["complete"]["final_index"]]*3
            and len(set(by["v4_cluster_passed"]["verified_point_applies"]))>=132,"cluster")
    pre={"commit.invoke","wal.before_append","wal.header","wal.payload"}
    after={"wal.appended","wal.synced","fence.before_write","fence.written","fence.synced",
           "index.before_publish","index.mutated","index.published","commit.returned","commit.ack"}
    expected={(mode,site) for mode in ("migrate","insert","eviction","install") for site in pre|after}
    expected.update(("generation","generation."+s) for s in ("rotate_before_selector","rotate_after_selector",
                    "build_started","build_complete","before_selector","after_selector","before_reclaim",
                    "after_reclaim","done"))
    crashes=records("crashes")
    require(len(crashes)==len(expected) and {(r["operation"],r["target"]) for r in crashes}==expected,"cut coverage")
    for r in crashes:
        trace=r["trace"]
        complete=r["target"] not in pre and not r["target"].startswith("generation.rotate")
        ack=(complete and r["operation"]=="generation") or r["target"]=="commit.ack"
        require(trace[-2]["event"]==r["target"] and trace[-1]["event"]=="killed"
                and "SIGKILL" in trace[-1]["status"] and trace[0]["pid"]==trace[-1]["pid"]
                and r["ack"]==ack==any(e["event"]=="commit.ack" for e in trace),"interruption")
        require(r["complete"]==complete and r["cold"]==r["after" if complete else "before"] and
                r["after"]["sequence"]==r["before"]["sequence"]+1 and r["after"]["v4"] is True
                and (r["after"]["logical"]==r["before"]["logical"])==(r["operation"]=="migrate"),
                "prefix at restart")
    overlap=records("overlap")
    require(len(overlap)==1 and (overlap[0]["suffix"],overlap[0]["reopened"],overlap[0]["final_index"])==(2,132,134),
            "builder barrier")
    compares=records("snapshots")
    require(len(compares)==689 and all(len(r["sha256"])==64 and r["bytes"]>0 for r in compares),"snapshot traces")
    results=re.findall(r"test result: ok\. (\d+) passed; (\d+) failed; (\d+) ignored;",(folder/"all-targets.log").read_text())
    suite=list(map(sum,zip(*(map(int,r) for r in results))))
    require(suite==[236,0,9],"archived suite")
    def med(rows):
        return {k:median(r[k] for r in rows) for k in rows[0] if k.endswith("_B") or k in ("staging_us","allocation_calls")}
    return dict(passed_failed_ignored=suite,crash_cuts=len(crashes),snapshot_comparisons=len(compares),
                prior=med(prior),candidate_v3=med(old),candidate_v4=med(new),native_v3=med(v3),native_v4=med(v4))


if __name__=="__main__":
    print(json.dumps(verify(Path(__file__).resolve().parents[1]/"evidence/velocity-metadata"),indent=2))
