#!/usr/bin/env python3
"""Read-only cross-checks of the retained Stage A histories. Python >= 3.10; no agent, server or Rust needed."""
import json
from copy import deepcopy
from hashlib import sha256
from pathlib import Path
from statistics import median

EVIDENCE = Path(__file__).resolve().parent
OLD = "ac989c2666856d29a7c649233a2ca51e824a45d5dc78cd3eb7abc336de09109d"
CAP = 512 * 1024**2


def check(ok, label):
    if not ok:
        raise ValueError(label)


def read(which=""):
    return json.loads((EVIDENCE/f"phase5-baseline{which}.json").read_bytes())


def check_digest(path, wanted):
    data = path.read_bytes()
    if path.suffix == ".py":
        unix = data.replace(b"\r\n", b"\n")
        return wanted in {sha256(s).hexdigest() for s in [unix,unix.replace(b"\n",b"\r\n")]}
    return wanted == sha256(data).hexdigest()


def voters(v):
    checkpoints = ["initial","post_install","pre_kill","reopened","final"]
    for k in checkpoints:
        group = v[k]
        check(sorted(n["id"] for n in group)==[1,2,3,4,5], f"{k} member set")
        check(sorted(n["role"] for n in group)==["follower"]*4+["leader"], f"{k} roles")
        check(len({(n["term"], n["commit"], n["sql_hash"]) for n in group})==1, f"{k} divergent voters")
        check(all(n["applied"]==n["commit"] and n["snapshot"]<=n["applied"] for n in group), f"{k} prefix")
    low = v["lagging"]
    check(low["id"] in range(1,6) and low["last_applied"]<low["compacted"], "absent lag")
    for k in checkpoints[1:]:
        check(all(n["snapshot"]>=low["compacted"] for n in v[k]), f"{k} snapshot")
    old, new = v["pre_kill"][0], v["reopened"][0]
    check(old["sql_hash"]==new["sql_hash"] and old["term"]<new["term"] and
          old["applied"]<new["applied"] and v["restart_exit_codes"]==[-9]*5, "restart")
    check(v["disjoint_second_writer"].startswith("40001") and v["different_payload"].startswith("request_id reused"),
          "unexpected control")
    a,b = 100+3,200
    check(v["public_before_commit"]==v["after_disjoint"]==[[1,a],[2,b]], "private leak")
    check(v["staged"] == [[1,a-8],[2,b+88]], "wrong staged work")
    before = [[1,a-8],[2,b+8+1]]
    for k in ("before_restart","after_restart","same_request_after_restart","same_request_after_127"):
        check(v[k] == before, f"{k} wrong amount")
    check(v["observed_reexecution_at_128"] is True and v["same_request_after_128"]==[[1,a-8],[2,b+8+2]],
          "late-replay observation differs from archived behavior")
    q, r = v["reads"]
    for sample, mode, d, rounds in [(q,"quorum",0,16),(r,"replicated",16,0)]:
        check(sample["mode"]==mode and len(sample["client_us_in_order"])==16 and
              sample["commit_index_delta"]==d and sample["leader_rounds_delta"]==rounds, "read path")
    return [median(c["client_us_in_order"]) for c in [q,r]]


def capacity(old, new):
    check(old["binary_sha256"]==OLD and new["binary_sha256"]!=OLD, "wrong generation")
    check(old["probe_sha256"]==new["probe_sha256"] and
          check_digest(EVIDENCE/"phase5-baseline-capacity.py", old["probe_sha256"]), "probe changed")
    for item in [old,new]:
        pinned = item["pinned"]
        check(item["cap_bytes"]==CAP and pinned["images"]==33 and pinned["savepoints"]==32 and
              item["logical_snapshot_lower_bound_bytes"] == pinned["images"]*17_000_000 > CAP, "not oversized")
        check(pinned["hash"]==old["pinned"]["hash"], "different pinned data")
    check(old["legacy_exit"]=={"status":1, "reason_checked_in_log":"snapshot too large or empty"}, "legacy cause")
    for response in [new["early_manual"]["reply"],new["manual_reply"]]:
        check(response["ok"] is False and response["code"]=="SNAPSHOT_TOO_LARGE", "no controlled refusal")
    for state, index in [(new["early_manual"]["state"],86),(new["auto_deferral"],1024)]:
        check(state["base"]==0 and state["index"]==state["retained"]==index and
              state["hash"]==new["pinned"]["hash"] and state["deferred"]==
              {"applied_index":index, "byte_limit":CAP, "retry_at":max(1024,index+64)}, "deferral")
    pre, post, cold = new["before_retry"], new["resumed"], new["reopened"]
    check(pre["index"]==pre["retained"]==1087 and pre["deferred"]==new["auto_deferral"]["deferred"],
          "wrong backoff")
    check(post["deferred"] is None and post["index"]==post["base"]==1088 and post["retained"]==0, "no retry")
    check(pre["hash"]==post["hash"]==cold["hash"] and cold["base"]==1088 and cold["index"]>1088, "lost data")
    check(new["verified_payload_bytes"]==17_000_000 and new["private_after_refusal"]==[[1,32]]
          and new["counter_reopened"]==[[1,3]], "unverified savepoint")


def migration(fresh):
    model = sha256()
    for i in range(-512,513):
        payload=json.dumps([i,f"item-{i}" if i%7 else None,i%2==0,i*29],separators=(",",":")).encode()
        model.update((i+2**63).to_bytes(8,"big")+len(payload).to_bytes(8,"big")+payload)
    migrated = fresh["migration"]
    check(migrated["verified_rows"]==1025 and migrated["witness_sha256"]==model.hexdigest() and
          migrated["then_rejected_existing_destination"] is True, "migration witness")
    head,*records = fresh["native_record_test"]
    check([r["rows"] for r in records]==head["target_rows"]==[10_000,100_000], "point rows")
    for record in records:
        n = record["rows"]
        changed = {(17+10007*i)%n for i in range(256)}
        sampled = {(317+90113*i)%n for i in range(2048)}
        check(record["mutations"]==len(changed) and record["verified_point_samples"]==len(sampled)
              and record["unique_value_checks_on_reopen"]==len(changed|sampled)
              and record["verified_rows_after_reopen"]==n, "point count vs readback")
        check(record["wal_bytes_added"]==256*(32+16+4+13+9+8)
              and record["storage_stats_before_reopen"]["keys"]==n+1, "point framing")


def main():
    report = read()
    for name, fingerprint in report["inputs"].items():
        check(check_digest(EVIDENCE.parent/name,fingerprint), f"input differs: {name}")
    for name, fingerprint in report["replayed"]["sha256"].items():
        check(check_digest(EVIDENCE/name,fingerprint), f"retained input differs: {name}")
    fresh = report["fresh"]
    legacy = fresh["isolated"]
    candidate = read("-candidate-voters")
    before, after = read("-capacity-before"), read("-capacity-after")
    check(legacy["binary_sha256"]==OLD and candidate["binary_sha256"]==after["binary_sha256"], "binary mismatch")
    old_us, new_us = voters(legacy), voters(candidate)
    for stage in ["initial","post_install","pre_kill","reopened","final"]:
        check(legacy[stage][0]["sql_hash"]==candidate[stage][0]["sql_hash"], f"changed SQL state: {stage}")
    migration(fresh)
    capacity(before,after)
    wsl, wsl_cap = read("-candidate-wsl"), read("-capacity-wsl")
    check(wsl_cap["binary_sha256"]==wsl["binary_sha256"]==candidate["binary_sha256"], "WSL build")
    win_us = voters(wsl)
    capacity(before,wsl_cap)
    for stage in ["initial","post_install","pre_kill","reopened","final"]:
        check(wsl[stage][0]["sql_hash"]==candidate[stage][0]["sql_hash"], f"changed WSL state: {stage}")
    check(wsl_cap["reopened"]["hash"]==after["reopened"]["hash"], "capacity reload mismatch")
    # Negative controls are copies of retained evidence, not engine experiments.
    captures = [candidate, after, fresh]
    verify = [voters,lambda history: capacity(before,history),migration]
    defects = [
        (0, ["reopened",0,"sql_hash"], "0"*64),
        (0, ["restart_exit_codes",2], 0),
        (0, ["same_request_after_127",1,1], 210),
        (0, ["observed_reexecution_at_128"], False),
        (1, ["early_manual","state","deferred","retry_at"], 150),
        (1, ["before_retry","retained"], 0),
        (1, ["reopened","hash"], "0"*64),
        (1, ["verified_payload_bytes"], 16_000_000),
        (2, ["migration","witness_sha256"], "0"*64),
        (2, ["native_record_test",1,"unique_value_checks_on_reopen"], 10_000),
    ]
    for which,path,wrong in defects:
        mutated = deepcopy(captures[which])
        cursor = mutated
        for key in path[:-1]:
            cursor = cursor[key]
        cursor[path[-1]] = wrong
        try:
            verify[which](mutated)
        except ValueError:
            continue
        raise RuntimeError(f"altered history passed: {path}")
    print(json.dumps({"scope":"retained internal consistency; not provenance or new runs",
                      "negative_controls_rejected":len(defects),
                      "five_voter_median_us_quorum_then_replicated":{"baseline_wsl":old_us,
                                                                   "candidate_linux":new_us,"candidate_wsl":win_us},
                      "candidate":candidate["binary_sha256"],"checkout_equivalence_not_assumed":True},
                     indent=2))


if __name__=="__main__":
    main()
