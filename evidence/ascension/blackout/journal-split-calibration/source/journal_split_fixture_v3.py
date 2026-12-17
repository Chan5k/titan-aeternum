#!/usr/bin/env python3
"""Short, explicitly bounded local Journal control + artificial-pause calibration."""
import argparse, hashlib, json, os, secrets, sys, tempfile, time
from pathlib import Path

def check(ok, text):
    if not ok:
        raise RuntimeError(text)

def sanitize_probe(probe, expected_ms):
    check(isinstance(probe, dict), "missing tagged Journal probe")
    check(set(probe) == {"index", "term", "requested_pause_ms", "phases"} and probe["index"] == 4,
          "unexpected probe position")
    check(type(probe["term"]) is int and probe["term"] > 0 and probe["requested_pause_ms"] == expected_ms,
          "unexpected probe term/mode")
    required = ["journal_prepare", "wal_encode", "wal_write", "wal_sync_all", "fence_write", "fence_sync_all"]
    check([x["name"] for x in probe["phases"]] == (["injected_pause"] if expected_ms else []) + required,
          "Journal split phase inventory mismatch")
    for x in probe["phases"]:
        check(set(x)=={"name","wall_ns","thread_cpu_ns","thread_runqueue_ns","unattributed_ns"},"invalid timing keys")
        check(type(x["wall_ns"]) is int and x["wall_ns"] >= 0,"invalid wall timing")
        fields=[x[k] for k in ("thread_cpu_ns","thread_runqueue_ns","unattributed_ns")]
        check(all(type(n) is int and n >= 0 for n in fields) or all(n is None for n in fields),
              "invalid schedstat fields")
    if expected_ms:
        check(probe["phases"][0]["wall_ns"] >= expected_ms * 1_000_000, "pause shorter than configured")
    return probe

def case(binary, Cluster, launch, guard, semantic, pause_ms):
    class Lab(Cluster):
        arm = True
        def start(self, i):
            settings = {"TITAN_RAFT_PIPELINE":"1", "TITAN_CHECKPOINT_MODE":"background"}
            if self.arm:
                settings["TITAN_LAB_JOURNAL_PROBE"] = f"4:{pause_ms}"
            launch(self, i, **settings)
    with tempfile.TemporaryDirectory(prefix="journal-split-five-") as root:
        c=Lab(binary,Path(root),size=5,tls=False,pipeline=True)
        try:
            old, before=c.initialize()
            check(before==3,"fixture requires one no-op and exactly two seed statements")
            start=c.status(old)
            check(start["term"]>=1 and c.rows(old)["result"]["rows"]==[[1,0]],"input fixture differs")
            rid=guard(60,(0xd1472500<<96) | secrets.randbits(96))
            req=dict(type="sql",sql="UPDATE ledger SET balance=balance+? WHERE id=?",
                     params=[7,1],guarded_request_id=rid)
            begin=time.monotonic_ns()
            reply=c.request(old,req)
            end=time.monotonic_ns()
            first={"ok":reply["ok"],"code":reply.get("code"),"index":reply.get("index"),"term":reply.get("term"),
                   "wall_ns":end-begin}
            winner=c.elect()
            live=c.status(old)
            probe=sanitize_probe(live["blackout_journal_split"], pause_ms)
            ring=live["blackout_diagnostics"]
            faults={"old_actor_peak_tick_gap_ns":ring["peak_gap_ns"],
                    "higher_term_vote_count":sum(x["kind"]=="higher_term" and x["rpc"]=="request_vote"
                                                 and x["old_role"]=="Leader" for x in ring["records"])}
            if pause_ms:
                print(json.dumps({"record":"pause-early-witness","old_leader":old,"old_term":start["term"],
                                  "winner":winner["id"],"winner_term":winner["term"],"first":first,
                                  "probe":probe,"witness":faults,
                                  "old_roles":[(x["kind"],x.get("term"),x.get("old_term"),x.get("new_term"))
                                                for x in ring["records"] if x["kind"] in ("election_timeout","higher_term","check_quorum")]},
                                 sort_keys=True),flush=True)
                check(not first["ok"] and first["code"] in ("TIMEOUT","LEADERSHIP_CHANGED")
                      and first["index"]==4 and winner["id"]!=old and winner["term"]>start["term"],
                      "artificial pause did not produce expected ambiguous result and leadership change")
                check(faults["higher_term_vote_count"]>=1,"previous leader did not observe a higher-term vote")
            else:
                check(first["ok"] and first["index"]==4 and winner["id"]==old
                      and winner["term"]==start["term"],"control must acknowledge without changing terms")
            before_retry=c.rows(winner["id"])["result"]["rows"]
            if pause_ms:
                check(before_retry==[[1,0]], "displaced original was already applied in this particular calibration")
            else:
                check(before_retry==[[1,7]], "control acknowledgment missing after reply")
            first_reconciled=c.ok(winner["id"],req)
            second_reconciled=c.ok(winner["id"],req)
            check(first_reconciled["result"].get("affected")==1 and second_reconciled["result"].get("affected")==1
                  and semantic(first_reconciled)==semantic(second_reconciled),
                  "same guarded ID/body did not return the same semantic one-row result")
            snapshots=c.agree(winner["id"],7)
            for i in c.ports:
                c.stop(i)
            c.arm=False
            for i in c.ports:
                c.start(i)
            restarted=c.elect()
            durable=c.agree(restarted["id"],7)
            check(durable["data_sha256"]==snapshots["data_sha256"],"cold reopen changed canonical data")
            return dict(mode="injected-1200ms" if pause_ms else "matched-control",
                        old_leader=old,old_term=start["term"],winner=winner["id"],winner_term=winner["term"],
                        first=first,probe=probe,witness=faults,rows_before_retry=before_retry,
                        exact_guard_retries_same_result=True,pre_restart=snapshots,after_restart=durable)
        finally:
            c.dispose()

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--source",type=Path,required=True)
    p.add_argument("--binary",type=Path,required=True)
    args=p.parse_args()
    args.binary=args.binary.resolve(strict=True)
    sys.path.insert(0,str((args.source/"tests").resolve(strict=True)))
    from velocity_pipeline_live import Cluster, launch
    from core_qualification_guarded_live import guard, semantic
    try:
        schedstats=Path("/proc/sys/kernel/sched_schedstats").read_text().strip()
    except OSError:
        schedstats=None
    with args.binary.open("rb") as f:
        print(json.dumps(dict(binary_sha256=hashlib.file_digest(f,"sha256").hexdigest(),
                              kernel_schedstats_tunable=schedstats,scope="fresh synthetic five-voter loopback two arms")),
              flush=True)
    for sleep_ms in (0,1200):
        print(json.dumps(case(args.binary,Cluster,launch,guard,semantic,sleep_ms),sort_keys=True),flush=True)

