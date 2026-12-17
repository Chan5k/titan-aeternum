#!/usr/bin/env python3
"""Read only terminal/summary evidence from a finished, owned synthetic run."""
from collections import Counter
import gzip, hashlib, json, os, re, sys
from pathlib import Path
import natural_phase_capture as cap

M=1024**2
KNOWN_EVENTS={"run","election","migration","op","state","frontier","sample","window","fault",
              "recovery","complete","failure","availability"}
KNOWN_FAILURES={"RuntimeError","StrictRedirect","TimeoutError","KeyboardInterrupt","ValueError",
                "TypeError","KeyError","CalledProcessError","OSError","ConnectionError"}
KNOWN_CAPTURE={"recorded","timeout","not-running","not-exposed-or-rejected","unavailable",
               "schema-or-budget-rejected"}
KNOWN_REASONS={"strict-failure-before-disposal","timed-window-ended-before-cold-restart"}
KNOWN_RETENTION={"retained","retained_on_failure","disposed","retention_failed",
                 "teardown_unconfirmed_work_quarantined","unsupported_platform_work_quarantined",
                 "cleanup_unconfirmed_work_quarantined"}
def allowed(i,known):
    return i if type(i) is str and i in known else "other"

def sha(p):
    with p.open("rb") as f: return hashlib.file_digest(f,"sha256").hexdigest()

def one(p,max_size=8*M):
    if p.is_file():
        if p.stat().st_size>max_size: raise ValueError(f"{p.name}: evidence too large")
        return {"sha256":sha(p),"body":json.loads(p.read_bytes(),object_pairs_hook=cap.distinct_pairs)}
    return None

def analyze(root, watchdog, flight):
    report={"scope":"single natural observer; not a benchmark, no prior ID reconciliation",
            "watchdog":one(watchdog,max_size=M),"evidence_hashes":{}}
    trail=root/"events.jsonl.gz"
    counts=Counter()
    runs=failures=windows=completed=0
    run={}; failure=None; window=None; complete=None
    load_ops=0; observed_redirects=0; capture_elapsed=None
    if trail.is_file():
        report["evidence_hashes"][trail.name]=sha(trail)
        raw_total=0
        with gzip.open(trail,"rb") as source:
            for raw in source:
                raw_total+=len(raw)
                cap.need(raw_total<=128*M and len(raw)<=8*M)
                row=json.loads(raw)
                typ=row.get("kind")
                counts[allowed(typ,KNOWN_EVENTS)]+=1
                match typ:
                    case "run":
                        runs+=1
                        run={k:cap.uint(row[k]) for k in ("voter_count","seconds","seed","cycle_floor_ms")}
                    case "op":
                        load_ops+=int(row.get("phase")=="load")
                    case "election":
                        report.setdefault("recorded_elections",[]).append(
                            {k:cap.uint(row[k]) for k in ("term","index","leader","boot_id")})
                    case "availability":
                        observed_redirects+=1
                    case "window":
                        windows+=1
                        window={"elapsed_ns":cap.uint(row["end_ns"]-row["start_ns"]),
                                "cycles":cap.uint(row["cycles"])}
                    case "failure":
                        failures+=1
                        kind=allowed(row.get("error"),KNOWN_FAILURES)
                        info=row.get("detail")
                        band="not-disclosed"
                        if type(info) is str:
                            if re.fullmatch(r"ambiguous batch [0-9]+",info): band="ambiguous_batch"
                            elif re.fullmatch(r"strict steady-leader redirect in batch [0-9]+",info): band="strict_redirect"
                            elif info=="no automatic publication on a voter": band="no_automatic_publication"
                            elif info=="unstable voters": band="unstable_voters"
                            elif info=="digest mismatch": band="digest_mismatch"
                            elif info=="restart changed logical data": band="restart_logical_mismatch"
                        failure={"type":kind,"detail_band":band,
                                 "operations":cap.uint(row["operations"])}
                    case "complete":
                        completed+=1
                        complete={k:cap.uint(row[k]) for k in ("operations","elapsed_load_ns","cycles","applied_index")}
    report.update(event_counts=dict(counts),run=run,window=window,completed=complete,
                  strict_failure=failure,recorded_runs=runs,window_rows=windows,complete_rows=completed,
                  failure_rows=failures,load_ops_with_logged_outcome=load_ops,
                  recorded_redirect_witnesses=observed_redirects)
    report["terminal_capture"]={}
    p=root/"natural-phase-terminal.json"
    rec=one(p)
    if rec:
        report["evidence_hashes"][p.name]=rec["sha256"]
        rows=rec["body"]["probes"]
        report["terminal_capture"]={"reason":allowed(rec["body"]["reason"],KNOWN_REASONS),"voters":[]}
        for row in rows:
            i=cap.uint(row["voter"],5)
            item={"voter":i,"outcome":allowed(row["outcome"],KNOWN_CAPTURE),
                  "roundtrip_ns":cap.uint(row["end_ns"]-row["start_ns"])}
            if item["outcome"]=="recorded":
                s=cap.sanitize(row["snapshot"],i,flight.sanitize_flight)
                j,f=s["journal"],s["flight"]
                item.update(journal_calls=j["total_journal_calls"],retained_all=j["recorded_slow_or_failed"],
                            overwritten=j["overwritten"],scheduler=j["guest_scheduler"],
                            scheduler_runqueue_measured=j["guest_runqueue_ns"] is not None,
                            peak_actor_tick_gap_ns=f["peak_gap_ns"],
                            flight_records_retained=len(f["records"]),
                            flight_records_overwritten=f["records_overwritten"],
                            terminal_flight_event_counts=dict(Counter(x["kind"] for x in f["records"])),
                            phases_for_top_spans=[{"record":r["serial"],"role":r["attempt"]["role"],
                                                  "success":r["success"],"total":r["total"],
                                                  "measured":{k:x for k,x in zip(cap.PHASE_ORDER,r["measured"]) if x}}
                                                 for r in j["top"]])
                totals=[x["total"]["wall_ns"] for x in j["recent"]]
                item["recent_bands"]={name:sum(low<=x<high for x in totals)
                    for name,low,high in (("sub100ms_failed",0,10**8),("100_249ms",10**8,250*10**6),
                                          ("250_499ms",250*10**6,500*10**6),("500_999ms",500*10**6,10**9),
                                          ("1000ms_plus",10**9,2**64))}
            report["terminal_capture"]["voters"].append(item)
    p=root/"private-unresolved-guarded.json"
    rec=one(p,max_size=M)
    if rec:
        report["evidence_hashes"][p.name]=rec["sha256"]
        guard=rec["body"]
        report["new_ambiguous_guard_witness"]={"screened_exact_entries":len(guard["requests"]),
            "withheld_unscreened":cap.uint(guard["withheld_unscreened"]),"synthetic":guard["synthetic"] is True,
            "reconciliation_performed":guard["retry_performed"] is True}
    p=root/"private-retention-disposition.json"
    rec=one(p,max_size=M)
    if rec:
        report["evidence_hashes"][p.name]=rec["sha256"]
        retention=rec["body"]
        report["retention"]={"state":allowed(retention.get("state"),KNOWN_RETENTION),
                             "manual_disposal":retention.get("manual_disposal") is True,
                             "publish_datastores":retention.get("publish_datastores") is True}
    return report

if __name__=="__main__":
    import argparse
    parser=argparse.ArgumentParser(description=__doc__)
    for n in ("root","watchdog","flight","out"):
        parser.add_argument("--"+n,type=Path,required=True)
    opt=parser.parse_args()
    digest="6ab63c1bbfbb0d50b664aaab0d084c709baf1812182ed86e1c7948fa2a9683a7"
    flight=cap.load_pinned(opt.flight,digest,"summary_pinned_flight")
    assert opt.root.is_dir() and opt.watchdog.is_file()
    os.umask(0o077)
    with opt.out.open("x",encoding="utf-8") as handle:
        json.dump(analyze(opt.root,opt.watchdog,flight),handle,sort_keys=True,indent=2)
        handle.write("\n")
