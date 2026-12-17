#!/usr/bin/env python3
"""One native terminal-only protocol check on five fresh synthetic loopback voters."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
import json
from pathlib import Path
import shutil
import sys
import tempfile
from time import monotonic, monotonic_ns, sleep

sys.dont_write_bytecode = True
import natural_phase_capture as cap

BINARY="17973bdc5a78111d1a3ecda0f05e5ed65caee8e96daf525fa638271ffc7ad827"
DRIVER="59fe480997c9c60fc69841a5dfb3a9f7baeda955161bd06842787e68deec897e"
RETENTION="eb1e1c27a90f29964b8f6209819ed1791c0b68ee6c2560837116fa4972097b4f"
SINGLE="adba4e6cabbaef4ff5676f52ee0c86353e5657dafd1df742a00d9bed8adcce6a"
FLIGHT="6ab63c1bbfbb0d50b664aaab0d084c709baf1812182ed86e1c7948fa2a9683a7"
CAPTURE="dab0f40874c5828c69878f01baf7d57a6b39d868e5d81e1a543f86cfda6a6d58"
LAUNCHER="86842957be1f25ec21fc1becd4627b48902b2ce2e45b661907d8236eaf768ffa"
QUALIFICATION="5f42c4917f95747ab9788bf2447a1fa5e9d915bf1edac8bbefc9faa74aff6ccf"
CHECKPOINT="a2375ee74a59f1275cc66d482121a9a0675b6bc41704473b3a5138ff992dbfce"
TLS_HELPER="f1563ee5c58e503bf503b416905cac24abfab512e11d2f12e640554a0b6a2682"

def require(ok):
    if not ok: raise AssertionError("smoke assertion failed")

def digest(path):
    with path.open("rb") as f:
        return sha256(f.read()).hexdigest()

def one_status(cluster, voter):
    try:
        # Keep each readiness check short. No state-changing request during readiness.
        with cluster.connect(voter, {"type":"status"}) as sock, sock.makefile("rb") as stream:
            sock.settimeout(.225)
            row=json.loads(stream.readline(224*1024))
        return row.get("result") if row.get("ok") is True else None
    except (OSError,ValueError):
        return None

def stable_states(cluster, pool):
    deadline=monotonic()+7
    while monotonic()<deadline:
        require(all(p.poll() is None for p in cluster.processes.values()))
        states=list(pool.map(lambda i:one_status(cluster,i),cap.VOTERS))
        if all(r is not None for r in states):
            require(all("blackout_diagnostics" not in r and
                        "flight_anchor_mono_start_ns" not in r and "guest_runqueue_ns" not in r
                        for r in states))
            leaders=[r for r in states if r["role"]=="leader"]
            terms={r["term"] for r in states}
            indices={r[k] for r in states for k in ("commit_index","applied_index","last_log_index")}
            if (len(terms)==len(indices)==len(leaders)==1 and min(indices)>0 and
                all(r["log"] and r["log"][-1]["kind"]=="noop" for r in states)):
                return [{k:r[k] for k in ("id","role","term","commit_index","applied_index","last_log_index")}
                        for r in states]
        sleep(.025)
    raise TimeoutError("no stable fresh five-voter frontier")

def verify_rejection(cluster, i):
    # This is one deliberate negative assertion after the first success, not a capture retry.
    with cluster.connect(i,{"type":"blackout_phase_snapshot"}) as sock, sock.makefile("rb") as stream:
        sock.settimeout(1.5)
        line=stream.readline(4096)
    require(line.endswith(b"\n"))
    row=json.loads(line,object_pairs_hook=cap.distinct_pairs)
    return (row.get("ok") is False and row.get("code")=="LAB_DIAGNOSTICS_OFF"
            and row.get("error")=="not armed or already captured" and "result" not in row)

def main():
    p=argparse.ArgumentParser(description=__doc__)
    for n in ("binary","driver","flight","source","out"):
        p.add_argument("--"+n,type=Path,required=True)
    opt=p.parse_args()
    require(sys.platform.startswith("linux") and opt.out.parent.is_dir())
    parent=opt.out.parent.resolve(strict=True)
    opt.out.mkdir(exist_ok=False,mode=0o700)
    out=opt.out.resolve(strict=True)
    require(out.parent==parent and out.stat().st_mode & 0o777==0o700)
    tests=opt.source.resolve(strict=True)/"tests"
    dr=opt.driver.resolve(strict=True)
    expected={
        "binary":(opt.binary,BINARY), "driver":(dr,DRIVER),
        "retention_helper":(dr.with_name("failure_evidence.py"),RETENTION),
        "single_helper":(dr.parent.parent/"runner/single.py",SINGLE),
        "flight_validator":(opt.flight,FLIGHT), "capture":(Path(cap.__file__),CAPTURE),
        "launcher":(tests/"velocity_pipeline_live.py",LAUNCHER),
        "qualification_helper":(tests/"core_qualification_guarded_live.py",QUALIFICATION),
        "checkpoint_helper":(tests/"core_serving_checkpoint_live.py",CHECKPOINT),
        "tls_import_only":(tests.parent/"tools/phase2_tls.py",TLS_HELPER),
    }
    start=monotonic_ns()
    report={"schema":1,"scope":"native loopback terminal wire smoke only","five_voters":5,
            "no_injection":True,"sql_reads":0,"sql_writes":0,"capture_retries":0,
            "timing_claim":False,"imports":{},"stage":"input-pins"}
    owned=None
    children=[]
    try:
        pins={k:digest(f) for k,(f,v) in expected.items()}
        require(all(pins[k]==v for k,(f,v) in expected.items()))
        report["imports"]=pins
        sys.path[:0]=[str(dr.parent),str(tests)]
        drv=cap.load_pinned(dr,DRIVER,"wire_pinned_driver")
        flight=cap.load_pinned(opt.flight,FLIGHT,"wire_pinned_validator")
        from velocity_pipeline_live import Cluster, launch
        require(Path(sys.modules["single"].__file__).resolve()==expected["single_helper"][0])
        require(Path(drv.failures.__file__).resolve()==expected["retention_helper"][0])
        require(Path(sys.modules["velocity_pipeline_live"].__file__).resolve()==expected["launcher"][0])
        report["stage"]="fresh-loopback-voters"
        owned=Path(tempfile.mkdtemp(prefix="owned-voters-",dir=out))
        cluster=Cluster(opt.binary.resolve(strict=True),owned,size=5,tls=False,pipeline=True)
        for i in cap.VOTERS:
            flags={k:v for k,v in drv.OPTIONS.items() if k!="TITAN_INCREMENTAL_SQL"}
            launch(cluster,i,**flags,TITAN_LAB_NATURAL_PHASES="1")
            children.append(cluster.processes[i])
        with ThreadPoolExecutor(max_workers=5) as pool:
            report["stage"]="stable-startup"
            before=stable_states(cluster,pool)
            report["startup_frontier"]=before
            report["stage"]="terminal-capture"
            rows=list(pool.map(lambda i:cap._probe(cluster,i,flight.sanitize_flight),cap.VOTERS))
            report["capture"]=[{"voter":r["voter"],"outcome":r["outcome"],
                                "roundtrip_ns":r["end_ns"]-r["start_ns"],
                                "journal_calls":r.get("snapshot",{}).get("journal",{}).get("total_journal_calls"),
                                "phase_samples":r.get("snapshot",{}).get("journal",{}).get("recorded_slow_or_failed"),
                                "guest_scheduler":r.get("snapshot",{}).get("journal",{}).get("guest_scheduler")}
                               for r in rows]
            require(all(x["outcome"]=="recorded" and x["journal_calls"]>0 for x in report["capture"]))
            drv.failures.write_private_json(out/"private-wire-sanitized.json",{"schema":1,"evidence":rows})
            report["stage"]="deliberate-repeat-refusal"
            report["repeat_refused"]=list(pool.map(lambda i:verify_rejection(cluster,i),cap.VOTERS))
            require(all(report["repeat_refused"]))
            report["stage"]="unchanged-frontier"
            after=stable_states(cluster,pool)
            report["end_frontier"]=after
            require(after==before)
            report["stable_noop_only_frontier"]=True
        report.update(stage="finished", outcome="passed")
    except BaseException as e:
        report.update(outcome="failed", failure_type=type(e).__name__)
    finally:
        for child in children:
            if child.poll() is None:
                child.kill()
        for child in children:
            try: child.wait(timeout=2)
            except TimeoutError: pass
            except Exception: pass
        report["owned_children_reaped"]=sum(child.poll() is not None for child in children)
        if owned is not None and report["owned_children_reaped"]==len(children):
            require(owned.resolve(strict=True).parent==out and owned.name.startswith("owned-voters-")
                    and not owned.is_symlink() and owned.stat().st_mode & 0o777==0o700)
            shutil.rmtree(owned)
        report["owned_synthetic_stores_disposed"]=owned is None or not owned.exists()
        report["elapsed_ns"]=monotonic_ns()-start
        (out/"wire-smoke.json").write_text(json.dumps(report,indent=2,sort_keys=True)+"\n")
        print(json.dumps({"outcome":report["outcome"],"stage":report["stage"],
                          "elapsed_ns":report["elapsed_ns"],"capture":report.get("capture"),
                          "children_reaped":report["owned_children_reaped"],
                          "synthetic_stores_disposed":report["owned_synthetic_stores_disposed"]}))
    return 0 if (report["outcome"]=="passed" and report["owned_children_reaped"]==5
                 and report["owned_synthetic_stores_disposed"]) else 1

if __name__=="__main__":
    raise SystemExit(main())
