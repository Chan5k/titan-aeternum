#!/usr/bin/env python3
"""Future authorized observation-only fixture runner. Defaults to plan; exact hashes required."""
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
import argparse
import importlib.util
import json
from pathlib import Path
import socket
import sys
from time import monotonic, monotonic_ns

CAP = 512 * 1024
VOTERS = (1, 2, 3, 4, 5)
SECONDS = 240
SEED = 0xB10C05
RING = 128
TOP = 8
THRESHOLD = 100_000_000
PHASE_ORDER = ("journal_prepare", "snapshot_stage", "wal_encode", "wal_frame", "wal_write",
               "wal_sync", "fence_prepare_seek", "fence_write", "fence_sync", "index_publish",
               "snapshot_retire")


class Rejected(ValueError):
    pass


def need(check):
    if not check:
        raise Rejected("terminal phase schema rejected")


def keys(obj, text):
    need(type(obj) is dict and obj.keys() == set(text.split()))


def uint(value, ceiling=2**64-1):
    need(type(value) is int and 0 <= value <= ceiling)
    return value


def optional_uint(value):
    return value if value is None else uint(value)


def boolean(value):
    need(type(value) is bool)


def measurement(value):
    keys(value,"wall_ns thread_cpu_ns")
    uint(value["wall_ns"])
    optional_uint(value["thread_cpu_ns"])


def frontier(row):
    keys(row,"term last commit snapshot")
    uint(row["term"])
    need(uint(row["snapshot"])<=uint(row["commit"])<=uint(row["last"]))


def record(row):
    keys(row,"serial start_mono_ns total attempt success measured")
    need(uint(row["serial"])>0)
    optional_uint(row["start_mono_ns"])
    measurement(row["total"])
    a=row["attempt"]
    keys(a,"previous proposed role vote_changed")
    frontier(a["previous"])
    frontier(a["proposed"])
    need(a["role"] in ("Leader","Candidate","Follower"))
    boolean(a["vote_changed"])
    boolean(row["success"])
    need(not row["success"] or row["total"]["wall_ns"]>=THRESHOLD)
    p=row["measured"]
    need(type(p) is list and len(p)==len(PHASE_ORDER))
    for sample in p:
        if sample is not None:
            measurement(sample)
            need(sample["wall_ns"]<=row["total"]["wall_ns"])


def sanitize_journal(row):
    keys(row, "version timebase captured_mono_ns thread_cpu_clock guest_scheduler guest_runqueue_ns "
              "slow_threshold_ns ring_capacity top_capacity total_journal_calls "
              "recorded_slow_or_failed overwritten phase_order recent top")
    need(uint(row["version"])==1 and row["timebase"]=="linux_monotonic_ns")
    optional_uint(row["captured_mono_ns"])
    need(row["thread_cpu_clock"]=="linux_clock_thread_cputime")
    need(row["guest_scheduler"] in ("disabled","enabled_not_collected","unavailable"))
    need(row["guest_runqueue_ns"] is None)
    need(uint(row["slow_threshold_ns"])==THRESHOLD and uint(row["ring_capacity"])==RING
         and uint(row["top_capacity"])==TOP)
    need(row["phase_order"]==list(PHASE_ORDER))
    total=uint(row["total_journal_calls"])
    observed=uint(row["recorded_slow_or_failed"],total)
    need(uint(row["overwritten"])==max(0,observed-RING))
    recent,top=row["recent"],row["top"]
    need(type(recent) is list and len(recent)==min(observed,RING))
    need(type(top) is list and len(top)==min(observed,TOP))
    for line in recent+top:
        record(line)
        need(line["serial"]<=total)
    ids=[x["serial"] for x in recent]
    need(ids==sorted(set(ids)))
    need(len({x["serial"] for x in top})==len(top))
    lengths=[x["total"]["wall_ns"] for x in top]
    need(lengths==sorted(lengths,reverse=True))
    return row


def sanitize(value, voter, flight_validator):
    keys(value,"journal flight flight_anchor_mono_start_ns flight_anchor_mono_end_ns")
    t0=optional_uint(value["flight_anchor_mono_start_ns"])
    t1=optional_uint(value["flight_anchor_mono_end_ns"])
    need((t0 is None and t1 is None) or (t0 is not None and t1 is not None and t0<=t1))
    sanitize_journal(value["journal"])
    flight_validator(value["flight"],voter,VOTERS)
    return value


def distinct_pairs(pairs):
    out={}
    for k,v in pairs:
        need(k not in out)
        out[k]=v
    return out


def _probe(cluster, i, validator):
    start=monotonic_ns()
    report={"voter":i,"start_ns":start}
    try:
        proc=cluster.processes.get(i)
        if proc is None or proc.poll() is not None:
            report["outcome"]="not-running"
            return report
        timeout=1.5
        deadline=monotonic()+timeout
        req=json.dumps({"type":"blackout_phase_snapshot","token":cluster.admin}).encode()+b"\n"
        with socket.create_connection(("127.0.0.1",cluster.ports[i]),timeout) as sock:
            def set_deadline():
                remaining=deadline-monotonic()
                if remaining<=0:
                    raise TimeoutError
                sock.settimeout(remaining)
            set_deadline()
            sock.sendall(req)
            buf=bytearray()
            complete=False
            while len(buf)<CAP:
                set_deadline()
                part=sock.recv(min(65536,CAP-len(buf)))
                if not part:
                    break
                first,sep,tail=part.partition(b"\n")
                buf.extend(first)
                if sep:
                    need(not tail)
                    complete=True
                    break
        need(complete and len(buf)<CAP)
        reply=json.loads(buf,object_pairs_hook=distinct_pairs)
        need(type(reply) is dict)
        if reply.get("ok") is not True:
            report["outcome"]="not-exposed-or-rejected"
            return report
        report.update(outcome="recorded", snapshot=sanitize(reply.get("result"),i,validator))
    except TimeoutError:
        report["outcome"]="timeout"
    except OSError:
        report["outcome"]="unavailable"
    except (ValueError,TypeError,RecursionError):
        report["outcome"]="schema-or-budget-rejected"
    finally:
        report["end_ns"]=monotonic_ns()
    return report


def load_pinned(file, digest, label):
    path=file.resolve(strict=True)
    with path.open("rb") as src:
        if sha256(src.read()).hexdigest()!=digest:
            raise Rejected("pinned wrapper hash differs")
    spec=importlib.util.spec_from_file_location(label,path)
    module=importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def attach_terminal_capture(driver, validator):
    orig_emit,orig_run=driver.Replicated.emit,driver.Replicated.run
    def capture(self, reason):
        if getattr(self,"_natural_terminal_attempted",False):
            return
        self._natural_terminal_attempted=True
        try:
            need(tuple(self.c.ports)==VOTERS and not self.c.tls)
            with ThreadPoolExecutor(max_workers=5) as pool:
                rows=list(pool.map(lambda i:_probe(self.c,i,validator),VOTERS))
            body={"schema":1,"reason":reason,"inside_timed_load":False,
                  "no_retry":True,"probes":rows}
            driver.failures.write_private_json(self.args.out/"natural-phase-terminal.json",body)
        except Exception as exc:
            print("terminal phase capture unavailable: "+type(exc).__name__,file=sys.stderr)

    def wrap_emit(self, kind, **fields):
        result=orig_emit(self,kind,**fields)
        if kind=="window":
            capture(self,"timed-window-ended-before-cold-restart")
        return result

    def wrap_run(self):
        try:
            return orig_run(self)
        except BaseException:
            capture(self,"strict-failure-before-disposal")
            raise

    driver.Replicated.emit=wrap_emit
    driver.Replicated.run=wrap_run


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--execute",action="store_true",help="explicitly run the single 240s local fixture")
    for x in ("driver","flight-validator","binary","source-root","out"):
        parser.add_argument("--"+x,type=Path,required=True)
    for x in ("driver","flight-validator","binary"):
        parser.add_argument("--"+x+"-sha256",required=True)
    a=parser.parse_args()
    if not a.execute:
        print(json.dumps({"mode":"plan-only","voters":5,"seconds":SECONDS,"fresh_seed":SEED,
                          "preserve_failed_voters":True,"no_injection":True}))
        return
    need(sys.platform.startswith("linux") and a.driver.name=="soak_raft.py")
    need(not a.out.exists() and not a.out.is_symlink())
    binary=a.binary.resolve(strict=True)
    with binary.open("rb") as source:
        need(sha256(source.read()).hexdigest()==a.binary_sha256)
    saved=(sys.argv,sys.path[:],sys.dont_write_bytecode)
    sys.dont_write_bytecode=True
    try:
        sys.path.insert(0,str(a.driver.resolve(strict=True).parent))
        driver=load_pinned(a.driver,a.driver_sha256,"pinned_natural_driver")
        validator=load_pinned(a.flight_validator,a.flight_validator_sha256,"pinned_natural_flight_validator")
        attach_terminal_capture(driver,validator.sanitize_flight)
        driver.OPTIONS["TITAN_LAB_NATURAL_PHASES"]="1"
        sys.argv=[str(a.driver),"--source-root",str(a.source_root),"--binary",str(binary),
                  "--out",str(a.out),"--voters","5","--seconds",str(SECONDS),"--seed",str(SEED),
                  "--preserve-failed-voters"]
        driver.main()
    finally:
        sys.argv=saved[0]
        sys.path[:]=saved[1]
        sys.dont_write_bytecode=saved[2]


if __name__=="__main__":
    main()

