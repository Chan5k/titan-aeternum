#!/usr/bin/env python3
"""Linux same-owner isolated process group for the pinned Blackout observer only."""
import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

COLLECTOR_SHA="dab0f40874c5828c69878f01baf7d57a6b39d868e5d81e1a543f86cfda6a6d58"
DEADLINE_S=330
GRACE_S=25
POST_KILL_S=3

def running_owned_members(group):
    # This operation reads only this user's PID status, publishes counts only,
    # and ignores other sessions/groups and the exited/zombie leader.
    uid=os.geteuid()
    grouped=separate=0
    for entry in Path("/proc").iterdir():
        if not entry.name.isascii() or not entry.name.isdigit():
            continue
        try:
            if entry.stat().st_uid != uid:
                continue
            fields=(entry/"stat").read_text().rsplit(")",1)[1].split()
            state, pgid, sid=fields[0],int(fields[2]),int(fields[3])
            if sid==group and state not in ("Z","X","x"):
                if pgid==group: grouped+=1
                else: separate+=1
        except (FileNotFoundError,ProcessLookupError,PermissionError):
            # /proc entry is racing an exit or not owned/readable by this user.
            continue
    return grouped,separate

def exited_unreaped(child):
    # Never ask Popen.poll()/wait() until after any group signal.
    return os.waitid(os.P_PID,child.pid,os.WEXITED|os.WNOHANG|os.WNOWAIT) is not None

def sample_until(child, deadline):
    while True:
        if exited_unreaped(child):
            return True
        if time.monotonic()>=deadline:
            return False
        time.sleep(min(.05,max(0,deadline-time.monotonic())))

def supervise(argv, *, deadline=DEADLINE_S, grace=GRACE_S, hard=POST_KILL_S):
    if (sys.platform!="linux" or not hasattr(os,"WNOWAIT") or
            not (0 < deadline<=DEADLINE_S and 0 < grace<=GRACE_S and 0 < hard<=POST_KILL_S)):
        raise ValueError("supported bounded Linux fixture only")
    if os.geteuid()==0:
        raise ValueError("run as fixture owner, never as root")
    start=time.monotonic_ns()
    report={"schema":1,"soft_interrupt_sent":False,"hard_group_signal_sent":False,
            "fixture_deadline_seconds":deadline,"grace_seconds":grace,"post_kill_seconds":hard}
    child=subprocess.Popen(argv,start_new_session=True,stdin=subprocess.DEVNULL)
    # Popen waits for exec and start_new_session invokes setsid before exec.
    # An unreaped leader reserves the group's identifier until the final reap.
    scope=False
    try:
        try: scope=(os.getpgid(child.pid)==os.getsid(child.pid)==child.pid)
        except ProcessLookupError:
            scope=False
        if not scope:
            raise RuntimeError("could not validate fixture-only session and group")
        initial=sample_until(child,time.monotonic()+deadline)
        if not initial:
            report["deadline_expired"]=True
            # First interrupt only the driver to allow documented stop/retain path.
            if not exited_unreaped(child):
                try:
                    os.kill(child.pid,signal.SIGINT)
                    report["soft_interrupt_sent"]=True
                except ProcessLookupError:
                    pass
            sample_until(child,time.monotonic()+grace)
        else:
            report["deadline_expired"]=False
        ended=exited_unreaped(child)
        living,_=running_owned_members(child.pid)
        if not ended or living:
            # PID cannot be reused while our Linux child remains unreaped.
            try:
                os.killpg(child.pid,signal.SIGKILL)
                report["hard_group_signal_sent"]=True
            except ProcessLookupError:
                pass
            limit=time.monotonic()+hard
            sample_until(child,limit)
            while running_owned_members(child.pid)[0] and time.monotonic()<limit:
                time.sleep(.025)
        remaining, separate=running_owned_members(child.pid)
        # A session member in an unexpected group is never signaled or presumed clean.
        report["remaining_running_owned_members"]=remaining
        report["separate_group_session_members"]=separate
        report["group_scope_verified"]=True
        report["child_returncode"]=child.wait(timeout=.05) if exited_unreaped(child) else None
        report["elapsed_ns"]=time.monotonic_ns()-start
        report["normal_fixture_exit"]=(initial and not report["hard_group_signal_sent"] and
                                       not (remaining or separate) and report["child_returncode"] is not None)
        return report
    except BaseException:
        # Keep unexpected interruption within the previously verified fixture group.
        # If topology was not verified, target just the directly owned child instead.
        try:
            if scope: os.killpg(child.pid,signal.SIGKILL)
            else: child.kill()
        except ProcessLookupError:
            pass
        try: child.wait(timeout=hard)
        except subprocess.TimeoutExpired: pass
        raise

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--collector",type=Path,required=True)
    parser.add_argument("--report",type=Path,required=True)
    parser.add_argument("command",nargs=argparse.REMAINDER)
    args=parser.parse_args()
    collector=args.collector.resolve(strict=True)
    argv=args.command[1:] if args.command[:1]==["--"] else args.command
    if (collector.name!="natural_phase_capture.py" or
        sha256(collector.read_bytes()).hexdigest()!=COLLECTOR_SHA or
        argv.count("--execute")!=1 or args.report.exists() or args.report.is_symlink()):
        parser.error("pinned collector, explicit execution and fresh report required")
    report=supervise([sys.executable,"-B",str(collector),*argv])
    with args.report.open("x",encoding="utf-8") as file:
        json.dump(report,file,indent=2,sort_keys=True)
        file.write("\n")
    if not report["normal_fixture_exit"]:
        return 124 if report.get("deadline_expired") else 125
    rc=report["child_returncode"]
    return rc if rc>=0 else 128-rc

if __name__=="__main__":
    os.umask(0o077)
    raise SystemExit(main())
