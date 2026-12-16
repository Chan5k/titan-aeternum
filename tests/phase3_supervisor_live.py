"""Verify the shipped supervisor with real, private Linux voters and one SIGKILL."""
from argparse import ArgumentParser
import hashlib
import json
import os
from pathlib import Path
import secrets
import signal
import socket
import subprocess
import sys
import tempfile
import time

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"tools"))
import phase3_wsl as engine


def must(ok,message):
    if not ok:
        raise AssertionError(message)


def observe(ports, node, token, body):
    try:
        with socket.create_connection(("127.0.0.1",ports[node]),0.25) as conn:
            conn.settimeout(0.55)
            conn.sendall(json.dumps({"token":token,**body}).encode()+b"\n")
            return json.loads(conn.makefile("rb").readline(131072))
    except (OSError,ValueError):
        return None


def wait(fn, seconds=12):
    until=time.monotonic()+seconds
    while time.monotonic()<until:
        if result:=fn():
            return result
        time.sleep(0.075)
    raise TimeoutError("Expected state not observed")


def lab_child(binary, scope, ports):
    engine.ROOT=scope
    engine.LOCAL=scope/"control"
    engine.STATE=scope/"data"
    engine.STOP=engine.LOCAL/"stop"
    engine.READY=engine.LOCAL/"ready.json"
    engine.PORTS=ports
    sys.argv=[__file__,"--binary",str(binary)]
    engine.main()


def children(parent, binary, scope):
    root=Path("/proc")/str(parent)
    ids=(root/"task"/str(parent)/"children").read_text().split()
    out={}
    for pid in ids:
        try:
            args=(Path("/proc")/pid/"cmdline").read_bytes().split(b"\0")
        except OSError:
            continue
        if not args or args[0]!=os.fsencode(binary) or b"--data" not in args or b"--id" not in args:
            continue
        node=int(args[args.index(b"--id")+1])
        must(Path(os.fsdecode(args[args.index(b"--data")+1])).parent==scope/"data",
             "refusing to assume PID belongs to this test")
        out[node]=int(pid)
    return out


def run(binary):
    with tempfile.TemporaryDirectory(prefix="titan-supervisor-live-") as tmp:
        scope=Path(tmp).resolve()
        control=scope/"control"
        control.mkdir()
        token=secrets.token_urlsafe(36)
        (scope/".env").write_text(f"TITAN_TOKEN={token}\nTITAN_PEER_TOKEN={secrets.token_urlsafe(36)}\n")
        sockets=[socket.socket() for _ in range(5)]
        try:
            for s in sockets:s.bind(("127.0.0.1",0))
            ports={i:s.getsockname()[1] for i,s in enumerate(sockets,1)}
        finally:
            for s in sockets:s.close()
        args=[sys.executable,"-B",__file__,"--binary",str(binary),"--child",str(scope),
              "--ports",",".join(map(str,ports.values()))]
        with (scope/"lab.log").open("w+") as log:
            proc=subprocess.Popen(args,stdin=subprocess.DEVNULL,stdout=log,stderr=log)
            try:
                def all_states():
                    return [observe(ports,node,token,{"type":"status"}) for node in ports]

                def leader(exclude=None):
                    states=all_states()
                    leaders=[s["result"]["id"] for s in states if s and s["ok"]
                             and s["result"]["role"]=="leader" and s["result"]["id"]!=exclude]
                    return leaders[0] if len(leaders)==1 else None

                wait(lambda:(control/"ready.json").is_file())
                ready=json.loads((control/"ready.json").read_text())
                with binary.open("rb") as f:digest=hashlib.file_digest(f,"sha256").hexdigest()
                must(ready["binary_sha256"]==digest,"wrong running identity")
                old=wait(leader)
                for sql in ("CREATE TABLE witness (id INTEGER PRIMARY KEY, n INTEGER)",
                            "INSERT INTO witness VALUES (1, 20261216)"):
                    reply=observe(ports,old,token,{"type":"sql","sql":sql,"request_id":secrets.token_hex(16)})
                    must(reply and reply["ok"],"Setup SQL did not commit")
                before=children(proc.pid,binary,scope)
                must(set(before)==set(ports),"Unexpected child set")
                started=time.monotonic()
                # Exact subprocess of our exact supervisor, selected by its verified arguments.
                os.kill(before[old],signal.SIGKILL)
                successor=wait(lambda:leader(exclude=old))
                recovered=observe(ports,successor,token,{"type":"query","sql":"SELECT n FROM witness WHERE id=1"})
                must(recovered and recovered.get("read_path")=="quorum"
                     and recovered["result"]["rows"]==[[20261216]],"Recovery read did not return committed data")
                failover_s=time.monotonic()-started

                def rejoined():
                    now=children(proc.pid,binary,scope)
                    if len(now)!=5 or now[old]==before[old]:return None
                    states=all_states()
                    if not all(s and s["ok"] for s in states):return None
                    rows=[s["result"] for s in states]
                    if len({(r["commit_index"],r["applied_index"],r["engine"]["data_sha256"]) for r in rows})!=1:
                        return None
                    return now
                after=wait(rejoined)
                must(all(after[n]==before[n] for n in ports if n!=old),"Healthy siblings were interrupted")
                outcome={"sha256":digest,"from":old,"to":successor,"quorum_read":[[20261216]],
                         "elapsed_to_quorum_read_seconds":failover_s,"rejoined_seconds":time.monotonic()-started,
                         "unchanged_siblings":4}
            finally:
                (control/"stop").touch()
                try:
                    code=proc.wait(timeout=12)
                except subprocess.TimeoutExpired:
                    proc.terminate()
                    proc.wait(timeout=10)
                    raise
                if code!=0:
                    log.seek(0)
                    print(log.read(),file=sys.stderr)
                    raise RuntimeError(f"Supervisor exited {code}")
    print(json.dumps({**outcome,"only_owned_processes_stopped":True},indent=2))


if __name__=="__main__":
    p=ArgumentParser(description=__doc__)
    p.add_argument("--binary",required=True,type=Path)
    p.add_argument("--child",type=Path)
    p.add_argument("--ports")
    a=p.parse_args()
    binary=a.binary.resolve(strict=True)
    if a.child:
        lab_child(binary,a.child,dict(enumerate(map(int,a.ports.split(",")),1)))
    else:
        run(binary)
