"""Migrate a real, privately created Phase III native SQL dataset with the Phase IV CLI."""
from argparse import ArgumentParser
from hashlib import sha256
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import tempfile
import time


def demand(condition, failure):
    if not condition:
        raise AssertionError(failure)


def wire(port, token, body):
    with socket.create_connection(("127.0.0.1",port),.6) as s:
        s.settimeout(4)
        s.sendall(json.dumps({"token":token,**body},separators=(",",":")).encode()+b"\n")
        return json.loads(s.makefile("rb").readline(8*1024*1024))


def ready(port, token):
    limit=time.monotonic()+15
    while time.monotonic()<limit:
        try:
            r=wire(port,token,{"type":"status"})
            if r.get("ok") and r["result"]["role"]=="leader":
                return
        except (OSError,ValueError):
            pass
        time.sleep(.075)
    raise RuntimeError("private one-voter fixture never elected")


def mutate(port, token, statement, params=None):
    raw=wire(port,token,{"type":"sql","sql":statement,"params":params or [],"request_id":secrets.token_hex(18)})
    demand(raw["ok"],raw)
    return raw["result"]


def run(fixture, migrator):
    with tempfile.TemporaryDirectory(prefix="titan-phase4-migration-demo-",dir=Path.home()) as folder:
        root=Path(folder)
        fs=subprocess.check_output(["stat","-f","-c","%T",root],text=True).strip()
        demand(fs in {"ext2/ext3","ext4","xfs"},"Linux disk-backed temp folder required")
        records=[[n, f"item-{n}" if n%7 else None, n%2==0, n*29] for n in range(-512,513)]
        with socket.socket() as reserve:
            reserve.bind(("127.0.0.1",0))
            port=reserve.getsockname()[1]
        token=secrets.token_urlsafe(27)
        addr=f"127.0.0.1:{port}"
        args=[fixture,"--id","1","--bind",addr,"--peers","1="+addr,"--data",root/"source"]
        with (root/"fixture.log").open("w+") as log:
            proc=subprocess.Popen(args,env={"TITAN_TOKEN":token,"TITAN_PEER_TOKEN":secrets.token_urlsafe(27)},
                                  stdout=log,stderr=log)
            try:
                ready(port,token)
                mutate(port,token,"CREATE TABLE item (id INTEGER PRIMARY KEY, label TEXT, active BOOLEAN, amount INTEGER)")
                for i in range(0,len(records),128):
                    chunk=records[i:i+128]
                    mutate(port,token,"INSERT INTO item VALUES "+",".join(["(?, ?, ?, ?)"]*len(chunk)),
                           [cell for row in chunk for cell in row])
                check=wire(port,token,{"type":"query","sql":"SELECT * FROM item ORDER BY id"})
                demand(check.get("ok") and check["read_path"]=="quorum" and check["result"]["rows"]==records,
                       "source did not match the independent in-memory fixture")
            finally:
                if proc.poll() is None:proc.terminate()
                try:proc.wait(timeout=8)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
        engine_dir=root/"source"/"engine"
        demand((engine_dir/"titan.meta").is_file(),"native durable SQL engine fixture is missing")
        dest=root/"fresh"
        cmd=[migrator,engine_dir,dest,"item","id"]
        result=json.loads(subprocess.check_output(cmd,text=True,timeout=60))
        witness=json.loads((dest/"MIGRATION-VERIFIED.json").read_text())
        model=sha256()
        for row in records:
            key=(row[0]+2**63).to_bytes(8,"big")
            v=json.dumps(row,ensure_ascii=False,separators=(",",":")).encode()
            model.update(key+len(v).to_bytes(8,"big")+v)
        demand(result==witness and witness["rows_verified"]==len(records)
               and witness["ordered_key_row_sha256"]==model.hexdigest(),"migration did not match independent row witness")
        second=subprocess.run(cmd,capture_output=True,timeout=12,check=False)
        demand(second.returncode!=0,"migration replaced existing verified output")
        print(json.dumps({"fixture_binary_sha256":sha256(fixture.read_bytes()).hexdigest(),
                          "migrator_sha256":sha256(migrator.read_bytes()).hexdigest(),"verified_rows":len(records),
                          "witness_sha256":model.hexdigest(),"then_rejected_existing_destination":True,
                          "scope":"private offline one-table logical conversion after native SQL writes"},indent=2))


if __name__=="__main__":
    p=ArgumentParser(description=__doc__)
    p.add_argument("--fixture",required=True,type=Path)
    p.add_argument("--migrator",required=True,type=Path)
    a=p.parse_args()
    run(a.fixture.resolve(strict=True),a.migrator.resolve(strict=True))
