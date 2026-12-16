"""Private native five-node TITAN lab. Kills only subprocesses created here."""
from __future__ import annotations
from argparse import ArgumentParser, Namespace
from contextlib import contextmanager, ExitStack
from pathlib import Path
import os,json,secrets,signal,socket,subprocess,tempfile,time
import demo
import phase2_read_perf as read
from titan_client import Client,ROOT,PORT_BASE

class Native:
    def __init__(self,binary:Path,dir:Path):
        self.binary=binary.resolve(strict=True)
        self.dir=dir.resolve(strict=True)
        self.endpoints={i:f"127.0.0.1:{PORT_BASE+i}" for i in range(1,6)}
        self.peers=",".join(f"{i}={addr}" for i,addr in self.endpoints.items())
        self.children={}
        self.env=os.environ.copy()
        for key in list(self.env):
            if key.startswith("TITAN_"): self.env.pop(key)
        self.env.update(TITAN_TOKEN=secrets.token_urlsafe(27),TITAN_PEER_TOKEN=secrets.token_urlsafe(27))
    def preflight(self):
        for addr in self.endpoints.values():
            with socket.socket() as sock:
                sock.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
                host,port=addr.split(":")
                sock.bind((host,int(port)))
    def start(self,node):
        prev=self.children.get(node)
        if prev is not None and prev.poll() is None:return
        folder=(self.dir/f"voter{node}").resolve()
        if folder.parent!=self.dir:raise RuntimeError("Untrusted data path")
        folder.mkdir(exist_ok=True)
        with (folder/"node.log").open("ab") as log:
            self.children[node]=subprocess.Popen([str(self.binary),"--id",str(node),"--bind",self.endpoints[node],
                  "--peers",self.peers,"--data",str(folder)],env=self.env,stdout=log,stderr=log,start_new_session=True)
    def kill(self,node):
        if (p:=self.children.get(node)) is not None and p.poll() is None:
            p.kill()
            p.wait(timeout=10)
    def action(self,*args):
        if args[:2]==("up","-d"): verb,services=self.start,args[2:]
        elif args[:3]==("kill","-s","SIGKILL"):verb,services=self.kill,args[3:]
        else:raise ValueError(f"Unscoped lab operation: {args}")
        allowed={f"titan{i}":i for i in self.endpoints}
        for name in services or tuple(allowed):
            if name not in allowed:raise ValueError("Invalid native lab node")
            verb(allowed[name])
    def finish(self):
        for i in self.endpoints:self.kill(i)
    def stats(self):
        return [Client().status(i) for i in self.endpoints]

@contextmanager
def local_scope(lab):
    old_t=os.environ.get("TITAN_TOKEN")
    old_compose=demo.compose
    old_read_compose=read.compose
    try:
        lab.preflight()
        os.environ["TITAN_TOKEN"]=lab.env["TITAN_TOKEN"]
        demo.compose=read.compose=lab.action
        lab.action("up","-d")
        yield
    finally:
        lab.finish()
        demo.compose,read.compose=old_compose,old_read_compose
        if old_t is not None: os.environ["TITAN_TOKEN"]=old_t
        else:os.environ.pop("TITAN_TOKEN",None)

if __name__=="__main__":
    p=ArgumentParser(description=__doc__)
    p.add_argument("--binary",type=Path,required=True)
    p.add_argument("--records",type=int,default=100000)
    p.add_argument("--ops",type=int,default=128)
    a=p.parse_args()
    if not 100<=a.records<=100000 or not 1<=a.ops<=512:p.error("bounded native workload only")
    evidence=ROOT/"evidence"
    evidence.mkdir(exist_ok=True)
    dir=Path(tempfile.mkdtemp(prefix="phase2-native-"))
    with local_scope(lab:=Native(a.binary,dir)):
        proof=evidence/f"phase2-snapshot-native-{secrets.token_hex(4)}.jsonl"
        read.proof(proof)
        old=set(evidence.glob("demo-*.jsonl"))
        demo.run(Namespace(records=a.records,batch=min(1000,a.records),writes=16,chaos=True))
        new=set(evidence.glob("demo-*.jsonl"))-old
        if len(new)!=1:raise RuntimeError("Concurrent demo output")
        journal=new.pop()
        table=json.loads(journal.read_text(encoding="utf-8").splitlines()[0])["ledger_table"]
        runs=[read.measured(table,a.records,a.ops,n,mode) for mode in ("replicated","quorum") for n in (1,8)]
        output={"runtime":"native Linux, five local subprocesses, not Windows Docker","table":table,
                "records":a.records,"demo_journal":journal.name,"snapshot_proof":proof.name,"runs":runs}
        (evidence/"phase2-indexed-read-comparison.json").write_text(json.dumps(output,indent=2),encoding="utf-8")
        print(json.dumps(output),flush=True)
        ss=read.aligned(1)
        fields=[{"id":s["id"],"commit_index":s["commit_index"],"applied_index":s["applied_index"],
                 "snapshot_index":s["snapshot_index"],"image_hash":s["engine"]["data_sha256"]} for s in ss]
        (evidence/"phase2-native-final-replicas.json").write_text(json.dumps(fields,indent=2),encoding="utf-8")
