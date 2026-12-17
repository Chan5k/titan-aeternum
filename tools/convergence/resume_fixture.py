#!/usr/bin/env python3
"""Prove planned resumption of exactly one generated table; refuse all ambiguous writes."""
import argparse
import copy
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import stat
import sys
import tempfile
import uuid

import import_fixture as native
from snapshot_pg_fixture import require_pg16, run

VERSION = 1
STOP_AFTER = 19
CREATE_SHA = hashlib.sha256(native.CREATE.encode()).hexdigest()
SCHEMA_COLUMNS = [
    dict(name="id", pg_type="bigint", nullable=False, default=None),
    dict(name="label", pg_type="text", nullable=False, default=None),
]
CATALOG_COLUMNS = [
    dict(name="id", kind="Integer", primary=True, unique=True, nullable=False,
         reference=None, default=None),
    dict(name="label", kind="Text", primary=False, unique=False, nullable=False,
         reference=None, default=None),
]
FILES = {"frozen.json", "checkpoint.json"}
BOUND = 512 * 1024
HASH = re.compile(r"[a-f0-9]{64}",re.ASCII)


class Refused(RuntimeError):
    """Stop: do not skip, retry, or rewrite target SQL."""


def need(ok, message):
    if not ok:
        raise Refused(message)


def pack(value):
    return json.dumps(value,ensure_ascii=False,allow_nan=False,sort_keys=True,
                      separators=(",",":")).encode("utf-8")


def sha(blob):
    return hashlib.sha256(blob).hexdigest()


def unique_object(items):
    out={}
    for k,v in items:
        need(k not in out,"duplicate JSON key")
        out[k]=v
    return out


class PrivateFiles:
    """Atomic replacement and explicit file+directory fsync on the private fixture filesystem."""

    def __init__(self, path):
        self.path=path
        self.fd=None

    def __enter__(self):
        fd=os.open(self.path,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
        try:
            s=os.fstat(fd)
            need(s.st_uid==os.geteuid() and stat.S_IMODE(s.st_mode)==0o700,
                 "fixture directory must be owned and exactly mode 0700")
        except BaseException:
            os.close(fd)
            raise
        self.fd=fd
        return self

    def __exit__(self, *_):
        os.close(self.fd)
        self.fd=None

    def save(self,name,body):
        need(name in FILES,"unexpected fixture filename")
        digest=sha(pack(body))
        data=pack(dict(body=body,sha256=digest))+b"\n"
        need(len(data)<=BOUND,"fixture file over bound")
        temp=".write-"+secrets.token_hex(16)
        fd=os.open(temp,os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,0o600,
                   dir_fd=self.fd)
        try:
            with os.fdopen(fd,"wb") as file:
                os.fchmod(file.fileno(),0o600)
                file.write(data)
                file.flush()
                os.fsync(file.fileno())
            os.replace(temp,name,src_dir_fd=self.fd,dst_dir_fd=self.fd)
            os.fsync(self.fd)
        finally:
            try: os.unlink(temp,dir_fd=self.fd)
            except FileNotFoundError: pass
        return digest

    def load(self,name):
        need(name in FILES,"unexpected fixture filename")
        fd=os.open(name,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK,dir_fd=self.fd)
        with os.fdopen(fd,"rb") as file:
            st=os.fstat(file.fileno())
            need(stat.S_ISREG(st.st_mode) and stat.S_IMODE(st.st_mode)==0o600 and
                 st.st_uid==os.geteuid() and st.st_nlink==1 and st.st_size<=BOUND,
                 "fixture file must be owned, regular, unlinked elsewhere and mode 0600")
            data=file.read(BOUND+1)
        need(len(data)<=BOUND,"fixture file over bound")
        try:
            value=json.loads(data.decode("utf-8"),object_pairs_hook=unique_object)
            need(type(value) is dict and set(value)=={"body","sha256"}
                 and type(value["body"]) is dict and type(value["sha256"]) is str
                 and HASH.fullmatch(value["sha256"]) and sha(pack(value["body"]))==value["sha256"],
                 "fixture integrity digest mismatch")
            return value["body"],value["sha256"]
        except (ValueError,TypeError,OverflowError,RecursionError) as err:
            raise Refused("invalid fixture encoding") from err


def expected_schema():
    return dict(version=1,inventory_complete=True,required_features=[],
        source_profile=dict(encoding="UTF8",collation="C"),
        tables=[dict(schema="public",name=native.TABLE,columns=copy.deepcopy(SCHEMA_COLUMNS),
                     primary_key=["id"],constraints=[])])


def freeze(files,run_id,seed,schema,rows):
    need(pack(schema)==pack(expected_schema()),"source schema is not the pinned synthetic DDL")
    need(native.typed_rows(rows,postgres=False)==native.corpus(seed),"unrecognized synthetic source rows")
    return files.save("frozen.json",dict(version=VERSION,run=run_id,seed=seed,
        ddl_sha256=CREATE_SHA,pg_image=native.IMAGE_ID,binary=native.BINARY_SHA,
        schema=schema,rows=rows,manifest=native.manifest_for(schema,rows)))


def frozen(files,run_id,seed):
    data,digest=files.load("frozen.json")
    schema=expected_schema()
    rows=native.corpus(seed)
    want=dict(version=VERSION,run=run_id,seed=seed,
             ddl_sha256=CREATE_SHA,pg_image=native.IMAGE_ID,binary=native.BINARY_SHA,
             schema=schema,rows=rows,manifest=native.manifest_for(schema,rows))
    # Stronger than a self-reported checksum: re-derive the exact expected generated corpus.
    need(pack(data)==pack(want),"sealed source does not match the pinned frozen fixture")
    return data,digest


def cursor(state,sealed,done,index,term,phase="ready"):
    need(phase in ("ready","ddl-inflight","row-inflight"),"invalid cursor phase")
    key=state["rows"][done][0] if phase=="row-inflight" else None
    return dict(version=VERSION,run=state["run"],seal=sealed,phase=phase,next_key=key,
                acknowledged=done,index=index,term=term,
                prefix=native.manifest_for(state["schema"],state["rows"][:done]))


def load_cursor(files,state,sealed):
    cp,_=files.load("checkpoint.json")
    d,i,t=(cp.get(field) for field in ("acknowledged","index","term"))
    need(type(d) is int and 0<=d<=len(state["rows"]) and
         type(i) is int and d+1<=i<(1<<64) and type(t) is int and 1<=t<(1<<64),
         "checkpoint counters invalid")
    phase=cp.get("phase")
    need(phase!="row-inflight" or d<len(state["rows"]),"invalid in-flight cursor")
    need(phase!="ddl-inflight" or d==0,"invalid DDL cursor")
    expected=cursor(state,sealed,d,i,t,phase)
    need(pack(cp)==pack(expected),"checkpoint does not match its sealed source and prefix")
    need(phase=="ready","uncertain previous write; refuse resume or retry")
    return cp


def require_target(send,index,term,expected):
    status=send(dict(type="status"))
    s=status.get("result",{})
    need(status.get("ok") is True and s.get("id")==1 and s.get("role")=="leader" and
         s.get("term")==term and s.get("applied_index")==s.get("commit_index")==index,
         "unexpected target role, term or read index")
    want=[dict(name=native.TABLE,columns=CATALOG_COLUMNS,rows=len(expected))]
    need(pack(s.get("catalog"))==pack(want),"destination catalog differs from the declared one-table prefix")
    reply=send(dict(type="query",sql=native.READ,params=[]))
    need(reply.get("ok") is True and reply.get("read_path")=="quorum" and
         type(reply.get("index")) is int and reply["index"]==index,
         "destination read was not authoritative at inspected catalog index")
    result=reply.get("result",{})
    need(result.get("columns")==native.COLS,"destination projection differs")
    rows=result.get("rows")
    need(type(rows) is list,"destination rows invalid")
    have=native.typed_rows(rows,postgres=False) if rows else []
    need(have==expected,"destination key/value prefix differs")
    return have


def begin(files,send,state,sealed,index,term):
    s=send(dict(type="status"))["result"]
    need(s.get("catalog")==[] and s.get("applied_index")==index and s.get("term")==term,
         "expected a newly elected empty destination")
    files.save("checkpoint.json",cursor(state,sealed,0,index,term,"ddl-inflight"))
    index=native.mutation(send,index,native.CREATE,[],0)
    require_target(send,index,term,[])
    cp=cursor(state,sealed,0,index,term)
    files.save("checkpoint.json",cp)
    return cp


def resumed(files,send,run_id,seed,index,term):
    state,sealed=frozen(files,run_id,seed)
    cp=load_cursor(files,state,sealed)
    done=cp["acknowledged"]
    require_target(send,index,term,state["rows"][:done])
    need(index==cp["index"]+1 and term==cp["term"]+1,
         "unexpected entries/terms since checkpoint; refuse resume")
    current=cursor(state,sealed,done,index,term)
    files.save("checkpoint.json",current)
    return state,sealed,current


def advance(files,send,state,sealed,cp,end):
    need(cp["phase"]=="ready" and cp["acknowledged"]<=end<=len(state["rows"]),
         "invalid requested next segment")
    for n in range(cp["acknowledged"],end):
        i,t=cp["index"],cp["term"]
        files.save("checkpoint.json",cursor(state,sealed,n,i,t,"row-inflight"))
        # Exactly one native call. Uncertainty leaves the in-flight marker durable.
        i=native.mutation(send,i,native.INSERT,state["rows"][n],1)
        cp=cursor(state,sealed,n+1,i,t)
        files.save("checkpoint.json",cp)
    return cp


def plan(files,t,run_id,seed,index,term):
    state,sealed=frozen(files,run_id,seed)
    cp=begin(files,t.request,state,sealed,index,term)
    cp=advance(files,t.request,state,sealed,cp,STOP_AFTER)
    old_index=cp["index"]
    require_target(t.request,old_index,term,state["rows"][:STOP_AFTER])
    t.stop()
    # Discard all in-memory progress. Re-read frozen source and durable cursor only.
    del state,sealed,cp
    index,term=t.start()
    state,sealed,cp=resumed(files,t.request,run_id,seed,index,term)
    restart_at=cp["acknowledged"]
    need(restart_at==STOP_AFTER,"did not resume at the expected durable cut")
    end=advance(files,t.request,state,sealed,cp,len(state["rows"]))
    live=require_target(t.request,end["index"],term,state["rows"])
    t.stop()
    final_index,final_term=t.start()
    state,_,final=resumed(files,t.request,run_id,seed,final_index,final_term)
    cold=require_target(t.request,final_index,final_term,state["rows"])
    need(native.manifest_for(state["schema"],live)==state["manifest"]==
         native.manifest_for(state["schema"],cold),"final manifest mismatch")
    return dict(checkpoint_rows=restart_at,checkpoint_index=old_index,reopen_index=index,
                reopen_term=term,suffix_insertions=len(cold)-restart_at,
                final_rows=len(cold),final_cold_index=final["index"],final_cold_term=final["term"],
                ordered_unique_keys=len({k for k,_ in cold}),digest=state["manifest"]["rows_sha256"])


def deny(call, message):
    try:
        call()
    except Refused as e:
        need(message in str(e),"unexpected refusal")
        return
    raise RuntimeError("negative control proceeded unexpectedly")


def lost_ack(files,t,run_id,seed,index,term):
    state,sealed=frozen(files,run_id,seed)
    cp=advance(files,t.request,state,sealed,begin(files,t.request,state,sealed,index,term),9)
    delivered=[]
    def drop_at_importer(req):
        r=t.request(req)
        delivered.append(r["index"])
        raise OSError("test returns no ACK to importer after observing native commit")
    try:
        advance(files,drop_at_importer,state,sealed,cp,10)
    except native.Uncertain:
        pass
    else:
        raise RuntimeError("lost reply was not treated as uncertain")
    need(delivered==[cp["index"]+1],"expected exactly one real write response in fault adapter")
    t.stop()
    i,tm=t.start()
    requests=[]
    def observed(req):
        requests.append(req["type"])
        return t.request(req)
    deny(lambda:resumed(files,observed,run_id,seed,i,tm),"uncertain previous write")
    need(not requests,"resume contacted target despite durable in-flight marker")
    actual=require_target(t.request,i,tm,state["rows"][:10])
    return dict(checkpoint_rows=9,actual_native_rows=len(actual),single_native_commit=True,
                ack_suppressed_at_importer_boundary=True,cold_index=i,phase="row-inflight",
                resume_requests=0,resend_attempts=0)


def divergence(files,t,run_id,seed,index,term,mode):
    state,sealed=frozen(files,run_id,seed)
    cp=advance(files,t.request,state,sealed,begin(files,t.request,state,sealed,index,term),4)
    if mode=="data":
        native.mutation(t.request,cp["index"],
                        "UPDATE convergence_rows SET label=? WHERE id=?",
                        ["deliberate synthetic divergence",state["rows"][0][0]],1)
        reason="destination key/value prefix differs"
    elif mode=="schema":
        native.mutation(t.request,cp["index"],"CREATE TABLE extraneous (id BIGINT PRIMARY KEY)",[],0)
        reason="destination catalog differs"
    else:
        raise RuntimeError("unknown divergence mode")
    t.stop()
    i,tm=t.start()
    requests=[]
    def observed(req):
        requests.append(req["type"])
        return t.request(req)
    deny(lambda:resumed(files,observed,run_id,seed,i,tm),reason)
    need(requests==(["status","query"] if mode=="data" else ["status"]),
         "divergence reached target mutation")
    return dict(rejected=True,native_readonly_requests=requests,destination_mutations_after_reopen=0)


def scenario(parent,kind,binary,seed,schema,rows):
    root=parent/kind
    root.mkdir(mode=0o700)
    run_id=uuid.uuid4().hex
    with PrivateFiles(root) as files:
        seal=freeze(files,run_id,seed,schema,rows)
        t=native.Native(binary,root)
        try:
            i,tm=t.start()
            if kind=="planned": result=plan(files,t,run_id,seed,i,tm)
            elif kind=="lost_ack": result=lost_ack(files,t,run_id,seed,i,tm)
            else: result=divergence(files,t,run_id,seed,i,tm,kind)
        finally:
            t.stop(require_live=False)
    return dict(result,source_seal_sha256=seal)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--binary",required=True,type=Path)
    p.add_argument("--docker",default="docker")
    p.add_argument("--seed",type=int,default=native.SEED)
    args=p.parse_args()
    need(sys.platform=="linux" and Path("/proc/net/tcp").is_file() and 0<=args.seed<2**64,
         "requires WSL/Linux and unsigned 64-bit seed")
    b=args.binary.resolve(strict=True)
    need(b.is_file() and os.access(b,os.X_OK) and native.digest_file(b)==native.BINARY_SHA,
         "candidate does not match pin")
    need(not any(os.environ.get(k) for k in ("DOCKER_HOST","DOCKER_CONTEXT","DOCKER_TLS_VERIFY","DOCKER_CERT_PATH")),
         "refusing inherited Docker endpoint overrides")
    d=args.docker
    host=run([d,"context","inspect","--format","{{.Endpoints.docker.Host}}"]).stdout.decode().strip()
    need(host.startswith("unix:///") or host.startswith("npipe:////./pipe/"),"requires local Docker endpoint")
    runid=uuid.uuid4().hex
    with native.pinned_source(d,"titan-cvg-"+runid[:14]+"-source",runid) as pg:
        version_num=require_pg16(d,pg)
        schema,rows=native.pg_fixture(d,pg,args.seed)
    # No PostgreSQL endpoint or live source remains during any destination writes.
    with tempfile.TemporaryDirectory(dir="/tmp",prefix="titan-resume-fixture-") as directory:
        root=Path(directory)
        out={kind:scenario(root,kind,b,args.seed,schema,rows)
             for kind in ("planned","lost_ack","data","schema")}
    print(json.dumps(dict(result="pass",scope="synthetic single-voter import resumption",
          seed=args.seed,source_server_version_num=version_num,pg_image_id=native.IMAGE_ID,
          titan_binary_sha256=native.BINARY_SHA,source_ddl_sha256=CREATE_SHA,
          cutover_authorized=False,production_data=False,scenarios=out),sort_keys=True))


if __name__=="__main__":
    main()
