#!/usr/bin/env python3
"""Native shadow/rejected-handoff rehearsal for one wholly synthetic worker queue."""
import argparse
from enum import Enum
import hashlib
import json
import os
from pathlib import Path
import re
import sys
import tempfile
import uuid

import import_fixture as native
import schema_gate
from snapshot_integrity import digest_table
from snapshot_pg_fixture import psql,require_pg16,run

SERVER=160015
TABLE="worker_jobs"
WORKER="synthetic_queue_writer"
COLS=["id","state","owner","epoch","fence"]
CREATE=("CREATE TABLE worker_jobs (id BIGINT PRIMARY KEY,state TEXT NOT NULL,"
        "owner TEXT,epoch BIGINT NOT NULL,fence TEXT)")
COLDEF=[
    dict(name="id",pg_type="bigint",nullable=False,default=None),
    dict(name="state",pg_type="text",nullable=False,default=None),
    dict(name="owner",pg_type="text",nullable=True,default=None),
    dict(name="epoch",pg_type="bigint",nullable=False,default=None),
    dict(name="fence",pg_type="text",nullable=True,default=None),
]
CATALOG_COLS=[
    dict(name=c["name"],kind="Integer" if c["pg_type"]=="bigint" else "Text",
         primary=(c["name"]=="id"),unique=(c["name"]=="id"),nullable=c["nullable"],
         reference=None,default=None) for c in COLDEF
]
NATIVE_READ="SELECT id,state,owner,epoch,fence FROM worker_jobs ORDER BY id"
NATIVE_INSERT="INSERT INTO worker_jobs (id,state,owner,epoch,fence) VALUES (?,?,?,?,?)"
PG_READ="""SELECT jsonb_agg(jsonb_build_array(id::text,state,owner,epoch::text,fence)
                 ORDER BY id)::text FROM public.worker_jobs;"""
ID=re.compile(r"0|-?[1-9][0-9]*",re.ASCII)
LABEL=re.compile(r"fixture-[a-z0-9-]{1,39}",re.ASCII)
SQLSTATE=re.compile(rb"ERROR:\s*([0-9A-Z]{5})(?:\s|$)")
I_MIN,I_MAX=-(1<<63),(1<<63)-1
SEED=[
    [13,"queued",None,0,None],
    [31,"running","fixture-old-worker",4,"fixture-old-lease"],
    [41,"queued",None,0,None],
    [42,"queued",None,0,None],
    [77,"failed",None,2,None],
    [9007199254740993,"succeeded",None,1,None],
]
PG_CATALOG="""
SELECT jsonb_build_object(
 'encoding',pg_encoding_to_char(encoding),'collation',datcollate,
 'objects',(SELECT jsonb_agg(jsonb_build_array(c.relname,c.relkind,c.relpersistence) ORDER BY c.relname)
     FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public'),
 'columns',(SELECT jsonb_agg(jsonb_build_object('name',a.attname,
     'pg_type',format_type(a.atttypid,a.atttypmod),'nullable',NOT a.attnotnull,
     'default',pg_get_expr(d.adbin,d.adrelid)) ORDER BY a.attnum)
   FROM pg_attribute a LEFT JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum
   WHERE a.attrelid='public.worker_jobs'::regclass AND a.attnum>0 AND NOT a.attisdropped),
 'plain_columns',(SELECT bool_and(a.attgenerated='' AND a.attidentity='' AND
      (a.attcollation=0 OR a.attcollation='pg_catalog."default"'::regcollation))
   FROM pg_attribute a WHERE a.attrelid='public.worker_jobs'::regclass AND a.attnum>0 AND NOT a.attisdropped),
 'constraints',(SELECT jsonb_agg(jsonb_build_array(contype,condeferrable,condeferred,convalidated,conkey::smallint[]))
      FROM pg_constraint WHERE conrelid='public.worker_jobs'::regclass),
 'pk',(SELECT indisprimary AND indisunique AND indisvalid AND indisready AND indimmediate AND
      indnatts=1 AND indnkeyatts=1 AND indkey[0]=1 AND indpred IS NULL AND indexprs IS NULL
      FROM pg_index WHERE indexrelid='public.worker_jobs_pkey'::regclass),
 'plain_table',(SELECT NOT(relhasrules OR relhastriggers OR relrowsecurity OR relforcerowsecurity OR relispartition)
   FROM pg_class WHERE oid='public.worker_jobs'::regclass),
 'inherits',(SELECT EXISTS(SELECT 1 FROM pg_inherits
      WHERE inhrelid='public.worker_jobs'::regclass OR inhparent='public.worker_jobs'::regclass))
)::text FROM pg_database WHERE datname=current_database();
"""


class Refusal(RuntimeError):
    pass


def need(ok,message):
    if not ok: raise Refusal(message)


def pack(value):
    return json.dumps(value,ensure_ascii=True,allow_nan=False,sort_keys=True,
                      separators=(",",":")).encode("ascii")


class Phase(Enum):
    SOURCE="pg-authority"
    FROZEN="pg-writer-role-paused"
    SHADOW="shadow-verified"
    TRIAL="isolated-trial"
    REJECTED="promotion-rejected"
    RESTORED="pg-writer-role-restored"


class Schedule:
    """The actual source and shadow are private; no phase enables a production route."""
    def __init__(self):
        self.events=[Phase.SOURCE.value]
        self.phase=Phase.SOURCE

    def go(self,next_phase):
        edges={Phase.SOURCE:Phase.FROZEN,Phase.FROZEN:Phase.SHADOW,Phase.SHADOW:Phase.TRIAL,
               Phase.TRIAL:Phase.REJECTED,Phase.REJECTED:Phase.RESTORED}
        need(edges.get(self.phase)==next_phase,"invalid rehearsal authority transition")
        self.phase=next_phase
        self.events.append(next_phase.value)


def exact_int(raw,pg):
    if pg:
        need(type(raw) is str and len(raw)<=20 and ID.fullmatch(raw),"integer not exact decimal text")
        raw=int(raw)
    need(type(raw) is int and I_MIN<=raw<=I_MAX,"integer out of int64 domain")
    return raw


def typed_rows(wire,*,pg):
    need(type(wire) is list and 0<len(wire)<=16,"unexpected fixture row bound")
    out=[]; prev=I_MIN-1
    for row in wire:
        need(type(row) is list and len(row)==5,"unexpected worker row shape")
        key,state,owner,epoch,fence=row
        key,epoch=exact_int(key,pg),exact_int(epoch,pg)
        need(key>prev and epoch>=0,"duplicate or unordered key, or negative epoch")
        need(state in ("queued","running","succeeded","failed"),"unqualified queue state")
        if state=="running":
            need(type(owner) is str and LABEL.fullmatch(owner) and type(fence) is str
                 and LABEL.fullmatch(fence) and epoch>0,"invalid synthetic ownership")
        else:
            need(owner is None and fence is None,"inactive synthetic row has an ownership token")
        prev=key
        out.append([key,state,owner,epoch,fence])
    return out


def column_schema(catalog):
    want=dict(encoding="UTF8",collation="C",objects=[[TABLE,"r","p"],[TABLE+"_pkey","i","p"]],
       columns=COLDEF,plain_columns=True,constraints=[["p",False,False,True,[1]]],
       pk=True,plain_table=True,inherits=False)
    need(pack(catalog)==pack(want),"source schema not exact one-table synthetic common subset")
    schema=dict(version=1,inventory_complete=True,required_features=[],
       source_profile=dict(encoding=catalog["encoding"],collation=catalog["collation"]),
       tables=[dict(schema="public",name=TABLE,columns=COLDEF,primary_key=["id"],constraints=[])])
    gate=schema_gate.evaluate(schema)
    need(gate["verdict"]=="eligible-static-subset","static common-subset gate blocked")
    return schema


def sig(schema,rows):
    return digest_table(schema,schema["tables"][0],([str(k),s,w,str(e),f] for k,s,w,e,f in rows))


def pg(d,c,query,*,worker=False,fail_code=None):
    cmd=psql(d,c)
    if worker:
        cmd[cmd.index("-U")+1]=WORKER
    cmd.extend(["-v","VERBOSITY=sqlstate"])
    proc=run(cmd,query.encode("utf-8"),ok=False)
    states=[x.decode() for x in SQLSTATE.findall(proc.stderr)]
    if fail_code:
        need(proc.returncode!=0 and states==[fail_code],"wrong expected source permission result")
    elif proc.returncode:
        raise Refusal("isolated PostgreSQL statement failed: "+(",".join(states) if states else "unavailable"))
    return [x for x in proc.stdout.decode("utf-8").split("\n") if x]


def literal(value):
    if value is None:return "NULL"
    if type(value) is int:return str(value)
    need(type(value) is str and re.fullmatch(r"[a-z0-9-]+",value,re.ASCII),"invalid generated fixture text")
    return "'"+value+"'"


def init_pg(d,c):
    data=",".join("("+",".join(literal(v) for v in row)+")" for row in SEED)
    pg(d,c, f"""BEGIN;
       {CREATE};
       INSERT INTO worker_jobs VALUES {data};
       CREATE ROLE {WORKER} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION;
       GRANT USAGE ON SCHEMA public TO {WORKER};
       GRANT SELECT,UPDATE ON public.worker_jobs TO {WORKER};
       COMMIT;""")


def writer_can_update(d,c):
    ans=pg(d,c,f"SELECT has_table_privilege('{WORKER}','public.worker_jobs','UPDATE')::text;")
    need(ans in (["true"],["false"]),"source writer privilege unreadable")
    return ans==["true"]


def read_source(d,c):
    answer=pg(d,c,"BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;\n"+PG_CATALOG+PG_READ+"\nCOMMIT;")
    need(len(answer)==2,"source snapshot result framing drift")
    schema=column_schema(json.loads(answer[0]))
    rows=typed_rows(json.loads(answer[1]),pg=True)
    return schema,rows


def target_status(native_request,index,count):
    s=native_request(dict(type="status"))
    want=[dict(name=TABLE,columns=CATALOG_COLS,rows=count)]
    need(s.get("ok") is True and s["result"].get("id")==1 and s["result"].get("role")=="leader" and
         s["result"].get("applied_index")==s["result"].get("commit_index")==index and
         pack(s["result"].get("catalog"))==pack(want),"native catalog/index mismatch")


def read_target(native_request,index,expected):
    target_status(native_request,index,len(expected))
    reply=native_request(dict(type="query",sql=NATIVE_READ,params=[]))
    need(reply.get("ok") is True and reply.get("read_path")=="quorum" and
         type(reply.get("index")) is int and reply["index"]==index and
         reply["result"].get("columns")==COLS,"not an exact native quorum read")
    actual=typed_rows(reply["result"]["rows"],pg=False)
    need(actual==expected,"native queue rows differ")
    return actual


def shadow(t,rows):
    index,term=t.start()
    need(t.request(dict(type="status"))["result"].get("catalog")==[],
         "target was not an empty fresh synthetic instance")
    index=native.mutation(t.request,index,CREATE,[],0)
    for row in rows:
        index=native.mutation(t.request,index,NATIVE_INSERT,row,1)
    return index,term,read_target(t.request,index,rows)


def trial_ops():
    claim=("UPDATE worker_jobs SET state=?,owner=?,epoch=?,fence=? "
           "WHERE id=? AND state=? AND epoch=? AND owner IS NULL AND fence IS NULL")
    replace=("UPDATE worker_jobs SET owner=?,epoch=?,fence=? "
             "WHERE id=? AND state=? AND owner=? AND epoch=? AND fence=?")
    complete=("UPDATE worker_jobs SET state=?,owner=NULL,fence=NULL "
              "WHERE id=? AND state=? AND owner=? AND epoch=? AND fence=?")
    return [
        ("claim-queued-41",claim,["running","fixture-trial-a",1,"fixture-trial-lease-a",
                                  41,"queued",0],1),
        ("replace-known-31-holder-no-ttl",replace,["fixture-trial-b",5,"fixture-trial-lease-b",
                                                  31,"running","fixture-old-worker",4,"fixture-old-lease"],1),
        ("reject-old-31-holder",complete,["succeeded",31,"running","fixture-old-worker",4,
                                         "fixture-old-lease"],0),
        ("complete-replacement-31",complete,["succeeded",31,"running","fixture-trial-b",5,
                                            "fixture-trial-lease-b"],1),
        ("complete-trial-41",complete,["succeeded",41,"running","fixture-trial-a",1,
                                      "fixture-trial-lease-a"],1),
    ]


def after_trial(source):
    changed={31:[31,"succeeded",None,5,None],41:[41,"succeeded",None,1,None]}
    return [changed.get(row[0], row) for row in source]


def promotion_decision(sealed_source,pg_observed,trial_observed):
    need(pg_observed==sealed_source,"authoritative PostgreSQL drift; do not restore writer automatically")
    why=["cutover-unavailable-in-this-fixture","real-operational-capabilities-unqualified"]
    if trial_observed!=sealed_source:
        why.append("target-differs-from-frozen-authoritative-snapshot")
    # No command-line approval switch and no outgoing production route.
    return dict(promote=False,reasons=why)


def restore_test_source(d,c,schema,source):
    c1,r1=read_source(d,c)
    need(c1==schema and r1==source and not writer_can_update(d,c),"source drift before local regrant")
    pg(d,c,f"GRANT UPDATE ON public.worker_jobs TO {WORKER};")
    need(writer_can_update(d,c),"source writer role was not restored")
    probe=pg(d,c,"""BEGIN; UPDATE public.worker_jobs
        SET epoch=epoch+1 WHERE id=13 AND state='queued' AND epoch=0 RETURNING epoch::text;
        ROLLBACK;""",worker=True)
    need(probe==["1"],"permitted source edit did not succeed inside rollback transaction")
    c2,r2=read_source(d,c)
    need(c2==schema and r2==source,"provisional source rollback changed sealed rows")
    return r2


def run_rehearsal(d,c,binary,path):
    seq=Schedule()
    source_version=require_pg16(d,c)
    need(source_version==SERVER,"wrong source version pin")
    init_pg(d,c)
    need(writer_can_update(d,c) and pg(d,c,"SELECT current_user;",worker=True)==[WORKER],
         "synthetic source role identity or privilege unavailable")
    schema,baseline=read_source(d,c)
    need(baseline==SEED,"not the empty-generated source dataset")
    sealed=sig(schema,baseline)
    pg(d,c,f"REVOKE UPDATE ON public.worker_jobs FROM {WORKER};")
    need(not writer_can_update(d,c),"synthetic writer privilege was not removed")
    pg(d,c,"UPDATE public.worker_jobs SET epoch=epoch+1 WHERE id=13;",
       worker=True,fail_code="42501")
    frozen_schema,frozen_rows=read_source(d,c)
    need(frozen_schema==schema and frozen_rows==baseline,
         "source changed before the controlled writer pause took effect")
    frozen=sig(frozen_schema,frozen_rows)
    need(frozen==sealed,"paused authoritative source digest differs")
    seq.go(Phase.FROZEN)

    t=native.Native(binary,path)
    try:
        index,term,actual=shadow(t,baseline)
        need(sig(schema,actual)==sealed,"exact shadow digest mismatch")
        shadow_index=index
        seq.go(Phase.SHADOW)
        seq.go(Phase.TRIAL)
        operations=[]
        for label,sql,params,rowcount in trial_ops():
            index=native.mutation(t.request,index,sql,params,rowcount)
            operations.append(dict(operation=label,affected=rowcount,applied_index=index))
        expected=after_trial(baseline)
        result=read_target(t.request,index,expected)
        need(result!=baseline,"trial did not change target projection")
        trial=sig(schema,result)
        t.stop()
        reopened,cold_term=t.start()
        need(reopened>index and cold_term>term,"target trial did not cold-reopen")
        exact_cold=read_target(t.request,reopened,expected)
        need(sig(schema,exact_cold)==trial,"trial digest changed across target reopen")
        s,source_check=read_source(d,c)
        need(s==schema and not writer_can_update(d,c),"source schema/authority changed during trial")
        decision=promotion_decision(sealed,sig(s,source_check),trial)
        need(decision["promote"] is False and "target-differs-from-frozen-authoritative-snapshot" in decision["reasons"],
             "promotion should be refused")
        seq.go(Phase.REJECTED)
    finally:
        t.stop(require_live=False)

    after=restore_test_source(d,c,schema,baseline)
    seq.go(Phase.RESTORED)
    final=sig(schema,after)
    need(final==sealed,"source recovery digest disagrees")
    return dict(result="pass",scope="synthetic serial handoff rejection; not production cutover",
      postgres_version_num=source_version,pg_image_id=native.IMAGE_ID,titan_binary_sha256=native.BINARY_SHA,
      static_gate_baseline=schema_gate.BASELINE,ddl_sha256=hashlib.sha256(CREATE.encode()).hexdigest(),
      route_enabled=False,cutover_authorized=False,production_data=False,authority="postgresql-throughout",
      phases=seq.events,rows=len(after),source_before=sealed,source_frozen=frozen,native_shadow=sig(schema,actual),
      native_shadow_index=shadow_index,native_trial=trial,native_trial_cold_term=cold_term,
      native_trial_cold_index=reopened,trial_operations=operations,promotion=decision,
      source_after=final,paused_writer_sqlstate="42501",source_writer_restore_probe="provisional edit rolled back",
      target_trial_replies_acknowledged=True,target_application_acknowledgements=0,
      discarded_only_disposable_trial=True,no_post_cutover_rollback_claim=True)


def main():
    parser=argparse.ArgumentParser(description=__doc__,allow_abbrev=False)
    parser.add_argument("--binary",required=True,type=Path)
    parser.add_argument("--docker",default="docker")
    args=parser.parse_args()
    need(sys.platform=="linux" and Path("/proc/net/tcp").is_file(),"WSL/Linux only")
    binary=args.binary.resolve(strict=True)
    need(binary.is_file() and os.access(binary,os.X_OK) and native.digest_file(binary)==native.BINARY_SHA,
         "wrong exact native binary")
    d=args.docker
    need(not any(os.environ.get(k) for k in ("DOCKER_HOST","DOCKER_CONTEXT","DOCKER_TLS_VERIFY","DOCKER_CERT_PATH")),
         "refusing inherited Docker endpoint overrides")
    host=run([d,"context","inspect","--format","{{.Endpoints.docker.Host}}"]).stdout.decode().strip()
    need(host.startswith("unix:///") or host.startswith("npipe:////./pipe/"),"requires local Docker endpoint")
    runid=uuid.uuid4().hex
    with tempfile.TemporaryDirectory(dir="/tmp",prefix="titan-queue-shadow-") as root, \
            native.pinned_source(d,"titan-cvg-"+runid[:14]+"-queue",runid) as c:
        summary=run_rehearsal(d,c,binary,Path(root))
    print(json.dumps(summary,sort_keys=True,allow_nan=False))


if __name__=="__main__":
    main()
