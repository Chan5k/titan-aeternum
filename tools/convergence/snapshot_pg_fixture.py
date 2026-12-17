"""Rehearse pg_dump/restore on two privately created PG16 containers, never an existing DB."""
import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
import uuid
from contextlib import contextmanager
from snapshot_integrity import digest_table, reconcile


IMAGE="postgres:16-alpine"
SQL=r"""
CREATE EXTENSION citext;
CREATE TABLE tenant(id uuid PRIMARY KEY,email citext UNIQUE NOT NULL);
CREATE TABLE item(
 tenant_id uuid NOT NULL REFERENCES tenant(id), item_id bigint NOT NULL, label text,
 amount numeric NOT NULL, at timestamptz NOT NULL, local_at timestamp without time zone NOT NULL,
 extra jsonb NOT NULL, tags text[] NOT NULL, payload bytea NOT NULL, day date NOT NULL,
 enabled boolean NOT NULL, PRIMARY KEY (tenant_id,item_id));
CREATE SEQUENCE receipt_seq AS bigint START 9007199254740993;
SELECT nextval('receipt_seq');
INSERT INTO tenant VALUES ('00000000-0000-4000-8000-000000000001','MiXeD@fixture.invalid');
INSERT INTO item VALUES
('00000000-0000-4000-8000-000000000001', 9007199254740993,NULL,
 9007199254740993.000000000000000001,'2024-01-02T03:04:05.123456+02:00',
 '2024-01-02T03:04:05.123456','{"n":9007199254740993,"flag":false}',
 '[0:2]={NULL,"",x}','\x0000ff','2024-01-02',false),
('00000000-0000-4000-8000-000000000001', 3,'',-0.5000,'2024-03-01 00:00:00+00',
 '2024-03-01 00:00:00','null','{}','\x','2024-03-01',true);
"""

CATALOG="""
SELECT jsonb_build_object('name',c.relname,'schema',n.nspname,
 'columns',(SELECT jsonb_agg(jsonb_build_object('name',a.attname,'pg_type',format_type(a.atttypid,a.atttypmod),
    'nullable',NOT a.attnotnull,'default',pg_get_expr(d.adbin,d.adrelid)) ORDER BY a.attnum)
   FROM pg_attribute a LEFT JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum
   WHERE a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped),
 'primary_key',(SELECT jsonb_agg(a.attname ORDER BY k.ord) FROM pg_constraint p
   CROSS JOIN LATERAL unnest(p.conkey) WITH ORDINALITY AS k(num,ord)
   JOIN pg_attribute a ON a.attrelid=p.conrelid AND a.attnum=k.num
   WHERE p.conrelid=c.oid AND p.contype='p'),
 'constraints',(SELECT jsonb_agg(jsonb_build_object('name',t.conname,'definition',pg_get_constraintdef(t.oid,false),
   'validated',t.convalidated,'deferrable',t.condeferrable) ORDER BY t.conname) FROM pg_constraint t WHERE t.conrelid=c.oid)
 )::text FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
 WHERE n.nspname='public' AND c.relkind='r' ORDER BY c.relname;
"""
ROWS={
"tenant":"SELECT jsonb_build_array(id::text,email::text)::text FROM tenant",
"item":"""SELECT jsonb_build_array(tenant_id::text,item_id::text,label,amount::text,
 to_char(at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),
 to_char(local_at,'YYYY-MM-DD"T"HH24:MI:SS.US'),extra::text,jsonb_build_object(
 'dims',CASE WHEN cardinality(tags)=0 THEN '[]'::jsonb ELSE jsonb_build_array(jsonb_build_array(array_lower(tags,1),array_upper(tags,1))) END,
 'elements',coalesce((SELECT jsonb_agg(v ORDER BY o) FROM unnest(tags) WITH ORDINALITY AS z(v,o)),'[]'::jsonb)),
 encode(payload,'hex'),day::text,enabled)::text FROM item"""
}

def demand(v,m):
    if not v: raise RuntimeError(m)

def run(args,data=None,timeout=60,ok=True):
    cp=subprocess.run(args,input=data,stdout=subprocess.PIPE,stderr=subprocess.PIPE,timeout=timeout,check=False)
    if ok and cp.returncode:
        # This file only accepts commands targeting its own generated DBs.
        raise RuntimeError(f"{args[1]} exited {cp.returncode}: {cp.stderr.decode('utf-8','replace')[-600:]}")
    return cp

def psql(docker,c):
    return [docker,"exec","-i",c,"psql","-X","-qAt","-v","ON_ERROR_STOP=1","-U","postgres","-d","postgres"]

@contextmanager
def cluster(docker,name,runid,*,image=IMAGE):
    # No host mounts, no published ports, no external listener. Only OS-managed tmpfs data.
    run([docker,"run","-d","--pull","never","--network","none","--name",name,
         "--label","io.titan.convergence.fixture="+runid,"--tmpfs","/var/lib/postgresql/data:rw,mode=700",
         "--tmpfs","/var/run/postgresql:rw","-e","POSTGRES_HOST_AUTH_METHOD=trust",
         "-e","POSTGRES_INITDB_ARGS=--locale=C --encoding=UTF8",image,
         "postgres","-c","listen_addresses="])
    try:
        # Startup initdb runs a temporary PID as well. Wait for postgres PID 1 (not init shell).
        for _ in range(50):
            s=run([docker,"exec",name,"sh","-c",'test "$(cat /proc/1/comm)" = postgres && pg_isready -q -U postgres'],ok=False)
            if s.returncode==0:break
            time.sleep(.4)
        else: raise RuntimeError("fresh PG fixture did not finish initialization")
        yield name
    finally:
        got=run([docker,"inspect","--format",'{{index .Config.Labels "io.titan.convergence.fixture"}}',name],ok=False)
        if got.returncode==0 and got.stdout.decode().strip()==runid:
            run([docker,"rm","-f","-v",name])
        else:raise RuntimeError("refused to remove unverified container")

def sql(d,c,q,snap=None):
    if snap:
        demand(re.fullmatch(r"[a-fA-F0-9-]+",snap),"invalid ephemeral snapshot")
        q="BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SET TRANSACTION SNAPSHOT '"+snap+"'; "+q.rstrip().rstrip(";")+"; COMMIT;"
    cp=run(psql(d,c),q.encode())
    return cp.stdout.decode("utf-8").splitlines()

def require_pg16(d,c):
    """Check the connected server's own version before seeding or restoring."""
    version=sql(d,c,"SHOW server_version_num;")
    demand(len(version)==1 and re.fullmatch(r"[1-9][0-9]{5}",version[0])
           and int(version[0])//10_000==16,
           "synthetic snapshot requires an actual PostgreSQL 16 server")
    return int(version[0])


def gather(d,c,snap=None):
    catalog=[json.loads(x) for x in sql(d,c,CATALOG,snap)]
    demand({x["name"] for x in catalog}==set(ROWS),"unexpected rehearsal tables")
    profile=json.loads(sql(d,c,"SELECT jsonb_build_object('encoding',pg_encoding_to_char(encoding),'collation',datcollate)::text FROM pg_database WHERE datname=current_database();",snap)[0])
    # Deliberately separate synthetic snapshot integrity profile, NOT schema_gate's compatibility pass.
    schema={"version":1,"inventory_complete":True,"source_profile":profile,"tables":catalog,
            "required_features":["synthetic_fixture_catalog_only"]}
    manifests=[digest_table(schema,t,(json.loads(x) for x in sql(d,c,ROWS[t["name"]],snap))) for t in catalog]
    # Check engine-enforced constraints separately from row hashes: source and restored FK links,
    # citext equality, numeric aggregate and retained sequence definition/state. No writes in export transaction.
    invariants=sql(d,c,"""SELECT jsonb_build_array(
       (SELECT count(*) FROM item i LEFT JOIN tenant t ON i.tenant_id=t.id WHERE t.id IS NULL),
       (SELECT count(*) FROM tenant WHERE email='mixed@fixture.invalid'),
       (SELECT sum(amount)::text FROM item),
       (SELECT jsonb_build_array(last_value::text,is_called) FROM receipt_seq),
       (SELECT jsonb_build_array(seqstart::text,seqincrement::text,seqmin::text,seqmax::text,seqcache::text,seqcycle)
        FROM pg_sequence WHERE seqrelid='public.receipt_seq'::regclass))::text;""",snap)
    return manifests,json.loads(invariants[0])

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--docker",default=shutil.which("docker") or shutil.which("docker.exe") or "docker")
    args=parser.parse_args();d=args.docker
    imageid=run([d,"image","inspect","--format","{{.Id}}",IMAGE]).stdout.decode().strip()
    runid=uuid.uuid4().hex; prefix="titan-cvg-"+runid[:14]
    with cluster(d,prefix+"-source",runid) as source, cluster(d,prefix+"-restore",runid) as target:
        source_version=require_pg16(d,source)
        target_version=require_pg16(d,target)
        sql(d,source,SQL)
        # Keep the exporting transaction open throughout pg_dump and canonical scanning. All sequence writers
        # are fenced by construction in this fixture: concurrent UPDATE below never calls/sets the sequence.
        p=subprocess.Popen(psql(d,source),stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE)
        try:
            p.stdin.write(b"BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;\nSELECT pg_export_snapshot();\n");p.stdin.flush()
            snap=p.stdout.readline().decode().strip()
            demand(re.fullmatch(r"[a-fA-F0-9-]+",snap),"could not export fresh snapshot")
            prior,checks=gather(d,source,snap)
            sql(d,source,"UPDATE item SET label='post_snapshot' WHERE item_id=3;")
            changed,_=gather(d,source)
            demand(prior!=changed,"concurrent-write negative control failed")
            blob=run([d,"exec",source,"pg_dump","-U","postgres","-Fc","--no-owner","--no-acl","--snapshot="+snap,"postgres"]).stdout
            demand(blob[:5]==b"PGDMP","missing pg_dump magic")
        finally:
            if p.poll() is None:
                p.stdin.write(b"ROLLBACK;\n\\q\n");p.stdin.close()
                p.wait(timeout=20)
        bad=run([d,"exec","-i",target,"pg_restore","-U","postgres","-d","postgres","--single-transaction","--exit-on-error","-Fc"],b"WRONG"+blob[5:],ok=False)
        demand(bad.returncode!=0,"invalid archive accepted")
        run([d,"exec","-i",target,"pg_restore","-U","postgres","-d","postgres","--single-transaction","--exit-on-error","--no-owner","--no-acl","-Fc"],blob)
        restored,restored_checks=gather(d,target)
        reconcile(prior,restored,[("public",n) for n in ROWS])
        demand(checks==restored_checks and checks[0:2]==[0,1] and checks[3]==["9007199254740993",True],"relational/sequence mismatch")
        bad_fk=run(psql(d,target),b"UPDATE item SET tenant_id='00000000-0000-4000-8000-000000000003' WHERE item_id=3;",ok=False)
        demand(bad_fk.returncode!=0 and "foreign key constraint" in bad_fk.stderr.decode().lower(),"foreign key not enforced")
        repro,_=gather(d,target);reconcile(prior,repro,[("public",n) for n in ROWS])
        print(json.dumps({"result":"pass","scope":"generated PostgreSQL 16 to independent PostgreSQL 16 instance, not TITAN",
             "server_version":sql(d,target,"SHOW server_version;")[0],"pg_image_id":imageid,
             "source_server_version_num":source_version,"target_server_version_num":target_version,
             "pg_dump_sha256":hashlib.sha256(blob).hexdigest(),"pg_dump_bytes":len(blob),
             "snapshot_fenced_concurrent_update":True,"invalid_archive_rejected":True,"foreign_key_orphan_rejected":True,
             "constraints_and_sequence_matched":True,"relation_manifests":prior},sort_keys=True))

if __name__=="__main__":main()
