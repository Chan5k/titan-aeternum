#!/usr/bin/env python3
"""Synthetic one-table PostgreSQL 16 → single-voter TITAN import. Never a migration tool."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import random
import re
import secrets
import socket
import subprocess
import sys
import tempfile
import time
import uuid

import schema_gate
from snapshot_integrity import digest_table
from snapshot_pg_fixture import cluster, psql, require_pg16, run


BINARY_SHA = "9745c604747e3bb91e1baadd085a3c1b5b6954a0eb911336da7950d54d01044d"
IMAGE_ID = "sha256:75f5a96988cdf694a215073c3e9c001b706b371e2f94df3967f2efdec2787f6b"
MIN, MAX = -(1 << 63), (1 << 63) - 1
TABLE = "convergence_rows"
COLS = ["id", "label"]
CREATE = "CREATE TABLE convergence_rows (id BIGINT PRIMARY KEY, label TEXT NOT NULL)"
READ = "SELECT id, label FROM convergence_rows ORDER BY id"
INSERT = "INSERT INTO convergence_rows (id,label) VALUES (?,?)"
LIMIT = 48
TEXT_BYTES = 2_048
SEED = 61729

CATALOG = """
WITH public_rel AS (
 SELECT c.* FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
 WHERE n.nspname='public'
), fields AS (
 SELECT a.attname AS name, format_type(a.atttypid,a.atttypmod) AS pg_type,
   NOT a.attnotnull AS nullable, pg_get_expr(d.adbin,d.adrelid) AS default,
   a.attnum, a.attcollation, a.attidentity, a.attgenerated
 FROM public_rel c JOIN pg_attribute a ON a.attrelid=c.oid
 LEFT JOIN pg_attrdef d ON d.adrelid=c.oid AND d.adnum=a.attnum
 WHERE c.relname='convergence_rows' AND a.attnum>0 AND NOT a.attisdropped
)
SELECT jsonb_build_object(
 'encoding',pg_encoding_to_char(encoding),'collation',datcollate,
 'relations', (SELECT jsonb_agg(jsonb_build_array(relname,relkind,relpersistence) ORDER BY relname) FROM public_rel),
 'columns', (SELECT jsonb_agg(jsonb_build_object('name',name,'pg_type',pg_type,
   'nullable',nullable,'default',fields.default) ORDER BY attnum) FROM fields),
 'columns_plain', (SELECT bool_and(attidentity='' AND attgenerated='' AND
   (attcollation=0 OR attcollation='pg_catalog."default"'::regcollation)) FROM fields),
 'constraints', (SELECT jsonb_agg(jsonb_build_array(k.contype, k.condeferrable, k.condeferred,
   k.convalidated, k.conkey::smallint[])) FROM pg_constraint k JOIN public_rel c
   ON c.oid=k.conrelid WHERE c.relname='convergence_rows'),
 'ordinary_table', (SELECT NOT (relhasrules OR relhastriggers OR relrowsecurity OR relforcerowsecurity
   OR relispartition) FROM public_rel WHERE relname='convergence_rows'),
 'plain_key_index', (SELECT i.indisprimary AND i.indisvalid AND i.indisready AND i.indisunique
   AND i.indimmediate AND i.indnatts=1 AND i.indnkeyatts=1 AND i.indpred IS NULL
   AND i.indexprs IS NULL AND i.indkey[0]=1 FROM pg_index i
   JOIN public_rel p ON p.oid=i.indexrelid WHERE p.relname='convergence_rows_pkey'),
 'inherits', (SELECT EXISTS(SELECT 1 FROM pg_inherits i JOIN public_rel p
   ON p.oid=i.inhrelid OR p.oid=i.inhparent WHERE p.relname='convergence_rows'))
 )::text FROM pg_database WHERE datname=current_database();
"""


class Blocked(RuntimeError):
    """Validation failed; no destination writes were attempted."""


class Uncertain(RuntimeError):
    """An acknowledged import cannot be proved; never retry the destination."""


def must(condition, message, error=RuntimeError):
    if not condition:
        raise error(message)


def digest_file(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def source_manifest(c):
    # This schema is the exact fixture allowlist, not a catalog migrator.
    must(c["relations"] == [[TABLE,"r","p"],[TABLE+"_pkey","i","p"]]
         and c["columns_plain"] is True and c["ordinary_table"] is True
         and c["plain_key_index"] is True and c["inherits"] is False
         and c["constraints"] == [["p",False,False,True,[1]]],
         "fixture contains unsupported relation/constraint properties", Blocked)
    table = {
        "schema":"public", "name":TABLE, "columns":c["columns"], "primary_key":["id"], "constraints":[]
    }
    manifest = {
        "version":1,"inventory_complete":True,"required_features":[],
        "source_profile":{"encoding":c["encoding"],"collation":c["collation"]},"tables":[table]
    }
    verdict = schema_gate.evaluate(manifest)
    must(verdict["verdict"]=="eligible-static-subset", "fixture failed common-subset schema gate", Blocked)
    must(c["columns"] == [{"name":"id","pg_type":"bigint","nullable":False,"default":None},
                           {"name":"label","pg_type":"text","nullable":False,"default":None}],
         "fixture is not exact BIGINT PRIMARY KEY / TEXT NOT NULL", Blocked)
    return manifest


def typed_rows(wire, *, postgres):
    must(type(wire) is list and 0 < len(wire) <= LIMIT, "invalid fixture row count", Blocked)
    out = []
    prev = MIN - 1
    for row in wire:
        must(type(row) is list and len(row)==2, "invalid row shape", Blocked)
        key, val = row
        if postgres:
            must(type(key) is str and len(key)<=20 and re.fullmatch(r"0|-?[1-9][0-9]*",key),
                 "source key is not exact signed decimal", Blocked)
            key = int(key)
        must(type(key) is int and MIN <= key <= MAX and key > prev,
             "row keys are lossy, duplicate or unordered", Blocked)
        must(type(val) is str and "\x00" not in val and len(val.encode("utf-8")) <= TEXT_BYTES,
             "text is null, lossy or over bound", Blocked)
        prev = key
        out.append([key,val])
    return out


def corpus(seed):
    rng = random.Random(seed)
    rows = [[MIN,""], [MAX,"leading and trailing  "], [-(1<<53)-1,"combining e\u0301"],
            [(1<<53)+1,"precomposed \u00e9"], [0,"'quoted'? -- not SQL"],
            [-1,"new\nline\r\ttab"], [1,"Greek: \u0394 and emoji: \U0001f7e6"],
            [3,"one\u2028two\u0085three"], [5,"a"*TEXT_BYTES]]
    keys = set(r[0] for r in rows)
    while len(rows) < LIMIT:
        k = rng.randint(-60000,60000)
        if k not in keys:
            keys.add(k)
            rows.append([k,f"fixture-{rng.getrandbits(64):016x}"])
    return sorted(rows, key=lambda x:x[0])


def pg_lines(d, c, statement):
    data = run(psql(d,c),statement.encode("utf-8")).stdout.decode("utf-8")
    return [line for line in data.split("\n") if line]


def read_pg(d,c):
    # Catalog AND typed extraction are from the same MVCC snapshot.
    data = pg_lines(d,c,"BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;\n"+CATALOG+
                    "\nSELECT jsonb_build_array(id::text,label)::text FROM convergence_rows ORDER BY id LIMIT 49;\nCOMMIT;")
    must(data, "empty source extraction", Blocked)
    manifest = source_manifest(json.loads(data[0]))
    rows = typed_rows([json.loads(r) for r in data[1:]], postgres=True)
    return manifest,rows


def pg_fixture(d, c, seed):
    data = corpus(seed)
    values = ",".join(f"({k},convert_from(decode('{v.encode('utf-8').hex()}','hex'),'UTF8'))" for k,v in data)
    pg_lines(d,c,"BEGIN;"+CREATE+";INSERT INTO convergence_rows VALUES "+values+";COMMIT;")
    # Negative gate control against genuine catalog drift in the same disposable source.
    pg_lines(d,c,"ALTER TABLE convergence_rows ALTER COLUMN label SET DEFAULT 'unsupported';")
    try:
        try:
            read_pg(d,c)
        except Blocked:
            pass
        else:
            raise RuntimeError("live catalog default drift passed gate")
    finally:
        pg_lines(d,c,"ALTER TABLE convergence_rows ALTER COLUMN label DROP DEFAULT;")
    manifest,actual = read_pg(d,c)
    must(actual==data,"real PostgreSQL fixture differs from generated reference",Blocked)
    return manifest,actual


class Native:
    """Linux-only proof against a private process, port, tokens and new storage path."""
    def __init__(self, binary, root):
        self.binary, self.root, self.p = binary, root, None
        self.data = root/"titan-data"
        must(not self.data.exists(),"refusing a reused data path")
        with socket.socket() as s:
            s.bind(("127.0.0.1",0))
            self.port = s.getsockname()[1]
        self.env = {"LANG":"C.UTF-8"}
        self.token = secrets.token_hex(24)
        self.env.update(TITAN_TOKEN=self.token,TITAN_PEER_TOKEN=secrets.token_hex(24),
                        TITAN_INCREMENTAL_SQL="1")

    def owns_listener(self):
        if not self.p or self.p.poll() is not None:
            return False
        proc = Path("/proc")/str(self.p.pid)
        mine = set()
        try:
            for fd in (proc/"fd").iterdir():
                try: target = os.readlink(fd)
                except FileNotFoundError: continue
                match = re.fullmatch(r"socket:\[([0-9]+)\]",target)
                if match: mine.add(match[1])
            addr = f"0100007F:{self.port:04X}"
            for line in (proc/"net"/"tcp").read_text().splitlines()[1:]:
                cells = line.split()
                if len(cells)>9 and cells[1]==addr and cells[3]=="0A" and cells[9] in mine:
                    return True
        except (FileNotFoundError,ProcessLookupError):
            return False
        return False

    def request(self, req):
        must(self.owns_listener(),"refused unknown listener")
        with socket.create_connection(("127.0.0.1",self.port),timeout=7) as s, s.makefile("rb") as file:
            body = json.dumps({"token":self.token,**req}, ensure_ascii=False,allow_nan=False)
            s.sendall((body+"\n").encode("utf-8"))
            line = file.readline(512*1024)
        must(line.endswith(b"\n"),"no complete native response")
        reply = json.loads(line.decode("utf-8"))
        must(reply.get("ok") is True,"native request rejected")
        return reply

    def start(self):
        must(self.p is None,"double start")
        with (self.root/"native.log").open("ab") as log:
            self.p = subprocess.Popen([str(self.binary),"--id","1","--peers",f"1=127.0.0.1:{self.port}",
                                       "--data",str(self.data)],env=self.env,stdin=subprocess.DEVNULL,
                                       stdout=log,stderr=log)
        limit = time.monotonic()+15
        while self.p.poll() is None and time.monotonic()<limit:
            if self.owns_listener():
                s = self.request({"type":"status"})["result"]
                if (s["id"]==1 and s["role"]=="leader" and s["log"] and s["applied_index"]>0
                    and s["log"][-1]["term"]==s["term"] and
                    s["applied_index"]==s["commit_index"]==s["last_log_index"]):
                    return s["applied_index"],s["term"]
            time.sleep(.025)
        raise RuntimeError("isolated native voter did not elect")

    def stop(self, *, require_live=True):
        if self.p is not None:
            p, self.p = self.p, None
            if p.poll() is None:
                p.kill()
                must(p.wait(timeout=10)==-9,"unexpected termination status")
            elif require_live:
                raise RuntimeError("isolated voter exited unexpectedly")


def mutation(send, previous, sql, params, affected):
    try:
        r = send({"type":"sql","sql":sql,"params":params})
        must(r.get("ok") is True and type(r["index"]) is int and r["index"]==previous+1
             and type(r["result"]["affected"]) is int and r["result"]["affected"]==affected,
             "invalid mutation acknowledgement")
        return r["index"]
    except Exception as exc:
        # Even a transport failure can mean a committed write and lost reply.
        raise Uncertain("mutation did not have an exact acknowledgement; do not retry or resume") from exc


def verify(send, expected, required_index):
    r = send({"type":"query","sql":READ,"params":[]})
    must(r.get("ok") is True and r.get("read_path")=="quorum" and type(r.get("index")) is int
         and r["index"]==required_index,
         "not an authoritative read at the required index")
    must(r["result"]["columns"]==COLS,"unexpected readback column names")
    got = typed_rows(r["result"]["rows"],postgres=False)
    must(got==expected,"typed readback differs")
    return r["index"],got


def manifest_for(schema, rows):
    return digest_table(schema,schema["tables"][0],([str(k),v] for k,v in rows))


def pinned_source(docker,name,runid):
    # Check and execute the same immutable object. A local tag can be retargeted.
    imageid=run([docker,"image","inspect","--format","{{.Id}}",IMAGE_ID]).stdout.decode().strip()
    must(imageid == IMAGE_ID, "local PG16 image does not match the recorded pin")
    return cluster(docker,name,runid,image=IMAGE_ID)


def cli():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--binary",required=True,type=Path,help="pinned WSL/Linux TITAN binary")
    p.add_argument("--docker",default="docker",help="local Docker executable")
    p.add_argument("--seed",default=SEED,type=int)
    args = p.parse_args()
    must(sys.platform=="linux" and Path("/proc/net/tcp").is_file(),"Linux / WSL only")
    must(0 <= args.seed < 2**64,"invalid fixture seed")
    b = args.binary.resolve(strict=True)
    must(b.is_file() and os.access(b,os.X_OK) and digest_file(b)==BINARY_SHA,
         "candidate does not match pin; refusing to run")
    d = args.docker
    must(not any(os.environ.get(k) for k in ("DOCKER_HOST","DOCKER_CONTEXT","DOCKER_TLS_VERIFY","DOCKER_CERT_PATH")),
         "refusing inherited Docker endpoint overrides")
    docker_host = run([d,"context","inspect","--format","{{.Endpoints.docker.Host}}"]).stdout.decode().strip()
    must(docker_host.startswith("unix:///") or docker_host.startswith("npipe:////./pipe/"),
         "requires a local Docker socket; refusing remote endpoint")
    runid = uuid.uuid4().hex
    with tempfile.TemporaryDirectory(prefix="convergence-import-") as td, \
            pinned_source(d,"titan-cvg-"+runid[:14]+"-source",runid) as pg:
        version_num = require_pg16(d,pg)
        version = pg_lines(d,pg,"SHOW server_version;")[0]
        schema, rows = pg_fixture(d,pg,args.seed)  # all read-only destination gates end here
        src = manifest_for(schema,rows)
        t = Native(b,Path(td))
        try:
            boot,term = t.start()
            index = mutation(t.request,boot,CREATE,[],0)
            for k,v in rows:
                index = mutation(t.request,index,INSERT,[k,v],1)
            live_idx,live = verify(t.request,rows,index)
            t.stop()  # SIGKILL the exact owned PID; no old process or memory survives.
            reopened,new_term = t.start()
            must(reopened>index and new_term>term,"cold reopen did not advance durable term/index")
            cold_idx,cold = verify(t.request,rows,reopened)
            out = {"result":"pass","scope":"isolated synthetic PostgreSQL→native TITAN common subset",
                   "postgres_version":version,"source_server_version_num":version_num,
                   "pg_image_id":IMAGE_ID,"titan_binary_sha256":BINARY_SHA,
                   "static_gate_baseline":schema_gate.BASELINE,"seed":args.seed,
                   "live_catalog_drift_rejected_before_destination_start":True,"data_rows":len(rows),
                   "native_rpc":"newline-delimited TCP JSON with typed bound parameters",
                   "voters":1,"incremental_sql_configured":True,
                   "live_quorum_index":live_idx,"cold_quorum_index":cold_idx,"cold_process_reopened":True,
                   "live_term":term,"cold_term":new_term,"rows_before":src,
                   "rows_live":manifest_for(schema,live),"rows_cold":manifest_for(schema,cold),
                   "retries":0,"resume_supported":False,"cutover_authorized":False}
            must(out["rows_before"]==out["rows_live"]==out["rows_cold"],"manifest disagreement")
        finally:
            t.stop(require_live=False)
    print(json.dumps(out,sort_keys=True,allow_nan=False))


if __name__=="__main__":
    cli()