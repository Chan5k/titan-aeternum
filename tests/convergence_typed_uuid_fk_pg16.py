#!/usr/bin/env python3
"""Independent PG16 local oracle for the fixed, offline TITAN UUID / exact decimal FK experiment."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import time
import uuid

IMAGE_ID = "sha256:75f5a96988cdf694a215073c3e9c001b706b371e2f94df3967f2efdec2787f6b"
LABEL = "io.titan.convergence.typed-fk-oracle"
SCHEMA = """
CREATE TABLE p (id UUID PRIMARY KEY, memo TEXT NOT NULL);
CREATE TABLE c (
 id UUID PRIMARY KEY,
 a UUID REFERENCES p(id) ON DELETE CASCADE,
 b UUID REFERENCES p(id) ON DELETE CASCADE,
 ordinary UUID REFERENCES p(id),
 credit NUMERIC(38,12),
 receipt UUID UNIQUE
);
CREATE TABLE g (id UUID PRIMARY KEY, child UUID,
 FOREIGN KEY (child) REFERENCES c(id) ON DELETE CASCADE);
CREATE TABLE keep (id BIGINT PRIMARY KEY, grand UUID REFERENCES g(id));
INSERT INTO p VALUES
('{0123-4567-89AB-CDEF-0123-4567-89AB-CDEF}','a'),
('81234567-89ab-cdef-0123-456789abcdef','b'),
('ffffffff-ffff-ffff-ffff-ffffffffffff','c');
INSERT INTO c VALUES
('00000000-0000-0000-0000-000000000001','01234567-89ab-cdef-0123-456789abcdef','01234567-89ab-cdef-0123-456789abcdef','01234567-89ab-cdef-0123-456789abcdef','9007199254740993.000000000001','01234567-89ab-cdef-0123-456789abcdef'),
('00000000-0000-0000-0000-000000000002','81234567-89ab-cdef-0123-456789abcdef',NULL,'81234567-89ab-cdef-0123-456789abcdef','-9007199254740993.000000000003','81234567-89ab-cdef-0123-456789abcdef'),
('00000000-0000-0000-0000-000000000003',NULL,NULL,NULL,'99999999999999999999999999.999999999999',NULL),
('00000000-0000-0000-0000-000000000004','ffffffff-ffff-ffff-ffff-ffffffffffff','81234567-89ab-cdef-0123-456789abcdef',NULL,NULL,NULL);
INSERT INTO g SELECT id,id FROM c;
INSERT INTO keep VALUES (900,'00000000-0000-0000-0000-000000000001');
"""
STATE = """
SELECT jsonb_build_object(
 'parent',COALESCE((SELECT jsonb_agg(jsonb_build_array(id,memo) ORDER BY id) FROM p),'[]'::jsonb),
 'child', COALESCE((SELECT jsonb_agg(jsonb_build_array(id,a,b,ordinary,credit::text,receipt) ORDER BY id) FROM c),'[]'::jsonb),
 'grand', COALESCE((SELECT jsonb_agg(jsonb_build_array(id,child) ORDER BY id) FROM g),'[]'::jsonb),
 'keeper',COALESCE((SELECT jsonb_agg(jsonb_build_array(id,grand) ORDER BY id) FROM keep),'[]'::jsonb)
)::text;
"""
IDS = "SELECT jsonb_agg(jsonb_build_array(id,credit::text) ORDER BY id)::text FROM c;"
D2 = "WITH gone AS (DELETE FROM p WHERE id=UUID '81234567-89ab-cdef-0123-456789abcdef' RETURNING id) SELECT count(*) FROM gone;"
D12 = "WITH gone AS (DELETE FROM p WHERE id<=UUID '81234567-89ab-cdef-0123-456789abcdef' RETURNING id) SELECT count(*) FROM gone;"

def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def command(*args, data=None, check=True, timeout=60):
    return subprocess.run(args, input=data, capture_output=True, check=check, timeout=timeout)


def run(docker, oracle):
    require(not any(os.environ.get(k) for k in ("DOCKER_HOST","DOCKER_CONTEXT","DOCKER_TLS_VERIFY","DOCKER_CERT_PATH")),
            "Docker endpoint override is not part of this lab")
    endpoint = command(docker,"context","inspect","--format","{{.Endpoints.docker.Host}}").stdout.decode().strip()
    require(endpoint.startswith(("unix:///","npipe:////./pipe/")),"requires a local Docker endpoint")
    found = command(docker,"image","inspect","--format","{{.Id}}",IMAGE_ID).stdout.decode().strip()
    require(found == IMAGE_ID, "exact local PG16 image is required")
    # This binary exposes only one fixed, disposable no-argument scenario.
    actual = json.loads(command(str(oracle),timeout=120).stdout)
    with oracle.open("rb") as f:
        binary_sha = hashlib.file_digest(f,"sha256").hexdigest()
    owner = uuid.uuid4().hex
    name = "titan-typed-fk-lab-" + owner[:14]
    command(docker,"run","-d","--pull","never","--network","none","--name",name,
            "--label",LABEL+"="+owner,"--tmpfs","/var/lib/postgresql/data:rw,mode=700",
            "--tmpfs","/var/run/postgresql:rw","-e","POSTGRES_HOST_AUTH_METHOD=trust",
            "-e","POSTGRES_INITDB_ARGS=--locale=C --encoding=UTF8",IMAGE_ID,
            "postgres","-c","listen_addresses=")
    try:
        inspection=json.loads(command(docker,"inspect",name).stdout)[0]
        host=inspection["HostConfig"]
        require(inspection["Image"]==IMAGE_ID and host["NetworkMode"]=="none"
                and not host["Binds"] and not host["PortBindings"] and not host["PublishAllPorts"]
                and inspection["Config"]["Labels"][LABEL]==owner,
                "reference container isolation or pin did not match")
        for _ in range(50):
            ready=command(docker,"exec",name,"sh","-c",'test "$(cat /proc/1/comm)" = postgres && pg_isready -q -U postgres',check=False)
            if ready.returncode == 0:
                break
            time.sleep(.25)
        else:
            raise RuntimeError("fresh PG16 fixture was not ready")
        cli=[docker,"exec","-i",name,"psql","-X","-qAt","-v","ON_ERROR_STOP=1",
             "-v","VERBOSITY=verbose","-U","postgres","-d","postgres"]

        def query(text):
            return command(*cli,data=text.encode()).stdout.decode().splitlines()

        def rejection(text, sqlstate):
            res=command(*cli,data=text.encode(),check=False)
            require(res.returncode != 0 and (" "+sqlstate+":").encode() in res.stderr,
                    "PostgreSQL did not confirm the expected rejection class " + sqlstate)

        version=query("SHOW server_version_num;")
        require(len(version)==1 and version[0].isdigit() and int(version[0])//10_000==16,
                "actual PG16 server required")
        query(SCHEMA)
        expect={"before":json.loads(query(STATE)[0])}
        rejection("DELETE FROM p WHERE id=UUID '01234567-89ab-cdef-0123-456789abcdef';","23503")
        rejection("DELETE FROM p WHERE id='broken';","22P02")
        rejection("DELETE FROM p WHERE id=memo;","42883")
        rejection("DELETE FROM p WHERE id=1::numeric;","42883")
        expect["null_affected"]=int(query("WITH gone AS (DELETE FROM p WHERE id=NULL::uuid RETURNING id) SELECT count(*) FROM gone;")[0])
        expect["after_reject"]=json.loads(query(STATE)[0])
        require(expect["before"]==expect["after_reject"],"PG partial delete unexpectedly committed")

        r,a,b = query("BEGIN; SAVEPOINT s;"+D2+IDS+"ROLLBACK TO s;"+IDS+
                      "DELETE FROM p WHERE id=UUID '81234567-89ab-cdef-0123-456789abcdef'; ROLLBACK;")
        expect["rollback_affected"]=int(r)
        expect["inside"]=json.loads(a)
        expect["restored_in_session"]=json.loads(b)
        expect["after_rollback"]=json.loads(query(STATE)[0])

        query("DELETE FROM keep WHERE id=900;")
        expect["committed_affected"]=int(query("BEGIN; "+D12+" COMMIT;")[0])
        expect["after_commit"]=json.loads(query(STATE)[0])
        # Fresh psql connection reads the still-running oracle. Only TITAN
        # reopens storage in this fixed schedule; do not claim a PG restart.
        expect["after_reopen"]=json.loads(query(STATE)[0])
        query("""INSERT INTO c VALUES ('00000000-0000-0000-0000-000000000005','ffffffff-ffff-ffff-ffff-ffffffffffff',NULL,'ffffffff-ffff-ffff-ffff-ffffffffffff',
            '-9007199254740993.000000000003','{0123-4567-89AB-CDEF-0123-4567-89AB-CDEF}');""")
        rejection("UPDATE p SET id=UUID '81234567-89ab-cdef-0123-456789abcdef' WHERE id=UUID 'ffffffff-ffff-ffff-ffff-ffffffffffff';","23503")
        rejection("DROP TABLE p;","2BP01")
        expect["after_reuse"]=json.loads(query(STATE)[0])
        expect["index_reuse"]=json.loads(query("""SELECT jsonb_agg(jsonb_build_array(id,credit::text) ORDER BY id)::text
            FROM c WHERE receipt=UUID '01234567-89ab-cdef-0123-456789abcdef';""")[0])
        require(actual.keys()==expect.keys(),"unexpected native output contract")
        different=[key for key in sorted(expect) if actual[key]!=expect[key]]
        require(not different,"differential mismatch: "+", ".join(different))
        digest=hashlib.sha256(json.dumps(expect,sort_keys=True,separators=(",",":")).encode()).hexdigest()
    finally:
        label=command(docker,"inspect","--format","{{index .Config.Labels "+json.dumps(LABEL)+"}}",name)
        require(label.stdout.decode().strip()==owner,"refusing to remove unrelated container")
        command(docker,"rm","-f","-v",name)
    return {
        "scope":"synthetic PG16 / offline TITAN single-column UUID cascade with exact NUMERIC(38,12) child values",
        "server_version_num":int(version[0]),"image_id":IMAGE_ID,"oracle_binary_sha256":binary_sha,
        "matched_observations":sorted(expect),"canonical_observation_sha256":digest,
        "titan_cold_reopen_verified":True,"postgres_restarted":False,"destructive_user_data":False,
    }


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--docker",default="docker",help="local Docker Desktop or engine CLI")
    p.add_argument("--oracle-bin",required=True,type=Path,help="compiled convergence_typed_uuid_fk_oracle example")
    args=p.parse_args()
    print(json.dumps(run(args.docker,args.oracle_bin.resolve(strict=True)),sort_keys=True))
