#!/usr/bin/env python3
"""Compare a single fixed offline TITAN heartbeat with disposable PG16; no production DB."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import time
import uuid

IMAGE_ID = "sha256:75f5a96988cdf694a215073c3e9c001b706b371e2f94df3967f2efdec2787f6b"
LABEL = "io.titan.convergence.typed-known-heartbeat"
TAG = "00000000-0000-4000-8000-000000000022"
CORPUS = Path(__file__).with_name("heartbeat_cases.json")
TTL_US = 30_000_000
FIXED = ("UPDATE convergence_lease_jobs SET heartbeat_us=$1 WHERE id=$2 "
         "AND state='running' AND owner=$3 AND epoch=$4 AND fence=$5 "
         "AND heartbeat_us <= $1 AND heartbeat_us >= $6")
SCHEMA = """
CREATE TABLE convergence_lease_jobs (
 id BIGINT PRIMARY KEY,state TEXT NOT NULL,owner TEXT NOT NULL,
 epoch BIGINT NOT NULL,fence TEXT NOT NULL,heartbeat_us BIGINT NOT NULL,fixture_tag UUID NOT NULL
);
CREATE FUNCTION pg_temp.current_job(target bigint) RETURNS jsonb
LANGUAGE sql VOLATILE AS $fn$
 SELECT COALESCE(jsonb_agg(jsonb_build_array(id,state,owner,epoch,fence,heartbeat_us,fixture_tag) ORDER BY id),'[]')
 FROM convergence_lease_jobs WHERE id=target;
$fn$;
CREATE FUNCTION pg_temp.heartbeat_observation(
 label text, target bigint, expected_owner text,
 expected_epoch bigint, expected_fence text, at_us bigint, cutoff_us bigint
) RETURNS jsonb LANGUAGE plpgsql AS $fn$
DECLARE old_row jsonb;
DECLARE new_row jsonb;
DECLARE n integer;
DECLARE outcome text;
BEGIN
 old_row := pg_temp.current_job(target);
 UPDATE convergence_lease_jobs AS job
 SET heartbeat_us=at_us
 WHERE job.id=target AND job.state='running' AND job.owner=expected_owner
   AND job.epoch=expected_epoch AND job.fence=expected_fence
   AND job.heartbeat_us <= at_us AND job.heartbeat_us >= cutoff_us;
 GET DIAGNOSTICS n = ROW_COUNT;
 outcome := CASE WHEN n=1 THEN 'applied' WHEN n=0 THEN 'stale' ELSE 'unexpected' END;
 new_row := pg_temp.current_job(target);
 RETURN jsonb_build_object('label',label,'before',old_row,'after',new_row,
   'affected',n,'status',outcome,'as_of_us',at_us,'cutoff_us',cutoff_us,
   'mutation_dispatched',true,'diagnostic',NULL);
END;
$fn$;
"""
ROWS = """
SELECT jsonb_agg(jsonb_build_array(id,state,owner,epoch,fence,heartbeat_us,fixture_tag) ORDER BY id)::text
  FROM convergence_lease_jobs;
"""
CATALOG = """
SELECT jsonb_agg(jsonb_build_array(a.attname,
 CASE format_type(a.atttypid,a.atttypmod) WHEN 'bigint' THEN 'Integer'
   WHEN 'text' THEN 'Text' WHEN 'uuid' THEN 'Uuid' ELSE 'unexpected' END,
 NOT a.attnotnull,COALESCE((SELECT i.indisprimary
 FROM pg_index i WHERE i.indrelid=a.attrelid AND i.indisprimary
   AND i.indnkeyatts=1 AND i.indkey[0]=a.attnum),false))
 ORDER BY a.attnum)::text
 FROM pg_attribute a WHERE a.attrelid='public.convergence_lease_jobs'::regclass
   AND a.attnum>0 AND NOT a.attisdropped;
"""
ROW_LIMIT = 128
FIELDS = ("label", "before", "after", "affected", "status", "as_of_us", "cutoff_us", "mutation_dispatched")


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def digest(data):
    return hashlib.sha256(data).hexdigest()


def literal_text(value):
    # Both immutable generated fixtures and their output remain synthetic.
    require(type(value) is str and re.fullmatch(r"[a-z0-9_-]{1,60}", value), "unexpected fixture text")
    return "'" + value + "'"


def literal_i64(value):
    require(type(value) in (str,int) and re.fullmatch(r"0|-?[1-9][0-9]{0,18}",str(value)), "expected exact decimal")
    require(-(1<<63)<=int(value)<1<<63, "outside signed int64")
    return f"CAST('{value}' AS bigint)"


def reference_sql(corpus):
    require(corpus["schema_version"] == 1, "wrong fixture version")
    require(0 < len(corpus["attempts"]) <= ROW_LIMIT and 0 < len(corpus["rows"]) <= ROW_LIMIT, "fixture budget")
    values = []
    for row in corpus["rows"]:
        values.append("(" + ",".join((
            literal_i64(row["id"]),literal_text(row["state"]),literal_text(row["owner"]),
            literal_i64(row["epoch"]),literal_text(row["fence"]),literal_i64(row["heartbeat_us"]),f"UUID '{TAG}'",
        )) + ")")
    calls = []
    for case in corpus["attempts"]:
        args = (
            literal_text(case["label"]),literal_i64(case["id"]),literal_text(case["owner"]),
            literal_i64(case["epoch"]),literal_text(case["fence"]),literal_i64(case["as_of_us"]),
        )
        cutoff=int(case["as_of_us"])-TTL_US
        if cutoff < -(1<<63):
            # Synthetic bound validation refused a mutation, not PG SQL execution.
            j=f"pg_temp.current_job({args[1]})"
            calls.append(f"SELECT jsonb_build_object('label',{args[0]},'before',{j},'after',{j},"
                         f"'affected',NULL,'status','arithmetic_refused','as_of_us',{args[5]},"
                         "'cutoff_us',NULL,'mutation_dispatched',false,'diagnostic','checked signed int64 cutoff underflow')::text;")
        else:
            calls.append("SELECT pg_temp.heartbeat_observation(" + ",".join((*args,literal_i64(cutoff))) + ")::text;")
    return (SCHEMA + "INSERT INTO convergence_lease_jobs VALUES\n" + ",\n".join(values) + ";\n"
            + ROWS + "\n" + "\n".join(calls) + "\n").encode()


def run_cmd(*args, data=None, timeout=60, check=True):
    return subprocess.run(args, input=data, capture_output=True, check=check, timeout=timeout)


def run_capture(evidence, name, *args, data=None):
    try:
        result = run_cmd(*args,data=data,check=False)
    except subprocess.TimeoutExpired as exc:
        # Unknown; do not retry an uncertain operation or replace its ID.
        (evidence/(name+".stdout")).write_bytes(exc.stdout or b"")
        (evidence/(name+".stderr")).write_bytes(exc.stderr or b"")
        raise RuntimeError("offline fixture timeout; no retry attempted") from exc
    (evidence/(name+".stdout")).write_bytes(result.stdout)
    if result.stderr:
        (evidence/(name+".stderr")).write_bytes(result.stderr)
    require(result.returncode == 0, name + " returned non-zero (no retry/fallback)")
    return result.stdout


def run(docker, binary, evidence):
    evidence.mkdir()
    contents=CORPUS.read_bytes()
    corpus=json.loads(contents)
    with binary.open("rb") as f:
        binary_sha=hashlib.file_digest(f,"sha256").hexdigest()
    native=json.loads(run_capture(evidence,"native",str(binary)))
    require(native["fixed_sql"]==FIXED and native["fixture_tag"]==TAG and native["corpus_sha256"]==digest(contents),"wrong native fixture")
    require(native["incompatible_inline"]["unchanged_rows"] is True and "exact decimal arithmetic requires exact operands" in native["incompatible_inline"]["diagnostic"],"old typed predicate was not actually rejected")
    require(native["native_store_closed_reopened"] is True and native["network_or_guarded_replay_tested"] is False,
            "wrong native scope")

    require(not any(os.environ.get(k) for k in ("DOCKER_HOST","DOCKER_CONTEXT","DOCKER_TLS_VERIFY","DOCKER_CERT_PATH")),
            "Docker endpoint override not accepted")
    endpoint=run_cmd(docker,"context","inspect","--format","{{.Endpoints.docker.Host}}").stdout.decode().strip()
    require(endpoint.startswith(("unix:///","npipe:////./pipe/")),"local Docker endpoint required")
    found=run_cmd(docker,"image","inspect","--format","{{.Id}}",IMAGE_ID).stdout.decode().strip()
    require(found==IMAGE_ID,"expected exact local PostgreSQL16 image ID")
    owner=uuid.uuid4().hex
    name="titan-heartbeat-lab-"+owner[:14]
    run_cmd(docker,"run","-d","--pull","never","--network","none","--name",name,
            "--label",LABEL+"="+owner,"--tmpfs","/var/lib/postgresql/data:rw,mode=700",
            "--tmpfs","/var/run/postgresql:rw","-e","POSTGRES_HOST_AUTH_METHOD=trust",
            "-e","POSTGRES_INITDB_ARGS=--locale=C --encoding=UTF8",IMAGE_ID,
            "postgres","-c","listen_addresses=")
    try:
        inspection=json.loads(run_cmd(docker,"inspect",name).stdout)[0]
        host=inspection["HostConfig"]
        require(inspection["Image"]==IMAGE_ID and host["NetworkMode"]=="none"
                and not host["Binds"] and not host["PortBindings"] and not host["PublishAllPorts"]
                and inspection["Config"]["Labels"][LABEL]==owner,"failed disposable PG isolation/pin")
        for _ in range(50):
            ready=run_cmd(docker,"exec",name,"sh","-c",'test "$(cat /proc/1/comm)" = postgres && pg_isready -q -U postgres',check=False)
            if ready.returncode==0: break
            time.sleep(.25)
        else:
            raise RuntimeError("disposable PostgreSQL did not reach readiness")
        cli=[docker,"exec","-i",name,"psql","-X","-qAt","-v","ON_ERROR_STOP=1",
             "-v","VERBOSITY=verbose","-U","postgres","-d","postgres"]
        version=run_cmd(*cli,data=b"SHOW server_version_num;").stdout.decode().strip()
        require(re.fullmatch(r"16[0-9]{4}",version),"expected authentic PostgreSQL 16 major")
        setup=reference_sql(corpus)
        marker1, marker2 = "written-by:"+"pid", "read-by:"+"pid"
        setup=b"SELECT 'written-by:' || pg_backend_pid();\n"+setup
        verify=("BEGIN READ ONLY; SELECT 'read-by:' || pg_backend_pid();\n"+ROWS+CATALOG+"COMMIT;\n").encode()
        (evidence/"pg-control.sql").write_bytes(setup)
        (evidence/"pg-recheck.sql").write_bytes(verify)
        r=run_capture(evidence,"pg-control",*cli,data=setup).decode().splitlines()
        s=run_capture(evidence,"pg-recheck",*cli,data=verify).decode().splitlines()
        require(len(r)==len(corpus["attempts"])+2 and len(s)==3,"wrong PostgreSQL proof shape")
        require(r[0].startswith(marker1[:-3]) and s[0].startswith(marker2[:-3])
                and int(r[0].split(":")[1])!=int(s[0].split(":")[1]),"PG recheck must use a separate backend")
        require(json.loads(r[1])==native["initial_rows"],"initial rows not equivalent")
        require(json.loads(s[1])==native["final_rows"],"independent final rows not equivalent")
        require(json.loads(s[2])==native["schema"],"relational type mismatch")

        pcases=list(map(json.loads,r[2:]))
        require(len(native["cases"])==len(pcases)==len(corpus["attempts"]),"incomplete observations")
        for spec,n,p in zip(corpus["attempts"],native["cases"],pcases):
            require(all(n[k]==p[k] for k in FIELDS), "cross-engine mismatch: "+spec["label"])
            require(n["status"]==spec["expected"],"declared outcome was not observed: "+spec["label"])
            diagnostic=(n["diagnostic"],p["diagnostic"])
            if spec["expected"]=="arithmetic_refused":
                require(diagnostic==("checked signed int64 cutoff underflow",)*2 and not n["mutation_dispatched"] and not p["mutation_dispatched"],"underflow was not stopped at preflight")
            else:
                require(diagnostic==(None,None),"unexpected engine diagnostic")
        canon={"schema":native["schema"],"initial":native["initial_rows"],"final":native["final_rows"],
               "cases":[{k:p[k] for k in FIELDS} for p in pcases]}
    finally:
        tag=run_cmd(docker,"inspect","--format","{{index .Config.Labels "+json.dumps(LABEL)+"}}",name)
        require(tag.stdout.decode().strip()==owner,"refusing to remove unrelated container")
        run_cmd(docker,"rm","-f","-v",name)
    return {
        "scope":"synthetic fixed known-ID heartbeat, offline typed TITAN Engine vs disposable PostgreSQL16 BIGINT microseconds + inert UUID marker",
        "fixture_tag":TAG,"old_inline_sql_native_rejected_without_row_change":True,"cutoff_underflow_preflight_not_dispatched":True,
        "postgres_server_version_num":int(version),"postgres_image_id":IMAGE_ID,
        "native_example_sha256":binary_sha,"generated_corpus_sha256":digest(contents),
        "native_store_closed_reopened":True,"separate_pg_status_session":True,
        "matched_case_count":len(pcases),"ttl_microseconds":TTL_US,
        "canonical_results_sha256":digest(json.dumps(canon,sort_keys=True,separators=(",",":")).encode()),
        "native_or_pg_guarded_replay_tested":False,"network_titan_tested":False,
        "candidate_not_bastion_policy_parity":True,"cutover_authorized":False,
        "raw_files_sha256":{f.name:digest(f.read_bytes()) for f in sorted(evidence.iterdir()) if f.is_file()},
    }


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--docker",default="docker",help="local Docker Desktop/Engine program")
    p.add_argument("--native-bin",required=True,type=Path,help="compiled fixed no-argument offline TITAN example")
    p.add_argument("--evidence-dir",required=True,type=Path,help="new private evidence directory")
    args=p.parse_args()
    output=run(args.docker,args.native_bin.resolve(strict=True),args.evidence_dir)
    (args.evidence_dir/"report.json").write_text(json.dumps(output,indent=2,sort_keys=True)+"\n",encoding="utf-8")
    print(json.dumps(output,sort_keys=True))
