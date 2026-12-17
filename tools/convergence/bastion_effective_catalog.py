#!/usr/bin/env python3
"""Replay 24 audited Bastion blobs into a disposable empty PostgreSQL container only."""
import argparse
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import uuid

import import_fixture as fixture
from snapshot_pg_fixture import psql,require_pg16,run

SOURCE="ec7adcd94da4a53701648194eb509c8c3ae91f49"
TREE="43c5ac59db370707f75213770b012ef2cd7a9791"
MIGRATIONS="packages/database/src/migrations"
RUNNER="packages/database/src/migrate.ts"
HERE=Path(__file__).resolve().parent
LOCK=HERE/"bastion_effective_catalog.lock.json"
QUERY=HERE/"bastion_effective_catalog.sql"
NAME=re.compile(r"([0-9]{4})_[a-z0-9_]+\.sql",re.ASCII)
CTYPE=re.compile(r"[a-z][a-z0-9_]{0,62}",re.ASCII)
DIGEST=re.compile(r"[a-f0-9]{64}",re.ASCII)
EXPECTED_DML={
    "0007_platform_administration.sql":["update_users"],
    "0008_licensing_enforcement_default_on.sql":["update_projects"],
    "0012_remove_implicit_platform_admins.sql":["update_users"],
    "0013_idempotent_artifacts.sql":["delete_build_artifacts"],
}
LEDGER="""CREATE TABLE IF NOT EXISTS public.schema_migrations (
    name TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT now());
"""
DRIFT_CONTROL="cv_catalog_rollback_probe"
SERVER=160015


class Refused(RuntimeError):
    def __init__(self,reason,**details):
        super().__init__(reason)
        self.reason=reason
        self.details=details


def must(ok,reason,**details):
    if not ok:
        raise Refused(reason,**details)


def data_sha(data):
    return hashlib.sha256(data).hexdigest()


def canonical(o):
    return json.dumps(o,ensure_ascii=True,sort_keys=True,allow_nan=False,
                      separators=(",",":")).encode("ascii")


def json_unique(items):
    o={}
    for k,v in items:
        must(k not in o,"duplicate object key")
        o[k]=v
    return o


def decode(raw):
    return json.loads(raw,object_pairs_hook=json_unique)


def statements(sql):
    """Bounded recognizer for this reviewed set, not a generic SQL sandbox."""
    out=[]; buf=[]; i=0
    while i<len(sql):
        if sql.startswith("--",i):
            i=sql.find("\n",i+2)
            if i<0: break
            buf.append(" ")
        elif sql.startswith("/*",i):
            depth=1;i+=2
            while depth and i<len(sql):
                if sql.startswith("/*",i): depth+=1;i+=2
                elif sql.startswith("*/",i): depth-=1;i+=2
                else: i+=1
            must(depth==0,"unterminated SQL comment")
            buf.append(" ")
        elif sql[i] in "'\"":
            quote=sql[i];i+=1
            while i<len(sql):
                must(sql[i]!="\\","unsupported escape in pinned source")
                if sql[i]==quote:
                    i+=1
                    if i>=len(sql) or sql[i]!=quote: break
                i+=1
            else:
                raise Refused("unterminated SQL quote")
            buf.append(" @quoted@ ")
        elif sql[i]=="$":
            dollar=re.match(r"\$(?:[a-zA-Z_][a-zA-Z0-9_]*)?\$",sql[i:i+80],re.ASCII)
            must(dollar is not None,"unsupported dollar token in pinned source")
            tag=dollar.group()
            e=sql.find(tag,i+len(tag))
            must(e>=0,"unterminated SQL body")
            i=e+len(tag)
            buf.append(" @body@ ")
        elif sql[i]==";":
            stmt=" ".join("".join(buf).lower().split())
            must(stmt,"empty SQL statement in pinned source")
            out.append(stmt);buf=[];i+=1
        else:
            must(sql[i] not in ("\\","\x00"),"unsupported meta command or NUL in pinned source")
            buf.append(sql[i]);i+=1
    must(not "".join(buf).strip(),"unfinished SQL statement")
    return out


def classify(stmt):
    for pattern,label in [
        (r"create extension if not exists (pgcrypto|citext)$","extension"),
        (r"create table (if not exists )?[a-z][a-z0-9_]*\s*\(","table"),
        (r"alter table [a-z][a-z0-9_]*\s+(add|drop constraint|alter column)\b","alter"),
        (r"create (unique )?index (if not exists )?[a-z][a-z0-9_]*\s+on\b","index"),
        (r"create or replace function deny_mutation\(\) returns trigger as @body@ language plpgsql$","append_only_function"),
        (r"create trigger audit_no_(update|delete) before (update|delete) on audit_logs for each row execute function deny_mutation\(\)$","append_only_trigger"),
        (r"update users set\b","update_users"),
        (r"update projects set\b","update_projects"),
        (r"delete from build_artifacts older using build_artifacts newer where\b","delete_build_artifacts"),
    ]:
        if re.match(pattern,stmt,re.ASCII):
            return label
    raise Refused("unrecognized SQL statement kind in pinned input")


def audit_blob(name,oid,blob,entry):
    must(len(blob)<=131072 and data_sha(blob)==entry["sha256"] and oid==entry["git_blob"],
         "audited source blob changed",migration=name)
    kinds=[classify(s) for s in statements(blob.decode("utf-8","strict"))]
    must(kinds==entry["statement_order"],"unexpected pinned statement order",migration=name)
    dml=[k for k in kinds if k.startswith(("update_","delete_"))]
    must(dml==EXPECTED_DML.get(name,[]),"unexpected data-transition statement",migration=name)
    return kinds


def git(repo,*args):
    # This fixture reads exact local objects only. Incomplete/promisor
    # clones must fail; neither lazy hydration nor any transport is allowed.
    must(args and args[0] in {"rev-parse","show","ls-tree","cat-file"},
         "unsupported Git command in local-only rehearsal")
    env={k:v for k,v in os.environ.items() if not k.startswith("GIT_")}
    env.update(GIT_NO_REPLACE_OBJECTS="1",GIT_NO_LAZY_FETCH="1",
               GIT_ALLOW_PROTOCOL="",GIT_TERMINAL_PROMPT="0")
    try:
        result=subprocess.run(["git","--no-optional-locks","-C",str(repo),*args],env=env,
                              stdin=subprocess.DEVNULL,stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE,timeout=10)
    except subprocess.TimeoutExpired as e:
        raise Refused("local Git object read timed out",git_step=args[0]) from e
    must(result.returncode==0,"pinned source object unavailable locally",git_step=args[0])
    return result.stdout


def preflight(repo):
    lock=decode(LOCK.read_bytes())
    must(set(lock)=={"version","commit","tree","runner_sha256","migrations"} and lock["version"]==1
         and lock["commit"]==SOURCE and lock["tree"]==TREE
         and git(repo,"rev-parse",f"{SOURCE}^{{tree}}").strip().decode()==TREE,
         "unexpected audit lock or source tree")
    must(data_sha(git(repo,"show",f"{SOURCE}:{RUNNER}"))==lock["runner_sha256"],
         "source migration ledger runner drift")
    entries=lock["migrations"]
    listing=git(repo,"ls-tree","-z",f"{SOURCE}:{MIGRATIONS}")
    roster={}
    for item in listing.split(b"\0"):
        if not item: continue
        meta,raw=item.split(b"\t",1)
        mode,kind,oid=meta.decode("ascii").split(" ")
        name=raw.decode("ascii")
        must(mode=="100644" and kind=="blob" and name not in roster and NAME.fullmatch(name),
             "unexpected source migration tree entry")
        roster[name]=oid
    names=sorted(roster)
    must(len(names)==24 and [int(NAME.fullmatch(n).group(1)) for n in names]==list(range(1,25))
         and names==[e["name"] for e in entries],"audited migration inventory incomplete or altered")
    ordered=[]
    for name,e in zip(names,entries):
        must(set(e)=={"name","sha256","git_blob","statement_order"},"unexpected audit lock entry")
        oid=roster[name]; blob=git(repo,"cat-file","blob",oid)
        audit_blob(name,oid,blob,e)
        ordered.append((name,blob))
    return lock,ordered


def pg(d,c,query,phase,*,migration=None,expect_failure=False):
    a=psql(d,c)
    a[a.index("-qAt")]="-At"  # command tags provide actual UPDATE/DELETE counts on the empty fixture
    a.extend(["-v","VERBOSITY=sqlstate"])
    cp=run(a,query,ok=False)
    if expect_failure:
        must(cp.returncode!=0,"rollback control did not fail",phase=phase)
    elif cp.returncode!=0:
        codes=re.findall(rb"ERROR:\s*([0-9A-Z]{5})(?:\s|$)",cp.stderr)
        raise Refused("SQL rehearsal stopped",phase=phase,migration=migration,
                      exit_code=cp.returncode,sqlstates=sorted({x.decode() for x in codes}))
    return cp


def lookup(d,c,sql):
    # SELECT and transaction control only. Keep psql command tags out of the result stream.
    return run(psql(d,c),sql.encode("utf-8")).stdout.decode("utf-8").split("\n")


def ledger(d,c):
    return [s for s in lookup(d,c,"SELECT name FROM public.schema_migrations ORDER BY name COLLATE \"C\";") if s]


def apply(d,c,ordered,progress,started):
    names=[name for name,_ in ordered]
    pg(d,c,LEDGER.encode(),"ledger-initialize")
    before=ledger(d,c)
    must(before==names[:len(before)],"migration ledger is not the exact ordered prefix")
    for pos,(name,blob) in enumerate(ordered,1):
        if name in before: continue
        must(NAME.fullmatch(name),"invalid migration name")
        # No formatting of migration contents. This restricted ASCII filename
        # has no quoting characters and is the sole interpolated ledger value.
        query=(b"BEGIN;\nSET LOCAL search_path TO public;\n"
               b"SET LOCAL standard_conforming_strings=on;\n"+blob+
               f"\nINSERT INTO public.schema_migrations(name) VALUES ('{name}');\nCOMMIT;\n".encode("ascii"))
        started.append(name)
        try:
            cp=pg(d,c,query,"apply-migration",migration=name)
        except Refused as e:
            e.details["prior_applied"]=names[:pos-1]
            e.details["failed_file_recorded"]=name in ledger(d,c)
            raise
        tags=cp.stdout.decode("utf-8").strip().splitlines()
        must(tags and tags[0]=="BEGIN" and tags[-2:]==["INSERT 0 1","COMMIT"],
             "missing exact migration commit and ledger tag",migration=name)
        got=ledger(d,c)
        must(got==names[:pos],"ledger diverged after successful migration",migration=name)
        updates=[t for t in tags if t.startswith(("UPDATE ","DELETE "))]
        expected=[k.split("_",1)[0].upper()+" 0" for k in EXPECTED_DML.get(name,[])]
        must(updates==expected,"application DML touched rows",migration=name)
        progress.append(dict(migration=name,ledger_count=len(got),empty_data_transition_tags=updates))
    return len(before)


def inspect_catalog(d,c):
    lines=[x for x in lookup(d,c,QUERY.read_text(encoding="utf-8")) if x]
    must(len(lines)==1,"catalog query returned unexpected shape")
    cat=decode(lines[0])
    must(cat["catalog_version"]==1 and cat["schema"]=="public" and
         cat["profile"]["server_version_num"]==SERVER and
         cat["profile"]["encoding"]=="UTF8" and cat["profile"]["datcollate"]=="C" and
         cat["profile"]["datctype"]=="C","server profile drift")
    must(cat["policies"]==0 and set(r["kind"] for r in cat["relations"])=={"S","i","r"}
         and not any(t["rls"] or t["force_rls"] or t["partition"] for t in cat["tables"]),
         "unsupported application catalog shape")
    must(all(r["persistence"]=="p" and not r["partition"] for r in cat["relations"]),
         "unexpected application relation persistence/partition")
    must(all(k["delete_action"]!="UNRECOGNIZED" and k["update_action"]!="UNRECOGNIZED"
             and k["match"]!="UNRECOGNIZED" for k in cat["constraints"]),"unknown FK profile")
    return cat


def check_empty(d,c,cat):
    tables=[t["name"] for t in cat["tables"] if t["name"]!="schema_migrations"]
    must(tables and len(set(tables))==len(tables) and all(CTYPE.fullmatch(t) for t in tables),
         "unrecognized application table inventory")
    clauses=" UNION ALL ".join(f"SELECT '{t}' AS nonempty WHERE EXISTS(SELECT 1 FROM public.{t})" for t in tables)
    ans=[x for x in lookup(d,c,"BEGIN READ ONLY; "+clauses+"; COMMIT;") if x]
    must(not ans,"unexpected application data in isolated fixture",nonempty_count=len(ans))
    return len(tables)


def rollback_control(d,c):
    sql=("BEGIN; CREATE TABLE public."+DRIFT_CONTROL+"(id integer); "
         "INSERT INTO public.schema_migrations(name) VALUES ('"+DRIFT_CONTROL+"'); "
         "SELECT 1/0; COMMIT;").encode("ascii")
    cp=pg(d,c,sql,"rollback-control",expect_failure=True)
    must(re.search(rb"ERROR:\s*22012(?:\s|$)",cp.stderr) is not None,"unexpected rollback control SQLSTATE")
    rows=[r for r in lookup(d,c,f"""SELECT CASE WHEN to_regclass('public.{DRIFT_CONTROL}') IS NULL
      AND NOT EXISTS(SELECT 1 FROM public.schema_migrations WHERE name='{DRIFT_CONTROL}')
      THEN 'rolled_back' ELSE 'residual' END;""") if r]
    must(rows==["rolled_back"],"rollback control changed schema or ledger")
    return "22012"


def overview(cat):
    fks=[f for f in cat["constraints"] if f["type"]=="f"]
    return dict(tables_including_ledger=len(cat["tables"]),
      columns_including_ledger=sum(len(t["columns"]) for t in cat["tables"]),
      column_types=dict(sorted(Counter(a["type"] for t in cat["tables"] for a in t["columns"]).items())),
      default_categories=dict(sorted(Counter(a["default_category"] for t in cat["tables"]
                                             for a in t["columns"]).items())),
      constraints=dict(sorted(Counter(k["type"] for k in cat["constraints"]).items())),
      fk_delete=dict(sorted(Counter(k["delete_action"] for k in fks).items())),
      fk_update=dict(sorted(Counter(k["update_action"] for k in fks).items())),
      composite_fk=sum(len(k["columns"])>1 for k in fks),
      composite_pk=sum(k["type"]=="p" and len(k["columns"])>1 for k in cat["constraints"]),
      indexes=len(cat["indexes"]),partial_indexes=sum(i["partial"] for i in cat["indexes"]),
      unique_indexes=sum(i["unique"] for i in cat["indexes"]),
      sequences=len(cat["sequences"]),functions=len(cat["functions"]),triggers=len(cat["triggers"]),
      internal_table_triggers=cat["internal_table_triggers"],dependency_edges=len(cat["dependencies"]))


def do_rehearsal(d,lock,ordered):
    must(not any(os.environ.get(k) for k in ("DOCKER_HOST","DOCKER_CONTEXT","DOCKER_TLS_VERIFY","DOCKER_CERT_PATH")),
         "refusing inherited Docker endpoint overrides")
    host=run([d,"context","inspect","--format","{{.Endpoints.docker.Host}}"]).stdout.decode().strip()
    must(host.startswith("unix:///") or host.startswith("npipe:////./pipe/"),"requires local Docker endpoint")
    runid=uuid.uuid4().hex; progress=[]; started=[]
    with fixture.pinned_source(d,"titan-cvg-"+runid[:14]+"-catalog",runid) as c:
        must(int(require_pg16(d,c))==SERVER,"wrong pinned server version")
        must(apply(d,c,ordered,progress,started)==0 and len(started)==24,"not a fresh replay")
        cat=inspect_catalog(d,c)
        must(cat["migrations"]==[n for n,_ in ordered],"catalog ledger mismatch")
        empty=check_empty(d,c,cat)
        initial=canonical(cat)
        must(apply(d,c,ordered,progress,started)==24 and len(started)==24,
             "second runner pass issued migration bodies")
        must(canonical(inspect_catalog(d,c))==initial,"catalog drift after ledger skip")
        fails=rollback_control(d,c)
        must(canonical(inspect_catalog(d,c))==initial,"catalog drift after failure control")
    return dict(result="pass",commit=SOURCE,tree=TREE,
                images=dict(postgresql=fixture.IMAGE_ID),server_version_num=SERVER,
                audit_lock_sha256=data_sha(LOCK.read_bytes()),runner_sha256=lock["runner_sha256"],
                query_sha256=data_sha(QUERY.read_bytes()),catalog_sha256=data_sha(initial),
                catalog=cat,counts=overview(cat),application_tables_confirmed_empty=empty,
                migrations_committed=progress,second_runner_pass_skipped=24,
                failed_ddl_and_ledger_rollback_observed_sqlstate=fails,
                production_database_accessed=False,cutover_authorized=False)


def main():
    p=argparse.ArgumentParser(description=__doc__,allow_abbrev=False)
    p.add_argument("--bastion-source",type=Path,required=True,help="local public-source Git object repository")
    p.add_argument("--docker",default="docker",help="local Docker executable")
    p.add_argument("--catalog-output",type=Path,required=True,help="new private JSON evidence file, never overwrite")
    p.add_argument("--expect-catalog-sha256",help="require a prior qualified effective-catalog hash")
    args=p.parse_args()
    require_digest=args.expect_catalog_sha256
    if require_digest and not DIGEST.fullmatch(require_digest):
        p.error("expected a lowercase SHA-256")
    try:
        # Refuse unexpected blobs/runners before inspecting Docker or running PostgreSQL.
        lock,ordered=preflight(args.bastion_source.resolve(strict=True))
        result=do_rehearsal(args.docker,lock,ordered)
        summary={k:v for k,v in result.items() if k not in ("catalog","migrations_committed")}
        if require_digest and result["catalog_sha256"]!=require_digest:
            raise Refused("effective catalog digest diverged",expected=require_digest,
                          observed=result["catalog_sha256"])
        fd=os.open(args.catalog_output,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
        with os.fdopen(fd,"wb") as file:
            file.write(canonical(result)+b"\n")
        print(json.dumps(summary,sort_keys=True))
    except Refused as e:
        print(json.dumps(dict(result="blocked",reason=e.reason,**e.details),sort_keys=True))
        raise SystemExit(1)


if __name__=="__main__":
    main()
