#!/usr/bin/env python3
"""Real disposable PostgreSQL16 versus TITAN native CRUD compatibility; no user DSN."""
import argparse, csv, hashlib, io, json, os, re, secrets, shutil, socket, subprocess, sys, tempfile, time
from pathlib import Path
from datetime import datetime, timezone

IMAGE="sha256:75f5a96988cdf694a215073c3e9c001b706b371e2f94df3967f2efdec2787f6b"
BINARY="9745c604747e3bb91e1baadd085a3c1b5b6954a0eb911336da7950d54d01044d"
PIN="5b4bf4a1ef61514a93887a06670e369e253b8d22"
BIG=9007199254740993
SELECT="SELECT id,label FROM items ORDER BY id"
def need(cond,msg):
    if not cond: raise AssertionError(msg)
def now(): return datetime.now(timezone.utc).isoformat()
def sha(p):
    with open(p,"rb") as f: return hashlib.file_digest(f,"sha256").hexdigest()
def spin(pred,tag,n=40):
    until=time.monotonic()+n
    while time.monotonic()<until:
        try:
            if pred(): return
        except (ConnectionError,TimeoutError): pass
        time.sleep(.15)
    raise RuntimeError(tag+" readiness timeout")
class PG:
    def __init__(self,cli):
        self.cli=cli; self.id=None; self.tag=secrets.token_hex(16)
    def cmd(self,argv,stdin=None,check=True,timeout=45):
        p=subprocess.run([self.cli,*argv],input=stdin,encoding="utf-8",capture_output=True,timeout=timeout)
        if check: need(p.returncode==0,"docker command failed: "+p.stderr.strip())
        return p
    def create(self):
        image=self.cmd(["image","inspect",IMAGE,"--format","{{.Id}}"]).stdout.strip()
        need(image==IMAGE,"missing pinned image")
        self.id=self.cmd(["run","-d","--pull=never","--network","none","--label","convergence.qa="+self.tag,
            "--name","convergence-qa-"+self.tag,"-e","POSTGRES_HOST_AUTH_METHOD=trust",IMAGE]).stdout.strip()
        need(bool(re.fullmatch(r"[a-f0-9]{64}",self.id)),"unexpected container ID")
        self.own()
        self.ready()
    def own(self):
        data=json.loads(self.cmd(["inspect",self.id]).stdout)[0]
        need(data["Id"]==self.id and data["Config"]["Labels"].get("convergence.qa")==self.tag and
             data["Image"]==IMAGE and data["HostConfig"]["NetworkMode"]=="none" and not data["HostConfig"]["PortBindings"]
             and not data["HostConfig"]["Binds"],"refusing unowned/nonisolated container")
    def ready(self):
        # The entrypoint briefly runs a temporary postgres server, then execs the actual long-lived PID1.
        def predicate():
            probe=self.cmd(["exec",self.id,"sh","-c","test \"$(cat /proc/1/comm)\" = postgres && pg_isready -q -U postgres"],check=False)
            return probe.returncode==0
        spin(predicate,"PostgreSQL")
    def sql(self,sql,check=True):
        return self.cmd(["exec","-i",self.id,"psql","-X","-qAt","-U","postgres","-d","postgres",
            "-v","ON_ERROR_STOP=1","-v","VERBOSITY=verbose","-f","-"],sql.rstrip()+"\n",check)
    def restart(self):
        self.own(); self.cmd(["stop","-t","10",self.id]); self.cmd(["start",self.id]); self.ready()
    def clean(self):
        if self.id:
            self.own(); self.cmd(["rm","-f","-v",self.id]); self.id=None
class Native:
    def __init__(self,exe,tmp):
        self.exe=exe; self.tmp=tmp; self.log=(tmp/"native.log").open("ab"); self.proc=None
        self.t,self.peer=secrets.token_hex(32),secrets.token_hex(32)
        with socket.socket() as s:
            s.bind(("127.0.0.1",0)); self.port=s.getsockname()[1]
    def ask(self,obj):
        with socket.create_connection(("127.0.0.1",self.port),1.5) as s, s.makefile("rb") as r:
            s.settimeout(8); s.sendall((json.dumps({**obj,"token":self.t})+"\n").encode())
            line=r.readline(2**20)
        need(line.endswith(b"\n"),"no complete TITAN response"); return json.loads(line)
    def start(self):
        addr="127.0.0.1:"+str(self.port)
        self.proc=subprocess.Popen([str(self.exe),"--id","1","--peers","1="+addr,"--bind",addr,"--data",str(self.tmp/"voter")],
           env={"PATH":os.environ.get("PATH","/usr/bin:/bin"),"TITAN_TOKEN":self.t,"TITAN_PEER_TOKEN":self.peer,
                "TITAN_INCREMENTAL_SQL":"1"},stdin=subprocess.DEVNULL,stdout=self.log,stderr=self.log)
        def ready():
            need(self.proc.poll() is None,"new native process exited")
            r=self.ask({"type":"status"}); v=r.get("result") or {}
            return r.get("ok") and v.get("role")=="leader" and v.get("applied_index",0)>0 and v.get("applied_index")==v.get("commit_index")
        spin(ready,"TITAN")
    def stop(self):
        if self.proc is not None:
            if self.proc.poll() is None:
                self.proc.terminate()
                try: self.proc.wait(10)
                except subprocess.TimeoutExpired: self.proc.kill(); self.proc.wait(10)
            self.proc=None
    def sql(self,sql,params=(),tx=None):
        data={"type":"query" if sql.startswith("SELECT") and not tx else "sql","sql":sql,"params":params}
        if tx is not None: data["tx"]=tx
        return self.ask(data)
    def good(self,sql,params=(),tx=None):
        r=self.sql(sql,params,tx); need(r.get("ok") is True,"TITAN rejected statement: "+str((r.get("code"),r.get("error"))))
        return r["result"]
    def clean(self):
        try: self.stop()
        finally: self.log.close()
def ref_view(pg,query):
    sql="SELECT json_build_array(id,label) FROM ("+query+") AS observed ORDER BY id;"
    return [json.loads(v) for v in pg.sql(sql).stdout.splitlines()]
def run(args,report):
    exe=Path(args.titan).resolve(); need(sha(exe)==BINARY,"native binary not the pinned SHA256")
    cli=shutil.which(args.docker); need(cli is not None,"Docker CLI unavailable")
    report.update(titan_sha256=BINARY,pg_image=IMAGE,source_reference=PIN,route="TITAN native JSON vs PostgreSQL psql",
                  topology="single voter, two independent disposable data directories, no production data")
    pg=PG(cli)
    with tempfile.TemporaryDirectory(prefix="convergence-qa-") as tmp:
        titan=Native(exe,Path(tmp))
        try:
            pg.create(); version=pg.sql("SHOW server_version_num;").stdout.strip()
            need(version.isdigit() and int(version)//10000==16,"oracle is not PG16")
            report["pg_server_version_num"]=version; titan.start()
            def assert_case(name,a,b,expected):
                record={"case":name,"pg":a,"titan":b,"expected":expected}
                report["cases"].append(record)
                def same(u,v): return json.dumps(u,sort_keys=True,ensure_ascii=False)==json.dumps(v,sort_keys=True,ensure_ascii=False)
                need(same(a,b) and same(b,expected),"differential mismatch: "+name)
                record["outcome"]="pass"
            def dml(name,pg_stmt,t_stmt,params,count):
                p=pg.sql("WITH modified AS ("+pg_stmt+" RETURNING 1) SELECT count(*) FROM modified;")
                t=titan.good(t_stmt,params)
                assert_case(name,int(p.stdout.strip()),t.get("affected"),count)
            def view(name,expected):
                t=titan.good(SELECT); need(t.get("columns")==["id","label"],"native column mismatch")
                assert_case(name,ref_view(pg,SELECT),t["rows"],expected)
            ddl="CREATE TABLE items (id BIGINT PRIMARY KEY, label TEXT)"
            pg.sql(ddl+";"); titan.good(ddl); view("empty_schema",[])
            dml("bigint_over_js_safe","INSERT INTO items VALUES (9007199254740993,'O''Brien')",
                "INSERT INTO items VALUES (?,?)",[BIG,"O'Brien"],1)
            dml("nullable_text","INSERT INTO items VALUES (7,NULL)","INSERT INTO items VALUES (?,?)",[7,None],1)
            view("initial_typed_rows",[[7,None],[BIG,"O'Brien"]])
            bad=pg.sql("INSERT INTO items VALUES (7,'other');",check=False)
            native=titan.sql("INSERT INTO items VALUES (?,?)",[7,"other"])
            need(bad.returncode!=0 and native.get("ok") is False,"duplicate unexpectedly accepted")
            m=re.search(r"ERROR:\s+([A-Z0-9]{5}):",bad.stderr)
            # Native SQL errors lack SQLSTATE. This is a semantic mapping, never a wire-compatibility claim.
            n="23505" if (native.get("code"),native.get("error"))==("SQL_ERROR","duplicate primary key") else None
            report["duplicate_raw_native"]={k:native.get(k) for k in ("code","error")}
            assert_case("duplicate_constraint_class",m.group(1) if m else None,n,"23505")
            view("duplicate_does_not_change_table",[[7,None],[BIG,"O'Brien"]])
            dml("update_existing","UPDATE items SET label='mutable' WHERE id=7","UPDATE items SET label=? WHERE id=?",["mutable",7],1)
            dml("update_missing","UPDATE items SET label='unseen' WHERE id=8","UPDATE items SET label=? WHERE id=?",["unseen",8],0)
            dml("delete_missing","DELETE FROM items WHERE id=8","DELETE FROM items WHERE id=?",[8],0)
            # A native "tx" handle is NOT a PostgreSQL connection. Use a single actual psql connection for its oracle.
            ps=pg.sql("BEGIN;\nUPDATE items SET label='temporary' WHERE id=7;\nSELECT label FROM items WHERE id=7;\nROLLBACK;\nSELECT label FROM items WHERE id=7;")
            tx="fixture-"+secrets.token_hex(6)
            titan.good("BEGIN",tx=tx); titan.good("UPDATE items SET label=? WHERE id=?",["temporary",7],tx)
            pre=titan.good("SELECT label FROM items WHERE id=?",[7],tx)["rows"]
            titan.good("ROLLBACK",tx=tx)
            post=titan.good("SELECT label FROM items WHERE id=?",[7])["rows"]
            assert_case("explicit_native_tx_rollback_not_pg_poolclient",ps.stdout.splitlines(),[pre[0][0],post[0][0]],["temporary","mutable"])
            report["not_qualified"]=["PostgreSQL wire protocol and pg.PoolClient/session-pinned BEGIN/ROLLBACK",
                "Bastion routes and migration/rollback cutover","multivoter durability or crash-safety","CITEXT, NUMERIC, foreign keys/cascades",
                "application timestamps, bytea, JSONB, ORM or concurrency"]
            dml("delete_existing","DELETE FROM items WHERE id=7","DELETE FROM items WHERE id=?",[7],1)
            expected=[[BIG,"O'Brien"]]; view("before_close",expected)
            titan.stop(); pg.restart(); titan.start(); view("after_cold_reopens",expected)
            # Capability probes are outside the qualified numerator. Their PG baselines must genuinely pass.
            probes=[]; report["capability_probes_not_counted_as_parity"]=probes
            def reject_summary(reply):
                return {"code":reply.get("code"),"error":reply.get("error")}
            def note(name,pg_observed,n_observed,match=False):
                probes.append({"capability":name,"postgres16":pg_observed,"titan":n_observed,
                    "gate":"observed_example_only_not_qualified" if match else "blocked_not_equivalent"})
            def native_prog(steps):
                out=[]
                for stmt in steps:
                    reply=titan.sql(stmt)
                    if reply.get("ok") is not True:
                        return {"failed_statement":stmt,"response":reject_summary(reply)}
                    out.append(reply["result"].get("rows"))
                return out
            pg.sql("CREATE EXTENSION citext;\nCREATE TABLE ci_gate (id BIGINT PRIMARY KEY, label CITEXT UNIQUE);\nINSERT INTO ci_gate VALUES (1,'Alpha');")
            bad=pg.sql("INSERT INTO ci_gate VALUES (2,'alpha');",check=False)
            need(bad.returncode!=0 and re.search(r"ERROR:\s+23505:",bad.stderr),"citext oracle did not enforce uniqueness")
            n=native_prog(["CREATE TABLE ci_gate (id BIGINT PRIMARY KEY, label CITEXT UNIQUE)",
                "INSERT INTO ci_gate VALUES (1,'Alpha')","INSERT INTO ci_gate VALUES (2,'alpha')"])
            ci_last=isinstance(n,dict) and n["failed_statement"].startswith("INSERT INTO ci_gate VALUES (2,")
            note("citext_casefold_uniqueness",{"duplicate_sqlstate":"23505"},n,ci_last and n["response"]=={"code":"SQL_ERROR","error":"unique violation on label"})
            dd="CREATE TABLE money_gate (id BIGINT PRIMARY KEY, amount NUMERIC(20,2))"
            ins="INSERT INTO money_gate VALUES (1,9007199254740993.12)"
            upd="UPDATE money_gate SET amount=amount+0.01 WHERE id=1"
            pg_val=pg.sql(dd+";\n"+ins+";\n"+upd+";\nSELECT amount FROM money_gate WHERE id=1;").stdout.strip()
            need(pg_val=="9007199254740993.13","NUMERIC oracle lost cents")
            n=native_prog([dd,ins,upd,"SELECT amount FROM money_gate WHERE id=1"])
            note("numeric20_2_exact_arithmetic",pg_val,n,isinstance(n,list) and n[-1]==[[pg_val]])
            parent="CREATE TABLE parents_gate (id BIGINT PRIMARY KEY)"
            child="CREATE TABLE children_gate (id BIGINT PRIMARY KEY, pid BIGINT REFERENCES parents_gate(id) ON DELETE CASCADE)"
            for q in (parent,child): pg.sql(q+";")
            orphan="INSERT INTO children_gate VALUES (1,88)"
            bad=pg.sql(orphan+";",check=False)
            need(bad.returncode!=0 and re.search(r"ERROR:\s+23503:",bad.stderr),"expected PG orphan rejection")
            pgr=pg.sql("INSERT INTO parents_gate VALUES (22);\nINSERT INTO children_gate VALUES (2,22);\nDELETE FROM parents_gate WHERE id=22;\nSELECT count(*) FROM children_gate;").stdout.strip()
            need(pgr=="0","expected PG cascading delete")
            n=native_prog([parent,child])
            if isinstance(n,list):
                orphan_reply=titan.sql(orphan)
                rest=native_prog(["INSERT INTO parents_gate VALUES (22)","INSERT INTO children_gate VALUES (2,22)",
                    "DELETE FROM parents_gate WHERE id=22","SELECT id FROM children_gate ORDER BY id"])
                native_obs={"orphan_accepted":orphan_reply.get("ok"),"orphan_error":reject_summary(orphan_reply),"lifecycle":rest}
                note("foreign_key_and_cascade",{"orphan_sqlstate":"23503","after_delete":[]},native_obs,
                     orphan_reply.get("ok") is False and isinstance(rest,list) and rest[-1]==[])
            else: note("foreign_key_and_cascade",{"orphan_sqlstate":"23503","after_delete":[]},n)
            report["scope_result"]="verified_native_subset_only"
        finally:
            try: titan.clean()
            finally: pg.clean()
    report["fixtures_cleaned"]=True
def main():
    p=argparse.ArgumentParser(description=__doc__); p.add_argument("--titan",required=True); p.add_argument("--docker",default="docker")
    p.add_argument("--proof",required=True,type=Path); args=p.parse_args()
    # Do not silently overwrite an earlier observation, including a failure.
    with args.proof.open("x",encoding="utf8") as out:
        report={"schema":1,"started":now(),"cases":[],"passed":False}
        try: run(args,report); report["passed"]=True
        except Exception as e: report["failure"]=type(e).__name__+": "+str(e)
        finally:
            report["finished"]=now(); report["runner_sha256"]=sha(__file__)
            json.dump(report,out,ensure_ascii=False,indent=2); out.write("\n")
    print(json.dumps({k:report.get(k) for k in ("passed","scope_result","failure","fixtures_cleaned")}))
    return 0 if report["passed"] else 1
if __name__=="__main__": sys.exit(main())
