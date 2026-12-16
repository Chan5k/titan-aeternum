"""Independent query-engine check. Run from a TITAN checkout. No Docker or installed DB."""
from collections import Counter
import socket, secrets, argparse, gzip, json, os, random, subprocess, sys, tempfile
from pathlib import Path
sys.path.insert(0,str(Path.cwd()/"tools"))
from phase2_pg_diff import compare, corpus, is_read, sha

def require(test, *msg):
    if not test: raise RuntimeError(msg)

def sparse(seed, count):
    rng=random.Random(seed)
    yield "setup","CREATE TABLE dim (id BIGINT PRIMARY KEY, code TEXT UNIQUE, val BIGINT)",None
    yield "setup","CREATE TABLE fact (id BIGINT PRIMARY KEY, k BIGINT, code TEXT, qty BIGINT)",None
    dim=[]
    for i in range(-400,600):
        code=f"'x{i}'" if i%17 else 'NULL'
        val=str(i*7) if i%73 else 'NULL'
        dim.append(f"({i},{code},{val})")
    yield "setup","INSERT INTO dim VALUES "+','.join(dim),None
    facts=[]
    for i in range(47):
        k=rng.choice([rng.randrange(-450,660),0,-13,22,777,None])
        v=str(k) if k is not None else 'NULL'
        code=f"'x{k}'" if k is not None else 'NULL'
        facts.append(f"({i},{v},{code},{rng.randrange(-17,199)})")
    yield "setup","INSERT INTO fact VALUES "+','.join(facts),None
    for _ in range(count):
        family=rng.randrange(9)
        a=rng.randrange(-2,49)
        b=a+rng.randrange(1,18)
        joint=rng.choice(['LEFT JOIN','INNER JOIN'])
        x,y=rng.choice([('f.k','d.id'),('f.code','d.code'),('d.id','f.k'),('d.code','f.code')])
        pred=f"f.id>={a} AND f.id<{b}"
        cap=f"LIMIT {rng.randrange(1,20)} OFFSET {rng.randrange(4)}"
        order=rng.choice(['DESC','ASC'])
        base=f"FROM fact f {joint} dim d ON {x}={y} WHERE {pred}"
        names=['id','secondary','cte','sum','rowset','distinct-hit','anti','derived','composed']
        sql=[
           f"SELECT f.id, d.id AS did,d.val FROM fact f {joint} dim d ON f.k=d.id WHERE {pred} ORDER BY f.id {order} {cap}",
           f"SELECT f.id,d.id AS did,d.val FROM fact f {joint} dim d ON d.code=f.code WHERE {pred} ORDER BY f.id {order} {cap}",
           f"WITH small AS (SELECT * FROM fact f WHERE {pred}) SELECT f.id,d.val FROM small f {joint} dim d ON {x}={y} ORDER BY f.id {order} {cap}",
           f"SELECT COUNT(*) AS n, COUNT(d.id) AS present, SUM(f.qty) AS qty, SUM(d.val) AS val {base}",
           f"SELECT f.id,f.k,d.val,d.code {base} ORDER BY d.val {order},f.id {cap}",
           f"SELECT DISTINCT f.k,d.val {base} ORDER BY f.k {order},d.val {cap}",
           f"SELECT f.id,d.val FROM fact f LEFT JOIN dim d ON {x}={y} WHERE {pred} AND d.id IS NULL ORDER BY f.id {order}",
           f"SELECT f.id,d.code FROM (SELECT * FROM fact f WHERE {pred}) f {joint} dim d ON {x}={y} ORDER BY f.id {order}",
           f"SELECT f.id,d.val,b.id AS bid FROM fact f {joint} dim d ON {x}={y} LEFT JOIN dim b ON b.code=d.code WHERE {pred} ORDER BY f.id {order} {cap}",
        ][family]
        yield "sparse-"+names[family],sql,None

def postgres(cases, pg):
    pg=pg.resolve(strict=True)
    env={'PATH':str(pg)+':/usr/bin:/bin','LC_ALL':'C'}
    def run(binary,*args,stdin=None,timeout=90):
        r=subprocess.run([pg/binary,*args],input=stdin,env=env,encoding='utf-8',capture_output=True,timeout=timeout)
        require(not r.returncode,binary,r.returncode,r.stdout[-500:],r.stderr[-800:])
        return r.stdout
    with tempfile.TemporaryDirectory(prefix='p3pg-',dir='/tmp') as tmp:
        base=Path(tmp)
        data=base/'db'
        with socket.socket() as sock:
            sock.bind(('127.0.0.1',0))
            port=str(sock.getsockname()[1])
        pw=secrets.token_urlsafe(34)
        secret=base/'private.txt'
        secret.write_text(pw+'\n')
        secret.chmod(0o600)
        run("initdb","--no-locale","-E","UTF8","--auth-local=reject","--auth-host=scram-sha-256","--pwfile="+str(secret),"-U","titanoracle","-D",data)
        secret.unlink()
        settings=["listen_addresses='127.0.0.1'","port="+port,"max_connections=8","shared_buffers='16MB'","unix_socket_directories=''"]
        with (data/'postgresql.conf').open('a') as f:f.write('\n'+'\n'.join(settings)+'\n')
        # Private loopback port with generated per-run SCRAM secret; no ambient variables.
        try:run('pg_ctl','-D',data,'-l',base/'postgres.log','-w','start')
        except Exception:
            print((base/'postgres.log').read_text()[-900:],file=sys.stderr)
            raise
        try:
            sql=["SHOW server_version;","SHOW listen_addresses;"]
            for i,(_,stmt,_) in enumerate(cases):
                if is_read(stmt):
                    stmt="SELECT coalesce(json_agg(result), '[]'::json)::text FROM ("+stmt+") AS result"
                sql.extend([stmt+";",f"\\echo _case_ {i} :SQLSTATE :ROW_COUNT"])
            require((data/'postmaster.pid').read_text().splitlines()[3]==port,'unexpected port')
            env['PGPASSWORD']=pw
            output=run("psql","-XAtq","-U","titanoracle","-d","postgres","-h","127.0.0.1","-p",port,"-v","ON_ERROR_STOP=0",stdin="\n".join(sql)+"\n")
        finally:
            env.pop('PGPASSWORD',None)
            run('pg_ctl','-D',data,'-m','fast','-w','stop')
    version,listeners,*lines=output.splitlines()
    require(listeners=='127.0.0.1','unexpected listeners')
    refs=[]; pending=[]
    for line in lines:
        if not line.startswith('_case_ '):
            pending.append(line)
            continue
        _,idx,status,n=line.split()
        require(int(idx)==len(refs),'oracle ordering')
        if status!='00000': ref={'sqlstate':status}
        elif is_read(cases[int(idx)][1]):
            ref={'rows':[list(x.values()) for x in json.loads('\n'.join(pending))]}
        else: ref={'affected':int(n)}
        refs.append(ref)
        pending=[]
    require(len(refs)==len(cases) and not pending,'oracle truncated')
    return version,refs

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--candidate',type=Path,required=True,help='TITAN checkout with release examples built')
    parser.add_argument('--pgbin',type=Path,help='If omitted replay the stored evidence only')
    parser.add_argument('--prefix',type=Path,required=True)
    a=parser.parse_args()
    statements=list(corpus(6312026,5000))
    n_old=len(statements)
    statements+=list(sparse(27182818,2500))
    pgfile=a.prefix.with_suffix('.jsonl.gz')
    if a.pgbin:
        version,refs=postgres(statements,a.pgbin)
    else:
        with gzip.open(pgfile,'rt') as f:
            saved=[json.loads(line) for line in f]
        require([entry['case'] for entry in saved]==[list(case) for case in statements],'cases drift')
        refs=[entry['pg'] for entry in saved]
        version='replay-only'
    oldfile=Path('evidence/phase2-pg-fixed.jsonl.gz')
    with gzip.open(oldfile,'rt') as f:
        previous=[json.loads(x) for x in f]
    require(len(previous)==n_old and all(x['sql']==q[1] and x['pg']==pg for x,q,pg in zip(previous,statements,refs)),'prior PostgreSQL oracle drift')
    exe=a.candidate/'target/release/examples/phase2_pg_sql'
    initial=sha(exe)
    payload=''.join(json.dumps(dict(sql=sql,repeat=2 if kind.startswith('sparse-') else 1))+'\n' for kind,sql,_ in statements)
    out=subprocess.run([exe.resolve()],input=payload,encoding='utf-8',capture_output=True,check=True,timeout=180)
    results=[json.loads(x) for x in out.stdout.splitlines()]
    require(len(results)==len(statements) and sha(exe)==initial,'adapter build changed or truncated responses')
    mismatches=[]
    events=[]; operators=Counter()
    for i,(case,pg,titan) in enumerate(zip(statements,refs,results)):
        ok=compare(case,titan,pg)
        ops=[op['operator'] for op in titan.pop('plan',[])]
        titan.pop('samples_ns',None)
        operators.update(set(ops))
        event=dict(i=i,case=case,pg=pg,titan=titan,match=ok,operators=ops)
        if not ok:mismatches.append(event)
        events.append(event)
    if a.pgbin:
        with gzip.open(pgfile,'xt',encoding='utf-8') as f:
            for e in events:f.write(json.dumps(e,separators=(',',':'))+'\n')
    print(json.dumps(dict(oracle=version,statement_count=len(events),previous=n_old,pg_matches_recorded=True,
        sparse_seed=27182818,additional_selects=2500,operators=operators,mismatch_count=len(mismatches),
        mismatches_old=sum(e['i']<n_old for e in mismatches),first_mismatches=mismatches[:3],
        adapter_sha256=initial,query_source_sha256=sha(a.candidate/'src/sql/query.rs'),
        fixture_sha256=sha(pgfile),harness_sha256=sha(Path(__file__))),indent=2))
    if mismatches:raise SystemExit(1)
if __name__=='__main__':main()

