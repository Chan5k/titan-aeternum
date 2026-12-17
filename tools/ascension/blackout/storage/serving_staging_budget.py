#!/usr/bin/env python3
# Read-only-on-source TITAN audit adapter; works only with its own local fixture.
# Usage: python3 -B serving_staging_budget.py BASELINE_DIR TITAN_BINARY PRIVATE_WORK_PARENT
# Build: cargo build --offline --locked --release --jobs 2 --bin titan
from pathlib import Path
import tempfile, hashlib, subprocess, sys, os, json
from datetime import datetime, timezone
if len(sys.argv)!=4:
    raise SystemExit('usage: serving_staging_budget.py BASELINE_DIR TITAN_BINARY PRIVATE_WORK_PARENT')
base,binary,out = (Path(a).resolve(strict=True) for a in sys.argv[1:])
assert (base/'Cargo.toml').is_file() and binary.is_file() and out.is_dir()
sys.path.insert(0,str(base/'tests'))
from core_qualification_guarded_live import PrivateCluster
from core_serving_checkpoint_live import selector
stamp=lambda:datetime.now(timezone.utc).isoformat()
emit=lambda stage,**data: print(json.dumps(dict(stage=stage, **data),sort_keys=True),flush=True)
sha=lambda p: hashlib.sha256(p.read_bytes()).hexdigest()
emit('start',time=stamp(),binary_sha256=sha(binary),voters=1,bind_scope='loopback',staging_budget_bytes=4096)
class Tiny(PrivateCluster):
    def __init__(self,dir):
        super().__init__(binary,dir)
        self.peers=f'1=127.0.0.1:{self.ports[1]}'
    def start(self,limit):
        env={k:v for k,v in os.environ.items() if not k.upper().startswith('TITAN_')}
        env.update(TITAN_TOKEN=self.admin,TITAN_PEER_TOKEN=self.peer,TITAN_INCREMENTAL_SQL='1',
            TITAN_CHECKPOINT_MODE='background',TITAN_CHECKPOINT_THRESHOLD_BYTES='0',
            TITAN_CHECKPOINT_MAX_STAGING_BYTES=str(limit))
        self.processes[1]=subprocess.Popen([str(self.binary),'--id','1','--peers',self.peers,'--data',str(self.root/'node')],
            env=env,stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
    def maint(self):
        return self.ok(1,dict(type='maintenance_status'))['result']
    def selection(self):
        m=selector(self.root/'node/engine')
        return {k:m[k] for k in ('checkpoint_id','checkpoint_sequence','pages_sha256')}
    def stop_clean(self):
        p=self.processes[1]
        p.terminate()
        assert p.wait(timeout=8)==0
        self.processes.pop(1)
    def after(self,id):
        def probe():
            s=self.maint()
            return s if s['last'] and s['last']['id']==id and s['last']['complete_ns'] is not None else None
        return self.until(probe,'finished bounded local maintenance',timeout=6)
with tempfile.TemporaryDirectory(prefix='tiny-fixture-',dir=out) as folder:
 c=Tiny(Path(folder))
 sql=lambda s,p=[]: c.ok(1,dict(type='sql',sql=s,params=p))
 query=lambda: c.ok(1,dict(type='query',sql='SELECT id, label, count_n FROM scratch ORDER BY id'))
 data='S'*12000
 def verify():
    res=query()
    assert res['read_path']=='quorum'
    rows=res['result']['rows']
    assert rows==[[1,data,42],[2,'later',7]]
    return {'applied_index':res['index'],'row_count':len(rows),'payload_bytes':len(data),
     'ordered_rows_sha256':hashlib.sha256(json.dumps(rows,separators=(',',':')).encode()).hexdigest()}
 try:
    c.start(4096)
    c.elect()
    sql('CREATE TABLE scratch (id INTEGER PRIMARY KEY, label TEXT NOT NULL, count_n INTEGER NOT NULL)')
    sql('INSERT INTO scratch VALUES (1,?,41)',[data])
    before=c.selection()
    assert c.maint()['limits']['max_staging_bytes']==4096
    a=c.ok(1,dict(type='engine_checkpoint'))['result']
    assert a['accepted'] is True and a['completed'] is False
    s=c.after(a['id'])
    assert s['last']['failure']=='resource_refusal' and s['last']['build_start_ns'] is not None and s['last']['build_end_ns'] is not None
    assert not s['poisoned'] and not s['cleanup_pending'] and s['last']['publish_start_ns'] is None
    assert s['captures']==1 and s['refused']==1 and s['selector_commits']==0 and c.selection()==before
    refusal={k:s['last'][k] for k in ('failure','capture_sequence','capture_applied_index','build_ns','publish_start_ns')}
    emit('spending_limit_refusal',request_status=a,refusal=refusal,selection=before,selector_commits=s['selector_commits'])
    sql('UPDATE scratch SET count_n=42 WHERE id=1')
    sql("INSERT INTO scratch VALUES (2,'later',7)")
    v=verify()
    emit('after_refusal',**v)
    c.stop_clean()
    c.start(131072)
    c.elect()
    assert c.selection()==before
    cold=verify()
    assert cold['ordered_rows_sha256']==v['ordered_rows_sha256']
    a=c.ok(1,dict(type='engine_checkpoint'))['result']
    s=c.after(a['id'])
    assert s['last']['failure'] is None and s['selector_commits']==1 and s['limits']['max_staging_bytes']==131072
    selected=c.selection()
    assert selected['checkpoint_id']!=before['checkpoint_id'] and selected['checkpoint_sequence']>before['checkpoint_sequence']
    assert verify()['ordered_rows_sha256']==cold['ordered_rows_sha256']
    emit('relaxed_budget_published',staging_budget_bytes=131072,selection=selected,selector_commits=1,**cold)
    c.stop_clean()
    c.start(131072)
    c.elect()
    assert c.selection()==selected
    final=verify()
    assert final['ordered_rows_sha256']==cold['ordered_rows_sha256']
    files=[f.stat().st_size for f in (c.root/'node').rglob('*') if f.is_file()]
    assert sum(files) < 1024*1024
    emit('cold_reopen_after_publication',store_files=len(files),file_logical_bytes=sum(files),**final)
    c.stop_clean()
 finally:
    c.dispose()
emit('pass',time=stamp(),filesystem_enospc_tested=False)
