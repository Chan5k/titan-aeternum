"""Standalone wire-level acceptance check. No TITAN client import, no existing ports or data."""
import argparse,hashlib,json,secrets,signal,socket,subprocess,tempfile,time
from pathlib import Path

def check(ok,*context):
    if not ok: raise RuntimeError(context)

def emit(name,**kw):
    print(json.dumps(dict(event=name,**kw)),flush=True)

def main(binary):
    with tempfile.TemporaryDirectory(prefix='titan-baseline-probe-') as tmp:
        base=Path(tmp)
        local=base/'private-titan'
        data=Path(binary).read_bytes()
        local.write_bytes(data)
        local.chmod(0o500)
        token=secrets.token_hex(32)
        env={'TITAN_TOKEN':token,'TITAN_PEER_TOKEN':secrets.token_hex(32),'TOKIO_WORKER_THREADS':'2'}
        nodes=(1,2,3)
        socks=[socket.socket() for _ in nodes]
        for s in socks:s.bind(('127.0.0.1',0))
        addrs={n:s.getsockname() for n,s in zip(nodes,socks)}
        peers=','.join(f'{n}=127.0.0.1:{port}' for n,(_,port) in addrs.items())
        for s in socks:s.close()
        children={}
        emit('binary',sha256=hashlib.sha256(data).hexdigest(),binding=peers)

        def start():
            check(not children,'cluster not stopped')
            for n in nodes:
                folder=base/str(n)
                folder.mkdir(exist_ok=True)
                with (folder/'node.log').open('ab') as log:
                    children[n]=subprocess.Popen([local,'--id',str(n),'--peers',peers,'--bind',
                      '127.0.0.1:'+str(addrs[n][1]),'--data',folder],env=env,cwd=base,stdin=subprocess.DEVNULL,
                      stderr=log,stdout=log)
            emit('start',pids=[c.pid for c in children.values()])

        def stop():
            for child in children.values():
                if child.poll() is None:child.kill()
            exits={child.pid:child.wait(timeout=10) for child in children.values()}
            children.clear()
            return exits

        def request(n,**cmd):
            check(children[n].poll() is None,'node exited early',n)
            with socket.create_connection(addrs[n],timeout=5) as conn:
                conn.sendall(json.dumps(dict(token=token,**cmd)).encode()+b'\n')
                with conn.makefile('rb') as r:
                    raw=r.readline(8388609)
            check(len(raw)<=8388608 and raw.endswith(b'\n'),'invalid response')
            return json.loads(raw)

        def stable():
            until=time.monotonic()+25
            while time.monotonic()<until:
                time.sleep(.10)
                try: stats=[request(n,type='status')['result'] for n in nodes]
                except OSError: continue
                leaders=[s['id'] for s in stats if s['role'].lower()=='leader']
                points={(s['term'],s['commit_index'],s['applied_index'],s['engine']['data_sha256']) for s in stats}
                if len(leaders)==1 and len(points)==1 and all(s['commit_index']==s['applied_index']>0 for s in stats):
                    return leaders[0],stats
            raise RuntimeError('No common applied state')

        def sql(statement,tx=None,ident=None,expect_error=None):
            p=dict(type='sql',sql=statement,params=[],request_id=ident or secrets.token_hex(12))
            if tx:p['tx']=tx
            r=request(leader,**p)
            if expect_error:
                check(r['ok'] is False and expect_error in r['error'],r)
                return r['error']
            check(r['ok'] is True,r)
            return r['result']

        def read():
            r=request(leader,type='query',sql='SELECT id, cents FROM wallet ORDER BY id',params=[])
            check(r['ok'] and r['read_path']=='quorum',r)
            return r['result']['rows']

        try:
            start()
            leader,_=stable()
            sql('CREATE TABLE wallet (id INTEGER PRIMARY KEY, cents INTEGER NOT NULL)')
            sql('INSERT INTO wallet VALUES (1, 1000), (2, 2000)')
            sql('BEGIN',tx='draft')
            sql('UPDATE wallet SET cents = cents + 123 WHERE id=1',tx='draft')
            check(read()==[[1,1000],[2,2000]],'dirty public values')
            checkpoint=request(leader,type='checkpoint')
            check(checkpoint['ok'],checkpoint)
            _,before=stable()
            check(all([s['id'] for s in row['engine']['active']]==['draft'] for row in before),'draft not replicated')
            exits=stop()
            check(len(exits)==3 and set(exits.values())=={-signal.SIGKILL},exits)
            emit('all-killed',exits=exits,checkpoint=checkpoint['result'])
            start()
            leader,after=stable()
            check(after[0]['engine']['data_sha256']==before[0]['engine']['data_sha256'],'public image changed')
            public=read()
            private=sql('SELECT id,cents FROM wallet ORDER BY id',tx='draft')['rows']
            check(public==[[1,1000],[2,2000]] and private==[[1,1123],[2,2000]],public,private)
            check(all([s['id'] for s in row['engine']['active']]==['draft'] for row in after),'draft did not survive')
            sql('ROLLBACK',tx='draft')
            missing=sql('COMMIT',tx='draft',expect_error='25P01')
            emit('uncommitted-remains-private',after_restart=public,private=private,post_rollback=missing)
            for tag in ('first','second'):
                sql('BEGIN',tx=tag)
                check(sql('SELECT id,cents FROM wallet ORDER BY id',tx=tag)['rows']==public,'inconsistent base')
            for actor,delta in [('first',21),('second',43)]:
                sql(f'UPDATE wallet SET cents=cents-{delta} WHERE id=1',tx=actor)
                sql(f'UPDATE wallet SET cents=cents+{delta} WHERE id=2',tx=actor)
            committed=sql('COMMIT',tx='first',ident='attempt-one')
            conflict=sql('COMMIT',tx='second',expect_error='40001')
            check(read()==[[1,979],[2,2021]],'invalid transfer')
            emit('stale-writer',reject=conflict,committed=committed,public=read())
            exits=stop()
            check(len(exits)==3 and set(exits.values())=={-signal.SIGKILL},exits)
            start()
            leader,_=stable()
            duplicate=sql('COMMIT',tx='first',ident='attempt-one')
            check(duplicate==committed,'replay changed response')
            mismatch=sql('UPDATE wallet SET cents=0',ident='attempt-one',expect_error='different command')
            check(read()==[[1,979],[2,2021]],'replayed mutation')
            emit('receipt-after-restart',duplicate=duplicate,rejected=mismatch,public=read())
            # Bounded receipts: replay beyond 128 retained request IDs is not exactly-once.
            expr='UPDATE wallet SET cents=cents+1 WHERE id=1'
            sql(expr,ident='old')
            sql(expr,ident='old')
            once=read()
            check(once==[[1,980],[2,2021]],'recent retry applied twice')
            for n in range(128):
                sql('SELECT cents FROM wallet WHERE id=2',ident=f'evict-{n}')
            sql(expr,ident='old')
            late=read()
            check(late==[[1,981],[2,2021]],'baseline retry horizon changed',late)
            emit('bounded-retry-window',recent=once,late=late,intervening_ids=128)
            _,stats=stable()
            emit('converged',heads=[(s['id'],s['applied_index'],s['engine']['data_sha256']) for s in stats])
        finally:
            stop()

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('binary',type=Path)
    main(parser.parse_args().binary)

