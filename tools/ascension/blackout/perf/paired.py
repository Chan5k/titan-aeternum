#!/usr/bin/env python3
"""Compare guarded one-voter bursts on fresh Linux stores. No production changes."""
import argparse
import contextlib
import datetime
import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile


def sha(path):
    with open(path, 'rb') as f:
        h = hashlib.sha256()
        for data in iter(lambda: f.read(1024**2), b''):
            h.update(data)
        return h.hexdigest()


def utc():
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


def run():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--binary',type=Path,required=True)
    p.add_argument('--repo',type=Path,required=True)
    p.add_argument('--work-parent',type=Path,required=True)
    p.add_argument('--out',type=Path,required=True)
    p.add_argument('--v4',action='store_true',help='migrate the disposable store before each arm')
    a = p.parse_args()
    tests = a.repo.resolve(strict=True) / 'tests'
    sys.path.insert(0,str(tests))
    import velocity_group_live as vg
    binary = a.binary.resolve(strict=True)
    work = a.work_parent.resolve(strict=True)
    vg.check(sys.platform.startswith('linux') and work.is_dir(), 'use Linux with an existing work parent')
    vg.check(shutil.disk_usage(work).free >= 256*1024**2, 'insufficient disk headroom')

    class Observed(vg.One):
        def witness(self):
            s = self.status(1)
            vg.check(s['applied_index']==s['commit_index']==s['last_log_index'] and
                     s['group_commit']['max_commands']==self.size, 'unexpected fence or arm')
            def layer(record):
                return {k:record[k] for k in ('sequence','checkpoint_sequence','wal_bytes')}
            return dict(index=s['applied_index'],term=s['term'],v4=s['engine']['incremental_metadata'],
                        incremental=s['engine']['incremental_sql'],journal=layer(s['storage']),
                        engine=layer(s['engine']['storage']))

        def seed(self):
            super().seed()
            self.old = self.witness()
            vg.check(self.old['index']==3 and self.old['v4'] is False, 'unexpected initial mode')
            if a.v4:
                super().stop(1)
                subprocess.run([self.binary,'migrate-metadata','--data',self.data],
                               env={k:os.environ[k] for k in ('PATH','LANG','LC_ALL') if k in os.environ},
                               stdin=subprocess.DEVNULL,timeout=10,check=True)
                self.boot()
            self.initial = self.witness()
            vg.check(self.initial['v4'] is a.v4 and self.initial['index']==3+int(a.v4)
                     and self.balance()==0, 'failed metadata activation')
            return self.status(1)

        def stop(self,i):
            self.final = self.witness()
            super().stop(i)

    with a.out.open('x') as out:
        def emit(**kw):
            print(json.dumps(kw,sort_keys=True,separators=(',',':'),allow_nan=False),file=out,flush=True)
        executable = sha(binary)
        emit(kind='config', binary_sha256=executable, migrated=a.v4,
             driver_sha256=sha(__file__),fixture_sha256=sha(tests / 'velocity_group_live.py'),
             client_sha256=sha(tests / 'core_qualification_guarded_live.py'),
             utc=utc(),rounds=6, concurrency=8,wait_us=1500,order=[1,8,8,1])
        for i,size in enumerate([1,8,8,1],1):
            with tempfile.TemporaryDirectory(dir=work) as tmp:
                cluster = Observed(binary,Path(tmp),size,1500)
                captured = io.StringIO()
                emit(kind='start',trial=i,size=size)
                try:
                    with contextlib.redirect_stdout(captured):
                        vg.compare(cluster,8,6)
                    emit(kind='result',trial=i,pre_migration=cluster.old,initial=cluster.initial,
                         final=cluster.final,reopened=cluster.witness(),**json.loads(captured.getvalue()))
                except BaseException as e:
                    emit(kind='failed',trial=i,exception=type(e).__name__)
                    raise
                finally:
                    cluster.dispose()
        vg.check(executable==sha(binary),'binary changed during trial')
        emit(kind='end',utc=utc(),binary_sha256=executable)


if __name__ == '__main__':
    run()
