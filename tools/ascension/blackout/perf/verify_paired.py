#!/usr/bin/env python3
"""Check timing, ordered replay and recorded physical totals offline. No database imports."""
import argparse
from datetime import datetime
import json
from pathlib import Path

from measure import digest, quantiles, require, rows, span, uint


def payload(n,first):
    """Canonical JSON without auth or delimiters. Not wire bytes or logical row width."""
    deadline = first + ((n-1)//8 + 1)*8
    req = dict(type='sql',sql='UPDATE ledger SET balance=(balance*2+?) WHERE id=1',
               params=[n], guarded_request_id=f'r1.{deadline}.{n:032x}')
    return len(json.dumps(req,separators=(',',':'),sort_keys=True).encode())


def check_arm(r,arm,migrated):
    require(r['kind']=='result' and r['check']=='native-burst','wrong native case')
    require((r['max_commands'],r['wait_us'],r['count'],r['concurrency'])==(arm,1500,48,8),
            'workload settings do not match')
    history, ns = r['history'],uint(r['elapsed_ns'])
    require(len(history)==48 and ns>0,'short trial')
    first = 4 if migrated else 3
    old,before,after,reopen = (r[k] for k in ('pre_migration','initial','final','reopened'))
    require([s['index'] for s in (old,before,after,reopen)]==[3,first,first+48,first+49]
            and (old['term'] < before['term'] if migrated else old==before)
            and before['term']==after['term'] < reopen['term'] and old['v4'] is False
            and all(s['v4'] is migrated for s in (before,after,reopen))
            and all(s['incremental'] is True for s in (old,before,after,reopen)), 'metadata evidence')
    expected = last_start = last_end = 0
    seen = set()
    latency = []
    for pos,h in enumerate(history):
        n = uint(h['n'])
        require(n not in seen and 1 <= n <= 48 and (n-1)//8 == pos//8, 'bad request or batch')
        seen.add(n)
        require(uint(h['index']) == pos+first+1, 'apply gap')
        start,end = span(h)
        if pos%8 == 0:
            batch_boundary = last_end
        require(start >= batch_boundary and end <= ns and last_start <= end, 'real-time inversion')
        last_start, last_end = max(last_start,start), max(last_end,end)
        latency.append(end-start)
        expected = 2*expected+n
    require(r['ordered_value'] == expected, 'ordered replay mismatch')
    q = quantiles(latency)
    for k,j in [('p50','50'),('p95','95'),('p99','99'),('p99.9','99.9'),('max','100')]:
        require(q[k]/1000 == r['latency_us'][j], 'latency mismatch')
    stats = r['metrics']
    require((stats['max_commands'],stats['max_wait_us']) == (arm,1500), 'effective configuration')
    groups = {int(k):uint(v) for k,v in stats['sizes'].items()}
    require(all(2 <= k <= arm and v for k,v in groups.items()), 'invalid group size')
    commands = uint(stats['commands'])
    require(sum(k*v for k,v in groups.items()) == commands <= 48 and
            sum(groups.values()) == stats['journal_frames'], 'group arithmetic')
    require((commands > 0) == (arm > 1), 'missing grouping or altered control')
    wal, frames = 0,0
    for layer in ('journal','engine'):
        a,b = before[layer],after[layer]
        physical = r[layer]
        f = uint(physical['frames'])
        size = uint(physical['wal_bytes'])
        require(a['checkpoint_sequence']==b['checkpoint_sequence'] and
                uint(b['sequence'])==physical['through']==uint(a['sequence'])+f and
                uint(b['wal_bytes']) - uint(a['wal_bytes']) == size, 'rotation or physical mismatch')
        require(f == 48-commands + uint(stats[layer+'_frames']) and f > 0 and
                size >= f*48, 'physical frame mismatch')
        grouped = uint(stats[layer+'_wal_bytes'])
        require(grouped <= size and (commands<48 or grouped==size) and (commands>0 or not grouped),
                'grouped byte accounting')
        require((f < 48) == (arm > 1), 'unexpected barrier count')
        wal += size
        frames += f
    require(wal/48 == r['store_wal_bytes_per_write'], 'WAL ratio mismatch')
    request_bytes = sum(payload(n, first) for n in range(1,49))
    return dict(trial=r['trial'],max_commands=arm,commands=len(seen),elapsed_ns=ns,
                successful_attempts_per_s=48*10**9/ns,latency_ns=q,
                journal_frames=r['journal']['frames'],engine_frames=r['engine']['frames'],
                journal_wal_bytes=r['journal']['wal_bytes'],engine_wal_bytes=r['engine']['wal_bytes'],
                total_store_wal_bytes=wal, wal_bytes_per_command=wal/48,
                canonical_request_bytes=request_bytes, wal_to_canonical_request_ratio=wal/request_bytes,
                inferred_store_sync_points=2*frames, observed_sync_syscalls=None)


def verify(records,env,repo):
    require(len(records)==10 and records[0]['kind']=='config' and records[9]['kind']=='end',
            'incomplete paired campaign')
    cfg = records[0]
    require(datetime.fromisoformat(cfg['utc']) < datetime.fromisoformat(records[-1]['utc']),
            'invalid campaign dates')
    require(cfg['binary_sha256']==env['executable_sha256']==records[-1]['binary_sha256'] and
            cfg['driver_sha256']==digest(Path(__file__).with_name('paired.py')) and
            cfg['fixture_sha256']==digest(repo/'tests/velocity_group_live.py') and
            cfg['client_sha256']==digest(repo/'tests/core_qualification_guarded_live.py'),
            'different fixture, client or binary')
    require((cfg['order'],cfg['rounds'],cfg['concurrency'],cfg['wait_us'])==([1,8,8,1],6,8,1500),
            'unmatched controls')
    migrated = cfg['migrated']
    require(type(migrated) is bool, 'invalid migration mode')
    out = []
    for i,arm in enumerate(cfg['order'],1):
        marker, r = records[2*i-1:2*i+1]
        require(marker==dict(kind='start',trial=i,size=arm) and r['trial']==i,'mismatched trial')
        out.append(check_arm(r,arm,migrated))
    return dict(binary_sha256=cfg['binary_sha256'],metadata_migrated=migrated,trials=out)


if __name__ == '__main__':
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('trace',type=Path)
    p.add_argument('--repo',type=Path,required=True)
    p.add_argument('--env',type=Path,required=True)
    args = p.parse_args()
    result = verify(list(rows(args.trace)),json.loads(args.env.read_text()),args.repo)
    result['input_sha256'] = digest(args.trace)
    print(json.dumps(result,sort_keys=True,indent=2,allow_nan=False))
