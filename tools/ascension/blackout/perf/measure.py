#!/usr/bin/env python3
"""Offline Blackout measurements. No credentials, network or engine imports."""
import argparse
from array import array
from collections import Counter
import gzip
import hashlib
import itertools
import json
from pathlib import Path
import re


def require(ok, message):
    if not ok:
        raise ValueError(message)


def uint(v):
    require(type(v) is int and 0 <= v < 1 << 64, 'expected unsigned 64-bit integer')
    return v


def unique(pairs):
    row = {}
    for key, value in pairs:
        require(key not in row, 'duplicate JSON field')
        row[key] = value
    return row


def nonfinite(_):
    raise ValueError('invalid JSON number')


def rows(path):
    with (gzip.open if path.suffix == '.gz' else open)(path, 'rb') as f:
        # Arguments are local evidence, not streams from a server. Never print
        # input lines on error. Keep at most one expanded operation at a time.
        for n, line in enumerate(iter(lambda: f.readline(16*1024**2 + 1), b''), 1):
            require(len(line) <= 16*1024**2 and line.endswith(b'\n'),
                    f'oversized or truncated line {n}')
            r = json.loads(line, object_pairs_hook=unique, parse_constant=nonfinite)
            require(isinstance(r, dict) and isinstance(r.get('kind'), str), f'bad event at {n}')
            yield r


def quantiles(values):
    ordered = sorted(values)
    n = len(ordered)
    if not n:
        return None
    q = {name: ordered[(n*p-1)//1000] for name, p in
         [('p50',500), ('p95',950), ('p99',990), ('p99.9',999)]}
    return dict(n=n, **q, max=ordered[-1])


def span(r):
    start, end = uint(r['start_ns']), uint(r['end_ns'])
    require(end > start, 'empty or backwards interval')
    return start, end


def field(obj, dotted):
    for k in dotted.split('.'):
        if obj is None:
            return None
        obj = obj.get(k)
    return None if obj is None else uint(obj)


def gauge(v):
    if None in v:
        return None
    return dict(first=v[0], last=v[-1], max=max(v), delta=v[-1]-v[0])


# Counters are process-local. Engine aggregate SQL statistics that may be
# reconstructed or reset by a checkpoint are intentionally excluded.
COUNTERS = ('replication_tx_frame_bytes', 'group_commit.commands',
            'group_commit.engine_wal_bytes', 'group_commit.journal_wal_bytes',
            'group_commit.engine_frames', 'group_commit.journal_frames',
            'maintenance.published', 'maintenance.failed', 'maintenance.cancelled',
            'parallel_reads.completed', 'metrics.timing_phases.journal_persist.calls',
            'metrics.timing_phases.engine_apply.calls')
GAUGES = {'debt_bytes':'maintenance.debt_bytes', 'retirement_bytes':'maintenance.retirement_bytes',
          'journal_active_wal_bytes':'storage.wal_bytes',
          'engine_active_wal_bytes':'engine.storage.wal_bytes'}


def members(r):
    result = {}
    for s in r['voter_status'] if 'voter_status' in r else [r['status']]:
        vid = uint(s['id'])
        require(vid and vid not in result, 'missing/duplicate voter')
        if 'voter_id' in s or 'voter_id' in r:
            require(uint(s.get('voter_id', r.get('voter_id'))) == vid, 'wrong voter id')
        # A PID on its own can be reused. Both identifiers are required.
        pid, boot = s.get('pid', r.get('pid')), s.get('boot_id', r.get('boot_id'))
        stamp = None if pid is None or boot is None else (uint(pid), uint(boot))
        result[vid] = (stamp, s)
    require(result, 'empty voter sample')
    return result


def total(series):
    return sum(series) if None not in series else None


def sampled(samples, t0, t1, voters):
    if not samples:
        return None
    t = [uint(x['at_ns']) for x in samples]
    require(all(b > a for a, b in itertools.pairwise(t)), 'non-increasing sample timestamps')
    snaps = [members(r) for r in samples]
    ids = sorted(set().union(*(s.keys() for s in snaps)))
    coverage = all(set(s) == set(range(1, voters+1)) for s in snaps)
    by_voter = {}
    for i in ids:
        epochs = [s.get(i, (None, None)) for s in snaps]
        stable = len(epochs) > 1 and epochs[0][0] and all(x[0] == epochs[0][0] for x in epochs)
        deltas = {}
        for name in COUNTERS:
            v = [field(s, name) for _, s in epochs]
            for j, (a, b) in enumerate(itertools.pairwise(v)):
                if None not in (a, b) and epochs[j][0] and epochs[j][0] == epochs[j+1][0]:
                    require(a <= b, f'decreasing {name} within a process')
            deltas[name] = v[-1]-v[0] if stable and None not in v else None
        by_voter[i] = deltas
    totals = {k: total([v[k] for v in by_voter.values()]) if coverage else None for k in COUNTERS}
    gauges = {k:gauge([field(x, k) for x in samples]) if coverage else None
              for k in ('rss_kib', 'storage_bytes')}
    for k, path in GAUGES.items():
        gauges[k] = (gauge([total([field(s, path) for _, s in snap.values()]) for snap in snaps])
                     if coverage else None)
    count = totals['group_commit.commands']
    wal = total([totals[k] for k in ('group_commit.engine_wal_bytes','group_commit.journal_wal_bytes')])
    return dict(n=len(t), voter_ids=ids, complete_voter_sets=coverage,
                largest_sample_interval_ns=max((b-a for a,b in itertools.pairwise(t)),default=None),
                first_ns=t[0], last_ns=t[-1], brackets_window=t[0] <= t0 and t[-1] >= t1,
                per_voter_deltas=by_voter, deltas=totals, **gauges,
                grouped_wal_bytes_per_grouped_command=(
                    wal/count if len(ids) == 1 and count and wal is not None else None))


def digest(path):
    h = hashlib.sha256()
    with path.open('rb') as f:
        for chunk in iter(lambda: f.read(1024**2), b''):
            h.update(chunk)
    return h.hexdigest()


def report(path, phase='load', minimum_seconds=0):
    """Build raw client timing and server sample evidence. Not a correctness oracle."""
    path = Path(path)
    fingerprint = digest(path)
    start, end, w, config, closed = None, None, None, None, None
    seq = 0
    durations = {k:array('Q') for k in ('all','ack','rejected','ambiguous')}
    acks = array('Q')
    classes = {'sql':Counter(), 'query':Counter()}
    timing_by_type = {k:array('Q') for k in classes}
    samples, recoveries = [], []
    delay_fault = False
    for n, r in enumerate(rows(path)):
        kind = r['kind']
        require(closed is None and kind not in ('failure', 'failed'), 'failed or trailing record')
        if kind == 'run':
            require(n == 0, 'run must be first')
            config = r
        elif kind == 'complete':
            require(uint(r['operations']) == seq, 'operation count mismatch')
            closed = r
        elif kind == 'recovery':
            a,b = span(r)
            recoveries.append(dict(phase=r['phase'], label=r['label'], duration_ns=b-a))
        elif kind == 'fault' and r.get('label') == 'delays':
            delay_fault = True
        elif kind == 'op':
            seq += 1
            require(uint(r['seq']) == seq, 'missing, duplicate or reordered op')
            if r['phase'] == phase:
                a,b = span(r)
                start = a if start is None else min(a, start)
                end = b if end is None else max(b, end)
                result, cat = r['response'], r['request']['type']
                require(cat in classes, 'unknown client request')
                if result is None or result.get('code') in ('TIMEOUT', 'LEADERSHIP_CHANGED'):
                    disposition = 'ambiguous'
                    require(result is None or result.get('ok') is False, 'invalid ambiguity')
                else:
                    require(type(result.get('ok')) is bool, 'missing reply disposition')
                    disposition = 'ack' if result['ok'] else 'rejected'
                require(r['outcome'] == disposition, 'outcome differs from reply')
                durations['all'].append(b-a)
                durations[disposition].append(b-a)
                timing_by_type[cat].append(b-a)
                classes[cat][disposition] += 1
                if disposition == 'ack':
                    acks.append(b)
        elif kind == 'window' and r['phase'] == phase:
            require(w is None, 'duplicate timing window')
            w = span(r)
        elif kind == 'sample' and r['phase'] == phase:
            samples.append(r)
    require(config and closed, 'missing run or completion marker')
    require(w and start is not None and w[0] <= start <= end <= w[1], 'missing or incorrect window')
    elapsed = w[1] - w[0]
    require(elapsed >= uint(minimum_seconds)*10**9, 'shorter than requested duration')
    if phase == 'load' and 'seconds' in config:
        require(elapsed >= uint(config['seconds'])*10**9, 'declared duration not reached')
        require('elapsed_load_ns' in closed, 'missing completion clock')
    if phase == 'load' and 'elapsed_load_ns' in closed:
        require(uint(closed['elapsed_load_ns']) == elapsed, 'completion clock mismatch')
    require(re.fullmatch('[a-f0-9]{64}',config.get('binary_sha256','')), 'missing executable hash')
    if 'binary_sha256' in closed:
        require(closed['binary_sha256'] == config.get('binary_sha256'), 'executable changed')
    voters = config.get('voter_count')
    require(uint(voters) in (1,3,5), 'unrecognized topology')
    require(fingerprint == digest(path), 'input changed during report')
    latency = {k:quantiles(v) for k,v in durations.items()}
    ack_gap = max(b-a for a,b in itertools.pairwise(itertools.chain([w[0]], sorted(acks), [w[1]])))
    return dict(input_sha256=fingerprint, binary_sha256=config.get('binary_sha256'),
                phase=phase, voter_count=voters, seed=config.get('seed'),
                delay_injection_drill=delay_fault, cycle_floor_ms=config.get('cycle_floor_ms'),
                declared_seconds=config.get('seconds'),
                start_ns=w[0], end_ns=w[1], elapsed_ns=elapsed,
                first_dispatch_ns=start, last_return_ns=end,
                attempts_per_s=len(durations['all'])*10**9/elapsed, ack_per_s=len(acks)*10**9/elapsed,
                outcomes={k:len(v) for k,v in durations.items() if k != 'all'}, by_request=classes,
                by_request_latency_ns={k:quantiles(v) for k,v in timing_by_type.items()},
                latency_ns=latency, percentile_method='nearest rank',
                max_foreground_call_ns=latency['all']['max'], max_ack_free_ns=ack_gap,
                recoveries=recoveries, sampled=sampled(samples,*w,voters),
                observed_sync_syscalls=None, device_write_amplification=None,
                observed_total_wal_bytes_appended=None)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='mode', required=True)
    rep = sub.add_parser('report')
    rep.add_argument('trace',type=Path)
    rep.add_argument('--phase',default='load')
    rep.add_argument('--minimum-seconds',type=int,default=0)
    env = sub.add_parser('env')
    env.add_argument('--db-dir',type=Path,required=True)
    env.add_argument('--binary',type=Path,required=True)
    env.add_argument('--rustc',type=Path,help='file containing rustc --version at build time')
    args = parser.parse_args()
    if args.mode == 'report':
        data = report(args.trace, args.phase, args.minimum_seconds)
    else:
        from host import capture
        data = capture(args.db_dir, args.binary, args.rustc)
    print(json.dumps(data, sort_keys=True, indent=2, allow_nan=False))
