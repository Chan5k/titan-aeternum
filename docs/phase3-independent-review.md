# TITAN Phase III | Independent adversarial checks

Reviewer: p3_review. No implementation ownership. No earlier cluster, running console, or candidate data directories were modified. This is a bounded review, not certification. A baseline pass does not imply a release pass.

## Findings and disposition

1. **Launcher identity (code inspection).** Initially the launcher's disk hash check did not establish the build of an already running node. This could accept a previous rehearsal after a binary replacement. On reread, the supervisor publishes a SHA-256 with its marker and the launcher checks it against the configured expected hash, rejects mismatches and checks /readyz. This is a local startup guard, not process attestation. I did not perform a live build replacement. The WSL supervisor still deliberately exits on a voter exit and tears down its peers in cleanup. It is not a production high-availability supervisor. Native failover in the isolated lab cannot be attributed to the interactive launcher.
2. **Offline backup lineage (reproduced).** Two independently initialized three-voter groups had the same membership and commit index (3), but different witness values and SQL hashes. Both captures were accepted in one repository. A timestamp selecting B verified B rather than A. An earlier-than-first timestamp was rejected. This deliberately violated the operator precondition, not the stated one-group guarantee. The archive has no immutable group identity. Never mix groups in one repository; verify the exact point and digest against an independently trusted record. The time selector selects captures, not commits between captures. No host power-loss, online, or distributed snapshot guarantee was tested.
3. **Evidence trust (reproduced).** The original rehearsal's raw snapshot and integrity trace hashes matched its summary and replay. Seven in-memory changes were rejected: missing ACK, duplicate entry, divergent replica index, same leader on failover, changed ACK value, absent final pass and invalid minority split. Replacing the reported pre-crash image digest with 64 zeroes was accepted by bare replay. A trusted hash for the original journal would detect the change; the replay alone cannot authenticate an image or prove the events occurred. No on-disk evidence was changed.
4. **Post-benchmark convergence (code inspection).** Initial Blackout collected final state without an explicit convergence gate. The revised path now waits for convergence and then samples aligned states. This supplements the earlier recovery check. Preserve all voter IDs, indexes and image digests when reviewing raw outputs. Demo compares the recovered ledger to the expected committed rows; checking private unfinished work is absent from the committed view and later issuing ROLLBACK is not evidence that every pending transaction is automatically forgotten on restart.
5. **No universal speedup.** Recomputed prior/current pooled SQL medians from uncensored samples; the dense case was slower. These timings do not establish end-to-end replicated request latency.

## Independent observations

The two private native experiments used Linux under WSL and SHA-256
`4edf6bc4eaa5dd161028ee9d132eb21e64f29b5fa2f48a9f376f6f81ae2bf75c`
(baseline, not the integrated query candidate). The backup SQL hashes were
`6dea49efbf623e9055e011340ed8ab8e39eb8ac7dd768c5d8a666dfb8333d0db`
and `40d6789b28e96f86be9b8714a48cabddeb076ac7e3306562bcc4b20d8e66003d`.

* Window arithmetic: 12,000 seeded timestamps matched independently enumerated half-open interval memberships. These are timestamp cases, **not** Raft seeds.
* Five private voters: published and consumed 20 deltas of +10, with disjoint event times starting at epoch zero. Observed quantity 200; 59 overlapping window contributions totaling 590, not 590 units of source inventory. The view capped at 30 entries. The first event ID returned the original record on identical retry; changing its payload failed. The five replicas converged at index 438 in this run. After killing and restarting these five private subprocesses only, retrying the first ID preserved quantity 200. This is an application outbox with a 1,024-event retention ceiling per partition. No arbitrary SQL changefeed, external exactly-once effect, or unbounded stream is implied.
* Rehearsal summary `blackout-1797432897982343065.json`, journal `demo-889a3c53.jsonl`: 1,000 records, 33 acknowledgements, balance sum 200,000. The 0.624 s failover and 0.507 s recovery are **reported**, not independent stopwatch measurements. I replayed this rehearsal, not a 10-million-row or multi-region run.
* Inspected indexed join guards: right primary/unique equijoin, actual outer cardinality, cost and probe ceiling, compatible encodings, stable hit ordering, fallback on unsupported shapes. EXPLAIN is provisional; ANALYZE observes execution. Reviewed source SHA-256 `239802f9b01efa182306c3984f6375e3248e8b3b2bf449454116395018e42f00`. I checked matching SQL and expected values, 21 samples per run and recorded medians. I did not run the SQL adapter or the PostgreSQL oracle in this review.

| SQL engine case | Prior median ms | Current median ms |
| --- | ---: | ---: |
| pk_1 | 20.835348 | 0.008458 |
| unique_1 | 21.880692 | 0.007957 |
| selective_5 | 16.655897 | 0.457174 |
| dense_10000 | 20.558196 | 22.101173 |

## Reproduce the checks

Run each block in a separate Python 3.11+ process from the Phase III root via stdin (`python3 -B -`). Do not enable -O. For the native blocks use a private Linux/WSL workspace, an executable local build at the indicated path, and free loopback ports 32141-32145. Check the binary hash before comparing builds; to test another revision substitute a trusted executable and log its digest. Lab directories are temporary. Hash values, IDs, timings and Raft indexes can vary. The offline block also covers later summaries in the same folder if present; the review above pertains only to the named rehearsal.

### Private capture lineage and event-time reference

```python
from pathlib import Path
import tempfile,sys,json,os,datetime
sys.path[:0]=['tools','tests']
from phase3_backup_live import cluster
import phase3_backup as b
from phase3_stream import windows
import random
from itertools import chain
rng=random.Random(74123)
for i in range(12000):
    t=rng.randrange(0,253402300800000)
    actual=set(windows(t))
    expected={(kind,s) for kind,step in [('sliding',30000),('tumbling',60000)] for s in range(max(0,(t//step-3)*step),(t//step+2)*step,step) if s<=t<s+60000}
    assert actual==expected
print('window property checks: 12000',flush=True)
binary=Path('.titan-local/titan-phase3-baseline-linux').resolve()
with tempfile.TemporaryDirectory(prefix="titan-p3-independent-") as d:
    base=Path(d)
    source=base/'private';repo=base/'repo'
    for suffix in ('A','B'):
        home=source/suffix
        with cluster(binary,home) as (aligned,request):
            node=aligned()['id']
            request(node,'sql',sql='CREATE TABLE witness(id INT PRIMARY KEY, label TEXT)')
            request(node,'sql',sql='INSERT INTO witness VALUES (1,?)',params=[suffix])
            state=aligned()
        captured=b.create(repo,{i:home/f'voter{i}' for i in [1,2,3]},binary)
        if suffix=='A':
            before=captured
        else:
            assert captured['data_sha256']!=before['data_sha256']
            selected=b.recover(repo,binary,at=captured['captured_utc'])
            assert selected['data_sha256']==captured['data_sha256']
            print("different, independently initialized clusters accepted in shared archive; documented operator invariant only",flush=True)
        print('capture:',suffix, captured['commit_index'],captured['data_sha256'])
    try: b.recover(repo,binary,at='1970-01-01T00:00:00Z')
    except ValueError: print('correct rejection of early date')
    else: raise Exception('wrong point selection')
```

### Private stream and restart

```python
from pathlib import Path
import tempfile,sys,json,os,datetime,secrets
sys.path[:0]=['tools','tests']
import titan_client
baseport=32140
titan_client.PORT_BASE=baseport
from phase2_native import local_scope, Native
from phase3_stream import Stream, InvariantError
import demo
binary=Path('.titan-local/titan-phase3-baseline-linux').resolve()
with tempfile.TemporaryDirectory(prefix="titan-p3-independent-") as d:
    base=Path(d)
    lab=Native(binary,base)
    assert lab.endpoints[1]=="127.0.0.1:32141"
    with local_scope(lab):
        client=titan_client.Client()
        stream=Stream(client)
        stream.install(['risk'],partitions=1,max_lag=128)
        first=stream.publish('x0','A',0,0,10)
        for i in range(1,20):
            stream.publish(f'x{i}','A',0,120000*i,10)
        for i in range(20):
            event=stream.consume('risk',0)
            assert event.seq==i+1
        assert stream.consume('risk',0)==None
        assert stream.publish('x0','A',0,0,10)==first
        assert client.query("SELECT quantity FROM omega_source")["rows"]==[[200]]
        assert client.query("SELECT SUM(samples),SUM(net_delta) FROM omega_windows")["rows"]==[[59,590]]
        print('20 events past receipt window, 590 across sliding+tumbling, 200 committed quantity; dedup non-rotating')
        assert len(stream.view('risk',0))==30
        print('dashboard capped at 30, correct')
        try: stream.publish('x0','A',0,0,-10)
        except ValueError: pass
        else: raise Exception('inconsistent ID')
        end=demo.wait_converged()
        print('full nodes committed at',end)
        lab.action('kill','-s','SIGKILL')
        lab.action('up','-d')
        assert stream.publish('x0','A',0,0,10)==first
        assert client.query("SELECT quantity FROM omega_source")["rows"]==[[200]]
        print('same ID and quantity after full private restart')
```

### Offline benchmark and journal checks

```python
from pathlib import Path
import json,sys,hashlib,copy,statistics
sys.path.insert(0,'tools')
import verify_evidence as v
ev=Path('evidence')
before={}
for rev in ('prior','current'):
    rows={}
    for i in [1,2]:
        p=json.loads((ev/f'phase3-query-{rev}-{i}.json').read_text())
        for s in p['samples']:
            k=s['case']
            before.setdefault(k,(s['sql'],s['expected']))
            if before[k]!=(s['sql'],s['expected']): raise AssertionError('condition drift')
            assert len(s['samples_ns'])==21
            assert statistics.median(s['samples_ns'])==s['median_ns']
            rows.setdefault(k,[]).extend(s['samples_ns'])
    print(rev,{k:round(statistics.median(samples)/1e6,6) for k,samples in rows.items()})
print('query',hashlib.sha256(Path('src/sql/query.rs').read_bytes()).hexdigest())
for f in (ev/'phase3-blackout').glob('blackout-*.json'):
    summary=json.loads(f.read_text())
    for name in ['snapshot','integrity']:
        t=f.parent/summary[name+'_trace']
        assert hashlib.sha256(t.read_bytes()).hexdigest()==summary[name+'_sha256']
    events=[v.decode(line) for line in t.read_bytes().splitlines()]
    result=v.replay(t.stem[5:],events)
    assert result==summary['result']
    print(t.name,'summary verified',result['acknowledgements'],result['records'],result['total_balance'])
    for title,mutate in [
        ('missing_ack',lambda es:es.pop(next(i for i,e in enumerate(es) if e['event']=='durable-ack'))),
        ('duplicate',lambda es:es.insert(4,es[4])),
        ('recovered index',lambda es:next(e for e in es if e['event']=='recovery')['replica_indices'].__setitem__('4',[1,99])),
        ('declared hash',lambda es:next(e for e in es if e['event']=='replicas-converged').update(data_sha256='0'*64)),
        ('same leader',lambda es:next(e for e in es if e['event']=='leader-failover').update(new=es[0]['node'])),
        ('invented ack',lambda es:next(e for e in es if e['event']=='durable-ack').update(value=-1)),
        ('missing proof', lambda es:es.pop(-1)),
        ('invalid majority size',lambda es:next(e for e in es if e['event']=='minority-refused').update(minority=[1],majority=[2,3,4,5]))
        ]:
        candidate=copy.deepcopy(events)
        mutate(candidate)
        try: v.replay(t.stem[5:],candidate)
        except ValueError: print('rejected:',title)
        else: print('accepted:',title)

```
