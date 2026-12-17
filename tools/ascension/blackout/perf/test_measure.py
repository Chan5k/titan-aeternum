"""Synthetic fixtures only. Never count them as native evidence."""
import gzip
import json
import tempfile
import unittest
from pathlib import Path

from measure import report, quantiles
from verify_paired import check_arm


def status(i, n, boot=1):
    return dict(id=i, pid=i + 10, boot_id=boot, replication_tx_frame_bytes=i*n,
                maintenance=dict(debt_bytes=i + n, published=n),
                group_commit=dict(commands=n, engine_wal_bytes=2*n, journal_wal_bytes=3*n))


def sample(t, n):
    return dict(kind='sample', phase='load', at_ns=t, rss_kib=100+n,
                storage_bytes=1000-n, voter_status=[status(i,n) for i in [1,2,3]])


def op(i, start, end, outcome='ack'):
    return dict(kind='op', phase='load', seq=i, start_ns=start, end_ns=end,
                request=dict(type='query' if i == 2 else 'sql'), outcome=outcome,
                response=None if outcome == 'ambiguous' else dict(ok=outcome=='ack'))


def fixture():
    # Emit order does not imply completion order. Window duration = 0.5 s.
    return [sample(5,1), op(1,11,410), op(2,12,100), op(3,411,810,'rejected'),
            op(4,811,900,'ambiguous'),sample(500000020,4),
            dict(kind='window',phase='load',start_ns=10,end_ns=500000010),
            dict(kind='recovery',phase='restart',label='spawn_to_read',start_ns=100,end_ns=400)]


class Gate(unittest.TestCase):
    def run_trace(self, records, z=False, voters=3, envelope=True, **kwargs):
        if envelope:
            records = [dict(kind='run',voter_count=voters,binary_sha256='0'*64)] + records + [
                dict(kind='complete',operations=4)]
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / ('trace.jsonl.gz' if z else 'trace.jsonl')
            with (gzip.open if z else open)(p,'wt') as f:
                for r in records:
                    print(r if isinstance(r,str) else json.dumps(r),file=f)
            return report(p, **kwargs)

    def test_exact_ranks(self):
        q = quantiles(range(1000,0,-1))
        self.assertEqual([q[k] for k in ('n','p50','p95','p99','p99.9','max')],
                         [1000,500,950,990,999,1000])
        self.assertEqual(quantiles([2,4,1])['p99.9'],4)
        self.assertIsNone(quantiles([]))

    def test_clocks_outcomes(self):
        for z in [True,False]:
            r = self.run_trace(fixture(),z)
            self.assertEqual(r['attempts_per_s'],8)
            self.assertEqual(r['ack_per_s'],4)
            self.assertEqual(r['latency_ns']['all']['n'],4)
            self.assertEqual(r['latency_ns']['ack']['p50'],88)
            self.assertEqual(r['by_request_latency_ns']['query']['p50'],88)
            self.assertEqual(r['max_foreground_call_ns'],399)
            self.assertEqual(r['max_ack_free_ns'],500000010-410)
            self.assertEqual(r['outcomes'],dict(ack=2,rejected=1,ambiguous=1))
            self.assertEqual(r['recoveries'][0]['duration_ns'],300)
            self.assertIsNone(r['observed_sync_syscalls'])

    def test_samples(self):
        r=self.run_trace(fixture())['sampled']
        self.assertEqual(r['storage_bytes']['delta'],-3)
        self.assertEqual(r['debt_bytes']['max'],18)
        self.assertEqual(r['deltas']['replication_tx_frame_bytes'],18)
        self.assertTrue(r['brackets_window'])
        self.assertIsNone(r['grouped_wal_bytes_per_grouped_command'])

    def test_single(self):
        records=fixture()
        for row in [records[0],records[5]]:
            row['status']=row.pop('voter_status')[0]
            row['boot_id']=row['status'].pop('boot_id')
            row['pid']=row['status'].pop('pid')
        self.assertEqual(self.run_trace(records,voters=1)['sampled']['grouped_wal_bytes_per_grouped_command'],5)
        records[5]['boot_id']=2
        self.assertIsNone(self.run_trace(records,voters=1)['sampled']['deltas']['replication_tx_frame_bytes'])

    def test_missing_envelope(self):
        run = dict(kind='run',voter_count=3,binary_sha256='0'*64)
        done = dict(kind='complete',operations=4)
        for records in [fixture()+[done], [run]+fixture(), [run]+fixture()+[dict(done,operations=5)],
                        [dict(run,seconds=1)]+fixture()+[dict(done,elapsed_load_ns=500000000)],
                        [run]+fixture()+[dict(done,binary_sha256='1'*64)]]:
            with self.assertRaises(ValueError):
                self.run_trace(records,envelope=False)

    def test_absence_not_zero(self):
        records=fixture()
        del records[5]['voter_status'][0]['replication_tx_frame_bytes']
        self.assertIsNone(self.run_trace(records)['sampled']['deltas']['replication_tx_frame_bytes'])
        self.assertIsNone(self.run_trace(records[1:5]+records[6:])['sampled'])

    def test_bad_evidence(self):
        changes=[(1,{'start_ns':-1}),(2,{'seq':1}),(1,{'response':{'ok':False}}),
                 (2,{'end_ns':500000011}),(1,{'start_ns':False}),(2,{'outcome':'unknown'})]
        for i,k in changes:
            records=fixture()
            records[i].update(k)
            with self.assertRaises(ValueError):
                self.run_trace(records)
        records=fixture()
        records[5]['voter_status'][1]['replication_tx_frame_bytes']=0
        with self.assertRaises(ValueError):
            self.run_trace(records)
        for items in [fixture()[:-2],fixture()+[fixture()[6]],fixture()+['{'],
                      fixture()+['{"kind":"a","kind":"b"}'],[fixture()[6]]]:
            with self.assertRaises(ValueError):
                self.run_trace(items)
        with self.assertRaises(ValueError):
            self.run_trace(fixture(),minimum_seconds=1)


class PairedGate(unittest.TestCase):
    def setUp(self):
        def witness(i,t,v4,seq,wal):
            layer = dict(sequence=seq,checkpoint_sequence=0,wal_bytes=wal)
            return dict(index=i,term=t,v4=v4,incremental=True,journal=layer.copy(),engine=layer.copy())
        value,hist=0,[]
        for i in range(1,49):
            value=2*value+i
            hist.append(dict(n=i,index=i+4,start_ns=10000*((i-1)//8)+i,end_ns=10000*((i-1)//8)+i+1000))
        layer=dict(frames=6,through=11,wal_bytes=600)
        self.raw=dict(kind='result',trial=2,check='native-burst',max_commands=8,wait_us=1500,
                      concurrency=8,count=48,elapsed_ns=100000,history=hist,ordered_value=value,
                      latency_us={str(k):1 for k in [50,95,99,99.9,100]},
                      metrics=dict(max_commands=8,max_wait_us=1500,sizes={'8':6},commands=48,
                                   journal_frames=6,engine_frames=6,engine_wal_bytes=600,journal_wal_bytes=600),
                      pre_migration=witness(3,1,False,3,200),initial=witness(4,2,True,5,300),
                      final=witness(52,2,True,11,900),reopened=witness(53,3,True,12,960),
                      engine=layer.copy(),journal=layer.copy(),store_wal_bytes_per_write=25)

    def test_paired_replay(self):
        self.assertEqual(check_arm(self.raw,8,True)['commands'],48)

    def test_missing_ack(self):
        self.raw['history'].pop()
        with self.assertRaises(ValueError):
            check_arm(self.raw,8,True)

    def test_time_reversal(self):
        self.raw['history'][0]['start_ns'] = self.raw['elapsed_ns']+1
        with self.assertRaises(ValueError):
            check_arm(self.raw,8,True)

    def test_forged_latency(self):
        self.raw['latency_us']['99.9'] = 0.1
        with self.assertRaises(ValueError):
            check_arm(self.raw,8,True)

    def test_moved_frame(self):
        self.raw['engine']['through'] += 1
        with self.assertRaises(ValueError):
            check_arm(self.raw,8,True)

    def test_wrong_ordered_result(self):
        self.raw['ordered_value'] -= 1
        with self.assertRaises(ValueError):
            check_arm(self.raw,8,True)

    def test_zeroed_wal(self):
        self.raw['journal']['wal_bytes'] = 0
        with self.assertRaises(ValueError):
            check_arm(self.raw,8,True)

    def test_dropped_migration(self):
        self.raw['reopened']['v4'] = False
        with self.assertRaises(ValueError):
            check_arm(self.raw,8,True)


if __name__ == '__main__':
    unittest.main()
