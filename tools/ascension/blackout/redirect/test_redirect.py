"""Offline regression and evidence-corruption tests; synthetic fixtures, NOT native evidence."""
import copy, json, os, sys, unittest
from pathlib import Path
from redirect_gate import BASE_BIN, QUERY, verify

def fixture():
    h='1'*64
    parts=[
      ('begin',dict(voters=5,binary_sha256=BASE_BIN,driver_sha256=h)),
      ('seed',dict(leader=1,index=4,term=1,rows=[[1,7]])),
      ('kill',dict(voter=1)),
      ('new_leader',dict(leader=2,index=5,term=2,last_kind='noop')),
      ('rejoin',dict(voter=1,index=5,role='follower',term=2)),
      ('redirect',dict(request=QUERY,target=1,code='NOT_LEADER',ok=False,hint=2,term=2)),
      ('repeat_read',dict(request=QUERY,target=2,term=2,index=5,read_path='quorum',rows=[[1,7]])),
      ('new_write',dict(target=2,index=6,term=2,affected=1)),
      ('final',dict(index=6,term=2,read_path='quorum',rows=[[1,18]],voters=[
          dict(id=i,commit=6,applied=6,term=2,role='leader' if i==2 else 'follower',hash=h) for i in range(1,6)])),
      ('complete',{})]
    return [dict(kind=k,t_ns=i,**v) for i,(k,v) in enumerate(parts)]

class Gates(unittest.TestCase):
    def events(self):
        src=os.environ.get('TITAN_REDIRECT_CAPTURE')
        return [json.loads(l) for l in Path(src).read_text().splitlines()] if src else fixture()
    def test_control(self):
        r=verify(self.events()); self.assertTrue(r['planned_replacement_verified'])
        self.assertFalse(r['strict_soak_qualified'])
    def test_tampering(self):
        def alter(idx,key,value):
            return lambda a:a[idx].__setitem__(key,value)
        cases={
            'voter count':alter(0,'voters',3),'binary mismatch':alter(0,'binary_sha256','0'*64),
            'no fault':lambda a:a.pop(2),'old leader reused':lambda a:a[3].update(leader=a[1]['leader']),
            'stale term':lambda a:a[3].update(term=a[1]['term']),
            'missing fence':alter(3,'last_kind','sql'),'rejoin not applied':alter(4,'index',-1),
            'ack not redirect':alter(5,'ok',True),'wrong hint':alter(5,'hint',None),
            'changed query':alter(6,'request',dict(type='sql',sql='INSERT INTO ledger VALUES (2,1)')),
            'nonquorum read':alter(6,'read_path','local'),'stale answer':alter(6,'rows',[[1,0]]),
            'changed read index':alter(6,'index',-1),'extra write index':lambda a:a[7].update(index=a[6]['index']+2),
            'unaffected write':alter(7,'affected',0),'double applied':alter(8,'rows',[[1,29]]),
            'missing member':lambda a:a[8]['voters'].pop(),'unapplied':lambda a:a[8]['voters'][0].update(applied=0),
            'disagreement':lambda a:a[8]['voters'][0].update(hash='f'*64),
            'missing completion':lambda a:a.pop(),'bad timing':alter(8,'t_ns',-1),
        }
        for label, fn in cases.items():
            with self.subTest(case=label):
                es=copy.deepcopy(self.events()); fn(es)
                with self.assertRaises((ValueError,TypeError)): verify(es)

if __name__=='__main__': unittest.main()
