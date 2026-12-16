"""Create a labeled, deterministic example table on TITAN Phase V's isolated local cluster only."""
from pathlib import Path
import sys
sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'tools'))
from titan_client import Client, ADDR, PORT_BASE
if ADDR!='127.0.0.1' or PORT_BASE!=9590:
    raise RuntimeError('Expected the Phase V loopback cluster, ports 9591–9595.')
client=Client()
def demo_value(i):
    return [i,'batch-'+str(i).zfill(3),['review','pending','processed'][i%3],(i*257)%9203]
entries=[demo_value(i) for i in range(1,121)]
status=client.status(1)
if not any(table['name']=='monolith_demo' for table in status['catalog']):
    with client.transaction() as tx:
        tx.sql('CREATE TABLE monolith_demo (id INTEGER PRIMARY KEY, label TEXT, stage TEXT, amount_cents INTEGER)')
        tx.sql('INSERT INTO monolith_demo VALUES '+','.join("({},'{}','{}',{})".format(*row) for row in entries))
actual=client.query('SELECT * FROM monolith_demo ORDER BY id')['rows']
if actual!=entries:
    raise RuntimeError('Existing demo table differs; not overwriting any rows.')
print('Verified all',len(actual),'monolith_demo rows by quorum read.')
