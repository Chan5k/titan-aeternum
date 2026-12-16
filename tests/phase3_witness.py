"""Regression: concurrent acknowledgement writers never lose witness lines."""
import contextlib
from concurrent.futures import ThreadPoolExecutor
import io
import json
from pathlib import Path
import sys
import tempfile
import threading
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"tools"))
from demo import report

class TestWitness(unittest.TestCase):
    def test_concurrent_append_keeps_every_record(self):
        with tempfile.TemporaryDirectory() as tempat, contextlib.redirect_stdout(io.StringIO()):
            target=Path(tempat)/"parallel.jsonl"
            barrier=threading.Barrier(8)
            def writer(i):
                barrier.wait(timeout=10)
                for seq in range(32):
                    report(target,"ack",writer=i,sequence=seq)
            with ThreadPoolExecutor(8) as pool:
                self.assertEqual(len(list(pool.map(writer,range(8)))),8)
            recorded=[json.loads(line) for line in target.read_text().splitlines()]
            self.assertEqual(len(recorded),256)
            for i in range(8):
                self.assertEqual([x["sequence"] for x in recorded if x["writer"]==i],list(range(32)))

if __name__=="__main__":
    unittest.main()
