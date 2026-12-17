#!/usr/bin/env python3
"""Transport-cap tests only. Socket is mocked and no TITAN process is started."""
from types import SimpleNamespace
import unittest
from unittest.mock import patch
import natural_phase_capture as cap

class MockSocket:
    def __init__(self, chunks=None, hang=False):
        self.chunks=iter(chunks) if chunks is not None else None
        self.hang=hang
        self.read=0
        self.deadlines=[]
    def __enter__(self): return self
    def __exit__(self,*_): pass
    def sendall(self,_): pass
    def settimeout(self,t): self.deadlines.append(t)
    def recv(self,n):
        if self.hang: raise TimeoutError()
        if self.chunks is None: data=b" " * n
        else: data=next(self.chunks,b"")
        assert len(data)<=n
        self.read+=len(data)
        return data

class TerminalTransport(unittest.TestCase):
    def probe(self,sock):
        c=SimpleNamespace(processes={1:SimpleNamespace(poll=lambda:None)},ports={1:1},
                          admin="synthetic-testing-only")
        with patch.object(cap.socket,"create_connection",return_value=sock):
            return cap._probe(c,1,lambda *_: self.fail("unexpected validation"))
    def test_exact_cap_without_newline_is_rejected_and_never_overshoots(self):
        sock=MockSocket()
        self.assertEqual(self.probe(sock)["outcome"],"schema-or-budget-rejected")
        self.assertEqual(sock.read,512*1024)
        self.assertTrue(all(0<t<=1.5 for t in sock.deadlines))
    def test_a_second_frame_is_not_admitted(self):
        sock=MockSocket([b'{"ok":false}\n{"ok":false}\n'])
        self.assertEqual(self.probe(sock)["outcome"],"schema-or-budget-rejected")
    def test_timeout_has_no_second_connection(self):
        sock=MockSocket(hang=True)
        self.assertEqual(self.probe(sock)["outcome"],"timeout")
        self.assertEqual(sock.read,0)
        self.assertEqual(len(sock.deadlines),2)

if __name__=="__main__":
    unittest.main(verbosity=2)
