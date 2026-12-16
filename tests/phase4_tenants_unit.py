"""Admission and project policy tests. No network or node startup."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import sys
import threading
import time
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
from phase4_tenants import Busy, Gate, Offline, Policy, _slug


class AdmissionTests(unittest.TestCase):
    def setUp(self):
        self.gate = Gate(1, 2)
        self.gate.set_open(True)

    def test_strict_limits(self):
        for limit in [0, -1, 65, True, 1.5]:
            with self.assertRaises(ValueError):
                Policy(parallel=limit)
        for limit in [257, False, -1]:
            with self.assertRaises(ValueError):
                Policy(waiting=limit)
        for delay in [-1, 31, float("nan"), float("inf"), True]:
            with self.assertRaises(ValueError), self.gate.permit(delay):
                self.fail("admitted invalid wait")

    def test_policy_and_names(self):
        for slug in [".", "", "../a", "org/name", "a\\b", False, "a" * 41]:
            with self.assertRaises(ValueError):
                _slug(slug)
        for tables in [(), ("a", "a"), ("A",), ("*",), ["other"]]:
            with self.assertRaises(ValueError):
                Policy(tables=tables)
        for n in (1, 3.0, 5):
            with self.assertRaises(ValueError):
                Policy(replicas=n)

    def test_releases_on_unknown_failure_and_rejects_shutdown_while_active(self):
        with self.assertRaises(ConnectionError), self.gate.permit():
            with self.assertRaises(RuntimeError):
                self.gate.set_open(False)
            raise ConnectionError
        with self.gate.permit():
            self.assertEqual(self.gate.snapshot()["active"], 1)
        self.gate.set_open(False)
        with self.assertRaises(Offline), self.gate.permit():
            self.fail("admitted while offline")
        self.assertEqual(self.gate.snapshot()["admitted"], 2)

    def test_timed_out_ticket_cannot_block_next_caller(self):
        with self.gate.permit():
            with self.assertRaises(Busy), self.gate.permit(.02):
                self.fail("exceeded concurrency")
            self.assertEqual(self.gate.snapshot()["waiting"], 0)
        with self.gate.permit():
            self.assertEqual(self.gate.snapshot()["busy"], 1)

    def test_bounded_fifo_no_barging(self):
        observed = []

        def wait_for_queue(n):
            until = time.monotonic() + 2
            while self.gate.snapshot()["waiting"] != n:
                if time.monotonic() > until:
                    self.fail("admission queue did not converge")
                time.sleep(.002)

        def worker(n):
            with self.gate.permit(4):
                observed.append(n)

        with ThreadPoolExecutor(2) as pool:
            with self.gate.permit():
                first = pool.submit(worker, 1)
                wait_for_queue(1)
                second = pool.submit(worker, 2)
                wait_for_queue(2)
                with self.assertRaises(Busy), self.gate.permit(3):
                    self.fail("queue was full")
            first.result(timeout=5)
            second.result(timeout=5)
        self.assertEqual(observed, [1, 2])
        self.assertEqual(self.gate.snapshot()["high_watermark"], 1)

    def test_shutdown_cancels_waiters_not_admitted_calls(self):
        entered, leave = threading.Event(), threading.Event()

        def admitted():
            with self.gate.permit():
                entered.set()
                leave.wait(5)

        def queued():
            with self.gate.permit(4):
                self.fail("admitted a queued caller after shutdown")

        with ThreadPoolExecutor(3) as pool:
            active = pool.submit(admitted)
            try:
                self.assertTrue(entered.wait(2))
                pending = pool.submit(queued)
                until = time.monotonic() + 2
                while self.gate.snapshot()["waiting"] != 1:
                    if time.monotonic() > until:
                        self.fail("caller did not enqueue")
                    time.sleep(.002)
                draining = pool.submit(self.gate.drain)
                with self.assertRaises(Offline):
                    pending.result(timeout=2)
                self.assertFalse(draining.done())
            finally:
                leave.set()
            active.result(timeout=2)
            draining.result(timeout=2)
        self.assertEqual(self.gate.snapshot()["active"], 0)

    def test_exact_capacity(self):
        gate = Gate(2, 0)
        gate.set_open(True)
        rendezvous = threading.Barrier(3, timeout=5)

        def work():
            with gate.permit():
                rendezvous.wait()
                rendezvous.wait()

        with ThreadPoolExecutor(2) as pool:
            tasks = [pool.submit(work) for _ in range(2)]
            rendezvous.wait()
            try:
                self.assertEqual(gate.snapshot()["active"], 2)
                with self.assertRaises(Busy), gate.permit(1):
                    self.fail("third admitted")
            finally:
                rendezvous.wait()
            for task in tasks:
                task.result()
        self.assertEqual(gate.snapshot()["active"], 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
