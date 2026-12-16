"""Positive and deliberately corrupted history controls. No socket or Docker calls."""
import copy
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
from phase2_chaos import CheckFailure, INITIAL, history


def pair(net):
    return [[1, INITIAL - net], [2, INITIAL + net]]


def observation(stage):
    return dict(event="observation", stage=stage, ledger=[[1, 25, INITIAL]], balances=pair(25), fences=[[8, 41]])


def transfer():
    return [dict(event="invoke", id=1, kind="transfer", delta=25), dict(event="return", id=1, outcome="ack", prior=INITIAL)]


def read(net, key=2):
    return [dict(event="invoke", id=key, kind="read"), dict(event="return", id=key, outcome="read", balances=pair(net))]


class HistoryControls(unittest.TestCase):
    def setUp(self):
        self.events = transfer() + read(25) + [
            dict(event="majority", key=8, value=41, leader=3, minority=[1, 2]),
            dict(event="minority", key=8, value=-41, leader=1, outcome="TIMEOUT"),
            observation("before"), observation("after")]

    def reject(self, text):
        with self.assertRaisesRegex(CheckFailure, text):
            history(self.events)

    def test_confirmed(self):
        self.assertEqual(history(self.events)["outcomes"], {"ack": 1, "read": 1})

    def test_overlapping_reads_need_not_finish_in_serial_order(self):
        old = read(0, 3)
        self.events = [old[0]] + self.events[:4] + [old[1]] + self.events[4:]
        self.assertEqual(history(self.events)["outcomes"]["read"], 2)

    def test_stale_read(self):
        self.events[2:4] = read(0)
        self.reject("real-time inversion")

    def test_impossible_intermediate_read(self):
        self.events[2:4] = read(20)
        self.reject("read did not match")

    def test_read_from_future(self):
        self.events[:4] = read(25) + transfer()
        self.reject("real-time inversion")

    def test_torn_read(self):
        self.events[3]["balances"][1][1] -= 25
        self.reject("non-atomic")

    def test_duplicate_ack(self):
        self.events.insert(2, copy.deepcopy(self.events[1]))
        self.reject("duplicate ack")

    def test_duplicate_row(self):
        for stage in self.events[-2:]:
            stage["ledger"].append([1, 25, INITIAL])
        self.reject("duplicate or uninvoked")

    def test_ack_lost_even_before_restart(self):
        for stage in self.events[-2:]:
            stage.update(ledger=[], balances=pair(0))
        self.reject("lost acknowledgement")

    def test_lost_on_restart(self):
        self.events[-1]["ledger"].clear()
        self.reject("changed on restart")

    def test_recovered_unknown_is_not_an_ack(self):
        self.events[1]["outcome"] = "commit_unknown"
        outcome = history(self.events)
        self.assertNotIn("ack", outcome["outcomes"])
        self.assertEqual(outcome["unknown_but_recovered"], 1)

    def test_aborted_was_published(self):
        self.events[1]["outcome"] = "conflict"
        self.reject("aborted operation")

    def test_corrupted_payload(self):
        for stage in self.events[-2:]:
            stage["ledger"][0][1] += 1
        self.reject("altered transfer")

    def test_preserving_sum_is_insufficient(self):
        for stage in self.events[-2:]:
            stage.update(balances=pair(50))
        self.reject("final balances disagree")

    def test_bad_predecessor(self):
        for stage in self.events[-2:]:
            stage["ledger"][0][2] -= 10
        self.events[1]["prior"] -= 10
        self.reject("broken serial chain")

    def test_minority_ack_even_if_later_rolled_back(self):
        self.events[5]["outcome"] = "ACK"
        self.reject("minority unexpectedly")

    def test_bad_fence(self):
        for stage in self.events[-2:]:
            stage.update(fences=[[8, -41]])
        self.reject("bad partition fence")

    def test_missing_return(self):
        del self.events[1]
        self.reject("incomplete recorded")


if __name__ == "__main__":
    unittest.main()

