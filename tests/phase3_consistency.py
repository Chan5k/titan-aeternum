"""Independent negative controls for bounded checks and trace projection."""
import copy
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools"))
import phase3_consistency as c


class BoundedChecks(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.graph, cls.report = c.models()
        cls.trace = c.load_jsonl((ROOT / "evidence/phase2-shards-ext4.jsonl").read_bytes())

    def test_shortest_counterexamples_replay(self):
        for name, start, transition, bad in [
                ("log_prefix", c.Prefix(), c.prefix_next, c.prefix_bad),
                ("ledger", c.Tx(), c.tx_next, c.tx_bad),
                ("migration", c.Move(), c.move_next, c.move_bad),
                ("read_barrier", c.Read(), c.read_next, c.read_bad)]:
            for variant, witness in self.report[name]["counterexamples"].items():
                with self.subTest(variant=variant):
                    s = start
                    for action in witness["actions"]:
                        self.assertIsNone(bad(s))
                        [s] = [t for label, t in transition(s, variant) if label == action]
                    self.assertEqual(s._asdict(), witness["end"])
                    self.assertEqual(bad(s), witness["violated"])

    def test_commit_racing_recovery_abort_may_go_either_way(self):
        state = c.Tx()
        for _, seq in c.CUTS[:3]:
            for action in seq:
                state = c.step(self.graph, state, action)
        self.assertEqual(c.recovered(self.graph, state), {("abort", 2, 2)})
        # A transmitted but not yet observed CAS makes a real difference:
        # either outcome can win, but never a half-commit.
        state = c.step(self.graph, state, "send-commit")
        self.assertEqual(c.recovered(self.graph, state), {("abort", 2, 2), ("commit", 3, 3)})

    def test_positive_projection(self):
        report = c.project(self.graph, self.trace)
        self.assertEqual([x["decision"] for x in report["cuts"]], ["abort"]*3 + ["commit"]*3)

    def test_false_prefixes(self):
        for name, mutation in [
                ("wrong-side-reserved", lambda h: h[6]["before_repair"].reverse()),
                ("fence-regressed", lambda h: h[8]["before_repair"][1].__setitem__(1, 0)),
                ("forged-bool-ticket", lambda h: h[3]["details"].__setitem__("ticket", True)),
                ("wrong-stage", lambda h: h[7].__setitem__("stage", "decision")),
                ("changed-commit", lambda h: h[10].__setitem__("decision", "aborted")),
                ("loss-on-restart", lambda h: h[24]["receipts"].pop(3)),
                ("omitted-physical-row", lambda h: h[12]["before_repair"].pop()),
                ("balanced-but-wrong", lambda h: h[14]["snapshot"].update(
                    {"2": h[14]["snapshot"]["2"]+3, "1": h[14]["snapshot"]["1"]-3}))]:
            with self.subTest(name=name):
                h = copy.deepcopy(self.trace)
                mutation(h)
                with self.assertRaises(ValueError):
                    c.project(self.graph, h)

    def test_duplicates_in_input_are_ambiguous(self):
        with self.assertRaisesRegex(ValueError, "duplicate JSON"):
            c.load_jsonl(b'{"ticket":1,"ticket":2}')

    def test_progress_checker_rejects_deadlock_and_avoidable_cycle(self):
        for graph in (lambda s, _: [], lambda s, _: [("stay-active", 1-s), ("exit", 2)] if s < 2 else []):
            c_graph = c.Reach(0, graph, lambda _: None)
            with self.assertRaisesRegex(ValueError, "non-progress"):
                c_graph.must_reach(lambda s: s == 0, lambda s: s == 2, lambda _: True)

    def test_joint_intersection_requires_both_majorities(self):
        summary = self.report["quorum_algebra"]["pairs"]
        for name in ("old-joint", "new-joint", "joint-joint"):
            self.assertEqual(summary[name]["disjoint"], 0)
        self.assertGreater(summary["skip-joint"]["disjoint"], 0)
        self.assertGreater(summary["either-majority"]["disjoint"], 0)


if __name__ == "__main__":
    unittest.main()
