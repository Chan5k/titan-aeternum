"""Deterministic tests of the WSL restart budget (no subprocess required)."""
import sys
import unittest
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"tools"))
from phase3_wsl import RestartBudget

class BudgetTest(unittest.TestCase):
    def test_refuses_unbounded_restart(self):
        b=RestartBudget()
        timeline=[(100,"waiting"),(101.9,"waiting"),(102,"restart"),(103,"waiting"),
                  (107,"restart"),(108,"waiting"),(116,"restart"),(117,"blocked"),(200,"idle")]
        for moment,expected in timeline:
            self.assertEqual(b.observe(False,moment,0),expected)

    def test_healthy_window_clears_previous_budget(self):
        b=RestartBudget(streak=2)
        self.assertEqual(b.observe(True,159,100),"idle")
        self.assertEqual(b.streak,2)
        self.assertEqual(b.observe(True,160,100),"idle")
        self.assertEqual(b.streak,0)
        self.assertEqual(b.observe(False,161,100),"waiting")
        self.assertEqual(b.observe(False,163,100),"restart")
        self.assertEqual(b.streak,1)

if __name__=="__main__":
    unittest.main()
