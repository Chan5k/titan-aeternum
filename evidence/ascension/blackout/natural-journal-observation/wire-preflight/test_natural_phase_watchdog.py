#!/usr/bin/env python3
"""Native Python-only process supervision tests; nothing uses a socket or database."""
import json, os, subprocess, sys, tempfile, unittest
from pathlib import Path
import natural_phase_watchdog as wd

DRIVER=r"""
import signal, subprocess, sys, time
from pathlib import Path
root=Path(sys.argv[1])
mode=sys.argv[2]
def flush_and_shutdown(*_):
    (root/"soft").touch()
    if mode=="soft":
        child.terminate()
        child.wait(timeout=.2)
        raise SystemExit(73)
signal.signal(signal.SIGINT,flush_and_shutdown)
child=subprocess.Popen([sys.executable,"-c","import time; time.sleep(20)"])
(root/"child_pid").write_text(str(child.pid))
if mode in ("normal","failed"):
    child.terminate()
    child.wait(timeout=.3)
    raise SystemExit(0 if mode=="normal" else 7)
if mode=="residual":
    raise SystemExit(3)
while True: time.sleep(.01)
"""

def state(pid):
    try:
        return Path(f"/proc/{pid}/stat").read_text().rsplit(")",1)[1].split()[0]
    except (OSError,IndexError):
        return "absent"

class Supervision(unittest.TestCase):
    def witness(self, mode):
        with tempfile.TemporaryDirectory(prefix="titan-watchdog-unit-") as root:
            label=Path(root)
            isolated_peer=subprocess.Popen([sys.executable,"-c","import time; time.sleep(12)"],
                                           start_new_session=True)
            try:
                report=wd.supervise([sys.executable,"-B","-c",DRIVER,root,mode],
                                    deadline=.4,grace=.35,hard=1)
                self.assertIsNone(isolated_peer.poll(), "unrelated group must not be signaled")
                self.assertTrue(report["group_scope_verified"])
                self.assertEqual(report["remaining_running_owned_members"],0)
                self.assertEqual(report["separate_group_session_members"],0)
                self.assertIn(state(int((label/"child_pid").read_text())),("Z","absent"))
                print(json.dumps({"mode":mode,**report},sort_keys=True),flush=True)
                return report,(label/"soft").exists()
            finally:
                isolated_peer.terminate()
                isolated_peer.wait(timeout=2)

    def test_normal_exit_preserves_rc_and_no_signals(self):
        r,soft=self.witness("normal")
        self.assertTrue(r["normal_fixture_exit"])
        self.assertEqual(r["child_returncode"],0)
        self.assertFalse(soft or r["hard_group_signal_sent"])

    def test_strict_failure_is_not_rewritten_as_success(self):
        r,soft=self.witness("failed")
        self.assertTrue(r["normal_fixture_exit"])
        self.assertEqual(r["child_returncode"],7)
        self.assertFalse(soft or r["hard_group_signal_sent"])

    def test_soft_only_driver_can_stop_child_and_keep_failure(self):
        r,soft=self.witness("soft")
        self.assertTrue(r["deadline_expired"] and r["soft_interrupt_sent"] and soft)
        self.assertEqual(r["child_returncode"],73)
        self.assertFalse(r["normal_fixture_exit"] or r["hard_group_signal_sent"])

    def test_hard_group_stops_uncooperative_driver_and_child(self):
        r,soft=self.witness("hard")
        self.assertTrue(r["deadline_expired"] and r["soft_interrupt_sent"] and soft)
        self.assertEqual(r["child_returncode"],-9)
        self.assertTrue(r["hard_group_signal_sent"] and not r["normal_fixture_exit"])

    def test_early_driver_exit_with_residual_child_never_passes(self):
        r,soft=self.witness("residual")
        self.assertFalse(r["deadline_expired"] or r["soft_interrupt_sent"] or soft)
        self.assertEqual(r["child_returncode"],3)
        self.assertTrue(r["hard_group_signal_sent"] and not r["normal_fixture_exit"])

if __name__=="__main__":
    unittest.main(verbosity=2)
