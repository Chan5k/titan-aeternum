#!/usr/bin/env python3
"""Local collector schema regressions. All data deliberately synthetic."""
import copy
import json
from pathlib import Path
import tempfile
import unittest

import flight_capture as f

VOTERS = (1, 2, 3, 4, 5)


def witness():
    stats = dict(count=1, failures=0, last_end_ns=10, last_duration_ns=1, peak_duration_ns=1)
    return dict(version=1, origin_unix_ns=1, captured_at_ns=250_000_000, record_capacity=256,
                records_overwritten=0, logical_ticks=2, last_tick_ns=101_000_000,
                latest_gap_ns=100_000_000, peak_gap_ns=100_000_000, timeout_budget_ticks=13,
                last_timer_reset_ns=4, last_leader_message=None, last_vote_grant=None,
                actor_spans=[dict(phase=p, stats=dict(stats)) for p in f.PHASES],
                records=[dict(kind="tick_gap", at_ns=101_000_000, tick=2,
                              gap_ns=100_000_000, term=2, role="Leader"),
                         dict(kind="check_quorum", at_ns=102_000_000, tick=2, term=2,
                              window_ticks=20, responsive_with_self=2, required=3,
                              responsive_peer_sample=[2], step_down=True)])


class RecorderContract(unittest.TestCase):
    def rejected(self, update):
        payload = witness()
        update(payload)
        with self.assertRaises(f.SchemaError):
            f.sanitize_flight(payload, 1, VOTERS)

    def test_exact_schema_preserves_measurements(self):
        payload = witness()
        self.assertEqual(f.sanitize_flight(payload, 1, VOTERS), payload)

    def test_recursive_unknown_auth_fields_are_not_retained(self):
        payload = witness()
        payload["records"][0]["auth_token"] = "fake-leak-test"
        raw = dict(role="leader", blackout_diagnostics=payload)
        result = f.augment(lambda status, *_: {"role":status["role"]}, raw, 1, VOTERS)
        self.assertEqual(result, dict(role="leader", flight_capture="rejected_schema"))
        self.assertNotIn("fake-leak-test", json.dumps(result))

    def test_other_fixture_or_duplicate_peer_rejected(self):
        for peers in ([1], [6], [2, 2]):
            with self.subTest(peers=peers):
                self.rejected(lambda p: p["records"][1].update(responsive_peer_sample=peers))

    def test_opposite_claims_cannot_relabel_responsiveness(self):
        self.rejected(lambda p: p["records"][1].update(step_down=False))
        self.rejected(lambda p: p["records"][1].update(required=2))

    def test_unknown_version_overflow_wrong_type_and_time_rejected(self):
        for delta in (dict(version=True), dict(version=2), dict(logical_ticks=-1),
                      dict(records_overwritten=1), dict(captured_at_ns=1)):
            with self.subTest(delta=delta):
                self.rejected(lambda p: p.update(delta))
        self.rejected(lambda p: p["records"].extend(copy.deepcopy(p["records"][0]) for _ in range(255)))

    def test_default_binary_absence_explicit_not_a_fabricated_ring(self):
        self.assertEqual(f.augment(lambda *_: {}, {}, 1, VOTERS),
                         dict(flight_capture="not_exposed"))

    def test_offline_verifier_requires_exact_fixture_membership(self):
        wrapper = Path(__file__).with_name("raft_capture.py")
        capture = f.import_capture(wrapper)
        with tempfile.TemporaryDirectory() as work:
            sidecar = Path(work) / "status.jsonl"
            def dump(rows):
                sidecar.write_text("".join(json.dumps(x) + "\n" for x in rows))
            capture_rows = [dict(kind="last-status", voter=v, start_ns=1, end_ns=2,
                                 outcome="timeout") for v in VOTERS]
            capture_rows[0].update(outcome="observed", status=dict(
                role="leader", flight_capture="recorded", blackout_diagnostics=witness()))
            dump(capture_rows)
            self.assertEqual(f.verify_sidecar(capture, sidecar, VOTERS)["recorded"], 1)
            dump(capture_rows[:-1])
            with self.assertRaises(f.SchemaError):
                f.verify_sidecar(capture, sidecar, VOTERS)
            capture_rows[0]["status"]["unexpected_payload"] = "discard"
            dump(capture_rows)
            with self.assertRaises(f.SchemaError):
                f.verify_sidecar(capture, sidecar, VOTERS)


if __name__ == "__main__":
    unittest.main()

