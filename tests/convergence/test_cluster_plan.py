"""Synthetic, dependency-free topology plan and command-line contract tests."""

import contextlib
import importlib.util
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "tools" / "convergence_cluster_plan.py"
EXAMPLE = ROOT / "deploy" / "convergence" / "bastion-lab.json"
spec = importlib.util.spec_from_file_location("cluster_plan", SCRIPT)
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)


def item(**kw):
    return {"schema_version": 1, "name": "bastion-lab", "profile": "replicated-three", "base_port": 27140, **kw}


class PlannerTests(unittest.TestCase):
    def test_three_voters_real_native_flag_contract(self):
        plan = mod.plan_inventory([item()])["clusters"][0]
        self.assertEqual((plan["quorum"], plan["fixed_membership"]), (2, True))
        peers = "1=127.0.0.1:27140,2=127.0.0.1:27141,3=127.0.0.1:27142"
        self.assertEqual([v["id"] for v in plan["voters"]], [1, 2, 3])
        for v in plan["voters"]:
            expected_data = "state/clusters/cluster-bastion-lab/voter-" + str(v["id"])
            self.assertEqual(v["native_arguments"], ["--id", str(v["id"]), "--peers", peers, "--bind", v["listen"], "--data", expected_data])
            self.assertEqual(v["relative_data_dir"], expected_data)

    def test_single_voter_backup_does_not_claim_coverage(self):
        p = mod.make_plan(item(profile="single-voter", base_port=39999))
        self.assertEqual((len(p["voters"]), p["quorum"]), (1, 1))
        self.assertIn("requires_at_least_three", p["offline_backup_scope"])

    def test_inventory_order_is_irrelevant(self):
        a, b = item(), item(name="other", base_port=27143)
        self.assertEqual(mod.plan_inventory([a, b]), mod.plan_inventory([b, a]))

    def test_port_overlap_not_just_identical_base(self):
        for port in (27138, 27139, 27140, 27141, 27142):
            with self.subTest(port=port), self.assertRaises(mod.PlanError):
                mod.plan_inventory([item(), item(name="other", base_port=port)])

    def test_duplicate_names_even_on_disjoint_ports(self):
        with self.assertRaises(mod.PlanError):
            mod.plan_inventory([item(), item(base_port=27143)])

    def test_reserved_lab_port_window_and_ints(self):
        for val in (0, 5432, 19999, 39998, 39999, 40000, 65535, True, 27140.0, "27140", None):
            with self.subTest(val=val), self.assertRaises(mod.PlanError):
                mod.make_plan(item(base_port=val))
        for val in (20000, 39997):
            self.assertEqual(mod.make_plan(item(base_port=val))["quorum"], 2)

    def test_slug_rejects_aliases_and_path_injections(self):
        for s in ("", "A", "two--dots", "-start", "a-", "a.", "a/../b", "c:\\x", "é", "a\nb", "nul:", "x"*41, 1, None):
            with self.subTest(s=s), self.assertRaises(mod.PlanError):
                mod.make_plan(item(name=s))
        self.assertEqual(mod.make_plan(item(name="con"))["relative_cluster_root"], "state/clusters/cluster-con")

    def test_no_remote_or_secret_overrides(self):
        for key in ("host", "endpoint", "database_url", "peer", "password", "volumes", "data_dir", "remote", "replicas", "secret_references"):
            with self.subTest(key=key), self.assertRaises(mod.PlanError):
                mod.make_plan(item(**{key:"do-not-echo"}))

    def test_missing_fields_versions_types_and_profile(self):
        for f in item():
            bad = item()
            del bad[f]
            with self.assertRaises(mod.PlanError):
                mod.make_plan(bad)
        for arg in (item(profile="replicated-five"), item(profile=3), item(profile=[]), item(schema_version=True), item(schema_version=2), [], None):
            with self.assertRaises(mod.PlanError):
                mod.make_plan(arg)

    def test_distinct_credential_references_and_storage_namespaces(self):
        p = mod.plan_inventory([item(), item(name="another", base_port=27500)])
        refs, dirs = [], []
        for c in p["clusters"]:
            r = c["secret_references"]
            self.assertEqual(set(r), {"TITAN_TOKEN", "TITAN_PEER_TOKEN", "TITAN_READER_TOKEN", "TITAN_WRITER_TOKEN"})
            self.assertTrue(all(v.startswith(f"ref://convergence/{c['name']}/") for v in r.values()))
            refs.extend(r.values()); dirs.extend(v["relative_data_dir"] for v in c["voters"])
        self.assertEqual(len(set(refs)), 8)
        self.assertEqual(len(set(dirs)), 6)

    def test_inventory_limits(self):
        for bad in ([], [item()]*65):
            with self.assertRaises(mod.PlanError):
                mod.plan_inventory(bad)

    def test_json_duplicate_keys_invalid_encoding_constants_size(self):
        for raw in (b'{"name":"first","name":"second"}',b'{"n":NaN}',b'{"n":Infinity}',b"\xff",b"{",b" "*(mod.MAX_BYTES+1)):
            with self.assertRaises(mod.PlanError):
                mod.parse_manifest(raw)

    def test_no_side_effects_or_secret_resolution(self):
        with patch("builtins.open", side_effect=AssertionError), patch("os.getenv", side_effect=AssertionError), patch("socket.socket", side_effect=AssertionError), patch("subprocess.Popen", side_effect=AssertionError):
            p = mod.plan_inventory([item()])
        self.assertEqual(p["state"], "planned_not_provisioned")
        self.assertEqual(p["clusters"][0]["state"], "planned_not_provisioned")
        self.assertIn("supplied_inventory_only", p["checks_scope"])

    def test_cli_executes_exact_public_entrypoint_without_creating_data(self):
        with tempfile.TemporaryDirectory() as tmp:
            result = subprocess.run([sys.executable, "-B", str(SCRIPT), str(EXAMPLE)], cwd=tmp, capture_output=True, check=False)
            self.assertEqual(result.returncode, 0)
            self.assertEqual(json.loads(result.stdout), mod.plan_inventory([item()]))
            self.assertEqual(list(Path(tmp).iterdir()), [])

    def test_cli_bad_manifest_no_partial_output_or_data_echo(self):
        with tempfile.TemporaryDirectory() as tmp:
            bad = Path(tmp) / "bad.json"
            bad.write_text(json.dumps(item(password="private-fixture-string")), encoding="utf-8")
            output = subprocess.run([sys.executable, "-B", str(SCRIPT), str(EXAMPLE), str(bad)], cwd=tmp, capture_output=True, check=False)
            self.assertEqual(output.returncode, 2)
            self.assertEqual(output.stdout, b"")
            self.assertNotIn(b"private-fixture-string", output.stderr)
            self.assertEqual(sorted(p.name for p in Path(tmp).iterdir()), ["bad.json"])

    def test_nonmanifest_and_wrong_format_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp)/"secret.env"
            p.write_text("not parsed",encoding="utf-8")
            with self.assertRaises(mod.PlanError):
                mod.read_manifest(p)
            with self.assertRaises(mod.PlanError):
                mod.read_manifest(Path(tmp))

    def test_unknown_output_never_constructs_connectable_dsn(self):
        rendered = json.dumps(mod.plan_inventory([item()]))
        self.assertNotIn("titan://", rendered)
        self.assertNotIn("0.0.0.0", rendered)

if __name__ == "__main__":
    unittest.main()
