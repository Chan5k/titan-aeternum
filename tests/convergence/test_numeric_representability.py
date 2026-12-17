"""Independent offline checks for the built-in Convergence decimal evidence."""
from decimal import Decimal
from fractions import Fraction
import hashlib
import json
from pathlib import Path
import random
import subprocess
import sys
import unittest

from tools.convergence import numeric_representability as nr


ROOT = Path(__file__).resolve().parents[2]
PROGRAM = ROOT / "tools/convergence/numeric_representability.py"
CATALOG = ROOT / "docs/convergence/BASTION-EFFECTIVE-CATALOG.json"
ARCHIVED_EVIDENCE = ROOT / "docs/convergence/NUMERIC-PREFLIGHT-EVIDENCE.json"


def pg_archived_bytes(path):
    # Windows checkout may change line endings. Archive hashes are on canonical LF.
    return path.read_bytes().replace(b"\r\n", b"\n")


def exact_fraction_oracle(lexeme):
    # Independent reference, no decimal-context rounding, no digit trimming.
    scaled = Fraction(Decimal(lexeme)) * (10**12)
    return scaled.denominator == 1 and abs(scaled.numerator) <= 10**38 - 1


class NumericLexemeTests(unittest.TestCase):
    def assert_exact(self, value, expected=True):
        observed = nr.assess_lexeme(value)
        self.assertIs(observed.mathematically_exact, expected, value)
        self.assertIs(observed.mathematically_exact, exact_fraction_oracle(value), value)
        self.assertEqual(value, observed.original_lexeme)
        return observed

    def test_signed_38_digit_boundaries_and_smallest_increment(self):
        hi = "99999999999999999999999999.999999999999"
        lo = "100000000000000000000000000"
        for sign in ("", "-", "+"):
            with self.subTest(sign=sign):
                self.assert_exact(sign + hi)
                rejected = self.assert_exact(sign + lo, False)
                self.assertEqual(rejected.reasons, ("integer-magnitude-over-26-digits",))
                self.assert_exact(sign + "0.000000000001")

    def test_genuine_low_scale_violations_do_not_round(self):
        for raw in ("0.0000000000001", "-0.0000000000005", "1.9999999999999",
                    "99999999999999999999999999.99999999999900001", "-0." + "0" * 508 + "7"):
            with self.subTest(raw=raw):
                rejected = self.assert_exact(raw, False)
                self.assertIn("nonzero-fraction-beyond-scale-12", rejected.reasons)
                self.assertNotIn("integer-magnitude-over-26-digits", rejected.reasons)

    def test_zero_only_excess_scale_remains_visible_and_raw_parser_unqualified(self):
        for raw, fractional, effective in (
            ("21.1000000000000", 13, 1),
            ("1.9999999999990", 13, 12),
            ("-0000.00000000000000", 14, 0),
        ):
            with self.subTest(raw=raw):
                result = self.assert_exact(raw)
                self.assertEqual(result.outcome, "exact-number-but-source-scale-not-represented")
                self.assertIn("raw-lab-parser-rejects-over-scale-lexeme", result.reasons)
                self.assertEqual(result.observed_fractional_digits, fractional)
                self.assertEqual(result.minimum_fractional_digits, effective)

    def test_leading_zeros_sign_and_negative_zero_metadata(self):
        for raw, is_negative in (("0", False), ("+0", False), ("-0000", True),
                                 ("-0.00", True), ("-0.000000000001", False)):
            with self.subTest(raw=raw):
                self.assertIs(self.assert_exact(raw).source_negative_zero, is_negative)
        alpha = self.assert_exact("+00000000000000000000000000000001.25")
        self.assertEqual(alpha.observed_integer_digits, 1)
        self.assertEqual(alpha.observed_fractional_digits, 2)

    def test_huge_values_and_dual_violation(self):
        self.assertFalse(self.assert_exact("9" * 500, False).source_negative_zero)
        rejected = self.assert_exact("-100000000000000000000000000.00000000000001", False)
        self.assertEqual(rejected.reasons, ("integer-magnitude-over-26-digits",
                                           "nonzero-fraction-beyond-scale-12"))

    def test_four_pg_display_specials_not_representable(self):
        for raw in ("NaN", "Infinity", "+Infinity", "-Infinity"):
            with self.subTest(raw=raw):
                result = nr.assess_lexeme(raw)
                self.assertIs(result.mathematically_exact, False)
                self.assertEqual(result.reasons, ("non-finite",))
                self.assertEqual(result.original_lexeme, raw)

    def test_malformed_rejected_as_unknown_not_rounded(self):
        for raw in ("NaN(payload)", "inf", "1,023", "1_023", "1e2", "1E-13", " 12", "12 ",
                    "1\n", "0\x00", "--1", "+-1", "+", "1.", ".2", ".", "１２", "\u221210", "١.2"):
            with self.subTest(raw=raw):
                result = nr.assess_lexeme(raw)
                self.assertIsNone(result.mathematically_exact)
                self.assertEqual(result.reasons, ("not-plain-ascii-decimal",))
                self.assertEqual(result.original_lexeme, raw)

    def test_missing_empty_wrong_type_and_bounded_omission(self):
        for raw, reason in ((None, "null-for-not-null-site"), ("", "empty-lexeme"),
                            (1, "not-a-text-lexeme"), (True, "not-a-text-lexeme"),
                            (b"1", "not-a-text-lexeme"), ("9"*513, "lexeme-over-test-limit-omitted")):
            with self.subTest(reason=reason):
                result = nr.assess_lexeme(raw)
                self.assertIsNone(result.mathematically_exact)
                self.assertEqual(result.reasons, (reason,))
                self.assertEqual(result.original_lexeme, "" if type(raw) is str and raw == "" else None)
        self.assert_exact("0" * 512)

    def test_reference_fraction_campaign_12000(self):
        rng = random.Random(61_729)
        seen = set()
        for index in range(12_000):
            sign = rng.choice(("", "+", "-"))
            if index % 4 == 0:
                lengths = (rng.choice((25, 26, 27, 28)), rng.choice((11, 12, 13, 14)))
            else:
                lengths = (rng.randrange(1, 150), rng.randrange(0, 150))
            whole = "0"*rng.randrange(0, 12) + "".join(str(rng.randrange(10)) for _ in range(lengths[0]))
            fraction = "".join(str(rng.randrange(10)) for _ in range(lengths[1]))
            if index % 4 == 1:
                whole = "0"
            if index % 4 == 2:
                fraction = fraction[:12] + "0"*rng.randrange(0, 50)
                whole = whole[-rng.randrange(1, 27):]
            if index % 4 == 3:
                fraction = "0"*rng.randrange(0, 100) + rng.choice(("0", "7"))
            raw = sign + whole + ("." + fraction if fraction else "")
            observed = nr.assess_lexeme(raw)
            self.assertIs(observed.mathematically_exact, exact_fraction_oracle(raw), (index, raw))
            self.assertEqual(observed.original_lexeme, raw)
            seen.add(observed.outcome)
        self.assertEqual(seen, {
            "exact-number-within-fixed-bounds", "outside-fixed-domain",
            "exact-number-but-source-scale-not-represented",
        })


class SyntheticPreflightTests(unittest.TestCase):
    def assert_blocked(self, value):
        self.assertIs(value["migration_authorized"], False)
        self.assertIs(value["cutover_authorized"], False)
        self.assertIs(value["production_values_examined"], False)
        self.assertIs(value["source"]["deployed_parity_checked"], False)
        self.assertIs(value["target"]["native_serving_qualification_checked"], False)
        self.assertEqual(value["decision"], "blocked-type-semantics-not-qualified")

    def test_five_sites_exact_archive_and_nullability_pin(self):
        raw = pg_archived_bytes(CATALOG)
        self.assertEqual(hashlib.sha256(raw).hexdigest(), nr.CATALOG_ARCHIVE_SHA)
        wrapper = json.loads(raw)
        catalog = wrapper["catalog"]
        canonical = json.dumps(catalog, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()
        self.assertEqual(hashlib.sha256(canonical).hexdigest(), nr.CATALOG_SHA)
        self.assertEqual(wrapper["catalog_sha256"], nr.CATALOG_SHA)
        self.assertEqual(wrapper["commit"], nr.SOURCE_COMMIT)
        observed = [
            (f"{catalog['schema']}.{table['name']}.{column['name']}", column["type_modifier"],
             column["nullable"], column["default_category"])
            for table in catalog["tables"] for column in table["columns"]
            if (column["type_namespace"], column["type_name"]) == ("pg_catalog", "numeric")
        ]
        self.assertEqual(sorted(observed), [
            (site, -1, False, "numeric_literal" if site == "public.organizations.credit_balance"
             else "none") for site in nr.SITES
        ])

    def test_all_eight_math_fit_but_authorization_still_false(self):
        result = nr.preflight_fixture("fits")
        self.assertEqual(result["totals"], {"mathematically_exact": 8, "outside_fixed_domain": 0,
                                          "invalid_evidence": 0, "lexical_scale_not_preserved": 0})
        self.assertIs(result["all_sites_have_valid_sample_evidence"], True)
        self.assertEqual(result["coverage_issues"], [])
        self.assert_blocked(result)
        self.assertEqual([x["site"] for x in result["columns"]], list(nr.SITES))
        for column in result["columns"]:
            self.assertIs(column["source_nullable"], False)
            self.assertEqual(column["source_typmod"], -1)
            for record in column["cases"]:
                self.assertNotIn("target_value", record)
                self.assertIs(record["mathematically_exact"], True)

    def test_boundaries_fixture_reports_types_and_scale_distinction(self):
        result = nr.preflight_fixture("boundaries")
        self.assertEqual(result["totals"], {"mathematically_exact": 9, "outside_fixed_domain": 11,
                                          "invalid_evidence": 5, "lexical_scale_not_preserved": 3})
        self.assertEqual(result["coverage_issues"], [])
        self.assertIs(result["all_sites_have_valid_sample_evidence"], False)
        self.assert_blocked(result)

    def test_missing_and_empty_evidence_is_not_a_pass(self):
        result = nr.preflight_fixture("incomplete")
        self.assertEqual(result["coverage_issues"], [
            {"site": "public.credit_adjustments.amount", "reason": "site-evidence-empty"},
            {"site": "public.credit_adjustments.new_balance", "reason": "site-missing"},
        ])
        self.assertEqual(result["totals"]["invalid_evidence"], 4)
        self.assertIs(result["all_sites_have_valid_sample_evidence"], False)
        self.assert_blocked(result)
        empty = nr._report("test-only", {})
        self.assertEqual(len(empty["coverage_issues"]), len(nr.SITES))
        self.assertIs(empty["all_sites_have_valid_sample_evidence"], False)
        self.assert_blocked(empty)

    def test_unknown_column_bad_envelope_and_oversized_sample_set(self):
        supplied = {
            "public.not_a_site": ("1",), nr.SITES[0]: ("1",) * 65, nr.SITES[1]: ["1"],
        }
        result = nr._report("test-only", supplied)
        self.assertIn({"site": None, "reason": "unexpected-site"}, result["coverage_issues"])
        self.assertIn({"site": nr.SITES[0], "reason": "site-sample-count-over-test-limit"},
                      result["coverage_issues"])
        self.assertIn({"site": nr.SITES[1], "reason": "site-evidence-not-a-sequence"},
                      result["coverage_issues"])
        self.assertNotIn("public.not_a_site", repr(result))
        self.assert_blocked(result)

    def test_cli_matches_committed_report_never_authorizes(self):
        run = subprocess.run([sys.executable, str(PROGRAM), "--fixture", "all"],
                             cwd=ROOT, capture_output=True, check=False)
        self.assertEqual(run.returncode, 1)
        self.assertEqual(run.stderr, b"")
        self.assertEqual(run.stdout, pg_archived_bytes(ARCHIVED_EVIDENCE))
        for result in json.loads(run.stdout):
            self.assert_blocked(result)

    def test_cli_refuses_paths_unknown_names_and_arbitrary_stdin(self):
        for args in ([], ["--fixture", "production.json"], ["--fixture", "fits", "--input", "db.sql"],
                     ["--fix", "fits"]):
            with self.subTest(args=args):
                run = subprocess.run([sys.executable, str(PROGRAM), *args], cwd=ROOT,
                                     capture_output=True, check=False)
                self.assertEqual(run.returncode, 2)
                self.assertEqual(run.stdout, b"")
        run = subprocess.run([sys.executable, str(PROGRAM), "--fixture", "fits"], cwd=ROOT,
                             input=b"omitted synthetic stdin marker", capture_output=True, check=False)
        self.assertEqual(run.returncode, 1)
        self.assertNotIn(b"omitted synthetic stdin marker", run.stdout)
        self.assert_blocked(json.loads(run.stdout))


if __name__ == "__main__":
    unittest.main()
