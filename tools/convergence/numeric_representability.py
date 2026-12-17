#!/usr/bin/env python3
"""Synthetic-only decimal representability evidence. No database or importer."""
from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass
import json
import re
import sys
from typing import Final

CATALOG_SHA: Final = "31dffd46db4cb4d10518950150a1916f01675d584cb46abdaf3c36d0bffd2087"
CATALOG_ARCHIVE_SHA: Final = "7f56a518214f8773076b8f55ff9301d07822562a5892af4e81976719a9e256fd"
SOURCE_COMMIT: Final = "ec7adcd94da4a53701648194eb509c8c3ae91f49"
SCALAR_SOURCE: Final = "6df7ab217182eb5f6786c1e42e5958f48b7a3730"
SITES: Final = (
    "public.credit_adjustments.amount",
    "public.credit_adjustments.new_balance",
    "public.credit_adjustments.previous_balance",
    "public.organizations.credit_balance",
    "public.usage_records.quantity",
)
PRECISION: Final = 38
SCALE: Final = 12
LEXEME_LIMIT: Final = 512  # Test envelope only; not a PostgreSQL type limit.
MAX_SAMPLES_PER_SITE: Final = 64
FIXTURE_NAMES: Final = ("fits", "boundaries", "incomplete")
PLAIN_DECIMAL = re.compile(r"[+-]?[0-9]+(?:\.[0-9]+)?", re.ASCII)
SPECIALS: Final = frozenset(("NaN", "Infinity", "+Infinity", "-Infinity"))


@dataclass(frozen=True)
class Assessment:
    outcome: str
    reasons: tuple[str, ...]
    mathematically_exact: bool | None
    original_lexeme: str | None = None
    observed_integer_digits: int | None = None
    observed_fractional_digits: int | None = None
    minimum_fractional_digits: int | None = None
    source_negative_zero: bool | None = None


def assess_lexeme(value: object) -> Assessment:
    """Check finite numbers by digits only; do not make a converted value."""
    if value is None:
        return Assessment("invalid-evidence", ("null-for-not-null-site",), None)
    if type(value) is not str:
        return Assessment("invalid-evidence", ("not-a-text-lexeme",), None)
    if len(value) > LEXEME_LIMIT:
        return Assessment("invalid-evidence", ("lexeme-over-test-limit-omitted",), None)
    if value == "":
        return Assessment("invalid-evidence", ("empty-lexeme",), None, value)
    if value in SPECIALS:
        return Assessment("outside-fixed-domain", ("non-finite",), False, value)
    if PLAIN_DECIMAL.fullmatch(value) is None:
        return Assessment("invalid-evidence", ("not-plain-ascii-decimal",), None, value)

    unsigned = value[1:] if value[0] in "+-" else value
    whole, _, fraction = unsigned.partition(".")
    integral = whole.lstrip("0")
    nonzero_tail = fraction.rstrip("0")
    neg_zero = value.startswith("-") and not integral and not nonzero_tail
    details = (value, len(integral), len(fraction), len(nonzero_tail), neg_zero)

    reasons = []
    if len(integral) > PRECISION - SCALE:
        reasons.append("integer-magnitude-over-26-digits")
    if len(nonzero_tail) > SCALE:
        reasons.append("nonzero-fraction-beyond-scale-12")
    if reasons:
        return Assessment("outside-fixed-domain", tuple(reasons), False, *details)
    if len(fraction) > SCALE:
        return Assessment(
            "exact-number-but-source-scale-not-represented",
            ("zero-only-excess-scale", "raw-lab-parser-rejects-over-scale-lexeme"),
            True, *details,
        )
    return Assessment("exact-number-within-fixed-bounds", (), True, *details)


def _fixture(name: str) -> dict[str, tuple[object, ...]]:
    if name not in FIXTURE_NAMES:
        raise ValueError("unknown built-in synthetic fixture")
    a, n, p, c, q = SITES
    if name == "fits":
        return {a: ("-81.05000", "0.000000000001"), n: ("-0.000000000000",),
                p: ("+00012.99",), c: ("0", "99999999999999999999999999.999999999999"),
                q: ("-99999999999999999999999999.999999999999", "11")}
    if name == "incomplete":
        return {a: (), p: (None, ""), c: ("0", " 12 "), q: ("2e-2",)}
    return {
        a: ("99999999999999999999999999.999999999999",
            "-99999999999999999999999999.999999999999",
            "100000000000000000000000000",
            "-100000000000000000000000000", "9" * 300),
        n: ("0.000000000001", "-0.000000000001",
            "0.0000000000001", "-0." + "0" * 200 + "1"),
        p: ("1.9999999999990", "0.10000000000000",
            "-000.00000000000000", "+0000000000000000000000000000000001.20"),
        c: ("NaN", "Infinity", "-Infinity", "+Infinity", "0"),
        q: ("100000000000000000000000000.0000000000001",
            "-0.9999999999999", "1_000", "1.", ".2", "1,23", "\u0661.2"),
    }


def _report(fixture: str, samples: dict[str, tuple[object, ...]]) -> dict:
    """Only invoked by the built-in synthetic fixtures, never exported value files."""
    columns = []
    coverage_issues = []
    if set(samples) - set(SITES):
        # Do not echo arbitrary unknown "column" keys even in output held locally.
        coverage_issues.append({"site": None, "reason": "unexpected-site"})
    total = {"mathematically_exact": 0, "outside_fixed_domain": 0,
             "invalid_evidence": 0, "lexical_scale_not_preserved": 0}
    for site in SITES:
        cases = samples.get(site)
        if site not in samples:
            issue = "site-missing"
        elif type(cases) is not tuple:
            issue = "site-evidence-not-a-sequence"
        elif not cases:
            issue = "site-evidence-empty"
        elif len(cases) > MAX_SAMPLES_PER_SITE:
            issue = "site-sample-count-over-test-limit"
        else:
            issue = None
        if issue is not None:
            coverage_issues.append({"site": site, "reason": issue})

        observed = []
        for ordinal, case in enumerate(cases if issue is None else (), start=1):
            result = assess_lexeme(case)
            if result.mathematically_exact is True:
                total["mathematically_exact"] += 1
            elif result.mathematically_exact is False:
                total["outside_fixed_domain"] += 1
            else:
                total["invalid_evidence"] += 1
            if result.outcome == "exact-number-but-source-scale-not-represented":
                total["lexical_scale_not_preserved"] += 1
            observed.append({"ordinal": ordinal, **asdict(result)})
        columns.append({"site": site, "source_type": "pg_catalog.numeric", "source_typmod": -1,
                        "source_nullable": False, "cases": observed})

    return {
        "version": 1,
        "scope": "built-in-synthetic-decimal-samples-only",
        "fixture": fixture,
        "source": {"commit": SOURCE_COMMIT, "empty_catalog_sha256": CATALOG_SHA,
                   "empty_catalog_archive_sha256": CATALOG_ARCHIVE_SHA,
                   "deployed_parity_checked": False},
        "target": {"type": "NUMERIC(38,12)", "offline_scalar_source": SCALAR_SOURCE,
                   "native_serving_qualification_checked": False},
        "columns": columns,
        "totals": total,
        "coverage_issues": coverage_issues,
        "all_sites_have_valid_sample_evidence": not coverage_issues and not total["invalid_evidence"],
        "production_values_examined": False,
        "migration_authorized": False,
        "cutover_authorized": False,
        "decision": "blocked-type-semantics-not-qualified",
    }


def preflight_fixture(name: str) -> dict:
    """Return a report for one named, code-authored sample set, not any value source."""
    return _report(name, _fixture(name))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--fixture", choices=(*FIXTURE_NAMES, "all"), required=True,
                        help="read only built-in synthetic examples; no external inputs are supported")
    args = parser.parse_args(argv)
    output = ([preflight_fixture(name) for name in FIXTURE_NAMES] if args.fixture == "all"
              else preflight_fixture(args.fixture))
    payload = json.dumps(output, sort_keys=True, indent=2, ensure_ascii=True)
    sys.stdout.buffer.write((payload + "\n").encode("ascii"))
    return 1  # Reports are never migration eligibility decisions.


if __name__ == "__main__":
    raise SystemExit(main())
