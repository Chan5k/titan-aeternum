# Synthetic check: unconstrained NUMERIC vs fixed NUMERIC(38,12)

**Migration blocked.** This is an offline representability check on built-in examples. It does not
run PostgreSQL or TITAN, read a value file, accept database connection details, prepare converted
values, infer a live row distribution, or authorize a migration or cutover. It does not change the
catalog prerequisite map, `schema_gate.py`, or the offline Rust scalar.

## Exact source scope

The archived empty Bastion catalog is tied to source `ec7adcd94da4a53701648194eb509c8c3ae91f49`
and decoded catalog SHA-256 `31dffd46db4cb4d10518950150a1916f01675d584cb46abdaf3c36d0bffd2087`.
The original archive file SHA-256 is `7f56a518214f8773076b8f55ff9301d07822562a5892af4e81976719a9e256fd`.
The independent catalog regression verifies both hashes and exactly these five `NOT NULL`
`pg_catalog.numeric` columns with `atttypmod = -1`:

- `public.credit_adjustments.amount`, `new_balance`, `previous_balance`
- `public.organizations.credit_balance`
- `public.usage_records.quantity`

The archived numeric literal default on `organizations.credit_balance` is not executed or inferred
as a destination default. The other four have no default in this archive. There is no claim of
deployed schema parity, a real extract, or agreement on a display-scale or rounding policy.

## What the proof checks

For a finite value `x`, the target fixed-point representation exists precisely if `x * 10^12`
is an integer and its magnitude is at most `10^38 - 1`. The checker implements this without
numerically parsing, rounding, or coercing the value: ignore only leading zeros when counting the
integer magnitude (maximum 26 digits); find the last nonzero fractional digit (at most position
12). It reports combined precision and scale violations independently. `NaN` and infinities are
outside this finite target. Every in-envelope synthetic text sample is preserved verbatim in its
`original_lexeme`, including `+`, `-0`, leading/trailing zeros, and malformed strings. It never
emits a normalized candidate target lexeme.

**An exact number is not necessarily the same value presentation or a valid input to the lab.**
For example, `1.9999999999990` is mathematically representable but its 13-place source scale is
not representable in a 12-place type. The pinned standalone Rust scalar
`6df7ab217182eb5f6786c1e42e5958f48b7a3730` rejects that *raw* input by design; this report says so and
does not try to submit a rewritten value. Numerical comparability cannot approve any change to
strict lexical acceptance, scale, equality semantics in other operations, or output formatting.

This test envelope accepts only a signed or unsigned plain ASCII decimal with an integer part and
optional nonempty fraction, plus the explicitly labeled non-finite examples. Exponents, alternate
spellings, non-ASCII digits and whitespace are unsupported evidence here, **not** claims about
what PostgreSQL accepts as input. Values above the 512-character test envelope are omitted, not
truncated or classified as PostgreSQL overflow. No general data-ingestion path is present. Every
missing or empty site, malformed string, unexpected site, `NULL` at a `NOT NULL` site, or
non-text/oversized sample fails evidence coverage; no vacuous good result.

## Reproduce

```sh
python tools/convergence/numeric_representability.py --fixture all
python -m unittest discover -s tests/convergence -p test_numeric_representability.py -v
python -m unittest discover -s tests/convergence -p 'test_*.py'
```

The first command writes deterministic LF JSON and returns **1** for a valid synthetic report
because the migration remains blocked, even for fixture `fits`. Invalid invocation returns **2**.
Fixture names are `fits`, `boundaries`, `incomplete`, and `all`. No arguments support value
paths or stdin. `NUMERIC-PREFLIGHT-EVIDENCE.json` is byte-for-byte output of `--fixture all`, with
SHA-256 `8d8f9faab7b7f3a5560123fcc834e8a44fd5f0743b74aa457525dc3ba3f19d00`.

Of 38 embedded examples, 18 are mathematically exact (3 have excess source scale and would
fail the raw lab parser), 11 are outside the fixed domain, and 9 are invalid evidence; one
site is empty and another has no evidence in `incomplete`. None is a customer value.
The focused run passed 16 tests, including 12,000 deterministic cases at seed 61729 against a
separately written exact rational oracle (`Fraction(Decimal(x))`, then scale and denominator check).
All 104 Convergence offline Python tests passed in this scratch lineage. No native run was made.

## Still required

The source admits more values than the destination type. A future path needs either qualified
unconstrained exact semantics or separately approved domain narrowing, with proved constraints over
both existing and future writes, dry-run/reporting evidence under an independently authorized data
policy, source-scale/display behavior, exact arithmetic and aggregate/binding/default parity, serving
qualification, and a reversible reconciliation plan. A passing representation example is none of these.
