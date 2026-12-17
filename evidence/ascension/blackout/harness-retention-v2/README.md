# BLACKOUT v2 harness retention: defensive correction

Apply this **replacement patch**, not both v1 and v2, against
a439177be254d400b5e46ba9e526770d3ff14261 in an isolated copy. The harness option
--preserve-failed-voters remains off by default. Rust, elections, timers and
production defaults are unchanged. Strict redirection still fails without
auto-following, retrying, or emitting a success marker.

On a supported Linux filesystem, all copy-side directory opens from the owned
output root through each child use held descriptors and O_DIRECTORY|O_NOFOLLOW.
Regular inputs use O_NOFOLLOW, pre/post fstat verification and a rechecked
descriptor-relative name. An owner-only, exclusively created child is the
private staging destination. The retention marker is written only after all
files are streamed under the actual byte/entry caps, all sources are rechecked
against the observed metadata and all owned fixture processes were confirmed
stopped. A refusal is not qualification; unsupported platforms or unsafe
cleanup are quarantined for manual disposal. No copied state is to be shared.

Reproduce the ordinary tests from anywhere:

    TITAN_RETENTION_TEST_SOURCE=<isolated checkout with this patch applied>         python3 -B <packet>/test_harness_retention.py

Use the test's relative source/ default only when that sibling is your isolated
copy. The 8 ordinary regressions passed, including retention/success cleanup,
strict higher-term redirect refusal, private permissions and link refusal,
bounded actual streaming, stale metadata refusal, and unsupported or unreaped
quarantine. No native binary or sustained workload was run for v2. The earlier
v1 native witness remains a historical check of v1, not proof of v2 or the file
traversal it replaces; none of the five original guarded writes was resolved.

Publication allowlist for owner-approved private review: this README, manifest,
replacement patch, exact Python test source, and verification.json. Do not copy
or publish any retained datastore, exact guard/body evidence, raw logs, binaries,
credentials, personal data or neighboring directories. There is no automatic
expiry; manually dispose of owned fixture data when no longer needed. No push
was performed.
