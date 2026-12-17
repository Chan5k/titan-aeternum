# Private publication allowlist

Permitted for owner-authorized private TITAN review after human review: this
README, PUBLICATION-ALLOWLIST, manifest, verification.json, six exact paths under
source/, and the structured synthetic fixture evidence JSONL and exit codes
under evidence/. The two nonzero exits must travel with the failed witnesses.

Do not publish executables/build outputs, raw stderr/build logs, local paths in
those logs, environment variables, any keys or credentials, unrelated files,
datasets, or the fixture work directories. Raw excluded log hashes are in the
verification summary only. Nothing here was pushed.
