# Publication allowlist

For the owner-authorized private TITAN review destination only. Review this directory before publishing; do not publish or push from here without that review.

- Exact tool inputs: all six files in source/.
- Failed fixture evidence: the exact gzip under evidence/capture/, three narrowly scoped diagnostic/collector files in evidence/, start.utc, end.utc, and result.
- Narrative and verification: TIMELINE.md, build-test-verification.json, screening.json, SHA256SUMS, and this allowlist.

The only publication-eligible raw application trace is the screened **synthetic fixture** gzip here. It contains loopback endpoints, numeric recorder fields and the campaign's deterministic guarded IDs, not user data, account credentials, or bearer tokens. Five static error-message copies contain the word “token” in source-controlled recovery advice, not a credential; screening allows only that exact literal inside an actual TIMEOUT error. Exact source may refer to a token variable or contain explicit fake-test strings; there are no secret values in it.

Deliberately excluded: executables, target directories, .git, datastores, raw terminal/build logs containing absolute host paths, arbitrary stderr, environment values, external endpoints, credentials and personal data. Do not substitute some neighboring directory for this allowlist. No source was enabled by default or pushed.
