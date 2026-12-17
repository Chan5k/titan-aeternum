# Causal read-only reopen qualification for the one-voter typed lab

This branch is separate from the [sealed one-voter smoke](convergence-one-voter-typed-evidence.md). That execution and all of its limitations attach to its exact binary and source, not this change. A new build requires a new synthetic owner-only ext-family slot under the adopted artifact fingerprint. It cannot adopt or upgrade the sealed smoke slot or other binaries' state. There is no new socket or run claim here.

## Recovery preflight order

1. Hold and verify the same private custody lock and directory identities. Inspect the admission records and committed-fence images of the actual native Journal and Engine WALs using read-only file descriptors. Never open a recoverable existing Store before qualification.
2. Validate the entire WAL-only Journal: exact header, scope, keys/entries and bounded 64-entry one-voter suffix, fully committed and with only the native election no-op at each term start.
3. Parse a canonical, bounded transaction selector; refuse an Engine cursor beyond that Journal. Replay authorized Journal entries from the canonical empty database in memory with the native typed SQL state transition. A term's null election advances only applied, not the database head, version or write counters. A well-formed SQL command follows its native outcome, including an accepted zero-row command's native bookkeeping; an error or out-of-bound postimage cannot be a legitimate lab commit and blocks opening before repair. No read is journaled.
4. At the durable Engine cursor, require exact canonical selector bytes and exact live head object. Regenerate its raw or content-addressed image format via the existing image writer and require every manifest and selected chunk byte-for-byte, plus identical key count. Extra live keys anywhere are rejected, including orphan images, blocks, overlays or unrelated namespaces. Historical tombstoned WAL entries aren't live keys.
5. Check every later committed entry too, so genuine Engine lag can reopen only when the future committed replay is valid. Recheck custody while the lock is held, then native recovery may open the Stores. A physically recoverable unfenced tail isn't re-fenced or trimmed by the preflight itself. The actor subsequently checks recovered frontiers again before applying the legitimate lag.

Preflight compares the current fenced logical image, not every historical physical database representation. Its semantic replay is native-code consistency, not a second independent SQL implementation. It does not guard concurrent malicious same-UID modification, privileged local processes, arbitrary storage controllers, older binaries touching a new lab slot, or hardware power loss.

## Read containment

The one-voter Engine's committed-read branch now explicitly uses the existing bounded in-memory sort with no filesystem spill. Typed ORDER BY retains its validated semantics; a query exceeding the usual memory budget errors instead of escaping to a temporary file. No process-global environment or working directory is changed. The 512 KiB socket reply bound is unchanged; in-process tests can use a larger result to cross the ordinary 4 MiB sort threshold. Ordinary binaries and offline SQL execution retain their existing query policy.

Qualification uses synthetic native stores and the existing init/verify-only command tests. The ordinary network, PostgreSQL wire, multi-voter, customer-data and production exclusions are unchanged.
