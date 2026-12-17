# Experimental one-voter typed serving lab

This branch is **Linux-only, synthetic-data-only, one real native voter**. It has no TCP or outgoing/incoming peer transport, no multi-voter or mixed-version support, and no PostgreSQL wire/ORM compatibility. Do not connect Bastion, existing stores, or customer data. It requires the separately named `titan-typed-lab` binary and new off-by-default feature `convergence-typed-one-voter-lab`. The ordinary `titan` build and bare f64 numeric aliases are unchanged; `titan` built with either lab feature remains an offline stub.

## Durable identity and preflight

The launcher requires a non-root Unix account and trusted, non-group/world-writable vault ancestry. It takes the expected profile, v4 cluster and volume IDs, exact executing artifact SHA-256, and name of a disposable slot in a separately created private custody vault. It does not derive a desired profile from its store. `init` requires a nonexistent slot and refuses any existing (even empty or incomplete) slot. A Linux descriptor-relative `openat2` path guard rejects symlinks, submounts, nonowned/mispermissioned directories and files, unexpected contents, and multiple file links. The vault, slot, both stores and socket directory are owner-only 0700 on the local ext-family filesystem; admission files and the custody lock are 0600. The process sets umask 077 before storage creates files. Mounts with other filesystem magic, including Windows-mounted WSL paths, are not supported. Custody protects separate users; malicious same-UID mutation of this vault or privileged local processes is out of scope.

The same inode-bound exclusive `node.lock` protects scope observation, initialization or recovery, durability barriers, listener lifetime and shutdown. Scope binds this profile, binary, cluster, volume, voter 1, custody UID and pinned vault/slot/lock/child inode identities. Native Journal revision 3 and the sole incompatible `tx/state/typed-one-voter-v1` Engine selector carry that exact scope even at the empty logical state. A fsynced atomic READY record is published **last**, after both native initial markers are durable and independently read back. An interrupted init that never completed READY is not automatically cleaned up or resumed.

Before an existing native Journal or Engine can be opened for recovery, the guard checks exact custody and markers, then walks the **actual** bounded WALs from read-only descriptor-relative handles using the shared native frame parser and commit fence. This verifies the actual Journal header, complete scoped log suffix and endogenous election no-op placement, sole Engine selector and applied/committed bound without truncating, re-fencing or opening a recoverable Store. Only after that can native recovery and local replay run; the recovered frontier must still match. No listener is created until that sequence and the native self-election have succeeded. Preflight scope rejections write no intentional marker, lock, WAL or socket bytes; reads may naturally change atime. Do not run older binaries against this slot: an older physical recovery may write before its logical parser rejects the incompatible format. Separation, not safe old mixed readers, is the v1 promise.

This is WAL-only: generations, physical checkpoints, logical snapshots, log compaction, metadata migrations, grouped writes and guarded/session retries are not accepted. The disposable lab allows at most 64 local log entries, 8 KiB request frames and a 256 KiB logical image, with no compaction or transparent volume upgrade. Invalid statement, bounds and typed semantic failures are checked against a detached preview before proposal; a successful reply is not emitted from that preview. The actual native Raft proposal and Journal fsync precede actual Engine apply and WAL sync, and their durable indexes must agree before the reply. A lost reply is unresolved, not a guaranteed abort. A successful one-voter path does not prove distributed replication, production reliability or power-loss safety.

## Scoped local transport

The only wire route is a fresh Unix socket name in the held private run directory, owner-only 0600. Linux peer credentials must match the effective owner. The request names this distinct protocol and the announced exact scope; it is not an alternate endpoint for ordinary TITAN or any remote protocol. The service never adopts/unlinks a preexisting socket path; a later launcher chooses a fresh name. Prior matching private stale socket names are not used; a foreign or unrecognized file blocks admission.

Closed JSON-line operations are `status`, `read` and `write`. Normal authenticated-host private users cannot send Raft frames through this protocol. The typed wire subset allows typed CREATE (UUID/exact finite columns), INSERT, direct UPDATE/DELETE, and one-table SELECT under the existing binder; it does not allow FK creation, plain f64 columns in a lab table, implicit casts, ALTER, generated defaults, multi-statement transactions or arbitrary query shapes. Both types export as canonical strings. To write exact decimals use the lab-only explicit `DECIMAL('...')` / `DECIMAL($1)` constructor with text parameters, not JSON numbers.

## Build and no-socket verification

In Linux/WSL with cached locked dependencies:

```sh
cargo build --release --locked --offline --features convergence-typed-one-voter-lab --bin titan-typed-lab
cargo test --release --locked --offline --features convergence-typed-one-voter-lab --test typed_one_voter_admission
```

The admission tests invoke only `init` and read-only `verify` in disposable directories; they do not enable or bind a service. They compare filesystem bytes/inventory during rejected legacy, partial, selector/header, conflicting-lock, marker, socket and malformed-log scenarios. The live `serve` command is intentionally a separate verification step requiring authorization and coordination. No live result is claimed by this design or its no-socket tests alone.

The separately opt-in live harness (not executed by the admission suite) is:

```sh
python3 -B tests/typed_one_voter_live.py target/release/titan-typed-lab --approved-synthetic-unix-smoke
```

It uses a fresh temporary ext-family vault under the non-root lab account's home, starts only its own Unix listener, verifies one acknowledged mixed typed mutation against exact expected rows, sends SIGKILL once to that owned process, reopens on a fresh socket and checks the exact row plus native indexes. The elapsed time for one acknowledgement is an observation, not a throughput or distribution claim. Do not use any existing path, and do not claim a live pass before it has actually run under an approved scope.
