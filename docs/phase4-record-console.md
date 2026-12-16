# Browser point-record sandbox

The browser console invokes the Linux example once per operation through WSL.
It uses the real TITAN point store under the WSL user's
`~/.local/share/titan-phase4-browser-records`, **not** Raft, SQL, a ledger
table, a benchmark dataset, or a network database. This local lab is shared
by console users running under the same WSL account; it is not a tenant boundary.
The fixed data directory must stay private (mode 0700). Do not store secrets.

Each invocation consumes one JSON object followed by EOF (32 KiB maximum)
and writes one JSON line. Supported input:

- `{"op":"stats"}`
- `{"op":"put","key":"note","value":"hello"}`
- `{"op":"get","key":"note"}`

Keys are 1–96 UTF-8 bytes; values 0–4096 UTF-8 bytes. No delete, path
override or extra field is accepted. At 2,048 distinct user keys only edits
are permitted. With a WAL of at least 4 MiB, the next put attempt performs
a full checkpoint before staging its write. This is not a filesystem quota.
A put commits and reads a new snapshot while the store's exclusive file lock
is held. A fresh process recovers the store for each subsequent command.
Contention may return an unavailable error; on an uncertain write outcome,
read the key before retrying.

Read the JSON `ok` flag, not just the process exit code. Success gives
`result.sequence` (the durable physical sequence, initially 1 because of
the format marker) and `result.records` (distinct keys excluding that marker).
Point operations add `key`, `exists` and `value`; a miss is false/null, not
an empty string. Failure gives `ok:false`, `result:null` and a short error.
No input frame or internal error path is echoed on failure.

## Reproduce (Linux or WSL, from repository root)

```sh
cargo build --release --locked --example phase4_record_console
cargo test --release --locked --example phase4_record_console
python3 -B tests/phase4_record_console.py
```

The Python test uses disposable HOME directories and fresh processes,
not the console's existing data. To verify the locally installed executable:
`python3 -B tests/phase4_record_console.py --binary .titan-local/titan-phase4-record-console-linux`.
The Rust full-store test fills all 2,048 keys with 4 KiB values, exercises a
checkpoint, rejects an extra key, updates an existing key and checks recovery.
