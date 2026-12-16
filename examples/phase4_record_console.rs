//! One EOF-delimited JSON request per process. Browser requests never select
//! a path, enter the SQL executor, or address the replicated ledger.
use serde::Deserialize;
use serde_json::{json, Value};
use std::io::{self, Read};
use std::path::PathBuf;
use std::{env, fs};
use titan::phase4_storage::RecordStore;

const MAX_FRAME: usize = 32 * 1024;
const MAX_VALUE: usize = 4096;
const MAX_RECORDS: usize = 2048;
const CHECKPOINT_WAL_BYTES: u64 = 4 * 1024 * 1024;
const FULL: &str = "Point sandbox full (2048 records); update an existing key";
const UNAVAILABLE: &str = "Point store unavailable or in use";
const UNCERTAIN: &str = "Write outcome uncertain; read the key before retrying";
type Reply<T> = Result<T, &'static str>;

#[derive(Debug, Deserialize)]
#[serde(tag = "op", rename_all = "lowercase", deny_unknown_fields)]
enum Request {
    Stats {},
    Get { key: String },
    Put { key: String, value: String },
}

fn parse(input: impl Read) -> Reply<Request> {
    let mut frame = Vec::new();
    input
        .take(MAX_FRAME as u64 + 1)
        .read_to_end(&mut frame)
        .map_err(|_| "Cannot read request")?;
    if frame.len() > MAX_FRAME {
        return Err("Request exceeds 32 KiB");
    }
    let request: Request = serde_json::from_slice(&frame).map_err(|_| "Invalid point request")?;
    match &request {
        Request::Get { key } | Request::Put { key, .. } if !(1..=96).contains(&key.len()) => {
            Err("Key must contain 1 to 96 UTF-8 bytes")
        }
        Request::Put { value, .. } if value.len() > MAX_VALUE => {
            Err("Value exceeds 4096 UTF-8 bytes")
        }
        _ => Ok(request),
    }
}

fn store_path() -> Reply<PathBuf> {
    let home = env::var_os("HOME")
        .map(PathBuf::from)
        .filter(|dir| dir.is_absolute())
        .ok_or(UNAVAILABLE)?;
    let dir = home.join(".local/share/titan-phase5-browser-records");
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder
        .recursive(true)
        .create(&dir)
        .map_err(|_| UNAVAILABLE)?;
    let metadata = dir.symlink_metadata().map_err(|_| UNAVAILABLE)?;
    if !metadata.is_dir() {
        return Err(UNAVAILABLE);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if metadata.permissions().mode() & 0o077 != 0 {
            return Err(UNAVAILABLE);
        }
    }
    Ok(dir)
}

fn execute(request: Request) -> Reply<Value> {
    let db = RecordStore::open(store_path()?).map_err(|_| UNAVAILABLE)?;
    run(&db, request)
}

// Each call holds the engine's on-disk writer fence from open until drop.
// The count/insert decision is therefore serialized across bridge processes.
fn run(db: &RecordStore, request: Request) -> Reply<Value> {
    let write = if let Request::Put { key, value } = &request {
        let before = db.stats().map_err(|_| UNAVAILABLE)?;
        // Bound repeated edits' WAL growth; do not make a committed PUT
        // appear to fail if maintenance cannot complete after the commit.
        if before.wal_bytes >= CHECKPOINT_WAL_BYTES {
            db.checkpoint().map_err(|_| UNAVAILABLE)?;
        }
        let mut tx = db.begin().map_err(|_| UNAVAILABLE)?;
        if before.keys.checked_sub(1).ok_or(UNAVAILABLE)? >= MAX_RECORDS
            && tx.get(key.as_bytes()).map_err(|_| UNAVAILABLE)?.is_none()
        {
            return Err(FULL);
        }
        tx.put(key.as_bytes(), value.as_bytes())
            .map_err(|_| "Cannot stage record")?;
        Some(tx.commit().map_err(|_| UNCERTAIN)?)
    } else {
        None
    };
    let err = if write.is_some() {
        UNCERTAIN
    } else {
        UNAVAILABLE
    };
    let stats = db.stats().map_err(|_| err)?;
    // The store's own format sentinel occupies one physical key and sequence 1.
    let records = stats.keys.checked_sub(1).ok_or(err)?;
    let sequence = stats.sequence;
    match request {
        Request::Stats {} => Ok(json!({"records": records, "sequence": sequence})),
        Request::Get { ref key } | Request::Put { ref key, .. } => {
            // Validate PUT through a fresh snapshot, not by echoing the input.
            let mut reader = db.begin().map_err(|_| err)?;
            let bytes = reader.get(key.as_bytes()).map_err(|_| err)?;
            let value = bytes.map(String::from_utf8).transpose().map_err(|_| err)?;
            if value.as_ref().is_some_and(|s| s.len() > MAX_VALUE) {
                return Err(err);
            }
            if let Request::Put {
                value: ref sent, ..
            } = request
            {
                if write != Some(sequence) || value.as_ref() != Some(sent) {
                    return Err(UNCERTAIN);
                }
            }
            Ok(
                json!({"key": key, "exists": value.is_some(), "value": value,
                      "records": records, "sequence": sequence}),
            )
        }
    }
}

fn main() {
    let response = match parse(io::stdin().lock()).and_then(execute) {
        Ok(result) => json!({"ok": true, "result": result}),
        Err(error) => json!({"ok": false, "error": error, "result": null}),
    };
    println!("{response}");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_object_only() {
        for r in [
            r#"{"op":"stats","key":"x"}"#,
            r#"{"op":"delete","key":"x"}"#,
            r#"{"op":"get","key":"x","value":null}"#,
            r#"{"op":"put","key":"x"}"#,
            r#"{"op":"get","key":"a","key":"b"}"#,
            r#"{"op":"stats"} {}"#,
            r#"{"op":"stats","op":"stats"}"#,
            r#"{"op":"get","key":""}"#,
            r#"{"op":"put","key":"x","value":"y","path":"/tmp"}"#,
        ] {
            assert!(parse(r.as_bytes()).is_err(), "{r}");
        }
    }

    #[test]
    fn full_store_checkpoints_and_only_accepts_overwrites() {
        let home = tempfile::tempdir().unwrap();
        let db = RecordStore::open(home.path()).unwrap();
        let mut fill = db.begin().unwrap();
        for index in 0..MAX_RECORDS {
            fill.put(index.to_string().as_bytes(), &[b'x'; MAX_VALUE])
                .unwrap();
        }
        let sequence = fill.commit().unwrap();
        assert!(db.stats().unwrap().wal_bytes >= CHECKPOINT_WAL_BYTES);
        let write = |name: &str| Request::Put {
            key: name.to_owned(),
            value: "after".to_owned(),
        };
        assert_eq!(run(&db, write("overflow")), Err(FULL));
        assert_eq!(db.stats().unwrap().checkpoint_sequence, sequence);
        let edited = run(&db, write("7")).unwrap();
        assert_eq!(edited["records"], MAX_RECORDS);
        assert_eq!(edited["sequence"], sequence + 1);
        drop(db);
        let recovered = RecordStore::open(home.path()).unwrap();
        assert_eq!(
            run(
                &recovered,
                Request::Get {
                    key: "7".to_owned()
                }
            )
            .unwrap(),
            edited
        );
        let mut tx = recovered.begin().unwrap();
        assert_eq!(tx.get(b"overflow").unwrap(), None);
        assert_eq!(tx.get(b"0").unwrap(), Some(vec![b'x'; MAX_VALUE]));
    }

    #[test]
    fn frame_and_utf8_boundaries() {
        let mut b = br#"{"op":"stats"}"#.to_vec();
        b.resize(MAX_FRAME, b' ');
        assert!(parse(b.as_slice()).is_ok());
        b.push(b' ');
        assert!(parse(b.as_slice()).is_err());
        for (k, v, ok) in [
            (48, 1024, true),
            (49, 1024, false),
            (48, 1025, false),
            (1, 0, true),
        ] {
            let frame = json!({"op":"put","key":"\u{0219}".repeat(k),"value":"\u{1f4be}".repeat(v)}).to_string();
            assert_eq!(parse(frame.as_bytes()).is_ok(), ok);
        }
    }
}
