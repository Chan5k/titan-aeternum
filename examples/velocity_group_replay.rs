//! Offline G1 witness. stdin: {engine, history: [{index,request,kind,affected?}]}.
//! Input: public requests in observed admission order through the expected
//! cut, never the recovered Journal. Only a copy of the stopped synthetic
//! Engine is opened. argv[1] must be a fresh directory.
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::VecDeque;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use titan::tx::Engine;

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

// Reconstruct the native admin guard scope from the PUBLIC request. The
// driver strips credentials by construction; G1 uses only guarded or untagged SQL.
fn command(entry: &Value) -> Value {
    let mut op = entry.get("request").expect("missing request").clone();
    if op.is_null() {
        assert_eq!(entry["kind"], "noop");
        return op;
    }
    assert_eq!(op["type"], "sql");
    assert!(op
        .as_object()
        .unwrap()
        .keys()
        .all(|k| matches!(k.as_str(), "type" | "sql" | "params" | "guarded_request_id")));
    if let Some(id) = op.as_object_mut().unwrap().remove("guarded_request_id") {
        assert!(op.get("request_id").is_none());
        let hash = digest(&serde_json::to_vec(&("titan-guarded-sql/v1", "admin", &id)).unwrap());
        let deadline = id.as_str().unwrap().split('.').nth(1).unwrap();
        op["request_id"] = json!(format!("r1.{deadline}.{hash}"));
        op["guarded_request"] = json!(true);
    }
    op
}

const CAPACITY: usize = 128;
const CONFLICT: &str = "request_id reused with a different command";
const EXPIRED: &str =
    "REQUEST_EXPIRED: request ID expired; reconcile the original outcome before any retry";

// Check the cache independently of the serial evaluator. Admission (even
// duplicate-PK rejection) inserts once. A hit never refreshes FIFO order,
// even on a different-body conflict or a post-deadline retry.
fn track(fifo: &mut VecDeque<Value>, index: u64, op: &Value, kind: &str) {
    let Some(id) = op["request_id"].as_str() else {
        assert!(matches!(kind, "noop" | "success"));
        return;
    };
    let hash: [u8; 32] = Sha256::digest(serde_json::to_vec(op).unwrap()).into();
    if let Some(hit) = fifo.iter().find(|r| r["id"] == id) {
        if hit["hash"] != json!(hash) {
            assert_eq!(kind, "conflict", "body mismatch at {index}");
        } else {
            assert_eq!(hit["kind"], kind, "cached result at {index}");
        }
        return;
    }
    let through: u64 = id.split('.').nth(1).unwrap().parse().unwrap();
    if through < index {
        assert_eq!(kind, "expired", "expired miss at {index}");
        return;
    }
    assert!(through - index < CAPACITY as u64);
    assert!(matches!(kind, "success" | "sql_error"));
    if fifo.len() == CAPACITY {
        fifo.pop_front();
    }
    fifo.push_back(json!({"index":index, "id":id, "kind":kind, "hash":hash}));
}

fn serial(path: &Path, history: &[Value]) -> io::Result<(Vec<u8>, VecDeque<Value>)> {
    let mut db = Engine::open(path)?;
    assert_eq!(db.applied_index(), 0);
    let mut fifo = VecDeque::new();
    for (n, entry) in history.iter().enumerate() {
        let index = n as u64 + 1;
        assert_eq!(entry["index"], index);
        let op = command(entry);
        let kind = entry["kind"].as_str().unwrap();
        track(&mut fifo, index, &op, kind);
        let result = db.apply(index, &op)?;
        match kind {
            "noop" => assert_eq!(result.unwrap(), Value::Null),
            "success" => {
                let expected = entry["affected"].as_u64().expect("expected affected count");
                assert_eq!(result.unwrap()["affected"], expected, "at {index}");
            }
            "conflict" => assert_eq!(result.unwrap_err(), CONFLICT, "at {index}"),
            "expired" => assert_eq!(result.unwrap_err(), EXPIRED, "at {index}"),
            "sql_error" => assert_eq!(result.unwrap_err(), "duplicate primary key", "at {index}"),
            _ => panic!("unsupported kind at {index}"),
        }
        assert_eq!(db.applied_index(), index);
    }
    let stats = db.stats();
    assert_eq!(stats["incremental_sql"], false);
    assert_eq!(stats["incremental_metadata"], false);
    assert_eq!(fifo.len(), CAPACITY, "G1 requires a saturated FIFO");
    Ok((db.export_snapshot()?, fifo))
}

fn check_fifo(snapshot: &[u8], fifo: &VecDeque<Value>) -> Vec<u64> {
    assert_eq!(&snapshot[..8], b"TITNSM02");
    let size = usize::try_from(u64::from_le_bytes(snapshot[8..16].try_into().unwrap())).unwrap();
    let state: Value = serde_json::from_slice(&snapshot[16..16 + size]).unwrap();
    let receipts = state["receipts"].as_array().unwrap();
    assert_eq!(receipts.len(), CAPACITY);
    assert_eq!(receipts.len(), fifo.len());
    receipts
        .iter()
        .zip(fifo)
        .map(|(r, expected)| {
            assert_eq!(r["guarded"], true);
            for field in ["index", "id", "hash"] {
                assert_eq!(r[field], expected[field], "wrong receipt {field}");
            }
            r["index"].as_u64().unwrap()
        })
        .collect()
}

fn compare(scratch: &Path, source: &Path, history: &[Value]) -> io::Result<Value> {
    fs::create_dir(scratch)?;
    let (expected, fifo) = serial(&scratch.join("serial"), history)?;
    let copy = scratch.join("stopped-copy");
    fs::create_dir(&copy)?;
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        assert!(entry.file_type()?.is_file(), "not a regular Store file");
        fs::copy(entry.path(), copy.join(entry.file_name()))?;
    }
    let db = Engine::open(&copy)?;
    assert_eq!(db.applied_index(), history.len() as u64);
    let stats = db.stats();
    assert_eq!(stats["incremental_metadata"], true);
    let cut = db.checkpoint_status();
    assert!(cut.generations_enabled && !cut.poisoned && cut.checkpoint_sequence > 0);
    let actual = db.export_snapshot()?;
    // Not just the SQL data digest: compare the entire state, all reachable
    // images, normalized receipt bodies (including errors), and checksum.
    if actual != expected {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "canonical snapshot mismatch at index {}: expected {}, got {}",
                db.applied_index(),
                digest(&expected),
                digest(&actual)
            ),
        ));
    }
    let indices = check_fifo(&actual, &fifo);
    Ok(json!({
        "index":db.applied_index(), "bytes":actual.len(),
        "synchronous_legacy_sha256":digest(&expected), "snapshot_sha256":digest(&actual),
        "receipt_count":indices.len(), "receipt_indices":indices,
        "sequence":cut.sequence, "checkpoint_sequence":cut.checkpoint_sequence,
        "incremental_metadata":stats["incremental_metadata"]
    }))
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let input: Value = serde_json::from_reader(io::stdin().lock())?;
    let scratch = PathBuf::from(
        std::env::args_os()
            .nth(1)
            .expect("new disposable directory"),
    );
    let source = Path::new(input["engine"].as_str().unwrap());
    let history = input["history"].as_array().unwrap();
    println!("{}", compare(&scratch, source, history)?);
    Ok(())
}

#[cfg(all(test, unix))]
#[test]
fn same_rows_do_not_hide_changed_receipt_identity() -> io::Result<()> {
    let dir = tempfile::tempdir()?;
    let source = dir.path().join("candidate");
    let mut db = Engine::open(&source)?;
    db.enable_incremental();
    let mut history = vec![
        json!({"index":1,"kind":"noop","request":null}),
        json!({"index":2,"kind":"success","affected":0,"request":{"type":"sql",
            "sql":"CREATE TABLE ledger (id INTEGER PRIMARY KEY, balance INTEGER)","params":[]}}),
        json!({"index":3,"kind":"success","affected":1,"request":{"type":"sql",
            "sql":"INSERT INTO ledger VALUES (1,0)","params":[]}}),
    ];
    for index in 4..=131 {
        history.push(json!({"index":index,"kind":"success","affected":1,
            "request":{"type":"sql","sql":"UPDATE ledger SET balance=balance+? WHERE id=?",
            "params":[1,1],"guarded_request_id":format!("r1.{index}.{index:032x}")}}));
    }
    for e in &history {
        db.apply(e["index"].as_u64().unwrap(), &command(e))?
            .unwrap();
    }
    db.migrate_metadata()?;
    db.enable_checkpoint_generations()?;
    let mut hit = history[3].clone();
    hit["index"] = json!(132);
    let mut conflict = hit.clone();
    conflict["index"] = json!(133);
    conflict["kind"] = json!("conflict");
    conflict["request"]["params"][0] = json!(8);
    let rejected = json!({"index":134,"kind":"sql_error","request":{"type":"sql",
        "sql":"INSERT INTO ledger VALUES (1,0)","params":[],
        "guarded_request_id":format!("r1.134.{:032x}",134)}});
    let mut evicted = hit.clone();
    evicted["index"] = json!(135);
    evicted["kind"] = json!("expired");
    history.extend([hit, conflict, rejected, evicted]);
    let commands = history[131..].iter().map(command).collect::<Vec<_>>();
    let (db, _) = db.apply_group(132, &commands.iter().collect::<Vec<_>>(), 1024)?;
    drop(db);
    let observed = compare(&dir.path().join("valid"), &source, &history)?;
    assert_eq!(observed["receipt_indices"][0], 5);
    assert_eq!(observed["receipt_indices"][127], 134);

    // Keep SQL, order, row values, counters, indices and outcomes identical.
    // The full canonical byte check must still reject this control.
    history[4]["request"]["guarded_request_id"] = json!(format!("r1.5.{:032x}", 999));
    let err = compare(&dir.path().join("wrong-id"), &source, &history).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    assert!(err.to_string().starts_with("canonical snapshot mismatch"));
    Ok(())
}
