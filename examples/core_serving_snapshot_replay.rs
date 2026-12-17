//! Offline oracle for tests/core_serving_checkpoint_live.py. The inputs are
//! stopped synthetic voters (never open originals) and the wire history, not
//! their Raft logs. Replay via synchronous whole-image SQL and compare ALL
//! canonical bytes, including the bounded FIFO and cached result payloads.
//! Also compare each published *physical* cut to synchronous V3 pages, so
//! replaying a WAL cannot mask an accidentally too-new checkpoint.
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use titan::tx::Engine;

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn same(a: &[u8], b: &[u8], label: &str) {
    assert!(
        a == b,
        "{label}: expected {}, observed {}, first mismatch at {}",
        digest(a),
        digest(b),
        a.iter()
            .zip(b)
            .position(|(l, r)| l != r)
            .unwrap_or(a.len().min(b.len()))
    );
}

// Reconstruct the native admin guard scope from the PUBLIC request. The
// driver strips credentials by construction; admin legacy IDs are unchanged.
fn command(entry: &Value) -> Value {
    let mut op = entry["request"].clone();
    if op.is_null() {
        assert_eq!(entry["kind"], "noop");
        return op;
    }
    assert_eq!(op["type"], "sql");
    assert!(op.get("token").is_none());
    if let Some(id) = op.as_object_mut().unwrap().remove("guarded_request_id") {
        assert!(op.get("request_id").is_none());
        let hash = digest(&serde_json::to_vec(&("titan-guarded-sql/v1", "admin", &id)).unwrap());
        let deadline = id.as_str().unwrap().split('.').nth(1).unwrap();
        op["request_id"] = json!(format!("r1.{deadline}.{hash}"));
        op["guarded_request"] = json!(true);
    }
    op
}

fn replay(path: &Path, entries: &[Value], v3: bool) -> Engine {
    let mut db = Engine::open(path).unwrap();
    assert_eq!(db.applied_index(), 0);
    if v3 {
        db.enable_incremental();
    }
    for (offset, e) in entries.iter().enumerate() {
        let index = offset as u64 + 1;
        assert_eq!(e["index"], index);
        let outcome = db.apply(index, &command(e)).unwrap();
        match e["kind"].as_str().unwrap() {
            "noop" => assert_eq!(outcome.unwrap(), Value::Null),
            "expired" => assert!(outcome.unwrap_err().starts_with("REQUEST_EXPIRED:")),
            "success" => assert_eq!(outcome.unwrap()["affected"], e["affected"], "at {index}"),
            other => panic!("unsupported replay operation: {other}"),
        }
        assert_eq!(db.applied_index(), index);
    }
    db
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let input: Value = serde_json::from_reader(io::stdin().lock())?;
    let history = input["history"].as_array().unwrap();
    let voters = input["voters"].as_array().unwrap();
    assert!(!history.is_empty() && !voters.is_empty());
    let scratch = PathBuf::from(
        std::env::args_os()
            .nth(1)
            .expect("new disposable directory"),
    );
    fs::create_dir(&scratch)?; // refuse reusing any existing state
    let control = replay(&scratch.join("legacy"), history, false);
    assert_eq!(control.stats()["incremental_sql"], false);
    let expected = control.export_snapshot()?;
    let mut observations = Vec::new();
    for (i, voter) in voters.iter().enumerate() {
        let source = Path::new(voter["engine"].as_str().unwrap());
        let copy = scratch.join(format!("copy-{i}"));
        fs::create_dir(&copy)?;
        for item in fs::read_dir(source)? {
            let item = item?;
            assert!(item.file_type()?.is_file(), "not a regular Store file");
            fs::copy(item.path(), copy.join(item.file_name()))?;
        }
        let recovered = Engine::open(&copy)?;
        assert_eq!(recovered.applied_index(), history.len() as u64);
        assert!(recovered.stats()["incremental_overlay"].is_object());
        let observed = recovered.export_snapshot()?;
        same(&expected, &observed, "canonical snapshot");
        let mut row = json!({"voter":voter["voter"], "snapshot_sha256":digest(&observed),
            "bytes":observed.len(), "index":recovered.applied_index(),
            "overlay":recovered.stats()["incremental_overlay"]});
        if let Some(index) = voter["capture_index"].as_u64() {
            assert!(index > 0 && index <= history.len() as u64);
            let dir = scratch.join(format!("cut-{i}"));
            let mut oracle = replay(&dir, &history[..index as usize], true);
            oracle.checkpoint()?;
            let pages = fs::read(dir.join("titan.pages"))?;
            let id = voter["checkpoint_id"].as_u64().unwrap();
            let selected = fs::read(copy.join(format!("checkpoint-{id:016x}.pages")))?;
            same(&pages, &selected, "physical cut");
            assert_eq!(
                recovered.stats()["storage"]["checkpoint_sequence"],
                oracle.stats()["storage"]["checkpoint_sequence"]
            );
            row["capture_index"] = json!(index);
            row["synchronous_v3_pages_sha256"] = json!(digest(&pages));
            row["selected_pages_sha256"] = json!(digest(&selected));
        }
        observations.push(row);
    }
    println!(
        "{}",
        json!({"synchronous_legacy_sha256":digest(&expected),
        "bytes":expected.len(), "index":history.len(), "voters":observations})
    );
    Ok(())
}
