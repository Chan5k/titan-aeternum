//! Single-engine reference benchmark, not a cluster throughput measurement.
//! Uses a unique disposable storage directory and actual fenced durable writes.
//! cargo test --release --test tx_amplification -- --ignored --nocapture
use serde_json::{json, Value};
use std::time::Instant;
use tempfile::tempdir;
use titan::tx::Engine;

fn run(e: &mut Engine, sql: &str, params: Vec<Value>) -> Value {
    let index = e.applied_index() + 1;
    let cmd = json!({"type":"sql","sql":sql,"params":params,"request_id":format!("bench{index}")});
    e.apply(index, &cmd).unwrap().unwrap()
}

#[test]
#[ignore = "manual 100k-row storage-amplification benchmark"]
fn hundred_thousand_rows() {
    let dir = tempdir().unwrap();
    let mut db = Engine::open(dir.path()).unwrap();
    run(&mut db,"CREATE TABLE ledger (id INTEGER PRIMARY KEY, customer_id INTEGER, amount INTEGER NOT NULL)",vec![]);
    let statement = format!(
        "INSERT INTO ledger VALUES {}",
        vec!["(?, ?, ?)"; 1000].join(", ")
    );
    let start = Instant::now();
    for i in 0..100 {
        let params = (i * 1000..(i + 1) * 1000)
            .flat_map(|id| [json!(id), json!(id % 2 + 1), json!(id * 17 % 173)])
            .collect();
        assert_eq!(run(&mut db, &statement, params)["affected"], 1000);
    }
    let duration = start.elapsed();
    let n = db.stats()["storage"]["wal_bytes"].as_u64().unwrap();
    let start = Instant::now();
    assert_eq!(
        run(
            &mut db,
            "UPDATE ledger SET amount=999 WHERE id=1234",
            vec![]
        )["affected"],
        1
    );
    let elapsed = start.elapsed();
    let n2 = db.stats()["storage"]["wal_bytes"].as_u64().unwrap();
    db.checkpoint().unwrap();
    let bytes = dir.path().join("titan.pages").metadata().unwrap().len();
    drop(db);
    let start = Instant::now();
    let mut db = Engine::open(dir.path()).unwrap();
    let reopen = start.elapsed();
    assert_eq!(
        run(&mut db, "SELECT COUNT(*) FROM ledger", vec![])["rows"],
        json!([[100000]])
    );
    assert_eq!(
        run(&mut db, "SELECT amount FROM ledger WHERE id=1234", vec![])["rows"],
        json!([[999]])
    );
    println!("100000 rows in 100 batches: {duration:?}, WAL {n} bytes. Single-row update: {elapsed:?}, WAL delta {} bytes. Checkpoint: {bytes} bytes. Reopen: {reopen:?}.",n2-n);
}
