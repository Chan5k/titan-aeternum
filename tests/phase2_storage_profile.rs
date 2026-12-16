//! Single-engine durability probe. No network, quorum or client serialization.
//! Run: cargo test --release --test phase2_storage_profile -- --ignored --nocapture --test-threads=1
use serde_json::{json, Value};
use std::time::Instant;
use tempfile::tempdir;
use titan::tx::Engine;

fn memory(key: &str) -> Option<u64> {
    let s = std::fs::read_to_string("/proc/self/status").ok()?;
    s.lines()
        .find(|line| line.starts_with(key))?
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()
}
fn run(e: &mut Engine, sql: &str, params: Vec<Value>) -> Value {
    let n = e.applied_index() + 1;
    let cmd = json!({"type":"sql","sql":sql,"params":params,"request_id":format!("bench{n}")});
    e.apply(n, &cmd).unwrap().unwrap()
}
fn probe(count: usize, batch: usize) {
    let d = tempdir().unwrap();
    let mut e = Engine::open(d.path()).unwrap();
    let original = memory("VmRSS:");
    run(&mut e,"CREATE TABLE ledger (id INTEGER PRIMARY KEY, customer_id INTEGER, amount INTEGER NOT NULL)",vec![]);
    let sql = format!(
        "INSERT INTO ledger VALUES {}",
        vec!["(?, ?, ?)"; batch].join(", ")
    );
    let start = Instant::now();
    for start_id in (0..count).step_by(batch) {
        let params = (start_id..start_id + batch)
            .flat_map(|id| [json!(id), json!(id % 2 + 1), json!(id * 17 % 173)])
            .collect();
        assert_eq!(run(&mut e, &sql, params)["affected"], batch);
    }
    let elapsed = start.elapsed().as_micros();
    let ingested = memory("VmRSS:");
    let before = e.stats();
    let start = Instant::now();
    assert_eq!(
        run(&mut e, "UPDATE ledger SET amount=999 WHERE id=1234", vec![])["affected"],
        1
    );
    let write = start.elapsed().as_micros();
    let after = e.stats();
    let start = Instant::now();
    e.checkpoint().unwrap();
    let checkpoint = start.elapsed().as_micros();
    let pages = d.path().join("titan.pages").metadata().unwrap().len();
    drop(e);
    let start = Instant::now();
    let mut e = Engine::open(d.path()).unwrap();
    let reopen = start.elapsed().as_micros();
    let start = Instant::now();
    let snap = e.export_snapshot().unwrap();
    let snapshot = start.elapsed().as_micros();
    let snap_len = snap.len();
    drop(snap);
    let verified = e
        .read_committed(&json!({"sql":"SELECT COUNT(*) FROM ledger"}))
        .unwrap();
    assert_eq!(verified["rows"], json!([[count]]));
    let query = "SELECT amount FROM ledger WHERE id=?";
    let mut local = Vec::new();
    let mut logged = Vec::new();
    for i in 0..2048 {
        let key = (i * 10007 + 1234) % count;
        let expected = if key == 1234 { 999 } else { key * 17 % 173 };
        let cmd = json!({"sql":query,"params":[key]});
        let start = Instant::now();
        let data = e.read_committed(&cmd).unwrap();
        local.push(start.elapsed().as_nanos());
        assert_eq!(data["rows"], json!([[expected]]));
        if i < 64 {
            let start = Instant::now();
            let durable = run(&mut e, query, vec![json!(key)]);
            logged.push(start.elapsed().as_nanos());
            assert_eq!(durable["rows"], data["rows"]);
        }
    }
    local.sort_unstable();
    logged.sort_unstable();
    let read = e.stats();
    println!(
        "{}",
        json!({
            "rows":count,"batch":batch,"ingest_us":elapsed,
            "wal_bytes":before["storage"]["wal_bytes"],"update_us":write,
            "update_wal_bytes":after["storage"]["wal_bytes"].as_u64().unwrap()-before["storage"]["wal_bytes"].as_u64().unwrap(),
            "update_profile":after["last_local_apply"],"update_store":after["storage"]["last_local_write"],
            "checkpoint_us":checkpoint,"pages_bytes":pages,"reopen_us":reopen,
            "snapshot_bytes":snap_len,"snapshot_export_us":snapshot,
            "cold_rss_kib":original,"ingested_rss_kib":ingested,"peak_rss_kib":memory("VmHWM:"),
            "local_read_count":local.len(),"local_p50_ns":local[1023],"local_p99_ns":local[2027],
            "logged_read_count":logged.len(),"logged_p50_ns":logged[31],"logged_p99_ns":logged[63],
            "last_logged_profile":read["last_local_apply"],"last_logged_store":read["storage"]["last_local_write"]
        })
    );
}
#[test]
#[ignore = "manual: 100k rows and actual fsync"]
fn hundred_k() {
    probe(100_000, 1_000);
}
#[test]
#[ignore = "manual: 1 million rows and actual fsync"]
fn million() {
    probe(1_000_000, 10_000);
}
