//! Manual, single-engine scale probe. Not a replicated throughput result.
//! TITAN_SCALE_ROWS=10000000 cargo test --release --test phase3_scale -- --ignored --nocapture
use serde_json::{json, Value};
use std::io::Write;
use std::time::Instant;
use tempfile::tempdir;
use titan::tx::Engine;

fn rss_kib(key: &str) -> Option<u64> {
    let v = std::fs::read_to_string("/proc/self/status").ok()?;
    v.lines()
        .find(|line| line.starts_with(key))?
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()
}

fn run(e: &mut Engine, sql: &str, params: Vec<Value>) -> Value {
    let idx = e.applied_index() + 1;
    e.apply(idx, &json!({"type":"sql","sql":sql,"params":params,"request_id":format!("scale-{idx}")}))
        .unwrap()
        .unwrap()
}

fn report(value: Value) {
    println!("{value}");
    std::io::stdout().flush().unwrap();
}

#[test]
#[ignore = "manual: bounded native fsync and multi-million row allocation"]
fn scale() {
    let rows = std::env::var("TITAN_SCALE_ROWS")
        .map_or(Ok(1_000_000_usize), |value| value.parse::<usize>())
        .expect("integer TITAN_SCALE_ROWS");
    assert!((100_000..=10_000_000).contains(&rows) && rows % 50_000 == 0);
    let work = tempdir().unwrap();
    let mut engine = Engine::open(work.path()).unwrap();
    run(&mut engine, "CREATE TABLE ledger (id INTEGER PRIMARY KEY, bucket INTEGER NOT NULL, amount INTEGER NOT NULL)", vec![]);
    let batch = 50_000;
    let sql = format!("INSERT INTO ledger VALUES {}", vec!["(?, ?, ?)"; batch].join(", "));
    let started = Instant::now();
    for lo in (0..rows).step_by(batch) {
        let params = (lo..lo+batch).flat_map(|id| [json!(id),json!(id%13),json!(id*17%173)]).collect();
        assert_eq!(run(&mut engine, &sql, params)["affected"], json!(batch));
        if (lo+batch) % 500_000 == 0 || lo+batch == rows {
            report(json!({"milestone_rows":lo+batch,"ingest_seconds":started.elapsed().as_secs_f64(),
                "peak_rss_kib":rss_kib("VmHWM:"),"scope":"single engine, no Raft"}));
        }
    }
    let ingest_s = started.elapsed().as_secs_f64();
    let checkpoint = Instant::now();
    engine.checkpoint().unwrap();
    let checkpoint_s = checkpoint.elapsed().as_secs_f64();
    let disk_bytes = work.path().join("titan.pages").metadata().unwrap().len();
    drop(engine);
    let reopen = Instant::now();
    let engine = Engine::open(work.path()).unwrap();
    let reopen_s = reopen.elapsed().as_secs_f64();
    let aggregate = engine.read_committed(&json!({"sql":"SELECT COUNT(*), SUM(amount) FROM ledger"})).unwrap();
    let sum: usize=(0..rows).map(|id|id*17%173).sum();
    assert_eq!(aggregate["rows"], json!([[rows, sum]]));
    let mut observed = Vec::new();
    for n in 0..2048 {
        let id = (n*499729+17)%rows;
        let start=Instant::now();
        let data = engine.read_committed(&json!({"sql":"SELECT bucket,amount FROM ledger WHERE id = ?","params":[id]})).unwrap();
        observed.push(start.elapsed().as_nanos());
        assert_eq!(data["rows"],json!([[id%13, id*17%173]]));
    }
    observed.sort_unstable();
    report(json!({"verified_rows_after_reopen":rows,"expected_sum":sum,"point_reads":observed.len(),"scope":"single engine, no Raft",
        "ingest_seconds":ingest_s,"checkpoint_seconds":checkpoint_s,"reopen_seconds":reopen_s,"pages_bytes":disk_bytes,
        "peak_rss_kib":rss_kib("VmHWM:"),"point_read_p50_ns":observed[1023],"point_read_p99_ns":observed[2027]}));
}
