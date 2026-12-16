//! Durable single-engine point-record scaling. This does not benchmark replicated SQL.
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::error::Error;
use std::fs;
use std::path::Path;
use std::time::Instant;
use tempfile::tempdir;
use titan::phase4_storage::RecordStore;

fn io_metrics() -> BTreeMap<String, u64> {
    fs::read_to_string("/proc/self/io")
        .unwrap_or_default()
        .lines()
        .filter_map(|line| {
            let (field, val) = line.split_once(':')?;
            Some((field.to_owned(), val.trim().parse().ok()?))
        })
        .collect()
}
fn delta(before: &BTreeMap<String, u64>) -> Value {
    let now = io_metrics();
    json!(now
        .into_iter()
        .filter_map(|(k, v)| before.get(&k).map(|p| (k, v.saturating_sub(*p))))
        .collect::<BTreeMap<_, _>>())
}
fn peak_rss_kib() -> Option<u64> {
    fs::read_to_string("/proc/self/status")
        .ok()?
        .lines()
        .find(|l| l.starts_with("VmHWM:"))?
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()
}
fn file_bytes(root: &Path, file: &str) -> u64 {
    fs::metadata(root.join(file)).map_or(0, |m| m.len())
}
fn key(n: usize) -> [u8; 8] {
    (n as u64).to_be_bytes()
}
fn value(n: usize) -> [u8; 8] {
    ((n * 17 % 173) as u64).to_be_bytes()
}
fn run(count: usize) -> Result<Value, Box<dyn Error>> {
    let dir = tempdir()?;
    let root = dir.path();
    let db = RecordStore::open(root)?;
    let start = Instant::now();
    for lo in (0..count).step_by(4096) {
        let mut tx = db.begin()?;
        for i in lo..(lo + 4096).min(count) {
            tx.put(&key(i), &value(i))?;
        }
        tx.commit()?;
    }
    let ingest_s = start.elapsed().as_secs_f64();
    let start = Instant::now();
    db.checkpoint()?;
    let checkpoint_s = start.elapsed().as_secs_f64();
    let pages = file_bytes(root, "titan.pages");
    let wal = file_bytes(root, "titan.wal");
    let base = io_metrics();
    let mut verified = BTreeMap::new();
    let mut latencies = Vec::new();
    for n in 0..256 {
        let i = (17 + n * 10007) % count;
        let k = key(i);
        let new = (900_000u64 + n as u64).to_be_bytes();
        let start = Instant::now();
        let mut tx = db.begin()?;
        let expected = verified.get(&i).copied().unwrap_or_else(|| value(i));
        if tx.get(&k)?.as_deref() != Some(expected.as_slice()) {
            return Err(format!("old value mismatch on key {i}").into());
        }
        tx.put(&k, &new)?;
        tx.commit()?;
        latencies.push(start.elapsed().as_nanos());
        verified.insert(i, new);
    }
    let io = delta(&base);
    let last_stats = serde_json::to_value(db.stats()?)?;
    let wal_delta = file_bytes(root, "titan.wal")
        .checked_sub(wal)
        .ok_or("WAL shortened during probe")?;
    let after_pages = file_bytes(root, "titan.pages");
    drop(db);
    let start = Instant::now();
    let replayed = RecordStore::open(root)?;
    let reopen_s = start.elapsed().as_secs_f64();
    if replayed.stats()?.keys != count + 1 {
        return Err("reopened record count (including format marker) differs".into());
    }
    let mut tx = replayed.begin()?;
    for (&i, v) in &verified {
        if tx.get(&key(i))?.as_deref() != Some(v.as_slice()) {
            return Err(format!("recovered value mismatch on key {i}").into());
        }
    }
    let mut point_latency = Vec::new();
    for n in 0..2048 {
        let i = (90113 * n + 317) % count;
        let expected = verified.get(&i).copied().unwrap_or_else(|| value(i));
        let start = Instant::now();
        let row = tx.get(&key(i))?;
        point_latency.push(start.elapsed().as_nanos());
        if row.as_deref() != Some(expected.as_slice()) {
            return Err(format!("post-reopen point sample differs on {i}").into());
        }
    }
    point_latency.sort_unstable();
    tx.commit()?;
    latencies.sort_unstable();
    Ok(json!({
        "rows": count, "probe":"read + update + durable commit of one integer record",
        "scope":"single engine record API; no SQL, network, or replication",
        "mutations":256,"ingest_seconds":ingest_s,"checkpoint_seconds":checkpoint_s,
        "reopen_seconds":reopen_s,"peak_rss_kib":peak_rss_kib(),
        "verified_rows_after_reopen":count,"verified_point_samples":point_latency.len(),
        "point_read_p50_us":point_latency[1023] as f64/1000.,"point_read_p99_us":point_latency[2027] as f64/1000.,
        "pages_bytes_before_probe":pages,"pages_bytes_after_probe":after_pages,
        "wal_bytes_added":wal_delta,"wal_bytes_per_mutation":wal_delta as f64/256.0,
        "linux_io_counters_during_probe":io,
        "mutation_p50_us":latencies[127] as f64/1000.0,"mutation_p99_us":latencies[253] as f64/1000.0,
        "storage_stats_before_reopen":last_stats,
    }))
}
fn main() -> Result<(), Box<dyn Error>> {
    let input: Vec<_> = std::env::args().skip(1).collect();
    if input.is_empty() || input.len() > 5 {
        return Err("Supply one or more row counts: 10000 100000 1000000 10000000".into());
    }
    for n in input {
        let count = n.parse()?;
        if !matches!(count, 10_000 | 100_000 | 1_000_000 | 10_000_000) {
            return Err("Row count is outside the experiment matrix".into());
        }
        println!("{}", run(count)?);
    }
    Ok(())
}
