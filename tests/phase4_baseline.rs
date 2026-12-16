//! Real single-engine benchmark. No client, transport or consensus is included.
//! Run in a fresh process for EACH size, with TMPDIR on the target filesystem:
//! TITAN_BASELINE_ROWS=10000 cargo test --release --locked --test phase4_baseline -- --ignored --nocapture --test-threads=1
use serde_json::{json, Value};
use std::fs;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::time::Instant;
use tempfile::tempdir;
use titan::tx::Engine;

const KEY: usize = 1234;
const REPS: usize = 9;
const READS: usize = 2048;

fn memory(key: &str) -> Option<u64> {
    let v = fs::read_to_string("/proc/self/status").ok()?;
    v.lines()
        .find(|line| line.starts_with(key))?
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()
}

struct Io {
    read: u64,
    write: u64,
    rchar: u64,
    wchar: u64,
    probe: u64,
}

fn io() -> Option<Io> {
    let v = fs::read_to_string("/proc/self/io").ok()?;
    let field = |key: &str| {
        v.lines()
            .find_map(|line| line.strip_prefix(key)?.trim().parse::<u64>().ok())
    };
    Some(Io {
        read: field("read_bytes:")?,
        write: field("write_bytes:")?,
        rchar: field("rchar:")?,
        wchar: field("wchar:")?,
        probe: v.len() as u64,
    })
}

// read_bytes/write_bytes are Linux per-process counters, NOT block-device telemetry.
// /proc/self/io reads themselves count towards rchar; retain the raw delta too.
fn delta(before: Option<Io>, after: Option<Io>) -> Value {
    let (Some(a), Some(b)) = (before, after) else {
        return Value::Null;
    };
    json!({"linux_read_bytes":b.read-a.read,"linux_write_bytes":b.write-a.write,
           "rchar_raw":b.rchar-a.rchar,"rchar_minus_probe":(b.rchar-a.rchar).checked_sub(a.probe),
           "wchar":b.wchar-a.wchar})
}

fn report(value: Value) {
    println!("P4_SQL {value}");
    std::io::stdout().flush().unwrap();
}

fn run(e: &mut Engine, sql: &str, params: Vec<Value>) -> Value {
    let idx = e.applied_index() + 1;
    e.apply(
        idx,
        &json!({"type":"sql","sql":sql,"params":params,"request_id":format!("bench{idx:09}")}),
    )
    .unwrap()
    .unwrap()
}

fn update(i: usize) -> Value {
    json!({"type":"sql","sql":"UPDATE ledger SET amount=? WHERE id=?",
           "params":[900+i,KEY],"request_id":format!("p4-update-{i}")})
}

fn point(db: &Engine, id: usize) -> Value {
    db.read_committed(&json!({"sql":"SELECT amount FROM ledger WHERE id=?","params":[id]}))
        .unwrap()
}

// Inspect the actual appended TWL1 frame, outside the timed interval. Do not equate
// logical image bytes to WAL bytes: deduplication reuses unchanged chunks.
fn frame_profile(path: &Path, offset: u64, len: u64) -> Value {
    let mut f = fs::File::open(path).unwrap();
    f.seek(SeekFrom::Start(offset)).unwrap();
    let mut bytes = vec![0; len.try_into().unwrap()];
    f.read_exact(&mut bytes).unwrap();
    let u32at = |i: usize| u32::from_le_bytes(bytes[i..i + 4].try_into().unwrap());
    let u64at = |i: usize| u64::from_le_bytes(bytes[i..i + 8].try_into().unwrap());
    assert_eq!(&bytes[..4], b"TWL1");
    assert_eq!(u64at(16) + 48, len);
    let footer = bytes.len() - 16;
    assert_eq!(&bytes[footer..footer + 4], b"DONE");
    assert_eq!(u64at(footer + 4), u64at(8));
    assert_eq!(crc32fast::hash(&bytes[..28]), u32at(28));
    assert_eq!(crc32fast::hash(&bytes[32..footer]), u32at(24));
    assert_eq!(u32at(24), u32at(footer + 12));
    let mut image = None;
    let (mut added, mut manifests, mut state, mut blocks) = (0, 0, 0, 0);
    let mut pos = 36usize;
    for _ in 0..u32at(32) {
        let present = bytes[pos] != 0;
        let key_len = u32at(pos + 1) as usize;
        let val_len = u64at(pos + 5) as usize;
        pos += 13;
        let key = &bytes[pos..pos + key_len];
        pos += key_len;
        let val = &bytes[pos..pos + val_len];
        if present && key.starts_with(b"tx/image/") && val.starts_with(b"TITCHK01") {
            image = Some(u64at(pos + 8));
            manifests += val_len;
        }
        if present && key.starts_with(b"tx/block/") {
            added += val_len;
            blocks += 1;
        }
        if present && key == b"tx/state/1" {
            state += val_len;
        }
        pos += val_len;
    }
    assert_eq!(pos, footer);
    json!({"frame_seq":u64at(8),"operations":u32at(32),
        "manifest_image_bytes":image,"manifest_bytes":manifests,
        "new_chunks":blocks,"new_chunk_bytes":added,"transaction_metadata_bytes":state})
}

#[test]
#[ignore = "manual: actual fsync and multi-million row allocation"]
fn phase4_baseline() {
    let n: usize = std::env::var("TITAN_BASELINE_ROWS")
        .unwrap_or_else(|_| "10000".into())
        .parse()
        .unwrap();
    assert!(matches!(n, 10_000 | 100_000 | 1_000_000 | 10_000_000));
    let workspace = tempdir().unwrap();
    let path = workspace.path();
    let wal = path.join("titan.wal");
    let wal_len = || fs::metadata(&wal).unwrap().len();
    let mut e = Engine::open(path).unwrap();
    let cold = memory("VmRSS:");
    run(&mut e,"CREATE TABLE ledger (id INTEGER PRIMARY KEY, bucket INTEGER NOT NULL, amount INTEGER NOT NULL)",vec![]);
    let batch = n.min(100_000);
    let sql = format!(
        "INSERT INTO ledger VALUES {}",
        vec!["(?, ?, ?)"; batch].join(", ")
    );
    let t = Instant::now();
    for lo in (0..n).step_by(batch) {
        let params = (lo..lo + batch)
            .flat_map(|id| [json!(id), json!(id % 13), json!(id * 17 % 173)])
            .collect();
        assert_eq!(run(&mut e, &sql, params)["affected"], batch);
        if (lo + batch) % 1_000_000 == 0 {
            report(
                json!({"event":"ingest","rows":n,"loaded":lo+batch,"ingest_ms":t.elapsed().as_millis(),"rss_kib":memory("VmRSS:")}),
            );
        }
    }
    let elapsed = t.elapsed();
    let ingest_wal = wal_len();
    let t = Instant::now();
    e.checkpoint().unwrap();
    let checkpoint = t.elapsed();
    assert_eq!(wal_len(), 0);
    assert_eq!(point(&e, KEY)["rows"], json!([[KEY * 17 % 173]]));
    report(
        json!({"event":"fixture","rows":n,"batch":batch,"cold_rss_kib":cold,
      "before_rss_kib":memory("VmRSS:"),"ingest_us":elapsed.as_micros(),"ingest_wal_bytes":ingest_wal,
      "checkpoint_us":checkpoint.as_micros(),"pages_bytes":fs::metadata(path.join("titan.pages")).unwrap().len()}),
    );
    let mut commits = vec![];
    let mut growth = vec![];
    for i in 0..REPS {
        let cmd = update(i);
        let seq = e.applied_index() + 1;
        let before = wal_len();
        let a = io();
        let start = Instant::now();
        let answer = e.apply(seq, &cmd).unwrap().unwrap();
        let ns = start.elapsed().as_nanos();
        let io_delta = delta(a, io());
        let after = wal_len();
        assert_eq!(answer["affected"], 1);
        assert!(after > before);
        let stats = e.stats();
        assert_eq!(stats["storage"]["wal_bytes"], after);
        assert_eq!(stats["last_local_apply"]["index"], seq);
        assert_eq!(point(&e, KEY)["rows"], json!([[900 + i]]));
        let profile = frame_profile(&wal, before, after - before);
        assert_eq!(
            profile["frame_seq"],
            stats["storage"]["last_local_write"]["sequence"]
        );
        commits.push(ns);
        growth.push(after - before);
        report(
            json!({"event":"mutation","rows":n,"i":i,"payload_bytes":8,"commit_ns":ns,
          "rss_kib":memory("VmRSS:"),"wal_delta_bytes":after-before,"wal_ratio":(after-before) as f64/8.0,
          "frame":profile,"io":io_delta,"apply":stats["last_local_apply"],"store":stats["storage"]["last_local_write"]}),
        );
    }
    let applied = e.applied_index();
    let hash = e.stats()["data_sha256"].clone();
    assert!(hash.as_str().is_some_and(|s| s.len() == 64));
    drop(e);
    let a = io();
    let start = Instant::now();
    let mut e = Engine::open(path).unwrap();
    let reopen_us = start.elapsed().as_micros();
    let reopen_io = delta(a, io());
    assert_eq!(e.applied_index(), applied);
    assert_eq!(e.stats()["data_sha256"], hash);
    assert_eq!(point(&e, KEY)["rows"], json!([[900 + REPS - 1]]));
    assert_eq!(
        e.apply(applied, &update(REPS - 1)).unwrap().unwrap()["affected"],
        1
    );
    let expected_sum =
        (0..n).map(|id| id * 17 % 173).sum::<usize>() - KEY * 17 % 173 + 900 + REPS - 1;
    assert_eq!(
        e.read_committed(&json!({"sql":"SELECT COUNT(*), SUM(amount) FROM ledger"}))
            .unwrap()["rows"],
        json!([[n, expected_sum]])
    );
    let mut latencies = Vec::with_capacity(READS);
    let mut plan = Value::Null;
    let before = wal_len();
    let a = io();
    for i in 0..READS {
        let id = (i * 499729 + KEY) % n;
        let expected = if id == KEY {
            900 + REPS - 1
        } else {
            id * 17 % 173
        };
        let now = Instant::now();
        let row = point(&e, id);
        latencies.push(now.elapsed().as_nanos());
        assert_eq!(row["rows"], json!([[expected]]));
        if i == 0 {
            plan = row["plan"].clone();
        }
    }
    let read_io = delta(a, io());
    assert_eq!(before, wal_len());
    assert!(
        plan.as_array()
            .unwrap()
            .iter()
            .any(|op| op["operator"] == "Primary Key Index Scan"),
        "{plan}"
    );
    commits.sort_unstable();
    growth.sort_unstable();
    latencies.sort_unstable();
    report(
        json!({"event":"verified","rows":n,"writes":REPS,"p50_wal_bytes":growth[REPS/2],
        "p50_commit_ns":commits[REPS/2],"min_commit_ns":commits[0],"max_commit_ns":commits[REPS-1],
        "reopen_us":reopen_us,"reopen_io":reopen_io,"recovered_index":applied,"recovered_sum":expected_sum,"recovered_hash":hash,
        "read_count":READS,"p50_read_ns":latencies[READS/2-1],"p99_read_ns":latencies[(READS*99).div_ceil(100)-1],
        "read_plan":plan,"read_io":read_io,"peak_rss_kib":memory("VmHWM:")}),
    );
}
