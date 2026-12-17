//! Single-threaded engine microbenchmark. Run with --release and provide an
//! existing, private disk-backed work parent (temporary databases cleaned up).
//! The counting allocator exists in this executable only.
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::alloc::{GlobalAlloc, Layout, System};
use std::fs::{metadata, File};
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;
use titan::tx::Engine;

struct Counter;
static CALLS: AtomicU64 = AtomicU64::new(0);
static BYTES: AtomicU64 = AtomicU64::new(0);
fn count(size: usize) {
    CALLS.fetch_add(1, Ordering::Relaxed);
    BYTES.fetch_add(size as u64, Ordering::Relaxed);
}

// SAFETY: all pointers/layouts are passed through to the same System
// allocator unmodified. Accounting uses only nonallocating atomic operations.
unsafe impl GlobalAlloc for Counter {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        count(l.size());
        unsafe { System.alloc(l) }
    }
    unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
        count(l.size());
        unsafe { System.alloc_zeroed(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, s: usize) -> *mut u8 {
        count(s);
        unsafe { System.realloc(p, l, s) }
    }
}
#[global_allocator]
static COUNTER: Counter = Counter;

fn mutation(i: u64) -> Value {
    json!({"type":"sql","sql":"UPDATE ledger SET balance=balance+1 WHERE id=1",
        "params":[],"guarded_request":true,"request_id":format!("r1.{i}.{i:064x}")})
}

fn setup(dir: &Path, v4: bool) -> Engine {
    let mut db = Engine::open(dir).unwrap();
    db.apply(1,&json!({"type":"sql","sql":"CREATE TABLE ledger (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL)"})).unwrap().unwrap();
    db.apply(
        2,
        &json!({"type":"sql","sql":"INSERT INTO ledger VALUES (1,0)"}),
    )
    .unwrap()
    .unwrap();
    db.migrate_incremental().unwrap();
    for index in 3..=130 {
        db.apply(index, &mutation(index)).unwrap().unwrap();
    }
    if v4 {
        db.migrate_metadata().unwrap()
    }
    db.checkpoint().unwrap();
    db
}

// Parse the actual bytes appended by each measured Engine::apply. Do not
// derive physical bytes from the timing profile or a logical snapshot.
fn frame(path: &Path, start: u64, v4: bool) -> (u64, usize, usize, usize, usize) {
    let mut file = File::open(path).unwrap();
    file.seek(SeekFrom::Start(start)).unwrap();
    let mut buf = vec![];
    file.read_to_end(&mut buf).unwrap();
    let size = buf.len();
    assert_eq!(&buf[..4], b"TWL1");
    assert_eq!(&buf[size - 16..size - 12], b"DONE");
    let payload = &buf[32..size - 16];
    assert_eq!(
        u64::from_le_bytes(buf[16..24].try_into().unwrap()),
        payload.len() as u64
    );
    assert_eq!(
        crc32fast::hash(payload),
        u32::from_le_bytes(buf[24..28].try_into().unwrap())
    );
    let n = u32::from_le_bytes(payload[..4].try_into().unwrap());
    let mut p = &payload[4..];
    let (mut values, mut keys, mut result, mut row) = (0, 0, 0, 0);
    let mut receipts = [0, 0];
    for _ in 0..n {
        let present = p[0] as usize;
        let k = u32::from_le_bytes(p[1..5].try_into().unwrap()) as usize;
        let v = u64::from_le_bytes(p[5..13].try_into().unwrap()) as usize;
        let key = &p[13..13 + k];
        if key.starts_with(b"tx/state/") || key.starts_with(b"tx/meta/") {
            if key.starts_with(b"tx/meta/4/r") {
                receipts[present] += 1;
            }
            values += v;
            keys += k;
        } else if key.starts_with(b"tx/result/") {
            result += v;
        } else if key.starts_with(b"tx/overlay/") {
            row += v;
        } else {
            panic!("unexpected point frame operation")
        }
        p = &p[13 + k + v..];
    }
    assert!(p.is_empty());
    assert_eq!(receipts, if v4 { [1, 1] } else { [0, 0] });
    (size as u64, values, keys, result, row)
}

fn sample(dir: &Path, db: &mut Engine, v4: bool, index: u64) {
    let wal = dir.join("titan.wal");
    let offset = metadata(&wal).unwrap().len();
    let cmd = mutation(index);
    let start = Instant::now();
    CALLS.store(0, Ordering::Relaxed);
    BYTES.store(0, Ordering::Relaxed);
    let reply = db.apply(index, &cmd).unwrap().unwrap();
    let calls = CALLS.load(Ordering::Relaxed);
    let bytes = BYTES.load(Ordering::Relaxed);
    let elapsed = start.elapsed().as_nanos();
    assert_eq!(reply["affected"], 1);
    let (wal_size, values, keys, result, row) = frame(&wal, offset, v4);
    let stats = db.stats();
    let profile = &stats["last_local_apply"];
    assert_eq!(stats["incremental_metadata"], v4);
    assert_eq!(stats["storage"]["wal_bytes"], wal_size + offset);
    assert_eq!(profile["incremental"], true);
    assert_eq!(profile["metadata_value_bytes"], values);
    assert_eq!(profile["metadata_key_bytes"], keys);
    assert_eq!(profile["incremental_payload_bytes"], row);
    assert!(result > 0);
    println!(
        "{}",
        json!({"version":if v4 {4}else{3},"index":index,"engine_wal_B":wal_size,
        "values_B":values,"keys_B":keys,"row_B":row,"result_B":result,"allocation_calls":calls,
        "allocation_requested_B":bytes,"apply_ns":elapsed,"staging_us":profile["gc_and_metadata_us"]})
    );
}

fn main() {
    let parent = std::env::args_os().nth(1).expect("work parent directory");
    let a = tempfile::tempdir_in(&parent).unwrap();
    let b = tempfile::tempdir_in(&parent).unwrap();
    let mut old = setup(a.path(), false);
    let mut new = setup(b.path(), true);
    assert!(old.export_snapshot().unwrap() == new.export_snapshot().unwrap());
    for i in 131..=194 {
        // Alternate the order and compare the unmodified snapshot at every step.
        if i % 2 == 0 {
            sample(a.path(), &mut old, false, i);
            sample(b.path(), &mut new, true, i);
        } else {
            sample(b.path(), &mut new, true, i);
            sample(a.path(), &mut old, false, i);
        }
        assert!(old.export_snapshot().unwrap() == new.export_snapshot().unwrap());
    }
    let bytes = old.export_snapshot().unwrap();
    drop(old);
    drop(new);
    for dir in [a.path(), b.path()] {
        assert!(Engine::open(dir).unwrap().export_snapshot().unwrap() == bytes);
    }
    println!(
        "{}",
        json!({"matched_steps":64,"final_canonical_sha256":format!("{:x}",Sha256::digest(&bytes))})
    );
}
