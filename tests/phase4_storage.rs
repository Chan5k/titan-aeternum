//! Point-engine integration checks. All output paths live under tempfile.
use std::fs::{self, OpenOptions};
use std::io::{self, ErrorKind, Write};
use std::process::Command;
use std::sync::{Arc, Barrier};
use std::thread;
use tempfile::tempdir;
use titan::phase4_storage::{
    RecordStore, MAX_HISTORY_VERSIONS, MAX_KEY_BYTES, MAX_TOUCHED_KEYS, MAX_VALUE_BYTES,
};
use titan::storage::Store;

fn put(db: &RecordStore, key: &[u8], value: &[u8]) -> io::Result<u64> {
    let mut tx = db.begin()?;
    tx.put(key, value)?;
    tx.commit()
}

#[test]
fn raw_store_does_not_get_silently_adopted() -> io::Result<()> {
    let d = tempdir()?;
    let mut raw = Store::open(d.path())?;
    raw.apply(&[(b"other-format".to_vec(), Some(b"preserve".to_vec()))])?;
    drop(raw);
    assert_eq!(
        RecordStore::open(d.path()).err().unwrap().kind(),
        ErrorKind::InvalidData
    );
    let raw = Store::open(d.path())?;
    assert_eq!(raw.stats().sequence, 1);
    assert_eq!(raw.get(b"other-format"), Some(b"preserve".to_vec()));
    Ok(())
}

#[test]
fn save_first_predecessor_per_active_interval_even_across_checkpoint() -> io::Result<()> {
    let d = tempdir()?;
    let db = RecordStore::open(d.path())?;
    let mut before = db.begin()?;
    let mut same = db.begin()?;
    put(&db, b"k", b"A")?;
    put(&db, b"k", b"B")?;
    let mut middle = db.begin()?;
    put(&db, b"k", b"C")?;
    put(&db, b"k", b"D")?;
    db.checkpoint()?;
    assert_eq!(db.retained_versions()?, 2);
    assert_eq!(before.get(b"k")?, None);
    assert_eq!(middle.get(b"k")?, Some(b"B".to_vec()));
    drop(before);
    assert_eq!(db.retained_versions()?, 2); // same epoch still pinned
    same.put(b"w", b"must not commit")?;
    assert_eq!(same.get(b"k")?, None);
    assert_eq!(same.commit().unwrap_err().kind(), ErrorKind::WouldBlock);
    assert_eq!(db.retained_versions()?, 1);
    let at = middle.snapshot();
    assert_eq!(middle.commit()?, at);
    assert_eq!(db.retained_versions()?, 0);
    drop(db);
    let db = RecordStore::open(d.path())?;
    let mut r = db.begin()?;
    assert_eq!(r.get(b"w")?, None);
    assert_eq!(r.get(b"k")?, Some(b"D".to_vec()));
    Ok(())
}

#[test]
fn aba_and_blind_delete_conflict_before_unpinning_last_reader() -> io::Result<()> {
    let d = tempdir()?;
    let db = RecordStore::open(d.path())?;
    let mut tx = db.begin()?;
    assert_eq!(tx.get(b"A")?, None);
    tx.put(b"B", b"blocked")?;
    put(&db, b"A", b"")?;
    let mut del = db.begin()?;
    del.delete(b"A")?;
    del.commit()?;
    let wal = db.stats()?.wal_bytes;
    assert_eq!(tx.commit().unwrap_err().kind(), ErrorKind::WouldBlock);
    assert_eq!(db.stats()?.wal_bytes, wal);
    let mut blind = db.begin()?;
    put(&db, b"A", b"visible")?;
    blind.delete(b"A")?;
    assert_eq!(blind.commit().unwrap_err().kind(), ErrorKind::WouldBlock);
    drop(db);
    let mut reopened = RecordStore::open(d.path())?.begin()?;
    assert_eq!(reopened.get(b"A")?, Some(b"visible".to_vec()));
    assert_eq!(reopened.get(b"B")?, None);
    Ok(())
}

#[test]
fn concurrent_disjoint_writes_commit_but_write_skew_aborts() -> io::Result<()> {
    let d = tempdir()?;
    let db = RecordStore::open(d.path())?;
    for skew in [false, true] {
        let barrier = Arc::new(Barrier::new(2));
        let workers: Vec<_> = (0..2u8)
            .map(|id| {
                let b = barrier.clone();
                let db = db.clone();
                thread::spawn(move || -> io::Result<u64> {
                    let mut tx = db.begin()?;
                    if skew {
                        assert_eq!(tx.get(&[1 - id])?, Some(vec![1]));
                    }
                    tx.put(&[id], &[u8::from(!skew)])?;
                    b.wait();
                    tx.commit()
                })
            })
            .collect();
        let outcomes: Vec<_> = workers.into_iter().map(|w| w.join().unwrap()).collect();
        assert_eq!(
            outcomes.iter().filter(|r| r.is_ok()).count(),
            if skew { 1 } else { 2 }
        );
        for e in outcomes.into_iter().filter_map(Result::err) {
            assert_eq!(e.kind(), ErrorKind::WouldBlock);
        }
    }
    drop(db);
    let mut r = RecordStore::open(d.path())?.begin()?;
    assert_eq!(r.get(&[0])?.unwrap()[0] + r.get(&[1])?.unwrap()[0], 1);
    Ok(())
}

#[test]
fn maximum_key_and_spanning_value_survive_recovery() -> io::Result<()> {
    let d = tempdir()?;
    let db = RecordStore::open(d.path())?;
    let mut tx = db.begin()?;
    let key = vec![0xFF; MAX_KEY_BYTES];
    let value: Vec<_> = (0..MAX_VALUE_BYTES).map(|i| (i % 251) as u8).collect();
    tx.put(&key, &value)?;
    tx.put(b"", b"")?;
    assert_eq!(
        tx.put(&key, &vec![0; MAX_VALUE_BYTES + 1])
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        tx.delete(&vec![0; MAX_KEY_BYTES + 1]).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(tx.get(&key)?, Some(value.clone()));
    tx.commit()?;
    db.checkpoint()?;
    drop(db);
    let mut r = RecordStore::open(d.path())?.begin()?;
    assert_eq!(r.get(&key)?, Some(value));
    assert_eq!(r.get(b"")?, Some(Vec::new()));
    Ok(())
}

#[test]
fn history_pressure_rejects_all_writes_before_wal_and_preserves_reader() -> io::Result<()> {
    let d = tempdir()?;
    let db = RecordStore::open(d.path())?;
    let mut old = db.begin()?;
    for start in (0..MAX_HISTORY_VERSIONS).step_by(MAX_TOUCHED_KEYS) {
        let mut tx = db.begin()?;
        for i in start..(start + MAX_TOUCHED_KEYS).min(MAX_HISTORY_VERSIONS) {
            tx.put(&i.to_be_bytes(), b"x")?;
        }
        tx.commit()?;
    }
    assert_eq!(db.retained_versions()?, MAX_HISTORY_VERSIONS);
    let n = db.stats()?.wal_bytes;
    let mut tx = db.begin()?;
    tx.put(&0usize.to_be_bytes(), b"no")?; // old reader already has this predecessor
    tx.put(b"new", b"no")?; // this key has no predecessor and exceeds the cap
    assert_eq!(tx.commit().unwrap_err().kind(), ErrorKind::WouldBlock);
    assert_eq!(db.stats()?.wal_bytes, n);
    assert_eq!(old.get(&0usize.to_be_bytes())?, None);
    drop(old);
    assert_eq!(db.retained_versions()?, 0);
    assert_eq!(db.begin()?.get(&0usize.to_be_bytes())?, Some(b"x".to_vec()));
    put(&db, b"new", b"retry")?;
    Ok(())
}

#[test]
fn acknowledged_batch_survives_exit_without_destructors() -> io::Result<()> {
    const CHILD: &str = "TITAN_PHASE4_RECORDS_TEST_CHILD";
    if let Some(path) = std::env::var_os(CHILD) {
        let db = RecordStore::open(path)?;
        put(&db, b"A", b"baseline")?;
        db.checkpoint()?;
        let _reader = db.begin()?;
        let mut write = db.begin()?;
        write.put(b"A", b"new")?;
        write.put(b"B", b"pair")?;
        write.commit()?;
        let mut abandoned = db.begin()?;
        abandoned.delete(b"B")?;
        // Do not run Drop for transactions, Store or files.
        std::process::exit(73);
    }
    let d = tempdir()?;
    let status = Command::new(std::env::current_exe()?)
        .args([
            "--exact",
            "acknowledged_batch_survives_exit_without_destructors",
        ])
        .env(CHILD, d.path())
        .status()?;
    assert_eq!(status.code(), Some(73));
    let wal = d.path().join("titan.wal");
    let ack = fs::metadata(&wal)?.len();
    OpenOptions::new()
        .append(true)
        .open(&wal)?
        .write_all(b"TWL")?;
    let db = RecordStore::open(d.path())?;
    assert_eq!(db.stats()?.torn_bytes, 3);
    assert_eq!(fs::metadata(&wal)?.len(), ack);
    assert_eq!(db.begin()?.get(b"A")?, Some(b"new".to_vec()));
    assert_eq!(db.begin()?.get(b"B")?, Some(b"pair".to_vec()));
    drop(db);
    // Loss of an acknowledged frame is not an ignorable torn suffix.
    OpenOptions::new().write(true).open(&wal)?.set_len(0)?;
    assert_eq!(
        RecordStore::open(d.path()).err().unwrap().kind(),
        ErrorKind::InvalidData
    );
    Ok(())
}

#[test]
fn physical_wal_growth_for_one_row_does_not_scale_with_database_size() -> io::Result<()> {
    let mut results = Vec::new();
    for n in [10_000u64, 100_000] {
        let d = tempdir()?;
        let db = RecordStore::open(d.path())?;
        for start in (0..n).step_by(4096) {
            let mut tx = db.begin()?;
            for i in start..(start + 4096).min(n) {
                tx.put(&i.to_be_bytes(), &i.to_le_bytes())?;
            }
            tx.commit()?;
        }
        db.checkpoint()?;
        let wal = d.path().join("titan.wal");
        let before = fs::metadata(&wal)?.len();
        let k = 17u64.to_be_bytes();
        let mut tx = db.begin()?;
        assert_eq!(tx.get(&k)?, Some(17u64.to_le_bytes().to_vec()));
        tx.put(&k, &18u64.to_le_bytes())?;
        let ack = tx.commit()?;
        let delta = fs::metadata(&wal)?.len() - before;
        assert_eq!(db.stats()?.dirty_records, 1);
        assert!(
            delta > 16 && delta < 256,
            "one record must be one small WAL batch: {delta}"
        );
        println!("physical WAL growth only: rows={n} key_bytes=8 value_bytes=8 wal_delta={delta}");
        results.push(delta);
        drop(db);
        let reopened = RecordStore::open(d.path())?;
        assert_eq!(reopened.stats()?.sequence, ack);
        assert_eq!(reopened.stats()?.keys as u64, n + 1);
        assert_eq!(
            reopened.begin()?.get(&k)?,
            Some(18u64.to_le_bytes().to_vec())
        );
    }
    assert_eq!(results[0], results[1]);
    Ok(())
}

#[test]
fn rejected_budget_overflow_does_not_replace_unrelated_staged_changes() -> io::Result<()> {
    use titan::phase4_storage::MAX_WRITE_BYTES;
    let d = tempdir()?;
    let db = RecordStore::open(d.path())?;
    let before = db.stats()?.sequence;
    let mut tx = db.begin()?;
    let chunk = vec![3; MAX_VALUE_BYTES];
    let count = MAX_WRITE_BYTES / MAX_VALUE_BYTES;
    for i in 0..count {
        tx.put(&i.to_be_bytes(), &chunk)?;
    }
    assert_eq!(
        tx.put(b"extra", b"x").unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(tx.get(b"extra")?, None);
    assert_eq!(tx.get(&0usize.to_be_bytes())?, Some(chunk));
    tx.delete(&0usize.to_be_bytes())?;
    tx.put(b"extra", b"x")?;
    assert_eq!(tx.get(b"extra")?, Some(b"x".to_vec()));
    assert_eq!(db.begin()?.get(b"extra")?, None);
    drop(tx);
    let mut tx = db.begin()?;
    for i in 0..MAX_TOUCHED_KEYS {
        assert_eq!(tx.get(&i.to_be_bytes())?, None);
    }
    assert_eq!(
        tx.delete(b"extra").unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    tx.put(&42usize.to_be_bytes(), b"allowed")?;
    drop(tx);
    assert_eq!(db.stats()?.sequence, before);
    Ok(())
}
