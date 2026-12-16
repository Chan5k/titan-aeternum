//! All writes use isolated temp directories. No SQL, Raft, or browser mocks.
use rand::{rngs::StdRng, Rng, SeedableRng};
use std::collections::BTreeMap;
use std::fs;
use std::io::{self, ErrorKind};
use std::sync::{Arc, Barrier};
use std::thread;
use tempfile::tempdir;
use titan::phase4_storage::RecordStore;
use titan::phase5_temporal::{
    TemporalEntry, TemporalStore, MAX_CORRECTIONS_PER_KEY, MAX_KEY_BYTES, MAX_VALUE_BYTES,
};

#[test]
fn retroactive_corrections_preserve_residual_intervals_and_old_beliefs() -> io::Result<()> {
    let dir = tempdir()?;
    let db = TemporalStore::open(dir.path())?;
    assert_eq!(db.watermark()?, 0);
    assert_eq!(db.reconstruct(0, None)?.rows, vec![]);
    assert_eq!(db.query(b"k", 0, Some(0))?, None);
    assert_eq!(db.correct(b"k", -10, 10, b"old")?, 1);
    assert_eq!(db.correct(b"k2", 0, 5, b"other")?, 2);
    assert_eq!(db.correct(b"k", 0, 5, b"new")?, 3);
    assert_eq!(db.correct(b"k", 2, 4, b"")?, 4);
    let at = |valid, revision| {
        db.query(b"k", valid, revision)
            .map(|row| row.map(|r| r.revision))
    };
    assert_eq!(at(-11, None)?, None);
    assert_eq!(at(-10, None)?, Some(1));
    assert_eq!(at(-1, None)?, Some(1));
    assert_eq!(at(0, Some(2))?, Some(1));
    assert_eq!(at(0, Some(3))?, Some(3));
    assert_eq!(at(2, Some(0))?, None);
    assert_eq!(at(2, Some(3))?, Some(3));
    assert_eq!(at(2, None)?, Some(4));
    assert!(db.query(b"k", 2, None)?.unwrap().value.is_empty());
    assert_eq!(at(4, None)?, Some(3));
    assert_eq!(at(5, None)?, Some(1));
    assert_eq!(at(10, None)?, None);
    assert_eq!(
        db.history(b"k")?
            .iter()
            .map(|r| r.revision)
            .collect::<Vec<_>>(),
        vec![1, 3, 4]
    );
    assert_eq!(db.history(b"absent")?, vec![]);
    assert_eq!(db.query(b"absent", 1, None)?, None);
    let view = db.reconstruct(2, Some(2))?;
    assert_eq!((view.watermark, view.as_of, view.valid_at), (4, 2, 2));
    assert_eq!(view.rows.len(), 2);
    assert_eq!(
        view.rows[0],
        (b"k".to_vec(), db.query(b"k", 2, Some(2))?.unwrap())
    );
    assert_eq!(
        view.rows[1],
        (b"k2".to_vec(), db.query(b"k2", 2, Some(2))?.unwrap())
    );
    Ok(())
}

#[test]
fn invalid_operations_leave_no_durable_trace_and_do_not_advance_the_head() -> io::Result<()> {
    let dir = tempdir()?;
    let db = TemporalStore::open(dir.path())?;
    let key = vec![255; MAX_KEY_BYTES];
    let payload: Vec<u8> = (0..MAX_VALUE_BYTES).map(|i| (i % 251) as u8).collect();
    db.correct_if_current(&key, i64::MIN, i64::MAX, &payload, 0)?;
    let len = || fs::metadata(dir.path().join("titan.wal")).unwrap().len();
    let before = len();
    for result in [
        db.correct(&[], 0, 1, b"x"),
        db.correct(&vec![0; MAX_KEY_BYTES + 1], 0, 1, b"x"),
        db.correct(&key, 0, 1, &vec![0; MAX_VALUE_BYTES + 1]),
        db.correct(&key, 0, 0, b"x"),
        db.correct(&key, 9, -1, b"x"),
    ] {
        assert_eq!(result.unwrap_err().kind(), ErrorKind::InvalidInput);
    }
    for future in [2, u64::MAX] {
        assert_eq!(
            db.query(b"absent", 0, Some(future)).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
        assert_eq!(
            db.reconstruct(0, Some(future)).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
    }
    for wrong_head in [0, 2] {
        assert_eq!(
            db.correct_if_current(b"another", 0, 1, b"x", wrong_head)
                .unwrap_err()
                .kind(),
            ErrorKind::WouldBlock
        );
    }
    assert_eq!(len(), before);
    db.checkpoint()?;
    drop(db);
    let reopened = TemporalStore::open(dir.path())?;
    assert_eq!(reopened.watermark()?, 1);
    assert_eq!(
        reopened.query(&key, i64::MIN, None)?.unwrap().value,
        payload
    );
    assert_eq!(reopened.query(&key, i64::MAX, None)?, None);
    assert_eq!(reopened.query(b"another", 0, None)?, None);
    assert_eq!(reopened.correct_if_current(&key, 0, 1, b"next", 1)?, 2);
    assert_eq!(reopened.query(&key, 0, Some(1))?.unwrap().value, payload);
    assert_eq!(reopened.query(&key, 0, None)?.unwrap().value, b"next");
    Ok(())
}

#[test]
fn foreign_point_data_and_out_of_band_writes_fail_closed() -> io::Result<()> {
    for already_temporal in [false, true] {
        let dir = tempdir()?;
        if already_temporal {
            TemporalStore::open(dir.path())?.correct(b"k", 0, 1, b"value")?;
        }
        let raw = RecordStore::open(dir.path())?;
        let mut tx = raw.begin()?;
        tx.put(b"foreign", b"preserve")?;
        let seq = tx.commit()?;
        drop(raw);
        assert_eq!(
            TemporalStore::open(dir.path()).err().unwrap().kind(),
            ErrorKind::InvalidData
        );
        let raw = RecordStore::open(dir.path())?;
        assert_eq!(raw.stats()?.sequence, seq);
        assert_eq!(raw.begin()?.get(b"foreign")?, Some(b"preserve".to_vec()));
    }
    Ok(())
}

#[test]
fn committed_history_survives_checkpoint_and_unacknowledged_torn_suffix() -> io::Result<()> {
    let dir = tempdir()?;
    let wal = dir.path().join("titan.wal");
    let fence = dir.path().join("titan.meta");
    let db = TemporalStore::open(dir.path())?;
    db.correct(b"k", 0, 10, b"first")?;
    db.checkpoint()?;
    let old_fence = fs::read(&fence)?;
    db.correct(b"k", 0, 5, b"second")?;
    drop(db);
    let new_fence = fs::read(&fence)?;
    let frame = fs::read(&wal)?;
    assert!(frame.len() > 48);
    println!(
        "correction frame={} bytes: {} torn prefixes + complete + acknowledged loss",
        frame.len(),
        frame.len()
    );
    // Construct crash images with the previous fence. Exercise every prefix
    // of the new WAL frame, including a complete sync before fence advancement.
    for cut in 0..=frame.len() {
        fs::write(&fence, &old_fence)?;
        fs::write(&wal, &frame[..cut])?;
        let recovered = TemporalStore::open(dir.path())?;
        let expected = if cut == frame.len() { 2 } else { 1 };
        assert_eq!(recovered.watermark()?, expected, "cut {cut}");
        assert_eq!(recovered.history(b"k")?.len() as u64, expected, "cut {cut}");
        assert_eq!(
            recovered.query(b"k", 0, None)?.unwrap().revision,
            expected,
            "cut {cut}"
        );
        assert_eq!(
            recovered.reconstruct(0, None)?.rows[0].1.revision,
            expected,
            "cut {cut}"
        );
        assert_eq!(recovered.query(b"k", 5, None)?.unwrap().revision, 1);
    }
    // A missing byte from an acknowledged event must instead be an error.
    fs::write(&fence, &new_fence)?;
    fs::write(&wal, &frame[..frame.len() - 1])?;
    assert_eq!(
        TemporalStore::open(dir.path()).err().unwrap().kind(),
        ErrorKind::InvalidData
    );
    Ok(())
}

#[test]
fn compare_and_append_race_allows_exactly_one_writer_per_watermark() -> io::Result<()> {
    let dir = tempdir()?;
    let db = TemporalStore::open(dir.path())?;
    let barrier = Arc::new(Barrier::new(6));
    let handles: Vec<_> = (0..6u8)
        .map(|id| {
            let db = db.clone();
            let barrier = barrier.clone();
            thread::spawn(move || {
                barrier.wait();
                (id, db.correct_if_current(&[id], -1, 1, &[id], 0))
            })
        })
        .collect();
    let mut winners = Vec::new();
    for h in handles {
        let (id, result) = h.join().unwrap();
        match result {
            Ok(1) => winners.push(id),
            Ok(other) => panic!("unexpected revision: {other}"),
            Err(e) => assert_eq!(e.kind(), ErrorKind::WouldBlock),
        }
    }
    assert_eq!(winners.len(), 1);
    drop(db);
    let db = TemporalStore::open(dir.path())?;
    assert_eq!(db.watermark()?, 1);
    let rows = db.reconstruct(0, None)?.rows;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, winners);
    assert_eq!(rows[0].1.value, winners);
    Ok(())
}

#[test]
fn concurrent_blind_writes_reads_and_checkpoints_keep_an_exact_prefix() -> io::Result<()> {
    let dir = tempdir()?;
    let db = TemporalStore::open(dir.path())?;
    let mut expected = Vec::new();
    for turn in 0..16u8 {
        // Fresh workers per round: failing an assertion or I/O error cannot
        // strand the next round at a barrier. Constrain retries as well.
        let barrier = Arc::new(Barrier::new(5));
        let handles: Vec<_> = (0..4u8)
            .map(|id| {
                let db = db.clone();
                let barrier = barrier.clone();
                thread::spawn(move || -> io::Result<(u64, Vec<u8>)> {
                    barrier.wait();
                    let value = vec![id, turn];
                    for _ in 0..8 {
                        match db.correct(b"hot", -5, 5, &value) {
                            Ok(revision) => return Ok((revision, value)),
                            Err(e) if e.kind() == ErrorKind::WouldBlock => thread::yield_now(),
                            Err(e) => return Err(e),
                        }
                    }
                    Err(io::Error::other("bounded retry budget exhausted"))
                })
            })
            .collect();
        barrier.wait();
        let view = db.lookup(b"hot", 0, None)?;
        assert_eq!(view.as_of, view.watermark);
        assert_eq!(view.entry.map_or(0, |r| r.revision), view.watermark);
        if turn % 4 == 0 {
            db.checkpoint()?;
        }
        let state = db.reconstruct(0, None)?;
        assert_eq!(
            state.rows.first().map_or(0, |row| row.1.revision),
            state.watermark
        );
        for handle in handles {
            expected.push(handle.join().unwrap()?);
        }
        assert_eq!(db.watermark()?, u64::from(turn + 1) * 4);
    }
    expected.sort();
    drop(db);
    let db = TemporalStore::open(dir.path())?;
    let history = db.history(b"hot")?;
    assert_eq!(history.len(), 64);
    for (i, (revision, value)) in expected.into_iter().enumerate() {
        assert_eq!(revision, i as u64 + 1);
        assert_eq!(history[i].value, value);
        assert_eq!(db.query(b"hot", 0, Some(revision))?.unwrap().value, value);
    }
    Ok(())
}

#[test]
fn key_saturation_rejects_without_discarding_history() -> io::Result<()> {
    let dir = tempdir()?;
    let db = TemporalStore::open(dir.path())?;
    for n in 0..MAX_CORRECTIONS_PER_KEY {
        assert_eq!(db.correct(b"hot", 0, 1, &n.to_le_bytes())?, n as u64 + 1);
    }
    assert_eq!(
        db.correct(b"hot", 0, 1, b"overflow").unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(db.watermark()?, MAX_CORRECTIONS_PER_KEY as u64);
    assert_eq!(
        db.correct(b"other", 0, 1, b"allowed")?,
        MAX_CORRECTIONS_PER_KEY as u64 + 1
    );
    db.checkpoint()?;
    drop(db);
    let db = TemporalStore::open(dir.path())?;
    assert_eq!(db.history(b"hot")?.len(), MAX_CORRECTIONS_PER_KEY);
    assert_eq!(
        db.query(b"hot", 0, Some(1))?.unwrap().value,
        0usize.to_le_bytes()
    );
    assert_eq!(
        db.query(b"hot", 0, None)?.unwrap().value,
        (MAX_CORRECTIONS_PER_KEY - 1).to_le_bytes()
    );
    assert_eq!(db.reconstruct(0, None)?.rows.len(), 2);
    Ok(())
}

#[test]
fn randomized_index_and_projection_agree_with_dense_business_calendar() -> io::Result<()> {
    // Independent dense model: apply assignments to each discrete business
    // day at write time. It does not evaluate intervals at query time.
    const SEED: u64 = 0xA37E_0005;
    let mut rng = StdRng::seed_from_u64(SEED);
    let dir = tempdir()?;
    let mut db = TemporalStore::open(dir.path())?;
    type Calendar = BTreeMap<(u8, i64), TemporalEntry>;
    let mut snapshots = vec![Calendar::new()];
    let mut probes = 0;
    for revision in 1..=320u64 {
        let key = rng.gen_range(0..10u8);
        let from = rng.gen_range(-16..16i64);
        let to = rng.gen_range((from + 1)..=16i64);
        let value: Vec<u8> = (0..rng.gen_range(0..35)).map(|_| rng.gen()).collect();
        let got = db.correct(&[key], from, to, &value)?;
        assert_eq!(got, revision);
        let mut calendar = snapshots.last().unwrap().clone();
        for day in from..to {
            calendar.insert(
                (key, day),
                TemporalEntry {
                    revision,
                    valid_from: from,
                    valid_to: to,
                    value: value.clone(),
                },
            );
        }
        snapshots.push(calendar);
        if revision % 40 == 0 {
            if revision % 80 == 0 {
                db.checkpoint()?;
            }
            drop(db);
            db = TemporalStore::open(dir.path())?;
        }
        for i in 0..16 {
            let as_of = if i == 0 {
                revision
            } else {
                rng.gen_range(0..=revision)
            };
            let day = rng.gen_range(-17..=17i64);
            let key = rng.gen_range(0..=10u8);
            let expected = &snapshots[as_of as usize];
            let got = db.lookup(&[key], day, Some(as_of))?;
            assert_eq!(got.watermark, revision);
            assert_eq!(got.as_of, as_of);
            assert_eq!(
                got.entry.as_ref(),
                expected.get(&(key, day)),
                "seed={SEED} key={key} day={day} rev={as_of}"
            );
            probes += 1;
            if i == 0 || i == 1 {
                let rows: Vec<_> = (0..10u8)
                    .filter_map(|k| expected.get(&(k, day)).map(|v| (vec![k], v.clone())))
                    .collect();
                assert_eq!(
                    db.reconstruct(day, Some(as_of))?.rows,
                    rows,
                    "seed={SEED} day={day} rev={as_of}"
                );
            }
        }
    }
    println!("seed={SEED} commits=320 dense-calendar probes={probes} projections=640 reopens=8 checkpoints=4");
    Ok(())
}
