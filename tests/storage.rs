//! End-to-end byte-store tests, using only the public API and real disk files.
use rand::{rngs::StdRng, seq::SliceRandom, Rng, SeedableRng};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::process::Command;
use std::sync::Arc;
use tempfile::tempdir;
use titan::storage::{BatchOp, Store};

fn put(key: &[u8], value: &[u8]) -> BatchOp {
    (key.to_vec(), Some(value.to_vec()))
}

#[test]
fn binary_keys_empty_values_range_and_replay() -> io::Result<()> {
    let dir = tempdir()?;
    let mut store = Store::open(dir.path())?;
    assert!(Store::open(dir.path()).is_err(), "second writer admitted");
    store.apply(&[
        put(b"", b""),
        put(b"x", b"v1"),
        put(b"x", b"v2"),
        put(b"y", b"deleted"),
        (b"y".to_vec(), None),
        put(&[255], b"one"),
        put(&[255, 255], b"two"),
        put(&[255, 255, 0], b"three"),
        put(&[254, 255], b"four"),
    ])?;
    assert_eq!(store.get(b""), Some(vec![]));
    assert_eq!(store.get(b"x"), Some(b"v2".to_vec()));
    assert_eq!(store.get(b"y"), None);
    assert_eq!(store.prefix(&[255])?.len(), 3);
    assert_eq!(store.prefix(&[255, 255])?.len(), 2);
    assert_eq!(store.prefix(&[254, 255])?.len(), 1);
    assert_eq!(store.range(b"x", &[255])?.len(), 2);
    assert!(store.range(b"b", b"a")?.is_empty());
    let expected = store.prefix(b"")?;
    assert!(store
        .apply(&[put(b"not-visible", b"1"), put(&vec![0; 4051], b"bad")])
        .is_err());
    assert_eq!(store.stats().sequence, 1);
    drop(store);
    let mut store = Store::open(dir.path())?;
    assert_eq!(store.prefix(b"")?, expected);
    assert_eq!(store.stats().recovered_batches, 1);
    assert!(!store.checkpoint_if_needed(u64::MAX)?);
    assert!(store.checkpoint_if_needed(1)?);
    assert_eq!(store.stats().dirty_records, 0);
    assert_eq!(store.stats().wal_bytes, 0);
    assert_eq!(store.prefix(b"")?, expected);
    drop(store);
    assert_eq!(Store::open(dir.path())?.prefix(b"")?, expected);
    Ok(())
}

#[test]
fn check_100k_splits_merges_reclamation_and_order() -> io::Result<()> {
    let dir = tempdir()?;
    let mut store = Store::open_with_cache(dir.path(), 3)?;
    let mut order: Vec<u32> = (0..100_000).collect();
    let mut rng = StdRng::seed_from_u64(42);
    order.shuffle(&mut rng);
    let batch: Vec<_> = order
        .iter()
        .map(|n| put(&n.to_be_bytes(), &n.to_le_bytes()))
        .collect();
    store.apply(&batch)?;
    drop(batch);
    assert_eq!(store.stats().keys, 100_000);
    assert!(store.stats().splits > 1000);
    let layout = store.index_layout(usize::MAX);
    assert!(layout.iter().any(|node| node.level >= 3 && node.leaf));
    for node in &layout {
        assert!(node.used <= node.capacity);
        if node.id != 0 {
            assert!(node.used >= node.capacity / 2);
        }
        for &idx in &node.children {
            assert_eq!(layout[idx].level, node.level + 1);
        }
    }
    store.checkpoint()?;
    let size = fs::metadata(dir.path().join("titan.pages"))?.len();
    assert_eq!(size % 4096, 0);
    assert_eq!(size / 4096, store.stats().pages);
    let rows = store.range(&30000u32.to_be_bytes(), &30201u32.to_be_bytes())?;
    assert_eq!(rows.len(), 201);
    for (i, (k, v)) in rows.iter().enumerate() {
        let n = 30_000 + i as u32;
        assert_eq!(k, &n.to_be_bytes());
        assert_eq!(v, &n.to_le_bytes());
    }
    order.shuffle(&mut rng);
    let deletions: Vec<_> = order[1..]
        .iter()
        .map(|n| (n.to_be_bytes().to_vec(), None))
        .collect();
    store.apply(&deletions)?;
    assert!(store.stats().merges > 1000);
    assert_eq!(store.index_layout(usize::MAX).len(), 1);
    assert_eq!(
        store.get(&order[0].to_be_bytes()),
        Some(order[0].to_le_bytes().to_vec())
    );
    store.checkpoint()?;
    assert_eq!(store.stats().pages, 2);
    assert!(fs::metadata(dir.path().join("titan.pages"))?.len() < size);
    drop(store);
    let store = Store::open(dir.path())?;
    assert_eq!(store.stats().keys, 1);
    assert_eq!(
        store.get(&order[0].to_be_bytes()),
        Some(order[0].to_le_bytes().to_vec())
    );
    Ok(())
}

#[test]
fn random_batches_against_independent_ordered_model() -> io::Result<()> {
    let dir = tempdir()?;
    let mut rng = StdRng::seed_from_u64(0x71_7a_11);
    let mut oracle = BTreeMap::<Vec<u8>, Vec<u8>>::new();
    let mut store = Store::open_with_cache(dir.path(), 5)?;
    for round in 0..120 {
        let mut batch = Vec::new();
        for _ in 0..100 {
            let k = rng.gen_range(0..3000u32).to_be_bytes().to_vec();
            let value = if rng.gen_bool(0.65) {
                let v: Vec<_> = (0..rng.gen_range(0..128))
                    .map(|_| rng.gen::<u8>())
                    .collect();
                oracle.insert(k.clone(), v.clone());
                Some(v)
            } else {
                oracle.remove(&k);
                None
            };
            batch.push((k, value));
        }
        store.apply(&batch)?;
        if round % 13 == 0 {
            store.checkpoint()?;
        }
        if round % 7 == 0 {
            drop(store);
            store = Store::open_with_cache(dir.path(), 5)?;
        }
        let start = rng.gen_range(0..3000u32).to_be_bytes().to_vec();
        let end = rng.gen_range(3000..4000u32).to_be_bytes().to_vec();
        assert_eq!(
            store.range(&start, &end)?,
            oracle
                .range(start..end)
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect::<Vec<_>>()
        );
        assert_eq!(store.stats().keys, oracle.len());
        assert!(store.stats().cache_pages <= 5);
    }
    assert_eq!(store.prefix(b"")?, oracle.into_iter().collect::<Vec<_>>());
    Ok(())
}

#[test]
fn multi_page_values_maximum_key_and_concurrent_clock_eviction() -> io::Result<()> {
    let dir = tempdir()?;
    assert!(Store::open_with_cache(dir.path(), 0).is_err());
    let huge: Vec<_> = (0..3_400_000).map(|n| (n % 251) as u8).collect();
    let key = vec![b'k'; 4050];
    let mut store = Store::open_with_cache(dir.path(), 2)?;
    store.apply(&[
        put(&key, &huge),
        put(b"db", &huge),
        put(b"raft", &huge),
        put(b"a", b""),
    ])?;
    store.checkpoint()?;
    drop(store);
    let store = Arc::new(Store::open_with_cache(dir.path(), 2)?);
    let pages = store.page_layout(12)?;
    assert_eq!(pages.len(), 12);
    assert!(pages
        .iter()
        .all(|p| p.used + p.free == 4096 && p.slots > 0 && p.fragmented == 0));
    std::thread::scope(|scope| {
        for k in [&key[..], &b"db"[..], &b"raft"[..]] {
            let store = Arc::clone(&store);
            let huge = &huge;
            scope.spawn(move || assert_eq!(store.try_get(k).unwrap().as_ref(), Some(huge)));
        }
    });
    assert!(store.stats().cache_misses > 2000);
    assert_eq!(store.stats().cache_pages, 2);
    assert_eq!(store.get(b"a"), Some(vec![]));
    Ok(())
}

#[test]
fn torn_unacknowledged_tail_is_not_a_partial_transaction() -> io::Result<()> {
    let dir = tempdir()?;
    let wal = dir.path().join("titan.wal");
    let fence = dir.path().join("titan.meta");
    let mut store = Store::open(dir.path())?;
    store.apply(&[put(b"first", b"committed")])?;
    drop(store);
    let valid_len = fs::metadata(&wal)?.len() as usize;
    let original_meta = fs::read(&fence)?;
    let mut store = Store::open(dir.path())?;
    store.apply(&[
        put(b"first", b"never partial"),
        put(b"second", b"never partial"),
    ])?;
    drop(store);
    let complete = fs::read(&wal)?;
    for cut in valid_len + 1..complete.len() {
        // Simulate power loss at every byte of the second, not-yet-acked frame.
        fs::write(&fence, &original_meta)?;
        fs::write(&wal, &complete[..cut])?;
        let store = Store::open(dir.path())?;
        assert_eq!(store.stats().torn_bytes, (cut - valid_len) as u64);
        assert_eq!(store.get(b"first"), Some(b"committed".to_vec()));
        assert_eq!(store.get(b"second"), None);
        assert_eq!(fs::metadata(&wal)?.len(), valid_len as u64);
    }
    fs::write(&wal, &complete)?;
    let store = Store::open(dir.path())?;
    assert_eq!(store.stats().sequence, 2);
    assert_eq!(store.get(b"first"), store.get(b"second"));
    assert_eq!(store.get(b"second"), Some(b"never partial".to_vec()));
    Ok(())
}

#[test]
fn committed_wal_loss_corrupt_header_payload_footer_or_snapshot_must_fail() -> io::Result<()> {
    let dir = tempdir()?;
    let wal = dir.path().join("titan.wal");
    let pages = dir.path().join("titan.pages");
    let mut store = Store::open(dir.path())?;
    store.apply(&[put(b"committed", &vec![7; 12000])])?;
    let first = store.stats().wal_bytes;
    store.apply(&[put(b"committed2", b"ok")])?;
    drop(store);
    let original = fs::read(&wal)?;
    for i in [0, 5, 16, 29, 34, 4000, original.len() - 1] {
        let mut bytes = original.clone();
        bytes[i] ^= 0x80;
        fs::write(&wal, &bytes)?;
        assert!(Store::open(dir.path()).is_err());
        assert_eq!(fs::read(&wal)?, bytes, "must not repair proven corruption");
    }
    for i in [0, first as usize, original.len() - 4] {
        fs::write(&wal, &original[..i])?;
        assert!(
            Store::open(dir.path()).is_err(),
            "lost acknowledged WAL data at {i}"
        );
    }
    fs::write(&wal, &original)?;
    let mut store = Store::open(dir.path())?;
    store.checkpoint()?;
    drop(store);
    let saved = fs::read(&pages)?;
    for i in [0, 4, 33, 4096 + 17, 8192 + 512, saved.len() - 1] {
        let mut bytes = saved.clone();
        bytes[i] ^= 1;
        fs::write(&pages, &bytes)?;
        assert!(Store::open(dir.path()).is_err());
    }
    fs::write(&pages, &saved[..saved.len() - 1])?;
    assert!(Store::open(dir.path()).is_err());
    fs::remove_file(&pages)?;
    assert!(Store::open(dir.path()).is_err());
    Ok(())
}

#[test]
fn interrupted_checkpoint_on_both_sides_of_publication() -> io::Result<()> {
    let dir = tempdir()?;
    let wal = dir.path().join("titan.wal");
    let stage = dir.path().join("titan.pages.next");
    let mut store = Store::open(dir.path())?;
    store.apply(&[put(b"db", b"first")])?;
    store.checkpoint()?;
    store.apply(&[put(b"db", b"second"), put(b"raft", b"2")])?;
    drop(store);
    File::create(&stage)?.write_all(b"an incomplete staged checkpoint")?;
    let mut store = Store::open(dir.path())?;
    assert!(!stage.exists());
    assert_eq!(store.stats().recovered_batches, 1);
    assert_eq!(store.get(b"db"), Some(b"second".to_vec()));
    let old_log = fs::read(&wal)?;
    store.checkpoint()?;
    drop(store);
    // New checkpoint has been synced and renamed, but WAL not truncated yet.
    OpenOptions::new()
        .append(true)
        .open(&wal)?
        .write_all(&old_log)?;
    let mut store = Store::open(dir.path())?;
    assert_eq!(store.stats().recovered_batches, 0);
    assert_eq!(store.stats().sequence, 2);
    store.apply(&[(b"db".to_vec(), None), put(b"raft", b"3")])?;
    drop(store);
    let store = Store::open(dir.path())?;
    assert_eq!(store.get(b"db"), None);
    assert_eq!(store.get(b"raft"), Some(b"3".to_vec()));
    assert_eq!(store.stats().recovered_batches, 1);
    Ok(())
}

#[test]
fn process_exit_without_destructors_preserves_acknowledged_writes() -> io::Result<()> {
    const CHILD: &str = "TITAN_STORAGE_TEST_CHILD_DIRECTORY";
    if let Some(path) = std::env::var_os(CHILD) {
        let mut store = Store::open(path)?;
        store.apply(&[put(b"db", b"before checkpoint")])?;
        store.checkpoint()?;
        store.apply(&[put(b"db", b"after checkpoint"), put(b"raft", b"durable")])?;
        // OS closes the descriptors. Drop, destructors and cleanup never run.
        std::process::exit(73);
    }
    let dir = tempdir()?;
    let status = Command::new(std::env::current_exe()?)
        .args([
            "--exact",
            "process_exit_without_destructors_preserves_acknowledged_writes",
        ])
        .env(CHILD, dir.path())
        .status()?;
    assert_eq!(status.code(), Some(73));
    let store = Store::open(dir.path())?;
    assert_eq!(store.get(b"db"), Some(b"after checkpoint".to_vec()));
    assert_eq!(store.get(b"raft"), Some(b"durable".to_vec()));
    Ok(())
}

#[test]
fn stale_wal_prefix_after_checkpoint_does_not_break_next_restart() -> io::Result<()> {
    let dir = tempdir()?;
    let wal = dir.path().join("titan.wal");
    let mut store = Store::open(dir.path())?;
    store.apply(&[put(b"first", b"old")])?;
    let stale = fs::read(&wal)?;
    store.apply(&[put(b"first", b"up to date")])?;
    store.checkpoint()?;
    drop(store);
    fs::write(&wal, stale)?;
    let mut store = Store::open(dir.path())?;
    assert_eq!(store.stats().wal_bytes, 0);
    store.apply(&[put(b"later", b"ok")])?;
    drop(store);
    let store = Store::open(dir.path())?;
    assert_eq!(store.get(b"first"), Some(b"up to date".to_vec()));
    assert_eq!(store.get(b"later"), Some(b"ok".to_vec()));
    Ok(())
}
