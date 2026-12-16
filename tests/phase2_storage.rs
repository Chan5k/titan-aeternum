//! Independent, disposable durability and concurrency regression tests.
//! No process, file, network endpoint, or volume from a running node is used.
use serde_json::{json, Value};
use tempfile::tempdir;
use titan::{storage::Store, tx::Engine};

fn cmd(sql: &str, tx: Option<&str>, id: &str) -> Value {
    json!({"type":"sql","tx":tx,"sql":sql,"request_id":id})
}
fn apply(e: &mut Engine, sql: &str, tx: Option<&str>) -> Result<Value, String> {
    let n = e.applied_index() + 1;
    e.apply(n, &cmd(sql, tx, &format!("op-{n}"))).unwrap()
}
fn db(d: &std::path::Path) -> Engine {
    let mut e = Engine::open(d).unwrap();
    apply(
        &mut e,
        "CREATE TABLE bal (id INTEGER PRIMARY KEY, n INTEGER NOT NULL)",
        None,
    )
    .unwrap();
    apply(&mut e, "INSERT INTO bal VALUES (1, 50), (2, 50)", None).unwrap();
    e
}
#[test]
fn missing_receipt_stops_recovery_before_replay() {
    let d = tempdir().unwrap();
    drop(db(d.path()));
    let mut store = Store::open(d.path()).unwrap();
    assert!(store.get(b"tx/result/1").is_some());
    store.apply(&[(b"tx/result/1".to_vec(), None)]).unwrap();
    drop(store);
    assert!(
        Engine::open(d.path()).is_err(),
        "reopened without a required retry receipt"
    );
}
#[test]
fn aliased_receipts_cannot_return_an_unrelated_success_on_retry() {
    let d = tempdir().unwrap();
    drop(db(d.path()));
    let mut store = Store::open(d.path()).unwrap();
    let mut data: Value = serde_json::from_slice(&store.get(b"tx/state/1").unwrap()).unwrap();
    data["receipts"][0]["index"] = json!(2);
    store
        .apply(&[(
            b"tx/state/1".to_vec(),
            Some(serde_json::to_vec(&data).unwrap()),
        )])
        .unwrap();
    drop(store);
    assert!(
        Engine::open(d.path()).is_err(),
        "reopened with distinct receipt IDs at a single log index"
    );
}
#[test]
fn head_cannot_disappear_in_a_nonempty_commit_epoch() {
    let d = tempdir().unwrap();
    drop(db(d.path()));
    let mut store = Store::open(d.path()).unwrap();
    let mut state: Value = serde_json::from_slice(&store.get(b"tx/state/1").unwrap()).unwrap();
    state["head"] = json!(0);
    store
        .apply(&[(
            b"tx/state/1".to_vec(),
            Some(serde_json::to_vec(&state).unwrap()),
        )])
        .unwrap();
    drop(store);
    assert!(
        Engine::open(d.path()).is_err(),
        "forgot all committed rows but kept applied index"
    );
}
#[test]
fn immutable_snapshot_isolation_conflict_and_recovery() {
    let d = tempdir().unwrap();
    let mut e = db(d.path());
    for id in ["a", "b", "observer"] {
        apply(&mut e, "BEGIN", Some(id)).unwrap();
    }
    for id in ["a", "b"] {
        apply(&mut e, "UPDATE bal SET n=n-23 WHERE id=1", Some(id)).unwrap();
        apply(&mut e, "UPDATE bal SET n=n+23 WHERE id=2", Some(id)).unwrap();
    }
    e.checkpoint().unwrap();
    drop(e);
    let mut e = Engine::open(d.path()).unwrap();
    apply(&mut e, "COMMIT", Some("b")).unwrap();
    drop(e);
    let mut e = Engine::open(d.path()).unwrap();
    let query = "SELECT n FROM bal ORDER BY id";
    assert_eq!(
        apply(&mut e, query, Some("observer")).unwrap()["rows"],
        json!([[50], [50]])
    );
    assert!(apply(&mut e, "COMMIT", Some("a"))
        .unwrap_err()
        .starts_with("40001"));
    assert_eq!(
        apply(&mut e, query, None).unwrap()["rows"],
        json!([[27], [73]])
    );
    drop(e);
    let mut e = Engine::open(d.path()).unwrap();
    assert_eq!(
        apply(&mut e, query, None).unwrap()["rows"],
        json!([[27], [73]])
    );
    assert_eq!(
        apply(&mut e, query, Some("observer")).unwrap()["rows"],
        json!([[50], [50]])
    );
}

#[test]
fn retry_bytes_cannot_be_substituted_and_legacy_receipts_recover() {
    let d = tempdir().unwrap();
    drop(db(d.path()));
    let mut store = Store::open(d.path()).unwrap();
    let mut meta: Value = serde_json::from_slice(&store.get(b"tx/state/1").unwrap()).unwrap();
    meta["receipts"][0]
        .as_object_mut()
        .unwrap()
        .remove("result_hash");
    store
        .apply(&[(
            b"tx/state/1".to_vec(),
            Some(serde_json::to_vec(&meta).unwrap()),
        )])
        .unwrap();
    drop(store);
    let mut e = Engine::open(d.path()).expect("Phase I receipt without result hash");
    let retry = cmd(
        "CREATE TABLE bal (id INTEGER PRIMARY KEY, n INTEGER NOT NULL)",
        None,
        "op-1",
    );
    assert!(e.apply(3, &retry).unwrap().is_ok());
    drop(e);
    let mut store = Store::open(d.path()).unwrap();
    let different = store.get(b"tx/result/1");
    store
        .apply(&[(b"tx/result/2".to_vec(), different)])
        .unwrap();
    drop(store);
    assert!(
        Engine::open(d.path()).is_err(),
        "reopened despite mismatched outcome digest"
    );
}

fn rows(e: &Engine) -> Value {
    e.read_committed(&json!({"sql":"SELECT n FROM bal ORDER BY id"}))
        .unwrap()["rows"]
        .clone()
}

#[test]
fn read_only_path_excludes_writes_private_data_and_tagged_reads() {
    let d = tempdir().unwrap();
    let mut e = db(d.path());
    apply(&mut e, "BEGIN", Some("private")).unwrap();
    apply(&mut e, "DELETE FROM bal", Some("private")).unwrap();
    let before = e.export_snapshot().unwrap();
    assert_eq!(rows(&e), json!([[50], [50]]));
    for cmd in [
        json!({"sql":"DELETE FROM bal"}),
        json!({"sql":"BEGIN"}),
        json!({"sql":"SELECT n FROM bal; DELETE FROM bal"}),
        json!({"sql":"SELECT n FROM bal","tx":"private"}),
        json!({"sql":"SELECT n FROM bal","request_id":"r"}),
        json!({"sql":"SELECT n FROM bal","params":false}),
        json!({"sql":"SELECT n FROM bal","type":"unknown"}),
    ] {
        assert!(e.read_committed(&cmd).is_err(), "{cmd}");
    }
    assert_eq!(e.export_snapshot().unwrap(), before);
}

#[test]
fn snapshot_transfers_private_branches_savepoints_and_exact_receipts() {
    let a = tempdir().unwrap();
    let b = tempdir().unwrap();
    let mut leader = db(a.path());
    apply(&mut leader, "BEGIN", Some("writer")).unwrap();
    let add = cmd(
        "UPDATE bal SET n=n+4 WHERE id=2",
        Some("writer"),
        "staged-4",
    );
    leader.apply(4, &add).unwrap().unwrap();
    apply(&mut leader, "SAVEPOINT good", Some("writer")).unwrap();
    apply(&mut leader, "DELETE FROM bal", Some("writer")).unwrap();
    assert!(apply(&mut leader, "SELECT unknown FROM bal", Some("writer")).is_err());
    let index = leader.applied_index();
    let snap = leader.export_snapshot().unwrap();
    leader.checkpoint().unwrap();
    assert_eq!(leader.export_snapshot().unwrap(), snap);
    let mut follower = db(b.path());
    apply(&mut follower, "UPDATE bal SET n=0", None).unwrap();
    let old = follower.export_snapshot().unwrap();
    let start = follower.applied_index();
    for cut in [0, 1, 7, 9, 13, snap.len() - 32, snap.len() - 1] {
        assert!(follower.install_snapshot(index, &snap[..cut]).is_err());
    }
    let mut corrupt = snap.clone();
    corrupt[16] ^= 1;
    assert!(follower.install_snapshot(index, &corrupt).is_err());
    assert!(follower.install_snapshot(index + 1, &snap).is_err());
    assert_eq!(follower.export_snapshot().unwrap(), old);
    follower.install_snapshot(index, &snap).unwrap();
    follower.install_snapshot(index, &snap).unwrap();
    assert!(follower.install_snapshot(start, &old).is_err());
    assert_eq!(rows(&follower), json!([[50], [50]]));
    drop(follower);
    let mut follower = Engine::open(b.path()).unwrap();
    assert_eq!(follower.export_snapshot().unwrap(), snap);
    assert_eq!(
        follower.apply(index + 1, &add).unwrap().unwrap()["affected"],
        1
    );
    assert!(apply(&mut follower, "SELECT n FROM bal", Some("writer"))
        .unwrap_err()
        .starts_with("25P02"));
    apply(&mut follower, "ROLLBACK TO good", Some("writer")).unwrap();
    apply(&mut follower, "COMMIT", Some("writer")).unwrap();
    assert_eq!(rows(&follower), json!([[50], [54]]));
    follower.checkpoint().unwrap();
    drop(follower);
    assert_eq!(rows(&Engine::open(b.path()).unwrap()), json!([[50], [54]]));
}

#[test]
fn equal_index_divergence_and_valid_digest_malformed_body_rejected() {
    use sha2::{Digest, Sha256};
    let a = tempdir().unwrap();
    let b = tempdir().unwrap();
    let mut leader = db(a.path());
    let mut follower = db(b.path());
    apply(&mut leader, "DELETE FROM bal", None).unwrap();
    apply(&mut follower, "DELETE FROM bal WHERE id=1", None).unwrap();
    let old = follower.export_snapshot().unwrap();
    let other = leader.export_snapshot().unwrap();
    assert!(follower.install_snapshot(3, &other).is_err());
    apply(&mut leader, "BEGIN", Some("private")).unwrap();
    let snap = leader.export_snapshot().unwrap();
    for cut in [8, 12, 16, 24, snap.len() - 33] {
        let mut bad = snap[..cut].to_vec();
        let digest = Sha256::digest(&bad);
        bad.extend_from_slice(&digest);
        assert!(follower.install_snapshot(4, &bad).is_err());
        assert_eq!(follower.export_snapshot().unwrap(), old);
    }
}

fn populate(e: &mut Engine) {
    // All values unique and deterministic, and the full encoded relation
    // exceeds several block boundaries, regardless of split positions.
    for batch in 0..8 {
        let values = (batch * 512..(batch + 1) * 512)
            .map(|id| format!("({}, {})", id + 3, id + 3))
            .collect::<Vec<_>>()
            .join(",");
        apply(e, &format!("INSERT INTO bal VALUES {values}"), None).unwrap();
    }
}

fn one(e: &Engine) -> Value {
    e.read_committed(&json!({"sql":"SELECT n FROM bal WHERE id=2000"}))
        .unwrap()["rows"]
        .clone()
}

#[test]
fn legacy_large_image_recovers_and_migrates_on_first_write() {
    let a = tempdir().unwrap();
    let mut e = db(a.path());
    populate(&mut e);
    let snap = e.export_snapshot().unwrap();
    let index = e.applied_index();
    let begin = 16 + u64::from_le_bytes(snap[8..16].try_into().unwrap()) as usize;
    let size = u64::from_le_bytes(snap[begin..begin + 8].try_into().unwrap()) as usize;
    let raw = snap[begin + 8..begin + 8 + size].to_vec();
    assert!(raw.len() > 65536 && raw[0] == b'{');
    drop(e);
    let mut s = Store::open(a.path()).unwrap();
    let mut ops = s
        .prefix(b"tx/block/1/")
        .unwrap()
        .into_iter()
        .map(|(k, _)| (k, None))
        .collect::<Vec<_>>();
    assert!(ops.len() >= 2);
    ops.push((format!("tx/image/{index}").into_bytes(), Some(raw)));
    s.apply(&ops).unwrap();
    drop(s);
    let mut e = Engine::open(a.path()).unwrap();
    assert_eq!(e.export_snapshot().unwrap(), snap);
    assert_eq!(one(&e), json!([[2000]]));
    apply(&mut e, "UPDATE bal SET n=42 WHERE id=2000", None).unwrap();
    e.checkpoint().unwrap();
    drop(e);
    let s = Store::open(a.path()).unwrap();
    assert!(s.prefix(b"tx/block/1/").unwrap().len() >= 2);
    drop(s);
    assert_eq!(one(&Engine::open(a.path()).unwrap()), json!([[42]]));
}

#[test]
fn large_image_savepoints_reclaim_blocks_and_validate_contents() {
    let a = tempdir().unwrap();
    let b = tempdir().unwrap();
    let mut e = db(a.path());
    populate(&mut e);
    apply(&mut e, "BEGIN", Some("x")).unwrap();
    apply(&mut e, "UPDATE bal SET n=900000 WHERE id=2000", Some("x")).unwrap();
    apply(&mut e, "SAVEPOINT good", Some("x")).unwrap();
    apply(&mut e, "DELETE FROM bal", Some("x")).unwrap();
    let snap = e.export_snapshot().unwrap();
    let mut receiver = Engine::open(b.path()).unwrap();
    receiver.install_snapshot(e.applied_index(), &snap).unwrap();
    assert_eq!(receiver.export_snapshot().unwrap(), snap);
    receiver.checkpoint().unwrap();
    drop(receiver);
    let mut receiver = Engine::open(b.path()).unwrap();
    assert_eq!(one(&receiver), json!([[2000]]));
    apply(&mut receiver, "ROLLBACK TO good", Some("x")).unwrap();
    apply(&mut receiver, "COMMIT", Some("x")).unwrap();
    assert_eq!(one(&receiver), json!([[900000]]));
    drop(receiver);
    let mut s = Store::open(b.path()).unwrap();
    let (key, mut value) = s.prefix(b"tx/block/1/").unwrap().pop().unwrap();
    value[0] ^= 1;
    s.apply(&[(key, Some(value))]).unwrap();
    drop(s);
    assert!(Engine::open(b.path()).is_err());
    apply(&mut e, "ROLLBACK", Some("x")).unwrap();
    apply(&mut e, "DELETE FROM bal", None).unwrap();
    drop(e);
    assert!(Store::open(a.path())
        .unwrap()
        .prefix(b"tx/block/1/")
        .unwrap()
        .is_empty());
}

#[test]
fn torn_snapshot_installation_reopens_at_exactly_one_complete_state() {
    use std::fs;
    let a = tempdir().unwrap();
    let b = tempdir().unwrap();
    let mut leader = db(a.path());
    populate(&mut leader);
    apply(&mut leader, "BEGIN", Some("x")).unwrap();
    apply(&mut leader, "UPDATE bal SET n=10 WHERE id=2000", Some("x")).unwrap();
    let snap = leader.export_snapshot().unwrap();
    let mut follower = db(b.path());
    follower.checkpoint().unwrap();
    let prior = follower.export_snapshot().unwrap();
    let wal = b.path().join("titan.wal");
    let fence = b.path().join("titan.meta");
    let old_fence = fs::read(&fence).unwrap();
    follower
        .install_snapshot(leader.applied_index(), &snap)
        .unwrap();
    drop(follower);
    let complete = fs::read(&wal).unwrap();
    // Synthesize byte cuts while the latest durable sequence is still the
    // old one. A complete unfenced frame may replay; partial frames cannot.
    for cut in [
        0,
        1,
        7,
        31,
        32,
        33,
        4096,
        complete.len() / 2,
        complete.len() - 16,
        complete.len() - 1,
        complete.len(),
    ] {
        fs::write(&fence, &old_fence).unwrap();
        fs::write(&wal, &complete[..cut]).unwrap();
        let recovered = Engine::open(b.path()).unwrap();
        let expected = if cut < complete.len() { &prior } else { &snap };
        assert_eq!(&recovered.export_snapshot().unwrap(), expected);
    }
}
