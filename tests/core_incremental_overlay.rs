//! Public SQL, CLI and actual page/WAL fixtures for the V3 physical encoding.
use serde_json::{json, Value};
use std::path::Path;
use std::process::Command;
use tempfile::{tempdir, TempDir};
use titan::{storage::Store, tx::Engine};

fn sql(text: &str) -> Value {
    json!({"type": "sql", "sql": text})
}

fn exec(db: &mut Engine, cmd: &Value) -> Value {
    db.apply(db.applied_index() + 1, cmd)
        .unwrap_or_else(|e| panic!("storage error: {e}"))
        .unwrap_or_else(|e| panic!("SQL error: {e}"))
}

fn setup() -> (TempDir, Engine) {
    let dir = tempdir().unwrap();
    let mut db = Engine::open(dir.path().join("engine")).unwrap();
    exec(
        &mut db,
        &sql("CREATE TABLE a (id INTEGER PRIMARY KEY, code TEXT UNIQUE, n INTEGER)"),
    );
    exec(
        &mut db,
        &sql("INSERT INTO a VALUES (1,'one',10),(2,'two',20)"),
    );
    (dir, db)
}

fn rows(db: &Engine) -> Value {
    db.read_committed(&sql("SELECT id,code,n FROM a ORDER BY id"))
        .unwrap()["rows"]
        .clone()
}

fn migrate(path: &Path) -> bool {
    Command::new(env!("CARGO_BIN_EXE_titan"))
        .args(["migrate-incremental", "--data"])
        .arg(path)
        .output()
        .unwrap()
        .status
        .success()
}

fn reopen(dir: &TempDir, db: Engine) -> Engine {
    let snapshot = db.export_snapshot().unwrap();
    let visible = rows(&db);
    let status = db.stats();
    drop(db);
    let db = Engine::open(dir.path().join("engine")).unwrap();
    assert_eq!(rows(&db), visible);
    assert_eq!(db.export_snapshot().unwrap(), snapshot);
    assert_eq!(db.stats()["data_sha256"], status["data_sha256"]);
    db
}

#[test]
fn cli_migration_is_idempotent_and_preserves_legacy_and_guarded_snapshot_bytes() {
    for guarded in [false, true] {
        let (dir, mut db) = setup();
        let mut op = sql("UPDATE a SET n=n+1 WHERE id=1");
        op["request_id"] = json!("r1.4.00000000000000000000000000000046");
        if guarded {
            op["guarded_request"] = json!(true);
        }
        exec(&mut db, &op);
        let snapshot = db.export_snapshot().unwrap();
        assert_eq!(
            &snapshot[..8],
            if guarded { b"TITNSM02" } else { b"TITNSM01" }
        );
        assert!(
            !migrate(dir.path()),
            "a live Store must hold the only writer lock"
        );
        drop(db);
        assert!(migrate(dir.path()));
        let path = dir.path().join("engine");
        let store = Store::open(&path).unwrap();
        let sequence = store.stats().sequence;
        assert!(store.get(b"tx/state/1").is_none());
        assert!(store.get(b"tx/state/2").is_none());
        assert!(store.get(b"tx/state/3").is_some());
        assert!(store.prefix(b"tx/overlay/").unwrap().is_empty());
        drop(store);
        assert!(migrate(dir.path()));
        let mut db = Engine::open(&path).unwrap();
        assert_eq!(db.stats()["storage"]["sequence"], sequence);
        assert_eq!(db.export_snapshot().unwrap(), snapshot);
        assert_eq!(exec(&mut db, &op)["affected"], 1);
        assert_eq!(rows(&db), json!([[1, "one", 11], [2, "two", 20]]));
        assert_eq!(db.stats()["deduplicated"], 1);
        exec(&mut db, &sql("UPDATE a SET n=n+1 WHERE id=2"));
        assert_eq!(db.stats()["last_local_apply"]["incremental"], true);
        let db = reopen(&dir, db);
        assert_eq!(rows(&db), json!([[1, "one", 11], [2, "two", 21]]));
    }
}

#[test]
fn offline_migration_rejects_empty_and_pinned_images_without_publishing() {
    let empty = tempdir().unwrap();
    drop(Engine::open(empty.path().join("engine")).unwrap());
    assert!(!migrate(empty.path()));
    let (dir, mut db) = setup();
    exec(&mut db, &json!({"type":"sql","sql":"BEGIN","tx":"pin"}));
    let before = db.export_snapshot().unwrap();
    drop(db);
    assert!(!migrate(dir.path()));
    let db = Engine::open(dir.path().join("engine")).unwrap();
    assert_eq!(db.export_snapshot().unwrap(), before);
    assert_eq!(db.stats()["incremental_sql"], false);
}

#[test]
fn net_changes_fold_across_unique_handoffs_tombstones_and_checkpoint() {
    let (dir, mut db) = setup();
    db.enable_incremental();
    for q in [
        "UPDATE a SET code = NULL WHERE id = 1",
        "UPDATE a SET code = 'one' WHERE id = 2",
        "UPDATE a SET code = 'two' WHERE id = 1",
        "UPDATE a SET n = n+1 WHERE id = 1",
        "UPDATE a SET n = n+1 WHERE id = 1",
        "UPDATE a SET n = 7 WHERE id = 99",
    ] {
        exec(&mut db, &sql(q));
        assert_eq!(db.stats()["last_local_apply"]["incremental"], true, "{q}");
    }
    let d = db.stats()["incremental_overlay"].clone();
    assert_eq!(d["anchor"], 2);
    assert_eq!(d["rows"], 2);
    assert_eq!(d["indexes"], 2);
    assert!(d["payload_bytes"].as_u64().unwrap() > 0);
    db.checkpoint().unwrap();
    db = reopen(&dir, db);
    assert_eq!(rows(&db), json!([[1, "two", 12], [2, "one", 20]]));
    assert!(db
        .apply(
            db.applied_index() + 1,
            &sql("INSERT INTO a VALUES (3,'one',1)")
        )
        .unwrap()
        .is_err());
    for q in [
        "DELETE FROM a WHERE id=1",
        "DELETE FROM a WHERE id=2",
        "INSERT INTO a VALUES (2,'two',20)",
        "INSERT INTO a VALUES (1,'one',10)",
        "INSERT INTO a VALUES (3,'three',30)",
        "DELETE FROM a WHERE id=3",
    ] {
        exec(&mut db, &sql(q));
        assert_eq!(db.stats()["last_local_apply"]["incremental"], true, "{q}");
        db = reopen(&dir, db);
    }
    let d = db.stats()["incremental_overlay"].clone();
    assert_eq!(d["anchor"], 2);
    assert_eq!(d["rows"], 0);
    assert_eq!(d["indexes"], 0);
    assert_eq!(d["payload_bytes"], 0);
    assert_eq!(rows(&db), json!([[1, "one", 10], [2, "two", 20]]));
    drop(db);
    let store = Store::open(dir.path().join("engine")).unwrap();
    assert!(store.prefix(b"tx/overlay/").unwrap().is_empty());
    assert_eq!(store.prefix(b"tx/image/").unwrap().len(), 1);
    assert!(store.get(b"tx/image/2").is_some());
}

#[test]
fn long_unique_owner_and_negative_zero_round_trip_across_pages() {
    let (dir, mut db) = setup();
    exec(
        &mut db,
        &sql("CREATE TABLE b (id INT PRIMARY KEY, tag TEXT UNIQUE, x REAL)"),
    );
    let tag = "de\"☃".repeat(4_000);
    let mut insert = sql("INSERT INTO b VALUES (1,$1,$2)");
    insert["params"] = json!([tag, 0.0]);
    exec(&mut db, &insert);
    db.enable_incremental();
    let mut change = sql("UPDATE b SET tag=$1,x=$2 WHERE id=1");
    change["params"] = json!(["tmp", -0.0]);
    exec(&mut db, &change);
    assert_eq!(db.stats()["incremental_overlay"]["indexes"], 2);
    db.checkpoint().unwrap();
    db = reopen(&dir, db);
    change["params"] = json!([tag, -0.0]);
    exec(&mut db, &change);
    assert_eq!(db.stats()["incremental_overlay"]["indexes"], 0);
    assert_eq!(db.stats()["incremental_overlay"]["rows"], 1);
    db = reopen(&dir, db);
    let row = db
        .read_committed(&sql("SELECT tag,x FROM b WHERE id=1"))
        .unwrap();
    assert_eq!(row["rows"][0][0], tag);
    assert_eq!(
        row["rows"][0][1].as_f64().unwrap().to_bits(),
        (-0.0f64).to_bits()
    );
}

#[test]
fn reanchor_at_begin_and_snapshot_replacement_reclaim_exactly_the_old_overlay() {
    let (dir, mut db) = setup();
    db.enable_incremental();
    exec(&mut db, &sql("UPDATE a SET code='new' WHERE id=2"));
    let (follower_dir, mut follower) = setup();
    follower.enable_incremental();
    exec(&mut follower, &sql("DELETE FROM a WHERE id=1"));
    exec(&mut db, &sql("UPDATE a SET n=42 WHERE id=1"));
    let snap = db.export_snapshot().unwrap();
    follower
        .install_snapshot(db.applied_index(), &snap)
        .unwrap();
    follower = reopen(&follower_dir, follower);
    assert_eq!(follower.export_snapshot().unwrap(), snap);
    assert_eq!(
        follower.stats()["incremental_overlay"]["anchor"],
        db.applied_index()
    );
    assert_eq!(follower.stats()["incremental_overlay"]["rows"], 0);
    assert_eq!(follower.stats()["incremental_overlay"]["indexes"], 0);
    exec(&mut db, &json!({"type":"sql","sql":"BEGIN","tx":"pin"}));
    db = reopen(&dir, db);
    assert!(db.stats()["incremental_overlay"].is_null());
    exec(&mut db, &sql("UPDATE a SET n=43 WHERE id=1"));
    let pinned = exec(
        &mut db,
        &json!({"type":"sql","sql":"SELECT n FROM a WHERE id=1","tx":"pin"}),
    );
    assert_eq!(pinned["rows"], json!([[42]]));
    assert_eq!(rows(&db), json!([[1, "one", 43], [2, "new", 20]]));
    exec(&mut db, &json!({"type":"sql","sql":"COMMIT","tx":"pin"}));
    drop(db);
    drop(follower);
    for (d, v3) in [(dir, false), (follower_dir, true)] {
        let store = Store::open(d.path().join("engine")).unwrap();
        assert_eq!(store.get(b"tx/state/3").is_some(), v3);
        assert!(store.prefix(b"tx/overlay/").unwrap().is_empty());
        assert!(store.get(b"tx/image/2").is_none());
        assert_eq!(store.prefix(b"tx/image/").unwrap().len(), 1);
    }
}

#[test]
fn cold_open_fails_closed_on_missing_rows_indexes_mixed_formats_and_anchor_replacement() {
    for fault in ["row", "index", "mixed", "orphan", "anchor", "unexpected"] {
        let (dir, mut db) = setup();
        db.enable_incremental();
        exec(&mut db, &sql("UPDATE a SET code='new' WHERE id=2"));
        drop(db);
        let path = dir.path().join("engine");
        let mut store = Store::open(&path).unwrap();
        let mutation = match fault {
            "row" => (store.prefix(b"tx/overlay/3/r/").unwrap()[0].0.clone(), None),
            "index" => (store.prefix(b"tx/overlay/3/i/").unwrap()[0].0.clone(), None),
            "mixed" => (b"tx/state/2".to_vec(), Some(b"{}".to_vec())),
            "orphan" => (b"tx/state/3".to_vec(), None),
            "anchor" => (b"tx/image/2".to_vec(), Some(br#"{"tables":{}}"#.to_vec())),
            _ => (b"tx/overlay/9/unknown".to_vec(), Some(vec![7])),
        };
        // This is a complete new WAL batch with valid CRC and commit fence.
        // It must be rejected above raw frame integrity checks.
        store.apply(&[mutation]).unwrap();
        drop(store);
        assert!(Engine::open(&path).is_err(), "accepted {fault} fault");
    }
}

#[test]
fn inventory_rollover_is_persistent_observable_and_not_a_sql_rejection() {
    // At 128 keys per row (one PK + 127 UNIQUE), 128 inserts reach the
    // real 16,384-key soft cap without a reduced test-only limit.
    let (dir, mut db) = setup();
    let cols = (1..128)
        .map(|i| format!("v{i} INT UNIQUE"))
        .collect::<Vec<_>>()
        .join(",");
    exec(
        &mut db,
        &sql(&format!("CREATE TABLE wide (id INT PRIMARY KEY, {cols})")),
    );
    db.enable_incremental();
    for i in 1..=128 {
        let values = vec![i.to_string(); 128].join(",");
        let query = sql(&format!("INSERT INTO wide VALUES ({values})"));
        assert_eq!(exec(&mut db, &query)["affected"], 1);
    }
    let status = db.stats();
    assert_eq!(status["incremental_overlay"]["rows"], 128);
    assert_eq!(status["incremental_overlay"]["indexes"], 16256);
    assert_eq!(status["last_local_apply"]["incremental"], true);
    db.checkpoint().unwrap();
    db = reopen(&dir, db);
    let at = db.applied_index() + 1;
    let cmd = json!({"type":"sql","sql":"UPDATE wide SET v1=211 WHERE id=12",
        "guarded_request":true,"request_id":format!("r1.{at}.0000000000000000000000000000000a")});
    assert_eq!(exec(&mut db, &cmd)["affected"], 1);
    let status = db.stats();
    assert_eq!(status["last_local_apply"]["incremental_reanchored"], true);
    assert_eq!(status["last_local_apply"]["incremental"], false);
    assert_eq!(status["incremental_overlay"]["anchor"], at);
    assert_eq!(status["incremental_overlay"]["rows"], 0);
    assert_eq!(status["incremental_overlay"]["indexes"], 0);
    assert_eq!(status["incremental_overlay"]["payload_bytes"], 0);
    db = reopen(&dir, db);
    exec(&mut db, &cmd);
    assert_eq!(db.stats()["deduplicated"], 1);
    assert_eq!(
        db.read_committed(&sql("SELECT id,v1 FROM wide WHERE v1=211"))
            .unwrap()["rows"],
        json!([[12, 211]])
    );
    assert_eq!(
        exec(&mut db, &sql("DELETE FROM wide WHERE id=12"))["affected"],
        1
    );
    assert_eq!(db.stats()["last_local_apply"]["incremental"], true);
    drop(db);
    let store = Store::open(dir.path().join("engine")).unwrap();
    assert_eq!(store.prefix(b"tx/overlay/").unwrap().len(), 128);
    assert_eq!(store.prefix(b"tx/image/").unwrap().len(), 1);
}

#[test]
fn oversized_point_falls_back_without_losing_previous_incremental_writes() {
    let (dir, mut db) = setup();
    db.enable_incremental();
    exec(&mut db, &sql("UPDATE a SET n=42 WHERE id=1"));
    let tag = "x".repeat(129 * 1024);
    let mut op = sql("UPDATE a SET code=$1 WHERE id=2");
    op["params"] = json!([tag]);
    assert_eq!(exec(&mut db, &op)["affected"], 1);
    let status = db.stats();
    assert_eq!(status["last_local_apply"]["incremental_reanchored"], true);
    assert_eq!(status["last_local_apply"]["incremental"], false);
    assert_eq!(status["incremental_overlay"]["rows"], 0);
    db = reopen(&dir, db);
    assert_eq!(rows(&db), json!([[1, "one", 42], [2, tag, 20]]));
}
